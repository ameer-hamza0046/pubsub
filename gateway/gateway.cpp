#include <zmq_util.hpp>
#include <common.hpp>
#include <gateway.hpp>
#include <routing.hpp>
#include <iostream>
#include <stdexcept>

// How often we re-read the live broker set from etcd. Two gateways can
// disagree for at most about this long after a change.
const auto MEMBERSHIP_POLL = std::chrono::milliseconds(200);

// Readiness probe. A registered broker gets a PING every PING_INTERVAL; if
// its oldest unanswered PING is older than PING_TIMEOUT it is "stuck" and we
// route around it. Normal requests take < 1 ms, so a broker that can't
// answer a no-op in 600 ms isn't serving. The timeout is 3x the interval so
// one late beat doesn't move its topics.
const auto PING_INTERVAL = std::chrono::milliseconds(200);
const auto PING_TIMEOUT = 3 * PING_INTERVAL;
// Hysteresis: route to a broker again only after this many on-time replies
// in a row (about 400 ms of health), not on the first one, so a broker that
// flaps doesn't drag its topics back and forth.
const int READY_AFTER = 3;
// Re-send while unanswered, in case a PING was lost on a reconnect. At most
// one extra PING per second queues up behind a stuck broker.
const auto PING_RESEND = std::chrono::milliseconds(1000);
// Identity frame on our own PINGs, so their PONGs aren't forwarded to a
// client. ZeroMQ's generated client identities start with a zero byte.
static const std::string PING_ID = "gw-ping";

Gateway::Gateway(const std::string& listenAddr,
                 const std::vector<std::string>& brokers,
                 const std::string& etcdEndpoint)
    : ctx(1),
      frontend(ctx, ZMQ_ROUTER),
      etcd(etcdEndpoint),
      listenAddr(listenAddr),
      brokerAddrs(brokers) {
    // 1. Setup Frontend
    std::cout << "[Gateway] Binding frontend to " << listenAddr << "\n";
    frontend.bind(listenAddr);

    // 2. Membership source
    if (!etcd.ok())
        throw std::runtime_error("bad etcd endpoint '" + etcdEndpoint +
                                 "' (want http://host:port)");
    std::cout << "[Gateway] Broker membership from etcd at " << etcdEndpoint
              << " (prefix " << etcd::BROKER_PREFIX << ")\n";

    // 3. Setup Backends
    backends.reserve(brokers.size());
    node_states.reserve(brokers.size());

    for (size_t i = 0; i < brokers.size(); ++i) {
        const auto& addr = brokers[i];
        std::cout << "[Gateway] Connecting backend to " << addr << "\n";

        // Socket
        backends.emplace_back(ctx, ZMQ_DEALER);
        backends.back().connect(addr);

        // State: inactive until etcd says it is registered
        node_states.push_back({addr, false});
        address_to_index[addr] = i;
        broker_hashes.push_back(routing::fnv1a(addr));
    }

    // 4. Read membership once now, so we route correctly from the start,
    //    then keep it fresh in the background.
    refresh_membership();
    membership_thread = std::thread(&Gateway::membership_watcher, this);
}

Gateway::~Gateway() { close(); }

void Gateway::close() {
    stopRequested = true;
    if (membership_thread.joinable()) membership_thread.join();
}

// Background thread: polls etcd for the live broker set
void Gateway::membership_watcher() {
    while (!stopRequested) {
        auto until = std::chrono::steady_clock::now() + MEMBERSHIP_POLL;
        while (!stopRequested && std::chrono::steady_clock::now() < until)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        if (!stopRequested) refresh_membership();
    }
}

bool Gateway::refresh_membership() {
    std::vector<std::string> live;
    if (!etcd.get_prefix(etcd::BROKER_PREFIX, live)) {
        // etcd unreachable: keep the last known view rather than declaring
        // every broker dead. Brokers keep serving; we just can't see changes.
        if (!etcd_down) {
            std::cerr << "[Gateway] etcd unreachable; keeping last known "
                         "broker set.\n";
            etcd_down = true;
        }
        return false;
    }
    if (etcd_down) {
        std::cout << "[Gateway] etcd reachable again.\n";
        etcd_down = false;
    }

    std::set<std::string> liveSet(live.begin(), live.end());
    std::lock_guard<std::mutex> lock(registry_mutex);
    for (size_t i = 0; i < node_states.size(); ++i) {
        bool now = liveSet.count(node_states[i].address) > 0;
        if (now != node_states[i].active) {
            std::cout << "[Gateway] Broker " << i << " ("
                      << node_states[i].address << ") is "
                      << (now ? "BACK online" : "gone from etcd")
                      << (now ? ".\n" : "! Marking inactive.\n");
            node_states[i].active = now;
        }
    }
    for (const auto& addr : liveSet) {
        if (!address_to_index.count(addr) && warned_unknown.insert(addr).second)
            std::cout << "[Gateway] etcd lists a broker not in our config: "
                      << addr << " (ignored)\n";
    }
    return true;
}

int Gateway::choose_backend_index(const std::vector<zmq::message_t>& parts) {
    if (parts.size() < 3) return -1;

    // Extract Key (Topic)
    const auto& payload_frame = parts[2];
    std::string key(static_cast<const char*>(payload_frame.data()),
                    payload_frame.size());
    auto parsed = split(key, DELIM);
    if (parsed.size() > 1) key = parsed[1];  // Use Topic

    // Rendezvous hashing over the brokers that are both registered in etcd
    // (alive) and answering PINGs (ready). See routing.hpp.
    std::vector<bool> alive(node_states.size());
    {
        std::lock_guard<std::mutex> lock(registry_mutex);
        for (size_t i = 0; i < node_states.size(); ++i)
            alive[i] = node_states[i].active && node_states[i].ready;
    }
    return routing::pick(key, broker_hashes, alive);  // -1 = all dead
}

void Gateway::run() {
    std::vector<zmq::pollitem_t> items;

    // Item 0: Frontend
    items.push_back({static_cast<void*>(frontend), 0, ZMQ_POLLIN, 0});

    // Items 1..N: Backends
    // We poll ALL backends, even dead ones, just in case they sent a reply
    // right before dying, or if they are just slow.
    for (auto& backend_sock : backends) {
        items.push_back({static_cast<void*>(backend_sock), 0, ZMQ_POLLIN, 0});
    }

    std::cout << "[Gateway] Loop started. Listening...\n";

    while (!stopRequested) {
        poll_nointr(items.data(), items.size(), std::chrono::milliseconds(100));

        // 0. Readiness probes (send PINGs, notice stuck brokers)
        probe_backends();

        // 1. CHECK FRONTEND
        if (items[0].revents & ZMQ_POLLIN) {
            std::vector<zmq::message_t> request_parts;
            if (receive_multipart(frontend, request_parts)) {
                int idx = choose_backend_index(request_parts);

                if (idx != -1) {
                    {
                        std::lock_guard<std::mutex> lock(registry_mutex);
                        std::cout << "[Gateway] Forwarding request to broker "
                                  << idx << " (" << node_states[idx].address
                                  << ")\n";
                    }
                    send_multipart(backends[idx], request_parts);
                } else {
                    // All brokers down
                    std::cerr << "[Gateway] Drop: No active brokers.\n";
                    // send err to client
                    std::vector<zmq::message_t> err_parts;
                    err_parts.push_back(
                        std::move(request_parts[0]));       // client addr
                    err_parts.push_back(zmq::message_t());  // empty frame
                    std::string err_msg =
                        RESP_ERR + DELIM + "No active brokers";
                    err_parts.push_back(
                        zmq::message_t(err_msg.data(), err_msg.size()));
                    send_multipart(frontend, err_parts);
                }
            }
        }

        // 2. CHECK BACKENDS
        for (size_t i = 0; i < backends.size(); ++i) {
            if (items[i + 1].revents & ZMQ_POLLIN) {
                std::vector<zmq::message_t> reply_parts;
                if (receive_multipart(backends[i], reply_parts)) {
                    // Our own PING's reply: [PING_ID][""][PONG;n]
                    if (!reply_parts.empty() &&
                        reply_parts[0].to_string() == PING_ID) {
                        auto f = split(reply_parts.back().to_string(), DELIM);
                        try {
                            if (f.size() >= 2 && f[0] == RESP_PONG)
                                on_pong(i, std::stoull(f[1]),
                                        !(f.size() >= 3 && f[2] == RESP_NODB));
                        } catch (const std::exception&) {
                        }
                        continue;
                    }
                    send_multipart(frontend, reply_parts);
                }
            }
        }
    }
    std::cout << "[Gateway] Loop stopped.\n";
}

void Gateway::probe_backends() {
    auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(registry_mutex);
    for (size_t i = 0; i < node_states.size(); ++i) {
        auto& n = node_states[i];
        if (!n.active) {  // not registered: nothing to probe
            // Forget old PINGs (the process may be gone with them), so a
            // fresh one goes out as soon as it registers again.
            n.ready = false;
            n.ping_outstanding = false;
            n.good_pongs = 0;
            n.last_pong = {};
            continue;
        }

        // Send a PING if it's time for the next one, or re-send if the
        // current one has gone unanswered for PING_RESEND.
        bool due = n.ping_outstanding ? now - n.last_sent >= PING_RESEND
                                      : now - n.last_pong >= PING_INTERVAL;
        if (due) {
            std::string body = CMD_PING + DELIM + std::to_string(++n.ping_seq);
            std::vector<zmq::message_t> parts;
            parts.emplace_back(PING_ID.data(), PING_ID.size());
            parts.emplace_back();
            parts.emplace_back(body.data(), body.size());
            bool sent = true;
            for (size_t k = 0; k < parts.size() && sent; ++k) {
                auto flags = zmq::send_flags::dontwait;
                if (k + 1 < parts.size()) flags = flags | zmq::send_flags::sndmore;
                sent = backends[i].send(parts[k], flags).has_value();
            }
            if (sent) {
                if (!n.ping_outstanding) n.first_unanswered = now;
                n.ping_outstanding = true;
                n.last_sent = now;
            }
        }

        // Stuck: registered (its process is up) but not answering.
        if (n.ready && n.ping_outstanding &&
            now - n.first_unanswered > PING_TIMEOUT) {
            n.ready = false;
            n.good_pongs = 0;
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          now - n.first_unanswered)
                          .count();
            std::cout << "[Gateway] Broker " << i << " (" << n.address
                      << ") is STUCK: no PING reply for " << ms
                      << " ms (still registered in etcd). Routing around it.\n";
        }
    }
}

void Gateway::on_pong(size_t i, uint64_t seq, bool db_ok) {
    std::lock_guard<std::mutex> lock(registry_mutex);
    auto& n = node_states[i];
    // Only the reply to our newest PING counts. A broker coming out of a
    // stall answers its whole backlog of old PINGs at once; counting those
    // would defeat the hysteresis.
    if (!n.ping_outstanding || seq != n.ping_seq) return;
    auto now = std::chrono::steady_clock::now();
    bool on_time = now - n.last_sent <= PING_TIMEOUT;
    n.ping_outstanding = false;
    n.last_pong = now;
    // The broker answered but can't reach the DB: anything we send it
    // would fail, so route around it like a stuck one.
    if (!db_ok) {
        n.good_pongs = 0;
        if (n.ready) {
            n.ready = false;
            std::cout << "[Gateway] Broker " << i << " (" << n.address
                      << ") can't reach the DB. Routing around it.\n";
        }
        return;
    }
    if (n.ready || !n.active) return;

    n.good_pongs = on_time ? n.good_pongs + 1 : 0;
    if (n.good_pongs >= READY_AFTER) {
        n.ready = true;
        std::cout << "[Gateway] Broker " << i << " (" << n.address
                  << ") is ready (" << READY_AFTER
                  << " PINGs answered on time in a row).\n";
    }
}

// Helpers unchanged...
bool Gateway::receive_multipart(zmq::socket_t& sock,
                                std::vector<zmq::message_t>& out_parts) {
    out_parts.clear();
    while (true) {
        zmq::message_t msg;
        auto res = sock.recv(msg, zmq::recv_flags::none);
        if (!res) return false;
        out_parts.push_back(std::move(msg));
        if (!sock.get(zmq::sockopt::rcvmore)) break;
    }
    return true;
}

bool Gateway::send_multipart(zmq::socket_t& sock,
                             std::vector<zmq::message_t>& parts) {
    for (size_t i = 0; i < parts.size(); ++i) {
        auto flags = (i < parts.size() - 1) ? zmq::send_flags::sndmore
                                            : zmq::send_flags::none;
        sock.send(parts[i], flags);
    }
    return true;
}