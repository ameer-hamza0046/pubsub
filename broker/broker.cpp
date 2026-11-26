#include <zmq_util.hpp>
#include <broker.hpp>
#include <codec.hpp>
#include <etcd_client.hpp>

#include <chrono>
#include <iostream>

// Message cache limits: at most 512 messages AND at most 16 MiB of
// topics + bodies, whichever is hit first. A message bigger than 16 MiB is
// served but not cached.
const size_t CACHE_SIZE = 512;
const size_t CACHE_MAX_BYTES = 16 * 1024 * 1024;

// Membership lease: etcd drops our key if we don't renew within LEASE_TTL_S.
// 2 s is etcd's effective minimum with default election settings.
const int LEASE_TTL_S = 2;
const auto LEASE_RENEW_EVERY = std::chrono::milliseconds(500);

Broker::Broker(const std::string& bindAddr, const std::string& etcdEndpoint,
               const std::string& dbSpec, const std::string& cacheAddr)
    : ctx(1),
      socket(ctx, ZMQ_ROUTER),
      db(ctx, dbSpec, etcdEndpoint),
      bindAddr(bindAddr),
      msg_cache(CACHE_SIZE, CACHE_MAX_BYTES),
      // 50 ms timeout (a hit takes ~0.1 ms); if the cache is dead, go
      // straight to the DB and look again once a second.
      shared_cache(ctx, cacheAddr, "Broker", 50, 1000) {
    std::cout << "[Broker] Binding data to " << bindAddr << "\n";
    socket.bind(bindAddr);

    std::cout << "[Broker] DB: " << db.describe() << "\n";

    if (shared_cache.enabled())
        std::cout << "[Broker] Shared cache at " << cacheAddr << "\n";

    // Register in etcd and keep the lease alive
    membership_thread = std::thread(&Broker::membership_routine, this,
                                    etcdEndpoint, bindAddr);
}

Broker::~Broker() { close(); }

void Broker::close() {
    stopRequested = true;
    if (membership_thread.joinable()) membership_thread.join();
}

void Broker::membership_routine(std::string etcdEndpoint, std::string myAddr) {
    etcd::Client etcd(etcdEndpoint);
    if (!etcd.ok()) {
        std::cerr << "[Broker] Bad etcd endpoint '" << etcdEndpoint
                  << "' (want http://host:port). Not registering.\n";
        return;
    }
    const std::string key = etcd::BROKER_PREFIX + myAddr;
    int64_t lease = 0;  // 0 = not registered
    bool warned = false;

    while (!stopRequested) {
        if (lease == 0) {
            int64_t l = 0;
            if (etcd.grant(LEASE_TTL_S, l) && etcd.put(key, myAddr, l)) {
                lease = l;
                warned = false;
                std::cout << "[Broker] Registered in etcd as " << key
                          << " (lease " << lease << ", TTL " << LEASE_TTL_S
                          << " s)\n";
            } else if (!warned) {
                std::cerr << "[Broker] etcd unreachable at " << etcdEndpoint
                          << ", retrying...\n";
                warned = true;
            }
        } else {
            int ttl = 0;
            if (!etcd.keepalive(lease, ttl)) {
                // Network blip: keep the lease and retry. If it lasts longer
                // than the TTL, etcd expires the lease and we re-register.
                if (!warned) {
                    std::cerr << "[Broker] etcd keepalive failed, retrying...\n";
                    warned = true;
                }
            } else if (ttl <= 0) {
                std::cerr << "[Broker] Lease expired, re-registering.\n";
                lease = 0;
                continue;
            } else {
                warned = false;
            }
        }
        // Sleep in small steps so shutdown is quick.
        auto until = std::chrono::steady_clock::now() + LEASE_RENEW_EVERY;
        while (!stopRequested && std::chrono::steady_clock::now() < until)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    // Clean shutdown: delete our key now instead of waiting for the TTL, so
    // gateways reroute immediately.
    if (lease != 0 && etcd.revoke(lease))
        std::cout << "[Broker] Deregistered from etcd.\n";
}

void Broker::run() {
    std::cout << "[Broker] Running...\n";
    while (!stopRequested) {
        zmq::pollitem_t items[] = {
            {static_cast<void*>(socket), 0, ZMQ_POLLIN, 0}};
        poll_nointr(items, 1, std::chrono::milliseconds(100));

        if (items[0].revents & ZMQ_POLLIN) {
            std::vector<zmq::message_t> parts;
            if (!receive_multipart(parts)) continue;

            if (parts.size() < 4) {
                std::cerr << "[Broker] Malformed msg\n";
                continue;
            }

            std::string payload(static_cast<char*>(parts[3].data()),
                                parts[3].size());
            // Process
            std::string replyStr = process_command(payload);

            // Reply
            parts[3].rebuild(replyStr.data(), replyStr.size());
            send_multipart(parts);
        }
    }
}

// Ask the DB. read = a message read (a replica may answer it); otherwise
// the master. false = no DB node answered in time.
bool Broker::query_db(const std::string& requestStr, std::string& reply,
                      bool read) {
    std::cout << "[Broker] Querying DB: " << requestStr << "\n";
    bool ok = read ? db.call_read(requestStr, reply)
                   : db.call_master(requestStr, reply);
    if (!ok && db_ok) {
        std::cerr << "[Broker] DB not answering; reporting NODB to "
                     "gateways.\n";
        db_ok = false;
        last_db_check = std::chrono::steady_clock::now();
    }
    return ok;
}

// "ERR;NotMaster" / "ERR;NotReplicated" from the DB: it's failing over or
// its replicas are down. Worth retrying, unlike a bad request.
// "ERR;StorageError": its disk refused the write; a replicated master then
// steps down, so a retry can succeed on the next one.
static bool db_unavailable(const std::string& dbResp) {
    return dbResp.rfind(RESP_ERR + DELIM + "Not", 0) == 0 ||
           dbResp == RESP_ERR + DELIM + "StorageError";
}

std::string Broker::process_command(const std::string& payload) {
    auto tokens = split(payload, DELIM);
    if (tokens.empty()) return RESP_ERR + DELIM + "Empty";

    const std::string& cmd = tokens[0];

    // 0. Readiness probe, answered right here. If this thread is stuck,
    //    the PING waits in the queue and the gateway stops routing to us
    //    even though our etcd lease is alive. If we can't reach the DB, we
    //    say so (NODB) and the gateway routes around us too.
    if (cmd == CMD_PING) {
        auto now = std::chrono::steady_clock::now();
        if (!db_ok && now - last_db_check >= std::chrono::milliseconds(300)) {
            last_db_check = now;
            if (db.master_ok()) {
                db_ok = true;
                std::cout << "[Broker] DB reachable again.\n";
            }
        }
        return RESP_PONG + (tokens.size() >= 2 ? DELIM + tokens[1] : "") +
               (db_ok ? "" : DELIM + RESP_NODB);
    }

    // --------------------------------------------------------
    // 1. PUBLISH -> Write Through (DB + Cache)
    // --------------------------------------------------------
    if (cmd == CMD_PUBLISH) {
        // Any form (codec.hpp); the current one allows ';' in the message.
        auto pub = codec::parse_publish(payload);
        if (!pub.ok) return pub.error;
        const std::string& topic = pub.topic;
        const std::string& msg = pub.msg;

        // A. Write to DB first (Source of Truth) to get the ID.
        // The DB does the dedup: it is the one place every retry passes
        // through, whichever gateway or broker carried it.
        std::string dbResp;
        if (!query_db(payload, dbResp, false)) return ERR_DB_UNAVAILABLE;

        auto dbParts = split(dbResp, DELIM);
        if (dbParts.empty() || dbParts[0] != RESP_ACK) {
            if (db_unavailable(dbResp)) return ERR_DB_UNAVAILABLE;
            // A newer instance of this producer registered: tell the client
            // as is, so it stops (retrying can't help).
            if (dbResp == ERR_FENCED) return ERR_FENCED;
            return RESP_ERR + DELIM + "DB_Write_Failed";
        }

        // DB returns ACK;ID, or ACK;ID;DUP if this (producer, seq) was
        // already stored (maybe through another broker): just acknowledge.
        if (dbParts.size() >= 3 && dbParts[2] == RESP_DUP) {
            std::cout << "   -> Duplicate publish ignored (original ID "
                      << dbParts[1] << ")\n";
            return RESP_ACK + DELIM + RESP_DUP;
        }
        std::string new_id_str = (dbParts.size() >= 2) ? dbParts[1] : "0";

        // B. Cache the message itself (Write Allocation). Key: "TOPIC;ID"
        std::string msgKey = topic + DELIM + new_id_str;
        msg_cache.put(msgKey, msg);

        std::cout << "   -> Pub Cached & Persisted. ID: " << new_id_str << "\n";
        return RESP_ACK;
    }

    // --------------------------------------------------------
    // 1b. REGISTER -> the DB master (a durable producer starting up)
    // --------------------------------------------------------
    else if (cmd == CMD_REGISTER && tokens.size() == 2) {
        std::string dbResp;
        if (!query_db(payload, dbResp, false)) return ERR_DB_UNAVAILABLE;
        if (dbResp.rfind(RESP_EPOCH + DELIM, 0) == 0) return dbResp;
        if (db_unavailable(dbResp)) return ERR_DB_UNAVAILABLE;
        return RESP_ERR + DELIM + "RegisterFailed";
    }

    // --------------------------------------------------------
    // 2. GET LATEST ID -> Shared cache -> DB
    // --------------------------------------------------------
    // Not cached in this broker: a local copy goes stale whenever another
    // broker writes to the topic (failover, failback, or two gateways
    // briefly disagreeing on the owner), and this broker can't know when.
    // The shared cache has one copy for all brokers, and the DB updates it
    // before acking each publish, so it can't miss a write.
    else if (cmd == CMD_GET_LATEST_ID && tokens.size() >= 2) {
        // A. Shared cache
        int id;
        std::string msg;
        if (shared_cache.get(tokens[1], id, msg) == CacheClient::HIT)
            return RESP_ID + DELIM + std::to_string(id);

        // B. Miss, expired, or cache down -> ask the DB (it refills the
        //    cache). DB Protocol: GET_LATEST_ID;TOPIC -> the ID, or -1
        std::string dbResp;
        if (!query_db(payload, dbResp, false)) return ERR_DB_UNAVAILABLE;
        if (dbResp.empty() || dbResp.rfind(RESP_ERR, 0) == 0)
            return ERR_DB_UNAVAILABLE;
        return RESP_ID + DELIM + dbResp;
    }

    // --------------------------------------------------------
    // 3. GET MSG BY ID -> Read Aside (Cache -> DB)
    // --------------------------------------------------------
    else if (cmd == CMD_GET_MESSAGE_BY_ID && tokens.size() >= 3) {
        std::string topic = tokens[1];
        std::string idStr = tokens[2];
        std::string key = topic + DELIM + idStr;
        std::string msgVal;

        // A. Check the local cache
        if (msg_cache.get(key, msgVal)) {
            return RESP_MSG + DELIM + msgVal;  // Hit
        }

        // B. The shared cache holds each topic's latest message, so a
        //    broker that just took over a topic can serve it without a DB
        //    scan (subscribers mostly read the latest message).
        int latestId;
        if (shared_cache.get(topic, latestId, msgVal) == CacheClient::HIT &&
            std::to_string(latestId) == idStr) {
            msg_cache.put(key, msgVal);
            return RESP_MSG + DELIM + msgVal;
        }

        // C. Miss -> Ask the DB (a replica if there are any)
        // DB Protocol: GET_MESSAGE_BY_ID;TOPIC;ID
        std::string dbResp;
        if (!query_db(payload, dbResp, true)) return ERR_DB_UNAVAILABLE;
        if (db_unavailable(dbResp)) return ERR_DB_UNAVAILABLE;

        // D. Update Cache and Return
        if (dbResp != RESP_ERR && !dbResp.empty()) {
            msg_cache.put(key, dbResp);
            return RESP_MSG + DELIM + dbResp;
        } else {
            return RESP_ERR + DELIM + "NotFound";
        }
    }

    return RESP_ERR + DELIM + "UnknownCmd";
}

bool Broker::receive_multipart(std::vector<zmq::message_t>& out_parts) {
    out_parts.clear();
    while (true) {
        zmq::message_t msg;
        if (!socket.recv(msg, zmq::recv_flags::none)) return false;
        out_parts.push_back(std::move(msg));
        if (!socket.get(zmq::sockopt::rcvmore)) break;
    }
    return true;
}

bool Broker::send_multipart(std::vector<zmq::message_t>& parts) {
    for (size_t i = 0; i < parts.size(); ++i) {
        auto flags = (i < parts.size() - 1) ? zmq::send_flags::sndmore
                                            : zmq::send_flags::none;
        socket.send(parts[i], flags);
    }
    return true;
}