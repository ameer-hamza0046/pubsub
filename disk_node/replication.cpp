#include <zmq_util.hpp>
#include <common.hpp>
#include <iostream>
#include <replication.hpp>
#include <sstream>

// The master waits this long for a replica before refusing a write. Well
// under the broker's DB timeout (450 ms); a local round trip is ~0.2 ms.
const auto REPL_TIMEOUT = std::chrono::milliseconds(250);
// A request unanswered this long is dropped and resent on a new socket.
const auto INFLIGHT_TIMEOUT = std::chrono::milliseconds(1000);
const size_t BATCH = 500;  // lines per APPEND when catching up
// Even with nothing to send, check each replica this often: a replica that
// restarted (or dropped damaged records) answers MISMATCH and catches up.
const auto CHECK_EVERY = std::chrono::milliseconds(1000);

inline const std::string CMD_APPEND = "APPEND";
inline const std::string RESP_MISMATCH = "MISMATCH";
inline const std::string RESP_STALE = "STALE";

Replicator::Replicator(zmq::context_t& ctx, SimpleDB& db, int min_sync)
    : ctx(ctx), db(db), min_sync(min_sync) {}

void Replicator::connect(Replica& r) {
    r.sock = std::make_unique<zmq::socket_t>(ctx, ZMQ_DEALER);
    r.sock->set(zmq::sockopt::linger, 0);
    r.sock->connect(r.repl_addr);
    r.inflight = false;
}

void Replicator::set_peers(const std::vector<DbPeer>& peers, int64_t t) {
    if (t != term) {  // new term: start over
        replicas.clear();
        term = t;
        stale = 0;
    }
    std::map<std::string, std::string> want;
    for (const auto& p : peers) want[p.client_addr] = p.repl_addr;
    for (auto it = replicas.begin(); it != replicas.end();) {
        auto w = want.find(it->first);
        if (w == want.end() || w->second != it->second.repl_addr) {
            std::cout << "[DB Node] Replica " << it->first << " left.\n";
            it = replicas.erase(it);
        } else {
            ++it;
        }
    }
    for (const auto& [client, repl] : want) {
        if (replicas.count(client)) continue;
        Replica& r = replicas[client];
        r.client_addr = client;
        r.repl_addr = repl;
        r.next = db.length();  // optimistic; a MISMATCH moves it back
        connect(r);
        std::cout << "[DB Node] Replica " << client << " joined.\n";
        send(r);  // a check: tells us where it is
    }
}

void Replicator::clear() {
    replicas.clear();
    term = 0;
    stale = 0;
}

void Replicator::send(Replica& r) {
    size_t len = db.length();
    if (r.next > len) r.next = len;
    std::vector<std::string> lines;
    db.read_lines(r.next, BATCH, lines);
    if (pending && r.next + lines.size() == len)  // then the batch in flight
        for (size_t k = 0; k < pending->size() && lines.size() < BATCH; ++k)
            lines.push_back((*pending)[k]);

    std::string head = CMD_APPEND + DELIM + std::to_string(term) + DELIM +
                       std::to_string(r.next) + DELIM +
                       std::to_string(db.chain_hash(r.next));
    bool ok = r.sock->send(zmq::buffer(head),
                           lines.empty() ? zmq::send_flags::dontwait
                                         : zmq::send_flags::dontwait |
                                               zmq::send_flags::sndmore)
                  .has_value();
    for (size_t i = 0; ok && i < lines.size(); ++i) {
        auto flags = zmq::send_flags::dontwait;
        if (i + 1 < lines.size()) flags = flags | zmq::send_flags::sndmore;
        ok = r.sock->send(zmq::buffer(lines[i]), flags).has_value();
    }
    if (!ok) {  // queue full: start over on a fresh socket later
        connect(r);
        return;
    }
    r.inflight = true;
    r.sent_start = r.next;
    r.sent_end = r.next + lines.size();
    r.sent_at = Clock::now();
}

void Replicator::on_reply(Replica& r) {
    zmq::message_t m;
    if (!r.sock->recv(m, zmq::recv_flags::dontwait)) return;
    auto f = split(m.to_string(), DELIM);
    r.inflight = false;
    if (f.size() < 2) return;
    // Lines beyond what we've committed (plus the batch in flight) don't
    // count: a reply can arrive after a replicate() gave up.
    size_t valid = db.length() + (pending ? pending->size() : 0);
    if (f[0] == RESP_OK) {
        r.match = std::min(r.sent_end, valid);
        r.next = r.match;
    } else if (f[0] == RESP_MISMATCH) {
        r.next = std::min<size_t>(std::stoull(f[1]), r.sent_start);
        r.match = std::min(r.match, r.next);
    } else if (f[0] == RESP_STALE) {
        stale = std::stoll(f[1]);
    } else {
        // The replica couldn't store it (its disk is full, or a record
        // arrived damaged). Don't hammer it: try again in a second.
        if (!r.failing)
            std::cerr << "[DB Node] Replica " << r.client_addr
                      << " can't store records: " << m.to_string() << "\n";
        r.failing = true;
        r.retry_at = Clock::now() + std::chrono::seconds(1);
        return;
    }
    r.failing = false;
}

bool Replicator::replicate(const std::vector<std::string>& lines,
                           const std::function<void()>& while_waiting) {
    if (min_sync <= 0) {  // async: pump() ships them later
        while_waiting();
        return true;
    }
    size_t target = db.length() + lines.size();
    pending = &lines;
    auto ready = [&](Replica& r) {
        return !r.inflight && r.next < target && Clock::now() >= r.retry_at;
    };
    for (auto& [_, r] : replicas)
        if (ready(r)) send(r);
    // The replicas write and fsync the batch while we fsync our own copy.
    while_waiting();

    auto deadline = Clock::now() + REPL_TIMEOUT;
    bool ok = false;
    while (!stale) {
        int acked = 0;
        for (auto& [_, r] : replicas) acked += r.match >= target;
        if (acked >= min_sync) {
            ok = true;
            break;
        }
        auto now = Clock::now();
        if (now >= deadline || replicas.empty()) break;

        std::vector<zmq::pollitem_t> items;
        add_poll_items(items);
        poll_nointr(items.data(), items.size(),
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      deadline - now) +
                      std::chrono::milliseconds(1));
        handle_ready(items, 0);
        for (auto& [_, r] : replicas)
            if (ready(r)) send(r);
    }
    pending = nullptr;
    if (!ok) {  // nobody may count the lines we didn't commit
        for (auto& [_, r] : replicas) {
            r.next = std::min(r.next, target - 1);
            r.match = std::min(r.match, target - 1);
        }
    }
    return ok;
}

void Replicator::pump() {
    auto now = Clock::now();
    for (auto& [_, r] : replicas) {
        if (r.inflight && now - r.sent_at > INFLIGHT_TIMEOUT) {
            connect(r);  // drop it; resend below
            r.next = r.match;
        }
        if (!r.inflight && now >= r.retry_at &&
            (r.next < db.length() || now - r.sent_at >= CHECK_EVERY))
            send(r);
    }
}

void Replicator::add_poll_items(std::vector<zmq::pollitem_t>& items) {
    for (auto& [_, r] : replicas)
        items.push_back({static_cast<void*>(*r.sock), 0, ZMQ_POLLIN, 0});
}

void Replicator::handle_ready(const std::vector<zmq::pollitem_t>& items,
                              size_t first) {
    size_t i = first;
    for (auto& [_, r] : replicas) {
        if (i < items.size() && (items[i].revents & ZMQ_POLLIN)) on_reply(r);
        ++i;
    }
}

std::string Replicator::status() const {
    std::ostringstream o;
    for (const auto& [addr, r] : replicas) o << " " << addr << "=" << r.match;
    return o.str();
}

std::string handle_append(SimpleDB& db, const std::vector<zmq::message_t>& msg,
                          int64_t& highest_term) {
    // msg[0] = sender identity (ROUTER), msg[1] = header, msg[2..] = lines
    if (msg.size() < 2) return RESP_ERR;
    auto h = split(msg[1].to_string(), DELIM);
    if (h.size() != 4 || h[0] != CMD_APPEND) return RESP_ERR;
    int64_t term = std::stoll(h[1]);
    size_t start = std::stoull(h[2]);
    uint64_t prev = std::stoull(h[3]);

    // Fencing: never take writes from an older master.
    if (term < highest_term) return RESP_STALE + DELIM + std::to_string(highest_term);
    highest_term = term;

    if (start > db.length())  // we're missing lines before START
        return RESP_MISMATCH + DELIM + std::to_string(db.length());
    if (db.chain_hash(start) != prev)  // our history differs before START
        return RESP_MISMATCH + DELIM + std::to_string(start - 1);

    // Check every record before touching the log (a damaged one would be
    // stored forever otherwise; the master will resend).
    for (size_t k = 2; k < msg.size(); ++k)
        if (!SimpleDB::check_record(msg[k].to_string()))
            return RESP_ERR + DELIM + "DamagedRecord";

    size_t i = start, k = 2;
    for (; k < msg.size() && i < db.length(); ++k, ++i) {
        std::string line = msg[k].to_string();
        // Already have a record here: keep it if it's the same, else the
        // master's version wins and ours (never acked) goes.
        if (SimpleDB::chain(db.chain_hash(i), line) == db.chain_hash(i + 1))
            continue;
        std::cout << "[DB Node] Dropping " << db.length() - i
                  << " record(s) the master doesn't have (from record " << i
                  << ").\n";
        db.truncate(i);
        break;
    }
    std::vector<std::string> fresh;
    for (; k < msg.size(); ++k) fresh.push_back(msg[k].to_string());
    // One write and one fsync for the whole batch, before we say OK.
    if (!db.append(fresh)) {
        std::cerr << "[DB Node] Can't store replicated records: "
                  << db.last_error() << "\n";
        return RESP_ERR + DELIM + "StorageError";
    }
    return RESP_OK + DELIM + std::to_string(db.length());
}
