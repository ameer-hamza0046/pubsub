// DB node. Two modes, chosen by its config file:
//
// Single node (no etcd line): the only DB, as before.
//
// Replicated (etcd line present): one of several DB nodes. They elect a
// master through etcd (election.hpp). The master takes writes and streams
// its log to the replicas (replication.hpp); it acks a write only after
// at least one replica has it. Replicas serve message reads (bodies never
// change, so a replica that lags is still right for what it has) and
// refuse writes and latest-ID reads with ERR;NotMaster.
//
// Group commit: requests are taken off the socket in batches (everything
// queued, up to MAX_BATCH). All writes in a batch are written together,
// sent to the replicas as one APPEND, and fsynced once (the master's fsync
// runs while the replicas store theirs). Then they're acked together. Writes
// that arrive during an fsync form the next batch, so under load the cost of
// one fsync is shared; with a single writer each write still pays one.
//
// Config, one value per line:
//   1. client address (brokers connect here), e.g. tcp://127.0.0.1:8000
//   2. shared cache address, or "-" for none
//   3. etcd endpoint (omit for single-node mode)
//   4. replication address, e.g. tcp://127.0.0.1:9000
//   5. storage file (default storage.db)
//   6. replicas that must have a write before it's acked (default 1)
//   7. fsync: "on" (default: an acked write survives a power cut) or "off"
//      (flush to the OS only: survives a process crash, ~100x faster)

#include <atomic>
#include <cache_client.hpp>
#include <codec.hpp>
#include <common.hpp>
#include <csignal>
#include <disk_node.hpp>
#include <election.hpp>
#include <iostream>
#include <memory>
#include <replication.hpp>
#include <set>
#include <string>
#include <vector>
#include <zmq.hpp>
#include <zmq_util.hpp>

std::atomic<bool> g_running(true);

void handler(int) { g_running = false; }

const size_t MAX_BATCH = 256;  // requests taken off the socket at once

int main(int argc, char** argv) {
    std::signal(SIGINT, handler);
    std::signal(SIGTERM, handler);

    std::string bindAddr = "tcp://*:8000";
    std::string cacheAddr;  // empty = no shared cache
    std::string etcdEndpoint, replAddr, storage_file = "storage.db";
    int min_sync = 1;
    bool fsync_on = true;
    const std::string disk_cfg = argc > 1 ? argv[1] : "config/disk_node.conf";

    std::vector<std::string> cfg;
    if (read_all_lines(disk_cfg, cfg)) {
        bindAddr = cfg[0];
        if (cfg.size() >= 2 && cfg[1] != "-") cacheAddr = cfg[1];
        if (cfg.size() >= 3 && cfg[2] != "-") etcdEndpoint = cfg[2];
        if (cfg.size() >= 4) replAddr = cfg[3];
        if (cfg.size() >= 5) storage_file = cfg[4];
        if (cfg.size() >= 6) min_sync = std::stoi(cfg[5]);
        if (cfg.size() >= 7) fsync_on = cfg[6] != "off";
    } else {
        std::cout << "[DB Node] Using default bind address " << bindAddr
                  << "\n";
    }
    const bool cluster = !etcdEndpoint.empty();
    if (cluster && (replAddr.empty() || bindAddr.find('*') != std::string::npos)) {
        std::cerr << "[DB Node] Replicated mode needs a replication address "
                     "(line 4) and a client address others can connect to "
                     "(line 1, no '*').\n";
        return 1;
    }

    // The log. A damaged record in the middle is fatal for a single node
    // (no other copy); a replica drops it and the master resends.
    std::unique_ptr<SimpleDB> dbp;
    try {
        dbp = std::make_unique<SimpleDB>(storage_file, fsync_on, !cluster);
    } catch (const SimpleDB::Corrupt& e) {
        std::cerr << "[DB Node] Refusing to start: " << e.what() << "\n";
        return 2;
    }
    SimpleDB& db = *dbp;
    std::atomic<size_t> log_len{db.length()};
    std::cout << "[DB Node] Log: " << storage_file << ", " << db.length()
              << " records, fsync " << (fsync_on ? "on" : "off") << "\n";

    zmq::context_t ctx(1);
    // ROUTER (brokers use REQ): many requests can wait here, so writes can
    // be committed in groups. Each reply goes back by the sender's identity.
    zmq::socket_t socket(ctx, ZMQ_ROUTER);
    std::cout << "[DB Node] Listening on " << bindAddr << "\n";
    socket.bind(bindAddr);

    // --- Shared cache: the master (or the single node) is its only writer ---
    // Retry a dead cache every 500 ms: each try can block us for 50 ms.
    CacheClient cache(ctx, cacheAddr, "DB Node", 50, 500);
    if (cache.enabled())
        std::cout << "[DB Node] Shared cache at " << cacheAddr << "\n";
    // Topics whose cache entry we failed to update. Until we fix them, the
    // cache may hold an older latest (the TTL bounds how long).
    std::set<std::string> cache_dirty;

    // Called after a write, before the ACK goes out: once a client has its
    // ACK, the cache already shows the new latest (read-your-writes).
    auto update_cache = [&](const std::string& topic) {
        int id;
        std::string msg;
        if (!cache.enabled() || !db.get_latest(topic, id, msg)) return;
        if (cache.set(topic, id, msg))
            cache_dirty.erase(topic);
        else
            cache_dirty.insert(topic);
    };
    auto flush_dirty = [&]() {
        while (!cache_dirty.empty() && cache.available()) {
            auto it = cache_dirty.begin();
            int id;
            std::string msg;
            if (db.get_latest(*it, id, msg) && !cache.set(*it, id, msg))
                break;  // still down; try again later
            cache_dirty.erase(it);
            if (cache_dirty.empty())
                std::cout << "[DB Node] Shared cache caught up.\n";
        }
    };

    // --- Replication ---
    zmq::socket_t repl(ctx, ZMQ_ROUTER);  // APPENDs from the master
    std::unique_ptr<Election> election;
    Replicator replicator(ctx, db, min_sync);
    int64_t highest_term = 0;  // biggest master term we've seen
    int64_t serving_term = 0;  // term we set up as master (0 = not master)
    if (cluster) {
        repl.bind(replAddr);
        std::cout << "[DB Node] Replicated mode: etcd " << etcdEndpoint
                  << ", replication on " << replAddr << ", acks after "
                  << min_sync << " replica(s)\n";
        election = std::make_unique<Election>(etcdEndpoint, bindAddr,
                                              replAddr, log_len);
        election->tick();  // learn the current master before serving
        election->start();
    }

    // Can we accept a write right now?
    auto can_write = [&]() {
        if (!cluster) return true;
        auto v = election->view();
        return v.role == Role::MASTER && v.term == serving_term &&
               Election::Clock::now() < v.valid_until &&
               replicator.stale_term() == 0;
    };

    long reads = 0, writes = 0, refused = 0, commits = 0, storage_errors = 0;
    std::string last_stats;
    auto next_stats = Election::Clock::now();
    const std::string NOT_MASTER = RESP_ERR + DELIM + "NotMaster";
    const std::string STORAGE_ERROR = RESP_ERR + DELIM + "StorageError";

    // The disk refused a write (full, I/O error). Nothing of the batch is
    // kept. A master that can't write must not lead: step down so a healthy
    // node takes over.
    auto storage_failure = [&]() {
        ++storage_errors;
        std::cerr << "[DB Node] Storage error: " << db.last_error()
                  << (cluster ? ". Giving up the master role." : ".") << "\n";
        if (cluster) election->resign(std::chrono::seconds(10));
        return STORAGE_ERROR;
    };

    // Store a batch of records. "" = committed, else the error reply.
    auto commit = [&](const std::vector<std::string>& lines) -> std::string {
        if (!db.write_pending(lines)) return storage_failure();
        bool synced = true;
        if (cluster) {
            // Replicas store + fsync their copy while we fsync ours.
            bool ok = replicator.replicate(lines, [&] { synced = db.sync(); });
            if (!synced) return storage_failure();  // already cut back
            if (!ok) {
                db.abort_pending();
                ++refused;
                return RESP_ERR + DELIM + "NotReplicated";
            }
            // Re-check right before acking: we may have been paused past
            // our lease while waiting.
            if (!can_write()) {
                db.abort_pending();
                return NOT_MASTER;
            }
        } else if (!db.sync()) {
            return storage_failure();
        }
        db.commit_pending();
        log_len = db.length();
        ++commits;
        return "";
    };

    struct Request {
        zmq::message_t identity;
        std::string body, reply;
        bool write = false;
    };

    // A write: decide it against committed + staged records, and stage it.
    // The reply is final only if the batch commits.
    auto stage_write = [&](Request& r, std::vector<std::string>& lines,
                           std::vector<std::string>& topics) -> std::string {
        auto parts = split(r.body, DELIM);
        if (parts[0] == CMD_REGISTER) {
            // REGISTER;PRODUCER -> EPOCH;<new epoch>;<last stored seq>
            if (parts.size() != 2 || parts[1].empty()) return RESP_ERR;
            if (!can_write()) return NOT_MASTER;
            uint64_t epoch;
            lines.push_back(db.stage_register(parts[1], epoch));
            std::cout << "[DB] Producer " << parts[1] << " registered: epoch "
                      << epoch << ", last seq " << db.last_seq(parts[1]) << "\n";
            return RESP_EPOCH + DELIM + std::to_string(epoch) + DELIM +
                   std::to_string(db.last_seq(parts[1]));
        }
        // PUBLISH, any form (codec.hpp)
        if (!can_write()) return NOT_MASTER;
        auto p = codec::parse_publish(r.body);
        if (!p.ok) return p.error;
        int id;
        if (!p.producer.empty()) {
            // Fencing: an older instance of a restarted producer may not
            // write, even a message this one hasn't sent.
            int e = db.check_epoch(p.producer, p.epoch);
            if (e < 0) {
                std::cout << "[DB] Fenced " << p.producer << " epoch "
                          << p.epoch << " (seq " << p.seq
                          << "): a newer instance registered\n";
                return ERR_FENCED;
            }
            if (e > 0) return RESP_ERR + DELIM + "UnknownEpoch";
            // Already stored (a retry): ACK;ORIGINAL_ID;DUP
            if (db.is_duplicate(p.producer, p.seq, id)) {
                std::cout << "[DB] Duplicate " << p.producer << "#" << p.seq
                          << " ignored\n";
                return RESP_ACK + DELIM + std::to_string(id) + DELIM + RESP_DUP;
            }
        }
        lines.push_back(db.stage_publish(p.topic, p.msg, p.producer, p.seq, id));
        topics.push_back(p.topic);
        return RESP_ACK + DELIM + std::to_string(id);
    };

    auto handle_read = [&](const std::string& body) -> std::string {
        auto parts = split(body, DELIM);
        const std::string& cmd = parts[0];
        // GET_LATEST;TOPIC (only the master is sure to be up to date)
        if (cmd == CMD_GET_LATEST_ID && parts.size() >= 2) {
            if (!can_write()) return NOT_MASTER;
            int id = db.get_latest_id(parts[1]);
            // A broker asks us only on a cache miss: refill it.
            if (id >= 0) update_cache(parts[1]);
            return std::to_string(id);  // Just return the number
        }
        // GET_MSG;TOPIC;ID (any node: messages never change). One read
        // through the offset index; the record's checksum is verified.
        if (cmd == CMD_GET_MESSAGE_BY_ID && parts.size() >= 3) {
            ++reads;
            std::string msg;
            if (codec::is_number(parts[2]) &&
                db.get_message(parts[1], std::stoi(parts[2]), msg))
                return msg;
            return RESP_ERR;
        }
        // Health check from a broker: are you the master?
        if (cmd == CMD_DB_PING) {
            return RESP_DB_PONG + DELIM +
                   (!cluster ? "STANDALONE"
                             : can_write() ? "MASTER" : "REPLICA");
        }
        return RESP_ERR;
    };

    auto handle_batch = [&](std::vector<Request>& batch) {
        // 1. Writes, in arrival order: staged, not stored yet.
        std::vector<std::string> lines, topics;
        for (auto& r : batch) {
            std::string cmd = r.body.substr(0, r.body.find(DELIM));
            if (cmd == CMD_PUBLISH || cmd == CMD_REGISTER) {
                r.write = true;
                r.reply = stage_write(r, lines, topics);
            }
        }
        // 2. One commit for all of them. If it fails, no write in the batch
        //    is acked (not even a DUP that pointed at a staged record).
        if (!lines.empty()) {
            std::string err = commit(lines);
            if (!err.empty()) {
                for (auto& r : batch)
                    if (r.write) r.reply = err;
            } else {
                writes += static_cast<long>(lines.size());
                std::set<std::string> seen(topics.begin(), topics.end());
                for (const auto& t : seen) update_cache(t);
            }
        }
        db.clear_stage();
        // 3. Reads, against the committed log only.
        for (auto& r : batch)
            if (!r.write) r.reply = handle_read(r.body);
        // 4. Replies, in order: [identity][""][reply]
        for (auto& r : batch) {
            socket.send(r.identity, zmq::send_flags::sndmore);
            socket.send(zmq::message_t(), zmq::send_flags::sndmore);
            socket.send(zmq::buffer(r.reply), zmq::send_flags::none);
        }
    };

    while (g_running) {
        // Follow the election: set up or tear down the master side.
        if (cluster) {
            auto v = election->view();
            if (replicator.stale_term()) {
                election->saw_term(replicator.stale_term());
                v = election->view();
            }
            if (v.highest_term > highest_term) highest_term = v.highest_term;
            if (v.role == Role::MASTER) {
                bool fresh = v.term != serving_term;
                replicator.set_peers(v.peers, v.term);
                if (fresh) {
                    serving_term = v.term;
                    std::cout << "[DB Node] Serving as master (term "
                              << v.term << ", " << db.length() << " lines, "
                              << replicator.replica_count()
                              << " replica(s)).\n";
                    // Writes acked by the old master may have missed the
                    // cache; push every topic's latest (only higher IDs
                    // are accepted, so this can't make anything older).
                    for (const auto& [topic, _] : db.topics())
                        update_cache(topic);
                }
            } else if (serving_term != 0) {
                replicator.clear();
                serving_term = 0;
            }
        }

        std::vector<zmq::pollitem_t> items = {
            {static_cast<void*>(socket), 0, ZMQ_POLLIN, 0}};
        if (cluster) {
            items.push_back({static_cast<void*>(repl), 0, ZMQ_POLLIN, 0});
            replicator.add_poll_items(items);
        }
        poll_nointr(items.data(), items.size(), std::chrono::milliseconds(50));

        if (items[0].revents & ZMQ_POLLIN) {
            // Everything queued: requests that arrived during the last
            // fsync are committed together now.
            std::vector<Request> batch;
            while (batch.size() < MAX_BATCH) {
                zmq::message_t first;
                if (!socket.recv(first, zmq::recv_flags::dontwait)) break;
                std::vector<zmq::message_t> parts;
                parts.push_back(std::move(first));
                while (parts.back().more()) {
                    zmq::message_t m;
                    if (!socket.recv(m, zmq::recv_flags::none)) break;
                    parts.push_back(std::move(m));
                }
                if (parts.size() != 3) continue;  // [identity][""][body]
                Request r;
                r.identity = std::move(parts[0]);
                r.body = parts[2].to_string();
                batch.push_back(std::move(r));
            }
            if (!batch.empty()) handle_batch(batch);
        }
        if (cluster && (items[1].revents & ZMQ_POLLIN)) {
            std::vector<zmq::message_t> msg;
            while (true) {
                zmq::message_t part;
                if (!repl.recv(part, zmq::recv_flags::dontwait)) break;
                msg.push_back(std::move(part));
                if (!repl.get(zmq::sockopt::rcvmore)) break;
            }
            if (msg.size() >= 2) {
                std::string resp = handle_append(db, msg, highest_term);
                log_len = db.length();
                election->saw_term(highest_term);
                repl.send(msg[0], zmq::send_flags::sndmore);
                repl.send(zmq::buffer(resp), zmq::send_flags::none);
            }
        }
        if (cluster) {
            replicator.handle_ready(items, 2);
            if (serving_term != 0) replicator.pump();
        }
        if (!cluster || serving_term != 0) flush_dirty();

        // One status line per second, when something changed.
        auto now = Election::Clock::now();
        if (now >= next_stats) {
            std::string s =
                std::string(!cluster ? "SINGLE" : serving_term ? "MASTER" : "REPLICA") +
                " log=" + std::to_string(db.length()) +
                " writes=" + std::to_string(writes) +
                " commits=" + std::to_string(commits) +
                " reads=" + std::to_string(reads) +
                " refused=" + std::to_string(refused) +
                " storage_errors=" + std::to_string(storage_errors) +
                (serving_term ? " replicas:" + replicator.status() : "");
            if (s != last_stats) std::cout << "[DB Node] " << s << "\n";
            last_stats = s;
            next_stats = now + std::chrono::seconds(1);
        }
    }

    if (election) election->stop();
    return 0;
}
