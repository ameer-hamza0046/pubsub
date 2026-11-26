// Shared cache between the brokers and the DB node: topic -> latest message.
//
// Writer: only the DB node. It sets a topic's entry after storing a publish
//   and before acking it, and again when it answers a latest-ID read (refill).
// Readers: the brokers. A miss, an expired entry or a dead cache just means
//   "ask the DB".
//
// Protocol (REQ/REP):
//   CSET;TOPIC;ID;MSG -> OK, or OLD if we already hold a newer ID
//   CGET;TOPIC        -> HIT;ID;MSG, or MISS

#include <atomic>
#include <chrono>
#include <common.hpp>
#include <csignal>
#include <iostream>
#include <latest_cache.hpp>
#include <string>
#include <vector>
#include <zmq.hpp>
#include <zmq_util.hpp>

std::atomic<bool> g_running(true);
void handler(int) { g_running = false; }

int main(int argc, char** argv) {
    std::signal(SIGINT, handler);
    std::signal(SIGTERM, handler);

    // config: line 1 bind address, line 2 TTL in ms
    const std::string config_path =
        argc > 1 ? argv[1] : "config/cache_node.conf";
    std::string bindAddr = "tcp://*:8500";
    long ttl_ms = 5000;
    std::vector<std::string> lines;
    if (read_all_lines(config_path, lines)) {
        bindAddr = lines[0];
        if (lines.size() >= 2) ttl_ms = std::stol(lines[1]);
    } else {
        std::cout << "[Cache] No " << config_path << ", using defaults.\n";
    }

    zmq::context_t ctx(1);
    zmq::socket_t socket(ctx, ZMQ_REP);
    socket.bind(bindAddr);
    std::cout << "[Cache] Listening on " << bindAddr << " (TTL " << ttl_ms
              << " ms)\n";

    using Clock = LatestCache::Clock;
    LatestCache cache{std::chrono::milliseconds(ttl_ms)};
    long hits = 0, misses = 0, sets = 0, old = 0, expired = 0;
    long printed = -1;
    auto next_report = Clock::now() + std::chrono::seconds(1);

    while (g_running) {
        zmq::pollitem_t items[] = {
            {static_cast<void*>(socket), 0, ZMQ_POLLIN, 0}};
        poll_nointr(items, 1, std::chrono::milliseconds(200));
        auto now = Clock::now();

        if (items[0].revents & ZMQ_POLLIN) {
            zmq::message_t req;
            if (!socket.recv(req, zmq::recv_flags::none)) continue;
            std::string s = req.to_string();
            auto f = split(s, DELIM);
            std::string rep = RESP_ERR;

            if (f.size() >= 4 && f[0] == CMD_CACHE_SET) {
                try {
                    int id = std::stoi(f[2]);
                    // the message is everything after the third ';'
                    std::string msg =
                        s.substr(f[0].size() + f[1].size() + f[2].size() + 3);
                    if (cache.set(f[1], id, msg, now)) {
                        ++sets;
                        rep = RESP_OK;
                    } else {
                        ++old;
                        rep = RESP_OLD;
                        std::cout << "[Cache] Ignored older " << f[1] << " id="
                                  << id << "\n";
                    }
                } catch (...) {
                }
            } else if (f.size() >= 2 && f[0] == CMD_CACHE_GET) {
                int id;
                std::string msg;
                if (cache.get(f[1], now, id, msg)) {
                    ++hits;
                    rep = RESP_HIT + DELIM + std::to_string(id) + DELIM + msg;
                } else {
                    ++misses;
                    rep = RESP_MISS;
                }
            }
            socket.send(zmq::buffer(rep), zmq::send_flags::none);
        }

        if (now >= next_report) {
            expired += cache.sweep(now);
            long total = hits + misses + sets + old + expired;
            if (total != printed) {
                std::cout << "[Cache] entries=" << cache.size()
                          << " hits=" << hits << " misses=" << misses
                          << " sets=" << sets << " ignored_old=" << old
                          << " expired=" << expired << "\n";
                printed = total;
            }
            next_report = now + std::chrono::seconds(1);
        }
    }
    return 0;
}
