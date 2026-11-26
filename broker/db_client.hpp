#pragma once
// How a broker talks to the DB.
//
// - Fixed address (single DB node): everything goes there.
// - "etcd": a replicated DB. A watcher thread reads the master and the live
//   DB nodes from etcd every 200 ms. Writes and latest-ID reads go to the
//   master; message reads go to a replica (round robin), and to the master
//   if the replica fails or doesn't have the message yet.
//
// Every call has a timeout (Lazy Pirate: a REQ socket that missed its reply
// is thrown away), so a dead DB node can't hang the broker.

#include <atomic>
#include <chrono>
#include <common.hpp>
#include <etcd_client.hpp>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <zmq.hpp>
#include <zmq_util.hpp>

class DbClient {
   public:
    using Clock = std::chrono::steady_clock;
    // Under the gateway's 600 ms PING timeout, so a dead DB makes this
    // broker answer "can't reach the DB" instead of looking stuck.
    static constexpr int TIMEOUT_MS = 450;

    DbClient(zmq::context_t& ctx, const std::string& dbSpec,
             const std::string& etcdEndpoint)
        : ctx(ctx), etcd(etcdEndpoint) {
        if (dbSpec == "etcd") {
            discover = true;
            refresh();
            watcher = std::thread([this] {
                while (!stopRequested) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(200));
                    refresh();
                }
            });
        } else {
            master = dbSpec;
        }
    }
    ~DbClient() {
        stopRequested = true;
        if (watcher.joinable()) watcher.join();
    }

    std::string describe() const {
        return discover ? "replicated, found through etcd" : master;
    }

    // Writes and latest-ID reads. false = no answer (or no master).
    bool call_master(const std::string& req, std::string& rep) {
        for (int attempt = 0; attempt < 2; ++attempt) {
            std::string addr = current_master();
            if (addr.empty()) return false;
            if (!call(addr, req, rep, TIMEOUT_MS)) return false;
            // Our view is behind (a failover just happened): look again.
            if (rep != RESP_ERR + DELIM + "NotMaster" || !discover) return true;
            refresh();
            if (current_master() == addr) return false;
        }
        return false;
    }

    // Message reads: a replica first. false = no node answered.
    bool call_read(const std::string& req, std::string& rep) {
        std::string addr = pick_replica();
        if (!addr.empty()) {
            if (call(addr, req, rep, TIMEOUT_MS)) {
                if (rep != RESP_ERR) return true;  // found it
                // Not there (yet): the replica may lag. Ask the master.
            } else {
                bad_until[addr] = Clock::now() + std::chrono::seconds(1);
            }
        }
        return call_master(req, rep);
    }

    // Is the master answering as master? (short timeout)
    bool master_ok() {
        std::string addr = current_master(), rep;
        if (addr.empty()) return false;
        return call(addr, CMD_DB_PING, rep, 150) &&
               (rep == RESP_DB_PONG + DELIM + "MASTER" ||
                rep == RESP_DB_PONG + DELIM + "STANDALONE");
    }

   private:
    zmq::context_t& ctx;
    etcd::Client etcd;
    bool discover = false;
    std::thread watcher;
    std::atomic<bool> stopRequested{false};

    std::mutex m;  // guards master, replicas
    std::string master;
    std::vector<std::string> replicas;

    // Request-thread only:
    std::map<std::string, std::unique_ptr<zmq::socket_t>> socks;
    std::map<std::string, Clock::time_point> bad_until;
    size_t rr = 0;

    std::string current_master() {
        std::lock_guard<std::mutex> lock(m);
        return master;
    }

    void refresh() {
        bool found = false;
        std::string value;
        int64_t rev, lease;
        std::vector<std::string> nodes;
        if (!etcd.get(etcd::DB_LEADER_KEY, found, value, rev, lease) ||
            !etcd.get_prefix(etcd::DB_NODE_PREFIX, nodes))
            return;  // etcd unreachable: keep the last view
        std::string newMaster = found ? split(value, DELIM)[0] : "";
        std::vector<std::string> reps;
        for (const auto& n : nodes) {
            std::string a = split(n, DELIM)[0];
            if (a != newMaster) reps.push_back(a);
        }
        std::lock_guard<std::mutex> lock(m);
        if (newMaster != master)
            std::cout << "[Broker] DB master: "
                      << (newMaster.empty() ? "(none)" : newMaster) << "\n";
        master = newMaster;
        replicas = reps;
    }

    std::string pick_replica() {
        std::vector<std::string> reps;
        {
            std::lock_guard<std::mutex> lock(m);
            reps = replicas;
        }
        auto now = Clock::now();
        for (size_t k = 0; k < reps.size(); ++k) {
            const auto& a = reps[(rr + k) % reps.size()];
            auto b = bad_until.find(a);
            if (b == bad_until.end() || now >= b->second) {
                rr = (rr + k + 1) % reps.size();
                return a;
            }
        }
        return "";
    }

    bool call(const std::string& addr, const std::string& req,
              std::string& rep, int timeout_ms) {
        auto& s = socks[addr];
        if (!s) {
            s = std::make_unique<zmq::socket_t>(ctx, ZMQ_REQ);
            s->set(zmq::sockopt::linger, 0);
            s->connect(addr);
        }
        if (s->send(zmq::buffer(req), zmq::send_flags::dontwait)) {
            zmq::pollitem_t it{static_cast<void*>(*s), 0, ZMQ_POLLIN, 0};
            poll_nointr(&it, 1, std::chrono::milliseconds(timeout_ms));
            zmq::message_t msg;
            if ((it.revents & ZMQ_POLLIN) &&
                s->recv(msg, zmq::recv_flags::none)) {
                rep = msg.to_string();
                return true;
            }
        }
        socks.erase(addr);  // missed its reply: unusable
        return false;
    }
};
