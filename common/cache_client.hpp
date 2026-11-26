#pragma once
// Talks to the shared cache (cache_node). Used by the DB node (the only
// writer) and by brokers (readers).
//
// The cache is an optimization, never a dependency: if it doesn't answer
// within timeout_ms we drop the socket (a REQ socket that missed a reply is
// stuck) and report DOWN without trying again for retry_after_ms. So a dead
// cache costs one short timeout per retry period, not one per request.

#include <chrono>
#include <common.hpp>
#include <iostream>
#include <memory>
#include <string>
#include <zmq.hpp>
#include <zmq_util.hpp>

class CacheClient {
   public:
    enum Result { HIT, MISS, DOWN };

    // addr empty = no cache configured (every call returns MISS/false)
    CacheClient(zmq::context_t& ctx, std::string addr, std::string who,
                int timeout_ms, int retry_after_ms)
        : ctx(ctx),
          addr(std::move(addr)),
          who(std::move(who)),
          timeout(timeout_ms),
          retry_after(retry_after_ms) {}

    bool enabled() const { return !addr.empty(); }
    // false while backing off after a timeout
    bool available() const {
        return enabled() && std::chrono::steady_clock::now() >= down_until;
    }

    Result get(const std::string& topic, int& id, std::string& msg) {
        if (!enabled()) return MISS;
        std::string rep;
        if (!call(CMD_CACHE_GET + DELIM + topic, rep)) return DOWN;
        auto f = split(rep, DELIM);  // HIT;ID;MSG
        if (f.size() < 3 || f[0] != RESP_HIT) return MISS;
        try {
            id = std::stoi(f[1]);
        } catch (...) {
            return MISS;
        }
        msg = rep.substr(f[0].size() + f[1].size() + 2);
        return HIT;
    }

    // true = the cache now holds this ID or a newer one
    bool set(const std::string& topic, int id, const std::string& msg) {
        std::string rep;
        return call(CMD_CACHE_SET + DELIM + topic + DELIM +
                        std::to_string(id) + DELIM + msg,
                    rep) &&
               (rep == RESP_OK || rep == RESP_OLD);
    }

   private:
    zmq::context_t& ctx;
    std::string addr, who;
    std::chrono::milliseconds timeout, retry_after;
    std::unique_ptr<zmq::socket_t> sock;
    std::chrono::steady_clock::time_point down_until{};
    bool down = false;

    bool call(const std::string& req, std::string& rep) {
        if (!available()) return false;
        if (!sock) {
            sock = std::make_unique<zmq::socket_t>(ctx, ZMQ_REQ);
            sock->set(zmq::sockopt::linger, 0);
            sock->connect(addr);
        }
        if (sock->send(zmq::buffer(req), zmq::send_flags::dontwait)) {
            zmq::pollitem_t it{static_cast<void*>(*sock), 0, ZMQ_POLLIN, 0};
            poll_nointr(&it, 1, timeout);
            zmq::message_t m;
            if ((it.revents & ZMQ_POLLIN) &&
                sock->recv(m, zmq::recv_flags::none)) {
                rep = m.to_string();
                if (down) {
                    std::cout << "[" << who << "] Shared cache is back.\n";
                    down = false;
                }
                return true;
            }
        }
        sock.reset();
        down_until = std::chrono::steady_clock::now() + retry_after;
        if (!down) {
            std::cout << "[" << who << "] Shared cache not answering ("
                      << addr << "); using the DB, retrying every "
                      << retry_after.count() << " ms.\n";
            down = true;
        }
        return false;
    }
};
