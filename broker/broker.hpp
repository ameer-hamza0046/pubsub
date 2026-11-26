#pragma once

#include <atomic>
#include <cache_client.hpp>
#include <chrono>
#include <db_client.hpp>
#include <common.hpp>
#include <lru_cache.hpp>
#include <string>
#include <thread>
#include <vector>
#include <zmq.hpp>

class Broker {
   public:
    Broker(const std::string& bindAddr, const std::string& etcdEndpoint,
           const std::string& dbSpec, const std::string& cacheAddr);
    ~Broker();

    void run();
    void close();

   private:
    zmq::context_t ctx;
    zmq::socket_t socket;     // ROUTER (Clients/Gateway)
    DbClient db;  // the DB: one node, or a replicated cluster via etcd

    // Did our last DB call get an answer? If not, our PONGs say NODB until
    // a health check to the master succeeds (at most one every 300 ms).
    bool db_ok = true;
    std::chrono::steady_clock::time_point last_db_check;

    std::string bindAddr;
    std::atomic<bool> stopRequested{false};

    // Membership thread: keeps "/pubsub/brokers/<bindAddr>" alive in etcd
    // with a lease. If this process dies, the lease expires and every
    // gateway stops routing here.
    std::thread membership_thread;
    void membership_routine(std::string etcdEndpoint, std::string myAddr);

    // --- CACHES ---
    // 1. Local message cache: "Topic;ID" -> MessageBody. A stored message
    //    never changes, so this can't go stale.
    LRUCache<std::string, std::string> msg_cache;

    // 2. Shared cache (cache_node): topic -> latest ID + message, one copy
    //    for all brokers, written only by the DB. No local latest-ID cache:
    //    after a failover another broker may have written to the topic.
    CacheClient shared_cache;

    // Helpers
    bool receive_multipart(std::vector<zmq::message_t>& out_parts);
    bool send_multipart(std::vector<zmq::message_t>& parts);

    // Core Logic
    std::string process_command(const std::string& payload);

    // DB Helpers
    bool query_db(const std::string& requestStr, std::string& reply,
                  bool read);
};