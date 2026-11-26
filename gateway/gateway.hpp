#pragma once

#include <atomic>
#include <chrono>
#include <etcd_client.hpp>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include <zmq.hpp>

// Track the state of each broker
struct BackendNode {
    std::string address;
    bool active;  // = registered in etcd (its lease is alive): liveness

    // Readiness: does its request thread answer a PING through the real
    // request path? Written only by the run() thread.
    bool ready = false;
    bool ping_outstanding = false;
    uint64_t ping_seq = 0;   // seq of our newest PING
    int good_pongs = 0;      // on-time replies in a row while not ready
    std::chrono::steady_clock::time_point first_unanswered;  // oldest ping
    std::chrono::steady_clock::time_point last_sent;
    std::chrono::steady_clock::time_point last_pong;
};

class Gateway {
   public:
    Gateway(const std::string& listenAddr,
            const std::vector<std::string>& brokers,
            const std::string& etcdEndpoint);
    ~Gateway();

    void run();
    void close();

   private:
    zmq::context_t ctx;

    zmq::socket_t frontend;               // ROUTER
    std::vector<zmq::socket_t> backends;  // DEALERs

    // --- FAULT TOLERANCE MEMBERS ---
    // Liveness comes from etcd, not from this gateway's own heartbeats, so
    // every gateway sees the same set of live brokers and routes alike.
    etcd::Client etcd;
    std::thread membership_thread;
    bool etcd_down = false;               // membership thread only
    std::set<std::string> warned_unknown;  // membership thread only
    std::mutex registry_mutex;  // Protects access to node_states

    // Parallel vector to 'backends'. Index i in backends matches index i here.
    std::vector<BackendNode> node_states;
    // Helper to find index by address
    std::map<std::string, int> address_to_index;
    // fnv1a(address) per broker, for rendezvous scores. Fixed after the ctor.
    std::vector<uint64_t> broker_hashes;
    // -------------------------------

    std::string listenAddr;
    std::vector<std::string> brokerAddrs;

    std::atomic<bool> stopRequested{false};

    // Modified to return -1 if no brokers available
    int choose_backend_index(const std::vector<zmq::message_t>& parts);

    // Readiness probes (run() thread only: it owns the DEALER sockets)
    void probe_backends();
    void on_pong(size_t i, uint64_t seq, bool db_ok);

    // Background poller: reads the live set from etcd every 200 ms
    void membership_watcher();
    bool refresh_membership();

    // Helpers
    bool receive_multipart(zmq::socket_t& sock,
                           std::vector<zmq::message_t>& out_parts);
    bool send_multipart(zmq::socket_t& sock,
                        std::vector<zmq::message_t>& parts);
};