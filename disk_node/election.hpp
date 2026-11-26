#pragma once
// Master election for the replicated DB, through etcd. Runs in its own
// thread; the DB's main thread reads a snapshot with view().
//
// - Every node keeps a lease (TTL 2 s) and registers itself under it.
// - The master holds DB_LEADER_KEY, attached to its lease. If it dies or
//   can't reach etcd, the lease expires and the key disappears.
// - Term = the leader key's create_revision. etcd gives every creation a
//   bigger revision, so a newer master always has a bigger term. Replicas
//   refuse writes from a smaller term (a "fencing token").
// - Election: with no master, each node posts its log length. Once EVERY
//   live node (every key under DB_NODE_PREFIX) has posted, the one with the
//   LONGEST log (ties: smallest address) takes the key. The master only
//   acks a write once a replica has it, so the longest log has every
//   acknowledged write. Waiting for all of them matters: a timer alone
//   could miss a slow node holding the only copy of an acked write.
// - A node holding off after storage errors posts its length but doesn't
//   stand; if its log is the longest, the others wait for it.
// - The master only trusts its role until last_renewal + TTL - margin.
//   After that it refuses writes even if it hasn't heard it lost, so it
//   stops before etcd can elect someone else.

#include <atomic>
#include <chrono>
#include <etcd_client.hpp>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

enum class Role { REPLICA, MASTER };

struct DbPeer {
    std::string client_addr, repl_addr;
};

class Election {
   public:
    using Clock = std::chrono::steady_clock;

    struct View {
        Role role = Role::REPLICA;
        int64_t term = 0;          // our term, when master
        int64_t highest_term = 0;  // biggest term seen anywhere
        Clock::time_point valid_until;  // master: trust the role until then
        std::string master;        // master's client address ("" = none)
        std::vector<DbPeer> peers;  // other live DB nodes
    };

    Election(const std::string& etcdEndpoint, std::string myClient,
             std::string myRepl, const std::atomic<size_t>& logLength);
    ~Election();

    void tick();  // one round (the thread calls it every 200 ms)
    void start();
    void stop();

    View view();
    // The main thread saw a newer term (a replica said STALE, or an
    // APPEND came from a newer master): stop being master now.
    void saw_term(int64_t term);
    // Our disk is failing: stop being master now, hand the leader key back,
    // and don't stand for election for `hold`.
    void resign(std::chrono::milliseconds hold);

   private:
    etcd::Client etcd;
    std::string me, myRepl;
    const std::atomic<size_t>& logLength;
    std::thread thread;
    std::atomic<bool> stopRequested{false};

    std::mutex m;
    View state;  // guarded by m
    bool resign_requested = false;   // guarded by m
    Clock::time_point hold_until{};  // guarded by m: no elections before

    int64_t lease = 0;
    Clock::time_point last_renewal_sent;
    bool candidate = false;
    bool warned = false;
    std::string waiting_for;  // last "waiting for ..." we logged

    void demote(const std::string& why);
    void run_election(bool standing);
};
