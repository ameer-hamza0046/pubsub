#pragma once
// Log shipping from the master to the replicas.
//
// Protocol (master DEALER -> replica ROUTER), multipart:
//   ["APPEND;TERM;START;PREV_HASH", line, line, ...]
//     START = index of the first line; PREV_HASH = chain hash of the
//     master's first START lines. No lines = just a check.
// Replica answers one of:
//   "OK;LEN"          it now has the master's lines up to START + count
//   "MISMATCH;HINT"   its log doesn't match before START: resend from HINT
//   "STALE;TERM"      it has seen a newer master (TERM): the sender must stop
//
// Semi-synchronous: the master counts a batch of records as committed only
// after at least `min_sync` replicas have stored (and, with fsync on,
// fsynced) it, and only then acks the clients. So every acknowledged write is
// on at least two nodes. A replica checks each record's checksum first.

#include <chrono>
#include <functional>
#include <disk_node.hpp>
#include <election.hpp>
#include <map>
#include <memory>
#include <string>
#include <vector>
#include <zmq.hpp>

// --- Master side ---
class Replicator {
   public:
    using Clock = std::chrono::steady_clock;

    Replicator(zmq::context_t& ctx, SimpleDB& db, int min_sync);

    // Track exactly these peers (from etcd), with this term.
    void set_peers(const std::vector<DbPeer>& peers, int64_t term);
    void clear();  // no longer master

    // Get `lines` (the next records of the log) onto min_sync replicas
    // within the timeout. while_waiting runs after they're sent (the master
    // fsyncs its own copy meanwhile). On true the caller commits and acks.
    bool replicate(const std::vector<std::string>& lines,
                   const std::function<void()>& while_waiting);

    // Idle work: catch lagging replicas up, drop dead requests.
    void pump();

    // For the main loop's poll: one item per replica socket.
    void add_poll_items(std::vector<zmq::pollitem_t>& items);
    void handle_ready(const std::vector<zmq::pollitem_t>& items, size_t first);

    int64_t stale_term() const { return stale; }  // > 0: a replica said STALE
    size_t replica_count() const { return replicas.size(); }
    std::string status() const;  // "addr=match ..." for logs

   private:
    struct Replica {
        std::string client_addr, repl_addr;
        std::unique_ptr<zmq::socket_t> sock;
        size_t next = 0;   // next line to send
        size_t match = 0;  // lines known to match ours
        bool inflight = false;
        size_t sent_start = 0, sent_end = 0;
        Clock::time_point sent_at;
        bool failing = false;          // it replied with a storage error
        Clock::time_point retry_at{};  // don't send before this
    };

    zmq::context_t& ctx;
    SimpleDB& db;
    int min_sync;
    int64_t term = 0;
    int64_t stale = 0;
    std::map<std::string, Replica> replicas;  // by client address
    const std::vector<std::string>* pending = nullptr;  // batch in flight

    void connect(Replica& r);
    void send(Replica& r);
    void on_reply(Replica& r);
};

// --- Replica side ---
// Handle one APPEND; returns the reply. highest_term is updated.
std::string handle_append(SimpleDB& db, const std::vector<zmq::message_t>& msg,
                          int64_t& highest_term);
