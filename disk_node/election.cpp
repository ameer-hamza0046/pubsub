#include <algorithm>
#include <charconv>
#include <common.hpp>
#include <election.hpp>
#include <iostream>
#include <map>

const int LEASE_TTL_S = 2;
// The master stops trusting its role this long before its lease could
// expire in etcd, to allow for delays between it and etcd.
const auto TRUST_MARGIN = std::chrono::milliseconds(500);
const auto TICK = std::chrono::milliseconds(200);
// How long a candidate waits before reading the others' log lengths. Every
// node polls every 200 ms, so usually all live ones have posted by then;
// if one hasn't, we don't decide (see run_election).
const auto CANDIDATE_WAIT = std::chrono::milliseconds(300);

Election::Election(const std::string& etcdEndpoint, std::string myClient,
                   std::string myRepl, const std::atomic<size_t>& logLength)
    : etcd(etcdEndpoint),
      me(std::move(myClient)),
      myRepl(std::move(myRepl)),
      logLength(logLength) {}

Election::~Election() { stop(); }

void Election::start() {
    thread = std::thread([this] {
        while (!stopRequested) {
            auto until = Clock::now() + TICK;
            while (!stopRequested && Clock::now() < until)
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            if (!stopRequested) tick();
        }
        // Clean shutdown: give up the lease (and the leader key) now, so
        // the others don't wait for it to expire.
        if (lease != 0) etcd.revoke(lease);
    });
}

void Election::stop() {
    stopRequested = true;
    if (thread.joinable()) thread.join();
}

Election::View Election::view() {
    std::lock_guard<std::mutex> lock(m);
    return state;
}

void Election::saw_term(int64_t term) {
    std::lock_guard<std::mutex> lock(m);
    if (term <= state.highest_term) return;
    state.highest_term = term;
    if (state.role == Role::MASTER && term > state.term) {
        state.role = Role::REPLICA;
        std::cout << "[DB Node] Stepping down: a newer master exists (term "
                  << term << ").\n";
    }
}

void Election::resign(std::chrono::milliseconds hold) {
    std::lock_guard<std::mutex> lock(m);
    resign_requested = true;
    hold_until = Clock::now() + hold;
    if (state.role == Role::MASTER)
        std::cout << "[DB Node] Stepping down: storage errors.\n";
    state.role = Role::REPLICA;
    state.master.clear();
}

void Election::demote(const std::string& why) {
    std::lock_guard<std::mutex> lock(m);
    if (state.role == Role::MASTER)
        std::cout << "[DB Node] Stepping down: " << why << ".\n";
    state.role = Role::REPLICA;
    state.master.clear();
}

void Election::tick() {
    // 1. Our lease and registration
    if (lease == 0) {
        int64_t l;
        if (etcd.grant(LEASE_TTL_S, l) &&
            etcd.put(etcd::DB_NODE_PREFIX + me, me + DELIM + myRepl, l)) {
            lease = l;
            last_renewal_sent = Clock::now();
            warned = false;
            std::cout << "[DB Node] Registered in etcd (lease " << lease
                      << ")\n";
        } else {
            if (!warned)
                std::cerr << "[DB Node] etcd unreachable, retrying...\n";
            warned = true;
            return;
        }
    } else {
        auto sent = Clock::now();
        int ttl = 0;
        if (etcd.keepalive(lease, ttl)) {
            if (ttl <= 0) {
                lease = 0;
                candidate = false;
                demote("our etcd lease expired");
                return;
            }
            last_renewal_sent = sent;
            warned = false;
        } else if (!warned) {
            // Keep going: if this lasts, valid_until passes and we stop
            // taking writes on our own.
            std::cerr << "[DB Node] etcd keepalive failed, retrying...\n";
            warned = true;
        }
    }

    // 2. Who is the master?
    bool found = false;
    std::string value;
    int64_t term = 0, keyLease = 0;
    if (!etcd.get(etcd::DB_LEADER_KEY, found, value, term, keyLease)) return;

    bool holding;
    {
        std::lock_guard<std::mutex> lock(m);
        holding = resign_requested || Clock::now() < hold_until;
        resign_requested = false;
    }

    if (found) {
        auto f = split(value, DELIM);
        // etcd calls are made after the lock is released: the main thread
        // reads view() on every request and mustn't wait on the network.
        enum { NOTHING, GIVE_BACK, CLEAR_OLD } todo = NOTHING;
        {
            std::lock_guard<std::mutex> lock(m);
            if (term > state.highest_term) state.highest_term = term;
            if (f[0] == me && keyLease == lease && holding) {
                // We resigned (storage errors): give the key back so another
                // node can be elected.
                todo = GIVE_BACK;
                state.role = Role::REPLICA;
                state.master.clear();
            } else if (f[0] == me && keyLease == lease) {
                state.role = Role::MASTER;
                state.term = term;
                state.master = me;
                state.valid_until =
                    last_renewal_sent + std::chrono::seconds(LEASE_TTL_S) -
                    TRUST_MARGIN;
            } else if (f[0] == me) {
                // Left by an earlier run of this node (we hold its address,
                // so that process is gone). Remove it instead of waiting 2 s.
                todo = CLEAR_OLD;
            } else {
                if (state.role == Role::MASTER)
                    std::cout << "[DB Node] Stepping down: " << f[0]
                              << " is master.\n";
                state.role = Role::REPLICA;
                if (state.master != f[0])
                    std::cout << "[DB Node] Master is " << f[0] << " (term "
                              << term << "). I am a replica.\n";
                state.master = f[0];
            }
        }
        if (todo == GIVE_BACK &&
            etcd.delete_if_lease(etcd::DB_LEADER_KEY, lease))
            std::cout << "[DB Node] Gave up the leader key.\n";
        else if (todo == CLEAR_OLD)
            etcd.delete_if_lease(etcd::DB_LEADER_KEY, keyLease);
    } else {
        demote("the leader key is gone");
        // While holding we still post our log length (others must hear
        // from every live node), but we don't stand.
        run_election(!holding);
    }
    if (found && candidate) {
        etcd.del(etcd::DB_CANDIDATE_PREFIX + me);
        candidate = false;
        waiting_for.clear();
    }

    // 3. The other live DB nodes
    std::vector<std::string> nodes;
    if (etcd.get_prefix(etcd::DB_NODE_PREFIX, nodes)) {
        std::vector<DbPeer> peers;
        for (const auto& n : nodes) {
            auto f = split(n, DELIM);
            if (f.size() == 2 && f[0] != me) peers.push_back({f[0], f[1]});
        }
        std::lock_guard<std::mutex> lock(m);
        state.peers = peers;
    }
}

// Parse "<log length>;<client addr>[;<1|0 standing>]".
static bool parse_candidate(const std::string& v, std::string& addr,
                            size_t& len, bool& standing) {
    auto f = split(v, DELIM);
    if (f.size() < 2 || f[1].empty()) return false;
    auto r = std::from_chars(f[0].data(), f[0].data() + f[0].size(), len);
    if (r.ec != std::errc() || r.ptr != f[0].data() + f[0].size())
        return false;
    addr = f[1];
    standing = f.size() < 3 || f[2] != "0";
    return true;
}

void Election::run_election(bool standing) {
    size_t len = logLength.load();
    if (!etcd.put(etcd::DB_CANDIDATE_PREFIX + me,
                  std::to_string(len) + DELIM + me + DELIM +
                      (standing ? "1" : "0"),
                  lease))
        return;
    candidate = true;
    if (!standing) return;
    auto until = Clock::now() + CANDIDATE_WAIT;
    while (!stopRequested && Clock::now() < until)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

    std::vector<std::string> cands, nodes;
    if (!etcd.get_prefix(etcd::DB_CANDIDATE_PREFIX, cands) ||
        !etcd.get_prefix(etcd::DB_NODE_PREFIX, nodes))
        return;
    std::map<std::string, std::pair<size_t, bool>> posted;  // addr -> len, standing
    for (const auto& c : cands) {
        std::string addr;
        size_t l;
        bool st;
        if (parse_candidate(c, addr, l, st)) posted[addr] = {l, st};
    }

    // Decide only once every live node has posted. A node that is slow to
    // post may hold the only copy of an acknowledged write; electing
    // without it would lose that write. (A node that dies drops out of
    // DB_NODE_PREFIX when its lease expires, so this doesn't wait forever.)
    std::string missing;
    for (const auto& n : nodes) {
        auto f = split(n, DELIM);
        if (!f.empty() && !f[0].empty() && !posted.count(f[0])) {
            missing = f[0];
            break;
        }
    }
    if (!missing.empty()) {
        if (waiting_for != "post:" + missing)
            std::cout << "[DB Node] Election: waiting for " << missing
                      << " to post its log length.\n";
        waiting_for = "post:" + missing;
        return;
    }

    // The longest log among the nodes standing (ties: smallest address).
    // If a node that isn't standing has a longer log than all of them,
    // wait for it: electing a shorter log could lose acknowledged writes.
    size_t longest = 0, bestLen = 0;
    std::string best;
    for (const auto& [addr, c] : posted) {
        longest = std::max(longest, c.first);
        if (c.second &&
            (best.empty() || c.first > bestLen ||
             (c.first == bestLen && addr < best))) {
            bestLen = c.first;
            best = addr;
        }
    }
    if (best.empty() || bestLen < longest) {
        if (waiting_for != "longest")
            std::cout << "[DB Node] Election: the longest log (" << longest
                      << " lines) is on a node that isn't standing; waiting "
                         "for it.\n";
        waiting_for = "longest";
        return;
    }
    if (best != me) {
        if (waiting_for != best)
            std::cout << "[DB Node] Election: " << best
                      << " has the longest log (" << bestLen << " lines, mine "
                      << len << "); waiting for it.\n";
        waiting_for = best;
        return;
    }

    bool created = false;
    int64_t term = 0;
    if (!etcd.create(etcd::DB_LEADER_KEY, me + DELIM + myRepl, lease, created,
                     term) ||
        !created)
        return;
    std::lock_guard<std::mutex> lock(m);
    state.role = Role::MASTER;
    state.term = term;
    if (term > state.highest_term) state.highest_term = term;
    state.master = me;
    state.valid_until = last_renewal_sent +
                        std::chrono::seconds(LEASE_TTL_S) - TRUST_MARGIN;
    std::cout << "[DB Node] Elected master (term " << term << ", log length "
              << len << ").\n";
}
