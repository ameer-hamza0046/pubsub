#pragma once
// Topic -> broker routing with rendezvous (highest-random-weight) hashing.
//
// Every broker gets a score for the topic; the live broker with the highest
// score owns it. Properties:
//  - When a broker dies, only its topics move, and they spread over all
//    survivors (each topic goes to its own second-highest scorer).
//  - Adding a broker moves only the topics it now wins: about 1/N of them.
//  - Deterministic: every gateway with the same broker list picks the same
//    owner, with no shared state beyond the list of live brokers.
// Pure functions, so they can be tested without sockets.

#include <cstdint>
#include <hash.hpp>
#include <string>
#include <vector>

namespace routing {

// FNV-1a (deterministic across builds, which matters when several gateways
// must agree) and MurmurHash3's finalizer; see common/hash.hpp.
using hashing::fnv1a;
using hashing::mix64;

inline uint64_t score(uint64_t topic_hash, uint64_t broker_hash) {
    return mix64(topic_hash ^ broker_hash);
}

// broker_hashes[i] = fnv1a(address of broker i); alive[i] = can take traffic.
// Returns the owner's index, or -1 if no broker is alive. Ties go to the
// lower index.
inline int pick(const std::string& topic,
                const std::vector<uint64_t>& broker_hashes,
                const std::vector<bool>& alive) {
    uint64_t th = fnv1a(topic);
    int best = -1;
    uint64_t best_score = 0;
    for (size_t i = 0; i < broker_hashes.size(); ++i) {
        if (!alive[i]) continue;
        uint64_t s = score(th, broker_hashes[i]);
        if (best == -1 || s > best_score) {
            best = static_cast<int>(i);
            best_score = s;
        }
    }
    return best;
}

}  // namespace routing
