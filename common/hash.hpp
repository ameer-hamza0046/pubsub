#pragma once
// Small deterministic hashes (same result in every build and on every
// machine, unlike std::hash). Used for routing and for the DB log.

#include <cstdint>
#include <string>

namespace hashing {

// FNV-1a, 64-bit.
inline uint64_t fnv1a(const std::string& s) {
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

// MurmurHash3's 64-bit finalizer: mixes every input bit into every output
// bit.
inline uint64_t mix64(uint64_t k) {
    k ^= k >> 33;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33;
    k *= 0xc4ceb9fe1a85ec53ULL;
    k ^= k >> 33;
    return k;
}

}  // namespace hashing
