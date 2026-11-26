#pragma once
// The shared cache's data: topic -> its latest message (ID + body), with a
// TTL. Pure logic (no sockets), so it can be tested on its own.
//
// Rules:
//  - Only increasing IDs: a write older than the live entry is ignored.
//    IDs per topic only grow, so the biggest ID seen is the latest; a late,
//    out-of-order write can never replace a newer value with an older one.
//  - TTL counts from the last write; reads don't extend it. If an update
//    from the DB is ever lost, the stale entry dies within the TTL.

#include <chrono>
#include <string>
#include <unordered_map>

class LatestCache {
   public:
    using Clock = std::chrono::steady_clock;

    explicit LatestCache(std::chrono::milliseconds ttl) : ttl(ttl) {}

    // false = ignored because we hold a newer ID
    bool set(const std::string& topic, int id, const std::string& msg,
             Clock::time_point now) {
        auto it = entries.find(topic);
        if (it != entries.end() && now < it->second.expires &&
            id < it->second.id)
            return false;
        entries[topic] = {id, msg, now + ttl};
        return true;
    }

    bool get(const std::string& topic, Clock::time_point now, int& id,
             std::string& msg) {
        auto it = entries.find(topic);
        if (it == entries.end()) return false;
        if (now >= it->second.expires) {
            entries.erase(it);
            return false;
        }
        id = it->second.id;
        msg = it->second.msg;
        return true;
    }

    // Drop expired entries; returns how many.
    size_t sweep(Clock::time_point now) {
        size_t n = 0;
        for (auto it = entries.begin(); it != entries.end();) {
            if (now >= it->second.expires) {
                it = entries.erase(it);
                ++n;
            } else {
                ++it;
            }
        }
        return n;
    }

    size_t size() const { return entries.size(); }

   private:
    struct Entry {
        int id;
        std::string msg;
        Clock::time_point expires;
    };
    std::chrono::milliseconds ttl;
    std::unordered_map<std::string, Entry> entries;
};
