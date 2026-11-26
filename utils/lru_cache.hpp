#pragma once

#include <list>
#include <string>
#include <unordered_map>
#include <utility>

// Bytes an entry counts for: the characters of a string key or value,
// sizeof() for anything else. Bookkeeping (list and hash nodes, about
// 100 bytes per entry) isn't counted; the entry-count limit bounds that.
inline size_t lru_bytes(const std::string& s) { return s.size(); }
template <typename T>
size_t lru_bytes(const T&) {
    return sizeof(T);
}

// LRU cache with two limits: at most `capacity` entries and at most
// `max_bytes` bytes of keys + values (0 = no byte limit). When either is
// exceeded, the least recently used entries are evicted. An entry bigger
// than max_bytes on its own is not cached at all: it would evict everything
// else and still not fit.
template <typename Key, typename Value>
class LRUCache {
   public:
    explicit LRUCache(size_t capacity, size_t max_bytes = 0)
        : capacity(capacity), max_bytes(max_bytes) {}

    // Returns true if found, and populates valueOut
    // Also moves the item to the front (Most Recently Used)
    bool get(const Key& key, Value& valueOut) {
        auto it = cache_map.find(key);
        if (it == cache_map.end()) {
            return false;
        }

        // Move this node to the front of the list
        lru_list.splice(lru_list.begin(), lru_list, it->second);
        valueOut = it->second->second;
        return true;
    }

    void put(const Key& key, const Value& value) {
        size_t cost = lru_bytes(key) + lru_bytes(value);

        // Replacing an entry: drop the old one first
        auto it = cache_map.find(key);
        if (it != cache_map.end()) erase(it);

        if (capacity == 0 || (max_bytes != 0 && cost > max_bytes)) return;

        // Push front
        lru_list.push_front({key, value});
        cache_map[key] = lru_list.begin();
        used_bytes += cost;

        // Evict LRU (back of list) until both limits hold
        while (cache_map.size() > capacity ||
               (max_bytes != 0 && used_bytes > max_bytes)) {
            erase(cache_map.find(lru_list.back().first));
        }
    }

    size_t size() const { return cache_map.size(); }
    size_t bytes() const { return used_bytes; }

   private:
    using List = std::list<std::pair<Key, Value>>;

    size_t capacity;
    size_t max_bytes;
    size_t used_bytes = 0;
    // Doubly linked list of <Key, Value>
    List lru_list;
    // Map of Key -> List Iterator
    std::unordered_map<Key, typename List::iterator> cache_map;

    void erase(typename std::unordered_map<Key,
                                           typename List::iterator>::iterator it) {
        used_bytes -= lru_bytes(it->second->first) + lru_bytes(it->second->second);
        lru_list.erase(it->second);
        cache_map.erase(it);
    }
};
