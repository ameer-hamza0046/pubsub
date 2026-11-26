#pragma once
// Small encoders shared by the DB, brokers, clients and the etcd client:
// base64, CRC32 (the zlib/IEEE one, so Python's zlib.crc32 agrees), topic
// validation, and parsing of PUBLISH requests.

#include <array>
#include <cctype>
#include <common.hpp>
#include <cstdint>
#include <string>

namespace codec {

inline std::string b64encode(const std::string& in) {
    static const char* t =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve((in.size() + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 2 < in.size(); i += 3) {
        uint32_t n = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8) |
                     uint8_t(in[i + 2]);
        out += t[(n >> 18) & 63];
        out += t[(n >> 12) & 63];
        out += t[(n >> 6) & 63];
        out += t[n & 63];
    }
    if (i + 1 == in.size()) {
        uint32_t n = uint8_t(in[i]) << 16;
        out += t[(n >> 18) & 63];
        out += t[(n >> 12) & 63];
        out += "==";
    } else if (i + 2 == in.size()) {
        uint32_t n = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8);
        out += t[(n >> 18) & 63];
        out += t[(n >> 12) & 63];
        out += t[(n >> 6) & 63];
        out += '=';
    }
    return out;
}

inline std::string b64decode(const std::string& in) {
    auto val = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };
    std::string out;
    uint32_t buf = 0;
    int bits = 0;
    for (char c : in) {
        int v = val(c);
        if (v < 0) continue;  // '=' padding or junk
        buf = (buf << 6) | v;
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out += char((buf >> bits) & 0xFF);
        }
    }
    return out;
}

// CRC-32 (IEEE 802.3, reflected, poly 0xEDB88320), same as zlib's crc32.
inline uint32_t crc32(const char* data, size_t n) {
    static const std::array<uint32_t, 256> table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = c & 1 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            t[i] = c;
        }
        return t;
    }();
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < n; ++i)
        c = table[(c ^ uint8_t(data[i])) & 0xFF] ^ (c >> 8);
    return c ^ 0xFFFFFFFFu;
}

// Topics are names, not data: letters, digits and . _ - :, at most 128
// characters. Anything else could break the ';' protocol. Names starting
// with "__" are reserved (e.g. "__producer" epoch records).
inline bool valid_topic(const std::string& t) {
    if (t.empty() || t.size() > 128 || t.rfind("__", 0) == 0) return false;
    for (unsigned char c : t)
        if (!(std::isalnum(c) || c == '.' || c == '_' || c == '-' || c == ':'))
            return false;
    return true;
}

// Is s a non-empty run of digits?
inline bool is_number(const std::string& s) {
    if (s.empty() || s.size() > 19) return false;
    for (unsigned char c : s)
        if (!std::isdigit(c)) return false;
    return true;
}

// A PUBLISH request, in any of its forms:
//   PUBLISH;TOPIC;PRODUCER;EPOCH;SEQ;MSG   current: MSG is everything after
//                                          the 5th ';', so it may contain ';'
//   PUBLISH;TOPIC;PRODUCER;SEQ;MSG         older (no epoch); MSG without ';'
//   PUBLISH;TOPIC;MSG                      oldest (no dedup); MSG without ';'
struct Publish {
    bool ok = false;
    std::string error;  // e.g. "ERR;BadPublish" when !ok
    std::string topic, producer, msg;
    uint64_t epoch = 0, seq = 0;  // producer empty = no dedup
};

inline Publish parse_publish(const std::string& payload) {
    Publish p;
    auto f = split(payload, DELIM);
    auto bad = [&](const std::string& why) {
        p.error = RESP_ERR + DELIM + why;
        return p;
    };
    if (f.empty() || f[0] != CMD_PUBLISH) return bad("BadPublish");
    if (f.size() >= 6 && is_number(f[3]) && is_number(f[4])) {
        size_t pos = 0;
        for (int k = 0; k < 5; ++k) pos = payload.find(DELIM, pos) + 1;
        p.topic = f[1];
        p.producer = f[2];
        p.epoch = std::stoull(f[3]);
        p.seq = std::stoull(f[4]);
        p.msg = payload.substr(pos);
        if (p.producer.empty()) return bad("BadPublish");
    } else if (f.size() == 5 && is_number(f[3])) {
        p.topic = f[1];
        p.producer = f[2];
        p.seq = std::stoull(f[3]);
        p.msg = f[4];
        if (p.producer.empty()) return bad("BadPublish");
    } else if (f.size() == 3) {
        p.topic = f[1];
        p.msg = f[2];
    } else {
        return bad("BadPublish");
    }
    if (!valid_topic(p.topic)) return bad("BadTopic");
    p.ok = true;
    return p;
}

}  // namespace codec
