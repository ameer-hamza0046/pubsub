#pragma once
// Minimal etcd v3 client over etcd's HTTP/JSON gateway (POST /v3/...).
// Plain POSIX sockets, no extra libraries. Only what membership needs:
// leases (grant / keepalive / revoke), put, and a prefix range read.
//
// etcd encodes keys and values as base64 and 64-bit integers as JSON strings.

#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cctype>
#include <codec.hpp>
#include <cstdint>
#include <regex>
#include <string>
#include <vector>

namespace etcd {

// Key prefix under which every live broker registers "<prefix><addr>" = addr.
inline const std::string BROKER_PREFIX = "/pubsub/brokers/";

// DB cluster. Every live DB node: "<DB_NODE_PREFIX><client addr>" =
// "client addr;replication addr". The master: DB_LEADER_KEY = the same
// value; the key's create_revision is the master's term. During an
// election each candidate posts "<DB_CANDIDATE_PREFIX><client addr>" =
// "log length;client addr". All are attached to the node's lease.
inline const std::string DB_NODE_PREFIX = "/pubsub/db/nodes/";
inline const std::string DB_LEADER_KEY = "/pubsub/db/leader";
inline const std::string DB_CANDIDATE_PREFIX = "/pubsub/db/candidates/";

// base64 lives in codec.hpp (the DB uses it too).
using codec::b64decode;
using codec::b64encode;

class Client {
   public:
    // endpoint: "http://host:port"
    explicit Client(const std::string& endpoint, int timeout_ms = 500)
        : timeout_ms(timeout_ms) {
        std::smatch m;
        static const std::regex rx(R"(^http://([^:/]+):(\d+)/?$)");
        if (std::regex_match(endpoint, m, rx)) {
            host = m[1];
            port = m[2];
            valid = true;
        }
    }

    bool ok() const { return valid; }

    // Ask for a lease that expires unless renewed within ttl seconds.
    bool grant(int ttl, int64_t& leaseOut) {
        std::string resp;
        if (!post("/v3/lease/grant",
                  "{\"TTL\":\"" + std::to_string(ttl) + "\"}", resp))
            return false;
        std::string id;
        if (!field(resp, "ID", id)) return false;
        leaseOut = std::stoll(id);
        return true;
    }

    // Attach key=value to the lease: etcd deletes it when the lease expires.
    bool put(const std::string& key, const std::string& value,
             int64_t lease) {
        std::string resp;
        return post("/v3/kv/put",
                    "{\"key\":\"" + b64encode(key) + "\",\"value\":\"" +
                        b64encode(value) + "\",\"lease\":\"" +
                        std::to_string(lease) + "\"}",
                    resp);
    }

    // Renew the lease. Returns false on a network/HTTP error. ttlOut = 0
    // means the lease no longer exists (it expired or was revoked).
    bool keepalive(int64_t lease, int& ttlOut) {
        std::string resp;
        if (!post("/v3/lease/keepalive",
                  "{\"ID\":\"" + std::to_string(lease) + "\"}", resp))
            return false;
        std::string ttl;
        ttlOut = field(resp, "TTL", ttl) ? std::stoi(ttl) : 0;
        return true;
    }

    // Delete the lease and every key attached to it, right now.
    bool revoke(int64_t lease) {
        std::string resp;
        return post("/v3/lease/revoke",
                    "{\"ID\":\"" + std::to_string(lease) + "\"}", resp);
    }

    // Values of all keys that start with prefix.
    bool get_prefix(const std::string& prefix,
                    std::vector<std::string>& valuesOut) {
        std::string end = prefix;
        end.back() = char(end.back() + 1);  // "/a/" -> "/a0": the range end
        std::string resp;
        if (!post("/v3/kv/range",
                  "{\"key\":\"" + b64encode(prefix) + "\",\"range_end\":\"" +
                      b64encode(end) + "\"}",
                  resp))
            return false;
        valuesOut.clear();
        static const std::regex rx(R"#("value"\s*:\s*"([^"]*)")#");
        for (std::sregex_iterator it(resp.begin(), resp.end(), rx), stop;
             it != stop; ++it)
            valuesOut.push_back(b64decode((*it)[1]));
        return true;
    }

    // Read one key. found=false if it doesn't exist. createRev: the etcd
    // revision at which the key was created; every re-creation gets a
    // bigger one. lease: the lease it's attached to (0 = none).
    bool get(const std::string& key, bool& found, std::string& value,
             int64_t& createRev, int64_t& lease) {
        std::string resp;
        if (!post("/v3/kv/range", "{\"key\":\"" + b64encode(key) + "\"}",
                  resp))
            return false;
        std::string v, cr, l;
        found = resp.find("\"kvs\"") != std::string::npos &&
                field(resp, "create_revision", cr);
        if (!found) return true;
        value = field(resp, "value", v) ? b64decode(v) : "";
        createRev = std::stoll(cr);
        lease = field(resp, "lease", l) ? std::stoll(l) : 0;
        return true;
    }

    // Create key=value attached to lease, only if the key doesn't exist
    // (one atomic transaction). created=true if we made it; revOut is then
    // the key's create_revision.
    bool create(const std::string& key, const std::string& value,
                int64_t lease, bool& created, int64_t& revOut) {
        std::string k = b64encode(key), resp;
        std::string body =
            "{\"compare\":[{\"key\":\"" + k +
            "\",\"target\":\"CREATE\",\"result\":\"EQUAL\","
            "\"create_revision\":\"0\"}],\"success\":[{\"request_put\":{"
            "\"key\":\"" + k + "\",\"value\":\"" + b64encode(value) +
            "\",\"lease\":\"" + std::to_string(lease) + "\"}}]}";
        if (!post("/v3/kv/txn", body, resp)) return false;
        created = resp.find("\"succeeded\":true") != std::string::npos;
        std::string rev;
        revOut = field(resp, "revision", rev) ? std::stoll(rev) : 0;
        return true;
    }

    // Delete key, but only while it is still attached to `lease`.
    bool delete_if_lease(const std::string& key, int64_t lease) {
        std::string k = b64encode(key), resp;
        return post("/v3/kv/txn",
                    "{\"compare\":[{\"key\":\"" + k +
                        "\",\"target\":\"LEASE\",\"result\":\"EQUAL\","
                        "\"lease\":\"" + std::to_string(lease) +
                        "\"}],\"success\":[{\"request_delete_range\":{"
                        "\"key\":\"" + k + "\"}}]}",
                    resp);
    }

    bool del(const std::string& key) {
        std::string resp;
        return post("/v3/kv/deleterange",
                    "{\"key\":\"" + b64encode(key) + "\"}", resp);
    }

   private:
    std::string host, port;
    bool valid = false;
    int timeout_ms;

    // "name":"value" (etcd sends numbers as strings). First match wins.
    static bool field(const std::string& json, const std::string& name,
                      std::string& out) {
        std::smatch m;
        std::regex rx("\"" + name + "\"\\s*:\\s*\"([^\"]*)\"");
        if (!std::regex_search(json, m, rx)) return false;
        out = m[1];
        return true;
    }

    // One HTTP/1.1 POST with "Connection: close"; the body is everything
    // after the headers (de-chunked if needed). True only for status 200.
    bool post(const std::string& path, const std::string& body,
              std::string& respBody) {
        if (!valid) return false;
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0)
            return false;

        int fd = -1;
        timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
        for (addrinfo* a = res; a; a = a->ai_next) {
            fd = ::socket(a->ai_family, a->ai_socktype, a->ai_protocol);
            if (fd < 0) continue;
            // On Linux SO_SNDTIMEO also bounds connect().
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
            if (::connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
            ::close(fd);
            fd = -1;
        }
        freeaddrinfo(res);
        if (fd < 0) return false;

        std::string req = "POST " + path + " HTTP/1.1\r\nHost: " + host +
                          ":" + port +
                          "\r\nContent-Type: application/json\r\n"
                          "Content-Length: " +
                          std::to_string(body.size()) +
                          "\r\nConnection: close\r\n\r\n" + body;
        for (size_t sent = 0; sent < req.size();) {
            ssize_t n = ::send(fd, req.data() + sent, req.size() - sent,
                               MSG_NOSIGNAL);
            if (n <= 0) {
                ::close(fd);
                return false;
            }
            sent += n;
        }

        std::string raw;
        char buf[4096];
        while (true) {
            ssize_t n = ::recv(fd, buf, sizeof buf, 0);
            if (n == 0) break;  // server closed: response complete
            if (n < 0) {        // timeout or error
                ::close(fd);
                return false;
            }
            raw.append(buf, n);
        }
        ::close(fd);

        size_t hdr_end = raw.find("\r\n\r\n");
        if (raw.compare(0, 9, "HTTP/1.1 ") != 0 || hdr_end == std::string::npos)
            return false;
        int status = std::atoi(raw.c_str() + 9);
        std::string headers = raw.substr(0, hdr_end);
        for (auto& c : headers) c = std::tolower(static_cast<unsigned char>(c));
        std::string rest = raw.substr(hdr_end + 4);

        if (headers.find("transfer-encoding: chunked") != std::string::npos) {
            respBody.clear();
            size_t pos = 0;
            while (pos < rest.size()) {
                size_t eol = rest.find("\r\n", pos);
                if (eol == std::string::npos) return false;
                size_t len = std::stoul(rest.substr(pos, eol - pos), nullptr, 16);
                if (len == 0) break;
                if (eol + 2 + len > rest.size()) return false;
                respBody.append(rest, eol + 2, len);
                pos = eol + 2 + len + 2;  // skip chunk data + CRLF
            }
        } else {
            respBody = rest;
        }
        return status == 200;
    }
};

}  // namespace etcd
