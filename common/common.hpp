#pragma once
#include <fstream>
#include <string>
#include <vector>
#include <iostream>

// Prefixes
inline const std::string CMD_PUBLISH = "PUBLISH";
inline const std::string CMD_GET_LATEST_ID = "GET_LATEST_ID";
inline const std::string CMD_GET_MESSAGE_BY_ID = "GET_MESSAGE_BY_ID";
// Readiness probe from a gateway: "PING;<n>" -> "PONG;<n>". Answered by the
// broker's request thread without touching the DB, so a reply proves that
// thread is free to serve requests.
inline const std::string CMD_PING = "PING";
inline const std::string RESP_PONG = "PONG";
// "PONG;<n>;NODB": the broker is fine but can't reach the DB, so the
// gateway routes around it (readiness includes what it needs to serve).
inline const std::string RESP_NODB = "NODB";
// A broker's reply when the DB didn't answer (failing over, or down).
// Safe to retry: publishes carry dedup keys.
inline const std::string ERR_DB_UNAVAILABLE = "ERR;DB_Unavailable";

// Health check from a broker to a DB node: "DBPING" ->
// "DBPONG;MASTER" | "DBPONG;REPLICA" | "DBPONG;STANDALONE" (single node).
inline const std::string CMD_DB_PING = "DBPING";
inline const std::string RESP_DB_PONG = "DBPONG";

// Durable producers (a client that keeps its producer ID across restarts):
//   REGISTER;PRODUCER -> EPOCH;<new epoch>;<last stored seq of PRODUCER>
// Every start registers and gets a bigger epoch; publishes then carry it
// (PUBLISH;TOPIC;PRODUCER;EPOCH;SEQ;MSG) and the DB refuses an older epoch
// with ERR;Fenced: an old instance of the same producer (a "zombie").
// Epochs are stored in the log as lines of the reserved topic "__producer".
inline const std::string CMD_REGISTER = "REGISTER";
inline const std::string RESP_EPOCH = "EPOCH";
inline const std::string ERR_FENCED = "ERR;Fenced";
inline const std::string PRODUCER_LOG_TOPIC = "__producer";

// Shared cache (cache_node): topic -> latest message. Only the DB writes.
//   CSET;TOPIC;ID;MSG -> OK | OLD (ignored: it holds a newer ID)
//   CGET;TOPIC        -> HIT;ID;MSG | MISS
inline const std::string CMD_CACHE_SET = "CSET";
inline const std::string CMD_CACHE_GET = "CGET";
inline const std::string RESP_OK = "OK";
inline const std::string RESP_OLD = "OLD";
inline const std::string RESP_HIT = "HIT";
inline const std::string RESP_MISS = "MISS";

// Responses
inline const std::string RESP_ACK = "ACK";  // for publish confirmations
inline const std::string RESP_ID = "ID";    // for latest message ID responses
inline const std::string RESP_MSG = "MSG";  // for message retrieval responses
inline const std::string RESP_ERR = "ERR";
// Suffix on a publish reply when the DB had already stored this
// (producer, seq): "ACK;<id>;DUP" from the DB, "ACK;DUP" to the client.
inline const std::string RESP_DUP = "DUP";

// Delimiter
inline const char DELIM = ';';

// Helper functions
inline std::vector<std::string> split(const std::string& s,
                                      char delim = DELIM) {
    std::vector<std::string> v;
    std::string cur;
    for (char c : s) {
        if (c == delim) {
            v.push_back(cur);
            cur.clear();
        } else
            cur += c;
    }
    v.push_back(cur);
    return v;
}

// for reading config files
inline bool read_one_line(const std::string& filename,
                          std::string& endpointOut) {
    std::ifstream fin(filename);
    if (!fin.is_open()) return false;

    std::string line;
    if (!std::getline(fin, line)) return false;

    // trim whitespace
    line.erase(0, line.find_first_not_of(" \t\r\n"));
    line.erase(line.find_last_not_of(" \t\r\n") + 1);

    if (line.empty()) return false;

    endpointOut = line;
    return true;
}

inline bool read_all_lines(const std::string& filename,
                           std::vector<std::string>& out) {
    std::ifstream fin(filename);
    if (!fin.is_open()) return false;
    std::string line;
    while (std::getline(fin, line)) {
        line.erase(0, line.find_first_not_of(" \t\r\n"));
        line.erase(line.find_last_not_of(" \t\r\n") + 1);
        if (!line.empty()) out.push_back(line);
    }
    return !out.empty();
}
