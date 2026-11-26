#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <codec.hpp>
#include <common.hpp>
#include <cstdio>
#include <cstring>
#include <disk_node.hpp>
#include <fstream>
#include <hash.hpp>
#include <iostream>
#include <string>
#include <vector>

static const std::string V2 = "#2";
static const uint32_t NO_RECORD = UINT32_MAX;
enum { DAMAGED = -1, UNREADABLE_V1 = 0, OK_RECORD = 1 };

SimpleDB::SimpleDB(const std::string& filename, bool fsync_on, bool standalone)
    : filename(filename), fsync_on(fsync_on), standalone(standalone) {
    std::cout << "[DB] Indexing existing data...\n";
    load();
}

SimpleDB::~SimpleDB() {
    if (wfd >= 0) ::close(wfd);
    if (rfd >= 0) ::close(rfd);
}

uint64_t SimpleDB::chain(uint64_t prev, const std::string& line) {
    return hashing::mix64(prev * 31 + hashing::fnv1a(line));
}

static std::string crc_hex(const char* data, size_t n) {
    char buf[9];
    std::snprintf(buf, sizeof buf, "%08x", codec::crc32(data, n));
    return buf;
}

std::string SimpleDB::encode(const std::string& topic, long long id,
                             const std::string& producer, uint64_t seq,
                             const std::string& msg) {
    std::string body = V2 + DELIM + topic + DELIM + std::to_string(id) +
                       DELIM + producer + DELIM +
                       (seq ? std::to_string(seq) : "") + DELIM +
                       codec::b64encode(msg);
    return body + DELIM + crc_hex(body.data(), body.size());
}

static bool to_int(const std::string& s, size_t from, size_t to, long long& out) {
    if (from >= to) return false;
    auto res = std::from_chars(s.data() + from, s.data() + to, out);
    return res.ec == std::errc() && res.ptr == s.data() + to;
}

// OK_RECORD, DAMAGED (a v2 record whose checksum or shape is wrong), or
// UNREADABLE_V1 (an old-format line we can't parse: skipped as before).
// want_msg = false skips decoding the message (loading the log only needs
// topic, ID and producer).
int SimpleDB::parse(const std::string& line, Record& r, bool want_msg) {
    if (line.compare(0, V2.size() + 1, V2 + DELIM) == 0) {
        // #2;TOPIC;ID;PRODUCER;SEQ;BASE64;CRC: find the 6 delimiters
        size_t d[6];
        d[0] = V2.size();
        for (int k = 1; k < 6; ++k) {
            d[k] = line.find(DELIM, d[k - 1] + 1);
            if (d[k] == std::string::npos) return DAMAGED;
        }
        if (line.size() != d[5] + 9 || line.find(DELIM, d[5] + 1) != std::string::npos)
            return DAMAGED;
        if (line.compare(d[5] + 1, 8, crc_hex(line.data(), d[5])) != 0) return DAMAGED;
        long long id, seq = 0;
        if (!to_int(line, d[1] + 1, d[2], id)) return DAMAGED;
        if (d[4] > d[3] + 1 && !to_int(line, d[3] + 1, d[4], seq)) return DAMAGED;
        r.topic.assign(line, d[0] + 1, d[1] - d[0] - 1);
        r.producer.assign(line, d[2] + 1, d[3] - d[2] - 1);
        r.id = id;
        r.seq = static_cast<uint64_t>(seq);
        if (want_msg) r.msg = codec::b64decode(line.substr(d[4] + 1, d[5] - d[4] - 1));
        return OK_RECORD;
    }
    auto f = split(line, DELIM);  // v1
    try {
        if (f.size() < 3) return UNREADABLE_V1;
        r.topic = f[0];
        r.id = std::stoll(f[1]);
        if (r.topic == PRODUCER_LOG_TOPIC) {
            r.producer = f[2];
            return OK_RECORD;
        }
        r.msg = f[2];
        if (f.size() >= 5) {
            r.producer = f[3];
            r.seq = std::stoull(f[4]);
        }
        return OK_RECORD;
    } catch (...) {
        return UNREADABLE_V1;
    }
}

bool SimpleDB::check_record(const std::string& line) {
    Record r;
    return parse(line, r, false) != DAMAGED;
}

void SimpleDB::open_files() {
    if (wfd >= 0) ::close(wfd);
    if (rfd >= 0) ::close(rfd);
    wfd = ::open(filename.c_str(), O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC,
                 0644);
    rfd = ::open(filename.c_str(), O_RDONLY | O_CLOEXEC);
    if (wfd < 0)
        std::cerr << "[DB] Cannot open " << filename << " for writing: "
                  << std::strerror(errno) << " (writes will be refused)\n";
}

void SimpleDB::load() {
    if (wfd >= 0) ::close(wfd);
    if (rfd >= 0) ::close(rfd);
    wfd = rfd = -1;
    topic_counters.clear();
    topic_lines.clear();
    producers.clear();
    clear_stage();
    offsets.clear();
    hashes.clear();
    pending.clear();
    file_size = 0;
    dropped = 0;

    std::ifstream file(filename, std::ios::binary);
    std::string line;
    while (file.is_open() && std::getline(file, line)) {
        bool torn = file.eof();  // last line without '\n': cut short
        Record r;
        int st = parse(line, r, false);
        if (torn || st == DAMAGED) {
            bool last = torn || file.peek() == EOF;
            size_t after = 0;
            std::string rest;
            while (std::getline(file, rest)) ++after;
            if (!last && standalone)
                throw Corrupt("record " + std::to_string(length()) + " of " +
                              filename +
                              " is damaged (bad checksum), with " +
                              std::to_string(after) +
                              " records after it, and a single node has no "
                              "other copy. Restore the file or remove the "
                              "damaged lines by hand.");
            if (last)
                std::cout << "[DB] Dropping a torn last record (a write cut "
                             "short; it was never acknowledged).\n";
            else
                std::cout << "[DB] Record " << length()
                          << " is damaged (bad checksum): dropping it and the "
                          << after
                          << " after it; the master will send them again.\n";
            dropped = 1 + after;
            file.close();
            if (::truncate(filename.c_str(), file_size) != 0)
                std::cerr << "[DB] Could not truncate " << filename << "\n";
            break;
        }
        offsets.push_back(file_size);
        hashes.push_back(chain(chain_hash(offsets.size() - 1), line));
        file_size += line.size() + 1;
        if (st == OK_RECORD) index(r, offsets.size() - 1);
    }
    pending_end = file_size;
    open_files();
}

// Update the in-RAM indexes for one stored record.
void SimpleDB::index(const Record& r, size_t record_no) {
    if (r.topic == PRODUCER_LOG_TOPIC) {
        auto& st = producers[r.producer];
        st.epoch = std::max<uint64_t>(st.epoch, r.id);
        return;
    }
    int id = static_cast<int>(r.id);
    // Keep track of the highest ID seen for this topic
    int& latest = topic_counters[r.topic];
    if (id >= latest) latest = id;
    if (id >= 0) {  // offset index: ID -> record number
        auto& v = topic_lines[r.topic];
        if (static_cast<size_t>(id) >= v.size()) v.resize(id + 1, NO_RECORD);
        v[id] = static_cast<uint32_t>(record_no);
    }
    if (!r.producer.empty()) {
        auto& st = producers[r.producer];
        if (r.seq > st.seq) {
            st.seq = r.seq;
            st.id = id;
        }
    }
}

// --- Staging ---

SimpleDB::ProducerState SimpleDB::effective(const std::string& p) const {
    auto s = staged_producers.find(p);
    if (s != staged_producers.end()) return s->second;
    auto c = producers.find(p);
    return c == producers.end() ? ProducerState{} : c->second;
}

bool SimpleDB::is_duplicate(const std::string& producer, uint64_t seq,
                            int& idOut) {
    ProducerState st = effective(producer);
    if (seq == 0 || seq > st.seq) return false;
    idOut = seq == st.seq ? st.id : -1;
    return true;
}

int SimpleDB::check_epoch(const std::string& producer, uint64_t epoch) {
    uint64_t current = effective(producer).epoch;
    return epoch < current ? -1 : epoch > current ? 1 : 0;
}

uint64_t SimpleDB::last_seq(const std::string& producer) {
    return effective(producer).seq;
}

std::string SimpleDB::stage_publish(const std::string& topic,
                                    const std::string& msg,
                                    const std::string& producer, uint64_t seq,
                                    int& idOut) {
    auto s = staged_ids.find(topic);
    auto c = topic_counters.find(topic);
    int last = s != staged_ids.end() ? s->second
               : c != topic_counters.end() ? c->second
                                          : -1;
    idOut = last + 1;
    staged_ids[topic] = idOut;
    if (!producer.empty()) {
        ProducerState st = effective(producer);
        st.seq = seq;
        st.id = idOut;
        staged_producers[producer] = st;
    }
    return encode(topic, idOut, producer, seq, msg);
}

std::string SimpleDB::stage_register(const std::string& producer,
                                     uint64_t& epochOut) {
    ProducerState st = effective(producer);
    epochOut = st.epoch + 1;
    st.epoch = epochOut;
    staged_producers[producer] = st;
    return encode(PRODUCER_LOG_TOPIC, epochOut, producer, 0, "");
}

void SimpleDB::clear_stage() {
    staged_ids.clear();
    staged_producers.clear();
}

// --- Storing ---

bool SimpleDB::cut_back(uint64_t size, const char* what) {
    if (wfd >= 0 && ::ftruncate(wfd, size) == 0) return true;
    std::cerr << "[DB] Could not cut " << filename << " back after a failed "
              << what << ": " << std::strerror(errno) << "\n";
    return false;
}

bool SimpleDB::write_pending(const std::vector<std::string>& lines) {
    error.clear();
    std::string buf;
    for (const auto& l : lines) {
        buf += l;
        buf += '\n';
    }
    if (wfd < 0) {
        error = "storage file not open";
        return false;
    }
    size_t done = 0;
    while (done < buf.size()) {
        ssize_t n = ::write(wfd, buf.data() + done, buf.size() - done);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            // Disk full (ENOSPC), file too big (EFBIG), I/O error (EIO)...
            // Cut off whatever part of the batch made it, so the file ends
            // on a whole committed record.
            error = std::string("write failed: ") +
                    std::strerror(n < 0 ? errno : ENOSPC);
            cut_back(file_size, "write");
            return false;
        }
        done += static_cast<size_t>(n);
    }
    pending = lines;
    pending_end = file_size + buf.size();
    return true;
}

bool SimpleDB::sync() {
    if (!fsync_on || pending.empty()) return true;
    if (::fdatasync(wfd) == 0) return true;
    // After a failed fsync the kernel may already have thrown the dirty
    // pages away (PostgreSQL's "fsyncgate", 2018): don't trust them.
    error = std::string("fdatasync failed: ") + std::strerror(errno);
    abort_pending();
    return false;
}

void SimpleDB::commit_pending() {
    for (const auto& line : pending) {
        offsets.push_back(file_size);
        hashes.push_back(chain(chain_hash(offsets.size() - 1), line));
        file_size += line.size() + 1;
        Record r;
        if (parse(line, r, false) == OK_RECORD) index(r, offsets.size() - 1);
    }
    pending.clear();
    pending_end = file_size;
}

void SimpleDB::abort_pending() {
    cut_back(file_size, "batch");
    pending.clear();
    pending_end = file_size;
}

bool SimpleDB::append(const std::vector<std::string>& lines) {
    if (lines.empty()) return true;
    if (!write_pending(lines) || !sync()) return false;
    commit_pending();
    return true;
}

void SimpleDB::truncate(size_t n) {
    if (n >= length()) return;
    if (wfd >= 0) ::close(wfd);
    if (rfd >= 0) ::close(rfd);
    wfd = rfd = -1;
    if (::truncate(filename.c_str(), offsets[n]) != 0)
        std::cerr << "[DB] Could not truncate " << filename << "\n";
    load();  // rebuild the indexes from what's left
}

bool SimpleDB::read_lines(size_t from, size_t max,
                          std::vector<std::string>& out) {
    out.clear();
    if (from >= length()) return true;
    std::ifstream reader(filename, std::ios::binary);
    if (!reader.is_open()) return false;
    reader.seekg(offsets[from]);
    std::string line;
    while (out.size() < max && from + out.size() < length() &&
           std::getline(reader, line))
        out.push_back(line);
    return true;
}

// --- Reads ---

int SimpleDB::get_latest_id(const std::string& topic) {
    auto it = topic_counters.find(topic);
    return it == topic_counters.end() ? -1 : it->second;
}

bool SimpleDB::get_latest(const std::string& topic, int& id,
                          std::string& msg) {
    auto it = topic_counters.find(topic);
    if (it == topic_counters.end()) return false;
    id = it->second;
    return get_message(topic, id, msg);  // one read through the index
}

bool SimpleDB::get_message(const std::string& topic, int id,
                           std::string& msgOut) {
    if (topic.rfind("__", 0) == 0 || id < 0) return false;  // reserved
    auto it = topic_lines.find(topic);
    if (it == topic_lines.end() || static_cast<size_t>(id) >= it->second.size())
        return false;
    uint32_t no = it->second[id];
    if (no == NO_RECORD || no >= offsets.size() || rfd < 0) return false;
    uint64_t start = offsets[no];
    uint64_t end = no + 1 < offsets.size() ? offsets[no + 1] : file_size;
    std::string buf(end - start, '\0');
    ssize_t n = ::pread(rfd, buf.data(), buf.size(), start);
    if (n != static_cast<ssize_t>(buf.size())) return false;
    if (!buf.empty() && buf.back() == '\n') buf.pop_back();
    Record r;  // parsing also checks the checksum, so bit rot shows up here
    if (parse(buf, r, true) != OK_RECORD || r.topic != topic || r.id != id) {
        std::cerr << "[DB] Record " << no << " failed its check on read\n";
        return false;
    }
    msgOut = r.msg;
    return true;
}
