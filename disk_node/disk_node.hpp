#pragma once

#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

// The storage file is an append-only log, one record per line.
//
// Record format (v2, written since the storage hardening):
//   #2;TOPIC;ID;PRODUCER;SEQ;BASE64(MSG);CRC32
//   - the message is base64, so ';' and newlines inside it are harmless;
//   - CRC32 (hex) covers everything before the last ';', so a torn or
//     damaged record is detected when the file is loaded;
//   - PRODUCER/SEQ are empty for publishes without dedup;
//   - producer epochs are records of the reserved topic "__producer" with
//     ID = epoch and PRODUCER = the producer.
// Older records (v1, no checksum) are still read:
//   TOPIC;ID;MSG  or  TOPIC;ID;MSG;PRODUCER;SEQ  or  __producer;EPOCH;PRODUCER
//
// Everything else (latest IDs, the dedup table, epochs, the offset index) is
// an index rebuilt from the file at startup. Replication copies records
// verbatim, so a replica with the same lines has the same state.
class SimpleDB {
   public:
    // fsync_on: fdatasync before a write counts as done (survives a power
    // cut); off: data only reaches the OS page cache (survives a process
    // crash). standalone: a corrupt record in the middle of the file is fatal
    // (there is no other copy); replicated: drop it and everything after, and
    // let the master send it again.
    SimpleDB(const std::string& filename, bool fsync_on, bool standalone);
    ~SimpleDB();

    // Thrown by the constructor when the log is corrupt and can't be repaired.
    struct Corrupt : std::runtime_error {
        using std::runtime_error::runtime_error;
    };

    // --- Building a batch of writes (master or single node) ---
    // These see committed records AND records staged in the current batch,
    // so two publishes to one topic in one batch get consecutive IDs.
    // Was (producer, seq) already stored? idOut = its ID (or -1 if seq is
    // older than the producer's last one, whose ID we no longer remember).
    bool is_duplicate(const std::string& producer, uint64_t seq, int& idOut);
    // 0 = the producer's current epoch, -1 = older (fenced), 1 = newer.
    int check_epoch(const std::string& producer, uint64_t epoch);
    uint64_t last_seq(const std::string& producer);  // 0 = none
    // Build a record and stage it (counted by the calls above, not stored).
    std::string stage_publish(const std::string& topic, const std::string& msg,
                              const std::string& producer, uint64_t seq,
                              int& idOut);
    std::string stage_register(const std::string& producer, uint64_t& epochOut);
    void clear_stage();

    // --- Storing records ---
    // Two steps, so the master can fsync while replicas work:
    //   write_pending(lines)  append to the file (not indexed, not synced)
    //   sync()                fdatasync if fsync is on
    //   commit_pending()      index them: now they're part of the log
    //   abort_pending()       cut them off the file again
    // Every step returns false on an I/O error (disk full, EIO); the file is
    // then cut back to where the batch started.
    bool write_pending(const std::vector<std::string>& lines);
    bool sync();
    void commit_pending();
    void abort_pending();
    // All of it in one call (replicas). False = nothing was stored.
    bool append(const std::vector<std::string>& lines);
    const std::string& last_error() const { return error; }

    // --- The log, for replication ---
    size_t length() const { return offsets.size(); }  // committed records
    // Hash of the first n records, chained: equal hashes = equal prefixes.
    uint64_t chain_hash(size_t n) const { return n == 0 ? 0 : hashes[n - 1]; }
    static uint64_t chain(uint64_t prev, const std::string& line);
    // Up to max records starting at record `from`, verbatim.
    bool read_lines(size_t from, size_t max, std::vector<std::string>& out);
    // Keep only the first n records (drops records a new master doesn't have).
    void truncate(size_t n);
    // A record received from a master: is it intact?
    static bool check_record(const std::string& line);

    // --- Reads (committed records only) ---
    int get_latest_id(const std::string& topic);  // -1 if empty
    bool get_latest(const std::string& topic, int& id, std::string& msg);
    const std::map<std::string, int>& topics() const { return topic_counters; }
    // Through the offset index: one positioned read, not a scan.
    // Returns false if (topic, id) isn't stored.
    bool get_message(const std::string& topic, int id, std::string& msgOut);

    // Records dropped while loading (torn last record, corrupt tail).
    size_t dropped_at_load() const { return dropped; }

   private:
    std::string filename;
    bool fsync_on, standalone;
    int wfd = -1;  // O_APPEND writes
    int rfd = -1;  // positioned reads
    std::string error;
    size_t dropped = 0;

    // Index: Topic -> Max ID, and the offset index: topic -> record number
    // per ID (4 bytes per message). Messages themselves stay on disk; the
    // latest one is read through the index when the cache needs it.
    std::map<std::string, int> topic_counters;
    std::unordered_map<std::string, std::vector<uint32_t>> topic_lines;

    // Dedup index: producer -> its highest stored seq and that message's ID,
    // plus its current epoch. A client has at most one request in flight, so
    // its last seq is enough.
    struct ProducerState {
        uint64_t seq = 0;  // 0 = nothing stored yet (seqs start at 1)
        int id = -1;
        uint64_t epoch = 0;  // 0 = never registered
    };
    std::unordered_map<std::string, ProducerState> producers;

    // Staged (current batch, not stored yet)
    std::unordered_map<std::string, int> staged_ids;
    std::unordered_map<std::string, ProducerState> staged_producers;

    // Per record: byte offset where it starts, and the chained hash up to it.
    std::vector<uint64_t> offsets;
    std::vector<uint64_t> hashes;
    uint64_t file_size = 0;     // end of the committed records
    uint64_t pending_end = 0;   // end of written-but-not-committed records
    std::vector<std::string> pending;

    struct Record {
        std::string topic, producer, msg;
        long long id = 0;
        uint64_t seq = 0;
    };
    // 1 = ok, 0 = unreadable old-format line (skipped), -1 = damaged
    static int parse(const std::string& line, Record& r, bool want_msg);
    static std::string encode(const std::string& topic, long long id,
                              const std::string& producer, uint64_t seq,
                              const std::string& msg);
    ProducerState effective(const std::string& producer) const;

    void open_files();
    void load();  // (re)build every index from the file
    void index(const Record& r, size_t record_no);
    bool cut_back(uint64_t size, const char* what);
};
