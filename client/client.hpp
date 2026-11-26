#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include <zmq.hpp>

#include <common.hpp>

// Client with gateway failover ("Lazy Pirate" from the ZeroMQ guide):
// each request waits at most timeout_ms; on no reply it closes the REQ
// socket (a REQ socket is stuck after an unanswered send), moves to the
// next gateway and resends. Publishes carry (producer_id, seq) so the DB
// can drop the duplicates that retries create.
//
// Producer identity:
// - No state file: a random producer ID per run. Retries within this run
//   are deduplicated; after a crash and restart it's a new producer.
// - With a state file: a durable producer. The ID, the next seq and the
//   message being sent (a one-entry outbox, written before sending) live in
//   the file. On start it registers with the DB, which returns a new epoch
//   and this producer's last stored seq: if the message in the outbox isn't
//   stored, it is resent with the same seq, so a crash mid-publish never
//   duplicates or loses an accepted publish. The epoch fences an older
//   instance still running somewhere (ERR;Fenced). A lock file stops two
//   clients on one machine from sharing a state file.
//   The file is replaced atomically (rename) but not fsynced: it survives a
//   client crash, not a power cut.
class Client {
   public:
    explicit Client(const std::vector<std::string>& gateways,
                    const std::string& state_file = "");
    explicit Client(const std::string& endpoint)
        : Client(std::vector<std::string>{endpoint}) {}
    ~Client();

    void close();

    bool publish(const std::string& topic, const std::string& msg);
    bool get_latest_message_id(const std::string& topic, int& message_idOut);
    bool get_message_by_id(const std::string& topic, int message_id,
                           std::string& messageOut);

    // A newer instance of this durable producer took over: every publish
    // from this one now fails.
    bool fenced() const { return fenced_; }
    const std::string& producer() const { return producer_id; }

    // Tuning: per-attempt reply timeout, and attempts before giving up.
    int timeout_ms = 1000;
    int max_attempts = 9;  // ~4.5 s of backoff: outlasts a DB failover

   private:
    zmq::context_t ctx;
    std::unique_ptr<zmq::socket_t> socket;  // REQ to gateways[current]
    std::vector<std::string> gateways;
    size_t current = 0;
    std::atomic<bool> closed{false};

    // Random per Client instance, unless loaded from the state file.
    std::string producer_id;
    uint64_t next_seq = 1;

    // Durable producer (state_file set)
    std::string state_file;
    int lock_fd = -1;
    bool registered = false;
    uint64_t epoch = 0;
    std::atomic<bool> fenced_{false};
    struct Outbox {  // the last publish handed to the network
        uint64_t seq = 0;  // 0 = empty
        std::string topic, msg;
    } outbox;

    void load_state();
    void save_state();
    // REGISTER: new epoch + last stored seq; finish the outbox if needed.
    bool register_producer();
    bool send_publish(const std::string& topic, const std::string& msg,
                      uint64_t seq, std::string& replyOut);

    void open_socket();
    // Send req and wait for a reply, failing over between gateways.
    bool request(const std::string& req, std::string& replyOut);
};
