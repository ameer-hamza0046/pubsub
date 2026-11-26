#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <codec.hpp>
#include <zmq_util.hpp>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <stdexcept>
#include <chrono>
#include <client.hpp>
#include <iostream>
#include <random>
#include <sstream>
#include <thread>

Client::Client(const std::vector<std::string>& gws,
               const std::string& stateFile)
    : ctx(1), gateways(gws), state_file(stateFile) {
    if (gateways.empty()) throw std::invalid_argument("no gateway endpoints");

    std::random_device rd;
    std::mt19937_64 rng((uint64_t(rd()) << 32) ^ rd());
    std::ostringstream id;
    id << std::hex << rng();
    producer_id = id.str();

    if (!state_file.empty()) {
        // One live client per state file on this machine. flock is held
        // until this process exits (also on a crash).
        std::string lock = state_file + ".lock";
        lock_fd = ::open(lock.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
        if (lock_fd < 0 || ::flock(lock_fd, LOCK_EX | LOCK_NB) != 0)
            throw std::runtime_error("producer state " + state_file +
                                     " is in use by another client");
        load_state();  // keeps the random ID if the file is new
        save_state();
    }

    // Start at a random gateway so clients spread across all of them.
    current = rng() % gateways.size();
    open_socket();
    std::cout << "Client connected to " << gateways[current]
              << " (producer " << producer_id
              << (state_file.empty() ? ", new each run" : ", durable: " + state_file)
              << ")" << std::endl;
}

Client::~Client() {
    close();
    if (lock_fd >= 0) ::close(lock_fd);
}

// State file: one "key=value" per line.
void Client::load_state() {
    std::ifstream in(state_file);
    std::string line;
    while (std::getline(in, line)) {
        auto eq = line.find('=');
        if (eq == std::string::npos) continue;
        std::string k = line.substr(0, eq), v = line.substr(eq + 1);
        try {
            if (k == "producer" && !v.empty()) producer_id = v;
            else if (k == "next_seq") next_seq = std::stoull(v);
            else if (k == "outbox_seq") outbox.seq = std::stoull(v);
            else if (k == "outbox_topic") outbox.topic = v;
            else if (k == "outbox_msg") outbox.msg = v;  // older files
            else if (k == "outbox_msg64") outbox.msg = codec::b64decode(v);
        } catch (...) {
        }
    }
}

// Write a new file and rename it over the old one, so a crash leaves
// either the old or the new state, never half of one.
void Client::save_state() {
    std::string tmp = state_file + ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        out << "producer=" << producer_id << "\n"
            << "next_seq=" << next_seq << "\n"
            << "outbox_seq=" << outbox.seq << "\n"
            << "outbox_topic=" << outbox.topic << "\n"
            << "outbox_msg64=" << codec::b64encode(outbox.msg) << "\n";
    }
    if (std::rename(tmp.c_str(), state_file.c_str()) != 0)
        std::cerr << "[Client] Could not save " << state_file << "\n";
}

bool Client::register_producer() {
    std::string reply;
    if (!request(CMD_REGISTER + DELIM + producer_id, reply)) return false;
    auto f = split(reply, DELIM);
    if (f.size() != 3 || f[0] != RESP_EPOCH) {
        std::cerr << "[Client] Register failed: " << reply << "\n";
        return false;
    }
    epoch = std::stoull(f[1]);
    uint64_t last = std::stoull(f[2]);
    // The DB is the truth: never reuse a seq it already has (it would
    // treat a new message as a duplicate and drop it).
    next_seq = std::max(next_seq, last + 1);
    std::cout << "[Client] Producer " << producer_id << " registered: epoch "
              << epoch << ", last stored seq " << last << std::endl;

    // Finish what the previous run was sending when it stopped.
    if (outbox.seq != 0) {
        if (outbox.seq <= last) {
            std::cout << "[Client] Outbox seq " << outbox.seq
                      << " was already stored; not resending." << std::endl;
        } else {
            std::cout << "[Client] Outbox seq " << outbox.seq
                      << " was not stored; resending it." << std::endl;
            std::string r;
            if (!send_publish(outbox.topic, outbox.msg, outbox.seq, r)) return false;
            std::cout << "[Client] Outbox seq " << outbox.seq << ": " << r
                      << std::endl;
        }
    }
    registered = true;
    save_state();
    return true;
}

bool Client::send_publish(const std::string& topic, const std::string& msg,
                          uint64_t seq, std::string& replyOut) {
    // PUBLISH;TOPIC;PRODUCER;EPOCH;SEQ;MSG: the message is everything after
    // the 5th ';', so it may contain ';'. Epoch 0 = not a durable producer.
    std::string req = CMD_PUBLISH + DELIM + topic + DELIM + producer_id +
                      DELIM + std::to_string(epoch) + DELIM +
                      std::to_string(seq) + DELIM + msg;
    if (!request(req, replyOut)) return false;
    if (replyOut == ERR_FENCED) {
        fenced_ = true;
        std::cerr << "[Client] Fenced: another instance of producer "
                  << producer_id << " registered after us (our epoch " << epoch
                  << "). This one stops publishing." << std::endl;
        return false;
    }
    auto parsed = split(replyOut, DELIM);
    return !parsed.empty() && parsed[0] == RESP_ACK;
}

void Client::open_socket() {
    socket = std::make_unique<zmq::socket_t>(ctx, ZMQ_REQ);
    // Don't keep unsent requests around after close(): we resend ourselves.
    socket->set(zmq::sockopt::linger, 0);
    socket->connect(gateways[current]);
}

bool Client::request(const std::string& req, std::string& replyOut) {
    for (int attempt = 1; attempt <= max_attempts && !closed; ++attempt) {
        socket->send(zmq::buffer(req), zmq::send_flags::none);

        zmq::pollitem_t items[] = {
            {static_cast<void*>(*socket), 0, ZMQ_POLLIN, 0}};
        poll_nointr(items, 1, std::chrono::milliseconds(timeout_ms));

        std::string why;
        if (items[0].revents & ZMQ_POLLIN) {
            zmq::message_t reply;
            if (!socket->recv(reply, zmq::recv_flags::none)) return false;
            replyOut.assign(static_cast<char*>(reply.data()), reply.size());
            // The gateway answered but sees no live broker (etcd says all
            // are gone, or its view lags), or the broker couldn't reach the
            // DB (e.g. it is electing a new master): worth retrying.
            if (replyOut.rfind(RESP_ERR + DELIM + "No active brokers", 0) == 0)
                why = "no active brokers";
            else if (replyOut == ERR_DB_UNAVAILABLE)
                why = "DB unavailable";
            else
                return true;
        } else {
            why = "no reply in " + std::to_string(timeout_ms) + " ms";
        }

        if (attempt == max_attempts) break;
        // Fail over: a REQ socket that sent without a reply can't send
        // again, so replace it and move to the next gateway.
        std::string from = gateways[current];
        current = (current + 1) % gateways.size();
        open_socket();
        std::cerr << "[Client] " << from << ": " << why << "; retrying via "
                  << gateways[current] << " (attempt " << attempt + 1 << "/"
                  << max_attempts << ")\n";
        // Back off after the first retry so a struggling system isn't
        // hammered: 0, 100, 200, 400, 800, 1000, 1000... ms. With the
        // default 9 attempts that rides out a DB failover (~3 s).
        if (attempt > 1)
            std::this_thread::sleep_for(std::chrono::milliseconds(
                std::min(100 << std::min(attempt - 2, 4), 1000)));
    }
    return false;
}

bool Client::publish(const std::string& topic, const std::string& msg) {
    if (closed || fenced_) return false;
    if (!codec::valid_topic(topic)) {
        std::cerr << "[Client] Bad topic name '" << topic
                  << "' (use letters, digits and . _ - :, not starting with __)\n";
        return false;
    }

    if (!state_file.empty()) {
        if (!registered && !register_producer()) return false;
        // Write-ahead: the outbox is on disk before the message leaves, so
        // after a crash the next run knows what may be in flight.
        uint64_t seq = next_seq++;
        outbox = {seq, topic, msg};
        save_state();
        std::string reply;
        return send_publish(topic, msg, seq, reply);
    }

    // Same seq on every retry of this publish; the DB stores it once.
    // Expected reply: ACK (or ACK;DUP if an earlier attempt already landed).
    std::string reply;
    return send_publish(topic, msg, next_seq++, reply);
}

bool Client::get_latest_message_id(const std::string& topic,
                                   int& message_idOut) {
    if (closed) return false;

    std::string replyStr;
    if (!request(CMD_GET_LATEST_ID + DELIM + topic, replyStr)) return false;
    auto parsed = split(replyStr, DELIM);
    if (parsed.size() < 2 or parsed[0] != RESP_ID) return false;
    message_idOut = std::stoi(parsed[1]);
    return true;
}

bool Client::get_message_by_id(const std::string& topic, int message_id,
                               std::string& messageOut) {
    if (closed) return false;

    std::string request_str = CMD_GET_MESSAGE_BY_ID + DELIM + topic + DELIM +
                              std::to_string(message_id);
    std::string replyStr;
    if (!request(request_str, replyStr)) return false;
    auto parsed = split(replyStr, DELIM);
    if (parsed.size() < 2 or parsed[0] != RESP_MSG) return false;

    // The message is everything after "MSG;" (it may contain ';').
    messageOut = replyStr.substr(RESP_MSG.size() + 1);
    return true;
}

void Client::close() {
    if (!closed.exchange(true)) {
        std::cout << "Closing client socket...\n";
        socket.reset();
        ctx.close();
    }
}
