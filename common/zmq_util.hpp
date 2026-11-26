#pragma once
// zmq::poll throws zmq::error_t(EINTR) when a signal (e.g. Ctrl+C) arrives
// during the wait. Uncaught, that aborts the program instead of letting it
// shut down cleanly. This version treats it as "nothing ready", so the
// caller's loop sees its stop flag and exits normally.

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <zmq.hpp>

inline int poll_nointr(zmq::pollitem_t* items, size_t n,
                       std::chrono::milliseconds timeout) {
    try {
        return zmq::poll(items, n, timeout);
    } catch (const zmq::error_t& e) {
        if (e.num() != EINTR) throw;
        for (size_t i = 0; i < n; ++i) items[i].revents = 0;
        return 0;
    }
}
