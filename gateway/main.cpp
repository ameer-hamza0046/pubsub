#include <atomic>
#include <common.hpp>
#include <csignal>
#include <gateway.hpp>
#include <iostream>
#include <thread>

std::atomic<bool> g_running(true);

void handler(int) {
    g_running = false;
    std::cout << "\n[MAIN] Caught signal, exiting...\n";
}

int main(int argc, char** argv) {
    std::signal(SIGINT, handler);
    std::signal(SIGTERM, handler);

    // Run several gateways by giving each its own config (own listen port):
    //   ./gateway                      -> config/gateway.conf
    //   ./gateway config/gateway2.conf
    const std::string config_file = argc > 1 ? argv[1] : "config/gateway.conf";

    std::vector<std::string> lines;
    if (!read_all_lines(config_file, lines) or lines.size() < 3) {
        std::cerr << "[MAIN] Warning: could not read config file: "
                  << config_file << "\n";
        return 1;
    }

    // Line 1: listenAddr, where clients connect
    // Line 2: etcd endpoint, where brokers register (http://host:port)
    // Lines 3+: brokers. Every gateway must list the same brokers in the
    //           same order: the order decides which broker owns a topic.
    auto const listenAddr = lines[0];
    auto const etcdEndpoint = lines[1];
    lines.erase(lines.begin(), lines.begin() + 2); // Remove first two lines

    Gateway gw(listenAddr, lines, etcdEndpoint);

    // Run in a thread or main loop
    std::thread gw_thread([&gw]() { gw.run(); });

    while (g_running) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    std::cout << "[Main] Stopping gateway...\n";
    gw.close();
    gw_thread.join();
    return 0;
}
