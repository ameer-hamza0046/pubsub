#include <atomic>
#include <broker.hpp>
#include <common.hpp>
#include <csignal>
#include <iostream>
#include <thread>
#include <vector>

std::atomic<bool> g_running(true);

void handler(int) {
    g_running = false;
    std::cout << "\n[MAIN] Caught signal, exiting...\n";
}

int main(int argc, char** argv) {
    std::signal(SIGINT, handler);
    std::signal(SIGTERM, handler);

    // 1. Broker Data Port (Default 7001)
    std::string bindPort = "tcp://127.0.0.1:7001";
    if (argc > 1) {
        std::string arg = argv[1];
        bindPort = "tcp://127.0.0.1:" + arg;
    }

    // 2. Load Configs (optional 2nd arg: another config file)
    const std::string config_path = argc > 2 ? argv[2] : "config/broker.conf";
    std::string etcdEndpoint = "http://127.0.0.1:2379";

    std::vector<std::string> lines;
    if (!read_all_lines(config_path, lines)) {
        std::cerr << "[MAIN] Could not read config file: " << config_path
                  << ", using defaults.\n";
    }
    // Line 1: etcd endpoint (membership registry)
    if (lines.size() >= 1) {
        etcdEndpoint = lines[0];
    }

    // 3. DB: "etcd" = a replicated DB found through etcd, or the address
    //    of a single DB node.
    std::string dbNodeEndpoint =
        lines.size() >= 2 ? lines[1] : "tcp://127.0.0.1:8000";

    // Line 3 (optional): shared cache (cache_node). Without it every
    // latest-ID read goes to the DB.
    std::string cacheEndpoint = lines.size() >= 3 ? lines[2] : "";

    std::cout << "--- Broker Configuration ---\n"
              << "Listen Addr:   " << bindPort << "\n"
              << "etcd:          " << etcdEndpoint << "\n"
              << "DB Node:       " << dbNodeEndpoint << "\n"
              << "Shared cache:  "
              << (cacheEndpoint.empty() ? "(none)" : cacheEndpoint) << "\n"
              << "----------------------------\n";

    Broker broker(bindPort, etcdEndpoint, dbNodeEndpoint, cacheEndpoint);

    std::thread broker_thread([&broker]() { broker.run(); });

    while (g_running) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    broker.close();
    broker_thread.join();

    return 0;
}