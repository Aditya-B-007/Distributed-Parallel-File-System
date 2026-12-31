#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

#include "pfs_daemon.h"

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop.store(true); }
}  // namespace

int main(int argc, char** argv) {
    uint32_t node_id = 0;
    std::string host = "127.0.0.1";
    uint16_t port = 9000;
    std::string data_dir = "/tmp/pfs_node_0";
    std::string secret_key = "pfs-dev-shared-secret";

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--id" && i + 1 < argc) node_id = static_cast<uint32_t>(std::stoul(argv[++i]));
        else if (arg == "--host" && i + 1 < argc) host = argv[++i];
        else if (arg == "--port" && i + 1 < argc) port = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--data-dir" && i + 1 < argc) data_dir = argv[++i];
        else if (arg == "--secret" && i + 1 < argc) secret_key = argv[++i];
    }

    pfs::ClusterMap map;
    map.nodes.push_back({node_id, host, port, 100, pfs::NodeStatus::UP});

    pfs::StorageDaemon daemon(node_id, host, port, data_dir, secret_key, map);
    if (!daemon.start()) {
        std::cerr << "Failed to start pfs_daemon on " << host << ":" << port << "\n";
        return 1;
    }

    std::cout << "pfs_daemon node " << node_id << " listening on "
              << host << ":" << daemon.bound_port()
              << " (data_dir=" << data_dir << ")\n";

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    while (!g_stop.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    daemon.stop();
    return 0;
}
