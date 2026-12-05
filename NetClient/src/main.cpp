#include <chrono>
#include <iostream>
#include <thread>

#include "worker/WorkerClient.hpp"
#include "WorkerConfig.hpp"

using namespace std::literals::chrono_literals;

/**
 * Exit codes: 0 only when the Master ends the job (Server_JobFinished); 1 for an invalid
 * configuration, a Master that cannot be reached, or a connection lost during work.
 * A lost connection counts as a failure, so a restart policy such as
 * `restart: on-failure` can bring the Worker back.
 */
int main() {
    WorkerConfig config;
    try {
        config = LoadWorkerConfigFromEnv();
    }
    catch (const std::exception& e) {
        std::cerr << "[WORKER] Invalid configuration: " << e.what() << "\n";
        return 1;
    }

    WorkerClient worker;

    // false when the host name cannot be resolved; the reason is printed by Connect
    if (!worker.Connect(config.masterHost, config.masterPort)) {
        std::cerr << "[WORKER] Cannot connect to " << config.masterHost << ":" << config.masterPort << "\n";
        return 1;
    }

    std::cout << "[WORKER] Connecting to the server...\n";

    // Wait up to 10 x 500 ms for the socket to open. IsConnected() only checks that the
    // socket is open, which is already true while the connection is still being made,
    // so a refused connection usually ends in the loop below instead of here.
    constexpr int kMaxConnAttempts = 10;
    int connAttempts = 0;
    while (!worker.IsConnected() && connAttempts < kMaxConnAttempts) {
        std::this_thread::sleep_for(500ms);
        connAttempts++;
    }

    if (!worker.IsConnected()) {
        std::cerr << "[WORKER] No connection to " << config.masterHost << ":" << config.masterPort
                  << " after " << kMaxConnAttempts * 500ms / 1s << " s\n";
        return 1;
    }

    while (worker.IsConnected()) {
        if (worker.ShouldDisconnect()) {
            worker.Disconnect();
            return 0;
        }

        std::this_thread::sleep_for(200ms);
    }

    // The loop ended without Server_JobFinished: the connection was refused, or the
    // Master closed it or went down
    std::cerr << "[WORKER] No connection to the Master (refused or closed)\n";
    return 1;
}
