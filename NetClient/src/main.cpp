#include <chrono>
#include <iostream>
#include <thread>

#include "WorkerClient.hpp"
#include "WorkerConfig.hpp"

using namespace std::literals::chrono_literals;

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
    worker.Connect(config.masterHost, config.masterPort);

    std::cout << "[WORKER] Connecting to the server...\n";

    // Wait for connection to establish
    int connAttempts = 0;
    while(!worker.IsConnected() && connAttempts < 10) {
        std::this_thread::sleep_for(500ms);
        connAttempts++;
    }
    
    if (worker.IsConnected()) {
        while (worker.IsConnected()) {
            if (worker.ShouldDisconnect()) {
                worker.Disconnect();
                break;
            }

            std::this_thread::sleep_for(200ms);
        }
    }

    return 0;
}