#include <chrono>
#include <iostream>
#include <thread>

#include "HttpApi.hpp"
#include "MasterConfig.hpp"
#include "MasterServer.hpp"

#include <stdexcept>

using namespace std::literals::chrono_literals;

int main() {
    MasterConfig config;
    try {
        config = LoadMasterConfigFromEnv();
    }
    catch (const std::invalid_argument& e) {
        std::cerr << "[MASTER] Invalid configuration: " << e.what() << "\n";
        return 1;
    }

    std::cout << "[MASTER] Starting the server on port " << config.tcpPort
              << ", chunk size " << config.chunkSize / MasterConfig::kMiB << " MiB...\n";

    MasterServer server(config);
    
    server.Start();
    std::cout << "[MASTER] The server is running and waiting for Workers\n";
    
    HttpApi api(server);
    api.Start(config.httpPort);

    while (true) {
        server.Update();
        std::this_thread::sleep_for(1ms);
    }

    return 0;
}