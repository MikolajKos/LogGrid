#include <chrono>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>

#include "api/HttpApi.hpp"
#include "engine/MasterServer.hpp"
#include "MasterConfig.hpp"
#include "metrics/SessionMetricsObserver.hpp"

using namespace std::literals::chrono_literals;

namespace {
    /**
     * @brief Starts the Master and the HTTP API and runs the message loop.
     *
     * The servers are local objects, so if anything throws, their destructors run in
     * reverse order while the exception leaves this function.
     *
     * @param config Settings from LoadMasterConfigFromEnv().
     * @return 1 if the Master cannot start listening; otherwise it does not return.
     * @throws std::exception if the Worker port cannot be bound (asio::system_error from
     *         the MasterServer constructor) or if the message loop throws.
     */
    int RunMaster(const MasterConfig& config) {
        std::cout << "[MASTER] Starting the server on port " << config.tcpPort
                  << ", chunk size " << config.chunkSize / MasterConfig::kMiB << " MiB...\n";

        const auto metrics = std::make_shared<SessionMetricsObserver>();

        MasterServer server(config, {metrics});
        if (!server.Start()) {
            std::cerr << "[MASTER] Cannot start listening for Workers on port " << config.tcpPort << "\n";
            return 1;
        }
        std::cout << "[MASTER] The server is running and waiting for Workers\n";

        HttpApi api(server, *metrics);
        
        if (!api.Start(config.httpPort)) {
            std::cerr << "[MASTER] Cannot start the API on port: " << config.httpPort << "\n";
            return 1;
        }

        while (true) {
            server.Update();
            std::this_thread::sleep_for(1ms);
        }
    }
}

int main() {
    try {
        return RunMaster(LoadMasterConfigFromEnv());
    }
    // The more specific type must come first, or the second handler would catch it
    catch (const std::invalid_argument& e) {
        std::cerr << "[MASTER] Invalid configuration: " << e.what() << "\n";
        return 1;
    }
    catch (const std::exception& e) {
        std::cerr << "[MASTER] Cannot start: " << e.what() << "\n";
        return 1;
    }
}
