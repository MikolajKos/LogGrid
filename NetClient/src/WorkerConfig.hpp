
#ifndef WORKER_CONFIG_HPP
#define WORKER_CONFIG_HPP

#include "EnvConfig.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string>

/**
 * @brief Settings of the Worker process.
 *
 * The member initializers are the only place where the defaults are written down:
 * LoadWorkerConfigFromEnv() starts from them.
 */
struct WorkerConfig {
    std::string masterHost{"master-node"};  /**< Host name or address of the Master (LOGGRID_MASTER_HOST); the default is the Docker Compose service name. */
    uint16_t masterPort{60000};             /**< Port the Master listens on for Workers (LOGGRID_MASTER_PORT). */
    size_t threadCount{0};                  /**< Worker threads (LOGGRID_WORKER_THREADS); 0 means auto, from the hardware thread count. */
};

/**
 * @brief Builds the Worker settings from environment variables.
 *
 * A variable that is not set or is empty keeps the default from WorkerConfig.
 * threadCount is not read here yet: WorkerClient still reads LOGGRID_WORKER_THREADS
 * itself (WorkerClient::GetThreadsEnv()).
 *
 * @return The settings for connecting the Worker to the Master.
 * @throws std::invalid_argument if LOGGRID_MASTER_PORT is set to a value outside
 *         1–65535; the message names the variable.
 */
inline WorkerConfig LoadWorkerConfigFromEnv() {
    WorkerConfig config;

    if (const char* masterHost = std::getenv(EnvConfig::Names::kMasterHost); masterHost && *masterHost != '\0')
        config.masterHost = masterHost;
    
    // The range check keeps the port within uint16_t, so the cast is lossless
    config.masterPort = static_cast<uint16_t>(
        EnvConfig::ReadEnvNumber(EnvConfig::Names::kMasterPort, config.masterPort, 1, 65535));

    return config;
}

#endif // WORKER_CONFIG_HPP
