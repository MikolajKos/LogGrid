#ifndef MASTER_CONFIG_HPP
#define MASTER_CONFIG_HPP

#include "config/EnvConfig.hpp"

#include <cstdint>
#include <cstdlib>
#include <string>

/**
 * @brief Settings of the Master process.
 *
 * The member initializers are the only place where the defaults are written down:
 * LoadMasterConfigFromEnv() starts from them, and tests build a MasterConfig directly
 * instead of setting environment variables.
 */
struct MasterConfig {
    static constexpr uint64_t kMiB = 1024 * 1024;

    uint16_t tcpPort{60000};                        /**< Port for Worker connections (LOGGRID_MASTER_PORT). */
    uint16_t httpPort{8080};                        /**< Port of the HTTP API (LOGGRID_HTTP_PORT). */
    uint64_t chunkSize{5 * kMiB};                   /**< Chunk size in bytes, greater than 0 (LOGGRID_CHUNK_MB, in MiB). */
    std::string inputDir{"/app/data"};              /**< Root directory of input files (LOGGRID_INPUT_DIR). */
    std::string outputDir{"/data/loggrid"};         /**< Root directory for session output (LOGGRID_OUTPUT_DIR). */
};

/**
 * @brief Builds the Master settings from environment variables.
 *
 * A variable that is not set or is empty keeps the default from MasterConfig.
 *
 * @return The settings to pass to MasterServer and HttpApi.
 * @throws std::invalid_argument if a numeric variable is set to a value outside its
 *         range (ports 1–65535, LOGGRID_CHUNK_MB 1–4096); the message names the variable.
 * @throws std::invalid_argument if LOGGRID_MASTER_PORT and LOGGRID_HTTP_PORT give the
 *         same port, also when only one of them is set and equals the other's default.
 */
inline MasterConfig LoadMasterConfigFromEnv() {
    MasterConfig config;

    // The range check keeps the ports within uint16_t, so the casts are lossless
    config.tcpPort = static_cast<uint16_t>(
        EnvConfig::ReadEnvNumber(EnvConfig::Names::kMasterPort, config.tcpPort, 1, 65535));
    config.httpPort = static_cast<uint16_t>(
        EnvConfig::ReadEnvNumber(EnvConfig::Names::kHttpPort, config.httpPort, 1, 65535));

    // Both servers would bind the same port and the second one would fail at start
    if (config.tcpPort == config.httpPort) {
        throw std::invalid_argument(std::string(EnvConfig::Names::kMasterPort) + " and "
                                    + EnvConfig::Names::kHttpPort + " are both "
                                    + std::to_string(config.tcpPort) + "; they must differ");
    }

    // At most 4096 MiB, so the product stays far below the uint64_t limit
    config.chunkSize = EnvConfig::ReadEnvNumber(EnvConfig::Names::kChunkMb, config.chunkSize / MasterConfig::kMiB, 1, 4096)
                       * MasterConfig::kMiB;

    if (const char* input = std::getenv(EnvConfig::Names::kInputDir); input && *input != '\0')
        config.inputDir = input;
    if (const char* output = std::getenv(EnvConfig::Names::kOutputDir); output && *output != '\0')
        config.outputDir = output;

    return config;
}

#endif // MASTER_CONFIG_HPP
