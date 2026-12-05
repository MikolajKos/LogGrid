#ifndef ENV_CONFIG_HPP
#define ENV_CONFIG_HPP

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>

/**
 * @brief Names of all environment variables LogGrid reads, in one place.
 *
 * The Master and the Worker read some of the same variables (LOGGRID_MASTER_PORT),
 * so both use these constants: a typo in a name is a compile error instead of a
 * setting that is silently ignored.
 */
namespace EnvConfig::Names {
    inline constexpr const char* kMasterHost    = "LOGGRID_MASTER_HOST";    /**< Master host for the Worker. */
    inline constexpr const char* kMasterPort    = "LOGGRID_MASTER_PORT";    /**< Master port for Workers; read by both processes. */
    inline constexpr const char* kHttpPort      = "LOGGRID_HTTP_PORT";      /**< Port of the Master's HTTP API. */
    inline constexpr const char* kChunkMb       = "LOGGRID_CHUNK_MB";       /**< Chunk size in MiB. */
    inline constexpr const char* kInputDir      = "LOGGRID_INPUT_DIR";      /**< Root directory of input files. */
    inline constexpr const char* kOutputDir     = "LOGGRID_OUTPUT_DIR";     /**< Root directory for session output. */
    inline constexpr const char* kWorkerThreads = "LOGGRID_WORKER_THREADS"; /**< Worker thread count; 0 means auto. */
}

/**
 * @brief Reads numeric settings (chunk size, ports) from environment variables.
 *
 * A variable that is not set or is empty gives the default value. A variable that
 * is set to anything else must be a whole number within the allowed range, otherwise
 * it is an error: a typo in a benchmark setting must not silently fall back to the
 * default and change what is measured.
 */
namespace EnvConfig {
    /**
     * @brief Parses the text of an environment variable as a number within a range.
     *
     * Kept separate from std::getenv so that tests can pass any text without
     * changing the environment of the test process.
     *
     * @param text Value of the variable, or nullptr if it is not set.
     * @param defaultValue Returned when text is nullptr or empty.
     * @param min Smallest allowed value.
     * @param max Largest allowed value.
     * @return The parsed value or defaultValue; std::nullopt if text is not a whole
     *         number (e.g. "abc", "5abc", "-1") or is outside [min, max].
     */
    inline std::optional<std::uint64_t> ParseEnvValue(const char* text, std::uint64_t defaultValue,
                                                      std::uint64_t min, std::uint64_t max) {
        // Not set or empty: check nullptr first, so *text is never read through nullptr
        if (text == nullptr || *text == '\0') return defaultValue;

        std::uint64_t value{0};
        const char* end = text + std::strlen(text);
        auto [ptr, ec] = std::from_chars(text, end, value);

        // if from_chars was successful and read the whole text
        if (ec == std::errc{} && ptr == end) {
            if (value >= min && value <= max) {
                return value;
            }
        }

        return std::nullopt;
    }

    /**
     * @brief Reads a numeric environment variable, or its default if it is not set.
     *
     * @param name Name of the environment variable, e.g. "LOGGRID_CHUNK_MB".
     * @param defaultValue Returned when the variable is not set or is empty.
     * @param min Smallest allowed value.
     * @param max Largest allowed value.
     * @return The value of the variable within [min, max], or defaultValue.
     * @throws std::invalid_argument if the variable is set to anything other than a
     *         whole number within [min, max]; the message names the variable, its
     *         value and the allowed range.
     */
    inline std::uint64_t ReadEnvNumber(const char* name, std::uint64_t defaultValue,
                                       std::uint64_t min, std::uint64_t max) {
        const char* text = std::getenv(name);
        const auto value = ParseEnvValue(text, defaultValue, min, max);

        if (!value) {
            throw std::invalid_argument(std::string(name) + "=\"" + text + "\" is not a number in ["
                                        + std::to_string(min) + ", " + std::to_string(max) + "]");
        }

        return *value;
    }
}

#endif // ENV_CONFIG_HPP
