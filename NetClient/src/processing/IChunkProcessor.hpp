#ifndef I_CHUNK_PROCESSOR_HPP
#define I_CHUNK_PROCESSOR_HPP

#include "protocol/LogSearchCommon.hpp"
#include "processing/TelemetryParser.hpp"

// Every implementation parses values with TelemetryParser at LogSystem::kValueScaleDigits,
// so the parser's power table must give the same scale as the rest of the system
static_assert(TelemetryParser::kPow10[LogSystem::kValueScaleDigits] == LogSystem::kValueScale,
              "TelemetryParser::kPow10 does not match LogSystem::kValueScale");

/**
 * @brief Computes the telemetry statistics of one chunk of a file.
 *
 * Implementations differ only in how they read the file and must give the same
 * result for the same task; the typed tests in test_file_processor.cpp run every
 * implementation through the same cases.
 */
class IChunkProcessor {
public:
    virtual ~IChunkProcessor() = default;

    /**
     * @brief Computes statistics for the lines that start in [start_offset, end_offset).
     *
     * Contract shared by all implementations:
     * - a line belongs to the chunk its first byte is in: a line that starts before
     *   end_offset is read to its end, and a line that starts before start_offset is
     *   skipped, since the previous chunk reads it;
     * - a trailing '\r' (CRLF) is removed before parsing, and a last line without
     *   '\n' is still read;
     * - a line the parser rejects is counted in errors;
     * - if the file cannot be opened, the result has one failed chunk and no values.
     *
     * Called from several Worker threads at once on the same object, so it must not
     * change any member state.
     *
     * @param task File name and byte range of the chunk.
     * @return Statistics of the chunk.
     */
    virtual LogSystem::ChunkResult ProcessChunk(const LogSystem::TaskPayload& task) const = 0;
};

#endif // I_CHUNK_PROCESSOR_HPP