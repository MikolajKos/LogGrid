#ifndef FILE_PROCESSOR_HPP
#define FILE_PROCESSOR_HPP

#include "processing/IChunkProcessor.hpp"
#include "protocol/LogSearchCommon.hpp"
#include "processing/TelemetryParser.hpp"
#include "telemetry/TelemetryStats.hpp"

#include <fstream>
#include <iostream>
#include <string>

/**
 * @brief Chunk processor that reads the file line by line with std::getline.
 *
 * The Worker uses BufferedChunkProcessor; this one is kept for comparison and runs
 * through the same typed tests.
 */
class FileProcessor : public IChunkProcessor {
public:
    /**
     * @brief See IChunkProcessor::ProcessChunk.
     *
     * The read position is tracked from the line lengths: line.size() plus 1 for the
     * '\n' (none after a last line without one), counted before the '\r' is removed,
     * so it equals the file offset that tellg() would return.
     */
    LogSystem::ChunkResult ProcessChunk(const LogSystem::TaskPayload& task) const override {
        std::ifstream file(task.filename, std::ios::binary);

        if (!file.is_open()) {
            std::cout << "[WORKER] Could not open file: " << task.filename << "\n";
            LogSystem::ChunkResult result;
            result.stats.AddFailedChunk();
            
            return result;
        }
        
        const uint64_t startByte = task.start_offset;
        const uint64_t endByte = task.end_offset;
        
        file.seekg(startByte);
        
        // It means we are somewhere in the middle of a text
        if (startByte != 0) {
            // If prev char is '\n' it means that we start perfectly and we dont skip line
            file.seekg(startByte - 1);
            char prevChar;
            file.get(prevChar);

            if (prevChar != '\n') {
                std::string skipped;
                std::getline(file, skipped);
                // One line was skipped because it was read in previous chubk
            }
        }
        
        LogSystem::ChunkResult batch;
        std::string line;
        uint64_t currentPos = static_cast<uint64_t>(file.tellg());
        
        while (currentPos < endByte && std::getline(file, line)) {
            currentPos += line.size() + (file.eof() ? 0 : 1);

            // For Windows format (CRLF) delete '\r'
            if (!line.empty() && line.back() == '\r')
                line.pop_back();

            auto value = TelemetryParser::ParseLine(line, LogSystem::kValueScaleDigits);

            // Check and update statistics
            value ? batch.stats.Add(*value) : batch.stats.AddError();
        }

        return batch;
    }
};

#endif // FILE_PROCESSOR_HPP