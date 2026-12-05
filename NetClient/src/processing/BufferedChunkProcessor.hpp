#ifndef BUFFERED_CHUNK_PROCESSOR_HPP
#define BUFFERED_CHUNK_PROCESSOR_HPP

#include "processing/IChunkProcessor.hpp"
#include "protocol/LogSearchCommon.hpp"
#include "processing/TelemetryParser.hpp"

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

/**
 * @brief Computes chunk statistics by reading the file in blocks instead of line by line.
 *
 * Each block is read with one read() call into a buffer, and lines are passed to the
 * parser as std::string_view into that buffer, without copying them. A line that does
 * not end inside the block is read again from its start at the beginning of the next
 * block.
 *
 * Gives the same results as FileProcessor: a line belongs to the chunk its first byte
 * is in.
 */
class BufferedChunkProcessor : public IChunkProcessor {
public:
    static constexpr std::size_t kDefaultBufferSize = 64 * 1024;

    /**
     * @brief Creates a processor with the given starting buffer size.
     * @param bufSize Buffer size in bytes; it grows within a chunk when a line does not fit.
     * @throws std::invalid_argument if bufSize is 0, which would read nothing.
     */
    explicit BufferedChunkProcessor(std::size_t bufSize = kDefaultBufferSize)
        : m_bufferSize(bufSize) {
        if (m_bufferSize == 0)
            throw std::invalid_argument("BufferedChunkProcessor: buffer size must be greater than 0");
    }

    /**
     * @brief Computes statistics for the lines that start in [start_offset, end_offset).
     *
     * A line that starts before end_offset is read to its end, even past end_offset.
     * A line that starts before start_offset is skipped, since the previous chunk reads it.
     * Safe to call from several threads at once: the buffer is local to each call.
     *
     * @param task File name and byte range of the chunk.
     * @return Statistics of the chunk; one failed chunk if the file cannot be opened.
     */
    LogSystem::ChunkResult ProcessChunk(const LogSystem::TaskPayload& task) const override {
        auto file = OpenTaskFile(task);
        if (!file) {
            std::cout << "[WORKER] Could not open file: " << task.filename << "\n";
            LogSystem::ChunkResult result;
            result.stats.AddFailedChunk();
            return result;
        }

        const uint64_t startByte = task.start_offset;
        const uint64_t endByte = task.end_offset;

        // Grows only when one line does not fit (see the end of the loop)
        std::size_t capacity = m_bufferSize;
        std::string buffer{};
        buffer.resize(capacity);

        LogSystem::ChunkResult batch;

        const auto firstLine = FindFirstLineStart(*file, startByte);
        if (!firstLine)
            return batch;
        // File offset of buffer[0]; every block starts at the beginning of a line
        uint64_t blockStart = *firstLine;

        while (blockStart < endByte) {
            file->seekg(static_cast<std::streamoff>(blockStart));
            std::size_t i = 0;   // index in the buffer of the next line to process
            file->read(buffer.data(), static_cast<std::streamsize>(capacity));

            const std::size_t n = static_cast<std::size_t>(file->gcount());

            // End of file
            if (n == 0) break;

            const std::string_view view(buffer.data(), n);

            while (blockStart + i < endByte) {
                const std::size_t pos = view.find('\n', i);
                if (pos == std::string_view::npos) break;   // the rest of the block is an incomplete line

                ProcessLine(view.substr(i, pos - i), batch.stats);

                i = pos + 1; // next line begin
            }

            // A short read is the last block of the file: what is left after the last '\n'
            // is the last line, without a '\n' of its own
            if (n < capacity && i < n && blockStart + i < endByte) {
                ProcessLine(view.substr(i), batch.stats);
                break;
            }

            // A full block without a single '\n': the line is longer than the buffer.
            // Without growing, the next read would start at the same offset forever.
            if (i == 0 && n == capacity) {
                capacity *= 2;
                buffer.clear();   // the block is read again, so the old bytes need not be copied
                buffer.resize(capacity);
                continue;   // read the same line again into the larger buffer
            }

            blockStart += i;
        }

        return batch;
    }

private:
    /**
     * @brief Finds the file offset of the first whole line of a chunk.
     *
     * A line belongs to the chunk its first byte is in. If the byte before startByte
     * is not '\n', the chunk starts inside a line that the previous chunk reads, so
     * it is skipped up to and including its '\n'.
     *
     * @param file Open file; its read position is changed.
     * @param startByte The chunk's start_offset.
     * @return Offset of the first line to process, or std::nullopt if the chunk
     *         starts past the end of the file or no line starts after the skipped one.
     */
    static std::optional<uint64_t> FindFirstLineStart(std::ifstream& file, uint64_t startByte) {
        if (startByte == 0)
            return 0;

        file.seekg(static_cast<std::streamoff>(startByte - 1));
        char prevChar;
        if (!file.get(prevChar))
            return std::nullopt;   // startByte is past the end of the file

        if (prevChar == '\n')
            return startByte;      // the chunk starts exactly at a line start

        std::string skipped;
        if (!std::getline(file, skipped) || file.eof())
            return std::nullopt;   // the skipped line runs to the end of the file

        return static_cast<uint64_t>(file.tellg());
    }

    /**
     * @brief Opens the chunk's file in binary mode, so byte offsets match the file.
     * @return The open stream, or std::nullopt if the file cannot be opened.
     */
    static std::optional<std::ifstream> OpenTaskFile(const LogSystem::TaskPayload& task) {
        std::ifstream file(task.filename, std::ios::binary);
        if (!file.is_open())
            return std::nullopt;
        return file;
    }

    /**
     * @brief Removes a trailing '\r' left by CRLF line endings.
     * @param line One line without its '\n'.
     * @return The same view, one character shorter if it ended with '\r'.
     */
    static std::string_view StripCarriageReturn(std::string_view line) {
        if (!line.empty() && line.back() == '\r')
            line.remove_suffix(1);
        return line;
    }

    /**
     * @brief Parses one line and adds its value, or an error, to the statistics.
     * @param line One line without its '\n'; a trailing '\r' is removed here.
     * @param stats Statistics of the chunk being processed.
     */
    static void ProcessLine(std::string_view line, LogSystem::TelemetryStats& stats) {
        line = StripCarriageReturn(line);
        auto value = TelemetryParser::ParseLine(line, LogSystem::kValueScaleDigits);

        if (value)
            stats.Add(*value);
        else
            stats.AddError();
    }

private:
    const std::size_t m_bufferSize;
};

#endif // BUFFERED_CHUNK_PROCESSOR_HPP
