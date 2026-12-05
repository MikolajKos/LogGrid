/**
 * @file profile_chunk.cpp
 * @brief Runs IChunkProcessor::ProcessChunk over a whole file in one thread, for profiling.
 *
 * Splits the file into chunks the way the Master does and processes them one after
 * another, without the cluster, Docker or the network, so a profiler sees only the
 * read and parse loop. Prints the time, the throughput and the merged statistics,
 * which can be compared with tools/reference/ref.py.
 *
 * Usage:
 *   profile_chunk <file> [chunk_mb] [repeat]
 *     chunk_mb  chunk size in MiB, default 5 (CHUNK_SIZE with DOCKER_DEBUG in MasterServer.cpp)
 *     repeat    how many times to process the whole file, default 1
 *
 * Example with perf:
 *   perf record -g ./build-prof/bench/profile_chunk /data/logs/ch60.csv
 *   perf report
 */

#include "processing/BufferedChunkProcessor.hpp"
#include "processing/FileProcessor.hpp"
#include "processing/IChunkProcessor.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>


int main(int argc, char* argv[]) {
    if (argc < 2 || argc > 4) {
        std::cerr << "usage: " << argv[0] << " <file> [chunk_mb] [repeat]\n";
        return 2;
    }
    
    const std::string path = argv[1];
    const uint64_t chunkSize = (argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 5) * 1024 * 1024;
    const int repeat = argc > 3 ? std::atoi(argv[3]) : 1;

    std::error_code ec;
    const uint64_t fileSize = std::filesystem::file_size(path, ec);
    if (ec || chunkSize == 0 || repeat < 1 || path.size() >= sizeof(LogSystem::TaskPayload::filename)) {
        std::cerr << "cannot read " << path << " or invalid arguments\n";
        return 2;
    }
    
    LogSystem::TaskPayload task{};
    std::strncpy(task.filename, path.c_str(), sizeof(task.filename) - 1);

    LogSystem::TelemetryStats total;
    uint64_t chunks = 0;
    
    const std::unique_ptr<IChunkProcessor> chunkProcessor = std::make_unique<BufferedChunkProcessor>();
    const auto start = std::chrono::steady_clock::now();
    for (int r = 0; r < repeat; ++r) {
        LogSystem::TelemetryStats pass;
        for (uint64_t offset = 0; offset < fileSize; offset += chunkSize) {
            task.start_offset = offset;
            task.end_offset = std::min(offset + chunkSize, fileSize);
            pass.Merge(chunkProcessor->ProcessChunk(task).stats);
            ++chunks;
        }
        total = pass;  // every pass reads the same file, keep the stats of one pass. Save only last one because it reads the same file
    }
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

    const double mb = static_cast<double>(fileSize) * repeat / (1024.0 * 1024.0);
    std::cout << "file:          " << path << " (" << fileSize << " B)\n"
              << "chunks:        " << chunks << " x " << chunkSize / (1024 * 1024) << " MiB, repeat " << repeat << "\n"
              << "time:          " << seconds << " s\n"
              << "throughput:    " << mb / seconds << " MiB/s (one thread)\n"
              << "count:         " << total.count << "\n"
              << "errors:        " << total.errors << "\n"
              << "failed chunks: " << total.failed_chunks << "\n"
              << "sum_scaled:    " << total.sum << (total.overflow ? " (overflow)" : "") << "\n"
              << "min_scaled:    " << total.min << "\n"
              << "max_scaled:    " << total.max << "\n";
    return 0;
}
