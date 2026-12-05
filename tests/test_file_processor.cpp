#include <cstring>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <stdexcept>
#include <string>
#include <vector>

#include "processing/BufferedChunkProcessor.hpp"
#include "processing/FileProcessor.hpp"

namespace {
    // Expected values below are written for this scale
    static_assert(LogSystem::kValueScaleDigits == 10, "update the expected scaled values");

    constexpr int64_t kTenth = 1'000'000'000;   // 0.1 scaled by 10^10

    // 10-byte telemetry lines: "id,timestamp,channel,value\n"
    const std::string kLine1 = "1,0,c,0.1\n";   // bytes 0..9
    const std::string kLine2 = "2,0,c,0.2\n";   // bytes 10..19
    const std::string kLine3 = "3,0,c,0.3\n";   // bytes 20..29
    const std::string kThreeLines = kLine1 + kLine2 + kLine3;

    const std::string kTestFile = "test_file.log";

    LogSystem::TaskPayload MakeTask(const std::string& filename, uint64_t start, uint64_t end) {
        LogSystem::TaskPayload task{};
        std::strncpy(task.filename, filename.c_str(), sizeof(task.filename) - 1);
        task.start_offset = start;
        task.end_offset = end;
        task.search_id = 1;
        task.task_id = 1;
        return task;
    }

    void WriteTestFile(const std::string& content) {
        std::ofstream file(kTestFile, std::ios::binary);
        file << content;
    }

    struct FileTestCase {
        std::string testName;
        std::string fileContent;
        uint64_t startOffset;
        uint64_t endOffset;
        uint64_t expectedCount;
        uint64_t expectedErrors;
        int64_t expectedSum;
    };

    // Defined after kLine1..kThreeLines: globals in one file are initialized top to bottom
    const std::vector<FileTestCase> kEdgeCases = {
        // Start offset right after '\n': the chunk starts with a whole line
        { "PerfectStartOffset", kLine1 + kLine2, 10, 1000, 1, 0, 2 * kTenth },

        // Start offset inside a line: that line belongs to the previous chunk and is skipped
        { "StartOffsetInsideLine", kThreeLines, 11, 1000, 1, 0, 3 * kTenth },

        // End offset inside a line: the line that starts before it is read to the end
        { "EndOffsetInTheMiddleOfLine", kThreeLines, 0, 12, 2, 0, 3 * kTenth },

        // A line starting exactly at end_offset belongs to the next chunk
        { "LineAtBoundaryNotReadByPreviousChunk", kThreeLines, 0, 10, 1, 0, 1 * kTenth },
        { "LineAtBoundaryReadByNextChunk", kThreeLines, 10, 30, 2, 0, 5 * kTenth },

        // '\r' of CRLF line endings is removed before parsing
        { "WindowsCRLFHandling", "1,0,c,0.1\r\n2,0,c,0.2\r\n", 0, 1000, 2, 0, 3 * kTenth },

        // The last line without '\n' is still read
        { "NoTrailingNewline", kLine1 + "2,0,c,0.2", 0, 1000, 2, 0, 3 * kTenth },

        // Lines the parser rejects are counted in errors, including an empty line
        { "InvalidLinesCountedAsErrors",
          kLine1 + "garbage\n" + "4,0,c,abc\n" + "\n" + kLine2, 0, 1000, 2, 3, 3 * kTenth },

        { "EmptyFile", "", 0, 1000, 0, 0, 0 },

        { "OffsetOutOfBounds", kLine1, 5000, 6000, 0, 0, 0 },
    };
}

/**
 * @brief Runs every test below once per IChunkProcessor implementation.
 *
 * GoogleTest creates a new fixture, and so a new processor, for each test and type.
 */
template <typename T>
class ChunkProcessorTest : public ::testing::Test {
protected:
    // Every test writes kTestFile; remove it even when an assertion stops the test early
    void TearDown() override {
        std::filesystem::remove(kTestFile);
    }

    T processor;
};

/**
 * @brief BufferedChunkProcessor with a 4-byte buffer.
 *
 * Every 10-byte test line is longer than the buffer, so the tests also go through
 * the buffer growth, and after it the block boundaries fall inside lines.
 */
class TinyBufferProcessor : public BufferedChunkProcessor {
public:
    TinyBufferProcessor() : BufferedChunkProcessor(4) {}
};

using ChunkProcessors = ::testing::Types<FileProcessor, BufferedChunkProcessor, TinyBufferProcessor>;
TYPED_TEST_SUITE(ChunkProcessorTest, ChunkProcessors);

TYPED_TEST(ChunkProcessorTest, StandardFileStats) {
    WriteTestFile(kThreeLines);

    // `this->` is required: members of a base that depends on T are not found without it
    auto result = this->processor.ProcessChunk(MakeTask(kTestFile, 0, 1000));

    EXPECT_EQ(result.stats.count, 3u);
    EXPECT_EQ(result.stats.errors, 0u);
    EXPECT_EQ(result.stats.sum, 6 * kTenth);
    EXPECT_EQ(result.stats.min, 1 * kTenth);
    EXPECT_EQ(result.stats.max, 3 * kTenth);
    EXPECT_FALSE(result.stats.overflow);
}

TYPED_TEST(ChunkProcessorTest, MissingFileGivesEmptyResult) {
    auto result = this->processor.ProcessChunk(
        MakeTask("absolutely/random/filepath/good_luck_finding_it.txt", 0, 1000));

    EXPECT_EQ(result.stats.failed_chunks, 1u);
    EXPECT_EQ(result.stats.count, 0u);
    EXPECT_EQ(result.stats.errors, 0u);
}

// Splitting the file at any byte must count every line in exactly one of the two chunks
TYPED_TEST(ChunkProcessorTest, EveryLineCountedOnceForAnySplit) {
    WriteTestFile(kThreeLines);
    const uint64_t size = kThreeLines.size();

    for (uint64_t split = 1; split < size; ++split) {
        auto first = this->processor.ProcessChunk(MakeTask(kTestFile, 0, split));
        auto second = this->processor.ProcessChunk(MakeTask(kTestFile, split, size));

        EXPECT_EQ(first.stats.count + second.stats.count, 3u) << "split at byte " << split;
        EXPECT_EQ(first.stats.sum + second.stats.sum, 6 * kTenth) << "split at byte " << split;
        EXPECT_EQ(first.stats.errors + second.stats.errors, 0u) << "split at byte " << split;
    }
}

// Same with CRLF line endings: the read position must count the '\r' that is
// removed before parsing, or a chunk reads lines that belong to the next one
TYPED_TEST(ChunkProcessorTest, EveryCrlfLineCountedOnceForAnySplit) {
    const std::string crlfLines = "1,0,c,0.1\r\n2,0,c,0.2\r\n3,0,c,0.3\r\n";   // 11 bytes per line
    WriteTestFile(crlfLines);
    const uint64_t size = crlfLines.size();

    for (uint64_t split = 1; split < size; ++split) {
        auto first = this->processor.ProcessChunk(MakeTask(kTestFile, 0, split));
        auto second = this->processor.ProcessChunk(MakeTask(kTestFile, split, size));

        EXPECT_EQ(first.stats.count + second.stats.count, 3u) << "split at byte " << split;
        EXPECT_EQ(first.stats.sum + second.stats.sum, 6 * kTenth) << "split at byte " << split;
        EXPECT_EQ(first.stats.errors + second.stats.errors, 0u) << "split at byte " << split;
    }
}

// Chunk boundary cases from kEdgeCases; SCOPED_TRACE adds the case name to every failure
TYPED_TEST(ChunkProcessorTest, ComputesStatsForEdgeCases) {
    for (const auto& c : kEdgeCases) {
        SCOPED_TRACE(c.testName);
        WriteTestFile(c.fileContent);

        auto result = this->processor.ProcessChunk(MakeTask(kTestFile, c.startOffset, c.endOffset));

        EXPECT_EQ(result.stats.count, c.expectedCount);
        EXPECT_EQ(result.stats.errors, c.expectedErrors);
        EXPECT_EQ(result.stats.sum, c.expectedSum);
    }
}

// A buffer size of 0 would read nothing and silently return empty statistics
TEST(BufferedChunkProcessorTest, ZeroBufferSizeIsRejected) {
    EXPECT_THROW(BufferedChunkProcessor(0), std::invalid_argument);
}

// The last line has no '\n' and fills the buffer exactly, so the first read is full
// (n == capacity) without a single '\n'. The buffer must grow, and the read after it
// is short (end of file), which processes the line as the last one.
TEST(BufferedChunkProcessorTest, LastLineWithoutNewlineFillsTheBuffer) {
    const std::string lastLine = "2,0,c,0.2";   // 9 bytes
    WriteTestFile(lastLine);
    const BufferedChunkProcessor processor(lastLine.size());

    auto result = processor.ProcessChunk(MakeTask(kTestFile, 0, 1000));

    EXPECT_EQ(result.stats.count, 1u);
    EXPECT_EQ(result.stats.sum, 2 * kTenth);
    EXPECT_EQ(result.stats.errors, 0u);

    std::filesystem::remove(kTestFile);
}

// The first block ends exactly on '\n' (i == n == capacity), so the next read starts
// at the last line, which has no '\n' and is shorter than the buffer
TEST(BufferedChunkProcessorTest, BlockEndsOnNewlineBeforeLastLine) {
    WriteTestFile(kLine1 + "2,0,c,0.2");   // 10-byte line, then 9 bytes without '\n'
    const BufferedChunkProcessor processor(kLine1.size());

    auto result = processor.ProcessChunk(MakeTask(kTestFile, 0, 1000));

    EXPECT_EQ(result.stats.count, 2u);
    EXPECT_EQ(result.stats.sum, 3 * kTenth);
    EXPECT_EQ(result.stats.errors, 0u);

    std::filesystem::remove(kTestFile);
}
