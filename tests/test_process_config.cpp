#include "MasterConfig.hpp"
#include "WorkerConfig.hpp"

#include <cstdlib>
#include <gtest/gtest.h>
#include <stdexcept>
#include <string>

/**
 * @brief Clears every LogGrid environment variable before and after each test.
 *
 * LoadMasterConfigFromEnv() and LoadWorkerConfigFromEnv() read the real environment
 * of the test process, so a variable left set by one test would change the next one.
 */
class ProcessConfigTest : public ::testing::Test {
protected:
    void SetUp() override { ClearAll(); }
    void TearDown() override { ClearAll(); }

private:
    static void ClearAll() {
        using namespace EnvConfig::Names;
        for (const char* name : { kMasterHost, kMasterPort, kHttpPort, kChunkMb,
                                  kInputDir, kOutputDir, kWorkerThreads }) {
            unsetenv(name);
        }
    }
};

TEST_F(ProcessConfigTest, MasterDefaultsWithoutVariables) {
    const MasterConfig defaults;
    const MasterConfig config = LoadMasterConfigFromEnv();

    EXPECT_EQ(config.tcpPort, defaults.tcpPort);
    EXPECT_EQ(config.httpPort, defaults.httpPort);
    EXPECT_EQ(config.chunkSize, defaults.chunkSize);
    EXPECT_EQ(config.inputDir, defaults.inputDir);
    EXPECT_EQ(config.outputDir, defaults.outputDir);
}

// LOGGRID_CHUNK_MB is in MiB, MasterConfig::chunkSize in bytes
TEST_F(ProcessConfigTest, MasterChunkSizeIsConvertedFromMiB) {
    setenv(EnvConfig::Names::kChunkMb, "16", 1);

    EXPECT_EQ(LoadMasterConfigFromEnv().chunkSize, 16 * MasterConfig::kMiB);
}

TEST_F(ProcessConfigTest, MasterVariablesOverrideDefaults) {
    setenv(EnvConfig::Names::kMasterPort, "61000", 1);
    setenv(EnvConfig::Names::kHttpPort, "18080", 1);
    setenv(EnvConfig::Names::kInputDir, "/tmp/in", 1);
    setenv(EnvConfig::Names::kOutputDir, "/tmp/out", 1);

    const MasterConfig config = LoadMasterConfigFromEnv();

    EXPECT_EQ(config.tcpPort, 61000);
    EXPECT_EQ(config.httpPort, 18080);
    EXPECT_EQ(config.inputDir, "/tmp/in");
    EXPECT_EQ(config.outputDir, "/tmp/out");
}

// An empty directory variable means "not set", not an empty path
TEST_F(ProcessConfigTest, MasterEmptyDirectoryKeepsDefault) {
    setenv(EnvConfig::Names::kInputDir, "", 1);

    EXPECT_EQ(LoadMasterConfigFromEnv().inputDir, MasterConfig{}.inputDir);
}

TEST_F(ProcessConfigTest, MasterInvalidPortThrows) {
    setenv(EnvConfig::Names::kMasterPort, "70000", 1);

    EXPECT_THROW(LoadMasterConfigFromEnv(), std::invalid_argument);
}

TEST_F(ProcessConfigTest, WorkerDefaultsWithoutVariables) {
    const WorkerConfig defaults;
    const WorkerConfig config = LoadWorkerConfigFromEnv();

    EXPECT_EQ(config.masterHost, defaults.masterHost);
    EXPECT_EQ(config.masterPort, defaults.masterPort);
}

TEST_F(ProcessConfigTest, WorkerVariablesOverrideDefaults) {
    setenv(EnvConfig::Names::kMasterHost, "127.0.0.1", 1);
    setenv(EnvConfig::Names::kMasterPort, "61000", 1);

    const WorkerConfig config = LoadWorkerConfigFromEnv();

    EXPECT_EQ(config.masterHost, "127.0.0.1");
    EXPECT_EQ(config.masterPort, 61000);
}

TEST_F(ProcessConfigTest, WorkerInvalidPortThrows) {
    setenv(EnvConfig::Names::kMasterPort, "abc", 1);

    EXPECT_THROW(LoadWorkerConfigFromEnv(), std::invalid_argument);
}

// Only the Worker port is set, to the default HTTP port 8080: both servers would bind 8080.
// The message must name both variables and the port (std::string, not pointer arithmetic).
TEST_F(ProcessConfigTest, MasterSamePortForWorkersAndHttpThrows) {
    setenv(EnvConfig::Names::kMasterPort, "8080", 1);

    try {
        LoadMasterConfigFromEnv();
        ADD_FAILURE() << "LoadMasterConfigFromEnv did not throw for the same port";
    }
    catch (const std::invalid_argument& e) {
        const std::string message = e.what();
        EXPECT_NE(message.find(EnvConfig::Names::kMasterPort), std::string::npos) << message;
        EXPECT_NE(message.find(EnvConfig::Names::kHttpPort), std::string::npos) << message;
        EXPECT_NE(message.find("8080"), std::string::npos) << message;
    }
}
