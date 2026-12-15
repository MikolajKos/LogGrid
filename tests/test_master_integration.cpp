#include "engine/MasterServer.hpp"
#include "metrics/SessionMetricsObserver.hpp"
#include "FakeWorker.hpp"

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

class MasterIntegrationTest : public ::testing::Test {
protected:    
    void SetUp() override {
        m_path = std::filesystem::temp_directory_path() / "loggrid_master_test";
        std::filesystem::remove_all(m_path);
        std::filesystem::create_directories(m_path/"in");
        std::filesystem::create_directories(m_path/"out");

        std::ofstream logFile(m_path/"in"/"a.log");
        logFile << "1,946684823847,channel_60,0.7188446\n";

        // Create master; the test sets every setting itself, without environment variables
        MasterConfig config;
        config.tcpPort = port;
        config.chunkSize = kChunkSize;
        config.inputDir = (m_path/"in").string();
        config.outputDir = (m_path/"out").string();
        m_master = std::make_unique<MasterServer>(config, std::vector<std::shared_ptr<ISessionObserver>>{m_metrics});
        ASSERT_TRUE(m_master->Start());

        m_thread = std::jthread([this](std::stop_token stop) {
            while (true) {
                if (stop.stop_requested()) break;
                m_master->Update();
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    void TearDown() override {
        m_thread.request_stop();
        if (m_thread.joinable()) m_thread.join();

        if (m_master) m_master->Stop();
        m_master.reset();

        std::filesystem::remove_all(m_path);
    }

protected:
    bool WaitUntilDone(uint64_t searchId, std::chrono::milliseconds timeout) {
        auto deadline = std::chrono::steady_clock::now() + timeout;

        while (std::chrono::steady_clock::now() < deadline) {
            auto statusOpt = m_master->GetStatus(searchId);
            
            if (statusOpt && statusOpt->state == SearchState::Done) {
                return true;
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        return false;
    }

    /** @brief Waits until the metrics of a session meet a condition; false after the timeout. */
    bool WaitForMetrics(uint64_t searchId, const std::function<bool(const SessionMetrics&)>& condition) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);

        while (std::chrono::steady_clock::now() < deadline) {
            const auto metrics = m_metrics->GetMetrics(searchId);
            if (metrics && condition(*metrics)) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        return false;
    }

    /** @brief Returns the failures recorded for a session. */
    std::vector<FailureMetrics> Failures(uint64_t searchId) const {
        const auto metrics = m_metrics->GetMetrics(searchId);
        return metrics ? metrics->failures : std::vector<FailureMetrics>{};
    }

    /**
     * @brief Creates an input file of at least the given size, made of telemetry lines.
     * Used to make the Master split a file into several chunks; the Master only reads the file size,
     * so the content does not affect the tests.
     */
    void WriteLogFile(const std::string& name, uint64_t minBytes) {
        const std::string line = "1,946684823847,channel_60,0.7188446\n";
        std::string block;
        while (block.size() < 1024 * 1024) block += line;

        std::ofstream file(m_path / "in" / name, std::ios::binary);
        uint64_t written = 0;
        while (written < minBytes) {
            file << block;
            written += block.size();
        }
    }

protected:
    // Passed to the Master in SetUp, so tests can compute chunk boundaries from it
    static constexpr uint64_t kChunkSize = 5 * 1024 * 1024;

    std::shared_ptr<SessionMetricsObserver> m_metrics = std::make_shared<SessionMetricsObserver>();
    std::unique_ptr<MasterServer> m_master;
    std::filesystem::path m_path;
    static constexpr uint16_t port{60610};
    std::jthread m_thread;      
};

TEST_F(MasterIntegrationTest, CompletesSearchWithOneWorker) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    // Master will register this worker
    worker.SendHello(1);

    // Sends task
    uint64_t searchId = m_master->StartSearch("a.log", {});

    auto receivedOpt = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(receivedOpt);

    worker.SendTaskDone(*receivedOpt);
    
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
}

TEST_F(MasterIntegrationTest, ReassignsTaskWhenWorkerCrashes) {
    FakeWorker workerA;
    FakeWorker workerB;

    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));

    workerA.SendHello(1);
    
    uint64_t searchId = m_master->StartSearch("a.log", {});
    
    // Save offset and filename from task for worker B validation
    auto aTaskOpt = workerA.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(aTaskOpt);
    auto aTask = *aTaskOpt;
    
    // Task was assigned to worker A so B is waiting as idle worker
    workerB.SendHello(1);

    workerA.Crash();

    auto bTaskOpt = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(bTaskOpt);
    auto bTask = *bTaskOpt;

    EXPECT_EQ(bTask.end_offset, aTask.end_offset);
    EXPECT_EQ(bTask.start_offset, aTask.start_offset);
    ASSERT_STREQ(bTask.filename, aTask.filename);

    workerB.SendTaskDone(bTask);

    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
}
TEST_F(MasterIntegrationTest, DispatchesAsManyTasksAsFreeThreads) {
    // 3 chunks, but the Worker reports only 2 free threads
    WriteLogFile("big.log", 2 * kChunkSize + 1);

    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(2);

    m_master->StartSearch("big.log", {});

    auto first = worker.ReceiveTask(std::chrono::milliseconds(2000));
    auto second = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_NE(first->start_offset, second->start_offset);

    // The third chunk must wait until one of the threads is free
    EXPECT_FALSE(worker.ReceiveTask(std::chrono::milliseconds(300)));
}

TEST_F(MasterIntegrationTest, FinishesOnlyAfterAllChunksAreDone) {
    // 2 chunks
    WriteLogFile("two_chunks.log", kChunkSize + 1);

    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    uint64_t searchId = m_master->StartSearch("two_chunks.log", {});

    auto first = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(first);
    worker.SendTaskDone(*first);

    // The second chunk is dispatched only after the first one is done
    auto second = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(second);

    auto status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->state, SearchState::Running);
    EXPECT_EQ(status->chunks_total, 2);

    worker.SendTaskDone(*second);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));

    status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->chunks_done, 2);
}

TEST_F(MasterIntegrationTest, CountsReassignedChunkOnce) {
    FakeWorker workerA;
    FakeWorker workerB;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));

    workerA.SendHello(1);
    uint64_t searchId = m_master->StartSearch("a.log", {});

    auto aTask = workerA.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(aTask);

    workerB.SendHello(1);
    workerA.Crash();

    auto bTask = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(bTask);
    workerB.SendTaskDone(*bTask);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));

    auto status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->chunks_total, 1);
    EXPECT_EQ(status->chunks_done, 1);
}

TEST_F(MasterIntegrationTest, ReassignsTaskToWorkerConnectedAfterCrash) {
    FakeWorker workerA;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    workerA.SendHello(1);

    uint64_t searchId = m_master->StartSearch("a.log", {});

    auto aTask = workerA.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(aTask);

    // The only Worker crashes; the chunk must wait for the next one
    workerA.Crash();

    FakeWorker workerB;
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));
    workerB.SendHello(1);

    auto bTask = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(bTask);
    EXPECT_EQ(bTask->start_offset, aTask->start_offset);
    EXPECT_EQ(bTask->end_offset, aTask->end_offset);
    EXPECT_STREQ(bTask->filename, aTask->filename);

    workerB.SendTaskDone(*bTask);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
}

TEST_F(MasterIntegrationTest, IgnoresUnknownTaskDone) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    uint64_t searchId = m_master->StartSearch("a.log", {});

    auto task = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);

    LogSystem::TaskPayload unknown = *task;
    unknown.task_id += 1000;

    // Messages on one connection are processed in order, so the unknown
    // TaskDone is handled before the real one
    worker.SendTaskDone(unknown);
    worker.SendTaskDone(*task);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));

    auto status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->chunks_done, 1);
    EXPECT_EQ(status->chunks_total, 1);
}

TEST_F(MasterIntegrationTest, IgnoresDuplicateTaskDone) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    uint64_t firstSearch = m_master->StartSearch("a.log", {});

    auto task = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    worker.SendTaskDone(*task);
    worker.SendTaskDone(*task);

    // A second search acts as an ordering probe: its TaskDone travels on the
    // same connection after the duplicate, so once it completes, the
    // duplicate has been handled
    uint64_t secondSearch = m_master->StartSearch("a.log", {});
    auto probe = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(probe);
    worker.SendTaskDone(*probe);
    ASSERT_TRUE(WaitUntilDone(secondSearch, std::chrono::milliseconds(5000)));

    auto status = m_master->GetStatus(firstSearch);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->state, SearchState::Done);
    EXPECT_EQ(status->chunks_done, 1);
}

// Regression test for server member destruction order: the io_context must
// outlive connections. Fails only under ASan (LOGGRID_SANITIZER=address).
TEST_F(MasterIntegrationTest, ShutsDownWithConnectedWorker) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    m_master->StartSearch("a.log", {});

    auto receivedOpt = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(receivedOpt);

    m_thread.request_stop();
    if (m_thread.joinable()) m_thread.join();
    m_master->Stop();
    m_master.reset();
}

TEST_F(MasterIntegrationTest, MergesStatsFromTwoChunks) {
    WriteLogFile("two_chunks.log", kChunkSize + 1);   // 2 chunks

    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    uint64_t searchId = m_master->StartSearch("two_chunks.log", {});

    LogSystem::TelemetryStats statsA;
    statsA.Add(10);
    statsA.Add(20);

    LogSystem::TelemetryStats statsB;
    statsB.Add(5);
    statsB.AddError();

    auto first = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(first);
    worker.SendTaskDone(*first, statsA);

    auto second = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(second);
    worker.SendTaskDone(*second, statsB);

    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));

    auto status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);
    auto result = status->stats;

    EXPECT_EQ(result.sum, 35);
    EXPECT_EQ(result.errors, 1u);
    EXPECT_EQ(result.count, 3u);
    EXPECT_EQ(result.min, 5);
    EXPECT_EQ(result.max, 20);
}

TEST_F(MasterIntegrationTest, DuplicateTaskDoneDoesNotChangeStats) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    uint64_t firstSearch = m_master->StartSearch("a.log", {});

    LogSystem::TelemetryStats stats;
    stats.Add(20);

    auto task = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    
    worker.SendTaskDone(*task, stats);
    worker.SendTaskDone(*task, stats);

    // Ordering probe: once the second search is done, the duplicate has been handled
    uint64_t secondSearch = m_master->StartSearch("a.log", {});
    auto probe = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(probe);
    worker.SendTaskDone(*probe);
    ASSERT_TRUE(WaitUntilDone(secondSearch, std::chrono::milliseconds(5000)));

    auto status = m_master->GetStatus(firstSearch);
    ASSERT_TRUE(status);
    
    auto result = status->stats;

    EXPECT_EQ(result.sum, 20);
    EXPECT_EQ(result.max, 20);
    EXPECT_EQ(result.min, 20);
    EXPECT_EQ(result.count, 1u);
    EXPECT_EQ(result.errors, 0u);
}

TEST_F(MasterIntegrationTest, ReassignedChunkCountsStatsOnce) {
    FakeWorker workerA;
    FakeWorker workerB;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));

    workerA.SendHello(1);
    uint64_t searchId = m_master->StartSearch("a.log", {});

    auto aTask = workerA.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(aTask);

    workerB.SendHello(1);
    workerA.Crash();   // A never sends its result

    auto bTask = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(bTask);

    LogSystem::TelemetryStats stats;
    stats.Add(20);
    workerB.SendTaskDone(*bTask, stats);

    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
    
    auto status = m_master->GetStatus(searchId);
    ASSERT_TRUE(status);

    EXPECT_EQ(status->stats.sum, 20);
    EXPECT_EQ(status->stats.max, 20);
    EXPECT_EQ(status->stats.min, 20);
    EXPECT_EQ(status->stats.count, 1u);
    EXPECT_EQ(status->stats.errors, 0u);
}

// ---------------------------------------------------------------------------
// Failure metrics: detected, resumed and recovered
// ---------------------------------------------------------------------------

TEST_F(MasterIntegrationTest, SessionWithoutCrashHasNoFailures) {
    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);

    const uint64_t searchId = m_master->StartSearch("a.log", {});
    const auto task = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    worker.SendTaskDone(*task);

    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
    EXPECT_TRUE(Failures(searchId).empty());
}

TEST_F(MasterIntegrationTest, CrashOfWorkerWithoutTasksIsNotAFailure) {
    FakeWorker idle;
    ASSERT_TRUE(idle.Connect("127.0.0.1", port));
    idle.SendHello(1);
    // The Worker must be registered as idle before it crashes
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    idle.Crash();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    FakeWorker worker;
    ASSERT_TRUE(worker.Connect("127.0.0.1", port));
    worker.SendHello(1);
    const uint64_t searchId = m_master->StartSearch("a.log", {});
    const auto task = worker.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    worker.SendTaskDone(*task);

    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
    EXPECT_TRUE(Failures(searchId).empty());
}

TEST_F(MasterIntegrationTest, RecordsResumeOfFirstAndRecoveryOfLastReclaimedTask) {
    // 3 chunks: Worker A takes 2 and crashes, Worker B does the third one and both reclaimed
    WriteLogFile("big.log", 2 * kChunkSize + 1);

    FakeWorker workerA;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    workerA.SendHello(2);
    const uint64_t searchId = m_master->StartSearch("big.log", {});
    ASSERT_TRUE(workerA.ReceiveTask(std::chrono::milliseconds(2000)));
    ASSERT_TRUE(workerA.ReceiveTask(std::chrono::milliseconds(2000)));

    workerA.Crash();
    ASSERT_TRUE(WaitForMetrics(searchId, [](const auto& m) { return m.failures.size() == 1; }));

    // No other Worker yet: the tasks wait in the queue
    auto failure = Failures(searchId).at(0);
    EXPECT_EQ(failure.reclaimedTasks, 2u);
    EXPECT_FALSE(failure.resumedAt);
    EXPECT_FALSE(failure.recoveredAt);

    FakeWorker workerB;
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));
    workerB.SendHello(1);
    const auto first = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(first);
    ASSERT_TRUE(WaitForMetrics(searchId, [](const auto& m) { return m.failures[0].resumedAt.has_value(); }));
    const auto resumedAt = Failures(searchId).at(0).resumedAt;

    // One of two reclaimed tasks done: not recovered yet, and the second send keeps resumedAt
    workerB.SendTaskDone(*first);
    const auto second = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(second);
    ASSERT_TRUE(WaitForMetrics(searchId, [](const auto& m) { return m.failures[0].recoveredTasks == 1; }));
    EXPECT_FALSE(Failures(searchId).at(0).recoveredAt);

    // Both reclaimed tasks done, an ordinary one still in progress
    workerB.SendTaskDone(*second);
    const auto ordinary = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(ordinary);
    ASSERT_TRUE(WaitForMetrics(searchId, [](const auto& m) { return m.failures[0].recoveredAt.has_value(); }));
    const auto recoveredAt = Failures(searchId).at(0).recoveredAt;

    // The ordinary task changes nothing
    workerB.SendTaskDone(*ordinary);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));
    ASSERT_EQ(Failures(searchId).size(), 1u);
    failure = Failures(searchId).at(0);
    EXPECT_EQ(failure.resumedAt, resumedAt);
    EXPECT_EQ(failure.recoveredAt, recoveredAt);
    EXPECT_EQ(failure.recoveredTasks, 2u);
    EXPECT_LE(failure.detectedAt, *failure.resumedAt);
    EXPECT_LE(*failure.resumedAt, *failure.recoveredAt);
}

TEST_F(MasterIntegrationTest, CrashHitsEverySessionOfTheWorker) {
    // Worker A holds one task of each session
    FakeWorker workerA;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    workerA.SendHello(2);
    const uint64_t first = m_master->StartSearch("a.log", {});
    const uint64_t second = m_master->StartSearch("a.log", {});
    ASSERT_TRUE(workerA.ReceiveTask(std::chrono::milliseconds(2000)));
    ASSERT_TRUE(workerA.ReceiveTask(std::chrono::milliseconds(2000)));

    workerA.Crash();
    ASSERT_TRUE(WaitForMetrics(first, [](const auto& m) { return m.failures.size() == 1; }));
    ASSERT_TRUE(WaitForMetrics(second, [](const auto& m) { return m.failures.size() == 1; }));
    EXPECT_EQ(Failures(first)[0].failureId, Failures(second)[0].failureId);
    EXPECT_EQ(Failures(first)[0].reclaimedTasks, 1u);
    EXPECT_EQ(Failures(second)[0].reclaimedTasks, 1u);

    // Finish only one of the sessions: the other one must stay not recovered
    FakeWorker workerB;
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));
    workerB.SendHello(1);
    const auto task = workerB.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    workerB.SendTaskDone(*task);

    const uint64_t done = task->search_id;
    const uint64_t waiting = done == first ? second : first;
    ASSERT_TRUE(WaitUntilDone(done, std::chrono::milliseconds(5000)));
    EXPECT_TRUE(Failures(done)[0].recoveredAt);
    EXPECT_FALSE(Failures(waiting)[0].recoveredAt);
}

TEST_F(MasterIntegrationTest, TaskLostTwiceRecoversBothFailures) {
    FakeWorker workerA;
    ASSERT_TRUE(workerA.Connect("127.0.0.1", port));
    workerA.SendHello(1);
    const uint64_t searchId = m_master->StartSearch("a.log", {});
    ASSERT_TRUE(workerA.ReceiveTask(std::chrono::milliseconds(2000)));
    workerA.Crash();

    FakeWorker workerB;
    ASSERT_TRUE(workerB.Connect("127.0.0.1", port));
    workerB.SendHello(1);
    ASSERT_TRUE(workerB.ReceiveTask(std::chrono::milliseconds(2000)));
    workerB.Crash();
    ASSERT_TRUE(WaitForMetrics(searchId, [](const auto& m) { return m.failures.size() == 2; }));

    auto failures = Failures(searchId);
    EXPECT_NE(failures[0].failureId, failures[1].failureId);
    EXPECT_TRUE(failures[0].resumedAt);
    EXPECT_FALSE(failures[0].recoveredAt);      // Worker B never finished it
    EXPECT_FALSE(failures[1].resumedAt);

    FakeWorker workerC;
    ASSERT_TRUE(workerC.Connect("127.0.0.1", port));
    workerC.SendHello(1);
    const auto task = workerC.ReceiveTask(std::chrono::milliseconds(2000));
    ASSERT_TRUE(task);
    workerC.SendTaskDone(*task);
    ASSERT_TRUE(WaitUntilDone(searchId, std::chrono::milliseconds(5000)));

    failures = Failures(searchId);
    ASSERT_TRUE(failures[0].recoveredAt);
    EXPECT_EQ(failures[0].recoveredAt, failures[1].recoveredAt);
    EXPECT_LT(*failures[0].resumedAt, *failures[1].resumedAt);
}
