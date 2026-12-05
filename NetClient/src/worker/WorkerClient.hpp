#ifndef WORKER_CLIENT_HPP
#define WORKER_CLIENT_HPP

#include "processing/IChunkProcessor.hpp"
#include "protocol/LogSearchCommon.hpp"
#include "net/olc_net.hpp"
#include "concurrency/ThreadPool.hpp"

#include <atomic>
#include <memory>

class WorkerClient : public olc::net::client_interface<LogSystem::LogSearchMsg> {
public:
    WorkerClient();
    virtual ~WorkerClient() = default;
    static constexpr size_t kMaxThreads = 256;

protected:
    void OnConnectionResult(bool bConnected) override;
    void OnMessage(olc::net::message<LogSystem::LogSearchMsg>& msg) override;

public:
    bool ShouldDisconnect();
    static size_t CalculateThreadCount(const char* envValue, size_t hardwareThreads);
private:
    void SendHello();
    void SendTaskDone(const LogSystem::ChunkResult& batch);
    static const char* GetThreadsEnv();

    // Declared before m_threadPool on purpose: members are destroyed in reverse order,
    // so the pool joins its threads, which may still be in ProcessChunk, before the
    // processor is destroyed
    const std::unique_ptr<IChunkProcessor> m_chunkProcessor;
    ThreadPool m_threadPool;
    std::atomic<bool> m_shouldDisconnect = false;
};

#endif // WORKER_CLIENT_HPP