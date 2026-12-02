#ifndef WORKER_CLIENT_HPP
#define WORKER_CLIENT_HPP

#include "IChunkProcessor.hpp"
#include "LogSearchCommon.hpp"
#include "olc_net.hpp"
#include "ThreadPool.hpp"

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
    private:
    std::unique_ptr<IChunkProcessor> m_chunkProcessor;
    ThreadPool m_threadPool;
    std::atomic<bool> m_shouldDisconnect = false;
};

#endif // WORKER_CLIENT_HPP