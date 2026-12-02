#ifndef I_CHUNK_PROCESSOR_HPP
#define I_CHUNK_PROCESSOR_HPP

#include "LogSearchCommon.hpp"

class IChunkProcessor {
public:
    virtual ~IChunkProcessor() = default;

    virtual LogSystem::ChunkResult ProcessChunk(const LogSystem::TaskPayload& task) const = 0;
};

#endif // I_CHUNK_PROCESSOR_HPP