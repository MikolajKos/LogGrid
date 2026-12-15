#include "api/SearchController.hpp"
#include "metrics/SessionMetrics.hpp"
#include "protocol/LogSearchCommon.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

using Status = httplib::StatusCode;

void SearchController::HandlePostSearch(const httplib::Request& req, httplib::Response& res) {
    SearchConfig config;
    
    try {
        auto body = nlohmann::json::parse(req.body);

        // Populate config
        config.output_dir = body.value("outputDir", config.output_dir);

        std::string path = body.at("path").get<std::string>();
        
        uint64_t searchId = m_service.StartSearch(path, config);

        nlohmann::json response = { {"searchId", searchId} };
        res.set_content(response.dump(), "application/json");
        res.status = Status::Accepted_202;
    }
    catch (const nlohmann::json::exception& e) { // Bad Request 400
        res.set_content("Bad Request", "text/plain");
        res.status = Status::BadRequest_400;
        return;
    }
    catch (const std::runtime_error& e) {
        res.set_content(std::format("Runtime Error: {}", e.what()), "text/plain");
        res.status = Status::NotFound_404;
        return;
    }
    catch (const std::exception& e) { // Internal Error 500
        res.set_content("Internal Server Error", "text/plain");
        res.status = Status::InternalServerError_500;
        return;
    }
}

namespace {
    /**
     * @brief Converts merged telemetry statistics to the JSON part of the status response.
     *
     * sumScaled, minScaled and maxScaled are exact integers (value * scale). They are the source of
     * truth: clients compare them with == and can merge them further without rounding. mean is a
     * double for reading only. minScaled, maxScaled and mean are present only when at least one
     * value was counted. After an overflow, sum holds a wrapped value, so sumScaled and mean are
     * left out; count, errors, minScaled and maxScaled stay valid.
     */
    nlohmann::json StatsToJson(const LogSystem::TelemetryStats& stats) {
        nlohmann::json json = {
            { "count",          stats.count },
            { "errors",         stats.errors },
            {"failedChunks",    stats.failed_chunks },
            { "scale",          LogSystem::kValueScale },
            { "overflow",       stats.overflow }
        };

        if (!stats.overflow) {
            json["sumScaled"] = stats.sum;
        }

        if (stats.count > 0) {
            json["minScaled"] = stats.min;
            json["maxScaled"] = stats.max;

            if (!stats.overflow) {
                json["mean"] = static_cast<double>(stats.sum) / static_cast<double>(stats.count)
                               / static_cast<double>(LogSystem::kValueScale);
            }
        }

        return json;
    }

    /**
     * @brief Converts a wall-clock moment to milliseconds since 1970-01-01 UTC.
     * @param at Moment to convert.
     * @return Whole milliseconds; the part below one millisecond is dropped.
     */
    int64_t ToEpochMs(const WallClock::time_point at) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(at.time_since_epoch()).count();
    }

    /**
     * @brief Converts the Worker failures of one session to a JSON array.
     *
     * All moments are in epoch milliseconds, so clients can compare them with their own clock,
     * e.g. with the time of the kill in bench/kill_worker.py. resumedAtMs and recoveredAtMs are
     * null until the first reclaimed task is sent again and the last one is completed.
     *
     * @param failures Failures from the session metrics.
     * @return One object per failure in the same order; an empty array without failures.
     */
    nlohmann::json FailuresToJson(const std::vector<FailureMetrics>& failures) {
        nlohmann::json json = nlohmann::json::array();

        for (const auto& failure : failures) {
            json.push_back({
                { "detectedAtMs",   ToEpochMs(failure.detectedAt) },
                { "reclaimedTasks", failure.reclaimedTasks },
                { "resumedAtMs",    failure.resumedAt ? nlohmann::json(ToEpochMs(*failure.resumedAt)) : nlohmann::json(nullptr) },
                { "recoveredAtMs",  failure.recoveredAt ? nlohmann::json(ToEpochMs(*failure.recoveredAt)) : nlohmann::json(nullptr) }
            });
        }

        return json;
    }

    /**
     * @brief Converts the metrics of one session to the "metrics" object of the status response.
     *
     * durationMs is an integer in milliseconds; throughputMiBps is a double in MiB/s
     * (1 MiB = 1024 * 1024 bytes). Both are null while the session runs. failures is an array
     * with one object per Worker failure that took tasks of this session.
     *
     * @param metrics Metrics from the provider, or std::nullopt if none were recorded.
     * @return The metrics object, or null if no metrics were recorded for the session.
     */
    nlohmann::json MetricsToJson(const std::optional<SessionMetrics>& metrics) {
        if (!metrics) return nullptr;

        const auto durationMs = metrics->Duration();
        const auto throughputMiBps = metrics->Throughput();

        nlohmann::json json = {
            { "durationMs", durationMs ? nlohmann::json(durationMs->count()) : nlohmann::json(nullptr) },
            { "throughputMiBps", throughputMiBps ? nlohmann::json(*throughputMiBps) : nlohmann::json(nullptr) },
            { "failures", FailuresToJson(metrics->failures) }
        };

        return json;
    }
}

void SearchController::HandleGetSearch(const httplib::Request& req, httplib::Response& res) {
    uint64_t sessionId;

    try {
        sessionId = std::stoull(req.path_params.at("id"));

        auto optStatus = m_service.GetStatus(sessionId);

        // Session running
        if (optStatus) {
            SearchStatus session = *optStatus;
            
            auto metrics = m_metricsProvider.GetMetrics(sessionId);

            nlohmann::json response = {
                { "searchId", sessionId },
                { "state", session.state == SearchState::Running ? "Running" : "Done" },
                { "chunksDone", session.chunks_done },
                { "chunksTotal", session.chunks_total },
                { "scanErrors", session.scan_errors },
                { "stats", StatsToJson(session.stats) },
                { "metrics", MetricsToJson(metrics) }
            };

            res.set_content(response.dump(), "application/json");
            res.status = Status::OK_200;
        }
        else { // Session Not Found
            throw std::runtime_error("Session Not Found");
        }

    }
    catch (const nlohmann::json::exception& e) {
        res.set_content("Bad Request", "text/plain");
        res.status = Status::BadRequest_400;
    }
    catch (const std::runtime_error& e) {
        res.set_content(e.what(), "text/plain");
        res.status = Status::NotFound_404;
    }
    catch (const std::exception& e) {
        res.set_content("Bad Request", "text/plain");
        res.status = Status::BadRequest_400;
    }
}