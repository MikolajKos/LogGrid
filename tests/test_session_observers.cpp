#include "engine/ISessionObserver.hpp"
#include "engine/SessionObserverList.hpp"
#include "metrics/SessionMetrics.hpp"
#include "metrics/SessionMetricsObserver.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <gtest/gtest.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace std::chrono_literals;

namespace {
    // Fixed time points, so durations in the tests do not depend on the real clock
    const SessionClock::time_point kT0{};
    constexpr uint64_t kInputBytes{10 * 1024 * 1024};  // 10 MiB

    /**
     * @brief Observer that appends "<name>:<event>:<id>" to a shared log and can run
     *        an extra action on a start.
     */
    class RecordingObserver : public ISessionObserver {
    public:
        RecordingObserver(std::string name, std::vector<std::string>& log)
            : m_name(std::move(name)), m_log(log) {}

        void OnSessionStarted(uint64_t sessionId, SessionClock::time_point, uint64_t) override {
            m_log.push_back(m_name + ":start:" + std::to_string(sessionId));
            if (onStart) onStart();
        }

        void OnSessionFinished(uint64_t sessionId, SessionClock::time_point) override {
            m_log.push_back(m_name + ":finish:" + std::to_string(sessionId));
        }

        std::function<void()> onStart;

    private:
        std::string m_name;
        std::vector<std::string>& m_log;
    };

    class StdThrowingObserver : public ISessionObserver {
    public:
        void OnSessionStarted(uint64_t, SessionClock::time_point, uint64_t) override {
            throw std::runtime_error("observer failure");
        }
    };

    class NonStdThrowingObserver : public ISessionObserver {
    public:
        void OnSessionStarted(uint64_t, SessionClock::time_point, uint64_t) override {
            throw 42;
        }
    };

    void NotifyStart(const SessionObserverList& list, uint64_t id) {
        list.Notify([id](ISessionObserver& obs) { obs.OnSessionStarted(id, kT0, 0); });
    }
}

// ---------------------------------------------------------------------------
// SessionObserverList
// ---------------------------------------------------------------------------

TEST(SessionObserverListTest, NotifiesObserversInAttachOrder) {
    std::vector<std::string> log;
    auto a = std::make_shared<RecordingObserver>("a", log);
    auto b = std::make_shared<RecordingObserver>("b", log);
    SessionObserverList list({a});
    list.Attach(b);

    NotifyStart(list, 7);
    list.Notify([](ISessionObserver& obs) { obs.OnSessionFinished(7, kT0); });

    EXPECT_EQ(log, (std::vector<std::string>{"a:start:7", "b:start:7", "a:finish:7", "b:finish:7"}));
}

TEST(SessionObserverListTest, EmptyListNotifiesNobody) {
    SessionObserverList list({});
    EXPECT_NO_THROW(NotifyStart(list, 1));
}

TEST(SessionObserverListTest, ObserverWithoutOverridesIgnoresEvents) {
    SessionObserverList list({std::make_shared<ISessionObserver>()});
    EXPECT_NO_THROW(NotifyStart(list, 1));
}

TEST(SessionObserverListTest, NullObserverIsRejected) {
    EXPECT_THROW(SessionObserverList({nullptr}), std::invalid_argument);

    SessionObserverList list({});
    EXPECT_THROW(list.Attach(nullptr), std::invalid_argument);
}

TEST(SessionObserverListTest, DuplicateObserverIsRejected) {
    std::vector<std::string> log;
    auto a = std::make_shared<RecordingObserver>("a", log);

    EXPECT_THROW(SessionObserverList({a, a}), std::invalid_argument);

    SessionObserverList list({a});
    EXPECT_THROW(list.Attach(a), std::invalid_argument);

    // The failed Attach did not add a second copy
    NotifyStart(list, 1);
    EXPECT_EQ(log, (std::vector<std::string>{"a:start:1"}));
}

TEST(SessionObserverListTest, DetachedObserverIsNotNotified) {
    std::vector<std::string> log;
    auto a = std::make_shared<RecordingObserver>("a", log);
    auto b = std::make_shared<RecordingObserver>("b", log);
    SessionObserverList list({a, b});

    list.Detach(a);
    NotifyStart(list, 3);

    EXPECT_EQ(log, (std::vector<std::string>{"b:start:3"}));
}

TEST(SessionObserverListTest, DetachingUnknownObserverThrows) {
    std::vector<std::string> log;
    SessionObserverList list({});
    EXPECT_THROW(list.Detach(std::make_shared<RecordingObserver>("a", log)), std::invalid_argument);
}

TEST(SessionObserverListTest, ExceptionFromObserverDoesNotStopTheOthers) {
    std::vector<std::string> log;
    auto before = std::make_shared<RecordingObserver>("before", log);
    auto after = std::make_shared<RecordingObserver>("after", log);
    SessionObserverList list({before, std::make_shared<StdThrowingObserver>(),
                              std::make_shared<NonStdThrowingObserver>(), after});

    EXPECT_NO_THROW(NotifyStart(list, 5));
    EXPECT_EQ(log, (std::vector<std::string>{"before:start:5", "after:start:5"}));
}

TEST(SessionObserverListTest, ObserverCanDetachItselfDuringNotify) {
    std::vector<std::string> log;
    auto a = std::make_shared<RecordingObserver>("a", log);
    auto b = std::make_shared<RecordingObserver>("b", log);
    SessionObserverList list({a, b});

    // weak_ptr: a shared_ptr to itself inside its own member would never be freed
    std::weak_ptr<RecordingObserver> weakA = a;
    a->onStart = [&list, weakA] {
        if (auto self = weakA.lock()) list.Detach(self);  // would deadlock if Notify held the lock
    };

    NotifyStart(list, 1);  // the change takes effect from the next Notify
    NotifyStart(list, 2);

    EXPECT_EQ(log, (std::vector<std::string>{"a:start:1", "b:start:1", "b:start:2"}));
}

TEST(SessionObserverListTest, ListKeepsObserverAliveAfterCreatorReleasesIt) {
    std::vector<std::string> log;
    auto a = std::make_shared<RecordingObserver>("a", log);
    std::weak_ptr<RecordingObserver> weakA = a;
    SessionObserverList list({a});

    a.reset();
    ASSERT_FALSE(weakA.expired());

    NotifyStart(list, 4);
    EXPECT_EQ(log, (std::vector<std::string>{"a:start:4"}));
}

// ---------------------------------------------------------------------------
// SessionMetrics
// ---------------------------------------------------------------------------

TEST(SessionMetricsTest, RunningSessionHasNoDuration) {
    const SessionMetrics metrics{kT0, std::nullopt};
    EXPECT_FALSE(metrics.Duration());
}

TEST(SessionMetricsTest, DurationIsTruncatedToMilliseconds) {
    const SessionMetrics metrics{kT0, kT0 + 1500us};
    ASSERT_TRUE(metrics.Duration());
    EXPECT_EQ(*metrics.Duration(), 1ms);
}

TEST(SessionMetricsTest, RunningSessionHasNoThroughput) {
    const SessionMetrics metrics{kT0, std::nullopt, kInputBytes};
    EXPECT_FALSE(metrics.Throughput());
}

TEST(SessionMetricsTest, ThroughputIsMiBPerSecond) {
    const SessionMetrics metrics{kT0, kT0 + 2s, kInputBytes};
    ASSERT_TRUE(metrics.Throughput());
    EXPECT_DOUBLE_EQ(*metrics.Throughput(), 5.0);  // 10 MiB in 2 s
}

TEST(SessionMetricsTest, ThroughputUsesTimeBelowOneMillisecond) {
    // Duration() truncates 1.5 ms to 1 ms; the throughput must use the full 1.5 ms
    const SessionMetrics metrics{kT0, kT0 + 1500us, 3 * 1024 * 1024};
    ASSERT_TRUE(metrics.Throughput());
    EXPECT_DOUBLE_EQ(*metrics.Throughput(), 2000.0);  // 3 MiB in 1.5 ms
}

TEST(SessionMetricsTest, ZeroDurationHasNoThroughput) {
    const SessionMetrics metrics{kT0, kT0, kInputBytes};
    EXPECT_FALSE(metrics.Throughput());
}

TEST(SessionMetricsTest, EmptyInputHasZeroThroughput) {
    const SessionMetrics metrics{kT0, kT0 + 1s, 0};
    ASSERT_TRUE(metrics.Throughput());
    EXPECT_DOUBLE_EQ(*metrics.Throughput(), 0.0);
}

// ---------------------------------------------------------------------------
// SessionMetricsObserver
// ---------------------------------------------------------------------------

TEST(SessionMetricsObserverTest, UnknownSessionHasNoMetrics) {
    const SessionMetricsObserver observer;
    EXPECT_FALSE(observer.GetMetrics(0));
}

TEST(SessionMetricsObserverTest, StartedSessionHasStartAndNoDuration) {
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0 + 10ms, kInputBytes);

    const auto metrics = observer.GetMetrics(1);
    ASSERT_TRUE(metrics);
    EXPECT_EQ(metrics->startedAt, kT0 + 10ms);
    EXPECT_EQ(metrics->inputBytes, kInputBytes);
    EXPECT_FALSE(metrics->finishedAt);
    EXPECT_FALSE(metrics->Duration());
}

TEST(SessionMetricsObserverTest, FinishedSessionHasDuration) {
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0 + 10ms, kInputBytes);
    observer.OnSessionFinished(1, kT0 + 1410ms);

    const auto metrics = observer.GetMetrics(1);
    ASSERT_TRUE(metrics);
    ASSERT_TRUE(metrics->Duration());
    EXPECT_EQ(*metrics->Duration(), 1400ms);
}

TEST(SessionMetricsObserverTest, SecondStartThrowsAndKeepsTheFirst) {
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0 + 10ms, kInputBytes);

    EXPECT_THROW(observer.OnSessionStarted(1, kT0 + 20ms, 2 * kInputBytes), std::invalid_argument);
    EXPECT_EQ(observer.GetMetrics(1)->startedAt, kT0 + 10ms);
    EXPECT_EQ(observer.GetMetrics(1)->inputBytes, kInputBytes);
}

TEST(SessionMetricsObserverTest, FinishWithoutStartThrows) {
    SessionMetricsObserver observer;
    EXPECT_THROW(observer.OnSessionFinished(1, kT0), std::invalid_argument);
    EXPECT_FALSE(observer.GetMetrics(1));
}

TEST(SessionMetricsObserverTest, SessionsAreKeptApart) {
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0, kInputBytes);
    observer.OnSessionStarted(2, kT0 + 5ms, kInputBytes);
    observer.OnSessionFinished(2, kT0 + 25ms);

    EXPECT_FALSE(observer.GetMetrics(1)->Duration());
    EXPECT_EQ(*observer.GetMetrics(2)->Duration(), 20ms);
}

TEST(SessionMetricsObserverTest, ReturnedMetricsAreACopy) {
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0, kInputBytes);
    const auto before = observer.GetMetrics(1);

    observer.OnSessionFinished(1, kT0 + 5ms);

    EXPECT_FALSE(before->finishedAt);
    EXPECT_TRUE(observer.GetMetrics(1)->finishedAt);
}

TEST(SessionMetricsObserverTest, ReclaimedTasksAddAFailure) {
    const WallClock::time_point at{100ms};
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0, kInputBytes);
    observer.OnTasksReclaimed({.sessionId = 1, .failureId = 7, .taskCount = 2, .at = at});

    const auto failures = observer.GetMetrics(1)->failures;
    ASSERT_EQ(failures.size(), 1u);
    EXPECT_EQ(failures[0].failureId, 7u);
    EXPECT_EQ(failures[0].reclaimedTasks, 2u);
    EXPECT_EQ(failures[0].detectedAt, at);
    EXPECT_FALSE(failures[0].resumedAt);
    EXPECT_FALSE(failures[0].recoveredAt);
}

TEST(SessionMetricsObserverTest, ResumedKeepsTheEarliestMoment) {
    const WallClock::time_point t{};
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0, kInputBytes);
    observer.OnTasksReclaimed({.sessionId = 1, .failureId = 7, .taskCount = 3, .at = t});

    // Events from different threads can come out of order
    observer.OnTaskResumed({.sessionId = 1, .failureId = 7, .at = t + 20ms});
    observer.OnTaskResumed({.sessionId = 1, .failureId = 7, .at = t + 10ms});
    observer.OnTaskResumed({.sessionId = 1, .failureId = 7, .at = t + 30ms});

    EXPECT_EQ(observer.GetMetrics(1)->failures[0].resumedAt, t + 10ms);
}

TEST(SessionMetricsObserverTest, RecoveredOnlyAfterTheLastTaskOfThatFailure) {
    const WallClock::time_point t{};
    SessionMetricsObserver observer;
    observer.OnSessionStarted(1, kT0, kInputBytes);
    observer.OnTasksReclaimed({.sessionId = 1, .failureId = 1, .taskCount = 2, .at = t});
    observer.OnTasksReclaimed({.sessionId = 1, .failureId = 2, .taskCount = 1, .at = t});

    observer.OnTaskRecovered({.sessionId = 1, .failureId = 1, .at = t + 10ms});
    observer.OnTaskRecovered({.sessionId = 1, .failureId = 2, .at = t + 20ms});
    auto failures = observer.GetMetrics(1)->failures;
    EXPECT_FALSE(failures[0].recoveredAt);
    EXPECT_EQ(failures[1].recoveredAt, t + 20ms);

    observer.OnTaskRecovered({.sessionId = 1, .failureId = 1, .at = t + 30ms});
    failures = observer.GetMetrics(1)->failures;
    EXPECT_EQ(failures[0].recoveredAt, t + 30ms);
    EXPECT_EQ(failures[0].reclaimedTasks, 2u);
}

TEST(SessionMetricsObserverTest, FailureEventsForUnknownSessionOrFailureThrow) {
    SessionMetricsObserver observer;
    EXPECT_THROW(observer.OnTasksReclaimed({.sessionId = 1}), std::invalid_argument);
    EXPECT_THROW(observer.OnTaskResumed({.sessionId = 1}), std::invalid_argument);

    observer.OnSessionStarted(1, kT0, kInputBytes);
    EXPECT_THROW(observer.OnTaskResumed({.sessionId = 1, .failureId = 7}), std::invalid_argument);
    EXPECT_THROW(observer.OnTaskRecovered({.sessionId = 1, .failureId = 7}), std::invalid_argument);
}

TEST(SessionMetricsObserverTest, ConcurrentWritersAndReadersSeeConsistentData) {
    // Writers record start and finish while readers poll, like the Master and the API.
    // Run under TSan (LOGGRID_SANITIZER) to check the locking.
    constexpr uint64_t kThreads{4};
    constexpr uint64_t kSessionsPerThread{200};
    SessionMetricsObserver observer;

    std::vector<std::thread> threads;
    for (uint64_t t = 0; t < kThreads; ++t) {
        threads.emplace_back([&observer, t] {
            for (uint64_t i = 0; i < kSessionsPerThread; ++i) {
                const uint64_t id = t * kSessionsPerThread + i;
                observer.OnSessionStarted(id, kT0, kInputBytes);
                observer.OnSessionFinished(id, kT0 + std::chrono::milliseconds(id));
            }
        });
        threads.emplace_back([&observer, t] {
            for (uint64_t i = 0; i < kSessionsPerThread; ++i) {
                const auto metrics = observer.GetMetrics(t * kSessionsPerThread + i);
                // Missing, running or finished are all valid at this moment; a finished one
                // must have the duration its writer recorded
                if (metrics && metrics->Duration()) {
                    EXPECT_EQ(metrics->Duration()->count(), static_cast<int64_t>(t * kSessionsPerThread + i));
                }
            }
        });
    }
    for (auto& th : threads) th.join();

    for (uint64_t id = 0; id < kThreads * kSessionsPerThread; ++id) {
        const auto metrics = observer.GetMetrics(id);
        ASSERT_TRUE(metrics);
        ASSERT_TRUE(metrics->Duration());
        EXPECT_EQ(metrics->Duration()->count(), static_cast<int64_t>(id));
    }
}
