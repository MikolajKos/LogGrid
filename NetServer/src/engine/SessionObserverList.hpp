#ifndef SESSION_OBSERVER_LIST_HPP
#define SESSION_OBSERVER_LIST_HPP   

#include "engine/ISessionObserver.hpp"

#include <algorithm>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <vector>

class SessionObserverList {
public:
    explicit SessionObserverList(std::vector<std::shared_ptr<ISessionObserver>> initObs);

    void Attach(std::shared_ptr<ISessionObserver> observer);
    void Detach(const std::shared_ptr<ISessionObserver>& observer);
    void NotifySessionStarted(const uint64_t sessionId, const SessionClock::time_point at);

private:
    std::vector<std::shared_ptr<ISessionObserver>> m_observers;
    std::mutex m_mutex;
};

#endif // SESSION_OBSERVER_LIST_HPP