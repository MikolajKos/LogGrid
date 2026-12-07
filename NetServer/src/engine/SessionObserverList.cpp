#include "engine/SessionObserverList.hpp"

SessionObserverList::SessionObserverList(std::vector<std::shared_ptr<ISessionObserver>> initObs) {
    for (auto& obs : initObs) {
        Attach(std::move(obs));
    }
}

void SessionObserverList::Attach(std::shared_ptr<ISessionObserver> observer) {
    if (!observer) throw std::invalid_argument("No observer to attach");

    std::lock_guard<std::mutex> lock(m_mutex);

    if (std::find(m_observers.begin(), m_observers.end(), observer) != m_observers.end())
        throw std::invalid_argument("This observer was already attached");
    
    m_observers.push_back(std::move(observer));
}

void SessionObserverList::Detach(const std::shared_ptr<ISessionObserver>& observer) {
    std::lock_guard<std::mutex> lock(m_mutex);

    auto it = std::find(m_observers.begin(), m_observers.end(), observer);
    if (it == m_observers.end())
        throw std::invalid_argument("Observer is not attached");

    m_observers.erase(it);
}

void SessionObserverList::NotifySessionStarted(const uint64_t sessionId, const SessionClock::time_point at) {
    std::vector<std::shared_ptr<ISessionObserver>> snapshot;
    {    
        std::lock_guard<std::mutex> lock(m_mutex);
        snapshot = m_observers;
    }
    
    for (const auto& obs : snapshot) {
        obs->OnSessionStarted(sessionId, at);
    }
}