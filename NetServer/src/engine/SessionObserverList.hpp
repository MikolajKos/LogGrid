#ifndef SESSION_OBSERVER_LIST_HPP
#define SESSION_OBSERVER_LIST_HPP

#include "engine/ISessionObserver.hpp"

#include <algorithm>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <vector>

/**
 * @brief Thread-safe list of session observers owned by the MasterServer.
 *
 * Holds shared ownership of each observer, so an observer stays alive while it is
 * on the list even if its creator releases it.
 */
class SessionObserverList {
public:
    /**
     * @brief Attaches the initial observers in order.
     * @param initObs Observers to attach; moved into the list.
     * @throws std::invalid_argument if an observer is null or appears twice.
     */
    explicit SessionObserverList(std::vector<std::shared_ptr<ISessionObserver>> initObs);

    /**
     * @brief Adds an observer at the end of the list.
     * @param observer Observer to add; the list shares its ownership.
     * @throws std::invalid_argument if the observer is null or already attached.
     */
    void Attach(std::shared_ptr<ISessionObserver> observer);

    /**
     * @brief Removes an observer from the list.
     * @param observer Observer to remove.
     * @throws std::invalid_argument if the observer is not attached.
     */
    void Detach(const std::shared_ptr<ISessionObserver>& observer);

    /**
     * @brief Calls an action on every observer, in the order they were attached.
     *
     * The action runs on a copy of the list taken under the lock, so an observer may
     * call Attach() or Detach() without a deadlock; such a change takes effect from
     * the next Notify(). An exception from an observer is logged and does not stop
     * the remaining observers.
     *
     * @param action Event to deliver, e.g. a lambda calling OnSessionStarted().
     */
    void Notify(const std::function<void(ISessionObserver&)>& action) const;

private:
    std::vector<std::shared_ptr<ISessionObserver>> m_observers;
    mutable std::mutex m_mutex;
};

#endif // SESSION_OBSERVER_LIST_HPP
