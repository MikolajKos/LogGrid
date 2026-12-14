#ifndef HTTP_API_HPP
#define HTTP_API_HPP

#include "api/SearchController.hpp"
#include "engine/ISearchService.hpp"
#include "metrics/ISessionMetricsProvider.hpp"

#include "httplib.h"

#include <thread>

class HttpApi {
public:
    HttpApi(ISearchService& service, const ISessionMetricsProvider& metricsProvider): m_controller(service, metricsProvider) {};
    void RegisterRoutes(httplib::Server& svr);
    /**
     * @brief Binds the HTTP port and starts serving requests in a background thread.
     * @param port Port of the HTTP API.
     * @return false if the port cannot be bound (e.g. it is in use); the API is then not running.
     */
    bool Start(uint16_t port);

    /**
     * @brief Stops serving requests and releases the port; safe to call before Start().
     */
    void Stop();

    /**
     * @brief Stops the server and waits for its thread.
     *
     * Members are destroyed after this body in reverse declaration order, so m_server
     * would go before m_thread is joined; the thread uses m_server until listening
     * returns, so it is joined here first.
     */
    ~HttpApi() {
        Stop();
        if (m_thread.joinable()) m_thread.join();
    }
private:
    std::jthread m_thread;
    httplib::Server m_server;
    SearchController m_controller;
};

#endif // HTTP_API_HPP