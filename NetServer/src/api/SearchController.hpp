#ifndef SEARCH_CONTROLLER_HPP
#define SEARCH_CONTROLLER_HPP

#include "engine/ISearchService.hpp"
#include "metrics/ISessionMetricsProvider.hpp"
#include "protocol/LogSearchCommon.hpp"

#include "httplib.h"
#include "json.hpp"

#include <cstdlib>
#include <future>
#include <mutex>
#include <string>
#include <unordered_map>

class SearchController {
public:
    SearchController(ISearchService& svc, const ISessionMetricsProvider& metricsProvider)
        : m_service(svc), m_metricsProvider(metricsProvider) {};

    void HandlePostSearch(const httplib::Request& req, httplib::Response& res);
    void HandleGetSearch(const httplib::Request& req, httplib::Response& res);
private:
    ISearchService& m_service;
    const ISessionMetricsProvider& m_metricsProvider;
};

#endif // SEARCH_CONTROLLER_HPP