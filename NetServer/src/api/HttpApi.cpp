#include "api/HttpApi.hpp"

void HttpApi::RegisterRoutes(httplib::Server& svr) {
    svr.Post("/api/search", [this](const httplib::Request& req, httplib::Response& res) {
        m_controller.HandlePostSearch(req, res);
    });

    svr.Get("/api/status/:id", [this](const httplib::Request& req, httplib::Response& res) {
        m_controller.HandleGetSearch(req, res);
    });
}

bool HttpApi::Start(uint16_t port) {
    RegisterRoutes(m_server);

    // Bind in the calling thread, so a busy port is reported to the caller;
    // a result returned inside the thread would be lost
    if (!m_server.bind_to_port("0.0.0.0", port)) {
        return false;
    }

    // Only the loop that accepts requests runs in the background
    m_thread = std::jthread([this]() { m_server.listen_after_bind(); });

    return true;
}

void HttpApi::Stop() {
    m_server.stop();
}