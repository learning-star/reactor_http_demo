#pragma once

#include "EventLoop.h"
#include "WorkerThreadPool.h"

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

class HttpServer {
public:
    HttpServer(int port, int ioThreadCount, int workerThreadCount);
    ~HttpServer();

    void start();
    void stop();

private:
    struct HttpRequest {
        std::string method;
        std::string path;
        std::string version;
        std::unordered_map<std::string, std::string> headers;
        bool keepAlive{false};
        std::string sessionId;
    };

    struct Session {
        int requestCount{0};
    };

    // One connection is permanently bound to one IOReactor. With keep-alive the
    // same fd can carry multiple sequential HTTP requests.
    struct Connection {
        int fd{-1};
        int reactorIndex{-1};
        EventLoop* loop{nullptr};
        std::string inputBuffer;
        std::string sessionId;
        bool waitingResponse{false};
        bool closed{false};
    };

    int createListenFd() const;
    void acceptLoop();
    void acceptConnection();

    // Round-robin assignment is the only cross-reactor load balancing policy in
    // this demo. After this point, all socket IO goes through conn->loop.
    void assignConnection(int connfd);
    void onReadable(const std::shared_ptr<Connection>& conn);
    void processBufferedRequests(const std::shared_ptr<Connection>& conn);
    void handleRequest(const std::shared_ptr<Connection>& conn,
                       const HttpRequest& request);
    void handleSlowRequest(const std::shared_ptr<Connection>& conn,
                           const HttpRequest& request,
                           int sessionRequestCount);
    void queueResponse(const std::shared_ptr<Connection>& conn,
                       const std::string& response,
                       bool closeAfterWrite);
    void sendResponse(const std::shared_ptr<Connection>& conn,
                      const std::string& response,
                      bool closeAfterWrite);
    void closeConnection(const std::shared_ptr<Connection>& conn);

    std::optional<HttpRequest> parseRequest(const std::string& requestText,
                                            const std::shared_ptr<Connection>& conn);
    std::string ensureSession(const HttpRequest& request,
                              const std::shared_ptr<Connection>& conn);
    int recordSessionRequest(const std::string& sessionId);
    std::string makeResponse(int statusCode,
                             const std::string& reason,
                             const std::string& body,
                             bool keepAlive,
                             const std::string& sessionId) const;
    static std::string findHeader(const HttpRequest& request, const std::string& name);
    static std::string trim(const std::string& value);
    static std::string toLower(std::string value);
    static void setNonBlocking(int fd);

    int port_;
    int ioThreadCount_;
    int listenFd_{-1};
    int mainEpollFd_{-1};
    std::atomic<bool> running_{false};
    std::size_t nextLoop_{0};
    WorkerThreadPool workers_;
    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::mutex connectionsMutex_;
    std::unordered_map<int, std::shared_ptr<Connection>> connections_;
    std::mutex sessionsMutex_;
    std::unordered_map<std::string, Session> sessions_;
    std::atomic<unsigned long long> nextSessionId_{1};
};
