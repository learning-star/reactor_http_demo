#pragma once

#include "EventLoop.h"
#include "WorkerThreadPool.h"

#include <atomic>
#include <memory>
#include <mutex>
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
    // One connection is permanently bound to one IOReactor. For a learning
    // server we close after every response, so this small state object is enough.
    struct Connection {
        int fd{-1};
        int reactorIndex{-1};
        EventLoop* loop{nullptr};
        std::string inputBuffer;
    };

    int createListenFd() const;
    void acceptLoop();
    void acceptConnection();

    // Round-robin assignment is the only cross-reactor load balancing policy in
    // this demo. After this point, all socket IO goes through conn->loop.
    void assignConnection(int connfd);
    void onReadable(const std::shared_ptr<Connection>& conn);
    void handleRequest(const std::shared_ptr<Connection>& conn,
                       const std::string& requestText);
    void handleSlowRequest(const std::shared_ptr<Connection>& conn);
    void queueResponse(const std::shared_ptr<Connection>& conn,
                       const std::string& response);
    void sendResponseAndClose(const std::shared_ptr<Connection>& conn,
                              const std::string& response);
    void closeConnection(const std::shared_ptr<Connection>& conn);

    static std::string parsePath(const std::string& requestText);
    static std::string makeResponse(int statusCode,
                                    const std::string& reason,
                                    const std::string& body);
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
};
