#include "HttpServer.h"

#include "Logger.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace {
constexpr int kBacklog = 128;
constexpr int kMaxEvents = 16;
}

HttpServer::HttpServer(int port, int ioThreadCount, int workerThreadCount)
    : port_(port),
      ioThreadCount_(ioThreadCount),
      workers_(workerThreadCount) {
    for (int i = 0; i < ioThreadCount_; ++i) {
        loops_.push_back(std::make_unique<EventLoop>(i));
    }
}

HttpServer::~HttpServer() {
    stop();
}

void HttpServer::start() {
    listenFd_ = createListenFd();
    mainEpollFd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (mainEpollFd_ < 0) {
        throw std::runtime_error("main epoll_create1 failed: " + std::string(std::strerror(errno)));
    }

    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = listenFd_;
    if (::epoll_ctl(mainEpollFd_, EPOLL_CTL_ADD, listenFd_, &event) < 0) {
        throw std::runtime_error("main epoll_ctl ADD listenfd failed: " + std::string(std::strerror(errno)));
    }

    workers_.start();
    for (auto& loop : loops_) {
        loop->start();
    }

    running_ = true;
    Logger::log("MainReactor listening on 0.0.0.0:" + std::to_string(port_));
    acceptLoop();
}

void HttpServer::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    for (auto& loop : loops_) {
        loop->stop();
    }
    workers_.stop();
    if (listenFd_ >= 0) {
        ::close(listenFd_);
        listenFd_ = -1;
    }
    if (mainEpollFd_ >= 0) {
        ::close(mainEpollFd_);
        mainEpollFd_ = -1;
    }
}

int HttpServer::createListenFd() const {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        throw std::runtime_error("socket failed: " + std::string(std::strerror(errno)));
    }

    int on = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(port_));

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        throw std::runtime_error("bind failed: " + std::string(std::strerror(errno)));
    }
    if (::listen(fd, kBacklog) < 0) {
        throw std::runtime_error("listen failed: " + std::string(std::strerror(errno)));
    }

    return fd;
}

void HttpServer::acceptLoop() {
    epoll_event events[kMaxEvents];
    while (running_) {
        const int n = ::epoll_wait(mainEpollFd_, events, kMaxEvents, -1);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            Logger::log("MainReactor epoll_wait failed: " + std::string(std::strerror(errno)));
            break;
        }

        for (int i = 0; i < n; ++i) {
            if (events[i].data.fd == listenFd_) {
                acceptConnection();
            }
        }
    }
}

void HttpServer::acceptConnection() {
    while (true) {
        sockaddr_in peer{};
        socklen_t len = sizeof(peer);
        const int connfd = ::accept4(listenFd_, reinterpret_cast<sockaddr*>(&peer), &len,
                                    SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (connfd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            Logger::log("accept4 failed: " + std::string(std::strerror(errno)));
            break;
        }

        Logger::log("MainReactor accepted connfd=" + std::to_string(connfd));
        assignConnection(connfd);
    }
}

void HttpServer::assignConnection(int connfd) {
    const int index = static_cast<int>(nextLoop_++ % loops_.size());
    EventLoop* loop = loops_[index].get();

    auto conn = std::make_shared<Connection>();
    conn->fd = connfd;
    conn->reactorIndex = index;
    conn->loop = loop;

    {
        std::lock_guard<std::mutex> lock(connectionsMutex_);
        connections_[connfd] = conn;
    }

    Logger::log("connfd=" + std::to_string(connfd) +
                " assigned to IOReactor " + std::to_string(index));

    loop->queueInLoop([this, conn] {
        conn->loop->addFd(
            conn->fd,
            [this, conn](int) { onReadable(conn); },
            [this, conn](int) { closeConnection(conn); });
    });
}

void HttpServer::onReadable(const std::shared_ptr<Connection>& conn) {
    Logger::log("request read event for connfd=" + std::to_string(conn->fd) +
                " on IOReactor " + std::to_string(conn->reactorIndex));

    char buffer[4096];
    while (true) {
        const ssize_t n = ::recv(conn->fd, buffer, sizeof(buffer), 0);
        if (n > 0) {
            conn->inputBuffer.append(buffer, static_cast<std::size_t>(n));
            if (conn->inputBuffer.find("\r\n\r\n") != std::string::npos) {
                handleRequest(conn, conn->inputBuffer);
                return;
            }
            continue;
        }
        if (n == 0) {
            closeConnection(conn);
            return;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        }
        if (errno == EINTR) {
            continue;
        }
        Logger::log("recv failed on connfd=" + std::to_string(conn->fd) +
                    ": " + std::strerror(errno));
        closeConnection(conn);
        return;
    }
}

void HttpServer::handleRequest(const std::shared_ptr<Connection>& conn,
                               const std::string& requestText) {
    const std::string path = parsePath(requestText);
    Logger::log("handler for " + path + " runs on IOReactor " +
                std::to_string(conn->reactorIndex));

    if (path == "/fast") {
        queueResponse(conn, makeResponse(200, "OK", "fast response\n"));
    } else if (path == "/status") {
        queueResponse(conn, makeResponse(200, "OK", "reactor_http_demo ok\n"));
    } else if (path == "/slow") {
        handleSlowRequest(conn);
    } else {
        queueResponse(conn, makeResponse(404, "Not Found", "not found\n"));
    }
}

void HttpServer::handleSlowRequest(const std::shared_ptr<Connection>& conn) {
    std::weak_ptr<Connection> weakConn = conn;
    workers_.submit([this, weakConn] {
        Logger::log("slow business runs in WorkerThread");
        std::this_thread::sleep_for(std::chrono::seconds(3));

        auto conn = weakConn.lock();
        if (!conn) {
            return;
        }

        const std::string response = makeResponse(200, "OK", "slow response after 3 seconds\n");
        Logger::log("slow callback invoked; queue response back to IOReactor " +
                    std::to_string(conn->reactorIndex));
        queueResponse(conn, response);
    });
}

void HttpServer::queueResponse(const std::shared_ptr<Connection>& conn,
                               const std::string& response) {
    conn->loop->queueInLoop([this, conn, response] {
        sendResponseAndClose(conn, response);
    });
}

void HttpServer::sendResponseAndClose(const std::shared_ptr<Connection>& conn,
                                      const std::string& response) {
    Logger::log("send for connfd=" + std::to_string(conn->fd) +
                " runs on IOReactor " + std::to_string(conn->reactorIndex));

    const char* data = response.data();
    std::size_t left = response.size();
    while (left > 0) {
        const ssize_t n = ::send(conn->fd, data, left, MSG_NOSIGNAL);
        if (n > 0) {
            data += n;
            left -= static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        Logger::log("send failed on connfd=" + std::to_string(conn->fd) +
                    ": " + std::strerror(errno));
        break;
    }

    closeConnection(conn);
}

void HttpServer::closeConnection(const std::shared_ptr<Connection>& conn) {
    {
        std::lock_guard<std::mutex> lock(connectionsMutex_);
        auto it = connections_.find(conn->fd);
        if (it == connections_.end()) {
            return;
        }
        connections_.erase(it);
    }

    conn->loop->removeFd(conn->fd);
}

std::string HttpServer::parsePath(const std::string& requestText) {
    std::istringstream iss(requestText);
    std::string method;
    std::string path;
    iss >> method >> path;
    if (method != "GET") {
        return "";
    }
    return path;
}

std::string HttpServer::makeResponse(int statusCode,
                                     const std::string& reason,
                                     const std::string& body) {
    std::ostringstream oss;
    oss << "HTTP/1.1 " << statusCode << ' ' << reason << "\r\n"
        << "Content-Type: text/plain; charset=utf-8\r\n"
        << "Content-Length: " << body.size() << "\r\n"
        << "Connection: close\r\n"
        << "\r\n"
        << body;
    return oss.str();
}

void HttpServer::setNonBlocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        throw std::runtime_error("fcntl F_GETFL failed: " + std::string(std::strerror(errno)));
    }
    if (::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        throw std::runtime_error("fcntl F_SETFL failed: " + std::string(std::strerror(errno)));
    }
}
