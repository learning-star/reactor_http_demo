#include "HttpServer.h"

#include "Logger.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cctype>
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
constexpr const char* kSessionCookieName = "sid=";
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
    if (conn->closed) {
        return;
    }

    Logger::log("request read event for connfd=" + std::to_string(conn->fd) +
                " on IOReactor " + std::to_string(conn->reactorIndex));

    char buffer[4096];
    while (true) {
        const ssize_t n = ::recv(conn->fd, buffer, sizeof(buffer), 0);
        if (n > 0) {
            conn->inputBuffer.append(buffer, static_cast<std::size_t>(n));
            continue;
        }
        if (n == 0) {
            closeConnection(conn);
            return;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        Logger::log("recv failed on connfd=" + std::to_string(conn->fd) +
                    ": " + std::strerror(errno));
        closeConnection(conn);
        return;
    }

    processBufferedRequests(conn);
}

void HttpServer::processBufferedRequests(const std::shared_ptr<Connection>& conn) {
    while (!conn->closed && !conn->waitingResponse) {
        const std::size_t headerEnd = conn->inputBuffer.find("\r\n\r\n");
        if (headerEnd == std::string::npos) {
            return;
        }

        const std::string requestText = conn->inputBuffer.substr(0, headerEnd + 4);
        conn->inputBuffer.erase(0, headerEnd + 4);

        auto request = parseRequest(requestText, conn);
        if (!request) {
            conn->waitingResponse = true;
            queueResponse(conn,
                          makeResponse(400, "Bad Request", "bad request\n", false, conn->sessionId),
                          true);
            return;
        }

        handleRequest(conn, *request);
    }
}

void HttpServer::handleRequest(const std::shared_ptr<Connection>& conn,
                               const HttpRequest& request) {
    conn->waitingResponse = true;

    const int sessionRequestCount = recordSessionRequest(request.sessionId);
    Logger::log("handler for " + request.path + " runs on IOReactor " +
                std::to_string(conn->reactorIndex));
    Logger::log("session " + request.sessionId +
                " request count=" + std::to_string(sessionRequestCount));

    if (request.path == "/fast") {
        const std::string body = "fast response\nsession=" + request.sessionId +
                                 "\nrequest_count=" + std::to_string(sessionRequestCount) + "\n";
        queueResponse(conn,
                      makeResponse(200, "OK", body, request.keepAlive, request.sessionId),
                      !request.keepAlive);
    } else if (request.path == "/status") {
        std::size_t activeConnections = 0;
        std::size_t activeSessions = 0;
        {
            std::lock_guard<std::mutex> lock(connectionsMutex_);
            activeConnections = connections_.size();
        }
        {
            std::lock_guard<std::mutex> lock(sessionsMutex_);
            activeSessions = sessions_.size();
        }

        std::ostringstream body;
        body << "reactor_http_demo ok\n"
             << "active_connections=" << activeConnections << "\n"
             << "active_sessions=" << activeSessions << "\n"
             << "session=" << request.sessionId << "\n"
             << "request_count=" << sessionRequestCount << "\n";
        queueResponse(conn,
                      makeResponse(200, "OK", body.str(), request.keepAlive, request.sessionId),
                      !request.keepAlive);
    } else if (request.path == "/slow") {
        handleSlowRequest(conn, request, sessionRequestCount);
    } else {
        queueResponse(conn,
                      makeResponse(404, "Not Found", "not found\n", request.keepAlive, request.sessionId),
                      !request.keepAlive);
    }
}

void HttpServer::handleSlowRequest(const std::shared_ptr<Connection>& conn,
                                   const HttpRequest& request,
                                   int sessionRequestCount) {
    std::weak_ptr<Connection> weakConn = conn;
    const bool keepAlive = request.keepAlive;
    const std::string sessionId = request.sessionId;
    workers_.submit([this, weakConn, keepAlive, sessionId, sessionRequestCount] {
        Logger::log("slow business runs in WorkerThread");
        std::this_thread::sleep_for(std::chrono::seconds(3));

        auto conn = weakConn.lock();
        if (!conn) {
            return;
        }

        const std::string body = "slow response after 3 seconds\nsession=" + sessionId +
                                 "\nrequest_count=" + std::to_string(sessionRequestCount) + "\n";
        const std::string response = makeResponse(200, "OK", body, keepAlive, sessionId);
        Logger::log("slow callback invoked; queue response back to IOReactor " +
                    std::to_string(conn->reactorIndex));
        queueResponse(conn, response, !keepAlive);
    });
}

void HttpServer::queueResponse(const std::shared_ptr<Connection>& conn,
                               const std::string& response,
                               bool closeAfterWrite) {
    conn->loop->queueInLoop([this, conn, response, closeAfterWrite] {
        sendResponse(conn, response, closeAfterWrite);
    });
}

void HttpServer::sendResponse(const std::shared_ptr<Connection>& conn,
                              const std::string& response,
                              bool closeAfterWrite) {
    if (conn->closed) {
        return;
    }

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

    conn->waitingResponse = false;

    if (closeAfterWrite) {
        closeConnection(conn);
        return;
    }

    Logger::log("connfd=" + std::to_string(conn->fd) +
                " keep-alive remains on IOReactor " + std::to_string(conn->reactorIndex));
    processBufferedRequests(conn);
}

void HttpServer::closeConnection(const std::shared_ptr<Connection>& conn) {
    if (conn->closed) {
        return;
    }
    conn->closed = true;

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

std::optional<HttpServer::HttpRequest> HttpServer::parseRequest(
    const std::string& requestText,
    const std::shared_ptr<Connection>& conn) {
    std::istringstream iss(requestText);
    HttpRequest request;
    iss >> request.method >> request.path >> request.version;
    if (request.method.empty() || request.path.empty() || request.version.empty()) {
        return std::nullopt;
    }
    if (request.method != "GET") {
        request.path = "";
    }

    std::string line;
    std::getline(iss, line);
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        if (line.empty()) {
            break;
        }

        const std::size_t colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        request.headers[toLower(trim(line.substr(0, colon)))] = trim(line.substr(colon + 1));
    }

    const std::string connection = toLower(findHeader(request, "connection"));
    if (request.version == "HTTP/1.1") {
        request.keepAlive = connection != "close";
    } else {
        request.keepAlive = connection == "keep-alive";
    }

    request.sessionId = ensureSession(request, conn);
    return request;
}

std::string HttpServer::ensureSession(const HttpRequest& request,
                                      const std::shared_ptr<Connection>& conn) {
    if (!conn->sessionId.empty()) {
        return conn->sessionId;
    }

    const std::string cookie = findHeader(request, "cookie");
    const std::size_t pos = cookie.find(kSessionCookieName);
    if (pos != std::string::npos) {
        const std::size_t valueStart = pos + std::strlen(kSessionCookieName);
        std::size_t valueEnd = cookie.find(';', valueStart);
        if (valueEnd == std::string::npos) {
            valueEnd = cookie.size();
        }
        const std::string sid = cookie.substr(valueStart, valueEnd - valueStart);
        if (!sid.empty()) {
            conn->sessionId = sid;
            Logger::log("connfd=" + std::to_string(conn->fd) +
                        " resumes session " + sid);
            return conn->sessionId;
        }
    }

    std::ostringstream sid;
    sid << "s" << Logger::tid() << "-" << nextSessionId_.fetch_add(1);
    conn->sessionId = sid.str();
    Logger::log("connfd=" + std::to_string(conn->fd) +
                " creates session " + conn->sessionId);
    return conn->sessionId;
}

int HttpServer::recordSessionRequest(const std::string& sessionId) {
    std::lock_guard<std::mutex> lock(sessionsMutex_);
    auto& session = sessions_[sessionId];
    ++session.requestCount;
    return session.requestCount;
}

std::string HttpServer::makeResponse(int statusCode,
                                     const std::string& reason,
                                     const std::string& body,
                                     bool keepAlive,
                                     const std::string& sessionId) const {
    std::ostringstream oss;
    oss << "HTTP/1.1 " << statusCode << ' ' << reason << "\r\n"
        << "Content-Type: text/plain; charset=utf-8\r\n"
        << "Content-Length: " << body.size() << "\r\n"
        << "Connection: " << (keepAlive ? "keep-alive" : "close") << "\r\n"
        << "Set-Cookie: sid=" << sessionId << "; Path=/; HttpOnly\r\n"
        << "\r\n"
        << body;
    return oss.str();
}

std::string HttpServer::findHeader(const HttpRequest& request, const std::string& name) {
    auto it = request.headers.find(toLower(name));
    if (it == request.headers.end()) {
        return "";
    }
    return it->second;
}

std::string HttpServer::trim(const std::string& value) {
    const std::size_t first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return "";
    }
    const std::size_t last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

std::string HttpServer::toLower(std::string value) {
    for (char& ch : value) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return value;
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
