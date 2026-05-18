#include "EventLoop.h"

#include "Logger.h"

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace {
constexpr int kMaxEvents = 64;
}

EventLoop::EventLoop(int index)
    : index_(index) {
    epollFd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epollFd_ < 0) {
        throw std::runtime_error("epoll_create1 failed: " + std::string(std::strerror(errno)));
    }

    wakeupFd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeupFd_ < 0) {
        throw std::runtime_error("eventfd failed: " + std::string(std::strerror(errno)));
    }

    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = wakeupFd_;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, wakeupFd_, &event) < 0) {
        throw std::runtime_error("epoll_ctl wakeupFd failed: " + std::string(std::strerror(errno)));
    }
}

EventLoop::~EventLoop() {
    stop();
    if (wakeupFd_ >= 0) {
        ::close(wakeupFd_);
    }
    if (epollFd_ >= 0) {
        ::close(epollFd_);
    }
}

void EventLoop::start() {
    if (running_.exchange(true)) {
        return;
    }
    thread_ = std::thread([this] { loop(); });
}

void EventLoop::stop() {
    if (!running_.exchange(false)) {
        return;
    }
    wakeup();
    if (thread_.joinable()) {
        thread_.join();
    }
}

void EventLoop::queueInLoop(Task task) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pendingTasks_.push(std::move(task));
    }
    wakeup();
}

void EventLoop::addFd(int fd, ReadCallback readCallback, CloseCallback closeCallback) {
    channels_[fd] = Channel{std::move(readCallback), std::move(closeCallback)};

    epoll_event event{};
    event.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
    event.data.fd = fd;
    if (::epoll_ctl(epollFd_, EPOLL_CTL_ADD, fd, &event) < 0) {
        Logger::log("IOReactor " + std::to_string(index_) +
                    " epoll_ctl ADD fd=" + std::to_string(fd) +
                    " failed: " + std::strerror(errno));
        channels_.erase(fd);
        ::close(fd);
        return;
    }

    Logger::log("connfd=" + std::to_string(fd) +
                " registered in IOReactor " + std::to_string(index_));
}

void EventLoop::removeFd(int fd) {
    channels_.erase(fd);
    ::epoll_ctl(epollFd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    Logger::log("IOReactor " + std::to_string(index_) +
                " closed connfd=" + std::to_string(fd));
}

void EventLoop::loop() {
    threadId_ = Logger::tid();
    Logger::log("IOReactor " + std::to_string(index_) + " started");

    epoll_event events[kMaxEvents];
    while (running_) {
        const int n = ::epoll_wait(epollFd_, events, kMaxEvents, -1);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            Logger::log("IOReactor " + std::to_string(index_) +
                        " epoll_wait failed: " + std::strerror(errno));
            break;
        }

        for (int i = 0; i < n; ++i) {
            const int fd = events[i].data.fd;
            if (fd == wakeupFd_) {
                handleWakeup();
                runPendingTasks();
                continue;
            }

            auto it = channels_.find(fd);
            if (it == channels_.end()) {
                continue;
            }

            const uint32_t mask = events[i].events;
            if (mask & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
                it->second.closeCallback(fd);
                continue;
            }
            if (mask & EPOLLIN) {
                it->second.readCallback(fd);
            }
        }
    }

    Logger::log("IOReactor " + std::to_string(index_) + " stopped");
}

void EventLoop::wakeup() {
    uint64_t one = 1;
    const ssize_t n = ::write(wakeupFd_, &one, sizeof(one));
    if (n < 0 && errno != EAGAIN) {
        Logger::log("eventfd wakeup failed: " + std::string(std::strerror(errno)));
    }
}

void EventLoop::handleWakeup() {
    uint64_t value = 0;
    while (::read(wakeupFd_, &value, sizeof(value)) > 0) {
    }
}

void EventLoop::runPendingTasks() {
    std::queue<Task> tasks;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        tasks.swap(pendingTasks_);
    }

    while (!tasks.empty()) {
        tasks.front()();
        tasks.pop();
    }
}
