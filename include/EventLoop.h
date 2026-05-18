#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_map>

class EventLoop {
public:
    using Task = std::function<void()>;
    using ReadCallback = std::function<void(int)>;
    using CloseCallback = std::function<void(int)>;

    explicit EventLoop(int index);
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    void start();
    void stop();

    // Thread-safe entry point used by MainReactor and Worker threads to move
    // work back to this IOReactor. eventfd wakes epoll_wait after enqueueing.
    void queueInLoop(Task task);

    // Must run in this EventLoop's own thread. The demo queues this from
    // HttpServer::assignConnection so fd registration follows ownership.
    void addFd(int fd, ReadCallback readCallback, CloseCallback closeCallback);
    void removeFd(int fd);

    int index() const { return index_; }
    long threadId() const { return threadId_.load(); }

private:
    struct Channel {
        ReadCallback readCallback;
        CloseCallback closeCallback;
    };

    void loop();
    void wakeup();
    void handleWakeup();
    void runPendingTasks();

    int index_;
    int epollFd_{-1};
    int wakeupFd_{-1};
    std::atomic<bool> running_{false};
    std::atomic<long> threadId_{0};
    std::thread thread_;
    std::mutex mutex_;
    std::queue<Task> pendingTasks_;
    std::unordered_map<int, Channel> channels_;
};
