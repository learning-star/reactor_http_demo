#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

class WorkerThreadPool {
public:
    explicit WorkerThreadPool(int threadCount);
    ~WorkerThreadPool();

    void start();
    void stop();
    void submit(std::function<void()> task);

private:
    void workerLoop(int index);

    int threadCount_;
    bool running_{false};
    bool stopping_{false};
    std::mutex mutex_;
    std::condition_variable cv_;
    std::queue<std::function<void()>> tasks_;
    std::vector<std::thread> threads_;
};
