#include "WorkerThreadPool.h"

#include "Logger.h"

WorkerThreadPool::WorkerThreadPool(int threadCount)
    : threadCount_(threadCount) {}

WorkerThreadPool::~WorkerThreadPool() {
    stop();
}

void WorkerThreadPool::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_) {
        return;
    }

    running_ = true;
    stopping_ = false;
    for (int i = 0; i < threadCount_; ++i) {
        threads_.emplace_back([this, i] { workerLoop(i); });
    }
}

void WorkerThreadPool::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) {
            return;
        }
        stopping_ = true;
    }
    cv_.notify_all();

    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    threads_.clear();
    running_ = false;
}

void WorkerThreadPool::submit(std::function<void()> task) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        tasks_.push(std::move(task));
    }
    cv_.notify_one();
}

void WorkerThreadPool::workerLoop(int index) {
    Logger::log("WorkerThread " + std::to_string(index) + " started");

    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
            if (stopping_ && tasks_.empty()) {
                break;
            }
            task = std::move(tasks_.front());
            tasks_.pop();
        }

        task();
    }

    Logger::log("WorkerThread " + std::to_string(index) + " stopped");
}
