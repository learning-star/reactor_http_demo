#include "Logger.h"

#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <sys/syscall.h>
#include <unistd.h>

std::mutex Logger::mutex_;

long Logger::tid() {
    return static_cast<long>(::syscall(SYS_gettid));
}

void Logger::log(const std::string& message) {
    const auto now = std::chrono::system_clock::now();
    const auto time = std::chrono::system_clock::to_time_t(now);

    std::tm tm{};
    localtime_r(&time, &tm);

    std::ostringstream oss;
    oss << std::put_time(&tm, "%F %T")
        << " [tid=" << tid() << "] "
        << message;

    std::lock_guard<std::mutex> lock(mutex_);
    std::cout << oss.str() << std::endl;
}
