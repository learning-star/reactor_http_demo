#pragma once

#include <mutex>
#include <string>

class Logger {
public:
    static void log(const std::string& message);
    static long tid();

private:
    static std::mutex mutex_;
};
