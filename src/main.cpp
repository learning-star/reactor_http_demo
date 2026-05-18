#include "Logger.h"

#include <csignal>

int main() {
    ::signal(SIGPIPE, SIG_IGN);
    Logger::log("reactor_http_demo bootstrap ok");
    return 0;
}
