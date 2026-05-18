#include "HttpServer.h"
#include "Logger.h"

#include <csignal>
#include <exception>
#include <string>

int main(int argc, char* argv[]) {
    ::signal(SIGPIPE, SIG_IGN);

    int port = 8080;
    if (argc > 1) {
        port = std::stoi(argv[1]);
    }

    try {
        HttpServer server(port, 4, 4);
        server.start();
    } catch (const std::exception& ex) {
        Logger::log(std::string("fatal error: ") + ex.what());
        return 1;
    }

    return 0;
}
