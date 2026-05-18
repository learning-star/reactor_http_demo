cmake_minimum_required(VERSION 3.10)

project(reactor_http_demo LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(reactor_http_demo
    src/EventLoop.cpp
    src/HttpServer.cpp
    src/Logger.cpp
    src/WorkerThreadPool.cpp
    src/main.cpp
)

target_include_directories(reactor_http_demo PRIVATE include)
target_compile_options(reactor_http_demo PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(reactor_http_demo PRIVATE pthread)
