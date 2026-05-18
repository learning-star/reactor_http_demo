# reactor_http_demo

A small C++17 learning project for understanding a Drogon/Trantor-like
multi-Reactor event loop model.

The implementation intentionally avoids Boost and third-party libraries. It uses
Linux `epoll`, `eventfd`, `pthread`/`std::thread`, and plain sockets.

## Architecture

- `MainReactor` runs in the main thread.
- `MainReactor` owns `listenfd` and accepts new connections.
- 4 `IOReactor` threads are created.
- Each `IOReactor` owns its own `epoll` instance and one `eventfd`.
- Accepted `connfd`s are assigned to `IOReactor`s by round-robin.
- A `connfd` stays owned by the same `IOReactor` until it is closed.
- `/fast` and `/status` are handled directly in the owning `IOReactor`.
- `/slow` is submitted to `WorkerThreadPool`, sleeps for 3 seconds, then invokes
  a callback.
- The callback does not call `send` directly. It queues a task back to the
  owning `IOReactor` with `queueInLoop`.
- The final `send` happens inside the owning `IOReactor` thread.

## Build

```bash
cmake -S . -B build
cmake --build build
```

## Run

```bash
./build/reactor_http_demo 8080
```

You can pass a different port as the first argument:

```bash
./build/reactor_http_demo 18080
```

## Test With curl

Open another terminal:

```bash
curl -v http://127.0.0.1:8080/fast
curl -v http://127.0.0.1:8080/status
curl -v http://127.0.0.1:8080/slow
```

Expected response bodies:

```text
fast response
reactor_http_demo ok
slow response after 3 seconds
```

## Keep-Alive And Session Test

HTTP/1.1 keep-alive is enabled by default. A single TCP connection can carry
multiple sequential requests, and each response includes a simple `sid` cookie.

Use one `curl` process with two URLs to let curl reuse the same connection:

```bash
curl --noproxy '*' -v \
  http://127.0.0.1:8080/fast \
  http://127.0.0.1:8080/status
```

Use a cookie jar to verify that the server-side session request counter
continues across requests:

```bash
curl --noproxy '*' -c /tmp/reactor_cookie.txt -b /tmp/reactor_cookie.txt \
  http://127.0.0.1:8080/fast \
  http://127.0.0.1:8080/status
```

Expected bodies include the same session id and increasing count:

```text
session=s...
request_count=1
...
session=s...
request_count=2
```

## Simple Concurrent Pressure Test

Run concurrent fast and slow requests and watch the server logs:

```bash
for i in $(seq 1 10); do curl -s http://127.0.0.1:8080/fast & done
for i in $(seq 1 8); do curl -s http://127.0.0.1:8080/slow & done
wait
```

The logs should show:

- `accept` happening in `MainReactor`,
- each `connfd` assigned to an `IOReactor`,
- requests received by their owning `IOReactor`,
- `/slow` work running in Worker threads,
- slow callbacks invoked in Worker threads,
- final `send` running back in the owning `IOReactor`.

## File Layout

```text
reactor_http_demo/
  CMakeLists.txt
  include/
    EventLoop.h
    HttpServer.h
    Logger.h
    WorkerThreadPool.h
  src/
    EventLoop.cpp
    HttpServer.cpp
    Logger.cpp
    WorkerThreadPool.cpp
    main.cpp
  README.md
```
