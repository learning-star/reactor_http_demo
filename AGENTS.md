# AGENTS.md

## Project Goal

Build a C++17 learning-oriented Reactor HTTP server that demonstrates the
event-loop model used by frameworks such as Drogon/Trantor.

The code should favor clarity over abstraction. Each important step in the
request lifecycle must be visible through logs.

## Development Rules

- Work on a non-`master` branch.
- Before generating or changing code for a new feature, first split the work
  into implementation steps and explain the planned approach for each step.
- Wait for the user's confirmation for each planned step before generating that
  stage's code.
- Develop in small runnable stages.
- After each stage:
  - build or otherwise verify the current stage,
  - commit the working version,
  - then continue to the next stage.
- Do not use Boost or third-party libraries.
- Keep the implementation Linux-only and based on `epoll`.
- Use CMake and C++17.
- Prefer simple, explicit classes and comments that help readers understand the
  Reactor model.

## Runtime Architecture

- `MainReactor` owns the listening socket and accepts connections.
- There are 4 `IOReactor` threads.
- Each `IOReactor` owns its own `epoll` instance.
- Accepted `connfd`s are assigned to `IOReactor`s by round-robin.
- A `connfd` must remain owned by exactly one `IOReactor`.
- `IOReactor` uses `eventfd` to wake `epoll_wait` and run queued tasks.
- Real socket `send` operations must happen in the owning `IOReactor` thread.

## HTTP Behavior

Support only:

- `GET /fast`
- `GET /slow`
- `GET /status`

Rules:

- `/fast` is handled directly in the owning `IOReactor`.
- `/slow` is submitted to `WorkerThreadPool` and simulates slow work with
  `sleep`.
- Worker completion invokes a callback.
- The callback must not call `send` directly. It must queue a send task back to
  the owning `IOReactor`.

## Required Logs

Log all key lifecycle points with the current Linux thread id:

- where `accept` happens,
- which `IOReactor` receives the new `connfd`,
- which `IOReactor` receives the HTTP request,
- which thread runs the handler,
- which Worker thread runs slow business logic,
- which thread invokes the callback,
- which `IOReactor` finally sends the response.

## Verification

Before committing code stages, run the most relevant checks available:

- configure/build with CMake,
- run the server locally when appropriate,
- test endpoints with `curl`,
- include README commands for build, run, and simple concurrent pressure tests.
