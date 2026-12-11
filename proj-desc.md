# Project Specification: `watchdog` (Process Supervisor, Fleet Manager & Log Streamer)

Build a Go service and CLI named `watchdog` that supervises managed processes/instances, runs health probes, buffers and streams logs, and exposes a control and log-streaming API.

## 1. Tech Stack & Constraints
- **Language:** Go (latest stable).
- **Dependencies:** Standard library first (`os/exec`, `context`, `sync`, `net/http`, `bufio`, `log/slog`, `syscall`). Only add external dependencies if strictly justified.
- **Portability:** Support Unix process-group isolation cleanly (`Setpgid: true` via build tags so non-Unix builds still compile cleanly).

## 2. Package Structure
Organize code cleanly under:
```text
watchdog/
├── cmd/
│   └── watchdog/
│       └── main.go              # Flag/config loading, signal handling, wiring
├── internal/
│   ├── supervisor/
│   │   ├── manager.go           # Fleet/worker registry, start/stop/restart/scale orchestration
│   │   ├── process.go           # Single child lifecycle, stdout/stderr pipes, exit wait
│   │   └── backoff.go           # Restart policies, exponential backoff, crash-loop breaker
│   ├── health/
│   │   └── probe.go             # HTTP/TCP readiness & liveness probes
│   ├── logs/
│   │   └── ringbuffer.go        # Bounded per-instance log ring buffer + live subscriber fan-out
│   └── api/
│       └── server.go            # HTTP JSON control & SSE/WebSocket log stream API
└── go.mod

```

## 3. Core Functional & Concurrency Requirements

1. **Process Lifecycle & Ownership:**
* Each managed instance must have a single owner goroutine managing its state transitions (`Starting`, `Running`, `Stopping`, `Backoff`, `Stopped`, `Failed`).
* Spawn each child process in its own process group (`Setpgid: true` on Unix).
* On stop/restart, send `SIGTERM` to the process group, wait for a configurable grace timeout, and escalate to `SIGKILL` if still alive so no orphaned child processes remain.


2. **Restart Policies & Crash-Loop Protection:**
* Support restart policies: `always`, `on-failure`, and `never`.
* Implement exponential backoff with jitter and configurable min/max delays.
* Track consecutive rapid failures and trip a crash-loop circuit breaker (`Failed` state) after exceeding a max failure threshold until manually reset/restarted.


3. **Health Probes:**
* Support periodic TCP and HTTP health probes per instance with configurable interval, timeout, initial delay, and failure threshold.
* Track readiness/liveness status and trigger an instance restart after `N` consecutive probe failures.


4. **Non-Blocking Log Ring Buffer & Fan-Out:**
* Capture `stdout` and `stderr` concurrently with safe line buffering (handling long lines gracefully).
* Store recent entries (with timestamp, stream `stdout`/`stderr`, and line content) in a bounded, thread-safe per-instance ring buffer.
* Broadcast live log lines to active subscribers using non-blocking sends so a slow or disconnected log consumer never blocks the child process's output pipes.


5. **Control & Streaming API:**
* Expose a clean HTTP JSON API to:
* List instances and inspect detailed state (PID, uptime, status, health, restart count, last exit code).
* Start, stop, restart, or dynamically register/remove instances.
* Fetch the last `N` lines from the log ring buffer.
* Stream live logs over Server-Sent Events (SSE) or WebSocket.




6. **Graceful Daemon Shutdown:**
* Catch `SIGINT` and `SIGTERM` via `signal.NotifyContext`.
* Stop accepting new start/create requests, gracefully terminate all active managed processes within their grace periods, close subscriber streams, and wait on all background goroutines before exiting.



## 4. Testing Requirements

* Write unit and integration tests using short-lived test commands (e.g., `go test` subprocess helper patterns—no external binaries or fragile `time.Sleep`-dependent assertions).
* Cover:
* Clean exit vs. unexpected crash with backoff and crash-loop tripping.
* Hung process ignoring `SIGTERM` being killed after grace period.
* TCP/HTTP health probe failure triggering restart.
* Slow log subscriber not blocking fast process output.
* Graceful daemon shutdown terminating all running children.



## 5. Execution Plan

1. Implement **Milestone 1** (`internal/logs`, `internal/supervisor/backoff.go`, `internal/supervisor/process.go`) with tests.
2. Implement **Milestone 2** (`internal/health`, `internal/supervisor/manager.go`) with tests.
3. Implement **Milestone 3** (`internal/api`, `cmd/watchdog/main.go`, sample config) with end-to-end tests.
4. Summarize the architecture, API endpoints, and how to run the binary and test suite.
