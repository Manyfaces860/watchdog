# 🐕 watchdog

A **zero-dependency Go process supervisor, fleet manager, and live log streamer** with an embedded web dashboard.

Watchdog babysits your other programs: it starts them, restarts them when they crash (with smart backoff), health-checks them over TCP/HTTP, captures their output into bounded buffers, and gives you a REST API + SSE log stream + browser dashboard to control the whole fleet.

- **stdlib only** — no external dependencies, single static binary
- **Supervision** — restart policies, exponential backoff with jitter, crash-loop circuit breaker
- **Health probes** — periodic TCP/HTTP checks; N consecutive failures trigger a restart
- **Log streaming** — bounded per-instance ring buffers, non-blocking fan-out, live SSE
- **Embedded dashboard** — dark-themed UI served at `/`, no build step or CDN
- **Clean shutdown** — SIGTERM → grace period → SIGKILL to every child's process group, no orphans

---

## Quick start

```bash
git clone https://github.com/Manyfaces860/watchdog.git
cd watchdog

go build -o watchdog-bin ./cmd/watchdog
./watchdog-bin -config config.example.json
```

Then open **http://127.0.0.1:8787/** for the dashboard.

```bash
# or hit the API directly
curl localhost:8787/api/instances
curl -N localhost:8787/api/instances/ticker-stdout/stream   # live logs
```

Run the full verification suite (vet + race tests + build + e2e + dashboard checks):

```bash
./test.sh
```

---

## Architecture

```mermaid
flowchart TB
    subgraph clients["Clients"]
        browser["Browser dashboard<br/>GET /"]
        cli["curl / scripts / SDKs"]
    end

    subgraph daemon["watchdog daemon"]
        api["internal/api<br/>REST + SSE + embedded UI"]
        mgr["supervisor.Manager<br/>fleet registry & orchestration"]

        subgraph instance["Instance × N (one owner goroutine each)"]
            proc["Process<br/>state machine + backoff"]
            prober["health.Prober<br/>TCP / HTTP probes"]
            ring["logs.RingBuffer<br/>bounded, thread-safe"]
        end
    end

    child["Managed child process<br/>(own process group)"]

    browser <-->|"REST + SSE"| api
    cli -->|"REST"| api
    api --> mgr
    mgr --> proc
    mgr --> prober

    proc -->|"SIGTERM → grace → SIGKILL"| child
    child -->|"stdout / stderr"| ring
    ring -->|"non-blocking fan-out"| api
    prober -->|"N failures → restart"| mgr
```

**Data flow:** the API never touches children directly — everything goes through `Manager`, which owns each instance's single owner goroutine. Child output is pumped into a per-instance ring buffer; slow SSE/log consumers get dropped lines, never blocking the child's pipes.

## Supervision state machine

Each instance is driven by exactly **one owner goroutine**, so state transitions need no locks:

```mermaid
stateDiagram-v2
    [*] --> Stopped
    Stopped --> Starting: start / autostart
    Starting --> Running: exec ok
    Running --> Stopping: stop / restart
    Stopping --> Stopped: SIGTERM → grace → SIGKILL
    Running --> Backoff: exit & restart allowed
    Running --> Stopped: exit & policy says no
    Backoff --> Starting: timer expires
    Backoff --> Failed: max failures (breaker)
    Failed --> Starting: manual reset / restart
    Failed --> Stopped: stop
```

- **Backoff** — exponential delay with jitter between restart attempts (`minDelay` → `maxDelay`, ×`multiplier` ± jitter)
- **Failed** — circuit breaker tripped after `maxFailures` rapid crashes; waits for a manual `reset`/`restart`
- **Stopping** — `SIGTERM` to the whole process group, wait `gracePeriod`, escalate to `SIGKILL` if needed

## Configuration

Pass a JSON file with `-config` (see [`config.example.json`](config.example.json)):

```json
{
  "listen": "127.0.0.1:8787",
  "logLevel": "info",
  "instances": [
    {
      "id": "ticker-stdout",
      "command": "sh",
      "args": ["-c", "while true; do echo \"tick $(date +%s)\"; sleep 1; done"],
      "policy": "always",
      "autostart": true,
      "gracePeriod": "5s",
      "backoff": {
        "minDelay": "1s", "maxDelay": "30s",
        "multiplier": 2.0, "jitter": 0.2,
        "maxFailures": 5, "resetAfter": "60s"
      }
    },
    {
      "id": "http-echo",
      "command": "sh",
      "args": ["-c", "while true; do echo -n; sleep 1; done"],
      "policy": "on-failure",
      "autostart": false,
      "health": {
        "kind": "http", "target": "http://127.0.0.1:9999/healthz",
        "interval": "5s", "timeout": "2s",
        "initialDelay": "3s",
        "failureThreshold": 3, "successThreshold": 2
      }
    }
  ]
}
```

Durations are human-friendly strings (`"5s"`, `"1m30s"`). Instances can also be registered at runtime via `POST /api/instances`.

| Field | Notes |
|---|---|
| `listen` | API/dashboard bind address (default `127.0.0.1:8787`) |
| `policy` | `always` \| `on-failure` \| `never` |
| `gracePeriod` | SIGTERM → SIGKILL window (default `5s`) |
| `backoff` | min/max delay, multiplier, jitter fraction, maxFailures, resetAfter |
| `health` | `kind`: `tcp` or `http`; interval/timeout/initialDelay/thresholds |
| `autostart` | start the instance when watchdog boots |

CLI flags: `-config`, `-listen`, `-log-level` (explicit flags override the config file).

## HTTP API

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Embedded dashboard |
| `GET` | `/api/health` | Daemon health (`ok` / `shutting_down`) |
| `GET` | `/api/instances` | List all instances (state, pid, uptime, restarts, health…) |
| `POST` | `/api/instances` | Register an instance (`{"id","command","args","policy","autostart"}`) |
| `GET` | `/api/instances/{id}` | Instance snapshot |
| `DELETE` | `/api/instances/{id}` | Stop + remove |
| `POST` | `/api/instances/{id}/start` | Start |
| `POST` | `/api/instances/{id}/stop` | Stop (graceful) |
| `POST` | `/api/instances/{id}/restart` | Restart |
| `POST` | `/api/instances/{id}/reset` | Clear crash-loop breaker |
| `GET` | `/api/instances/{id}/logs?n=100` | Last *n* buffered lines |
| `GET` | `/api/instances/{id}/stream` | **SSE** live log stream (history first, then live) |

Error responses are JSON: `{"error": "message"}` (404 unknown instance, 409 conflict/duplicate, 503 shutting down).

### Stream logs with curl

```bash
curl -N http://127.0.0.1:8787/api/instances/ticker-stdout/stream
# data: {"time":"...","stream":"stdout","content":"tick 1797017183"}
```

## Dashboard

Served at `/` — a single embedded HTML file (vanilla JS, no CDN, no build step):

- Instance cards with color-coded state badges, health dots, pid/uptime/restart counts
- Start / Stop / Restart / Reset / Delete buttons per instance
- Expandable **live log pane** (SSE) with pause, clear, and stick-to-bottom scrolling
- New-instance form, 2-second auto-refresh, error toasts

## Testing

```bash
go vet ./...
go test ./... -count=1 -race   # unit + integration with race detector
./test.sh                       # full suite: vet, race tests, build, e2e smoke, dashboard (18 checks)
```

Tests build short-lived helper binaries on the fly (`exit N`, `print N`, `hang`, `loop`) — no external test dependencies, no flaky sleep-based assertions. Covered: clean exit vs crash-loop tripping, SIGTERM-ignoring children killed after grace, health-probe-triggered restarts, slow log subscribers not blocking children, graceful shutdown leaving no orphans.

## Project layout

```text
watchdog/
├── cmd/watchdog/main.go            # flags, JSON config, signal handling, wiring
├── internal/
│   ├── supervisor/
│   │   ├── manager.go              # fleet registry, lifecycle, health-restart wiring
│   │   ├── process.go              # single owner-goroutine state machine
│   │   ├── backoff.go              # policies, exponential backoff, circuit breaker
│   │   └── process_unix.go         # Setpgid process-group isolation (build-tagged)
│   ├── health/probe.go             # TCP/HTTP probes, edge-triggered callbacks
│   ├── logs/ringbuffer.go          # bounded ring buffer + non-blocking fan-out
│   └── api/
│       ├── server.go               # REST + SSE endpoints
│       ├── ui.go                   # go:embed dashboard
│       └── ui/index.html           # single-file web UI
├── config.example.json
├── test.sh                         # full verification suite
└── proj-desc.md                    # original specification
```

## License

No license specified yet.
