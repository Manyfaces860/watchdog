# watchdog — Build Memory

Project: Go process supervisor, fleet manager & log streamer.
Spec: `proj-desc.md`. Module: `watchdog` (Go 1.27.5, darwin/arm64).
Decisions: JSON config, SSE streaming, both config-file + API registration, Unix-first with `!unix` stubs.

## Status: PROJECT COMPLETE ✅ (2026-12-12) — incl. embedded dashboard

### Run it
```bash
go build -o watchdog-bin ./cmd/watchdog
./watchdog-bin -config config.example.json -listen 127.0.0.1:8787
# open http://127.0.0.1:8787/  ← embedded dashboard
./test.sh          # full suite: vet + race tests + build + e2e + dashboard (18 checks)
```

### API endpoints
```
GET    /api/health
GET    /api/instances
POST   /api/instances                    # create (autostart optional)
GET    /api/instances/{id}
DELETE /api/instances/{id}
POST   /api/instances/{id}/start|stop|restart|reset
GET    /api/instances/{id}/logs?n=100
GET    /api/instances/{id}/stream         # SSE (data: {json}\n\n, : ping heartbeat)
GET    /                                # embedded dashboard (single-file HTML)
GET    /ui                              # 302 → /
```

### Package map (all complete)
- `cmd/watchdog/main.go` — flags (`-config`, `-listen`, `-log-level`), JSON config with string durations ("5s"), `signal.NotifyContext`, HTTP+manager graceful shutdown. Explicit `-listen` flag beats config; config beats default (`flagWasSet`).
- `internal/supervisor/` — `manager.go` (fleet), `process.go` (owner-goroutine state machine), `backoff.go` (policies+breaker), `process_unix.go`/`process_other.go` (build-tagged Setpgid).
- `internal/health/probe.go` — TCP/HTTP probes, edge-triggered OnUnhealthy/OnHealthy.
- `internal/logs/ringbuffer.go` — bounded ring + non-blocking fan-out.
- `internal/api/server.go` — stdlib `ServeMux` method patterns (`GET /api/.../{id}`), SSE.
- `config.example.json` — ticker, crashy (backoff demo), http-echo (health probe demo).

### Architecture
Owner goroutine per instance: Starting→Running→Stopping→Backoff→Stopped/Failed.
Stop: SIGTERM to process group → grace wait on exitCh → SIGKILL.
Health fail N times → async restartInstance (new Process, carryRestartCount+1).
Slow SSE/log consumers get drops (buffered ch, select default) — never block child pipes.
Shutdown: rejecting Register/Start → stop probers → cancel ctx → proc.Stop each → wg.Wait.

---

## Milestone history + gotchas archive

### M1 (logs, backoff, process) ✅
- `internal/logs/ringbuffer.go` — bounded thread-safe ring; non-blocking subscriber fan-out.
- `internal/supervisor/backoff.go` — always/on-failure/never; exp backoff+jitter; crash-loop breaker.
- `internal/supervisor/process.go` — owner-goroutine state machine; SIGTERM→grace→SIGKILL.
- `process_unix.go`/`process_other.go` — Setpgid via build tags.
- **Gotchas:**
  1. Go select cannot have two channel receives in one case (`case <-a, <-b:` invalid).
  2. Helper test binaries via `buildHelper(t)`: modes `exit N`, `print N`, `hang` (prints `ready` AFTER signal.Ignore), `loop`.
  3. Race: SIGTERM before helper's `signal.Ignore` installs — wait for `ready` log line before Stop.
  4. Initial Process state is `Stopped` — never `waitForState(Stopped)`; wait for `LastExit != nil`.
  5. `ResetAfter` ≤ process runtime → breaker never trips in tests; use `ResetAfter: time.Hour`.
  6. Only one `cmd.Wait()` — pass exitCh into terminate; don't poll ProcessState.
  7. `fastBackoff()` in tests: Min 5ms, Max 20ms, no jitter, MaxFailures 100.

### M2 (health, manager) ✅
- `internal/health/probe.go` — TCP/HTTP probes; edge-triggered callbacks via `unhealthyNotified` flag.
- `internal/supervisor/manager.go` — fleet registry + lifecycle + health-triggered restart.
- **Gotchas:**
  8. Edge-trigger health callbacks with explicit flag — `wasHealthy` starts false and never trips.
  9. Never `prober.Stop()` synchronously inside OnUnhealthy (probe-loop goroutine) → always `go func()`.
  10. All `mg.running`/`mg.proc` reads need `m.mu` — snapshot pointers under lock.
  11. Process replacement resets RestartCount — `carryRestartCount(n)`.
  12. Manager.Stop on never-started hangs — gate on `wasRunning`; Prober.Stop no-ops if never started.
  13. restartInstance re-checks registration after async gap — compare `*managed` pointer under lock.

### M3 (API, main, config, e2e) ✅
- `internal/api/server.go` — REST + SSE; managerAPI interface for testability.
- `internal/api/ui.go` + `ui/index.html` — `//go:embed ui/index.html`; routes `GET /{$}` (exact root!) and `GET /ui` → 302. Single-file vanilla-JS dashboard: cards with state badges/health dots/meta, action buttons, SSE log pane (one at a time, clear-on-open, pause/clear/stick-to-bottom), new-instance modal, 2s list polling + 5s health, error toasts.
- `cmd/watchdog/main.go` — custom `Duration` type for "5s" JSON; signal.NotifyContext; graceful shutdown.
- `config.example.json`, `test.sh` (18 checks: vet, race tests, build, live API smoke, dashboard HTML, SIGTERM orphan check).
- **Gotchas:**
  14. `time.Duration` JSON is nanoseconds — custom Duration type unmarshals "5s" strings (config DTOs).
  15. API Server field must be interface value, not `*interface` (`mgr managerAPI` not `*managerAPI`).
  16. `http.DefaultClient.Do` not `http.Do` in tests.
  17. CLI flag precedence: `flag.Visit` to detect explicit `-listen`; flag > config > default.
  18. Stop path should record `lastExit` and clear `pid` or snapshot shows stale PID.
  19. macOS has no `timeout` command — use `curl --max-time` in scripts.

### M4 (embedded dashboard) ✅
- `internal/api/ui/index.html` (~600 lines single file), `internal/api/ui.go` (embed), `TestDashboardServesHTML`, test.sh +2 checks (18 total).
- **Gotchas:**
  20. `go:embed` cannot reach parent dirs — `ui/` must live inside `internal/api/`.
  21. ServeMux root route must be `GET /{$}` — bare `GET /` is a subtree match that swallows everything.
  22. SSE server resends last-50 history on every (re)connect → JS clears log pane on every `EventSource.onopen`.
  23. Re-rendering the card DOM (2s poll) destroys `#logbox` but NOT the EventSource — handlers must re-query the DOM per message; `state.paused` must be re-applied in cardHTML or the paused UI resets.
  24. `InstanceConfig.gracePeriod` is raw nanoseconds in JSON — dashboard create form omits it entirely (only sends id/command/args/policy/autostart/dir).
  25. Orphan checks in test.sh must match the TEST's exact cmdline/port and snapshot child PIDs (`pgrep -P $WPID`) before shutdown — a user's own manually-started instance causes false positives with broad `pgrep -f watchdog-bin`.

### Test commands
```
go vet ./...
go test ./... -count=1 -race
./test.sh    # 18-check full suite
```

### File inventory
```
watchdog/
├── memory.md, proj-desc.md, test.sh, config.example.json, go.mod
├── cmd/watchdog/main.go
└── internal/
    ├── api/server.go + server_test.go, ui.go, ui/index.html
    ├── health/probe.go + probe_test.go
    ├── logs/ringbuffer.go + ringbuffer_test.go
    └── supervisor/{manager,process,backoff,process_unix,process_other}.go + tests
```
