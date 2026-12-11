#!/usr/bin/env bash
# test.sh — full verification suite for watchdog.
# Runs: vet, unit/integration tests (with race detector), build, and
# an end-to-end smoke test against the real binary.
set -euo pipefail

cd "$(dirname "$0")"

PASS=0
FAIL=0
step() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
ok()   { printf '\033[32mPASS\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad()  { printf '\033[31mFAIL\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); }

# use a non-default port to avoid clashing with a dev instance
PORT="${WATCHDOG_TEST_PORT:-18787}"
BASE="http://127.0.0.1:${PORT}"

step "1/5 go vet"
if go vet ./...; then ok "go vet"; else bad "go vet"; fi

step "2/5 unit + integration tests (-race)"
if go test ./... -count=1 -race; then ok "go test -race"; else bad "go test -race"; fi

step "3/5 build binary"
if go build -o watchdog-bin ./cmd/watchdog; then ok "build"; else bad "build"; fi

step "4/5 end-to-end smoke test"
E2E_OK=1
cleanup() {
  [[ -n "${WPID:-}" ]] && kill -TERM "$WPID" 2>/dev/null || true
  [[ -n "${WPID:-}" ]] && wait "$WPID" 2>/dev/null || true
}
trap cleanup EXIT

./watchdog-bin -config config.example.json -listen "127.0.0.1:${PORT}" >/tmp/watchdog-e2e.log 2>&1 &
WPID=$!
sleep 1.5

if ! kill -0 "$WPID" 2>/dev/null; then
  echo "binary died:"; cat /tmp/watchdog-e2e.log
  bad "binary startup"
  E2E_OK=0
else
  # health
  H=$(curl -sf "$BASE/api/health" || true)
  [[ "$H" == *'"status":"ok"'* ]] && ok "GET /api/health" || { bad "GET /api/health ($H)"; E2E_OK=0; }

  # list contains autostarted instances
  LIST=$(curl -sf "$BASE/api/instances" || true)
  echo "$LIST" | grep -q '"id":"ticker-stdout"' && ok "GET /api/instances has ticker-stdout" || { bad "list instances"; E2E_OK=0; }
  echo "$LIST" | grep -q '"state":"Running"' && ok "autostart instance is Running" || { bad "autostart running"; E2E_OK=0; }

  # crash-loop instance restarts
  echo "$LIST" | grep -q '"id":"crashy"' && ok "crashy registered" || { bad "crashy missing"; E2E_OK=0; }

  # logs endpoint
  LOGS=$(curl -sf "$BASE/api/instances/ticker-stdout/logs?n=5" || true)
  echo "$LOGS" | grep -q '"content":"tick' && ok "GET logs returns tick lines" || { bad "logs endpoint ($LOGS)"; E2E_OK=0; }

  # create + autostart + stop + delete via API
  CREATE=$(curl -sf -X POST "$BASE/api/instances" -H 'Content-Type: application/json' \
    -d '{"id":"e2e-manual","command":"sh","args":["-c","while true; do echo run; sleep 1; done"],"policy":"always","autostart":true}' || true)
  echo "$CREATE" | grep -q '"id":"e2e-manual"' && ok "POST /api/instances" || { bad "create ($CREATE)"; E2E_OK=0; }
  sleep 0.7
  curl -sf -X POST "$BASE/api/instances/e2e-manual/stop" >/dev/null && ok "POST stop" || { bad "stop"; E2E_OK=0; }
  DEL=$(curl -sf -X DELETE "$BASE/api/instances/e2e-manual" || true)
  echo "$DEL" | grep -q '"deleted":"e2e-manual"' && ok "DELETE instance" || { bad "delete ($DEL)"; E2E_OK=0; }

  # SSE stream delivers at least one event within 3s
  SSE=$(curl -sfN --max-time 3 "$BASE/api/instances/ticker-stdout/stream" 2>/dev/null | head -5 || true)
  echo "$SSE" | grep -q '^data: ' && ok "SSE stream delivers events" || { bad "SSE stream"; E2E_OK=0; }

  # 404 for unknown instance
  CODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/instances/nope" || true)
  [[ "$CODE" == "404" ]] && ok "404 for unknown instance" || { bad "404 got $CODE"; E2E_OK=0; }

  # embedded dashboard served at /
  DASH=$(curl -sf "$BASE/" || true)
  echo "$DASH" | grep -q 'watchdog' && echo "$DASH" | grep -q 'EventSource' \
    && ok "GET / serves dashboard HTML" || { bad "dashboard HTML"; E2E_OK=0; }
  UICODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/ui" || true)
  [[ "$UICODE" == "302" ]] && ok "GET /ui redirects" || { bad "/ui got $UICODE"; E2E_OK=0; }
fi

step "5/5 graceful shutdown + orphan check"
# snapshot this test instance's children BEFORE shutdown so a user's own
# separately-running watchdog instance doesn't false-positive the check
CHILDREN=""
if [[ -n "${WPID:-}" ]]; then
  CHILDREN=$(pgrep -P "$WPID" 2>/dev/null || true)
  kill -TERM "$WPID"
  if wait "$WPID" 2>/dev/null; then
    ok "SIGTERM → clean exit 0"
  else
    bad "non-zero exit on SIGTERM"
    E2E_OK=0
  fi
  WPID=""
fi
sleep 0.5
# match ONLY the command line this script started (with its test port)
if pgrep -f "watchdog-bin -config config.example.json -listen 127.0.0.1:${PORT}" >/dev/null 2>&1; then
  bad "test watchdog-bin still running after shutdown"
  E2E_OK=0
else
  ok "binary exited"
fi
# no leftover children of the test instance
ORPHANS=0
for c in $CHILDREN; do
  if kill -0 "$c" 2>/dev/null; then
    ORPHANS=1
    echo "  orphaned child pid $c: $(ps -o command= -p "$c" 2>/dev/null)"
  fi
done
if [[ "$ORPHANS" -eq 0 ]]; then
  ok "no orphaned children"
else
  bad "orphaned child processes remain"
  E2E_OK=0
fi

printf '\n\033[1m== Summary ==\033[0m\n'
printf 'checks passed: %d\n' "$PASS"
printf 'checks failed: %d\n' "$FAIL"
if [[ "$FAIL" -gt 0 || "$E2E_OK" -eq 0 ]]; then
  printf '\n\033[31mRESULT: FAILED\033[0m\n'
  exit 1
fi
printf '\n\033[32mRESULT: ALL PASSED\033[0m\n'
