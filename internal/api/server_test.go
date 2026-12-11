package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"watchdog/internal/supervisor"
)

// testEnv wires a real Manager + API server with helper children.
func testEnv(t *testing.T) (*httptest.Server, *supervisor.Manager, string) {
	t.Helper()
	helper := buildHelper(t)
	mgr := supervisor.NewManager(context.Background())
	t.Cleanup(mgr.Shutdown)
	srv := httptest.NewServer(New(mgr).Handler())
	t.Cleanup(srv.Close)
	return srv, mgr, helper
}

func TestE2EListAndHealth(t *testing.T) {
	srv, _, _ := testEnv(t)

	resp, err := http.Get(srv.URL + "/api/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("health status %d", resp.StatusCode)
	}

	resp2, err := http.Get(srv.URL + "/api/instances")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var list []supervisor.Snapshot
	if err := json.NewDecoder(resp2.Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 0 {
		t.Errorf("want empty list, got %d", len(list))
	}
}

func TestE2EFullLifecycle(t *testing.T) {
	srv, _, helper := testEnv(t)

	// create
	body := fmt.Sprintf(`{"id":"web","command":%q,"args":["hang"],"policy":"never","autostart":false}`, helper)
	resp, err := http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status %d", resp.StatusCode)
	}

	// duplicate rejected
	resp, _ = http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(body))
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Errorf("dup status %d, want 409", resp.StatusCode)
	}

	// start
	resp, err = http.Post(srv.URL+"/api/instances/web/start", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("start status %d", resp.StatusCode)
	}

	// running
	waitAPI(t, srv.URL+"/api/instances/web", func(s supervisor.Snapshot) bool {
		return s.State == supervisor.StateRunning && s.PID > 0
	})

	// logs endpoint (empty ok before any output)
	resp, _ = http.Get(srv.URL + "/api/instances/web/logs?n=10")
	if resp.StatusCode != 200 {
		t.Errorf("logs status %d", resp.StatusCode)
	}
	resp.Body.Close()

	// stop
	resp, _ = http.Post(srv.URL+"/api/instances/web/stop", "", nil)
	resp.Body.Close()
	waitAPI(t, srv.URL+"/api/instances/web", func(s supervisor.Snapshot) bool {
		return s.State == supervisor.StateStopped
	})

	// restart → running again
	resp, _ = http.Post(srv.URL+"/api/instances/web/restart", "", nil)
	resp.Body.Close()
	waitAPI(t, srv.URL+"/api/instances/web", func(s supervisor.Snapshot) bool {
		return s.State == supervisor.StateRunning
	})

	// delete
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/api/instances/web", nil)
	resp, _ = http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Errorf("delete status %d", resp.StatusCode)
	}

	// gone
	resp, _ = http.Get(srv.URL + "/api/instances/web")
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Errorf("after delete status %d, want 404", resp.StatusCode)
	}
}

func TestE2ELogsCaptureViaAPI(t *testing.T) {
	srv, _, helper := testEnv(t)

	body := fmt.Sprintf(`{"id":"printer","command":%q,"args":["print","5"],"policy":"never","autostart":true}`, helper)
	resp, err := http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	// wait for logs to appear
	deadline := time.After(5 * time.Second)
	for {
		r, err := http.Get(srv.URL + "/api/instances/printer/logs?n=100")
		if err == nil {
			var payload struct {
				Entries []map[string]any `json:"entries"`
			}
			json.NewDecoder(r.Body).Decode(&payload)
			r.Body.Close()
			if len(payload.Entries) >= 10 {
				var sawOut, sawErr bool
				for _, e := range payload.Entries {
					switch e["stream"] {
					case "stdout":
						sawOut = true
					case "stderr":
						sawErr = true
					}
				}
				if sawOut && sawErr {
					return // success
				}
			}
		}
		select {
		case <-deadline:
			t.Fatal("did not capture stdout+stderr via API")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestE2ESSEStream(t *testing.T) {
	srv, mgr, helper := testEnv(t)

	// instance that prints continuously
	body := fmt.Sprintf(`{"id":"streamer","command":"sh","args":["-c","while true; do echo hello-$RANDOM; sleep 0.05; done"],"policy":"always","autostart":true,"logBufSize":100}`)
	_ = helper
	resp, err := http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	// give it a moment to produce lines
	time.Sleep(200 * time.Millisecond)

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/instances/streamer/stream", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req = req.WithContext(ctx)

	httpResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer httpResp.Body.Close()

	if ct := httpResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}

	// read a few SSE events
	reader := bufio.NewReader(httpResp.Body)
	gotData := 0
	deadline := time.After(2 * time.Second)
	for gotData < 3 {
		lineCh := make(chan string, 1)
		go func() {
			line, err := reader.ReadString('\n')
			if err != nil {
				close(lineCh)
				return
			}
			lineCh <- line
		}()
		select {
		case line, ok := <-lineCh:
			if !ok || line == "" {
				t.Fatalf("stream ended early after %d events", gotData)
			}
			if strings.HasPrefix(line, "data: ") {
				gotData++
			}
		case <-deadline:
			t.Fatalf("timeout, got %d events", gotData)
		}
	}
	_ = mgr
}

func TestDashboardServesHTML(t *testing.T) {
	srv, _, _ := testEnv(t)

	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("GET / status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Errorf("content-type = %q, want text/html", ct)
	}
	body, _ := io.ReadAll(resp.Body)
	html := string(body)
	for _, marker := range []string{"watchdog", "/api/instances", "EventSource"} {
		if !strings.Contains(html, marker) {
			t.Errorf("dashboard HTML missing marker %q", marker)
		}
	}

	// /ui redirects to /
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp2, err := client.Get(srv.URL + "/ui")
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusFound {
		t.Errorf("GET /ui status %d, want 302", resp2.StatusCode)
	}
}

func TestE2ECreateValidationError(t *testing.T) {
	srv, _, _ := testEnv(t)

	// missing id
	resp, _ := http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(`{"command":"/bin/true"}`))
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict && resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status %d for missing id", resp.StatusCode)
	}

	// bad JSON
	resp, _ = http.Post(srv.URL+"/api/instances", "application/json", strings.NewReader(`{`))
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status %d for bad JSON", resp.StatusCode)
	}
}

// helpers

func waitAPI(t *testing.T, url string, cond func(supervisor.Snapshot) bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		resp, err := http.Get(url)
		if err == nil {
			var s supervisor.Snapshot
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if json.Unmarshal(body, &s) == nil && cond(s) {
				return
			}
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for %s", url)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// buildHelper mirrors supervisor's test helper (kept local to avoid export).
func buildHelper(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	src := dir + "/helper.go"
	code := `package main
import ("fmt";"os";"os/signal";"syscall";"time")
func main() {
	switch os.Args[1] {
	case "exit":
		fmt.Fprintln(os.Stdout, "bye")
		os.Exit(atoi(os.Args[2]))
	case "print":
		n := atoi(os.Args[2])
		for i := 0; i < n; i++ {
			fmt.Fprintf(os.Stdout, "out-%d\n", i)
			fmt.Fprintf(os.Stderr, "err-%d\n", i)
		}
	case "hang":
		signal.Ignore(syscall.SIGTERM)
		fmt.Fprintln(os.Stdout, "ready")
		for { time.Sleep(time.Hour) }
	case "loop":
		fmt.Fprintln(os.Stderr, "crash")
		os.Exit(1)
	}
}
func atoi(s string) int { n := 0; for _, c := range s { n = n*10 + int(c-'0') }; return n }
`
	if err := os.WriteFile(src, []byte(code), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := dir + "/helper"
	cmd := exec.Command("go", "build", "-o", bin, src)
	cmd.Env = os.Environ()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build helper: %v\n%s", err, out)
	}
	return bin
}
