package supervisor

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// buildHelper compiles a tiny helper binary once per test binary.
func buildHelper(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "helper.go")
	// helper modes:
	//   exit N        – print bye, exit with code N
	//   print N       – print N lines to stdout+stderr then exit 0
	//   hang          – print ready, ignore SIGTERM, sleep forever
	//   loop          – print crash to stderr, exit 1
	code := `package main
import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)
func main() {
	mode := os.Args[1]
	switch mode {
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
		fmt.Fprintln(os.Stdout, "ready") // signals ignore is installed
		for {
			time.Sleep(time.Hour)
		}
	case "loop":
		fmt.Fprintln(os.Stderr, "crash")
		os.Exit(1)
	}
}
func atoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}
`
	if err := os.WriteFile(src, []byte(code), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "helper")
	cmd := exec.Command("go", "build", "-o", bin, src)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build helper: %v\n%s", err, out)
	}
	return bin
}

func fastBackoff() BackoffConfig {
	return BackoffConfig{
		MinDelay:       5 * time.Millisecond,
		MaxDelay:       20 * time.Millisecond,
		Multiplier:     2,
		JitterFraction: 0,
		MaxFailures:    100,
		ResetAfter:     time.Millisecond,
	}
}

// waitFor polls until cond is true or fails the test.
func waitFor(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		if cond() {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timeout: %s", msg)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestCleanExitWithOnFailureStops(t *testing.T) {
	helper := buildHelper(t)
	p := NewProcess(ProcessSpec{
		ID:          "clean",
		Command:     helper,
		Args:        []string{"exit", "0"},
		Policy:      RestartOnFailure,
		Backoff:     fastBackoff(),
		LogBufSize:  10,
		GracePeriod: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	// wait until the child has actually run and exited
	waitFor(t, 3*time.Second, "clean exit recorded", func() bool {
		s := p.Snapshot()
		return s.LastExit != nil && s.State == StateStopped
	})

	s := p.Snapshot()
	if s.LastExit.Code != 0 {
		t.Fatalf("want exit 0, got %+v", s.LastExit)
	}
	if s.RestartCount != 0 {
		t.Errorf("should not restart on clean exit with on-failure, got %d", s.RestartCount)
	}
}

func TestCrashRestartsWithBackoffAndLogs(t *testing.T) {
	helper := buildHelper(t)
	p := NewProcess(ProcessSpec{
		ID:          "crash",
		Command:     helper,
		Args:        []string{"loop"},
		Policy:      RestartAlways,
		Backoff:     fastBackoff(),
		LogBufSize:  100,
		GracePeriod: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	waitFor(t, 3*time.Second, "multiple restarts", func() bool {
		return p.Snapshot().RestartCount >= 3
	})

	entries := p.Logs().Last(50)
	if len(entries) == 0 {
		t.Fatal("expected crash output in log buffer")
	}
	cancel()
	p.Stop()
}

func TestHungProcessKilledAfterGrace(t *testing.T) {
	helper := buildHelper(t)
	p := NewProcess(ProcessSpec{
		ID:          "hang",
		Command:     helper,
		Args:        []string{"hang"},
		Policy:      RestartNever,
		Backoff:     fastBackoff(),
		LogBufSize:  10,
		GracePeriod: 300 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	// wait until the helper prints "ready" — signal.Ignore is installed
	waitFor(t, 3*time.Second, "helper ready", func() bool {
		for _, e := range p.Logs().Last(10) {
			if e.Content == "ready" {
				return true
			}
		}
		return false
	})

	start := time.Now()
	p.Stop() // SIGTERM ignored → SIGKILL after grace
	elapsed := time.Since(start)

	if elapsed < 250*time.Millisecond {
		t.Errorf("returned too fast (%v), SIGKILL escalation may not have run", elapsed)
	}
	if elapsed > 3*time.Second {
		t.Errorf("took too long (%v), SIGKILL not sent?", elapsed)
	}
	if s := p.Snapshot(); s.State != StateStopped {
		t.Errorf("state = %s, want Stopped", s.State)
	}
}

func TestCrashLoopBreakerTripsToFailed(t *testing.T) {
	helper := buildHelper(t)
	cfg := fastBackoff()
	cfg.MaxFailures = 3
	cfg.ResetAfter = time.Hour // never reset during this short test
	p := NewProcess(ProcessSpec{
		ID:          "breaker",
		Command:     helper,
		Args:        []string{"loop"},
		Policy:      RestartAlways,
		Backoff:     cfg,
		LogBufSize:  10,
		GracePeriod: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	waitFor(t, 5*time.Second, "breaker trips", func() bool {
		return p.Snapshot().State == StateFailed
	})

	s := p.Snapshot()
	if s.RestartCount < 3 {
		t.Errorf("restartCount=%d, want >= 3", s.RestartCount)
	}
}

func TestStopDuringBackoff(t *testing.T) {
	helper := buildHelper(t)
	cfg := fastBackoff()
	cfg.MinDelay = 5 * time.Second // long backoff so we stop during it
	cfg.MaxDelay = 5 * time.Second
	p := NewProcess(ProcessSpec{
		ID:          "stopbackoff",
		Command:     helper,
		Args:        []string{"loop"},
		Policy:      RestartAlways,
		Backoff:     cfg,
		LogBufSize:  10,
		GracePeriod: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	// wait for first crash → Backoff state
	waitFor(t, 3*time.Second, "backoff state", func() bool {
		return p.Snapshot().State == StateBackoff
	})

	start := time.Now()
	p.Stop()
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Stop during backoff took %v, should be immediate", d)
	}
	if s := p.Snapshot(); s.State != StateStopped {
		t.Errorf("state=%s want Stopped", s.State)
	}
}

func TestLogCapture(t *testing.T) {
	helper := buildHelper(t)
	p := NewProcess(ProcessSpec{
		ID:          "logs",
		Command:     helper,
		Args:        []string{"print", "5"},
		Policy:      RestartNever,
		Backoff:     fastBackoff(),
		LogBufSize:  100,
		GracePeriod: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	waitFor(t, 3*time.Second, "logs captured", func() bool {
		return p.Logs().Len() >= 10 && p.Snapshot().State == StateStopped
	})

	entries := p.Logs().Last(100)
	var sawOut, sawErr bool
	for _, e := range entries {
		if e.Stream == "stdout" {
			sawOut = true
		}
		if e.Stream == "stderr" {
			sawErr = true
		}
	}
	if !sawOut || !sawErr {
		t.Errorf("missing streams: stdout=%v stderr=%v", sawOut, sawErr)
	}
}
