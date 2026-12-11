package health

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestTCPProbeSuccessAndFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()

	cfg := DefaultConfig()
	cfg.Target = ln.Addr().String()
	cfg.Interval = 20 * time.Millisecond
	cfg.Timeout = 50 * time.Millisecond
	cfg.FailureThreshold = 2

	p := NewProber(cfg)
	var unhealthyCount atomic.Int32
	p.OnUnhealthy = func(Status) { unhealthyCount.Add(1) }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)
	defer p.Stop()

	// healthy while listener is up
	waitFor(t, time.Second, "become healthy", func() bool {
		return p.Status().Healthy
	})

	// close listener → should trip unhealthy after threshold
	ln.Close()
	waitFor(t, 2*time.Second, "trip unhealthy", func() bool {
		return unhealthyCount.Load() >= 1
	})
	if p.Status().Healthy {
		t.Error("should be unhealthy")
	}
}

func TestHTTPProbe(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.Kind = HTTP
	cfg.Target = srv.URL
	cfg.Interval = 20 * time.Millisecond
	cfg.Timeout = 50 * time.Millisecond
	cfg.FailureThreshold = 2
	cfg.SuccessThreshold = 1

	p := NewProber(cfg)
	var unhealthy atomic.Int32
	p.OnUnhealthy = func(Status) { unhealthy.Add(1) }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)
	defer p.Stop()

	waitFor(t, time.Second, "healthy", func() bool { return p.Status().Healthy })

	healthy.Store(false)
	waitFor(t, 2*time.Second, "unhealthy", func() bool { return unhealthy.Load() >= 1 })

	// recover
	healthy.Store(true)
	waitFor(t, 2*time.Second, "recovered", func() bool { return p.Status().Healthy })
}

func TestInitialDelay(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Target = "127.0.0.1:1" // nothing listens
	cfg.InitialDelay = 200 * time.Millisecond
	cfg.Interval = 50 * time.Millisecond

	p := NewProber(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)
	defer p.Stop()

	time.Sleep(50 * time.Millisecond)
	if !p.Status().LastProbeAt.IsZero() {
		t.Error("probed before initial delay")
	}
	waitFor(t, 2*time.Second, "first probe after delay", func() bool {
		return !p.Status().LastProbeAt.IsZero()
	})
}

func TestStopWithoutStartIsNoop(t *testing.T) {
	p := NewProber(DefaultConfig())
	done := make(chan struct{})
	go func() { p.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Stop hung when never started")
	}
}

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
