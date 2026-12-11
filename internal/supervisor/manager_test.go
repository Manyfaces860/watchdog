package supervisor

import (
	"context"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"watchdog/internal/health"
)

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	m := NewManager(context.Background())
	t.Cleanup(m.Shutdown)
	return m
}

func TestManagerRegisterListGet(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	err := m.Register(InstanceConfig{
		ID:      "a",
		Command: helper,
		Args:    []string{"exit", "0"},
		Policy:  RestartNever,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := m.Register(InstanceConfig{ID: "a", Command: helper}); err == nil {
		t.Error("expected duplicate id error")
	}

	list := m.List()
	if len(list) != 1 || list[0].ID != "a" {
		t.Fatalf("list = %+v", list)
	}

	s, err := m.Get("a")
	if err != nil || s.ID != "a" {
		t.Errorf("get: %+v err=%v", s, err)
	}

	if _, err := m.Get("nope"); err == nil {
		t.Error("expected not found")
	}
}

func TestManagerStartStopLifecycle(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	m.Register(InstanceConfig{
		ID:      "life",
		Command: helper,
		Args:    []string{"hang"},
		Policy:  RestartNever,
	})

	if err := m.Start("life"); err != nil {
		t.Fatal(err)
	}
	if err := m.Start("life"); err == nil {
		t.Error("expected already running error")
	}

	waitFor(t, 3*time.Second, "running", func() bool {
		s, _ := m.Get("life")
		return s.State == StateRunning
	})

	if err := m.Stop("life"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "stopped", func() bool {
		s, _ := m.Get("life")
		return s.State == StateStopped
	})

	if err := m.Start("life"); err != nil {
		t.Fatalf("restart after stop: %v", err)
	}
	waitFor(t, 3*time.Second, "running again", func() bool {
		s, _ := m.Get("life")
		return s.State == StateRunning
	})
	m.Stop("life")
}

func TestManagerRestart(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	m.Register(InstanceConfig{
		ID:      "r",
		Command: helper,
		Args:    []string{"hang"},
		Policy:  RestartNever,
	})
	m.Start("r")
	waitFor(t, 3*time.Second, "running", func() bool {
		s, _ := m.Get("r")
		return s.State == StateRunning
	})
	oldPID := func() int { s, _ := m.Get("r"); return s.PID }()

	if err := m.Restart("r"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "running new pid", func() bool {
		s, _ := m.Get("r")
		return s.State == StateRunning && s.PID != oldPID
	})
	m.Stop("r")
}

func TestManagerUnregister(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	m.Register(InstanceConfig{ID: "u", Command: helper, Args: []string{"hang"}, Policy: RestartNever})
	m.Start("u")
	waitFor(t, 3*time.Second, "running", func() bool {
		s, _ := m.Get("u")
		return s.State == StateRunning
	})
	pid := func() int { s, _ := m.Get("u"); return s.PID }()

	if err := m.Unregister("u"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get("u"); err == nil {
		t.Error("should be gone")
	}
	waitFor(t, 2*time.Second, "child dead", func() bool {
		return !processAlive(pid)
	})
}

func TestManagerShutdownTerminatesChildren(t *testing.T) {
	m := NewManager(context.Background())
	helper := buildHelper(t)

	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("s%d", i)
		if err := m.Register(InstanceConfig{ID: id, Command: helper, Args: []string{"hang"}, Policy: RestartNever}); err != nil {
			t.Fatal(err)
		}
		if err := m.Start(id); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 3*time.Second, "all running", func() bool {
		list := m.List()
		if len(list) != 3 {
			return false
		}
		for _, s := range list {
			if s.State != StateRunning {
				return false
			}
		}
		return true
	})

	pids := []int{}
	for _, s := range m.List() {
		pids = append(pids, s.PID)
	}

	done := make(chan struct{})
	go func() { m.Shutdown(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown hung")
	}

	for _, pid := range pids {
		if processAlive(pid) {
			t.Errorf("pid %d still alive after shutdown", pid)
		}
	}

	if err := m.Register(InstanceConfig{ID: "x", Command: helper}); err == nil {
		t.Error("expected shutdown error")
	}
}

func TestHealthProbeFailureTriggersRestart(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()

	hcfg := health.DefaultConfig()
	hcfg.Kind = health.TCP
	hcfg.Target = addr
	hcfg.Interval = 50 * time.Millisecond
	hcfg.Timeout = 50 * time.Millisecond
	hcfg.FailureThreshold = 2

	err = m.Register(InstanceConfig{
		ID:        "health",
		Command:   helper,
		Args:      []string{"hang"},
		Policy:    RestartNever,
		Health:    &hcfg,
		Autostart: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	waitFor(t, 3*time.Second, "running", func() bool {
		s, _ := m.Get("health")
		return s.State == StateRunning
	})
	oldPID := func() int { s, _ := m.Get("health"); return s.PID }()

	// kill the listener → probe fails → threshold → restart
	ln.Close()

	waitFor(t, 5*time.Second, "restarted after probe failure", func() bool {
		s, _ := m.Get("health")
		return s.State == StateRunning && s.PID != oldPID && s.RestartCount >= 1
	})

	m.Stop("health")
}

func TestManagerLogsAccess(t *testing.T) {
	m := newTestManager(t)
	helper := buildHelper(t)

	m.Register(InstanceConfig{ID: "lg", Command: helper, Args: []string{"print", "3"}, Policy: RestartNever})
	m.Start("lg")

	waitFor(t, 3*time.Second, "logs", func() bool {
		rb, err := m.Logs("lg")
		return err == nil && rb.Len() >= 6
	})
	m.Stop("lg")
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return p.Signal(syscall.Signal(0)) == nil
}
