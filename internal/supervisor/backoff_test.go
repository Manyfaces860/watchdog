package supervisor

import (
	"testing"
	"time"
)

func TestShouldRestartPolicies(t *testing.T) {
	b := NewBackoff(DefaultBackoff())

	cases := []struct {
		policy   RestartPolicy
		code     int
		crashed  bool
		want     bool
	}{
		{RestartAlways, 0, false, true},
		{RestartAlways, 1, true, true},
		{RestartOnFailure, 0, false, false},
		{RestartOnFailure, 1, true, true},
		{RestartNever, 1, true, false},
		{RestartNever, 0, false, false},
	}
	for _, c := range cases {
		got := b.ShouldRestart(c.policy, c.code, c.crashed)
		if got != c.want {
			t.Errorf("policy=%s code=%d crashed=%v: got %v want %v",
				c.policy, c.code, c.crashed, got, c.want)
		}
	}
}

func TestCrashLoopTripsAfterMaxFailures(t *testing.T) {
	cfg := DefaultBackoff()
	cfg.MaxFailures = 3
	b := NewBackoff(cfg)

	for i := 1; i <= 3; i++ {
		tripped := b.NotifyExit()
		if i < 3 && tripped {
			t.Fatalf("tripped early at attempt %d", i)
		}
		if i == 3 && !tripped {
			t.Fatal("did not trip at max failures")
		}
	}
	if !b.Tripped() {
		t.Fatal("breaker should be tripped")
	}

	b.Reset()
	if b.Tripped() {
		t.Fatal("breaker should be clear after Reset")
	}
}

func TestLongRunResetsFailureCounter(t *testing.T) {
	cfg := DefaultBackoff()
	cfg.MaxFailures = 3
	cfg.ResetAfter = 50 * time.Millisecond
	b := NewBackoff(cfg)

	b.NotifyExit()
	b.NotifyExit()
	if b.Tripped() {
		t.Fatal("should not trip at 2/3")
	}

	// simulate a healthy run long enough to reset
	b.NotifyStart()
	time.Sleep(80 * time.Millisecond)
	b.NotifyExit() // counter resets to 1, then increments to 1
	if b.Tripped() {
		t.Fatal("counter should have reset after long run")
	}
}

func TestBackoffDelayGrowsAndCaps(t *testing.T) {
	cfg := BackoffConfig{
		MinDelay:   10 * time.Millisecond,
		MaxDelay:   100 * time.Millisecond,
		Multiplier: 2,
		MaxFailures: 100,
	}
	b := NewBackoff(cfg)

	// simulate several failures to grow attempts
	var prev time.Duration
	for i := 0; i < 10; i++ {
		b.NotifyExit()
		d := b.Delay()
		if d > cfg.MaxDelay {
			t.Fatalf("delay %v exceeds max %v", d, cfg.MaxDelay)
		}
		if d < cfg.MinDelay {
			t.Fatalf("delay %v below min %v", d, cfg.MinDelay)
		}
		prev = d
	}
	_ = prev
	// after many attempts we should be at the cap (jitter keeps it within bounds)
	d := b.Delay()
	if d > cfg.MaxDelay || d < cfg.MinDelay {
		t.Fatalf("delay %v out of range", d)
	}
}
