package supervisor

import (
	"math/rand"
	"sync"
	"time"
)

// RestartPolicy controls when an instance is restarted after exit.
type RestartPolicy string

const (
	RestartAlways     RestartPolicy = "always"
	RestartOnFailure  RestartPolicy = "on-failure"
	RestartNever      RestartPolicy = "never"
)

// BackoffConfig tunes the exponential backoff and crash-loop breaker.
type BackoffConfig struct {
	MinDelay       time.Duration // first retry delay
	MaxDelay       time.Duration // cap
	Multiplier     float64       // growth factor per attempt
	JitterFraction float64       // 0..1, fraction of delay randomized
	MaxFailures    int           // consecutive rapid failures before breaker trips
	ResetAfter     time.Duration // a running instance this long resets the counter
}

// DefaultBackoff returns sensible defaults.
func DefaultBackoff() BackoffConfig {
	return BackoffConfig{
		MinDelay:       500 * time.Millisecond,
		MaxDelay:       30 * time.Second,
		Multiplier:     2.0,
		JitterFraction: 0.2,
		MaxFailures:    5,
		ResetAfter:     30 * time.Second,
	}
}

// Backoff computes delays and tracks the crash-loop breaker.
// Safe for concurrent use.
type Backoff struct {
	mu   sync.Mutex
	cfg  BackoffConfig
	rand *rand.Rand

	attempts   int           // consecutive failures since last reset
	lastStart  time.Time     // when the instance last entered Running
	breakerTripped bool
}

func NewBackoff(cfg BackoffConfig) *Backoff {
	if cfg.MinDelay <= 0 {
		cfg.MinDelay = 500 * time.Millisecond
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	if cfg.Multiplier < 1 {
		cfg.Multiplier = 2
	}
	if cfg.JitterFraction < 0 {
		cfg.JitterFraction = 0
	}
	if cfg.JitterFraction > 1 {
		cfg.JitterFraction = 1
	}
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = 5
	}
	if cfg.ResetAfter <= 0 {
		cfg.ResetAfter = 30 * time.Second
	}
	return &Backoff{cfg: cfg, rand: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

// ShouldRestart reports whether the instance should be restarted given
// its restart policy and exit code. Clean exit (code 0) counts as success.
func (b *Backoff) ShouldRestart(policy RestartPolicy, exitCode int, crashed bool) bool {
	switch policy {
	case RestartAlways:
		return true
	case RestartOnFailure:
		return crashed || exitCode != 0
	case RestartNever:
		return false
	default:
		return false
	}
}

// NotifyStart records that the instance entered Running. If it stayed up
// long enough, the consecutive-failure counter resets.
func (b *Backoff) NotifyStart() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lastStart = time.Now()
}

// NotifyExit records an exit. Returns whether the crash-loop breaker tripped
// as a result of this failure.
func (b *Backoff) NotifyExit() (tripped bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// If the process ran long enough, reset the counter.
	if !b.lastStart.IsZero() && time.Since(b.lastStart) >= b.cfg.ResetAfter {
		b.attempts = 0
	}
	b.attempts++
	if b.attempts >= b.cfg.MaxFailures {
		b.breakerTripped = true
		return true
	}
	return false
}

// Tripped reports whether the crash-loop breaker is active.
func (b *Backoff) Tripped() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.breakerTripped
}

// Reset manually clears the breaker and failure counter (manual restart).
func (b *Backoff) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempts = 0
	b.breakerTripped = false
	b.lastStart = time.Time{}
}

// Delay returns the sleep before the next restart attempt.
// Attempt numbering starts at 1 after the first failure.
func (b *Backoff) Delay() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	attempt := b.attempts
	if attempt < 1 {
		attempt = 1
	}
	d := float64(b.cfg.MinDelay) * pow(b.cfg.Multiplier, float64(attempt-1))
	if d > float64(b.cfg.MaxDelay) {
		d = float64(b.cfg.MaxDelay)
	}
	// jitter: d ± j*d/2-ish, keep positive
	j := b.cfg.JitterFraction * d
	if j > 0 {
		d = d - j/2 + b.rand.Float64()*j
	}
	if d < float64(b.cfg.MinDelay) {
		d = float64(b.cfg.MinDelay)
	}
	if d > float64(b.cfg.MaxDelay) {
		d = float64(b.cfg.MaxDelay)
	}
	return time.Duration(d)
}

func pow(base, exp float64) float64 {
	result := 1.0
	for i := 0.0; i < exp; i++ {
		result *= base
	}
	return result
}
