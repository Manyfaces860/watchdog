package health

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// Kind selects the probe type.
type Kind string

const (
	TCP  Kind = "tcp"
	HTTP Kind = "http"
)

// Config tunes a probe. Zero values get defaults where sensible.
type Config struct {
	Kind           Kind          `json:"kind"`                      // "tcp" | "http"
	Target         string        `json:"target"`                    // "host:port" for tcp, full URL for http
	Interval       time.Duration `json:"interval"`                  // time between probes
	Timeout        time.Duration `json:"timeout"`                   // per-probe timeout
	InitialDelay   time.Duration `json:"initialDelay"`              // wait before first probe
	FailureThreshold int         `json:"failureThreshold"`          // consecutive failures before unhealthy
	SuccessThreshold int         `json:"successThreshold"`          // consecutive successes before healthy again (0 = 1)
}

// DefaultConfig returns sane defaults.
func DefaultConfig() Config {
	return Config{
		Kind:             TCP,
		Interval:         5 * time.Second,
		Timeout:          2 * time.Second,
		InitialDelay:     0,
		FailureThreshold: 3,
		SuccessThreshold: 1,
	}
}

// Status is the latest probe result.
type Status struct {
	Healthy           bool      `json:"healthy"`
	ConsecutiveFails  int       `json:"consecutiveFails"`
	ConsecutivePasses int       `json:"consecutivePasses"`
	LastProbeAt       time.Time `json:"lastProbeAt,omitempty"`
	LastError         string    `json:"lastError,omitempty"`
}

// Prober runs periodic probes and reports transitions.
type Prober struct {
	cfg Config

	mu     sync.Mutex
	status Status
	// unhealthyNotified ensures OnUnhealthy fires once per failure streak.
	unhealthyNotified bool

	// OnUnhealthy is called once when consecutive failures first reach
	// the threshold (and on subsequent failures only after a recovery).
	OnUnhealthy func(status Status)
	// OnHealthy is called on transition back to healthy.
	OnHealthy func(status Status)

	cancel context.CancelFunc
	done   chan struct{}
}

// NewProber creates a prober. Call Start to begin probing.
func NewProber(cfg Config) *Prober {
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 3
	}
	if cfg.SuccessThreshold <= 0 {
		cfg.SuccessThreshold = 1
	}
	return &Prober{
		cfg:  cfg,
		done: make(chan struct{}),
	}
}

// Status returns a copy of the current probe status.
func (p *Prober) Status() Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.status
}

// Start begins the probe loop. Safe to call once; subsequent calls no-op.
func (p *Prober) Start(ctx context.Context) {
	p.mu.Lock()
	if p.cancel != nil {
		p.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	p.mu.Unlock()

	go p.loop(ctx)
}

// Stop halts the probe loop and waits for it to exit. No-op if never started.
func (p *Prober) Stop() {
	p.mu.Lock()
	cancel := p.cancel
	p.mu.Unlock()
	if cancel == nil {
		return // never started
	}
	cancel()
	<-p.done
}

func (p *Prober) loop(ctx context.Context) {
	defer close(p.done)

	if p.cfg.InitialDelay > 0 {
		select {
		case <-time.After(p.cfg.InitialDelay):
		case <-ctx.Done():
			return
		}
	}

	ticker := time.NewTicker(p.cfg.Interval)
	defer ticker.Stop()

	// probe immediately on start
	p.probeOnce(ctx)

	for {
		select {
		case <-ticker.C:
			p.probeOnce(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (p *Prober) probeOnce(ctx context.Context) {
	probeCtx, cancel := context.WithTimeout(ctx, p.cfg.Timeout)
	defer cancel()

	err := p.probe(probeCtx)

	p.mu.Lock()
	st := p.status
	st.LastProbeAt = time.Now()
	if err != nil {
		st.ConsecutiveFails++
		st.ConsecutivePasses = 0
		st.LastError = err.Error()
		st.Healthy = false
		tripped := st.ConsecutiveFails >= p.cfg.FailureThreshold && !p.unhealthyNotified
		if tripped {
			p.unhealthyNotified = true
		}
		p.status = st
		cb := p.OnUnhealthy
		p.mu.Unlock()
		if tripped && cb != nil {
			cb(st)
		}
		return
	}
	st.ConsecutivePasses++
	st.ConsecutiveFails = 0
	st.LastError = ""
	wasHealthy := st.Healthy
	st.Healthy = true
	recovered := !wasHealthy && st.ConsecutivePasses >= p.cfg.SuccessThreshold
	if recovered {
		p.unhealthyNotified = false
	}
	p.status = st
	cb := p.OnHealthy
	p.mu.Unlock()
	if recovered && cb != nil {
		cb(st)
	}
}

// probe performs a single check based on Kind.
func (p *Prober) probe(ctx context.Context) error {
	switch p.cfg.Kind {
	case HTTP:
		return p.probeHTTP(ctx)
	default:
		return p.probeTCP(ctx)
	}
}

func (p *Prober) probeTCP(ctx context.Context) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", p.cfg.Target)
	if err != nil {
		return err
	}
	return conn.Close()
}

func (p *Prober) probeHTTP(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.Target, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: p.cfg.Timeout}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return &statusError{code: resp.StatusCode}
	}
	return nil
}

type statusError struct{ code int }

func (e *statusError) Error() string {
	return "unexpected status " + http.StatusText(e.code)
}
