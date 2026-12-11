package supervisor

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"watchdog/internal/health"
	"watchdog/internal/logs"
)

// InstanceConfig defines one managed instance (from config file or API).
type InstanceConfig struct {
	ID          string             `json:"id"`
	Command     string             `json:"command"`
	Args        []string           `json:"args,omitempty"`
	Dir         string             `json:"dir,omitempty"`
	Env         []string           `json:"env,omitempty"`
	Policy      RestartPolicy      `json:"policy,omitempty"`
	GracePeriod time.Duration      `json:"gracePeriod,omitempty"` // nanoseconds in JSON; use helper parsing in config layer
	LogBufSize  int                `json:"logBufSize,omitempty"`
	Backoff     *BackoffConfig     `json:"backoff,omitempty"`
	Health      *health.Config     `json:"health,omitempty"`
	Autostart   bool               `json:"autostart,omitempty"`
}

// Manager owns the fleet: registry of instances, their owner goroutines,
// and health probers. Safe for concurrent use.
type Manager struct {
	mu        sync.RWMutex
	instances map[string]*managed
	shuttingDown bool

	// ctx is the manager's lifetime; children inherit it.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type managed struct {
	cfg     InstanceConfig
	proc    *Process
	prober  *health.Prober
	running bool // Run goroutine active
}

// NewManager creates a Manager. Call Shutdown to stop everything.
func NewManager(parent context.Context) *Manager {
	ctx, cancel := context.WithCancel(parent)
	return &Manager{
		instances: make(map[string]*managed),
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Register adds (or replaces after removal) an instance definition.
// If Autostart is set, the instance is started immediately.
func (m *Manager) Register(cfg InstanceConfig) error {
	if cfg.ID == "" {
		return fmt.Errorf("instance id required")
	}
	if cfg.Command == "" {
		return fmt.Errorf("instance %q: command required", cfg.ID)
	}
	if cfg.Policy == "" {
		cfg.Policy = RestartAlways
	}
	if cfg.LogBufSize <= 0 {
		cfg.LogBufSize = 1000
	}

	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return fmt.Errorf("shutting down")
	}
	if _, exists := m.instances[cfg.ID]; exists {
		m.mu.Unlock()
		return fmt.Errorf("instance %q already exists", cfg.ID)
	}

	spec := ProcessSpec{
		ID:          cfg.ID,
		Command:     cfg.Command,
		Args:        cfg.Args,
		Dir:         cfg.Dir,
		Env:         cfg.Env,
		GracePeriod: cfg.GracePeriod,
		Policy:      cfg.Policy,
		LogBufSize:  cfg.LogBufSize,
	}
	if cfg.Backoff != nil {
		spec.Backoff = *cfg.Backoff
	} else {
		spec.Backoff = DefaultBackoff()
	}
	if spec.GracePeriod <= 0 {
		spec.GracePeriod = 10 * time.Second
	}

	proc := NewProcess(spec)
	mg := &managed{cfg: cfg, proc: proc}

	// wire health prober → restart on failure
	if cfg.Health != nil && cfg.Health.Target != "" {
		hcfg := *cfg.Health
		prober := health.NewProber(hcfg)
		prober.OnUnhealthy = func(st health.Status) {
			// only restart if the instance is currently running
			if proc.Snapshot().State == StateRunning || proc.Snapshot().State == StateBackoff {
				m.restartInstance(cfg.ID)
			}
		}
		prober.OnHealthy = func(st health.Status) {
			proc.SetHealth(true, "")
		}
		// seed health status
		proc.SetHealth(true, "probe pending")
		mg.prober = prober
	}

	m.instances[cfg.ID] = mg
	autostart := cfg.Autostart
	m.mu.Unlock()

	if autostart {
		return m.Start(cfg.ID)
	}
	return nil
}

// Unregister stops the instance and removes it from the fleet.
func (m *Manager) Unregister(id string) error {
	m.mu.Lock()
	mg, ok := m.instances[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("instance %q not found", id)
	}
	delete(m.instances, id)
	prober := mg.prober
	proc := mg.proc
	wasRunning := mg.running
	m.mu.Unlock()

	if prober != nil && wasRunning {
		prober.Stop()
	}
	if wasRunning {
		proc.Stop()
	}
	return nil
}

// Start launches the owner goroutine (and health prober) for an instance.
func (m *Manager) Start(id string) error {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return fmt.Errorf("shutting down")
	}
	mg, ok := m.instances[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("instance %q not found", id)
	}
	if mg.running {
		m.mu.Unlock()
		return fmt.Errorf("instance %q already running", id)
	}
	// fresh Process if it has already been used (restart semantics)
	if mg.proc.Snapshot().State == StateStopped || mg.proc.Snapshot().State == StateFailed {
		// if Failed, Reset allows Run's breaker branch to proceed;
		// if Stopped after a previous Run, need a new Process.
		if mg.proc.isDone() {
			prev := mg.proc.Snapshot()
			spec := mg.proc.spec
			mg.proc = NewProcess(spec)
			mg.proc.carryRestartCount(prev.RestartCount)
		} else {
			mg.proc.Reset()
		}
	}
	proc := mg.proc
	prober := mg.prober
	mg.running = true
	ctx := m.ctx
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		proc.Run(ctx)
		m.mu.Lock()
		mg.running = false
		m.mu.Unlock()
	}()

	if prober != nil {
		prober.Start(ctx)
	}
	return nil
}

// Stop gracefully terminates a running instance (leaves it registered).
func (m *Manager) Stop(id string) error {
	m.mu.Lock()
	mg, ok := m.instances[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("instance %q not found", id)
	}
	prober := mg.prober
	proc := mg.proc
	wasRunning := mg.running
	m.mu.Unlock()

	if prober != nil && wasRunning {
		prober.Stop()
	}
	if wasRunning {
		// Stop closes stopCh once and waits for Run to exit
		proc.Stop()
	}
	return nil
}

// Restart = Stop + Start.
func (m *Manager) Restart(id string) error {
	// check exists first
	m.mu.RLock()
	_, ok := m.instances[id]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("instance %q not found", id)
	}
	// stop may fail if never started — ignore "not running" style errors
	_ = m.Stop(id)
	return m.Start(id)
}

// restartInstance is the health-prober callback; stops then starts.
func (m *Manager) restartInstance(id string) {
	// async so the prober callback doesn't block the probe loop
	go func() {
		m.mu.RLock()
		mg, ok := m.instances[id]
		shutdown := m.shuttingDown
		running := ok && mg.running
		prober := mg.prober
		oldProc := mg.proc
		m.mu.RUnlock()
		if !ok || shutdown || !running {
			return
		}
		if prober != nil {
			prober.Stop()
		}
		oldProc.Stop()
		m.mu.Lock()
		// instance may have been removed while we were stopping
		if cur, still := m.instances[id]; !still || cur != mg {
			m.mu.Unlock()
			return
		}
		// replace process for a clean restart, preserving restart count
		prev := oldProc.Snapshot()
		spec := oldProc.spec
		mg.proc = NewProcess(spec)
		mg.proc.carryRestartCount(prev.RestartCount + 1)
		proc := mg.proc
		mg.running = true
		ctx := m.ctx
		m.wg.Add(1)
		m.mu.Unlock()

		go func() {
			defer m.wg.Done()
			proc.Run(ctx)
			m.mu.Lock()
			mg.running = false
			m.mu.Unlock()
		}()
		if prober != nil {
			prober.Start(ctx)
		}
	}()
}

// Reset clears a crash-loop breaker (Failed → allow start again).
func (m *Manager) Reset(id string) error {
	m.mu.RLock()
	mg, ok := m.instances[id]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("instance %q not found", id)
	}
	mg.proc.Reset()
	return nil
}

// Get returns the snapshot of one instance.
func (m *Manager) Get(id string) (Snapshot, error) {
	m.mu.RLock()
	mg, ok := m.instances[id]
	m.mu.RUnlock()
	if !ok {
		return Snapshot{}, fmt.Errorf("instance %q not found", id)
	}
	s := mg.proc.Snapshot()
	if mg.prober != nil {
		st := mg.prober.Status()
		s.Healthy = st.Healthy
		if st.LastError != "" {
			s.HealthDetail = st.LastError
		}
	}
	return s, nil
}

// List returns snapshots of all instances, sorted by ID.
func (m *Manager) List() []Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Snapshot, 0, len(m.instances))
	for _, mg := range m.instances {
		s := mg.proc.Snapshot()
		if mg.prober != nil {
			st := mg.prober.Status()
			s.Healthy = st.Healthy
			if st.LastError != "" {
				s.HealthDetail = st.LastError
			}
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Logs returns the ring buffer for an instance (for API access).
func (m *Manager) Logs(id string) (*logs.RingBuffer, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mg, ok := m.instances[id]
	if !ok {
		return nil, fmt.Errorf("instance %q not found", id)
	}
	return mg.proc.Logs(), nil
}

// Shutdown stops accepting work, terminates all children within their
// grace periods, stops probers, and waits for all goroutines.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return
	}
	m.shuttingDown = true
	mgs := make([]*managed, 0, len(m.instances))
	for _, mg := range m.instances {
		mgs = append(mgs, mg)
	}
	m.mu.Unlock()

	// stop probers first so they don't trigger restarts
	for _, mg := range mgs {
		if mg.prober != nil {
			mg.prober.Stop()
		}
	}
	// cancel lifetime ctx — Run loops observe ctx.Done
	m.cancel()
	// explicitly stop each running process (waits for graceful child termination)
	for _, mg := range mgs {
		m.mu.RLock()
		running := mg.running
		proc := mg.proc
		m.mu.RUnlock()
		if running {
			proc.Stop()
		}
	}
	// wait for all owner goroutines
	m.wg.Wait()
}

// IsShuttingDown reports whether Shutdown has begun.
func (m *Manager) IsShuttingDown() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.shuttingDown
}
