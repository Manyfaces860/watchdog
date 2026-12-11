package supervisor

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"watchdog/internal/logs"
)

// State is the lifecycle state of a managed instance.
type State string

const (
	StateStarting State = "Starting"
	StateRunning  State = "Running"
	StateStopping State = "Stopping"
	StateBackoff  State = "Backoff"
	StateStopped  State = "Stopped"
	StateFailed   State = "Failed"
)

// ExitInfo describes how a child process ended.
type ExitInfo struct {
	Code      int       `json:"code"`
	Err       string    `json:"error,omitempty"`
	ExitedAt  time.Time `json:"exitedAt"`
	Running   bool      `json:"running"`
}

// Snapshot is a point-in-time view of an instance for the API.
type Snapshot struct {
	ID           string    `json:"id"`
	Command      string    `json:"command"`
	State        State     `json:"state"`
	PID          int       `json:"pid,omitempty"`
	StartedAt    time.Time `json:"startedAt,omitempty"`
	Uptime       string    `json:"uptime,omitempty"`
	RestartCount int       `json:"restartCount"`
	LastExit     *ExitInfo `json:"lastExit,omitempty"`
	Healthy      bool      `json:"healthy"`
	HealthDetail string    `json:"healthDetail,omitempty"`
}

// ProcessSpec configures a single managed child process.
type ProcessSpec struct {
	ID          string
	Command     string
	Args        []string
	Dir         string
	Env         []string
	GracePeriod time.Duration // SIGTERM → SIGKILL window
	Backoff     BackoffConfig
	Policy      RestartPolicy
	LogBufSize  int
}

// Process owns one child instance: its state machine, pipes, and log buffer.
// Exactly one goroutine drives transitions (Run), so state needs no lock.
type Process struct {
	spec   ProcessSpec
	logs   *logs.RingBuffer
	bo     *Backoff

	mu          sync.Mutex // only guards fields read by external observers
	state       State
	pid         int
	startedAt   time.Time
	restartCount int
	lastExit    *ExitInfo
	healthy     bool
	healthDetail string

	// control
	stopCh   chan struct{} // request stop
	resetCh  chan struct{} // manual reset from Failed
	doneCh   chan struct{} // closed when Run exits
	killOnce sync.Once
}

func NewProcess(spec ProcessSpec) *Process {
	if spec.GracePeriod <= 0 {
		spec.GracePeriod = 10 * time.Second
	}
	if spec.Policy == "" {
		spec.Policy = RestartAlways
	}
	return &Process{
		spec:    spec,
		logs:    logs.New(spec.LogBufSize),
		bo:      NewBackoff(spec.Backoff),
		state:   StateStopped,
		stopCh:  make(chan struct{}),
		resetCh: make(chan struct{}, 1),
		doneCh:  make(chan struct{}),
		healthy: true,
	}
}

// Logs exposes the ring buffer for the API layer.
func (p *Process) Logs() *logs.RingBuffer { return p.logs }

// Spec returns the process spec.
func (p *Process) Spec() ProcessSpec { return p.spec }

// Snapshot builds an API view of the current state.
func (p *Process) Snapshot() Snapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := Snapshot{
		ID:           p.spec.ID,
		Command:      p.spec.Command,
		State:        p.state,
		PID:          p.pid,
		StartedAt:    p.startedAt,
		RestartCount: p.restartCount,
		LastExit:     p.lastExit,
		Healthy:      p.healthy,
		HealthDetail: p.healthDetail,
	}
	if p.state == StateRunning && !p.startedAt.IsZero() {
		s.Uptime = time.Since(p.startedAt).Round(time.Second).String()
	}
	return s
}

func (p *Process) setState(st State) {
	p.mu.Lock()
	p.state = st
	p.mu.Unlock()
}

// SetHealth is called by the health prober.
func (p *Process) SetHealth(ok bool, detail string) {
	p.mu.Lock()
	p.healthy = ok
	p.healthDetail = detail
	p.mu.Unlock()
}

// Stop requests a graceful shutdown and waits for Run to finish.
func (p *Process) Stop() {
	p.requestStop()
	<-p.doneCh
}

// Restart requests stop then lets the owner goroutine start again;
// it is implemented as a manual stop + start cycle by the manager.
func (p *Process) requestStop() {
	p.killOnce.Do(func() { close(p.stopCh) })
}

// Reset clears the crash-loop breaker and allows a fresh start.
func (p *Process) Reset() {
	p.bo.Reset()
	select {
	case p.resetCh <- struct{}{}:
	default:
	}
}

// isDone reports whether the Run loop has exited (doneCh closed).
func (p *Process) isDone() bool {
	select {
	case <-p.doneCh:
		return true
	default:
		return false
	}
}

// carryRestartCount seeds the restart counter when a replacement Process
// takes over an instance (manual or health-triggered restart).
func (p *Process) carryRestartCount(n int) {
	p.mu.Lock()
	p.restartCount = n
	p.mu.Unlock()
}

// Run is the single owner goroutine. It loops: start child → wait →
// decide restart with backoff, until stop is requested or the breaker trips.
func (p *Process) Run(ctx context.Context) {
	defer close(p.doneCh)

	for {
		// --- stopped check ---
		select {
		case <-p.stopCh:
			p.setState(StateStopped)
			return
		default:
		}

		// --- crash-loop breaker ---
		if p.bo.Tripped() {
			p.setState(StateFailed)
			// wait for manual reset or stop
			select {
			case <-p.stopCh:
				p.setState(StateStopped)
				return
			case <-p.resetCh:
				p.bo.Reset()
				continue
			case <-ctx.Done():
				p.setState(StateStopped)
				return
			}
		}

		// --- backoff sleep if we've failed before ---
		if p.restartCount > 0 || p.bo.Tripped() {
			p.setState(StateBackoff)
			d := p.bo.Delay()
			select {
			case <-time.After(d):
			case <-p.stopCh:
				p.setState(StateStopped)
				return
			case <-ctx.Done():
				p.setState(StateStopped)
				return
			}
		}

		// --- launch ---
		exit, ok := p.runOnce(ctx)
		if !ok {
			// stop requested during run
			p.mu.Lock()
			p.pid = 0
			p.lastExit = &exit
			p.mu.Unlock()
			p.setState(StateStopped)
			return
		}

		// record exit
		p.mu.Lock()
		p.lastExit = &exit
		p.pid = 0
		p.mu.Unlock()

		crashed := exit.Err != "" || exit.Code != 0
		if !p.bo.ShouldRestart(p.spec.Policy, exit.Code, crashed) {
			p.setState(StateStopped)
			return
		}

		p.mu.Lock()
		p.restartCount++
		p.mu.Unlock()

		tripped := p.bo.NotifyExit()
		if tripped {
			p.setState(StateFailed)
			continue // loop will hit the breaker branch
		}
	}
}

// runOnce spawns the child, pumps its output, and waits for it to exit.
// Returns ok=false if stop/ctx cancellation was requested.
func (p *Process) runOnce(ctx context.Context) (ExitInfo, bool) {
	p.setState(StateStarting)

	cmd := exec.Command(p.spec.Command, p.spec.Args...)
	cmd.Dir = p.spec.Dir
	if len(p.spec.Env) > 0 {
		cmd.Env = append(cmd.Environ(), p.spec.Env...)
	}
	configureProcessGroup(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return ExitInfo{Code: -1, Err: err.Error(), ExitedAt: time.Now()}, true
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return ExitInfo{Code: -1, Err: err.Error(), ExitedAt: time.Now()}, true
	}

	if err := cmd.Start(); err != nil {
		return ExitInfo{Code: -1, Err: err.Error(), ExitedAt: time.Now()}, true
	}

	p.mu.Lock()
	p.state = StateRunning
	p.pid = cmd.Process.Pid
	p.startedAt = time.Now()
	p.mu.Unlock()
	p.bo.NotifyStart()

	// pump output concurrently
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); p.pump(stdout, "stdout") }()
	go func() { defer wg.Done(); p.pump(stderr, "stderr") }()
	pumpDone := make(chan struct{})
	go func() { wg.Wait(); close(pumpDone) }()

	// wait for exit or stop request
	exitCh := make(chan ExitInfo, 1)
	go func() {
		err := cmd.Wait()
		info := ExitInfo{ExitedAt: time.Now()}
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				info.Code = ee.ExitCode()
			} else {
				info.Code = -1
				info.Err = err.Error()
			}
		}
		exitCh <- info
	}()

	select {
	case info := <-exitCh:
		<-pumpDone
		return info, true

	case <-p.stopCh:
		p.setState(StateStopping)
		info := p.terminate(cmd, exitCh)
		<-pumpDone
		return info, false // do not restart

	case <-ctx.Done():
		p.setState(StateStopping)
		info := p.terminate(cmd, exitCh)
		<-pumpDone
		return info, false // do not restart
	}
}

// terminate sends SIGTERM to the process group, waits gracePeriod for the
// child to exit (via exitCh), then escalates to SIGKILL.
func (p *Process) terminate(cmd *exec.Cmd, exitCh <-chan ExitInfo) ExitInfo {
	_ = killProcessGroup(cmd, syscall.SIGTERM)

	grace := p.spec.GracePeriod
	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case info := <-exitCh:
		return info // exited within grace
	case <-timer.C:
		_ = killProcessGroup(cmd, syscall.SIGKILL)
		return <-exitCh // Wait goroutine reaps it
	}
}

// pump reads lines from r and appends them to the ring buffer.
func (p *Process) pump(r io.Reader, stream string) {
	sc := bufio.NewScanner(r)
	// allow long lines (up to 1 MiB)
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, 1024*1024)
	for sc.Scan() {
		p.logs.Append(logs.Entry{
			Time:    time.Now(),
			Stream:  stream,
			Content: sc.Text(),
		})
	}
	// scanner error (e.g. pipe closed) is fine to ignore
}

// String implements fmt.Stringer.
func (p *Process) String() string {
	s := p.Snapshot()
	return fmt.Sprintf("%s[%s pid=%d]", s.ID, s.State, s.PID)
}
