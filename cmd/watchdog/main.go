package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"watchdog/internal/api"
	"watchdog/internal/health"
	"watchdog/internal/supervisor"
)

// Duration wraps time.Duration with JSON support for strings like "5s".
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch x := v.(type) {
	case float64:
		*d = Duration(time.Duration(x))
		return nil
	case string:
		parsed, err := time.ParseDuration(x)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", x, err)
		}
		*d = Duration(parsed)
		return nil
	default:
		return fmt.Errorf("invalid duration type %T", v)
	}
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// healthConfigDTO is the JSON shape for health probes (durations as strings).
type healthConfigDTO struct {
	Kind             string   `json:"kind"`
	Target           string   `json:"target"`
	Interval         Duration `json:"interval,omitempty"`
	Timeout          Duration `json:"timeout,omitempty"`
	InitialDelay     Duration `json:"initialDelay,omitempty"`
	FailureThreshold int      `json:"failureThreshold,omitempty"`
	SuccessThreshold int      `json:"successThreshold,omitempty"`
}

func (h healthConfigDTO) toConfig() *health.Config {
	cfg := health.DefaultConfig()
	if h.Kind != "" {
		cfg.Kind = health.Kind(h.Kind)
	}
	cfg.Target = h.Target
	if h.Interval > 0 {
		cfg.Interval = time.Duration(h.Interval)
	}
	if h.Timeout > 0 {
		cfg.Timeout = time.Duration(h.Timeout)
	}
	cfg.InitialDelay = time.Duration(h.InitialDelay)
	if h.FailureThreshold > 0 {
		cfg.FailureThreshold = h.FailureThreshold
	}
	if h.SuccessThreshold > 0 {
		cfg.SuccessThreshold = h.SuccessThreshold
	}
	return &cfg
}

// backoffConfigDTO is the JSON shape for backoff tuning.
type backoffConfigDTO struct {
	MinDelay       Duration `json:"minDelay,omitempty"`
	MaxDelay       Duration `json:"maxDelay,omitempty"`
	Multiplier     float64  `json:"multiplier,omitempty"`
	JitterFraction float64  `json:"jitterFraction,omitempty"`
	MaxFailures    int      `json:"maxFailures,omitempty"`
	ResetAfter     Duration `json:"resetAfter,omitempty"`
}

func (b backoffConfigDTO) toConfig() *supervisor.BackoffConfig {
	cfg := supervisor.DefaultBackoff()
	if b.MinDelay > 0 {
		cfg.MinDelay = time.Duration(b.MinDelay)
	}
	if b.MaxDelay > 0 {
		cfg.MaxDelay = time.Duration(b.MaxDelay)
	}
	if b.Multiplier > 0 {
		cfg.Multiplier = b.Multiplier
	}
	if b.JitterFraction > 0 {
		cfg.JitterFraction = b.JitterFraction
	}
	if b.MaxFailures > 0 {
		cfg.MaxFailures = b.MaxFailures
	}
	if b.ResetAfter > 0 {
		cfg.ResetAfter = time.Duration(b.ResetAfter)
	}
	return &cfg
}

// instanceDTO is the JSON shape for one instance definition.
type instanceDTO struct {
	ID          string            `json:"id"`
	Command     string            `json:"command"`
	Args        []string          `json:"args,omitempty"`
	Dir         string            `json:"dir,omitempty"`
	Env         []string          `json:"env,omitempty"`
	Policy      string            `json:"policy,omitempty"`
	GracePeriod Duration          `json:"gracePeriod,omitempty"`
	LogBufSize  int               `json:"logBufSize,omitempty"`
	Backoff     *backoffConfigDTO `json:"backoff,omitempty"`
	Health      *healthConfigDTO  `json:"health,omitempty"`
	Autostart   bool              `json:"autostart"`
}

func (i instanceDTO) toConfig() supervisor.InstanceConfig {
	cfg := supervisor.InstanceConfig{
		ID:          i.ID,
		Command:     i.Command,
		Args:        i.Args,
		Dir:         i.Dir,
		Env:         i.Env,
		Policy:      supervisor.RestartPolicy(i.Policy),
		GracePeriod: time.Duration(i.GracePeriod),
		LogBufSize:  i.LogBufSize,
		Autostart:   i.Autostart,
	}
	if i.Backoff != nil {
		cfg.Backoff = i.Backoff.toConfig()
	}
	if i.Health != nil && i.Health.Target != "" {
		cfg.Health = i.Health.toConfig()
	}
	return cfg
}

// fileConfig is the top-level config file schema.
type fileConfig struct {
	Listen    string        `json:"listen"`
	Instances []instanceDTO `json:"instances"`
}

func main() {
	var (
		configPath = flag.String("config", "", "path to JSON config file")
		listenAddr = flag.String("listen", "127.0.0.1:8787", "API listen address (overridden by config)")
		logLevel   = flag.String("log-level", "info", "debug|info|warn|error")
	)
	flag.Parse()

	slog.SetLogLoggerLevel(parseLevel(*logLevel))

	// root context cancelled on SIGINT/SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mgr := supervisor.NewManager(ctx)

	// load config
	cfg := fileConfig{}
	if *configPath != "" {
		data, err := os.ReadFile(*configPath)
		if err != nil {
			slog.Error("read config", "path", *configPath, "err", err)
			os.Exit(1)
		}
		if err := json.Unmarshal(data, &cfg); err != nil {
			slog.Error("parse config", "path", *configPath, "err", err)
			os.Exit(1)
		}
	}
	// explicit -listen flag wins over config; config wins over default
	if !flagWasSet("listen") && cfg.Listen != "" {
		*listenAddr = cfg.Listen
	}

	for _, dto := range cfg.Instances {
		if err := mgr.Register(dto.toConfig()); err != nil {
			slog.Error("register instance", "id", dto.ID, "err", err)
			os.Exit(1)
		}
		slog.Info("registered", "id", dto.ID, "command", dto.Command, "autostart", dto.Autostart)
	}

	apiSrv := api.New(mgr)
	httpSrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           apiSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// start HTTP server
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("api listening", "addr", *listenAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()

	// wait for signal or server failure
	select {
	case <-ctx.Done():
		slog.Info("shutdown signal received")
	case err := <-serverErr:
		slog.Error("api server failed", "err", err)
		stop()
	}

	// stop accepting new API requests
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("http shutdown", "err", err)
	}

	// gracefully terminate all children and wait for goroutines
	mgr.Shutdown()
	slog.Info("watchdog stopped")
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// flagWasSet reports whether the named flag was explicitly provided.
func flagWasSet(name string) bool {
	found := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}
