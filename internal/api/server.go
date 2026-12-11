package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"watchdog/internal/logs"
	"watchdog/internal/supervisor"
)

// Server exposes the control + log-streaming HTTP API.
type Server struct {
	mgr managerAPI
	mux *http.ServeMux
}

// managerAPI is the subset of supervisor.Manager the API needs
// (kept as an interface for testability).
type managerAPI interface {
	Register(cfg supervisor.InstanceConfig) error
	Unregister(id string) error
	Start(id string) error
	Stop(id string) error
	Restart(id string) error
	Reset(id string) error
	Get(id string) (supervisor.Snapshot, error)
	List() []supervisor.Snapshot
	Logs(id string) (*logs.RingBuffer, error)
	IsShuttingDown() bool
}

// New creates the API server bound to a manager.
func New(mgr managerAPI) *Server {
	s := &Server{mgr: mgr, mux: http.NewServeMux()}
	s.routes()
	s.registerUI()
	return s
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/health", s.handleHealth)
	s.mux.HandleFunc("GET /api/instances", s.handleList)
	s.mux.HandleFunc("POST /api/instances", s.handleCreate)
	s.mux.HandleFunc("GET /api/instances/{id}", s.handleGet)
	s.mux.HandleFunc("DELETE /api/instances/{id}", s.handleDelete)
	s.mux.HandleFunc("POST /api/instances/{id}/start", s.handleAction(s.mgr.Start))
	s.mux.HandleFunc("POST /api/instances/{id}/stop", s.handleAction(s.mgr.Stop))
	s.mux.HandleFunc("POST /api/instances/{id}/restart", s.handleAction(s.mgr.Restart))
	s.mux.HandleFunc("POST /api/instances/{id}/reset", s.handleAction(s.mgr.Reset))
	s.mux.HandleFunc("GET /api/instances/{id}/logs", s.handleLogs)
	s.mux.HandleFunc("GET /api/instances/{id}/stream", s.handleStream)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := "ok"
	if s.mgr.IsShuttingDown() {
		status = "shutting_down"
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": status})
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.List())
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, err := s.mgr.Get(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	if s.mgr.IsShuttingDown() {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("shutting down"))
		return
	}
	var cfg supervisor.InstanceConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid JSON: %w", err))
		return
	}
	if err := s.mgr.Register(cfg); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	snap, err := s.mgr.Get(cfg.ID)
	if err != nil {
		writeJSON(w, http.StatusCreated, map[string]string{"id": cfg.ID})
		return
	}
	writeJSON(w, http.StatusCreated, snap)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.mgr.Unregister(id); err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
}

func (s *Server) handleAction(action func(id string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.mgr.IsShuttingDown() {
			writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("shutting down"))
			return
		}
		id := r.PathValue("id")
		if err := action(id); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
		snap, err := s.mgr.Get(id)
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]string{"id": id, "result": "ok"})
			return
		}
		writeJSON(w, http.StatusOK, snap)
	}
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rb, err := s.mgr.Logs(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	n := 100
	if v := r.URL.Query().Get("n"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			n = parsed
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":      id,
		"entries": rb.Last(n),
	})
}

// handleStream streams live log lines as Server-Sent Events.
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rb, err := s.mgr.Logs(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("streaming unsupported"))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	// send recent history first so the client has context
	for _, e := range rb.Last(50) {
		if err := writeSSE(w, e); err != nil {
			return
		}
	}
	flusher.Flush()

	ch, cancel := rb.Subscribe()
	defer cancel()

	// heartbeat to keep proxies from closing idle connections
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprintf(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case e, ok := <-ch:
			if !ok {
				return
			}
			if err := writeSSE(w, e); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func writeSSE(w http.ResponseWriter, e logs.Entry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "data: %s\n\n", data)
	return err
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	// map common manager errors to sane codes
	msg := err.Error()
	if strings.Contains(msg, "not found") {
		code = http.StatusNotFound
	}
	writeJSON(w, code, map[string]string{"error": msg})
}
