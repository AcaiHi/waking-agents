package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const defaultIPCListenAddr = "127.0.0.1:0"

// IPCServer serves the loopback-only protected HTTP control plane (/v1/health, /v1/emit, and webhooks).
type IPCServer struct {
	store        *Store
	bus          *EventBus
	activeCount  func() int
	beforeIngest func()
	token        string
	listenAddr   string

	mux      *http.ServeMux
	mu       sync.Mutex
	server   *http.Server
	listener net.Listener
	addr     string
	done     chan struct{}
}

// NewIPCServer creates an IPCServer bound to listenAddr (defaults to 127.0.0.1:0 if empty).
func NewIPCServer(store *Store, bus *EventBus, listenAddr string, activeCount func() int) (*IPCServer, error) {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		addr = strings.TrimSpace(os.Getenv("WAKE_IPC_ADDR"))
	}
	if addr == "" {
		addr = defaultIPCListenAddr
	}
	if err := validateLoopbackAddr(addr); err != nil {
		return nil, err
	}

	s := &IPCServer{
		store:       store,
		bus:         bus,
		activeCount: activeCount,
		listenAddr:  addr,
		mux:         http.NewServeMux(),
		done:        make(chan struct{}),
	}
	s.registerRoutes()
	return s, nil
}

// SetBeforeIngest registers an optional hook invoked before EventBus.Ingest on POST /v1/emit and webhooks.
func (s *IPCServer) SetBeforeIngest(fn func()) {
	s.mu.Lock()
	s.beforeIngest = fn
	s.mu.Unlock()
}

func (s *IPCServer) callBeforeIngest() {
	s.mu.Lock()
	fn := s.beforeIngest
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Mux returns the shared http.ServeMux so additional routes (such as webhooks) can share the core server.
func (s *IPCServer) Mux() *http.ServeMux {
	return s.mux
}

// Addr returns the actual bound host:port address after Start succeeds.
func (s *IPCServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

func validateLoopbackAddr(addr string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if strings.TrimSpace(port) == "" {
		return fmt.Errorf("invalid listen address %q: missing port", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address %q must be a loopback address (127.0.0.1, ::1, or localhost)", addr)
	}
	return nil
}

func generateBearerToken() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate random ipc token: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

func (s *IPCServer) registerRoutes() {
	s.mux.HandleFunc("/v1/health", s.handleHealth)
	s.mux.HandleFunc("/v1/emit", s.handleEmit)
	registerWebhookRoutes(s.mux, s.store, s.bus, s.callBeforeIngest)
}

// Start writes daemon.token (0600) first, binds the loopback listener, starts HTTP serving, and writes daemon.addr (0600) last.
func (s *IPCServer) Start() error {
	token, err := generateBearerToken()
	if err != nil {
		return err
	}
	s.token = token

	if err := s.store.writeBytesAtomicMode(s.store.DaemonTokenPath(), []byte(token+"\n"), 0o600); err != nil {
		return fmt.Errorf("write daemon.token: %w", err)
	}

	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		_ = os.Remove(s.store.DaemonTokenPath())
		return fmt.Errorf("listen on %s: %w", s.listenAddr, err)
	}
	srv := &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	boundAddr := ln.Addr().String()
	s.mu.Lock()
	s.listener = ln
	s.addr = boundAddr
	s.server = srv
	s.mu.Unlock()

	go func() {
		defer close(s.done)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			// Server terminated unexpectedly; caller logs or observes shutdown.
		}
	}()

	if err := s.store.writeBytesAtomicMode(s.store.DaemonAddrPath(), []byte(boundAddr+"\n"), 0o600); err != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(shutCtx)
		cancel()
		<-s.done
		_ = os.Remove(s.store.DaemonTokenPath())
		return fmt.Errorf("write daemon.addr: %w", err)
	}
	return nil
}

// Shutdown gracefully stops the HTTP server and removes IPC discovery files.
func (s *IPCServer) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	srv := s.server
	s.mu.Unlock()
	var shutErr error
	if srv != nil {
		shutErr = srv.Shutdown(ctx)
		<-s.done
	}
	_ = os.Remove(s.store.DaemonAddrPath())
	_ = os.Remove(s.store.DaemonTokenPath())
	return shutErr
}

func (s *IPCServer) authorize(r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	if len(auth) < 8 || !strings.EqualFold(auth[:7], "Bearer ") {
		return false
	}
	presented := strings.TrimSpace(auth[7:])
	if presented == "" || s.token == "" {
		return false
	}
	return constantTimeStringEqual(presented, s.token)
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *IPCServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONResponse(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	if !s.authorize(r) {
		writeJSONResponse(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	active := 0
	if s.activeCount != nil {
		active = s.activeCount()
	} else if s.bus != nil {
		active = s.bus.ActiveRuleCount()
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"ok":           true,
		"pid":          os.Getpid(),
		"active_rules": active,
	})
}

func (s *IPCServer) handleEmit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONResponse(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	if !s.authorize(r) {
		writeJSONResponse(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxEventPayloadBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONResponse(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body exceeds 1 MiB limit"})
			return
		}
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("read body: %v", err)})
		return
	}

	var env EventEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid event JSON: %v", err)})
		return
	}
	if err := env.Normalize(); err != nil {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	s.callBeforeIngest()
	dryRunParam := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("dry_run")))
	if dryRunParam == "1" || dryRunParam == "true" {
		resp := s.bus.DryRun(env)
		writeJSONResponse(w, http.StatusOK, resp)
		return
	}
	resp := s.bus.Ingest(r.Context(), env)
	writeJSONResponse(w, http.StatusOK, resp)
}
