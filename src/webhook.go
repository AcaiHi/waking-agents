package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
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

const defaultWebhookSignatureHeader = "X-Hub-Signature-256"

// WebhookIngestResponse is returned by POST /v1/webhooks/{rule_id} and POST /webhooks/{rule_id}.
type WebhookIngestResponse struct {
	EventID    string `json:"event_id"`
	RuleID     string `json:"rule_id"`
	Source     string `json:"source"`
	EventType  string `json:"event_type"`
	Status     string `json:"status"`
	TargetMode string `json:"target_mode,omitempty"`
	SessionID  string `json:"session_id,omitempty"`
	RetryAfter string `json:"retry_after,omitempty"`
	Error      string `json:"error,omitempty"`
}

// WebhookServer serves an optional separate loopback-only HTTP listener for inbound webhooks.
type WebhookServer struct {
	store        *Store
	bus          *EventBus
	beforeIngest func()
	listenAddr   string

	mux      *http.ServeMux
	mu       sync.Mutex
	server   *http.Server
	listener net.Listener
	addr     string
	done     chan struct{}
}

// NewWebhookServer validates listenAddr as loopback and prepares a dedicated webhook HTTP server.
func NewWebhookServer(listenAddr string, store *Store, bus *EventBus) (*WebhookServer, error) {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		return nil, errors.New("webhook listen address cannot be empty")
	}
	if err := validateLoopbackAddr(addr); err != nil {
		return nil, fmt.Errorf("invalid webhook listen address: %w", err)
	}

	ws := &WebhookServer{
		store:      store,
		bus:        bus,
		listenAddr: addr,
		mux:        http.NewServeMux(),
		done:       make(chan struct{}),
	}
	registerWebhookRoutes(ws.mux, ws.store, ws.bus, ws.callBeforeIngest)
	return ws, nil
}

// SetBeforeIngest registers an optional hook invoked before looking up the target rule.
func (ws *WebhookServer) SetBeforeIngest(fn func()) {
	ws.mu.Lock()
	ws.beforeIngest = fn
	ws.mu.Unlock()
}

func (ws *WebhookServer) callBeforeIngest() {
	ws.mu.Lock()
	fn := ws.beforeIngest
	ws.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Mux returns the webhook server's http.ServeMux.
func (ws *WebhookServer) Mux() *http.ServeMux {
	return ws.mux
}

// Addr returns the bound host:port address after Start succeeds.
func (ws *WebhookServer) Addr() string {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.addr
}

// Start binds the loopback listener and serves inbound webhook requests until Shutdown.
func (ws *WebhookServer) Start() error {
	ln, err := net.Listen("tcp", ws.listenAddr)
	if err != nil {
		return fmt.Errorf("listen webhook on %s: %w", ws.listenAddr, err)
	}
	srv := &http.Server{
		Handler:           ws.mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	ws.mu.Lock()
	ws.listener = ln
	ws.addr = ln.Addr().String()
	ws.server = srv
	ws.mu.Unlock()

	go func() {
		defer close(ws.done)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			// Server terminated unexpectedly; caller observes on shutdown.
		}
	}()
	return nil
}

// Shutdown gracefully stops the dedicated webhook HTTP server.
func (ws *WebhookServer) Shutdown(ctx context.Context) error {
	ws.mu.Lock()
	srv := ws.server
	ws.mu.Unlock()
	if srv == nil {
		return nil
	}
	err := srv.Shutdown(ctx)
	<-ws.done
	return err
}

func registerWebhookRoutes(mux *http.ServeMux, store *Store, bus *EventBus, beforeIngest func()) {
	if mux == nil {
		return
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		handleWebhookRequest(w, r, store, bus, beforeIngest)
	}
	mux.HandleFunc("/v1/webhooks/", handler)
	mux.HandleFunc("/webhooks/", handler)
}

func extractWebhookRuleID(urlPath string) (string, bool) {
	var rest string
	switch {
	case strings.HasPrefix(urlPath, "/v1/webhooks/"):
		rest = strings.TrimPrefix(urlPath, "/v1/webhooks/")
	case strings.HasPrefix(urlPath, "/webhooks/"):
		rest = strings.TrimPrefix(urlPath, "/webhooks/")
	default:
		return "", false
	}
	rest = strings.TrimSpace(rest)
	if rest == "" || strings.Contains(rest, "/") {
		return "", false
	}
	return rest, true
}

func handleWebhookRequest(w http.ResponseWriter, r *http.Request, store *Store, bus *EventBus, beforeIngest func()) {
	if r.Method != http.MethodPost {
		writeJSONResponse(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	ruleID, ok := extractWebhookRuleID(r.URL.Path)
	if !ok {
		writeJSONResponse(w, http.StatusNotFound, map[string]string{"error": "webhook rule not found"})
		return
	}

	// Read raw body first with a strict 1 MiB ceiling so HMAC verification runs over exact bytes.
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

	if beforeIngest != nil {
		beforeIngest()
	}

	rule, found := lookupWebhookRule(store, bus, ruleID)
	if !found {
		writeJSONResponse(w, http.StatusNotFound, map[string]string{"error": "webhook rule not found or disabled"})
		return
	}

	if errStatus, errMsg := verifyWebhookAuth(r, body, rule.Webhook); errStatus != 0 {
		writeJSONResponse(w, errStatus, map[string]string{"error": errMsg})
		return
	}

	env, err := normalizeWebhookEvent(r, body, rule)
	if err != nil {
		writeJSONResponse(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	if bus == nil {
		writeJSONResponse(w, http.StatusServiceUnavailable, map[string]string{"error": "event bus unavailable"})
		return
	}

	res := bus.IngestRule(r.Context(), rule.ID, env)
	writeJSONResponse(w, http.StatusOK, WebhookIngestResponse{
		EventID:    env.ID,
		RuleID:     res.RuleID,
		Source:     env.Source,
		EventType:  env.EventType,
		Status:     res.Status,
		TargetMode: res.TargetMode,
		SessionID:  res.SessionID,
		RetryAfter: res.RetryAfter,
		Error:      res.Error,
	})
}

func lookupWebhookRule(store *Store, bus *EventBus, ruleID string) (Rule, bool) {
	now := time.Now()
	if store != nil {
		rf, err := store.LoadRules()
		if err == nil {
			for _, r := range rf.Rules {
				if r.ID == ruleID {
					if !r.Enabled || r.IsExpiredAt(now) || r.EffectiveSource() == "fs" || r.Webhook == nil || !r.Webhook.Enabled {
						return Rule{}, false
					}
					return r, true
				}
			}
			return Rule{}, false
		}
	}
	if bus != nil {
		bus.mu.Lock()
		st, ok := bus.states[ruleID]
		var r Rule
		var active bool
		if ok {
			st.mu.Lock()
			active = !st.stopped && !st.onceCompleted
			r = st.rule
			st.mu.Unlock()
		}
		bus.mu.Unlock()
		if ok && active && r.Enabled && !r.IsExpiredAt(now) && r.EffectiveSource() != "fs" && r.Webhook != nil && r.Webhook.Enabled {
			return r, true
		}
	}
	return Rule{}, false
}

// verifyWebhookAuth enforces fail-closed per-rule Bearer token and/or HMAC-SHA256 verification.
// It never falls back to daemon.token or compares against empty secrets.
func verifyWebhookAuth(r *http.Request, body []byte, cfg *WebhookConfig) (int, string) {
	if cfg == nil || !cfg.Enabled {
		return http.StatusNotFound, "webhook not enabled for rule"
	}

	tokenEnv := strings.TrimSpace(cfg.TokenEnv)
	hmacEnv := strings.TrimSpace(cfg.HMACSecretEnv)
	if tokenEnv == "" && hmacEnv == "" {
		return http.StatusForbidden, "webhook authentication is not configured for this rule"
	}

	var expectedToken string
	if tokenEnv != "" {
		if _, err := validateEnvVarName(tokenEnv); err != nil {
			return http.StatusForbidden, "invalid webhook token_env configuration"
		}
		expectedToken = os.Getenv(tokenEnv)
		if strings.TrimSpace(expectedToken) == "" {
			return http.StatusServiceUnavailable, fmt.Sprintf("webhook bearer token env var %s is unset or empty", tokenEnv)
		}
	}

	var hmacSecret string
	if hmacEnv != "" {
		if _, err := validateEnvVarName(hmacEnv); err != nil {
			return http.StatusForbidden, "invalid webhook hmac_secret_env configuration"
		}
		hmacSecret = os.Getenv(hmacEnv)
		if strings.TrimSpace(hmacSecret) == "" {
			return http.StatusServiceUnavailable, fmt.Sprintf("webhook HMAC secret env var %s is unset or empty", hmacEnv)
		}
	}

	if tokenEnv != "" {
		auth := r.Header.Get("Authorization")
		if len(auth) < 8 || !strings.EqualFold(auth[:7], "Bearer ") {
			return http.StatusUnauthorized, "missing or invalid bearer authorization"
		}
		presented := strings.TrimSpace(auth[7:])
		if presented == "" || !constantTimeStringEqual(presented, expectedToken) {
			return http.StatusUnauthorized, "invalid webhook bearer token"
		}
	}

	if hmacEnv != "" {
		sigHeader := strings.TrimSpace(cfg.SignatureHeader)
		if sigHeader == "" {
			sigHeader = defaultWebhookSignatureHeader
		}
		sigVal := strings.TrimSpace(r.Header.Get(sigHeader))
		if !strings.HasPrefix(sigVal, "sha256=") {
			return http.StatusUnauthorized, "missing or malformed webhook signature"
		}
		hexSig := strings.TrimPrefix(sigVal, "sha256=")
		if len(hexSig) != sha256.Size*2 {
			return http.StatusUnauthorized, "malformed webhook signature length"
		}
		gotMAC, err := hex.DecodeString(hexSig)
		if err != nil || len(gotMAC) != sha256.Size {
			return http.StatusUnauthorized, "malformed webhook signature hex"
		}
		mac := hmac.New(sha256.New, []byte(hmacSecret))
		_, _ = mac.Write(body)
		expectedMAC := mac.Sum(nil)
		if !hmac.Equal(gotMAC, expectedMAC) {
			return http.StatusUnauthorized, "invalid webhook signature"
		}
	}

	return 0, ""
}

func constantTimeStringEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

var eventEnvelopeKnownKeys = map[string]struct{}{
	"id":         {},
	"source":     {},
	"event_type": {},
	"dedupe_key": {},
	"timestamp":  {},
	"actor":      {},
	"title":      {},
	"url":        {},
	"summary":    {},
	"payload":    {},
	"meta":       {},
}

func hasNonEnvelopeKeys(rawObj map[string]json.RawMessage) bool {
	for k := range rawObj {
		if _, known := eventEnvelopeKnownKeys[k]; !known {
			return true
		}
	}
	return false
}

func normalizeWebhookEvent(r *http.Request, body []byte, rule Rule) (EventEnvelope, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return EventEnvelope{}, errors.New("invalid JSON webhook body")
	}

	deliveryID := firstNonEmptyHeader(r, "X-Delivery-ID", "X-Request-ID")

	// Check if body is a JSON object with an explicit event_type field.
	if trimmed[0] == '{' {
		var rawObj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &rawObj); err != nil {
			return EventEnvelope{}, fmt.Errorf("invalid JSON object: %w", err)
		}
		if rawType, hasType := rawObj["event_type"]; hasType {
			var typeStr string
			if err := json.Unmarshal(rawType, &typeStr); err == nil && strings.TrimSpace(typeStr) != "" {
				var env EventEnvelope
				if err := json.Unmarshal(trimmed, &env); err != nil {
					return EventEnvelope{}, fmt.Errorf("invalid event envelope JSON: %w", err)
				}
				if strings.TrimSpace(env.Source) == "" {
					env.Source = rule.EffectiveSource()
				}
				if env.DedupeKey == "" {
					env.DedupeKey = deliveryID
				}
				// Preserve custom business fields when a third-party JSON object uses top-level "event_type" without an explicit "payload" field.
				if len(bytes.TrimSpace(env.Payload)) == 0 && hasNonEnvelopeKeys(rawObj) {
					env.Payload = append(json.RawMessage(nil), trimmed...)
				}
				if err := env.Normalize(); err != nil {
					return EventEnvelope{}, err
				}
				return env, nil
			}
		}
	}

	rawEventType := r.Header.Get("X-Event-Type")
	if hasControlChars(rawEventType) {
		return EventEnvelope{}, errors.New("invalid X-Event-Type: must not contain control characters or newlines")
	}
	eventType := strings.ToLower(strings.TrimSpace(rawEventType))
	if eventType == "" {
		eventType = "webhook.received"
	}

	env := EventEnvelope{
		Source:    rule.EffectiveSource(),
		EventType: eventType,
		DedupeKey: deliveryID,
		Payload:   append(json.RawMessage(nil), trimmed...),
	}
	if err := env.Normalize(); err != nil {
		return EventEnvelope{}, err
	}
	return env, nil
}

func firstNonEmptyHeader(r *http.Request, names ...string) string {
	for _, name := range names {
		raw := r.Header.Get(name)
		if strings.TrimSpace(raw) != "" || hasControlChars(raw) {
			return raw
		}
	}
	return ""
}
