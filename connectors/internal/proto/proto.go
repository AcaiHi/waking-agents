package proto

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// ProtocolVersion is the current Stdio NDJSON connector protocol version.
	ProtocolVersion = 1

	// MaxConfigLineBytes caps the single-line RuleConfig read from stdin at 2 MiB.
	MaxConfigLineBytes = 2 << 20
)

// RuleConfig is the single-line JSON configuration sent by the supervisor on stdin.
type RuleConfig struct {
	ProtocolVersion int               `json:"protocol_version"`
	RuleID          string            `json:"rule_id"`
	Source          string            `json:"source"`
	On              []string          `json:"on,omitempty"`
	Filter          map[string]string `json:"filter,omitempty"`
	Config          map[string]any    `json:"config,omitempty"`
	SecretEnv       string            `json:"secret_env,omitempty"`
	Secret          string            `json:"secret,omitempty"`
}

// EventEnvelope is the unified NDJSON event payload emitted by connectors on stdout.
type EventEnvelope struct {
	ID        string          `json:"id"`
	Source    string          `json:"source"`
	EventType string          `json:"event_type"`
	DedupeKey string          `json:"dedupe_key,omitempty"`
	Timestamp string          `json:"timestamp"`
	Actor     string          `json:"actor,omitempty"`
	Title     string          `json:"title,omitempty"`
	URL       string          `json:"url,omitempty"`
	Summary   string          `json:"summary,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Meta      map[string]any  `json:"meta,omitempty"`
}

// ReadConfig reads and decodes the first JSON line (up to 2 MiB) from r.
func ReadConfig(r io.Reader) (RuleConfig, error) {
	if r == nil {
		return RuleConfig{}, errors.New("stdin reader is nil")
	}

	var buf bytes.Buffer
	var b [1]byte
	for {
		n, err := r.Read(b[:])
		if n > 0 {
			if b[0] == '\n' {
				break
			}
			if buf.Len() >= MaxConfigLineBytes {
				return RuleConfig{}, fmt.Errorf("config line exceeds %d bytes limit", MaxConfigLineBytes)
			}
			buf.WriteByte(b[0])
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return RuleConfig{}, fmt.Errorf("read config line: %w", err)
		}
	}

	line := bytes.TrimSpace(buf.Bytes())
	if len(line) == 0 {
		return RuleConfig{}, errors.New("empty config line on stdin")
	}

	var cfg RuleConfig
	if err := json.Unmarshal(line, &cfg); err != nil {
		return RuleConfig{}, fmt.Errorf("decode rule config: %w", err)
	}
	if cfg.ProtocolVersion == 0 {
		cfg.ProtocolVersion = ProtocolVersion
	} else if cfg.ProtocolVersion != ProtocolVersion {
		return RuleConfig{}, fmt.Errorf("unsupported protocol_version %d", cfg.ProtocolVersion)
	}
	cfg.Source = strings.ToLower(strings.TrimSpace(cfg.Source))
	cfg.RuleID = strings.TrimSpace(cfg.RuleID)
	return cfg, nil
}

// WatchStdinEOF reads r until EOF (or error) and invokes cancel immediately for graceful shutdown.
func WatchStdinEOF(r io.Reader, cancel context.CancelFunc) {
	if cancel == nil {
		return
	}
	if r == nil {
		cancel()
		return
	}
	br := bufio.NewReader(r)
	buf := make([]byte, 512)
	for {
		_, err := br.Read(buf)
		if err != nil {
			cancel()
			return
		}
	}
}

// WriteEvent writes env as a single NDJSON line to w, guarded by mu when non-nil.
func WriteEvent(w io.Writer, mu *sync.Mutex, env EventEnvelope) error {
	if w == nil {
		return errors.New("stdout writer is nil")
	}
	env.Source = strings.ToLower(strings.TrimSpace(env.Source))
	env.EventType = strings.ToLower(strings.TrimSpace(env.EventType))
	if env.Source == "" {
		return errors.New("event source is required")
	}
	if env.EventType == "" {
		return errors.New("event_type is required")
	}
	env.ID = strings.TrimSpace(env.ID)
	if env.ID == "" {
		env.ID = "evt_" + randomHex(8)
	}
	env.Timestamp = strings.TrimSpace(env.Timestamp)
	if env.Timestamp == "" {
		env.Timestamp = time.Now().UTC().Format(time.RFC3339)
	}

	data, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal event envelope: %w", err)
	}
	data = append(data, '\n')

	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	_, err = w.Write(data)
	return err
}

// MatchOn checks whether eventType matches the rule's --on patterns (supporting "*" and "prefix.*").
func MatchOn(on []string, eventType string) bool {
	if len(on) == 0 {
		return true
	}
	ev := strings.ToLower(strings.TrimSpace(eventType))
	hasEffective := false
	for _, raw := range on {
		pat := strings.ToLower(strings.TrimSpace(raw))
		if pat == "" {
			continue
		}
		hasEffective = true
		if pat == "*" {
			return true
		}
		if strings.HasSuffix(pat, "*") {
			prefix := strings.TrimSuffix(pat, "*")
			if strings.HasPrefix(ev, prefix) {
				return true
			}
			continue
		}
		if ev == pat {
			return true
		}
	}
	return !hasEffective
}

// ConfigString returns a trimmed string value from cfg[key], or def if missing/empty.
func ConfigString(cfg map[string]any, key, def string) string {
	if cfg == nil {
		return def
	}
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return def
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return def
		}
		return trimmed
	default:
		return def
	}
}

// ConfigBool returns a boolean value from cfg[key], or def if missing.
func ConfigBool(cfg map[string]any, key string, def bool) bool {
	if cfg == nil {
		return def
	}
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return def
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err == nil {
			return b
		}
		return def
	default:
		return def
	}
}

// ConfigDuration parses a duration (Go duration string or numeric seconds) from cfg[key], returning def if missing.
func ConfigDuration(cfg map[string]any, key string, def time.Duration) (time.Duration, error) {
	if cfg == nil {
		return def, nil
	}
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return def, nil
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return def, nil
		}
		d, err := time.ParseDuration(trimmed)
		if err != nil {
			return 0, fmt.Errorf("invalid duration for %q: %w", key, err)
		}
		if d <= 0 {
			return 0, fmt.Errorf("duration for %q must be positive: %s", key, d)
		}
		return d, nil
	case float64:
		if v <= 0 {
			return 0, fmt.Errorf("duration for %q must be positive: %v", key, v)
		}
		return time.Duration(v * float64(time.Second)), nil
	case int:
		if v <= 0 {
			return 0, fmt.Errorf("duration for %q must be positive: %d", key, v)
		}
		return time.Duration(v) * time.Second, nil
	case int64:
		if v <= 0 {
			return 0, fmt.Errorf("duration for %q must be positive: %d", key, v)
		}
		return time.Duration(v) * time.Second, nil
	default:
		return 0, fmt.Errorf("unsupported duration type %T for %q", raw, key)
	}
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b)
}
