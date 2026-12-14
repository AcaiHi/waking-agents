package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	defaultDebounce      = "1s"
	defaultNonFSDebounce = "0s"
	defaultCooldown      = "3s"
	defaultDedupeWindow  = "60s"
	rulesVersion         = 2
	maxEventLogBytes     = 5 << 20 // 5 MB auto-rotation threshold
	retainEventLogLines  = 1000    // keep the latest 1,000 records on rotation
)

// WebhookConfig defines optional per-rule inbound webhook authentication settings.
type WebhookConfig struct {
	Enabled         bool   `json:"enabled"`
	TokenEnv        string `json:"token_env,omitempty"`
	HMACSecretEnv   string `json:"hmac_secret_env,omitempty"`
	SignatureHeader string `json:"signature_header,omitempty"`
}

// Rule defines one persistent watch or event rule managed by the daemon.
type Rule struct {
	// --- v1 fields (preserved for backward compatibility) ---
	ID              string   `json:"id"`
	Name            string   `json:"name,omitempty"`
	Enabled         bool     `json:"enabled"`
	Path            string   `json:"path,omitempty"`
	IsFile          bool     `json:"is_file"`
	Recursive       bool     `json:"recursive"`
	Events          []string `json:"events,omitempty"`
	Globs           []string `json:"globs,omitempty"`
	Ignores         []string `json:"ignores,omitempty"`
	Debounce        string   `json:"debounce"`
	Cooldown        string   `json:"cooldown"`
	Once            bool     `json:"once"`
	TargetMode      string   `json:"target_mode"` // "session" or "new_conversation"
	SessionID       string   `json:"session_id,omitempty"`
	AsUser          bool     `json:"as_user"`
	Model           string   `json:"model,omitempty"`
	Prompt          string   `json:"prompt"`
	CreatedAt       string   `json:"created_at"`
	UpdatedAt       string   `json:"updated_at"`
	TriggeredCount  int      `json:"triggered_count"`
	LastTriggeredAt string   `json:"last_triggered_at,omitempty"`
	LastStatus      string   `json:"last_status,omitempty"`
	LastError       string   `json:"last_error,omitempty"`

	// --- v2 fields (all omitempty) ---
	Source       string            `json:"source,omitempty"`
	On           []string          `json:"on,omitempty"`
	Filter       map[string]string `json:"filter,omitempty"`
	DedupeWindow string            `json:"dedupe_window,omitempty"`
	ExpiresAt    string            `json:"expires_at,omitempty"`
	Webhook      *WebhookConfig    `json:"webhook,omitempty"`
}

// EffectiveSource returns the normalized lowercase event source for the rule, defaulting to "fs".
func (r Rule) EffectiveSource() string {
	s := strings.ToLower(strings.TrimSpace(r.Source))
	if s == "" {
		return "fs"
	}
	return s
}

// ParseExpiresAt parses the rule's optional RFC3339 expiration timestamp.
// It returns (zero, false, nil) when expires_at is empty, or a non-nil error when malformed.
func (r Rule) ParseExpiresAt() (time.Time, bool, error) {
	raw := strings.TrimSpace(r.ExpiresAt)
	if raw == "" {
		return time.Time{}, false, nil
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("invalid expires_at %q: %w", r.ExpiresAt, err)
	}
	return t, true, nil
}

// ExpiresAtTime parses the rule's optional RFC3339 expiration timestamp.
func (r Rule) ExpiresAtTime() (time.Time, bool) {
	t, ok, err := r.ParseExpiresAt()
	if err != nil || !ok {
		return time.Time{}, false
	}
	return t, true
}

// IsExpiredAt reports whether the rule has an expires_at timestamp at or before now.
func (r Rule) IsExpiredAt(now time.Time) bool {
	exp, ok := r.ExpiresAtTime()
	if !ok {
		return false
	}
	return !now.Before(exp)
}

// RuleFile is the persisted JSON container for all rules.
type RuleFile struct {
	Version int    `json:"version"`
	Rules   []Rule `json:"rules"`
}

// EventRecord is one JSONL line appended to events.jsonl whenever a rule fires.
type EventRecord struct {
	Time       string   `json:"time"`
	RuleID     string   `json:"rule_id"`
	RuleName   string   `json:"rule_name,omitempty"`
	Source     string   `json:"source,omitempty"`
	EventType  string   `json:"event_type,omitempty"`
	EventID    string   `json:"event_id,omitempty"`
	DedupeKey  string   `json:"dedupe_key,omitempty"`
	Path       string   `json:"path"`
	TargetMode string   `json:"target_mode"`
	SessionID  string   `json:"session_id,omitempty"`
	Changes    []string `json:"changes"`
	Status     string   `json:"status"` // "ok" or "error"
	Output     string   `json:"output,omitempty"`
	Error      string   `json:"error,omitempty"`
}

// DaemonHeartbeat is periodically refreshed by the running daemon so `status` can inspect health.
type DaemonHeartbeat struct {
	PID          int    `json:"pid"`
	StartedAt    string `json:"started_at"`
	LastSeenAt   string `json:"last_seen_at"`
	ActiveRules  int    `json:"active_rules"`
	WatchedDirs  int    `json:"watched_dirs"`
	HasLSAddress bool   `json:"has_ls_address"`
	AgentAPIPath string `json:"agentapi_path,omitempty"`
	HomeDir      string `json:"home_dir"`
}

// Store handles atomic, lock-protected persistence of rules, logs, and heartbeat.
type Store struct {
	HomeDir string
}

func defaultHomeDir() (string, error) {
	if env := strings.TrimSpace(os.Getenv("WAKE_HOME")); env != "" {
		return filepath.Abs(env)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home dir: %w", err)
	}
	return filepath.Join(home, ".gemini", "antigravity", "waking-agents"), nil // skill-lint:allow:no-hardcoded-engine-dir
}

func NewStore(homeDir string) (*Store, error) {
	if strings.TrimSpace(homeDir) == "" {
		var err error
		homeDir, err = defaultHomeDir()
		if err != nil {
			return nil, err
		}
	}
	abs, err := filepath.Abs(homeDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, fmt.Errorf("create store dir %s: %w", abs, err)
	}
	return &Store{HomeDir: abs}, nil
}

func (s *Store) RulesPath() string       { return filepath.Join(s.HomeDir, "rules.json") }
func (s *Store) LockPath() string        { return filepath.Join(s.HomeDir, "rules.lock") }
func (s *Store) EventsLockPath() string  { return filepath.Join(s.HomeDir, "events.lock") }
func (s *Store) EventsLogPath() string   { return filepath.Join(s.HomeDir, "events.jsonl") }
func (s *Store) HeartbeatPath() string   { return filepath.Join(s.HomeDir, "daemon.json") }
func (s *Store) DaemonTokenPath() string { return filepath.Join(s.HomeDir, "daemon.token") }
func (s *Store) DaemonAddrPath() string  { return filepath.Join(s.HomeDir, "daemon.addr") }
func (s *Store) WebhookAddrPath() string { return filepath.Join(s.HomeDir, "webhook.addr") }

// withLock acquires the rules.lock cooperative lock file with stale-lock recovery.
func (s *Store) withLock(fn func() error) error {
	return s.withLockFile(s.LockPath(), fn)
}

// withLockFile acquires a named cooperative lock file with stale-lock recovery.
func (s *Store) withLockFile(lockPath string, fn func() error) error {
	const maxWait = 5 * time.Second
	const staleAge = 30 * time.Second
	deadline := time.Now().Add(maxWait)

	var acquired bool
	for time.Now().Before(deadline) {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			_, _ = fmt.Fprintf(f, "%d %s\n", os.Getpid(), time.Now().UTC().Format(time.RFC3339Nano))
			_ = f.Close()
			acquired = true
			break
		}
		if !os.IsExist(err) {
			return fmt.Errorf("acquire lock %s: %w", lockPath, err)
		}
		if info, statErr := os.Stat(lockPath); statErr == nil {
			if time.Since(info.ModTime()) > staleAge {
				_ = os.Remove(lockPath)
				continue
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !acquired {
		return fmt.Errorf("timed out waiting for lock %s", lockPath)
	}
	defer func() { _ = os.Remove(lockPath) }()
	return fn()
}

// LoadRules reads rules.json without acquiring the write lock (safe with atomic rename writes).
func (s *Store) LoadRules() (RuleFile, error) {
	p := s.RulesPath()
	var data []byte
	var err error
	for i := 0; i < 8; i++ {
		data, err = os.ReadFile(p)
		if err == nil || os.IsNotExist(err) || runtime.GOOS != "windows" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		if os.IsNotExist(err) {
			return RuleFile{Version: rulesVersion, Rules: []Rule{}}, nil
		}
		return RuleFile{}, fmt.Errorf("read rules: %w", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return RuleFile{Version: rulesVersion, Rules: []Rule{}}, nil
	}
	var rf RuleFile
	if err := json.Unmarshal(data, &rf); err != nil {
		return RuleFile{}, fmt.Errorf("parse rules %s: %w", p, err)
	}
	if rf.Version == 0 {
		rf.Version = rulesVersion
	} else if rf.Version != 1 && rf.Version != rulesVersion {
		return RuleFile{}, fmt.Errorf("unsupported rules version %d", rf.Version)
	}
	if rf.Rules == nil {
		rf.Rules = []Rule{}
	}
	return rf, nil
}

// UpdateRules runs fn under an exclusive lock and atomically persists the modified RuleFile.
func (s *Store) UpdateRules(fn func(*RuleFile) error) (RuleFile, error) {
	var out RuleFile
	err := s.withLock(func() error {
		rf, err := s.LoadRules()
		if err != nil {
			return err
		}
		if err := fn(&rf); err != nil {
			return err
		}
		if err := s.writeJSONAtomic(s.RulesPath(), rf); err != nil {
			return err
		}
		out = rf
		return nil
	})
	return out, err
}

func (s *Store) writeBytesAtomic(target string, data []byte) error {
	return s.writeBytesAtomicMode(target, data, 0o644)
}

func (s *Store) writeBytesAtomicMode(target string, data []byte, perm os.FileMode) error {
	tmp := fmt.Sprintf("%s.%d.%s.tmp", target, os.Getpid(), randomHex(4))
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	// Windows Rename can briefly fail if another process is reading the destination; retry briefly.
	var renameErr error
	for i := 0; i < 8; i++ {
		renameErr = os.Rename(tmp, target)
		if renameErr == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = os.Remove(tmp)
	return fmt.Errorf("atomic rename to %s: %w", target, renameErr)
}

func (s *Store) writeJSONAtomic(target string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return s.writeBytesAtomic(target, data)
}

func (s *Store) AppendEventLog(rec EventRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	return s.withLockFile(s.EventsLockPath(), func() error {
		logPath := s.EventsLogPath()
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(line)
		closeErr := f.Close()
		if writeErr != nil {
			return writeErr
		}
		if closeErr != nil {
			return closeErr
		}
		if info, statErr := os.Stat(logPath); statErr == nil && info.Size() > maxEventLogBytes {
			return s.rotateEventLogLocked()
		}
		return nil
	})
}

// rotateEventLogLocked trims events.jsonl down to the latest retainEventLogLines valid JSONL entries
// using an atomic file swap. Caller must hold EventsLockPath and have closed any open write handle.
func (s *Store) rotateEventLogLocked() error {
	logPath := s.EventsLogPath()
	f, err := os.Open(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	var kept [][]byte
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		if !json.Valid([]byte(raw)) {
			continue
		}
		kept = append(kept, []byte(raw))
	}
	scanErr := scanner.Err()
	_ = f.Close()
	if scanErr != nil {
		return scanErr
	}

	if len(kept) > retainEventLogLines {
		kept = kept[len(kept)-retainEventLogLines:]
	}

	totalLen := 0
	for _, b := range kept {
		totalLen += len(b) + 1
	}
	buf := make([]byte, 0, totalLen)
	for _, b := range kept {
		buf = append(buf, b...)
		buf = append(buf, '\n')
	}
	return s.writeBytesAtomic(logPath, buf)
}

func (s *Store) ReadEventLogs(tail int) ([]EventRecord, error) {
	f, err := os.Open(s.EventsLogPath())
	if err != nil {
		if os.IsNotExist(err) {
			return []EventRecord{}, nil
		}
		return nil, err
	}
	defer f.Close()

	var all []EventRecord
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		txt := strings.TrimSpace(scanner.Text())
		if txt == "" {
			continue
		}
		var rec EventRecord
		if err := json.Unmarshal([]byte(txt), &rec); err == nil {
			all = append(all, rec)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if tail > 0 && len(all) > tail {
		return all[len(all)-tail:], nil
	}
	return all, nil
}

func (s *Store) WriteHeartbeat(hb DaemonHeartbeat) error {
	return s.writeJSONAtomic(s.HeartbeatPath(), hb)
}

func (s *Store) RemoveHeartbeat() {
	_ = os.Remove(s.HeartbeatPath())
}

func (s *Store) ReadHeartbeat() (*DaemonHeartbeat, error) {
	data, err := os.ReadFile(s.HeartbeatPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var hb DaemonHeartbeat
	if err := json.Unmarshal(data, &hb); err != nil {
		return nil, err
	}
	return &hb, nil
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func generateRuleID() string {
	return "w-" + randomHex(3)
}

func parseDurationOrDefault(raw string, fallback time.Duration) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	if d < 0 {
		return 0, errors.New("duration cannot be negative")
	}
	return d, nil
}
