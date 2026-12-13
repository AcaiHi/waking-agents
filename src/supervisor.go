package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	connectorProtocolVersion     = 1
	maxConnectorLineBytes        = 2 << 20 // 2 MiB
	maxConnectorStderrLineBytes  = 512 * 1024
	defaultConnectorGraceTimeout = 3 * time.Second
	defaultConnectorInitBackoff  = 1 * time.Second
	defaultConnectorMaxBackoff   = 60 * time.Second
	defaultConnectorStableWindow = 60 * time.Second
)

// ConnectorRegistry maps connector source names in <home>/connectors.json to command definitions.
type ConnectorRegistry struct {
	Connectors map[string]ConnectorRegistryEntry `json:"connectors"`
}

// ConnectorRegistryEntry defines how to invoke a registered connector directly without a shell.
type ConnectorRegistryEntry struct {
	Command string   `json:"command"`
	Args    []string `json:"args,omitempty"`
}

// DiscoveredConnector describes a resolved connector source binary or registry entry.
type DiscoveredConnector struct {
	Name   string   `json:"name"`
	Origin string   `json:"origin"` // "registry", "dir", or "path"
	Path   string   `json:"path"`
	Args   []string `json:"args,omitempty"`
}

// ConnectorProcessStatus reports the live or last-known supervisor state for a rule's connector.
type ConnectorProcessStatus struct {
	RuleID      string `json:"rule_id"`
	Source      string `json:"source"`
	Origin      string `json:"origin,omitempty"`
	Command     string `json:"command,omitempty"`
	State       string `json:"state"` // "running", "backoff", "stopped", "error", "push_only", "webhook"
	PID         int    `json:"pid,omitempty"`
	Restarts    int    `json:"restarts"`
	StartedAt   string `json:"started_at,omitempty"`
	LastExitAt  string `json:"last_exit_at,omitempty"`
	LastError   string `json:"last_error,omitempty"`
	EventsIn    int64  `json:"events_in"`
	NextRetryAt string `json:"next_retry_at,omitempty"`
}

type connectorStdinConfig struct {
	ProtocolVersion int               `json:"protocol_version"`
	RuleID          string            `json:"rule_id"`
	Source          string            `json:"source"`
	On              []string          `json:"on,omitempty"`
	Filter          map[string]string `json:"filter,omitempty"`
	Config          map[string]any    `json:"config"`
	SecretEnv       string            `json:"secret_env,omitempty"`
	Secret          string            `json:"secret,omitempty"`
}

func connectorRegistryPath(homeDir string) string {
	return filepath.Join(homeDir, "connectors.json")
}

func connectorsDirPath(homeDir string) string {
	return filepath.Join(homeDir, "connectors")
}

func validateConnectorSourceName(source string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(source))
	if norm == "" {
		return "", errors.New("connector source name cannot be empty")
	}
	if strings.ContainsAny(norm, "/\\") || strings.Contains(norm, "..") {
		return "", fmt.Errorf("invalid connector source name %q", source)
	}
	return norm, nil
}

func loadConnectorRegistry(homeDir string) (map[string]ConnectorRegistryEntry, error) {
	regPath := connectorRegistryPath(homeDir)
	data, err := os.ReadFile(regPath)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]ConnectorRegistryEntry{}, nil
		}
		return nil, fmt.Errorf("read %s: %w", regPath, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return map[string]ConnectorRegistryEntry{}, nil
	}
	var reg ConnectorRegistry
	if err := json.Unmarshal(data, &reg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", regPath, err)
	}
	out := make(map[string]ConnectorRegistryEntry, len(reg.Connectors))
	for k, v := range reg.Connectors {
		name := strings.ToLower(strings.TrimSpace(k))
		if name == "" {
			continue
		}
		cmd := strings.TrimSpace(v.Command)
		if cmd == "" {
			continue
		}
		out[name] = ConnectorRegistryEntry{
			Command: cmd,
			Args:    append([]string(nil), v.Args...),
		}
	}
	return out, nil
}

// ResolveConnector resolves a connector by discovery order:
// 1. <home>/connectors.json
// 2. <home>/connectors/wake-source-<source>[.exe]
// 3. PATH lookup for wake-source-<source>
func ResolveConnector(homeDir, source string) (DiscoveredConnector, bool, error) {
	norm, err := validateConnectorSourceName(source)
	if err != nil {
		return DiscoveredConnector{}, false, err
	}
	if norm == "fs" {
		return DiscoveredConnector{}, false, nil
	}

	if homeDir != "" {
		reg, err := loadConnectorRegistry(homeDir)
		if err != nil {
			return DiscoveredConnector{}, false, err
		}
		if entry, ok := reg[norm]; ok {
			return DiscoveredConnector{
				Name:   norm,
				Origin: "registry",
				Path:   entry.Command,
				Args:   append([]string(nil), entry.Args...),
			}, true, nil
		}

		cdir := connectorsDirPath(homeDir)
		var candidates []string
		if runtime.GOOS == "windows" {
			candidates = []string{
				"wake-source-" + norm + ".exe",
				"wake-source-" + norm,
			}
		} else {
			candidates = []string{
				"wake-source-" + norm,
			}
		}
		for _, cand := range candidates {
			full := filepath.Join(cdir, cand)
			info, statErr := os.Stat(full)
			if statErr == nil && !info.IsDir() {
				return DiscoveredConnector{
					Name:   norm,
					Origin: "dir",
					Path:   full,
				}, true, nil
			}
		}
	}

	if p, lookErr := exec.LookPath("wake-source-" + norm); lookErr == nil {
		return DiscoveredConnector{
			Name:   norm,
			Origin: "path",
			Path:   p,
		}, true, nil
	}

	return DiscoveredConnector{}, false, nil
}

func connectorNameFromBinary(filename string) (string, bool) {
	const prefix = "wake-source-"
	low := strings.ToLower(filename)
	if !strings.HasPrefix(low, prefix) {
		return "", false
	}
	rest := low[len(prefix):]
	if runtime.GOOS == "windows" {
		ext := filepath.Ext(rest)
		switch ext {
		case ".exe", ".bat", ".cmd", ".com":
			rest = strings.TrimSuffix(rest, ext)
		case "":
		default:
			return "", false
		}
	}
	if rest == "" || rest == "fs" {
		return "", false
	}
	return rest, true
}

func isExecutableCandidate(info os.FileInfo, filename string) bool {
	if info == nil || info.IsDir() {
		return false
	}
	if runtime.GOOS == "windows" {
		ext := strings.ToLower(filepath.Ext(filename))
		return ext == ".exe" || ext == ".bat" || ext == ".cmd" || ext == ".com" || ext == ""
	}
	return info.Mode()&0o111 != 0
}

// DiscoverConnectors scans <home>/connectors.json, <home>/connectors/, and PATH for wake-source-* binaries.
// Precedence matches ResolveConnector: registry > dir > path.
func DiscoverConnectors(homeDir string) ([]DiscoveredConnector, error) {
	found := map[string]DiscoveredConnector{}

	if homeDir != "" {
		reg, err := loadConnectorRegistry(homeDir)
		if err != nil {
			return nil, err
		}
		for name, entry := range reg {
			if name == "fs" {
				continue
			}
			found[name] = DiscoveredConnector{
				Name:   name,
				Origin: "registry",
				Path:   entry.Command,
				Args:   append([]string(nil), entry.Args...),
			}
		}

		cdir := connectorsDirPath(homeDir)
		if entries, readErr := os.ReadDir(cdir); readErr == nil {
			// Ensure .exe takes precedence over extensionless files on Windows.
			sort.Slice(entries, func(i, j int) bool {
				ei := strings.ToLower(filepath.Ext(entries[i].Name())) == ".exe"
				ej := strings.ToLower(filepath.Ext(entries[j].Name())) == ".exe"
				if ei != ej {
					return ei
				}
				return entries[i].Name() < entries[j].Name()
			})
			for _, ent := range entries {
				if ent.IsDir() {
					continue
				}
				name, ok := connectorNameFromBinary(ent.Name())
				if !ok {
					continue
				}
				if _, exists := found[name]; exists {
					continue
				}
				full := filepath.Join(cdir, ent.Name())
				info, statErr := os.Stat(full)
				if statErr != nil || info.IsDir() {
					continue
				}
				found[name] = DiscoveredConnector{
					Name:   name,
					Origin: "dir",
					Path:   full,
				}
			}
		}
	}

	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		sort.Slice(entries, func(i, j int) bool {
			ei := strings.ToLower(filepath.Ext(entries[i].Name())) == ".exe"
			ej := strings.ToLower(filepath.Ext(entries[j].Name())) == ".exe"
			if ei != ej {
				return ei
			}
			return entries[i].Name() < entries[j].Name()
		})
		for _, ent := range entries {
			if ent.IsDir() {
				continue
			}
			name, ok := connectorNameFromBinary(ent.Name())
			if !ok {
				continue
			}
			if _, exists := found[name]; exists {
				continue
			}
			full := filepath.Join(dir, ent.Name())
			info, statErr := os.Stat(full)
			if statErr != nil || !isExecutableCandidate(info, ent.Name()) {
				continue
			}
			found[name] = DiscoveredConnector{
				Name:   name,
				Origin: "path",
				Path:   full,
			}
		}
	}

	out := make([]DiscoveredConnector, 0, len(found))
	for _, c := range found {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func isWebhookConnectorEnabled(r Rule) bool {
	if r.ConnectorConfig == nil {
		return false
	}
	raw, ok := r.ConnectorConfig["enable_connector"]
	if !ok {
		return false
	}
	enabled, ok := raw.(bool)
	return ok && enabled
}

func shouldSkipConnectorForWebhook(r Rule) bool {
	return r.Webhook != nil && r.Webhook.Enabled && !isWebhookConnectorEnabled(r)
}

func buildConnectorStdinLine(r Rule, resolved DiscoveredConnector, secret string) ([]byte, error) {
	cfgMap := r.ConnectorConfig
	if cfgMap == nil {
		cfgMap = map[string]any{}
	}
	payload := connectorStdinConfig{
		ProtocolVersion: connectorProtocolVersion,
		RuleID:          r.ID,
		Source:          r.EffectiveSource(),
		On:              r.On,
		Filter:          r.Filter,
		Config:          cfgMap,
		SecretEnv:       r.SecretEnv,
		Secret:          secret,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal connector stdin config: %w", err)
	}
	return append(raw, '\n'), nil
}

// ConnectorSupervisor manages out-of-process Stdio NDJSON connector subprocesses for non-fs rules.
type ConnectorSupervisor struct {
	store       *Store
	bus         *EventBus
	getenv      func(string) string
	onRuleError func(ruleID, msg string)

	graceTimeout   time.Duration
	initialBackoff time.Duration
	maxBackoff     time.Duration
	stableWindow   time.Duration

	reconcileMu sync.Mutex
	mu          sync.Mutex
	baseCtx     context.Context
	stopped     bool
	runners     map[string]*managedConnector
	statuses    map[string]ConnectorProcessStatus
	wg          sync.WaitGroup
}

// NewConnectorSupervisor constructs a ConnectorSupervisor wired to store and EventBus.
func NewConnectorSupervisor(store *Store, bus *EventBus) *ConnectorSupervisor {
	return &ConnectorSupervisor{
		store:          store,
		bus:            bus,
		getenv:         os.Getenv,
		graceTimeout:   defaultConnectorGraceTimeout,
		initialBackoff: defaultConnectorInitBackoff,
		maxBackoff:     defaultConnectorMaxBackoff,
		stableWindow:   defaultConnectorStableWindow,
		baseCtx:        context.Background(),
		runners:        make(map[string]*managedConnector),
		statuses:       make(map[string]ConnectorProcessStatus),
	}
}

// SetContext sets the parent context passed to EventBus.IngestRule for incoming connector events.
func (s *ConnectorSupervisor) SetContext(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx != nil {
		s.baseCtx = ctx
	}
}

func (s *ConnectorSupervisor) homeDir() string {
	if s.store != nil {
		return s.store.HomeDir
	}
	return ""
}

func (s *ConnectorSupervisor) lookupEnv(name string) string {
	if s.getenv != nil {
		return s.getenv(name)
	}
	return os.Getenv(name)
}

func (s *ConnectorSupervisor) recordRuleError(ruleID, msg string) {
	if s.onRuleError != nil {
		s.onRuleError(ruleID, msg)
		return
	}
	if s.store == nil {
		return
	}
	_, _ = s.store.UpdateRules(func(rf *RuleFile) error {
		for i := range rf.Rules {
			if rf.Rules[i].ID == ruleID {
				if rf.Rules[i].LastError == msg {
					return nil
				}
				rf.Rules[i].LastStatus = "error"
				rf.Rules[i].LastError = msg
				rf.Rules[i].UpdatedAt = time.Now().Format(time.RFC3339)
				break
			}
		}
		return nil
	})
}

func (s *ConnectorSupervisor) clearStaleMissingEnvError(r Rule) {
	if s.store == nil || !strings.HasPrefix(r.LastError, "missing or empty env var ") {
		return
	}
	_, _ = s.store.UpdateRules(func(rf *RuleFile) error {
		for i := range rf.Rules {
			if rf.Rules[i].ID == r.ID && strings.HasPrefix(rf.Rules[i].LastError, "missing or empty env var ") {
				rf.Rules[i].LastError = ""
				if rf.Rules[i].LastStatus == "error" {
					rf.Rules[i].LastStatus = ""
				}
				rf.Rules[i].UpdatedAt = time.Now().Format(time.RFC3339)
				break
			}
		}
		return nil
	})
}

type desiredConnectorSpec struct {
	rule        Rule
	fingerprint string
	resolved    DiscoveredConnector
}

// Reconcile converges running connector processes to match the provided rules slice.
func (s *ConnectorSupervisor) Reconcile(ctx context.Context, rules []Rule) {
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	if ctx != nil {
		s.SetContext(ctx)
	}

	desired := map[string]desiredConnectorSpec{}
	nextStatuses := map[string]ConnectorProcessStatus{}

	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		source := r.EffectiveSource()
		if source == "fs" {
			continue
		}
		if shouldSkipConnectorForWebhook(r) {
			nextStatuses[r.ID] = ConnectorProcessStatus{
				RuleID: r.ID,
				Source: source,
				State:  "webhook",
			}
			continue
		}

		resolved, found, err := ResolveConnector(s.homeDir(), source)
		if err != nil {
			msg := fmt.Sprintf("resolve connector %s: %v", source, err)
			log.Printf("[connector=%s rule=%s] %s", source, r.ID, msg)
			s.recordRuleError(r.ID, msg)
			nextStatuses[r.ID] = ConnectorProcessStatus{
				RuleID:    r.ID,
				Source:    source,
				State:     "error",
				LastError: msg,
			}
			continue
		}
		if !found {
			// Push-only rule (fed via `wake emit`); keep enabled without spawning or erroring.
			nextStatuses[r.ID] = ConnectorProcessStatus{
				RuleID: r.ID,
				Source: source,
				State:  "push_only",
			}
			continue
		}

		if r.SecretEnv != "" {
			if _, envErr := validateEnvVarName(r.SecretEnv); envErr != nil {
				msg := "invalid secret_env configuration"
				log.Printf("[connector=%s rule=%s] %s", source, r.ID, msg)
				s.recordRuleError(r.ID, msg)
				nextStatuses[r.ID] = ConnectorProcessStatus{
					RuleID:    r.ID,
					Source:    source,
					Origin:    resolved.Origin,
					Command:   resolved.Path,
					State:     "error",
					LastError: msg,
				}
				continue
			}
			if strings.TrimSpace(s.lookupEnv(r.SecretEnv)) == "" {
				msg := fmt.Sprintf("missing or empty env var %s", r.SecretEnv)
				log.Printf("[connector=%s rule=%s] %s; skipping subprocess spawn", source, r.ID, msg)
				s.recordRuleError(r.ID, msg)
				nextStatuses[r.ID] = ConnectorProcessStatus{
					RuleID:    r.ID,
					Source:    source,
					Origin:    resolved.Origin,
					Command:   resolved.Path,
					State:     "error",
					LastError: msg,
				}
				continue
			}
			s.clearStaleMissingEnvError(r)
		}

		desired[r.ID] = desiredConnectorSpec{
			rule:        r,
			fingerprint: ruleConfigFingerprint(r),
			resolved:    resolved,
		}
	}

	var toStop []*managedConnector

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	for id, mc := range s.runners {
		spec, ok := desired[id]
		if !ok || mc.fingerprint != spec.fingerprint ||
			mc.resolved.Origin != spec.resolved.Origin ||
			mc.resolved.Path != spec.resolved.Path ||
			!equalStringSlices(mc.resolved.Args, spec.resolved.Args) ||
			mc.isStopped() {
			delete(s.runners, id)
			mc.signalStop()
			toStop = append(toStop, mc)
		}
	}
	s.statuses = nextStatuses
	s.mu.Unlock()

	for _, mc := range toStop {
		log.Printf("[connector=%s rule=%s] stopping connector subprocess", mc.source, mc.rule.ID)
		<-mc.doneCh
	}

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	ingestCtx := s.baseCtx
	for id, spec := range desired {
		if _, exists := s.runners[id]; exists {
			continue
		}
		mc := &managedConnector{
			supervisor:  s,
			rule:        spec.rule,
			source:      spec.rule.EffectiveSource(),
			fingerprint: spec.fingerprint,
			resolved:    spec.resolved,
			ingestCtx:   ingestCtx,
			stopCh:      make(chan struct{}),
			doneCh:      make(chan struct{}),
			status: ConnectorProcessStatus{
				RuleID:  spec.rule.ID,
				Source:  spec.rule.EffectiveSource(),
				Origin:  spec.resolved.Origin,
				Command: spec.resolved.Path,
				State:   "starting",
			},
		}
		s.runners[id] = mc
		s.wg.Add(1)
		go mc.runLoop()
		log.Printf("[connector=%s rule=%s] starting connector (%s: %s)",
			mc.source, mc.rule.ID, mc.resolved.Origin, mc.resolved.Path)
	}
	s.mu.Unlock()
}

// SignalStopRule triggers an asynchronous graceful stop for ruleID if a connector is running.
func (s *ConnectorSupervisor) SignalStopRule(ruleID string) {
	s.mu.Lock()
	mc := s.runners[ruleID]
	s.mu.Unlock()
	if mc != nil {
		mc.signalStop()
	}
}

// StopCompletedOnce signals stop on any running connector whose Once rule has completed in EventBus.
func (s *ConnectorSupervisor) StopCompletedOnce(bus *EventBus) {
	if bus == nil {
		return
	}
	s.mu.Lock()
	if len(s.runners) == 0 {
		s.mu.Unlock()
		return
	}
	ids := make([]string, 0, len(s.runners))
	for id := range s.runners {
		ids = append(ids, id)
	}
	s.mu.Unlock()

	var completed []string
	bus.mu.Lock()
	for _, id := range ids {
		st, ok := bus.states[id]
		if !ok {
			completed = append(completed, id)
			continue
		}
		st.mu.Lock()
		done := st.onceCompleted || st.stopped
		st.mu.Unlock()
		if done {
			completed = append(completed, id)
		}
	}
	bus.mu.Unlock()

	if len(completed) == 0 {
		return
	}
	s.mu.Lock()
	for _, id := range completed {
		if mc := s.runners[id]; mc != nil {
			mc.signalStop()
		}
	}
	s.mu.Unlock()
}

// Status returns a sorted snapshot of managed and non-running connector states.
func (s *ConnectorSupervisor) Status() []ConnectorProcessStatus {
	s.mu.Lock()
	out := make([]ConnectorProcessStatus, 0, len(s.runners)+len(s.statuses))
	for _, mc := range s.runners {
		out = append(out, mc.snapshot())
	}
	for id, st := range s.statuses {
		if _, running := s.runners[id]; running {
			continue
		}
		out = append(out, st)
	}
	s.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].RuleID < out[j].RuleID
	})
	return out
}

// Shutdown gracefully stops all connector subprocesses and waits for all supervisor goroutines to exit.
func (s *ConnectorSupervisor) Shutdown() {
	s.mu.Lock()
	s.stopped = true
	for _, mc := range s.runners {
		mc.signalStop()
	}
	s.runners = map[string]*managedConnector{}
	s.statuses = map[string]ConnectorProcessStatus{}
	s.mu.Unlock()

	s.wg.Wait()
}

type managedConnector struct {
	supervisor  *ConnectorSupervisor
	rule        Rule
	source      string
	fingerprint string
	resolved    DiscoveredConnector
	ingestCtx   context.Context

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}

	mu     sync.Mutex
	status ConnectorProcessStatus
}

func (mc *managedConnector) signalStop() {
	mc.stopOnce.Do(func() {
		close(mc.stopCh)
	})
}

func (mc *managedConnector) isStopped() bool {
	select {
	case <-mc.stopCh:
		return true
	default:
		return false
	}
}

func (mc *managedConnector) snapshot() ConnectorProcessStatus {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return mc.status
}

func (mc *managedConnector) incEvents() {
	mc.mu.Lock()
	mc.status.EventsIn++
	mc.mu.Unlock()
}

func (mc *managedConnector) setRunning(pid int, startedAt time.Time) {
	mc.mu.Lock()
	mc.status.State = "running"
	mc.status.PID = pid
	mc.status.StartedAt = startedAt.Format(time.RFC3339)
	mc.status.NextRetryAt = ""
	mc.mu.Unlock()
}

func (mc *managedConnector) setBackoff(err error, retryIn time.Duration) {
	now := time.Now()
	mc.mu.Lock()
	mc.status.State = "backoff"
	mc.status.PID = 0
	mc.status.Restarts++
	mc.status.LastExitAt = now.Format(time.RFC3339)
	mc.status.NextRetryAt = now.Add(retryIn).Format(time.RFC3339)
	if err != nil {
		mc.status.LastError = err.Error()
	} else {
		mc.status.LastError = "process exited unexpectedly"
	}
	mc.mu.Unlock()
}

func (mc *managedConnector) setStopped() {
	mc.mu.Lock()
	mc.status.State = "stopped"
	mc.status.PID = 0
	mc.status.NextRetryAt = ""
	mc.mu.Unlock()
}

func (mc *managedConnector) runLoop() {
	defer mc.supervisor.wg.Done()
	defer close(mc.doneCh)

	backoff := mc.supervisor.initialBackoff
	if backoff <= 0 {
		backoff = defaultConnectorInitBackoff
	}
	maxBackoff := mc.supervisor.maxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultConnectorMaxBackoff
	}
	stableWindow := mc.supervisor.stableWindow
	if stableWindow <= 0 {
		stableWindow = defaultConnectorStableWindow
	}

	for {
		if mc.isStopped() {
			mc.setStopped()
			return
		}

		// Re-check secret availability before each spawn attempt (never log secret value).
		secret := ""
		if mc.rule.SecretEnv != "" {
			secret = mc.supervisor.lookupEnv(mc.rule.SecretEnv)
			if strings.TrimSpace(secret) == "" {
				msg := fmt.Sprintf("missing or empty env var %s", mc.rule.SecretEnv)
				log.Printf("[connector=%s rule=%s] %s; stopping connector", mc.source, mc.rule.ID, msg)
				mc.supervisor.recordRuleError(mc.rule.ID, msg)
				mc.mu.Lock()
				mc.status.State = "error"
				mc.status.PID = 0
				mc.status.LastError = msg
				mc.mu.Unlock()
				return
			}
		}

		startedAt := time.Now()
		exitErr := mc.runOnce(secret, startedAt)
		if mc.isStopped() {
			mc.setStopped()
			return
		}

		if time.Since(startedAt) >= stableWindow {
			backoff = mc.supervisor.initialBackoff
			if backoff <= 0 {
				backoff = defaultConnectorInitBackoff
			}
		}

		mc.setBackoff(exitErr, backoff)
		if exitErr != nil {
			log.Printf("[connector=%s rule=%s] exited (%v); restarting in %s", mc.source, mc.rule.ID, exitErr, backoff)
		} else {
			log.Printf("[connector=%s rule=%s] exited unexpectedly; restarting in %s", mc.source, mc.rule.ID, backoff)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-mc.stopCh:
			timer.Stop()
			mc.setStopped()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (mc *managedConnector) runOnce(secret string, startedAt time.Time) error {
	stdinLine, err := buildConnectorStdinLine(mc.rule, mc.resolved, secret)
	if err != nil {
		return err
	}

	// Independent procCtx prevents daemonCtx cancellation from killing the child before the 3s grace period.
	procCtx, procCancel := context.WithCancel(context.Background())
	defer procCancel()

	cmd := exec.CommandContext(procCtx, mc.resolved.Path, mc.resolved.Args...)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinPipe.Close()
		return fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		_ = stdinPipe.Close()
		_ = stdoutPipe.Close()
		return fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", mc.resolved.Path, err)
	}
	mc.setRunning(cmd.Process.Pid, startedAt)

	var stdinCloseOnce sync.Once
	closeStdin := func() {
		stdinCloseOnce.Do(func() {
			_ = stdinPipe.Close()
		})
	}

	var ioWG sync.WaitGroup
	ioWG.Add(2)

	go func() {
		defer ioWG.Done()
		reader := bufio.NewReaderSize(stdoutPipe, 64*1024)
		for {
			rawLine, tooLong, readErr := readBoundedLine(reader, maxConnectorLineBytes)
			if tooLong {
				log.Printf("[connector=%s rule=%s] warn: stdout line exceeds %d bytes limit; skipped", mc.source, mc.rule.ID, maxConnectorLineBytes)
			} else if line := strings.TrimSpace(string(rawLine)); line != "" {
				var env EventEnvelope
				if unmarshalErr := json.Unmarshal([]byte(line), &env); unmarshalErr != nil {
					log.Printf("[connector=%s rule=%s] warn: invalid event JSON: %v", mc.source, mc.rule.ID, unmarshalErr)
				} else if strings.TrimSpace(env.Source) != "" && strings.ToLower(strings.TrimSpace(env.Source)) != mc.source {
					log.Printf("[connector=%s rule=%s] warn: dropping event with mismatched source %q", mc.source, mc.rule.ID, env.Source)
				} else {
					if strings.TrimSpace(env.Source) == "" {
						env.Source = mc.source
					}
					if normErr := env.Normalize(); normErr != nil {
						log.Printf("[connector=%s rule=%s] warn: invalid event envelope: %v", mc.source, mc.rule.ID, normErr)
					} else {
						mc.incEvents()
						if mc.supervisor.bus != nil {
							res := mc.supervisor.bus.IngestRule(mc.ingestCtx, mc.rule.ID, env)
							if res.Status == EventStatusError {
								log.Printf("[connector=%s rule=%s] warn: ingest error: %s", mc.source, mc.rule.ID, res.Error)
							}
							if mc.rule.Once && res.Status == EventStatusDispatched {
								mc.signalStop()
							}
						}
					}
				}
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					log.Printf("[connector=%s rule=%s] warn: stdout read error: %v", mc.source, mc.rule.ID, readErr)
				}
				break
			}
		}
	}()

	go func() {
		defer ioWG.Done()
		scanner := bufio.NewScanner(stderrPipe)
		scanner.Buffer(make([]byte, 0, 16*1024), maxConnectorStderrLineBytes)
		for scanner.Scan() {
			log.Printf("[connector=%s rule=%s] %s", mc.source, mc.rule.ID, scanner.Text())
		}
		if scanErr := scanner.Err(); scanErr != nil {
			log.Printf("[connector=%s rule=%s] warn: stderr scanner: %v", mc.source, mc.rule.ID, scanErr)
		}
	}()

	if _, writeErr := stdinPipe.Write(stdinLine); writeErr != nil {
		log.Printf("[connector=%s rule=%s] warn: write stdin config: %v", mc.source, mc.rule.ID, writeErr)
	}

	ioDone := make(chan struct{})
	go func() {
		ioWG.Wait()
		close(ioDone)
	}()

	grace := mc.supervisor.graceTimeout
	if grace <= 0 {
		grace = defaultConnectorGraceTimeout
	}

	select {
	case <-ioDone:
		closeStdin()
	case <-mc.stopCh:
		closeStdin()
		killTimer := time.AfterFunc(grace, procCancel)
		<-ioDone
		killTimer.Stop()
	}

	// Strictly call cmd.Wait() AFTER ioWG.Wait() so os/exec pipe readers never race with fd closing.
	return cmd.Wait()
}

// readBoundedLine reads one newline-delimited line up to maxBytes.
// If a line exceeds maxBytes, it drains the remainder up to the next '\n' (or EOF)
// and returns (nil, true, err) so callers can warn and continue reading subsequent lines.
func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, bool, error) {
	if maxBytes <= 0 {
		maxBytes = maxConnectorLineBytes
	}
	var line []byte
	tooLong := false

	for {
		frag, err := r.ReadSlice('\n')
		if !tooLong {
			if len(line)+len(frag) > maxBytes+2 {
				tooLong = true
				line = nil
			} else if len(frag) > 0 {
				line = append(line, frag...)
			}
		}

		switch {
		case err == nil:
			if tooLong {
				return nil, true, nil
			}
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) > maxBytes {
				return nil, true, nil
			}
			return trimmed, false, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if tooLong {
				return nil, true, io.EOF
			}
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) > maxBytes {
				return nil, true, io.EOF
			}
			return trimmed, false, io.EOF
		default:
			if tooLong {
				return nil, true, err
			}
			return line, false, err
		}
	}
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ConnectorTestResult summarizes one execution of `wake connectors test`.
type ConnectorTestResult struct {
	Connector string          `json:"connector"`
	Origin    string          `json:"origin"`
	Path      string          `json:"path"`
	RuleID    string          `json:"rule_id"`
	Timeout   string          `json:"timeout"`
	Events    []EventEnvelope `json:"events"`
	Stderr    []string        `json:"stderr,omitempty"`
	Warnings  []string        `json:"warnings,omitempty"`
	TimedOut  bool            `json:"timed_out"`
	ExitError string          `json:"exit_error,omitempty"`
}

// RunConnectorTest runs a connector once via the Stdio NDJSON protocol, collecting events and stderr up to timeout.
func RunConnectorTest(ctx context.Context, homeDir string, rule Rule, secret string, timeout time.Duration) (ConnectorTestResult, error) {
	source, err := validateConnectorSourceName(rule.EffectiveSource())
	if err != nil {
		return ConnectorTestResult{}, err
	}
	if source == "fs" {
		return ConnectorTestResult{}, errors.New("connector name cannot be \"fs\"")
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	resolved, found, err := ResolveConnector(homeDir, source)
	if err != nil {
		return ConnectorTestResult{}, err
	}
	if !found {
		return ConnectorTestResult{}, fmt.Errorf("connector %q not found in connectors.json, %s, or PATH", source, connectorsDirPath(homeDir))
	}

	if rule.ID == "" {
		rule.ID = "test-" + source
	}
	stdinLine, err := buildConnectorStdinLine(rule, resolved, secret)
	if err != nil {
		return ConnectorTestResult{}, err
	}

	result := ConnectorTestResult{
		Connector: source,
		Origin:    resolved.Origin,
		Path:      resolved.Path,
		RuleID:    rule.ID,
		Timeout:   timeout.String(),
		Events:    []EventEnvelope{},
	}

	procCtx, procCancel := context.WithCancel(context.Background())
	defer procCancel()

	cmd := exec.CommandContext(procCtx, resolved.Path, resolved.Args...)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return result, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinPipe.Close()
		return result, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		_ = stdinPipe.Close()
		_ = stdoutPipe.Close()
		return result, fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return result, fmt.Errorf("start %s: %w", resolved.Path, err)
	}

	var stdinCloseOnce sync.Once
	closeStdin := func() {
		stdinCloseOnce.Do(func() {
			_ = stdinPipe.Close()
		})
	}

	var mu sync.Mutex
	var ioWG sync.WaitGroup
	ioWG.Add(2)

	go func() {
		defer ioWG.Done()
		reader := bufio.NewReaderSize(stdoutPipe, 64*1024)
		for {
			rawLine, tooLong, readErr := readBoundedLine(reader, maxConnectorLineBytes)
			if tooLong {
				mu.Lock()
				result.Warnings = append(result.Warnings, fmt.Sprintf("stdout line exceeds %d bytes limit; skipped", maxConnectorLineBytes))
				mu.Unlock()
			} else if line := strings.TrimSpace(string(rawLine)); line != "" {
				var env EventEnvelope
				if unmarshalErr := json.Unmarshal([]byte(line), &env); unmarshalErr != nil {
					mu.Lock()
					result.Warnings = append(result.Warnings, fmt.Sprintf("invalid event JSON: %v", unmarshalErr))
					mu.Unlock()
				} else if strings.TrimSpace(env.Source) != "" && strings.ToLower(strings.TrimSpace(env.Source)) != source {
					mu.Lock()
					result.Warnings = append(result.Warnings, fmt.Sprintf("dropped event with mismatched source %q", env.Source))
					mu.Unlock()
				} else {
					if strings.TrimSpace(env.Source) == "" {
						env.Source = source
					}
					if normErr := env.Normalize(); normErr != nil {
						mu.Lock()
						result.Warnings = append(result.Warnings, fmt.Sprintf("invalid event envelope: %v", normErr))
						mu.Unlock()
					} else {
						mu.Lock()
						result.Events = append(result.Events, env)
						mu.Unlock()
					}
				}
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					mu.Lock()
					result.Warnings = append(result.Warnings, fmt.Sprintf("stdout read error: %v", readErr))
					mu.Unlock()
				}
				break
			}
		}
	}()

	go func() {
		defer ioWG.Done()
		scanner := bufio.NewScanner(stderrPipe)
		scanner.Buffer(make([]byte, 0, 16*1024), maxConnectorStderrLineBytes)
		for scanner.Scan() {
			mu.Lock()
			result.Stderr = append(result.Stderr, scanner.Text())
			mu.Unlock()
		}
		if scanErr := scanner.Err(); scanErr != nil {
			mu.Lock()
			result.Warnings = append(result.Warnings, fmt.Sprintf("stderr read error: %v", scanErr))
			mu.Unlock()
		}
	}()

	if _, writeErr := stdinPipe.Write(stdinLine); writeErr != nil {
		mu.Lock()
		result.Warnings = append(result.Warnings, fmt.Sprintf("write stdin config: %v", writeErr))
		mu.Unlock()
	}

	ioDone := make(chan struct{})
	go func() {
		ioWG.Wait()
		close(ioDone)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	stoppedByCaller := false
	select {
	case <-ioDone:
		closeStdin()
	case <-timer.C:
		stoppedByCaller = true
		result.TimedOut = true
		closeStdin()
		killTimer := time.AfterFunc(defaultConnectorGraceTimeout, procCancel)
		<-ioDone
		killTimer.Stop()
	case <-ctx.Done():
		stoppedByCaller = true
		closeStdin()
		killTimer := time.AfterFunc(defaultConnectorGraceTimeout, procCancel)
		<-ioDone
		killTimer.Stop()
	}

	waitErr := cmd.Wait()
	if waitErr != nil && !stoppedByCaller {
		result.ExitError = waitErr.Error()
		return result, fmt.Errorf("connector exited with error: %w", waitErr)
	}
	return result, nil
}

func (d *Daemon) registerConnectorRoutes(ipc *IPCServer) {
	if ipc == nil {
		return
	}
	ipc.Mux().HandleFunc("/v1/connectors", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSONResponse(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if !ipc.authorize(r) {
			writeJSONResponse(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		var statuses []ConnectorProcessStatus
		if d.Supervisor != nil {
			statuses = d.Supervisor.Status()
		}
		if statuses == nil {
			statuses = []ConnectorProcessStatus{}
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"connectors": statuses,
		})
	})
}

func queryDaemonConnectors(store *Store) ([]ConnectorProcessStatus, bool) {
	if store == nil {
		return nil, false
	}
	addrBytes, err := os.ReadFile(store.DaemonAddrPath())
	if err != nil {
		return nil, false
	}
	tokenBytes, err := os.ReadFile(store.DaemonTokenPath())
	if err != nil {
		return nil, false
	}
	addr := strings.TrimSpace(string(addrBytes))
	token := strings.TrimSpace(string(tokenBytes))
	if addr == "" || token == "" {
		return nil, false
	}

	client := &http.Client{Timeout: 2 * time.Second}
	req, err := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/connectors", nil)
	if err != nil {
		return nil, false
	}
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := client.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var body struct {
		Connectors []ConnectorProcessStatus `json:"connectors"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&body); err != nil {
		return nil, false
	}
	return body.Connectors, true
}
