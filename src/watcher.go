package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// ruleConfigFingerprint hashes only the fields that affect watcher/bus/webhook runtime behavior.
// Runtime metadata updates (triggered_count, last_triggered_at) do not trigger a rebuild.
func ruleConfigFingerprint(r Rule) string {
	type fp struct {
		Enabled      bool              `json:"enabled"`
		Name         string            `json:"name"`
		Source       string            `json:"source"`
		Path         string            `json:"path"`
		IsFile       bool              `json:"is_file"`
		Recursive    bool              `json:"recursive"`
		Events       []string          `json:"events"`
		Globs        []string          `json:"globs"`
		Ignores      []string          `json:"ignores"`
		On           []string          `json:"on"`
		Filter       map[string]string `json:"filter"`
		Debounce     string            `json:"debounce"`
		Cooldown     string            `json:"cooldown"`
		DedupeWindow string            `json:"dedupe_window"`
		ExpiresAt    string            `json:"expires_at,omitempty"`
		Once         bool              `json:"once"`
		TargetMode   string            `json:"target_mode"`
		SessionID    string            `json:"session_id"`
		AsUser       bool              `json:"as_user"`
		Model        string            `json:"model"`
		Prompt       string            `json:"prompt"`
		Webhook      *WebhookConfig    `json:"webhook,omitempty"`
	}
	b, _ := json.Marshal(fp{
		Enabled:      r.Enabled,
		Name:         r.Name,
		Source:       r.EffectiveSource(),
		Path:         r.Path,
		IsFile:       r.IsFile,
		Recursive:    r.Recursive,
		Events:       r.Events,
		Globs:        r.Globs,
		Ignores:      r.Ignores,
		On:           r.On,
		Filter:       r.Filter,
		Debounce:     r.Debounce,
		Cooldown:     r.Cooldown,
		DedupeWindow: r.DedupeWindow,
		ExpiresAt:    r.ExpiresAt,
		Once:         r.Once,
		TargetMode:   r.TargetMode,
		SessionID:    r.SessionID,
		AsUser:       r.AsUser,
		Model:        r.Model,
		Prompt:       r.Prompt,
		Webhook:      r.Webhook,
	})
	return string(b)
}

type ruleWatcher struct {
	rule        Rule
	fingerprint string
	watcher     *fsnotify.Watcher
	debounce    time.Duration
	cooldown    time.Duration
	onTrigger   func(rule Rule, changes []string, triggeredAt time.Time)

	cancel context.CancelFunc
	done   chan struct{}

	mu          sync.Mutex
	watchedDirs map[string]bool
	pending     map[string]string
	timer       *time.Timer
	lastFired   time.Time
	stopped     bool
}

func startRuleWatcher(parentCtx context.Context, rule Rule, onTrigger func(Rule, []string, time.Time)) (*ruleWatcher, error) {
	debounce, err := parseDurationOrDefault(rule.Debounce, time.Second)
	if err != nil {
		return nil, err
	}
	cooldown, err := parseDurationOrDefault(rule.Cooldown, 3*time.Second)
	if err != nil {
		return nil, err
	}

	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create fsnotify watcher: %w", err)
	}

	ctx, cancel := context.WithCancel(parentCtx)
	rw := &ruleWatcher{
		rule:        rule,
		fingerprint: ruleConfigFingerprint(rule),
		watcher:     w,
		debounce:    debounce,
		cooldown:    cooldown,
		onTrigger:   onTrigger,
		cancel:      cancel,
		done:        make(chan struct{}),
		watchedDirs: map[string]bool{},
		pending:     map[string]string{},
	}

	if err := rw.attachInitialWatches(); err != nil {
		cancel()
		_ = w.Close()
		return nil, err
	}

	go rw.loop(ctx)
	return rw, nil
}

func (rw *ruleWatcher) attachInitialWatches() error {
	if rw.rule.IsFile {
		parent := filepath.Dir(rw.rule.Path)
		if err := rw.addDir(parent); err != nil {
			return fmt.Errorf("watch parent dir %s for file %s: %w", parent, rw.rule.Path, err)
		}
		return nil
	}

	if !rw.rule.Recursive {
		return rw.addDir(rw.rule.Path)
	}

	return filepath.WalkDir(rw.rule.Path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// Skip unreadable subdirectories rather than failing the whole rule.
			return nil
		}
		if !d.IsDir() {
			return nil
		}
		if !samePath(p, rw.rule.Path) && isIgnored(rw.rule.Path, p, rw.rule.Ignores) {
			return filepath.SkipDir
		}
		if addErr := rw.addDir(p); addErr != nil {
			log.Printf("[rule=%s] warn: watch dir %s: %v", rw.rule.ID, p, addErr)
		}
		return nil
	})
}

func (rw *ruleWatcher) addDir(dir string) error {
	clean := filepath.Clean(dir)
	rw.mu.Lock()
	if rw.watchedDirs[clean] {
		rw.mu.Unlock()
		return nil
	}
	rw.mu.Unlock()

	if err := rw.watcher.Add(clean); err != nil {
		return err
	}
	rw.mu.Lock()
	rw.watchedDirs[clean] = true
	rw.mu.Unlock()
	return nil
}

func (rw *ruleWatcher) watchedCount() int {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	return len(rw.watchedDirs)
}

func (rw *ruleWatcher) stop() {
	rw.mu.Lock()
	if rw.stopped {
		rw.mu.Unlock()
		return
	}
	rw.stopped = true
	if rw.timer != nil {
		rw.timer.Stop()
		rw.timer = nil
	}
	rw.mu.Unlock()

	rw.cancel()
	_ = rw.watcher.Close()
	<-rw.done
}

func (rw *ruleWatcher) loop(ctx context.Context) {
	defer close(rw.done)
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-rw.watcher.Events:
			if !ok {
				return
			}
			rw.handleEvent(ev)
		case err, ok := <-rw.watcher.Errors:
			if !ok {
				return
			}
			log.Printf("[rule=%s] watcher error: %v", rw.rule.ID, err)
		}
	}
}

func (rw *ruleWatcher) handleEvent(ev fsnotify.Event) {
	// Dynamically watch newly created subdirectories when recursive mode is enabled.
	if !rw.rule.IsFile && rw.rule.Recursive && ev.Op.Has(fsnotify.Create) {
		evPath := filepath.Clean(ev.Name)
		if !isIgnored(rw.rule.Path, evPath, rw.rule.Ignores) {
			if info, err := os.Stat(evPath); err == nil && info.IsDir() {
				rw.attachNewSubtree(evPath)
			}
		}
	}

	action, matched := matchRuleEvent(rw.rule, ev)
	if !matched {
		return
	}
	rw.recordPending(filepath.Clean(ev.Name), action)
}

// attachNewSubtree adds newly created directories to fsnotify and sweeps files already created inside
// them during the brief window between mkdir and watcher.Add.
func (rw *ruleWatcher) attachNewSubtree(dir string) {
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if isIgnored(rw.rule.Path, p, rw.rule.Ignores) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			_ = rw.addDir(p)
			return nil
		}
		synth := fsnotify.Event{Name: p, Op: fsnotify.Create}
		if action, ok := matchRuleEvent(rw.rule, synth); ok {
			rw.recordPending(filepath.Clean(p), action)
		}
		return nil
	})
}

func (rw *ruleWatcher) recordPending(path, action string) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.stopped {
		return
	}
	rw.pending[path] = action

	wait := rw.debounce
	if wait <= 0 {
		wait = 10 * time.Millisecond
	}
	if rw.timer == nil {
		rw.timer = time.AfterFunc(wait, rw.flush)
	} else {
		rw.timer.Reset(wait)
	}
}

func (rw *ruleWatcher) flush() {
	rw.mu.Lock()
	if rw.stopped || len(rw.pending) == 0 {
		rw.mu.Unlock()
		return
	}

	now := time.Now()
	if !rw.lastFired.IsZero() && rw.cooldown > 0 {
		remaining := rw.cooldown - now.Sub(rw.lastFired)
		if remaining > 0 {
			// Hold pending events until cooldown elapses instead of dropping them.
			rw.timer = time.AfterFunc(remaining, rw.flush)
			rw.mu.Unlock()
			return
		}
	}

	snapshot := rw.pending
	rw.pending = map[string]string{}
	rw.timer = nil
	rw.lastFired = now
	if rw.rule.Once {
		// Prevent duplicate triggers while dispatch is in flight.
		rw.stopped = true
	}
	rw.mu.Unlock()

	changes := formatChanges(snapshot)
	rw.onTrigger(rw.rule, changes, now)
}

// Daemon coordinates hot-reloading rules, managing active watchers, EventBus, IPC/Webhook servers, and heartbeat.
type Daemon struct {
	Store        *Store
	Dispatcher   Dispatcher
	PollInterval time.Duration
	ListenAddr   string
	WebhookAddr  string
	Bus          *EventBus
	IPC          *IPCServer
	Webhook      *WebhookServer

	startedAt       time.Time
	syncMu          sync.Mutex
	warnedBadExpiry map[string]string // guarded by syncMu
	mu              sync.Mutex
	watchers        map[string]*ruleWatcher
	wg              sync.WaitGroup
	syncCh          chan struct{}
}

func NewDaemon(store *Store, dispatcher Dispatcher, pollInterval time.Duration) *Daemon {
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	d := &Daemon{
		Store:           store,
		Dispatcher:      dispatcher,
		PollInterval:    pollInterval,
		startedAt:       time.Now(),
		warnedBadExpiry: map[string]string{},
		watchers:        map[string]*ruleWatcher{},
		syncCh:          make(chan struct{}, 1),
	}
	d.Bus = NewEventBus(store, dispatcher, &d.wg)
	d.Bus.onDispatch = d.handleBusDispatch
	return d
}

func (d *Daemon) handleBusDispatch() {
	d.writeHeartbeat()
	if d.syncCh != nil {
		select {
		case d.syncCh <- struct{}{}:
		default:
		}
	}
}

// BoundWebhookAddr returns the active loopback address serving inbound webhooks.
func (d *Daemon) BoundWebhookAddr() string {
	d.mu.Lock()
	wh := d.Webhook
	ipc := d.IPC
	d.mu.Unlock()
	if wh != nil {
		if addr := wh.Addr(); addr != "" {
			return addr
		}
	}
	if ipc != nil {
		return ipc.Addr()
	}
	return ""
}

func (d *Daemon) Run(ctx context.Context) error {
	// Ensure rules.json exists on startup for easy inspection.
	if _, err := os.Stat(d.Store.RulesPath()); os.IsNotExist(err) {
		_, _ = d.Store.UpdateRules(func(rf *RuleFile) error { return nil })
	}

	if d.Bus != nil {
		d.Bus.SetContext(ctx)
	}

	whAddr := strings.TrimSpace(d.WebhookAddr)
	if whAddr == "" {
		whAddr = strings.TrimSpace(os.Getenv("WAKE_WEBHOOK_ADDR"))
	}
	var wh *WebhookServer
	if whAddr != "" {
		var err error
		wh, err = NewWebhookServer(whAddr, d.Store, d.Bus)
		if err != nil {
			return err
		}
		wh.SetBeforeIngest(func() {
			d.syncRules(ctx)
		})
	}

	ipc, err := NewIPCServer(d.Store, d.Bus, d.ListenAddr, d.activeRuleCount)
	if err != nil {
		return err
	}
	ipc.SetBeforeIngest(func() {
		d.syncRules(ctx)
	})
	if err := ipc.Start(); err != nil {
		return err
	}
	d.mu.Lock()
	d.IPC = ipc
	d.mu.Unlock()

	if wh != nil {
		if err := wh.Start(); err != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = ipc.Shutdown(shutCtx)
			cancel()
			d.mu.Lock()
			d.IPC = nil
			d.mu.Unlock()
			return err
		}
		d.mu.Lock()
		d.Webhook = wh
		d.mu.Unlock()
		if err := d.Store.writeBytesAtomicMode(d.Store.WebhookAddrPath(), []byte(wh.Addr()+"\n"), 0o600); err != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = wh.Shutdown(shutCtx)
			_ = ipc.Shutdown(shutCtx)
			cancel()
			d.mu.Lock()
			d.Webhook = nil
			d.IPC = nil
			d.mu.Unlock()
			return fmt.Errorf("write webhook.addr: %w", err)
		}
		log.Printf("wake daemon started (pid=%d, home=%s, ipc=%s, webhook=%s, dispatcher=%s)",
			os.Getpid(), d.Store.HomeDir, ipc.Addr(), wh.Addr(), d.Dispatcher.Describe())
	} else {
		log.Printf("wake daemon started (pid=%d, home=%s, ipc=%s, dispatcher=%s)",
			os.Getpid(), d.Store.HomeDir, ipc.Addr(), d.Dispatcher.Describe())
	}

	d.syncRules(ctx)
	d.writeHeartbeat()

	pollTicker := time.NewTicker(d.PollInterval)
	hbTicker := time.NewTicker(5 * time.Second)
	defer pollTicker.Stop()
	defer hbTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			d.shutdown()
			return nil
		case <-d.syncCh:
			d.syncRules(ctx)
		case <-pollTicker.C:
			d.syncRules(ctx)
		case <-hbTicker.C:
			d.writeHeartbeat()
		}
	}
}

func (d *Daemon) activeRuleCount() int {
	d.mu.Lock()
	fsCount := len(d.watchers)
	d.mu.Unlock()
	busCount := 0
	if d.Bus != nil {
		busCount = d.Bus.ActiveRuleCount()
	}
	return fsCount + busCount
}

func (d *Daemon) syncRules(ctx context.Context) {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()

	rf, err := d.Store.LoadRules()
	if err != nil {
		log.Printf("warn: load rules failed: %v", err)
		return
	}

	now := time.Now()
	if d.warnedBadExpiry == nil {
		d.warnedBadExpiry = map[string]string{}
	}
	seenRules := make(map[string]bool, len(rf.Rules))
	var expiredIDs []string
	for _, r := range rf.Rules {
		seenRules[r.ID] = true
		if _, _, parseErr := r.ParseExpiresAt(); parseErr != nil {
			if d.warnedBadExpiry[r.ID] != r.ExpiresAt {
				log.Printf("[rule=%s] warn: ignoring malformed expires_at %q: %v", r.ID, r.ExpiresAt, parseErr)
				d.warnedBadExpiry[r.ID] = r.ExpiresAt
			}
		} else {
			delete(d.warnedBadExpiry, r.ID)
		}
		if r.Enabled && r.IsExpiredAt(now) {
			expiredIDs = append(expiredIDs, r.ID)
		}
	}
	for id := range d.warnedBadExpiry {
		if !seenRules[id] {
			delete(d.warnedBadExpiry, id)
		}
	}
	if len(expiredIDs) > 0 {
		expiredSet := make(map[string]bool, len(expiredIDs))
		for _, id := range expiredIDs {
			expiredSet[id] = true
		}
		updated, expErr := d.Store.UpdateRules(func(cur *RuleFile) error {
			ts := now.Format(time.RFC3339)
			for i := range cur.Rules {
				if expiredSet[cur.Rules[i].ID] && cur.Rules[i].Enabled && cur.Rules[i].IsExpiredAt(now) {
					cur.Rules[i].Enabled = false
					cur.Rules[i].LastStatus = "expired"
					cur.Rules[i].UpdatedAt = ts
					log.Printf("[rule=%s] expired at %s; disabling", cur.Rules[i].ID, cur.Rules[i].ExpiresAt)
				}
			}
			return nil
		})
		if expErr != nil {
			log.Printf("warn: persist expired rules failed: %v", expErr)
		} else {
			rf = updated
		}
	}

	desiredFS := map[string]Rule{}
	var nonFSRules []Rule
	for _, r := range rf.Rules {
		if !r.Enabled || r.IsExpiredAt(now) {
			continue
		}
		if r.EffectiveSource() == "fs" {
			desiredFS[r.ID] = r
		} else {
			nonFSRules = append(nonFSRules, r)
		}
	}

	if d.Bus != nil {
		d.Bus.SyncRules(nonFSRules)
	}

	d.mu.Lock()
	// Stop removed, disabled, or modified fs rules.
	var toStop []*ruleWatcher
	for id, existing := range d.watchers {
		next, ok := desiredFS[id]
		if !ok || ruleConfigFingerprint(next) != existing.fingerprint {
			delete(d.watchers, id)
			toStop = append(toStop, existing)
		}
	}
	d.mu.Unlock()

	for _, rw := range toStop {
		log.Printf("[rule=%s] stopping watcher (%s)", rw.rule.ID, rw.rule.Path)
		rw.stop()
	}

	// Start newly enabled or modified fs rules.
	for id, rule := range desiredFS {
		d.mu.Lock()
		_, exists := d.watchers[id]
		d.mu.Unlock()
		if exists {
			continue
		}

		rw, err := startRuleWatcher(ctx, rule, func(r Rule, changes []string, at time.Time) {
			d.wg.Add(1)
			go func() {
				defer d.wg.Done()
				d.handleTrigger(ctx, r, changes, at)
			}()
		})
		if err != nil {
			log.Printf("[rule=%s] failed to start watcher on %s: %v", rule.ID, rule.Path, err)
			d.recordRuleError(rule.ID, err.Error())
			continue
		}

		d.mu.Lock()
		d.watchers[id] = rw
		d.mu.Unlock()
		log.Printf("[rule=%s] watching %s (recursive=%v, once=%v, dirs=%d)",
			rule.ID, rule.Path, rule.Recursive, rule.Once, rw.watchedCount())
	}

	if len(expiredIDs) > 0 {
		d.writeHeartbeat()
	}
}

func (d *Daemon) handleTrigger(ctx context.Context, rule Rule, changes []string, at time.Time) {
	if rule.IsExpiredAt(at) {
		return
	}
	rendered := renderPrompt(rule, changes, at)
	res, err := d.Dispatcher.Dispatch(ctx, rule, rendered, changes)

	rec := EventRecord{
		Time:       at.Format(time.RFC3339),
		RuleID:     rule.ID,
		RuleName:   rule.Name,
		Path:       rule.Path,
		TargetMode: rule.TargetMode,
		SessionID:  rule.SessionID,
		Changes:    changes,
		Output:     res.Output,
	}
	if err != nil {
		rec.Status = "error"
		rec.Error = err.Error()
		log.Printf("[rule=%s] dispatch error: %v", rule.ID, err)
	} else {
		rec.Status = "ok"
		log.Printf("[rule=%s] dispatched %d change(s) -> mode=%s session=%s",
			rule.ID, len(changes), rule.TargetMode, rule.SessionID)
	}

	if logErr := d.Store.AppendEventLog(rec); logErr != nil {
		log.Printf("[rule=%s] warn: append event log: %v", rule.ID, logErr)
	}

	// Atomically update rule stats and disable once-rules on success.
	_, updateErr := d.Store.UpdateRules(func(rf *RuleFile) error {
		for i := range rf.Rules {
			if rf.Rules[i].ID == rule.ID {
				alreadyExpired := !rf.Rules[i].Enabled && rf.Rules[i].LastStatus == "expired"
				rf.Rules[i].TriggeredCount++
				rf.Rules[i].LastTriggeredAt = at.Format(time.RFC3339)
				rf.Rules[i].UpdatedAt = time.Now().Format(time.RFC3339)
				if !alreadyExpired {
					rf.Rules[i].LastStatus = rec.Status
				}
				rf.Rules[i].LastError = rec.Error
				if err == nil && rf.Rules[i].Once {
					rf.Rules[i].Enabled = false
				}
				break
			}
		}
		return nil
	})
	if updateErr != nil {
		log.Printf("[rule=%s] warn: update rule status: %v", rule.ID, updateErr)
	}

	if rule.Once {
		d.mu.Lock()
		rw := d.watchers[rule.ID]
		if err == nil {
			delete(d.watchers, rule.ID)
		} else if rw != nil {
			// On dispatch failure, re-arm the once-watcher after cooldown instead of leaving it permanently muted.
			rw.mu.Lock()
			rw.stopped = false
			if rw.cooldown < 10*time.Second {
				rw.cooldown = 10 * time.Second
			}
			rw.mu.Unlock()
		}
		d.mu.Unlock()
		if err == nil && rw != nil {
			rw.stop()
		}
	}
	d.writeHeartbeat()
}

func (d *Daemon) recordRuleError(ruleID, msg string) {
	_, _ = d.Store.UpdateRules(func(rf *RuleFile) error {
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

func (d *Daemon) writeHeartbeat() {
	d.mu.Lock()
	active := len(d.watchers)
	dirs := 0
	for _, rw := range d.watchers {
		dirs += rw.watchedCount()
	}
	d.mu.Unlock()
	if d.Bus != nil {
		active += d.Bus.ActiveRuleCount()
	}

	hb := DaemonHeartbeat{
		PID:          os.Getpid(),
		StartedAt:    d.startedAt.Format(time.RFC3339),
		LastSeenAt:   time.Now().Format(time.RFC3339),
		ActiveRules:  active,
		WatchedDirs:  dirs,
		HasLSAddress: os.Getenv("ANTIGRAVITY_LS_ADDRESS") != "",
		AgentAPIPath: d.Dispatcher.Describe(),
		HomeDir:      d.Store.HomeDir,
	}
	_ = d.Store.WriteHeartbeat(hb)
}

func (d *Daemon) shutdown() {
	d.mu.Lock()
	wh := d.Webhook
	ipc := d.IPC
	d.Webhook = nil
	d.IPC = nil
	d.mu.Unlock()

	if wh != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := wh.Shutdown(shutCtx); err != nil {
			log.Printf("warn: webhook shutdown: %v", err)
		}
		cancel()
		_ = os.Remove(d.Store.WebhookAddrPath())
	}
	if ipc != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := ipc.Shutdown(shutCtx); err != nil {
			log.Printf("warn: ipc shutdown: %v", err)
		}
		cancel()
	}

	d.mu.Lock()
	list := make([]*ruleWatcher, 0, len(d.watchers))
	for _, rw := range d.watchers {
		list = append(list, rw)
	}
	d.watchers = map[string]*ruleWatcher{}
	d.mu.Unlock()

	for _, rw := range list {
		rw.stop()
	}
	if d.Bus != nil {
		d.Bus.Shutdown()
	}
	d.wg.Wait()
	d.Store.RemoveHeartbeat()
	log.Printf("wake daemon stopped cleanly")
}

// RunWait blocks until one debounced matching event occurs on the target path, or timeout/context expires.
func RunWait(ctx context.Context, rule Rule, timeout time.Duration) ([]string, time.Time, error) {
	rule.Once = true
	rule.Cooldown = "0s"
	if rule.ID == "" {
		rule.ID = "wait"
	}

	type hit struct {
		changes []string
		at      time.Time
	}
	ch := make(chan hit, 1)

	runCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	rw, err := startRuleWatcher(runCtx, rule, func(_ Rule, changes []string, at time.Time) {
		select {
		case ch <- hit{changes: changes, at: at}:
		default:
		}
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rw.stop()

	select {
	case h := <-ch:
		return h.changes, h.at, nil
	case <-runCtx.Done():
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			return nil, time.Time{}, context.DeadlineExceeded
		}
		return nil, time.Time{}, runCtx.Err()
	}
}
