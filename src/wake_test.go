package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordedDispatch struct {
	Rule    Rule
	Prompt  string
	Changes []string
	At      time.Time
}

type mockDispatcher struct {
	mu      sync.Mutex
	calls   []recordedDispatch
	failErr error
	notify  chan recordedDispatch
}

func newMockDispatcher() *mockDispatcher {
	return &mockDispatcher{notify: make(chan recordedDispatch, 16)}
}

func (m *mockDispatcher) Describe() string { return "mock" }

func (m *mockDispatcher) Dispatch(_ context.Context, rule Rule, renderedPrompt string, changes []string) (DispatchResult, error) {
	m.mu.Lock()
	err := m.failErr
	rec := recordedDispatch{
		Rule:    rule,
		Prompt:  renderedPrompt,
		Changes: append([]string(nil), changes...),
		At:      time.Now(),
	}
	m.calls = append(m.calls, rec)
	m.mu.Unlock()

	select {
	case m.notify <- rec:
	default:
	}
	if err != nil {
		return DispatchResult{}, err
	}
	return DispatchResult{Output: "dispatched-ok"}, nil
}

func (m *mockDispatcher) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

func TestDaemonHotReloadDebounceOnceAndIgnore(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	disp := newMockDispatcher()
	daemon := NewDaemon(store, disp, 80*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	// Wait for initial heartbeat.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if isDaemonHealthy(store) {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !isDaemonHealthy(store) {
		t.Fatalf("daemon heartbeat never became healthy")
	}

	// Dynamically add a once-rule while daemon is already running (hot reload).
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = append(rf.Rules, Rule{
			ID:         "r-report",
			Name:       "CSV Report Watcher",
			Enabled:    true,
			Path:       watchDir,
			IsFile:     false,
			Recursive:  false,
			Events:     []string{"create", "write", "rename"},
			Globs:      []string{"*.csv"},
			Ignores:    defaultIgnorePatterns,
			Debounce:   "200ms",
			Cooldown:   "200ms",
			Once:       true,
			TargetMode: "session",
			SessionID:  "sess-target-123",
			AsUser:     true,
			Prompt:     "新報表到了，請分析以下異動：\n{{events}}",
			CreatedAt:  time.Now().Format(time.RFC3339),
			UpdatedAt:  time.Now().Format(time.RFC3339),
		})
		return nil
	})
	if err != nil {
		t.Fatalf("add rule: %v", err)
	}

	// Allow daemon poll cycle to attach watcher.
	time.Sleep(220 * time.Millisecond)

	// Write ignored files and non-matching extensions — should NOT trigger.
	_ = os.WriteFile(filepath.Join(watchDir, "ignore.tmp"), []byte("1"), 0o644)
	_ = os.WriteFile(filepath.Join(watchDir, "~draft.csv"), []byte("1"), 0o644)
	_ = os.WriteFile(filepath.Join(watchDir, "readme.txt"), []byte("1"), 0o644)
	time.Sleep(350 * time.Millisecond)
	if disp.Count() != 0 {
		t.Fatalf("expected 0 dispatches for ignored/non-glob files, got %d", disp.Count())
	}

	// Burst-write matching CSV 5 times within 80ms — debounce must collapse into 1 trigger.
	csvPath := filepath.Join(watchDir, "sales.csv")
	for i := 0; i < 5; i++ {
		if err := os.WriteFile(csvPath, []byte("a,b\n1,2\n"), 0o644); err != nil {
			t.Fatalf("write csv: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	select {
	case rec := <-disp.notify:
		if rec.Rule.SessionID != "sess-target-123" {
			t.Fatalf("unexpected session_id: %s", rec.Rule.SessionID)
		}
		if !strings.Contains(rec.Prompt, "sales.csv") {
			t.Fatalf("expected rendered prompt to mention sales.csv, got: %s", rec.Prompt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for debounced dispatch")
	}

	// Wait briefly for Store update, then verify rule auto-disabled and event logged.
	time.Sleep(250 * time.Millisecond)
	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	if len(rf.Rules) != 1 || rf.Rules[0].Enabled || rf.Rules[0].TriggeredCount != 1 || rf.Rules[0].LastStatus != "ok" {
		t.Fatalf("unexpected rule state after once trigger: %+v", rf.Rules)
	}

	logs, err := store.ReadEventLogs(10)
	if err != nil || len(logs) != 1 || logs[0].Status != "ok" {
		t.Fatalf("unexpected event logs: %+v (err=%v)", logs, err)
	}

	// Write another CSV — once-rule is disabled so dispatch count must stay 1.
	_ = os.WriteFile(filepath.Join(watchDir, "sales2.csv"), []byte("x,y\n"), 0o644)
	time.Sleep(400 * time.Millisecond)
	if disp.Count() != 1 {
		t.Fatalf("expected once-rule to stay at 1 dispatch, got %d", disp.Count())
	}
}

func TestRecursiveDynamicSubdirectoryAndSingleFileWatch(t *testing.T) {
	// 1. Recursive dynamic subdirectory creation + immediate file write.
	root := t.TempDir()
	ruleRec := Rule{
		ID:        "rec-1",
		Enabled:   true,
		Path:      root,
		IsFile:    false,
		Recursive: true,
		Events:    []string{"create", "write"},
		Globs:     []string{"*.json"},
		Ignores:   defaultIgnorePatterns,
		Debounce:  "120ms",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	waitDone := make(chan []string, 1)
	waitErr := make(chan error, 1)
	go func() {
		changes, _, err := RunWait(ctx, ruleRec, 3*time.Second)
		if err != nil {
			waitErr <- err
			return
		}
		waitDone <- changes
	}()

	time.Sleep(150 * time.Millisecond)
	nested := filepath.Join(root, "batch-01", "outputs")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	targetJSON := filepath.Join(nested, "result.json")
	if err := os.WriteFile(targetJSON, []byte(`{"ok":true}`), 0o644); err != nil {
		t.Fatalf("write nested json: %v", err)
	}

	select {
	case err := <-waitErr:
		t.Fatalf("RunWait recursive failed: %v", err)
	case changes := <-waitDone:
		joined := strings.Join(changes, "\n")
		if !strings.Contains(joined, "result.json") {
			t.Fatalf("expected result.json in changes, got: %s", joined)
		}
	}

	// 2. Single-file watch must ignore sibling files and detect target file modification.
	singleDir := t.TempDir()
	targetFile := filepath.Join(singleDir, "status.txt")
	if err := os.WriteFile(targetFile, []byte("init"), 0o644); err != nil {
		t.Fatalf("seed targetFile: %v", err)
	}

	ruleFile := Rule{
		ID:       "file-1",
		Enabled:  true,
		Path:     targetFile,
		IsFile:   true,
		Events:   []string{"write", "create", "rename"},
		Debounce: "120ms",
	}
	fileDone := make(chan []string, 1)
	fileErr := make(chan error, 1)
	go func() {
		changes, _, err := RunWait(context.Background(), ruleFile, 3*time.Second)
		if err != nil {
			fileErr <- err
			return
		}
		fileDone <- changes
	}()

	time.Sleep(150 * time.Millisecond)
	// Modify sibling first — must NOT trigger.
	_ = os.WriteFile(filepath.Join(singleDir, "other.txt"), []byte("noise"), 0o644)
	time.Sleep(250 * time.Millisecond)
	select {
	case ch := <-fileDone:
		t.Fatalf("single-file watcher triggered on sibling file: %v", ch)
	default:
	}

	// Now update target file.
	if err := os.WriteFile(targetFile, []byte("done"), 0o644); err != nil {
		t.Fatalf("update targetFile: %v", err)
	}
	select {
	case err := <-fileErr:
		t.Fatalf("RunWait single file failed: %v", err)
	case changes := <-fileDone:
		if !strings.Contains(strings.Join(changes, "\n"), "status.txt") {
			t.Fatalf("expected status.txt in changes, got %v", changes)
		}
	}
}

func TestRepeatModeRespectsCooldownWithoutDroppingEvents(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	disp := newMockDispatcher()
	daemon := NewDaemon(store, disp, 60*time.Millisecond)

	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = append(rf.Rules, Rule{
			ID:         "r-repeat",
			Enabled:    true,
			Path:       watchDir,
			Events:     []string{"create", "write"},
			Ignores:    defaultIgnorePatterns,
			Debounce:   "80ms",
			Cooldown:   "450ms",
			Once:       false,
			TargetMode: "session",
			SessionID:  "sess-repeat",
			Prompt:     "batch update",
		})
		return nil
	})
	if err != nil {
		t.Fatalf("seed rule: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	time.Sleep(180 * time.Millisecond)

	// Trigger #1.
	_ = os.WriteFile(filepath.Join(watchDir, "a.txt"), []byte("1"), 0o644)
	var first recordedDispatch
	select {
	case first = <-disp.notify:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for first repeat dispatch")
	}

	// Write b.txt immediately inside cooldown window — must be held, not dropped, and delivered >= cooldown later.
	time.Sleep(60 * time.Millisecond)
	_ = os.WriteFile(filepath.Join(watchDir, "b.txt"), []byte("2"), 0o644)

	var second recordedDispatch
	select {
	case second = <-disp.notify:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for second cooldown-deferred dispatch")
	}

	gap := second.At.Sub(first.At)
	if gap < 380*time.Millisecond {
		t.Fatalf("cooldown violated: second dispatch fired after only %v", gap)
	}
	if !strings.Contains(second.Prompt, "b.txt") {
		t.Fatalf("expected b.txt in second dispatch prompt, got %s", second.Prompt)
	}
}

func TestWaitTimeoutReturnsDeadlineExceeded(t *testing.T) {
	dir := t.TempDir()
	_, _, err := RunWait(context.Background(), Rule{
		Path:     dir,
		Events:   []string{"create"},
		Debounce: "50ms",
	}, 180*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestResolveAgentAPIBinaryOnWindowsUnwrapsBat(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("windows-only check")
	}
	exe, prefix := resolveAgentAPIBinary()
	if strings.HasSuffix(strings.ToLower(exe), ".bat") {
		t.Fatalf("expected .bat wrapper to unwrap to direct language_server.exe, got %s", exe)
	}
	if len(prefix) == 0 || prefix[0] != "agentapi" {
		t.Logf("resolved exe=%s prefix=%v (non-bat environment)", exe, prefix)
	}
}
