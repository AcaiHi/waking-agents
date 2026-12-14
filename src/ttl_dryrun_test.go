package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRuleTTLFlagsAndValidation(t *testing.T) {
	home := t.TempDir()

	// Mutually exclusive --expires-in and --until must fail.
	future := time.Now().Add(2 * time.Hour).Format(time.RFC3339)
	if err := cmdAdd([]string{
		"--home", home,
		"--source", "custom",
		"--session", "s-ttl",
		"--prompt", "test",
		"--expires-in", "1h",
		"--until", future,
	}); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("expected mutually exclusive error, got %v", err)
	}

	// Zero, negative, or malformed --expires-in must fail.
	for _, bad := range []string{"0s", "-10m", "not-a-duration"} {
		if err := cmdAdd([]string{
			"--home", home,
			"--source", "custom",
			"--session", "s-ttl",
			"--prompt", "test",
			"--expires-in", bad,
		}); err == nil {
			t.Fatalf("expected --expires-in %q to fail", bad)
		}
	}

	// Past or malformed --until must fail.
	past := time.Now().Add(-5 * time.Minute).Format(time.RFC3339)
	for _, bad := range []string{past, "2026-99-99"} {
		if err := cmdAdd([]string{
			"--home", home,
			"--source", "custom",
			"--session", "s-ttl",
			"--prompt", "test",
			"--until", bad,
		}); err == nil {
			t.Fatalf("expected --until %q to fail", bad)
		}
	}

	// Removed --webhook-cors-origin flag must be rejected (Unix core stays lean).
	if err := cmdAdd([]string{
		"--home", home,
		"--source", "app",
		"--webhook",
		"--webhook-token-env", "WH_TOKEN",
		"--webhook-cors-origin", "https://example.com",
		"--session", "s-ttl",
		"--prompt", "test",
	}); err == nil {
		t.Fatalf("expected removed flag --webhook-cors-origin to fail")
	}

	// Valid --expires-in and --until persist RFC3339Nano expires_at.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-ttl-dur",
		"--source", "custom",
		"--on", "job.done",
		"--repeat",
		"--expires-in", "2h",
		"--session", "s-ttl",
		"--prompt", "ttl dur",
	}); err != nil {
		t.Fatalf("cmdAdd --expires-in failed: %v", err)
	}
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-ttl-until",
		"--source", "custom",
		"--on", "job.done",
		"--repeat",
		"--until", future,
		"--session", "s-ttl",
		"--prompt", "ttl until",
	}); err != nil {
		t.Fatalf("cmdAdd --until failed: %v", err)
	}

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	if len(rf.Rules) != 2 {
		t.Fatalf("expected 2 rules, got %d", len(rf.Rules))
	}
	for _, r := range rf.Rules {
		exp, ok := r.ExpiresAtTime()
		if !ok {
			t.Fatalf("rule %s missing valid expires_at: %q", r.ID, r.ExpiresAt)
		}
		if !exp.After(time.Now().Add(time.Hour)) {
			t.Fatalf("rule %s expires_at too soon: %s", r.ID, r.ExpiresAt)
		}
	}
}

func TestRuleTTLAutoExpirationLifecycle(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// Add one short-lived repeat rule (expires in 700ms) and one long-lived active repeat rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-short-ttl",
		"--source", "ci",
		"--on", "build.failed",
		"--repeat",
		"--cooldown", "0s",
		"--dedupe-window", "0s",
		"--expires-in", "700ms",
		"--session", "s-ttl",
		"--prompt", "short {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-short-ttl: %v", err)
	}
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-long-ttl",
		"--source", "ci",
		"--on", "deploy.done",
		"--repeat",
		"--expires-in", "2h",
		"--session", "s-ttl",
		"--prompt", "long {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-long-ttl: %v", err)
	}
	waitForActiveRules(t, addr, token, 2)

	// Before expiry, r-short-ttl dispatches normally.
	code, raw := postEmitJSON(t, addr, token, []byte(`{"source":"ci","event_type":"build.failed","title":"before-expiry"}`))
	if code != http.StatusOK {
		t.Fatalf("emit before expiry status=%d body=%s", code, string(raw))
	}
	var resp1 IngestResponse
	if err := json.Unmarshal(raw, &resp1); err != nil {
		t.Fatalf("decode resp1: %v", err)
	}
	if resp1.MatchedRules != 1 || resp1.Results[0].Status != EventStatusDispatched {
		t.Fatalf("expected dispatched before expiry, got %+v", resp1)
	}

	// Wait until daemon auto-disables the expired rule and immediately syncs heartbeat active_rules.
	deadline := time.Now().Add(4 * time.Second)
	expiredSynced := false
	for time.Now().Before(deadline) {
		rf, err := store.LoadRules()
		hb, _ := store.ReadHeartbeat()
		if err == nil && hb != nil && hb.ActiveRules == 1 {
			for _, r := range rf.Rules {
				if r.ID == "r-short-ttl" && !r.Enabled && r.LastStatus == "expired" {
					expiredSynced = true
					break
				}
			}
		}
		if expiredSynced {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !expiredSynced {
		t.Fatalf("expected daemon to auto-disable r-short-ttl (last_status=expired) and update heartbeat active_rules=1")
	}

	// After expiry, emitting matching event must NOT trigger r-short-ttl.
	code, raw = postEmitJSON(t, addr, token, []byte(`{"source":"ci","event_type":"build.failed","title":"after-expiry"}`))
	if code != http.StatusOK {
		t.Fatalf("emit after expiry status=%d body=%s", code, string(raw))
	}
	var resp2 IngestResponse
	if err := json.Unmarshal(raw, &resp2); err != nil {
		t.Fatalf("decode resp2: %v", err)
	}
	if resp2.MatchedRules != 0 {
		t.Fatalf("expected 0 matched rules after expiry, got %+v", resp2)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected exactly 1 total dispatch, got %d", calls)
	}

	// Re-enabling an expired rule must fail with an actionable error.
	if err := cmdSetEnabled([]string{"--home", home, "r-short-ttl"}, true); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected enable on expired rule to fail, got %v", err)
	}

	// Default `wake prune` must reclaim expired disabled rule while preserving active r-long-ttl.
	if err := cmdPrune([]string{"--home", home}); err != nil {
		t.Fatalf("cmdPrune failed: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules after prune: %v", err)
	}
	if len(rf.Rules) != 1 || rf.Rules[0].ID != "r-long-ttl" {
		t.Fatalf("expected only active r-long-ttl to remain after prune, got %+v", rf.Rules)
	}
}

func TestRuleTTLFSRuleAutoExpireAndWatcherCleanup(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-fs-ttl",
		"--path", watchDir,
		"--repeat",
		"--debounce", "50ms",
		"--cooldown", "0s",
		"--expires-in", "700ms",
		"--session", "s-fs-ttl",
		"--prompt", "fs change: {{events}}",
	}); err != nil {
		t.Fatalf("add fs ttl rule: %v", err)
	}

	waitForActiveRules(t, addr, token, 1)

	// Trigger once before expiry.
	if err := os.WriteFile(filepath.Join(watchDir, "before.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatalf("write before.txt: %v", err)
	}
	waitDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) && len(mockCallsSnapshot(disp)) < 1 {
		time.Sleep(25 * time.Millisecond)
	}
	if calls := len(mockCallsSnapshot(disp)); calls < 1 {
		t.Fatalf("expected fs rule to dispatch before expiry, got %d calls", calls)
	}

	// Wait for fs rule to expire and release its fsnotify watcher (watched_dirs == 0, active_rules == 0).
	deadline := time.Now().Add(4 * time.Second)
	cleaned := false
	for time.Now().Before(deadline) {
		rf, err := store.LoadRules()
		hb, _ := store.ReadHeartbeat()
		if err == nil && hb != nil && hb.ActiveRules == 0 && hb.WatchedDirs == 0 {
			for _, r := range rf.Rules {
				if r.ID == "r-fs-ttl" && !r.Enabled && r.LastStatus == "expired" {
					cleaned = true
					break
				}
			}
		}
		if cleaned {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !cleaned {
		hb, _ := store.ReadHeartbeat()
		rf, _ := store.LoadRules()
		t.Fatalf("expected fs rule to expire and release fsnotify watcher, hb=%+v rules=%+v", hb, rf.Rules)
	}

	// Writing another file after expiry must NOT trigger any dispatch.
	if err := os.WriteFile(filepath.Join(watchDir, "after.txt"), []byte("ignored"), 0o644); err != nil {
		t.Fatalf("write after.txt: %v", err)
	}
	time.Sleep(250 * time.Millisecond)
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected no dispatch after fs rule expired, got %d total calls", calls)
	}
}

func TestRuleTTLOfflinePruneAndDaysCutoff(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	now := time.Now()
	tenDaysAgo := now.Add(-10 * 24 * time.Hour).Format(time.RFC3339)
	oneHourAgo := now.Add(-1 * time.Hour).Format(time.RFC3339)
	twoHoursLater := now.Add(2 * time.Hour).Format(time.RFC3339)

	// Daemon is NOT running; expired rules still have Enabled=true on disk.
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = []Rule{
			{
				ID:              "r-recent-expired-repeat",
				Enabled:         true,
				Once:            false,
				Source:          "ci",
				TriggeredCount:  3,
				LastTriggeredAt: tenDaysAgo, // Last triggered 10 days ago,
				ExpiresAt:       oneHourAgo, // but only expired 1 hour ago!
				UpdatedAt:       tenDaysAgo,
				CreatedAt:       tenDaysAgo,
			},
			{
				ID:              "r-old-expired-offline",
				Enabled:         true,
				Once:            false,
				Source:          "ci",
				TriggeredCount:  1,
				LastTriggeredAt: tenDaysAgo,
				ExpiresAt:       tenDaysAgo,
				UpdatedAt:       tenDaysAgo,
				CreatedAt:       tenDaysAgo,
			},
			{
				ID:        "r-active-future",
				Enabled:   true,
				Once:      false,
				Source:    "ci",
				ExpiresAt: twoHoursLater,
				UpdatedAt: tenDaysAgo,
				CreatedAt: tenDaysAgo,
			},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed offline rules: %v", err)
	}

	// 1. `wake prune --days 7` must prune r-old-expired-offline, NOT r-recent-expired-repeat, and keep r-active-future.
	if err := cmdPrune([]string{"--home", home, "--days", "7"}); err != nil {
		t.Fatalf("cmdPrune --days 7: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules after --days 7: %v", err)
	}
	if len(rf.Rules) != 2 {
		t.Fatalf("expected 2 rules after --days 7, got %d: %+v", len(rf.Rules), rf.Rules)
	}
	ids := map[string]bool{}
	for _, r := range rf.Rules {
		ids[r.ID] = true
	}
	if !ids["r-recent-expired-repeat"] || !ids["r-active-future"] {
		t.Fatalf("unexpected remaining rules after --days 7: %+v", ids)
	}

	// 2. Default `wake prune` (--days 0) without daemon running must reclaim offline expired rule r-recent-expired-repeat.
	if err := cmdPrune([]string{"--home", home}); err != nil {
		t.Fatalf("cmdPrune default offline: %v", err)
	}
	rf, err = store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules after default prune: %v", err)
	}
	if len(rf.Rules) != 1 || rf.Rules[0].ID != "r-active-future" {
		t.Fatalf("expected only r-active-future remaining, got %+v", rf.Rules)
	}
}

func TestRuleTTLOnceCompletedStaysTriggeredAfterExpiry(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	past := time.Now().Add(-10 * time.Minute).Format(time.RFC3339)
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = []Rule{
			{
				ID:              "r-once-done-then-expired",
				Name:            "OneShot Completed",
				Enabled:         false,
				Once:            true,
				Source:          "deploy",
				On:              []string{"release.published"},
				TriggeredCount:  1,
				LastTriggeredAt: past,
				LastStatus:      "ok",
				ExpiresAt:       past,
				TargetMode:      "session",
				SessionID:       "s-1",
				Prompt:          "done",
			},
			{
				ID:         "r-once-expired-never-fired",
				Name:       "OneShot Expired",
				Enabled:    false,
				Once:       true,
				Source:     "deploy",
				On:         []string{"release.published"},
				LastStatus: "expired",
				ExpiresAt:  past,
				TargetMode: "session",
				SessionID:  "s-1",
				Prompt:     "expired",
			},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed rules: %v", err)
	}

	// 1. `wake list --all` must render [TRIGGERED] for completed one-shot rule even after expiry.
	oldStdout := os.Stdout
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = wPipe
	listErr := cmdList([]string{"--home", home, "--all"})
	_ = wPipe.Close()
	os.Stdout = oldStdout
	outBytes, _ := io.ReadAll(rPipe)
	_ = rPipe.Close()
	if listErr != nil {
		t.Fatalf("cmdList --all: %v", listErr)
	}
	listOut := string(outBytes)
	if !strings.Contains(listOut, "[TRIGGERED] r-once-done-then-expired") {
		t.Fatalf("expected [TRIGGERED] for completed once-rule after expiry, got:\n%s", listOut)
	}
	if !strings.Contains(listOut, "[EXPIRED] r-once-expired-never-fired") {
		t.Fatalf("expected [EXPIRED] for expired rule, got:\n%s", listOut)
	}

	// 2. EventBus.DryRun must also report "one-shot rule already completed" rather than "rule expired".
	bus := NewEventBus(store, newMockDispatcher(), nil)
	resp := bus.DryRun(EventEnvelope{Source: "deploy", EventType: "release.published"})
	reasons := map[string]string{}
	for _, s := range resp.Skipped {
		reasons[s.RuleID] = s.Reason
	}
	if reasons["r-once-done-then-expired"] != "one-shot rule already completed" {
		t.Fatalf("expected completed one-shot reason, got %q", reasons["r-once-done-then-expired"])
	}
	if !strings.Contains(reasons["r-once-expired-never-fired"], "expired") {
		t.Fatalf("expected expired reason, got %q", reasons["r-once-expired-never-fired"])
	}
}

type hookDispatcher struct {
	mu      sync.Mutex
	onCall  func(rule Rule)
	called  int
}

func (h *hookDispatcher) Dispatch(_ context.Context, rule Rule, _ string, _ []string) (DispatchResult, error) {
	h.mu.Lock()
	h.called++
	fn := h.onCall
	h.mu.Unlock()
	if fn != nil {
		fn(rule)
	}
	return DispatchResult{Output: "ok"}, nil
}

func (h *hookDispatcher) Describe() string { return "hook-dispatcher" }

func TestRuleTTLInFlightDispatchPreservesExpiredStatus(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	future := time.Now().Add(time.Hour).Format(time.RFC3339)
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = []Rule{
			{
				ID:         "r-inflight-bus",
				Enabled:    true,
				Once:       false,
				Source:     "ci",
				On:         []string{"job.done"},
				Debounce:   "0s",
				Cooldown:   "0s",
				ExpiresAt:  future,
				TargetMode: "session",
				SessionID:  "s-1",
				Prompt:     "bus {{event.type}}",
			},
			{
				ID:         "r-inflight-fs",
				Enabled:    true,
				Once:       false,
				Source:     "fs",
				Path:       t.TempDir(),
				Debounce:   "0s",
				Cooldown:   "0s",
				ExpiresAt:  future,
				TargetMode: "session",
				SessionID:  "s-1",
				Prompt:     "fs {{events}}",
			},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed rules: %v", err)
	}

	// While dispatch is in flight, simulate syncRules marking the rule expired.
	disp := &hookDispatcher{
		onCall: func(rule Rule) {
			_, _ = store.UpdateRules(func(rf *RuleFile) error {
				for i := range rf.Rules {
					if rf.Rules[i].ID == rule.ID {
						rf.Rules[i].Enabled = false
						rf.Rules[i].LastStatus = "expired"
					}
				}
				return nil
			})
		},
	}

	// 1. Test EventBus.dispatchBatch preservation.
	bus := NewEventBus(store, disp, nil)
	rf, _ := store.LoadRules()
	bus.SyncRules(rf.Rules)
	res := bus.Ingest(context.Background(), EventEnvelope{Source: "ci", EventType: "job.done"})
	if res.MatchedRules != 1 || res.Results[0].Status != EventStatusDispatched {
		t.Fatalf("expected dispatched result, got %+v", res)
	}

	// 2. Test Daemon.handleTrigger (fs) preservation.
	d := NewDaemon(store, disp, 100*time.Millisecond)
	d.handleTrigger(context.Background(), rf.Rules[1], []string{"[create] a.txt"}, time.Now())

	// Verify both rules preserved LastStatus="expired" and Enabled=false while incrementing TriggeredCount.
	after, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	for _, r := range after.Rules {
		if r.Enabled {
			t.Fatalf("rule %s should remain disabled after in-flight expiration", r.ID)
		}
		if r.LastStatus != "expired" {
			t.Fatalf("rule %s LastStatus = %q, want \"expired\" (must not be overwritten by ok)", r.ID, r.LastStatus)
		}
		if r.TriggeredCount != 1 {
			t.Fatalf("rule %s TriggeredCount = %d, want 1", r.ID, r.TriggeredCount)
		}
	}
}

func TestRuleTTLMalformedExpiresAtWarns(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = []Rule{
			{
				ID:         "r-bad-exp",
				Enabled:    true,
				Source:     "ci",
				On:         []string{"job.done"},
				ExpiresAt:  "not-a-valid-rfc3339",
				TargetMode: "session",
				SessionID:  "s-1",
				Prompt:     "test",
			},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed bad expiry rule: %v", err)
	}

	// ParseExpiresAt must return an explicit error.
	rf, _ := store.LoadRules()
	if _, _, parseErr := rf.Rules[0].ParseExpiresAt(); parseErr == nil {
		t.Fatalf("expected ParseExpiresAt error for malformed timestamp")
	}

	// Capture log output during syncRules and confirm explicit warning (logged once, not spammed).
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	d := NewDaemon(store, newMockDispatcher(), 100*time.Millisecond)
	d.syncRules(context.Background())
	firstCount := strings.Count(logBuf.String(), "malformed expires_at")
	if firstCount != 1 {
		t.Fatalf("expected 1 malformed expires_at warning, got %d (log=%q)", firstCount, logBuf.String())
	}
	// Second sync with unchanged malformed value must not spam duplicate warnings.
	d.syncRules(context.Background())
	if secondCount := strings.Count(logBuf.String(), "malformed expires_at"); secondCount != 1 {
		t.Fatalf("expected warning not to spam on unchanged value, got %d", secondCount)
	}
}

func TestRuleTTLWebhookExpiredReturns404(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	t.Setenv("TEST_WH_TTL_TOKEN", "ttl-secret-token-123")

	_, _, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wh-ttl",
		"--source", "app",
		"--on", "deploy.done",
		"--repeat",
		"--cooldown", "0s",
		"--dedupe-window", "0s",
		"--expires-in", "600ms",
		"--webhook",
		"--webhook-token-env", "TEST_WH_TTL_TOKEN",
		"--session", "s-wh-ttl",
		"--prompt", "wh {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-wh-ttl: %v", err)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	body := []byte(`{"event_type":"deploy.done","title":"release-v1"}`)

	// OPTIONS must return 405 Method Not Allowed (CORS/PNA removed from core).
	optReq, _ := http.NewRequest(http.MethodOptions, "http://"+whAddr+"/v1/webhooks/r-wh-ttl", nil)
	optResp, err := client.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS request failed: %v", err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for OPTIONS on core webhook, got %d", optResp.StatusCode)
	}

	// POST before expiry succeeds with 200 and dispatches.
	postReq, _ := http.NewRequest(http.MethodPost, "http://"+whAddr+"/v1/webhooks/r-wh-ttl", bytes.NewReader(body))
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("Authorization", "Bearer ttl-secret-token-123")
	postResp, err := client.Do(postReq)
	if err != nil {
		t.Fatalf("POST before expiry failed: %v", err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 before expiry, got %d", postResp.StatusCode)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected 1 dispatch before expiry, got %d", calls)
	}

	// After TTL elapses, POST must return 404 and not dispatch.
	time.Sleep(750 * time.Millisecond)
	expReq, _ := http.NewRequest(http.MethodPost, "http://"+whAddr+"/v1/webhooks/r-wh-ttl", bytes.NewReader(body))
	expReq.Header.Set("Content-Type", "application/json")
	expReq.Header.Set("Authorization", "Bearer ttl-secret-token-123")
	expResp, err := client.Do(expReq)
	if err != nil {
		t.Fatalf("POST after expiry failed: %v", err)
	}
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for expired webhook rule, got %d", expResp.StatusCode)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected no dispatch after expiry, got %d", calls)
	}
}

func TestEmitDryRunZeroSideEffectsAndAllBranches(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// 0. Active fs rule (must NEVER match `wake emit --source fs --dry-run`).
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-fs-ignore",
		"--path", watchDir,
		"--repeat",
		"--session", "s-dry",
		"--prompt", "fs {{events}}",
	}); err != nil {
		t.Fatalf("add r-fs-ignore: %v", err)
	}

	// 1. Matching once-rule (verifies dry-run does NOT consume --once or dedupe cache).
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-match",
		"--name", "Pipeline Watcher",
		"--source", "ci",
		"--on", "build.done",
		"--filter", "pipeline=42",
		"--once",
		"--dedupe-window", "60s",
		"--session", "s-dry",
		"--prompt", "Done: {{event.title}} ({{event.meta.status}})",
	}); err != nil {
		t.Fatalf("add r-match: %v", err)
	}

	// 2. Non-matching event_type rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wrong-type",
		"--source", "ci",
		"--on", "build.failed",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "failed",
	}); err != nil {
		t.Fatalf("add r-wrong-type: %v", err)
	}

	// 3. Non-matching filter rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wrong-filter",
		"--source", "ci",
		"--on", "build.done",
		"--filter", "pipeline=999",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "other pipeline",
	}); err != nil {
		t.Fatalf("add r-wrong-filter: %v", err)
	}

	// 4. Disabled same-source rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-disabled",
		"--source", "ci",
		"--on", "build.done",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "disabled",
	}); err != nil {
		t.Fatalf("add r-disabled: %v", err)
	}
	if err := cmdSetEnabled([]string{"--home", home, "r-disabled"}, false); err != nil {
		t.Fatalf("disable r-disabled: %v", err)
	}

	// 5. Debounced repeat rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-debounced",
		"--source", "ci",
		"--on", "build.done",
		"--filter", "pipeline=42",
		"--repeat",
		"--debounce", "500ms",
		"--session", "s-dry",
		"--prompt", "debounced {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-debounced: %v", err)
	}

	// 6. Repeat rule with cooldown and dedupe for testing deduped + cooldown_deferred states.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-cd-dedupe",
		"--source", "deploy",
		"--on", "release.started",
		"--repeat",
		"--cooldown", "30s",
		"--dedupe-window", "60s",
		"--session", "s-dry",
		"--prompt", "deploy {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-cd-dedupe: %v", err)
	}

	// 7. Expired same-source rule (already past expiry).
	past := time.Now().Add(-5 * time.Minute).Format(time.RFC3339)
	if _, err := store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = append(rf.Rules, Rule{
			ID:         "r-expired-ci",
			Enabled:    false,
			Source:     "ci",
			On:         []string{"build.done"},
			ExpiresAt:  past,
			LastStatus: "expired",
			TargetMode: "session",
			SessionID:  "s-dry",
			Prompt:     "expired",
		})
		return nil
	}); err != nil {
		t.Fatalf("append r-expired-ci: %v", err)
	}

	waitForActiveRules(t, addr, token, 6)

	// A. `wake emit --source fs --type x --dry-run` must return 0 matched and 0 skipped (never false-positive fs rules).
	var stdout, stderr bytes.Buffer
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--source", "fs",
		"--type", "file.created",
		"--dry-run",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("fs dry-run failed: %v", err)
	}
	var fsDryResp IngestResponse
	if err := json.Unmarshal(stdout.Bytes(), &fsDryResp); err != nil {
		t.Fatalf("decode fsDryResp: %v", err)
	}
	if !fsDryResp.DryRun || fsDryResp.MatchedRules != 0 || len(fsDryResp.Results) != 0 || len(fsDryResp.Skipped) != 0 {
		t.Fatalf("expected 0 matched and 0 skipped for --source fs --dry-run, got %+v", fsDryResp)
	}

	// B. Dry-run single event via CLI: verify would_dispatch, debounced, and all skipped reasons.
	stdout.Reset()
	stderr.Reset()
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--source", "ci",
		"--type", "build.done",
		"--title", "Nightly Suite",
		"--dedupe-key", "dry-key-1",
		"--meta", "pipeline=42,status=passed",
		"--dry-run",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("cmdEmitWithIO --dry-run failed: %v (stderr=%s)", err, stderr.String())
	}

	var dryResp IngestResponse
	if err := json.Unmarshal(stdout.Bytes(), &dryResp); err != nil {
		t.Fatalf("decode dry-run JSON: %v (out=%s)", err, stdout.String())
	}
	if !dryResp.DryRun || dryResp.MatchedRules != 2 || len(dryResp.Results) != 2 {
		t.Fatalf("expected 2 matched rules (r-debounced + r-match), got %+v", dryResp)
	}
	resByID := map[string]IngestResult{}
	for _, r := range dryResp.Results {
		resByID[r.RuleID] = r
	}
	if resByID["r-match"].Status != EventStatusWouldDispatch || resByID["r-match"].RenderedPrompt != "Done: Nightly Suite (passed)" {
		t.Fatalf("unexpected r-match dry-run result: %+v", resByID["r-match"])
	}
	if resByID["r-debounced"].Status != EventStatusDebounced || resByID["r-debounced"].RetryAfter != "500ms" {
		t.Fatalf("unexpected r-debounced dry-run result: %+v", resByID["r-debounced"])
	}

	skipReasons := map[string]string{}
	for _, s := range dryResp.Skipped {
		skipReasons[s.RuleID] = s.Reason
	}
	if !strings.Contains(skipReasons["r-wrong-type"], "did not match on") {
		t.Fatalf("expected event_type mismatch reason for r-wrong-type, got %q", skipReasons["r-wrong-type"])
	}
	if !strings.Contains(skipReasons["r-wrong-filter"], "pipeline=") {
		t.Fatalf("expected filter mismatch reason for r-wrong-filter, got %q", skipReasons["r-wrong-filter"])
	}
	if !strings.Contains(skipReasons["r-disabled"], "disabled") {
		t.Fatalf("expected disabled reason for r-disabled, got %q", skipReasons["r-disabled"])
	}
	if !strings.Contains(skipReasons["r-expired-ci"], "expired") {
		t.Fatalf("expected expired reason for r-expired-ci, got %q", skipReasons["r-expired-ci"])
	}

	// Zero side effects: no dispatch, no event logs.
	if calls := len(mockCallsSnapshot(disp)); calls != 0 {
		t.Fatalf("dry-run must not dispatch, got %d calls", calls)
	}
	if logs, err := store.ReadEventLogs(10); err != nil || len(logs) != 0 {
		t.Fatalf("dry-run must not append event logs, got len=%d err=%v", len(logs), err)
	}

	// C. Verify deduped and cooldown_deferred dry-run branches on r-cd-dedupe.
	code, raw := postEmitJSON(t, addr, token, []byte(`{"source":"deploy","event_type":"release.started","dedupe_key":"rel-1","title":"v1"}`))
	if code != http.StatusOK {
		t.Fatalf("live deploy emit status=%d body=%s", code, string(raw))
	}
	// Dry-run with same dedupe_key -> deduped.
	stdout.Reset()
	if err := cmdEmitWithIO([]string{
		"--home", home, "--source", "deploy", "--type", "release.started",
		"--dedupe-key", "rel-1", "--dry-run", "--json",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("dry-run deduped failed: %v", err)
	}
	var dedupeDry IngestResponse
	_ = json.Unmarshal(stdout.Bytes(), &dedupeDry)
	if dedupeDry.MatchedRules != 1 || dedupeDry.Results[0].Status != EventStatusDeduped {
		t.Fatalf("expected deduped dry-run status, got %+v", dedupeDry)
	}
	// Dry-run with fresh dedupe_key while in 30s cooldown -> cooldown_deferred.
	stdout.Reset()
	if err := cmdEmitWithIO([]string{
		"--home", home, "--source", "deploy", "--type", "release.started",
		"--dedupe-key", "rel-2", "--dry-run", "--json",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("dry-run cooldown failed: %v", err)
	}
	var cdDry IngestResponse
	_ = json.Unmarshal(stdout.Bytes(), &cdDry)
	if cdDry.MatchedRules != 1 || cdDry.Results[0].Status != EventStatusCooldownDeferred || cdDry.Results[0].RetryAfter == "" {
		t.Fatalf("expected cooldown_deferred dry-run status with retry_after, got %+v", cdDry)
	}

	// D. Real emit with the SAME dedupe_key ("dry-key-1") from step B must still dispatch (proving dry-run did NOT pollute DedupeCache).
	if err := cmdSetEnabled([]string{"--home", home, "r-debounced"}, false); err != nil {
		t.Fatalf("disable r-debounced: %v", err)
	}
	stdout.Reset()
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--source", "ci",
		"--type", "build.done",
		"--title", "Nightly Suite",
		"--dedupe-key", "dry-key-1",
		"--meta", "pipeline=42,status=passed",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("real emit after dry-run failed: %v", err)
	}
	var realResp IngestResponse
	_ = json.Unmarshal(stdout.Bytes(), &realResp)
	if realResp.MatchedRules != 1 || realResp.Results[0].Status != EventStatusDispatched {
		t.Fatalf("expected real emit to dispatch after dry-run, got %+v", realResp)
	}

	// E. Also verify --stdin --dry-run works without dispatching.
	callsBeforeStdin := len(mockCallsSnapshot(disp))
	stdout.Reset()
	stderr.Reset()
	ndjson := "{\"source\":\"ci\",\"event_type\":\"build.failed\",\"title\":\"line1\"}\n"
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--stdin",
		"--dry-run",
		"--json",
	}, strings.NewReader(ndjson), &stdout, &stderr); err != nil {
		t.Fatalf("stdin dry-run failed: %v (stderr=%s)", err, stderr.String())
	}
	var stdinResp IngestResponse
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &stdinResp); err != nil {
		t.Fatalf("decode stdin dry-run JSON: %v", err)
	}
	if !stdinResp.DryRun || stdinResp.MatchedRules != 1 || stdinResp.Results[0].RuleID != "r-wrong-type" || stdinResp.Results[0].Status != EventStatusWouldDispatch {
		t.Fatalf("unexpected stdin dry-run response: %+v", stdinResp)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != callsBeforeStdin {
		t.Fatalf("stdin dry-run must not dispatch, got %d calls (was %d)", calls, callsBeforeStdin)
	}
}

func TestDryRunInFlightOnceAndStoppedStates(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	disp := &hookDispatcher{
		onCall: func(_ Rule) {
			close(started)
			<-release
		},
	}

	bus := NewEventBus(nil, disp, nil)
	bus.SyncRules([]Rule{
		{
			ID:         "r-once-flight",
			Enabled:    true,
			Once:       true,
			Source:     "ci",
			On:         []string{"job.done"},
			Debounce:   "0s",
			Cooldown:   "0s",
			TargetMode: "session",
			SessionID:  "s-1",
			Prompt:     "flight {{event.type}}",
		},
	})

	doneCh := make(chan IngestResponse, 1)
	go func() {
		doneCh <- bus.Ingest(context.Background(), EventEnvelope{Source: "ci", EventType: "job.done"})
	}()

	<-started

	// 1. While --once dispatch is in flight, DryRun must report deduped with in-flight reason.
	inFlightDry := bus.DryRun(EventEnvelope{Source: "ci", EventType: "job.done"})
	if inFlightDry.MatchedRules != 1 || inFlightDry.Results[0].Status != EventStatusDeduped || !strings.Contains(inFlightDry.Results[0].Reason, "in flight") {
		t.Fatalf("expected deduped in-flight dry-run result, got %+v", inFlightDry)
	}

	close(release)
	<-doneCh

	// 2. After --once completes (without store, state has onceCompleted=true), DryRun skips as completed.
	completedDry := bus.DryRun(EventEnvelope{Source: "ci", EventType: "job.done"})
	if completedDry.MatchedRules != 0 || len(completedDry.Skipped) != 1 || completedDry.Skipped[0].Reason != "one-shot rule already completed" {
		t.Fatalf("expected skipped one-shot completed, got %+v", completedDry)
	}

	// 3. When st.stopped is true (without onceCompleted), DryRun skips as stopped.
	bus.mu.Lock()
	st := bus.states["r-once-flight"]
	st.mu.Lock()
	st.onceCompleted = false
	st.stopped = true
	st.mu.Unlock()
	bus.mu.Unlock()
	stoppedStateDry := bus.DryRun(EventEnvelope{Source: "ci", EventType: "job.done"})
	if stoppedStateDry.MatchedRules != 0 || len(stoppedStateDry.Skipped) != 1 || !strings.Contains(stoppedStateDry.Skipped[0].Reason, "stopped") {
		t.Fatalf("expected skipped stopped state, got %+v", stoppedStateDry)
	}

	// 4. When bus.stopped is true (after Shutdown), DryRun returns empty results.
	bus.Shutdown()
	busStoppedDry := bus.DryRun(EventEnvelope{Source: "ci", EventType: "job.done"})
	if !busStoppedDry.DryRun || busStoppedDry.MatchedRules != 0 || len(busStoppedDry.Results) != 0 {
		t.Fatalf("expected empty result after bus.Shutdown(), got %+v", busStoppedDry)
	}
}
