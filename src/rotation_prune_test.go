package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestEventsLockDecoupledFromRulesLock(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Verify EventsLockPath is distinct from Rules LockPath.
	if store.EventsLockPath() == store.LockPath() {
		t.Fatalf("events lock must be distinct from rules lock, both are %s", store.LockPath())
	}

	// Hold a fresh rules.lock and confirm AppendEventLog does NOT block on it.
	if err := os.WriteFile(store.LockPath(), []byte("locked\n"), 0o644); err != nil {
		t.Fatalf("hold rules.lock: %v", err)
	}
	defer func() { _ = os.Remove(store.LockPath()) }()

	start := time.Now()
	err = store.AppendEventLog(EventRecord{
		Time:       time.Now().Format(time.RFC3339),
		RuleID:     "r-concurrent",
		TargetMode: "session",
		SessionID:  "s-1",
		Changes:    []string{"[create] a.txt"},
		Status:     "ok",
	})
	if err != nil {
		t.Fatalf("AppendEventLog failed while rules.lock held: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("AppendEventLog took too long (%v); likely contended on rules.lock", elapsed)
	}
}

func TestEventLogAutoRotationAt5MB(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Build a ~6.4 MB events.jsonl file with 1,600 valid JSONL records (~4 KB each).
	const seedCount = 1600
	payload := strings.Repeat("x", 4000)
	f, err := os.Create(store.EventsLogPath())
	if err != nil {
		t.Fatalf("create seed events.jsonl: %v", err)
	}
	bw := bufio.NewWriter(f)
	for i := 0; i < seedCount; i++ {
		rec := EventRecord{
			Time:       time.Now().Format(time.RFC3339),
			RuleID:     fmt.Sprintf("r-%04d", i),
			TargetMode: "session",
			SessionID:  "s-rot",
			Changes:    []string{fmt.Sprintf("[write] /tmp/f-%04d.log", i)},
			Status:     "ok",
			Output:     payload,
		}
		b, _ := json.Marshal(rec)
		_, _ = bw.Write(b)
		_ = bw.WriteByte('\n')
	}
	if err := bw.Flush(); err != nil {
		t.Fatalf("flush seed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close seed: %v", err)
	}

	beforeInfo, err := os.Stat(store.EventsLogPath())
	if err != nil {
		t.Fatalf("stat before rotation: %v", err)
	}
	if beforeInfo.Size() <= maxEventLogBytes {
		t.Fatalf("seed file too small: %d bytes (need > %d)", beforeInfo.Size(), maxEventLogBytes)
	}

	// Appending one more record must trigger atomic rotation retaining latest retainEventLogLines (1000).
	if err := store.AppendEventLog(EventRecord{
		Time:       time.Now().Format(time.RFC3339),
		RuleID:     "r-latest",
		TargetMode: "session",
		SessionID:  "s-rot",
		Changes:    []string{"[create] /tmp/newest.log"},
		Status:     "ok",
		Output:     "fresh",
	}); err != nil {
		t.Fatalf("AppendEventLog triggering rotation: %v", err)
	}

	afterInfo, err := os.Stat(store.EventsLogPath())
	if err != nil {
		t.Fatalf("stat after rotation: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected file size to shrink after rotation: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	// Verify every line is valid JSONL, count == retainEventLogLines, and newest record is preserved.
	recs, err := store.ReadEventLogs(0)
	if err != nil {
		t.Fatalf("ReadEventLogs after rotation: %v", err)
	}
	if len(recs) != retainEventLogLines {
		t.Fatalf("expected %d records after rotation, got %d", retainEventLogLines, len(recs))
	}
	if recs[len(recs)-1].RuleID != "r-latest" {
		t.Fatalf("newest record lost after rotation: last=%q", recs[len(recs)-1].RuleID)
	}
	wantFirst := fmt.Sprintf("r-%04d", seedCount+1-retainEventLogLines)
	if recs[0].RuleID != wantFirst {
		t.Fatalf("expected oldest retained record %q, got %q", wantFirst, recs[0].RuleID)
	}
}

func TestCmdPruneMixedRuleStates(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	oldTime := time.Now().Add(-10 * 24 * time.Hour).Format(time.RFC3339)
	nowTime := time.Now().Format(time.RFC3339)

	_, err = store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = []Rule{
			{ID: "r-active-once", Enabled: true, Once: true, TriggeredCount: 0, UpdatedAt: oldTime},
			{ID: "r-active-repeat", Enabled: true, Once: false, TriggeredCount: 5, UpdatedAt: oldTime},
			{ID: "r-trig-old", Enabled: false, Once: true, TriggeredCount: 1, LastTriggeredAt: oldTime, UpdatedAt: oldTime},
			{ID: "r-trig-recent", Enabled: false, Once: true, TriggeredCount: 1, LastTriggeredAt: nowTime, UpdatedAt: nowTime},
			{ID: "r-disabled-old", Enabled: false, Once: false, TriggeredCount: 0, UpdatedAt: oldTime},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed rules: %v", err)
	}

	// 1. --dry-run must NOT mutate rules.json.
	if err := cmdPrune([]string{"--home", home, "--dry-run"}); err != nil {
		t.Fatalf("cmdPrune --dry-run: %v", err)
	}
	rf, _ := store.LoadRules()
	if len(rf.Rules) != 5 {
		t.Fatalf("--dry-run mutated rules: got %d rules, want 5", len(rf.Rules))
	}

	// 2. --days 7 prunes only r-trig-old.
	if err := cmdPrune([]string{"--home", home, "--days", "7"}); err != nil {
		t.Fatalf("cmdPrune --days 7: %v", err)
	}
	rf, _ = store.LoadRules()
	if len(rf.Rules) != 4 {
		t.Fatalf("after --days 7 expected 4 rules, got %d: %+v", len(rf.Rules), rf.Rules)
	}
	for _, r := range rf.Rules {
		if r.ID == "r-trig-old" {
			t.Fatalf("r-trig-old should have been pruned")
		}
	}

	// 3. Default prune (--days 0) prunes remaining TRIGGERED rule (r-trig-recent), keeping DISABLED and ACTIVE.
	if err := cmdPrune([]string{"--home", home, "--json"}); err != nil {
		t.Fatalf("cmdPrune default: %v", err)
	}
	rf, _ = store.LoadRules()
	if len(rf.Rules) != 3 {
		t.Fatalf("after default prune expected 3 rules, got %d", len(rf.Rules))
	}

	// 4. --include-disabled prunes r-disabled-old while strictly preserving both ACTIVE rules.
	if err := cmdPrune([]string{"--home", home, "--include-disabled"}); err != nil {
		t.Fatalf("cmdPrune --include-disabled: %v", err)
	}
	rf, _ = store.LoadRules()
	if len(rf.Rules) != 2 {
		t.Fatalf("after --include-disabled expected 2 active rules, got %d: %+v", len(rf.Rules), rf.Rules)
	}
	if rf.Rules[0].ID != "r-active-once" || rf.Rules[1].ID != "r-active-repeat" {
		t.Fatalf("active rules altered unexpectedly: %+v", rf.Rules)
	}

	// 5. Negative --days must return an error.
	if err := cmdPrune([]string{"--home", home, "--days", "-1"}); err == nil {
		t.Fatalf("expected error for negative --days")
	}
}
