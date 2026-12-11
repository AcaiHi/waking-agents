package main

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

func BenchmarkMatchRuleEvent(b *testing.B) {
	root := filepath.Join(b.TempDir(), "workspace")
	rule := Rule{
		ID:      "bench-rule",
		Enabled: true,
		Path:    root,
		IsFile:  false,
		Events:  []string{"create", "write", "rename"},
		Globs:   []string{"*.pdf", "report_*.json", "metrics_*.csv"},
		Ignores: defaultIgnorePatterns,
	}
	events := []fsnotify.Event{
		{Name: filepath.Join(root, "inbox", "paper_2026.pdf"), Op: fsnotify.Create | fsnotify.Write},
		{Name: filepath.Join(root, ".git", "objects", "pack", "tmp.pdf"), Op: fsnotify.Create},
		{Name: filepath.Join(root, "inbox", "~draft.pdf"), Op: fsnotify.Write},
		{Name: filepath.Join(root, "outputs", "report_042.json"), Op: fsnotify.Write},
		{Name: filepath.Join(root, "notes", "readme.md"), Op: fsnotify.Write},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev := events[i%len(events)]
		_, _ = matchRuleEvent(rule, ev)
	}
}

func BenchmarkRenderPrompt(b *testing.B) {
	rule := Rule{
		ID:     "w-bench",
		Name:   "Experiment Output Monitor",
		Path:   "/workspace/outputs",
		Prompt: "Rule {{rule_name}} ({{rule_id}}) detected {{count}} file(s) under {{path}} at {{time}}:\n{{events}}",
	}
	changes := make([]string, 20)
	for i := range changes {
		changes[i] = fmt.Sprintf("[write] /workspace/outputs/batch_%02d/metrics_%03d.csv", i/5, i)
	}
	at := time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = renderPrompt(rule, changes, at)
	}
}

func BenchmarkStoreLoadRules100(b *testing.B) {
	store, err := NewStore(b.TempDir())
	if err != nil {
		b.Fatalf("NewStore: %v", err)
	}
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		for i := 0; i < 100; i++ {
			rf.Rules = append(rf.Rules, Rule{
				ID:         fmt.Sprintf("w-%03d", i),
				Name:       fmt.Sprintf("Rule %d", i),
				Enabled:    i%2 == 0,
				Path:       fmt.Sprintf("/workspace/dir-%03d", i),
				Events:     []string{"create", "write", "rename"},
				Globs:      []string{"*.json", "*.csv"},
				Ignores:    defaultIgnorePatterns,
				Debounce:   "1s",
				Cooldown:   "3s",
				Once:       true,
				TargetMode: "session",
				SessionID:  fmt.Sprintf("sess-%03d", i),
				AsUser:     true,
				Prompt:     "Detected changes:\n{{events}}",
				CreatedAt:  "2026-12-11T15:00:00+08:00",
				UpdatedAt:  "2026-12-11T15:00:00+08:00",
			})
		}
		return nil
	})
	if err != nil {
		b.Fatalf("seed 100 rules: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.LoadRules(); err != nil {
			b.Fatalf("LoadRules: %v", err)
		}
	}
}
