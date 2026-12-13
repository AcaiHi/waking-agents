package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"wake-connectors/internal/proto"
)

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func startGitHubEventReader(r io.Reader) (<-chan proto.EventEnvelope, <-chan error) {
	events := make(chan proto.EventEnvelope, 64)
	done := make(chan error, 1)
	go func() {
		defer close(events)
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var ev proto.EventEnvelope
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				done <- err
				return
			}
			events <- ev
		}
		done <- scanner.Err()
	}()
	return events, done
}

func collectEventsUntil(t *testing.T, ch <-chan proto.EventEnvelope, count int, timeout time.Duration) []proto.EventEnvelope {
	t.Helper()
	out := make([]proto.EventEnvelope, 0, count)
	deadline := time.After(timeout)
	for len(out) < count {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("event channel closed early after %d/%d events: %+v", len(out), count, out)
			}
			out = append(out, ev)
		case <-deadline:
			t.Fatalf("timed out waiting for %d events, got %d: %+v", count, len(out), out)
		}
	}
	return out
}

func assertNoGitHubEvents(t *testing.T, ch <-chan proto.EventEnvelope, wait time.Duration) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("expected no event, got %+v", ev)
		}
	case <-time.After(wait):
	}
}

func TestGitHubConnectorLifecycleEventsETagAuthAndStdinEOF(t *testing.T) {
	var step atomic.Int32
	var mu sync.Mutex
	seenAuth := map[string]string{}
	seenIfNoneMatch := map[string][]string{}
	notModifiedCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenAuth[r.URL.Path] = r.Header.Get("Authorization")
		inm := r.Header.Get("If-None-Match")
		if inm != "" {
			seenIfNoneMatch[r.URL.Path] = append(seenIfNoneMatch[r.URL.Path], inm)
		}
		mu.Unlock()

		curStep := step.Load()

		// Step 1 tests ETag / 304 Not Modified across all endpoints.
		if curStep == 1 && inm != "" {
			mu.Lock()
			notModifiedCount++
			mu.Unlock()
			w.WriteHeader(http.StatusNotModified)
			return
		}

		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/repos/AcaiHi/waking-agents/pulls":
			w.Header().Set("ETag", `"etag-pulls-v1"`)
			switch curStep {
			case 0, 1:
				// Historical baseline PR #1 (must NOT be emitted when emit_initial=false).
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         1001,
						"number":     1,
						"state":      "open",
						"title":      "Historical baseline PR",
						"html_url":   "https://github.com/AcaiHi/waking-agents/pull/1",
						"created_at": "2026-12-12T10:00:00Z",
						"updated_at": "2026-12-12T10:00:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			case 2:
				// New PR #2 opened (plus bot PR #99 which must be ignored by default).
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         1099,
						"number":     99,
						"state":      "open",
						"title":      "Bot dependency bump",
						"html_url":   "https://github.com/AcaiHi/waking-agents/pull/99",
						"created_at": "2026-12-13T10:01:00Z",
						"updated_at": "2026-12-13T10:01:00Z",
						"user":       map[string]any{"login": "dependabot[bot]", "type": "Bot"},
					},
					{
						"id":         1002,
						"number":     2,
						"state":      "open",
						"title":      "Add connector supervisor",
						"html_url":   "https://github.com/AcaiHi/waking-agents/pull/2",
						"created_at": "2026-12-13T10:02:00Z",
						"updated_at": "2026-12-13T10:02:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			case 3:
				// Review requested on PR #2.
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         1002,
						"number":     2,
						"state":      "open",
						"title":      "Add connector supervisor",
						"html_url":   "https://github.com/AcaiHi/waking-agents/pull/2",
						"created_at": "2026-12-13T10:02:00Z",
						"updated_at": "2026-12-13T10:03:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
						"requested_reviewers": []map[string]any{
							{"login": "reviewer", "type": "User"},
						},
					},
				})
			default:
				// PR #2 merged.
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         1002,
						"number":     2,
						"state":      "closed",
						"merged":     true,
						"merged_at":  "2026-12-13T10:04:00Z",
						"title":      "Add connector supervisor",
						"html_url":   "https://github.com/AcaiHi/waking-agents/pull/2",
						"created_at": "2026-12-13T10:02:00Z",
						"updated_at": "2026-12-13T10:04:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			}

		case "/repos/AcaiHi/waking-agents/issues":
			w.Header().Set("ETag", `"etag-issues-v1"`)
			switch {
			case curStep <= 1:
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         2001,
						"number":     10,
						"state":      "open",
						"title":      "Historical issue",
						"html_url":   "https://github.com/AcaiHi/waking-agents/issues/10",
						"created_at": "2026-12-12T09:00:00Z",
						"updated_at": "2026-12-12T09:00:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			case curStep == 2:
				// New issue #13 opened + a PR entry with pull_request field (must be skipped).
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":           1002,
						"number":       2,
						"state":        "open",
						"title":        "PR disguised as issue",
						"pull_request": map[string]any{"url": "https://api.github.com/repos/AcaiHi/waking-agents/pulls/2"},
						"user":         map[string]any{"login": "contributor", "type": "User"},
					},
					{
						"id":         2013,
						"number":     13,
						"state":      "open",
						"title":      "Connector framework feature",
						"html_url":   "https://github.com/AcaiHi/waking-agents/issues/13",
						"created_at": "2026-12-13T10:02:00Z",
						"updated_at": "2026-12-13T10:02:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			default:
				_ = json.NewEncoder(w).Encode([]map[string]any{})
			}

		case "/repos/AcaiHi/waking-agents/issues/comments":
			w.Header().Set("ETag", `"etag-comments-v1"`)
			switch {
			case curStep <= 2:
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         3001,
						"body":       "Historical comment",
						"html_url":   "https://github.com/AcaiHi/waking-agents/issues/10#issuecomment-3001",
						"issue_url":  "https://api.github.com/repos/AcaiHi/waking-agents/issues/10",
						"created_at": "2026-12-12T09:30:00Z",
						"updated_at": "2026-12-12T09:30:00Z",
						"user":       map[string]any{"login": "contributor", "type": "User"},
					},
				})
			case curStep == 3:
				// New issue comment + bot comment (bot comment ignored by default).
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"id":         3099,
						"body":       "Bot automated summary",
						"html_url":   "https://github.com/AcaiHi/waking-agents/issues/13#issuecomment-3099",
						"issue_url":  "https://api.github.com/repos/AcaiHi/waking-agents/issues/13",
						"created_at": "2026-12-13T10:03:00Z",
						"updated_at": "2026-12-13T10:03:00Z",
						"user":       map[string]any{"login": "github-actions[bot]", "type": "User"},
					},
					{
						"id":         3002,
						"body":       "Looks good to test",
						"html_url":   "https://github.com/AcaiHi/waking-agents/issues/13#issuecomment-3002",
						"issue_url":  "https://api.github.com/repos/AcaiHi/waking-agents/issues/13",
						"created_at": "2026-12-13T10:03:10Z",
						"updated_at": "2026-12-13T10:03:10Z",
						"user":       map[string]any{"login": "reviewer", "type": "User"},
					},
				})
			default:
				_ = json.NewEncoder(w).Encode([]map[string]any{})
			}

		case "/repos/AcaiHi/waking-agents/commits/HEAD/check-runs":
			w.Header().Set("ETag", `"etag-checks-v1"`)
			switch {
			case curStep <= 3:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 1,
					"check_runs": []map[string]any{
						{
							"id":           4001,
							"name":         "Test (ubuntu-latest)",
							"head_sha":     "abc123",
							"status":       "completed",
							"conclusion":   "success",
							"html_url":     "https://github.com/AcaiHi/waking-agents/runs/4001",
							"started_at":   "2026-12-12T08:00:00Z",
							"completed_at": "2026-12-12T08:02:00Z",
						},
					},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"total_count": 1,
					"check_runs": []map[string]any{
						{
							"id":           4002,
							"name":         "Test (windows-latest)",
							"head_sha":     "def456",
							"status":       "completed",
							"conclusion":   "failure",
							"html_url":     "https://github.com/AcaiHi/waking-agents/runs/4002",
							"started_at":   "2026-12-13T10:04:00Z",
							"completed_at": "2026-12-13T10:05:00Z",
							"app":          map[string]any{"slug": "github-actions", "name": "GitHub Actions"},
						},
					},
				})
			}

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderr safeBuffer
	eventsCh, scanErrCh := startGitHubEventReader(stdoutR)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErrCh := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderr)
		_ = stdoutW.Close()
		runErrCh <- err
	}()

	cfgLine, _ := json.Marshal(proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-gh-main",
		Source:          "github",
		Filter: map[string]string{
			"repo": "AcaiHi/waking-agents",
		},
		Config: map[string]any{
			"api_base":      srv.URL,
			"poll_interval": "35ms",
			"emit_initial":  false,
		},
		SecretEnv: "GITHUB_TOKEN",
		Secret:    "synthetic-gh-secret-token",
	})
	if _, err := stdinW.Write(append(cfgLine, '\n')); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// Step 0 (baseline) -> Step 1 (304 Not Modified): must emit 0 events.
	time.Sleep(80 * time.Millisecond)
	step.Store(1)
	assertNoGitHubEvents(t, eventsCh, 110*time.Millisecond)

	mu.Lock()
	if notModifiedCount < 4 {
		mu.Unlock()
		t.Fatalf("expected >=4 304 Not Modified responses with If-None-Match, got %d", notModifiedCount)
	}
	for ep, auth := range seenAuth {
		if auth != "Bearer synthetic-gh-secret-token" {
			mu.Unlock()
			t.Fatalf("endpoint %s auth = %q, want Bearer synthetic-gh-secret-token", ep, auth)
		}
	}
	if len(seenIfNoneMatch["/repos/AcaiHi/waking-agents/pulls"]) == 0 {
		mu.Unlock()
		t.Fatalf("expected If-None-Match header on pulls endpoint")
	}
	mu.Unlock()

	// Step 2: pr.opened (#2) + issue.opened (#13), ignoring bot PR #99 and disguised PR in /issues.
	step.Store(2)
	s2 := collectEventsUntil(t, eventsCh, 2, 2*time.Second)
	gotStep2 := map[string]proto.EventEnvelope{}
	for _, ev := range s2 {
		gotStep2[ev.EventType] = ev
	}
	if _, ok := gotStep2["pr.opened"]; !ok {
		t.Fatalf("missing pr.opened in step 2: %+v", s2)
	}
	if _, ok := gotStep2["issue.opened"]; !ok {
		t.Fatalf("missing issue.opened in step 2: %+v", s2)
	}

	// Step 3: pr.review_requested (#2) + issue_comment.created (#3002), ignoring bot comment #3099.
	step.Store(3)
	s3 := collectEventsUntil(t, eventsCh, 2, 2*time.Second)
	gotStep3 := map[string]proto.EventEnvelope{}
	for _, ev := range s3 {
		gotStep3[ev.EventType] = ev
	}
	if _, ok := gotStep3["pr.review_requested"]; !ok {
		t.Fatalf("missing pr.review_requested in step 3: %+v", s3)
	}
	if cm, ok := gotStep3["issue_comment.created"]; !ok || cm.Actor != "reviewer" {
		t.Fatalf("missing or wrong issue_comment.created in step 3: %+v", s3)
	}

	// Step 4: pr.merged (#2) + check_run.failed (#4002).
	step.Store(4)
	s4 := collectEventsUntil(t, eventsCh, 2, 2*time.Second)
	gotStep4 := map[string]proto.EventEnvelope{}
	for _, ev := range s4 {
		gotStep4[ev.EventType] = ev
	}
	if _, ok := gotStep4["pr.merged"]; !ok {
		t.Fatalf("missing pr.merged in step 4: %+v", s4)
	}
	if _, ok := gotStep4["check_run.failed"]; !ok {
		t.Fatalf("missing check_run.failed in step 4: %+v", s4)
	}

	// Verify deterministic non-empty dedupe_keys across all emitted events.
	all := append(append(s2, s3...), s4...)
	seenKeys := map[string]bool{}
	for _, ev := range all {
		if ev.Source != "github" {
			t.Fatalf("unexpected source %q", ev.Source)
		}
		if ev.DedupeKey == "" {
			t.Fatalf("empty dedupe_key on %+v", ev)
		}
		if seenKeys[ev.DedupeKey] {
			t.Fatalf("duplicate dedupe_key %q across distinct events", ev.DedupeKey)
		}
		seenKeys[ev.DedupeKey] = true
	}

	// Close stdin -> clean exit.
	if err := stdinW.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Run error on stdin EOF: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for GitHub connector exit on stdin EOF")
	}
	if err := <-scanErrCh; err != nil {
		t.Fatalf("stdout scan error: %v", err)
	}
}

func TestGitHubConnectorIncludeBotsAndValidation(t *testing.T) {
	// Invalid repo format must fail immediately.
	if err := Run(context.Background(), strings.NewReader(`{"rule_id":"r1","source":"github","filter":{"repo":"invalid"}}`+"\n"), io.Discard, io.Discard); err == nil {
		t.Fatalf("expected error for invalid filter.repo format")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/AcaiHi/waking-agents/pulls":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id":         9001,
					"number":     5,
					"state":      "open",
					"title":      "Bot PR allowed",
					"html_url":   "https://github.com/AcaiHi/waking-agents/pull/5",
					"created_at": "2026-12-13T11:00:00Z",
					"updated_at": "2026-12-13T11:00:00Z",
					"user":       map[string]any{"login": "dependabot[bot]", "type": "Bot"},
				},
			})
		case "/repos/AcaiHi/waking-agents/issues", "/repos/AcaiHi/waking-agents/issues/comments":
			_ = json.NewEncoder(w).Encode([]any{})
		case "/repos/AcaiHi/waking-agents/commits/HEAD/check-runs":
			_ = json.NewEncoder(w).Encode(map[string]any{"total_count": 0, "check_runs": []any{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	eventsCh, scanErrCh := startGitHubEventReader(stdoutR)

	runErrCh := make(chan error, 1)
	go func() {
		err := Run(context.Background(), stdinR, stdoutW, io.Discard)
		_ = stdoutW.Close()
		runErrCh <- err
	}()

	cfgLine, _ := json.Marshal(proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-gh-bots",
		Source:          "github",
		On:              []string{"pr.opened"},
		Filter:          map[string]string{"repo": "AcaiHi/waking-agents"},
		Config: map[string]any{
			"api_base":      srv.URL,
			"poll_interval": "50ms",
			"emit_initial":  true,
			"include_bots":  true,
		},
	})
	_, _ = stdinW.Write(append(cfgLine, '\n'))

	got := collectEventsUntil(t, eventsCh, 1, 2*time.Second)
	if got[0].EventType != "pr.opened" || got[0].Actor != "dependabot[bot]" {
		t.Fatalf("expected bot PR when include_bots=true, got %+v", got[0])
	}
	if got[0].DedupeKey != "github:AcaiHi/waking-agents#5:pr.opened:2026-12-13T11:00:00Z" {
		t.Fatalf("unexpected deterministic dedupe_key: %q", got[0].DedupeKey)
	}

	_ = stdinW.Close()
	if err := <-runErrCh; err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if err := <-scanErrCh; err != nil {
		t.Fatalf("scan error: %v", err)
	}
}
