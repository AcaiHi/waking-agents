package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type emitHTTPResponse struct {
	EventID      string `json:"event_id"`
	MatchedRules int    `json:"matched_rules"`
	Results      []struct {
		RuleID     string `json:"rule_id"`
		Status     string `json:"status"`
		TargetMode string `json:"target_mode"`
		RetryAfter string `json:"retry_after,omitempty"`
		Error      string `json:"error,omitempty"`
	} `json:"results"`
}

func setMockFailErr(m *mockDispatcher, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failErr = err
}

func mockCallsSnapshot(m *mockDispatcher) []recordedDispatch {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedDispatch, len(m.calls))
	copy(out, m.calls)
	return out
}

func startTestDaemon(t *testing.T, home string, disp Dispatcher) (*Store, string, string, context.CancelFunc, <-chan error) {
	t.Helper()
	t.Setenv("WAKE_IPC_ADDR", "127.0.0.1:0")

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	daemon := NewDaemon(store, disp, 50*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	var addr, token string
	for time.Now().Before(deadline) {
		tokenBytes, errTok := os.ReadFile(store.DaemonTokenPath())
		addrBytes, errAddr := os.ReadFile(store.DaemonAddrPath())
		if errTok == nil && errAddr == nil {
			tok := strings.TrimSpace(string(tokenBytes))
			adr := strings.TrimSpace(string(addrBytes))
			if tok != "" && adr != "" && isDaemonHealthy(store) {
				req, _ := http.NewRequest(http.MethodGet, "http://"+adr+"/v1/health", nil)
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := (&http.Client{Timeout: time.Second}).Do(req)
				if err == nil {
					_ = resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						addr = adr
						token = tok
						break
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if addr == "" || token == "" {
		cancel()
		<-done
		t.Fatalf("daemon IPC server did not become ready within timeout")
	}

	return store, addr, token, cancel, done
}

func waitForActiveRules(t *testing.T, addr, token string, minActive int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/health", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err == nil {
			var body struct {
				ActiveRules int `json:"active_rules"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && body.ActiveRules >= minActive {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for active_rules >= %d", minActive)
}

func postEmitJSON(t *testing.T, addr, token string, body []byte) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/emit", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST /v1/emit: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, raw
}

func seedNonFSRule(t *testing.T, store *Store, rule Rule) {
	t.Helper()
	now := time.Now().Format(time.RFC3339)
	if rule.CreatedAt == "" {
		rule.CreatedAt = now
	}
	if rule.UpdatedAt == "" {
		rule.UpdatedAt = now
	}
	if rule.TargetMode == "" {
		rule.TargetMode = "session"
	}
	if rule.TargetMode == "session" && rule.SessionID == "" {
		rule.SessionID = "sess-example"
	}
	if _, err := store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = append(rf.Rules, rule)
		return nil
	}); err != nil {
		t.Fatalf("seed rule %s: %v", rule.ID, err)
	}
}

func TestV1RulesBackwardCompatibility(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Write a pure v1 rules.json without any v2 fields (no source, on, filter, dedupe_window, secret_env, webhook, connector_config).
	v1Payload := map[string]any{
		"version": 1,
		"rules": []map[string]any{
			{
				"id":                "w-v1-compat",
				"name":              "Legacy FS Rule",
				"enabled":           true,
				"path":              watchDir,
				"is_file":           false,
				"recursive":         true,
				"events":            []string{"create", "write"},
				"globs":             []string{"*.json"},
				"ignores":           defaultIgnorePatterns,
				"debounce":          "60ms",
				"cooldown":          "100ms",
				"once":              true,
				"target_mode":       "session",
				"session_id":        "sess-example",
				"as_user":           true,
				"model":             "flash",
				"prompt":            "v1 changed: {{events}}",
				"created_at":        "2026-12-11T10:00:00Z",
				"updated_at":        "2026-12-11T10:00:00Z",
				"triggered_count":   0,
				"last_triggered_at": "",
				"last_status":       "",
				"last_error":        "",
			},
		},
	}
	rawV1, err := json.MarshalIndent(v1Payload, "", "  ")
	if err != nil {
		t.Fatalf("marshal v1: %v", err)
	}
	if err := os.WriteFile(store.RulesPath(), rawV1, 0o644); err != nil {
		t.Fatalf("write v1 rules.json: %v", err)
	}

	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules v1: %v", err)
	}
	if rf.Version != 1 || len(rf.Rules) != 1 {
		t.Fatalf("unexpected v1 load result: version=%d len=%d", rf.Version, len(rf.Rules))
	}
	r := rf.Rules[0]
	if r.EffectiveSource() != "fs" {
		t.Fatalf("expected missing source to default to fs, got %q", r.EffectiveSource())
	}
	if !r.Recursive || r.Model != "flash" || r.SessionID != "sess-example" || len(r.Globs) != 1 || r.Globs[0] != "*.json" {
		t.Fatalf("v1 fields were not preserved: %+v", r)
	}

	// Version 0 should also load cleanly and normalize to >= 1.
	v1Payload["version"] = 0
	rawV0, _ := json.Marshal(v1Payload)
	if err := os.WriteFile(store.RulesPath(), rawV0, 0o644); err != nil {
		t.Fatalf("write v0 rules.json: %v", err)
	}
	rf0, err := store.LoadRules()
	if err != nil || rf0.Version < 1 || len(rf0.Rules) != 1 {
		t.Fatalf("version 0 load failed: %+v (err=%v)", rf0, err)
	}

	// Legacy v2.0.0 rules containing removed connector fields (secret_env, connector_config) must still load cleanly.
	v2LegacyPayload := map[string]any{
		"version": 2,
		"rules": []map[string]any{
			{
				"id":               "r-v2-legacy",
				"enabled":          true,
				"source":           "custom",
				"on":               []string{"build.done"},
				"debounce":         "0s",
				"cooldown":         "3s",
				"dedupe_window":    "60s",
				"once":             false,
				"target_mode":      "session",
				"session_id":       "sess-example",
				"prompt":           "done {{event.title}}",
				"secret_env":       "OLD_TOKEN",
				"connector_config": map[string]any{"poll_interval": "15s"},
			},
		},
	}
	rawV2Legacy, _ := json.Marshal(v2LegacyPayload)
	if err := os.WriteFile(store.RulesPath(), rawV2Legacy, 0o644); err != nil {
		t.Fatalf("write legacy v2 rules.json: %v", err)
	}
	rfV2, err := store.LoadRules()
	if err != nil || rfV2.Version != 2 || len(rfV2.Rules) != 1 || rfV2.Rules[0].EffectiveSource() != "custom" {
		t.Fatalf("legacy v2.0.0 load failed: %+v (err=%v)", rfV2, err)
	}

	// Restore v1 rules.json for daemon test.
	if err := os.WriteFile(store.RulesPath(), rawV1, 0o644); err != nil {
		t.Fatalf("restore v1 rules.json: %v", err)
	}

	// EffectiveSource normalization cases.
	if got := (Rule{}).EffectiveSource(); got != "fs" {
		t.Fatalf("empty EffectiveSource = %q, want fs", got)
	}
	if got := (Rule{Source: "   "}).EffectiveSource(); got != "fs" {
		t.Fatalf("whitespace EffectiveSource = %q, want fs", got)
	}
	if got := (Rule{Source: "  GitHub  "}).EffectiveSource(); got != "github" {
		t.Fatalf("mixed-case EffectiveSource = %q, want github", got)
	}

	// ruleConfigFingerprint must ignore runtime stats and detect v2 config changes.
	base := Rule{
		ID:       "r-fp",
		Enabled:  true,
		Source:   "github",
		On:       []string{"pr.opened"},
		Filter:   map[string]string{"repo": "AcaiHi/waking-agents"},
		Debounce: "0s",
		Cooldown: "3s",
	}
	fpBase := ruleConfigFingerprint(base)
	withStats := base
	withStats.TriggeredCount = 5
	withStats.LastTriggeredAt = "2026-12-13T12:00:00Z"
	withStats.UpdatedAt = "2026-12-13T12:00:01Z"
	withStats.LastStatus = "ok"
	withStats.LastError = "transient"
	if ruleConfigFingerprint(withStats) != fpBase {
		t.Fatalf("ruleConfigFingerprint changed when only runtime stats changed")
	}

	variants := []Rule{
		func() Rule { x := base; x.Source = "gcs"; return x }(),
		func() Rule { x := base; x.On = []string{"pr.*"}; return x }(),
		func() Rule { x := base; x.Filter = map[string]string{"repo": "AcaiHi/other"}; return x }(),
		func() Rule { x := base; x.DedupeWindow = "30s"; return x }(),
		func() Rule { x := base; x.Webhook = &WebhookConfig{Enabled: true, TokenEnv: "WH_TOK"}; return x }(),
	}
	for i, v := range variants {
		if ruleConfigFingerprint(v) == fpBase {
			t.Fatalf("ruleConfigFingerprint failed to detect v2 field change in variant %d", i)
		}
	}

	// Run daemon with v1 fs rule: POST /v1/emit with source="fs" must NOT match v1 fs rule.
	disp := newMockDispatcher()
	_, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	fsEmitBody, _ := json.Marshal(EventEnvelope{
		Source:    "fs",
		EventType: "create",
	})
	code, respBytes := postEmitJSON(t, addr, token, fsEmitBody)
	if code != http.StatusOK {
		t.Fatalf("POST /v1/emit status=%d body=%s", code, string(respBytes))
	}
	var emitResp emitHTTPResponse
	if err := json.Unmarshal(respBytes, &emitResp); err != nil {
		t.Fatalf("unmarshal emit response: %v", err)
	}
	if emitResp.MatchedRules != 0 || disp.Count() != 0 {
		t.Fatalf("expected v1 fs rule to be excluded from EventBus.Ingest, got matched=%d dispatches=%d", emitResp.MatchedRules, disp.Count())
	}

	// Real filesystem write must still trigger the v1 fs rule and auto-disable it.
	if err := os.WriteFile(filepath.Join(watchDir, "submissions.json"), []byte(`{"ok":true}`), 0o644); err != nil {
		t.Fatalf("write submissions.json: %v", err)
	}
	select {
	case rec := <-disp.notify:
		if !strings.Contains(rec.Prompt, "submissions.json") {
			t.Fatalf("expected submissions.json in v1 fs prompt, got %q", rec.Prompt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for v1 fs rule trigger")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := store.LoadRules()
		if len(cur.Rules) == 1 && !cur.Rules[0].Enabled && cur.Rules[0].TriggeredCount == 1 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	cur, _ := store.LoadRules()
	t.Fatalf("expected v1 once-rule to auto-disable after trigger, got %+v", cur.Rules)
}

func TestEventEnvelopeValidationAndNormalization(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-norm",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "id={{event.id}}|src={{event.source}}|type={{event.type}}|payload={{event.payload}}",
	})
	waitForActiveRules(t, addr, token, 1)

	// 1. Missing source, whitespace source, missing event_type, invalid timestamp -> 400 Bad Request.
	invalidBodies := []string{
		`{"event_type":"pr.opened"}`,
		`{"source":"   ","event_type":"pr.opened"}`,
		`{"source":"github"}`,
		`{"source":"github","event_type":"   "}`,
		`{"source":"github","event_type":"pr.opened","timestamp":"not-a-timestamp"}`,
		`{"source":"github","event_type":"pr.opened","timestamp":"2026-13-99T00:00:00Z"}`,
	}
	for _, raw := range invalidBodies {
		code, resp := postEmitJSON(t, addr, token, []byte(raw))
		if code != http.StatusBadRequest {
			t.Fatalf("expected 400 for body %s, got %d (%s)", raw, code, string(resp))
		}
	}

	// 2. Payload > 1 MiB must be rejected (400 or 413).
	oversized := map[string]any{
		"source":     "github",
		"event_type": "pr.opened",
		"payload":    strings.Repeat("a", (1<<20)+1024),
	}
	oversizedBytes, _ := json.Marshal(oversized)
	code, resp := postEmitJSON(t, addr, token, oversizedBytes)
	if code != http.StatusBadRequest && code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 400 or 413 for >1MiB payload, got %d (%s)", code, string(resp))
	}

	// 3. Mixed-case source/event_type + empty id + empty timestamp -> auto-normalized & auto-populated.
	code, resp = postEmitJSON(t, addr, token, []byte(`{"source":"  GitHub  ","event_type":"  PR.Opened  "}`))
	if code != http.StatusOK {
		t.Fatalf("expected 200 for normalized envelope, got %d (%s)", code, string(resp))
	}
	var res emitHTTPResponse
	if err := json.Unmarshal(resp, &res); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if !strings.HasPrefix(res.EventID, "evt_") || len(res.EventID) <= 4 {
		t.Fatalf("expected auto-generated evt_ ID, got %q", res.EventID)
	}
	if res.MatchedRules != 1 || len(res.Results) != 1 || res.Results[0].Status != "dispatched" {
		t.Fatalf("unexpected match/dispatch result: %+v", res)
	}

	// 4. Valid RFC3339 and RFC3339Nano timestamps accepted.
	for _, ts := range []string{"2026-12-13T10:00:00Z", "2026-12-13T10:00:00.123456789+08:00"} {
		body, _ := json.Marshal(EventEnvelope{
			Source:    "github",
			EventType: "pr.opened",
			Timestamp: ts,
		})
		code, resp = postEmitJSON(t, addr, token, body)
		if code != http.StatusOK {
			t.Fatalf("expected 200 for valid timestamp %q, got %d (%s)", ts, code, string(resp))
		}
	}

	// 5. Non-JSON --payload via cmdEmit is automatically wrapped as a valid JSON string.
	beforeCalls := disp.Count()
	if err := cmdEmit([]string{
		"--home", home,
		"--source", "github",
		"--type", "pr.opened",
		"--payload", "plain text alert: queue backlog",
	}); err != nil {
		t.Fatalf("cmdEmit non-JSON payload: %v", err)
	}
	calls := mockCallsSnapshot(disp)
	if len(calls) != beforeCalls+1 {
		t.Fatalf("expected 1 new dispatch from cmdEmit, got %d -> %d", beforeCalls, len(calls))
	}
	latestPrompt := calls[len(calls)-1].Prompt
	idx := strings.Index(latestPrompt, "payload=")
	if idx < 0 {
		t.Fatalf("missing payload= in prompt: %q", latestPrompt)
	}
	payloadPart := latestPrompt[idx+len("payload="):]
	if !json.Valid([]byte(payloadPart)) {
		t.Fatalf("expected wrapped non-JSON payload to be valid JSON, got %q", payloadPart)
	}
	var decoded string
	if err := json.Unmarshal([]byte(payloadPart), &decoded); err != nil || decoded != "plain text alert: queue backlog" {
		t.Fatalf("unexpected wrapped payload content: %q (err=%v)", payloadPart, err)
	}
}

func TestOnAndFilterMatching(t *testing.T) {
	// 1. parseFilterSpecs parsing contract.
	parsed, err := parseFilterSpecs([]string{
		"bucket=my-bucket,object=submissions.json",
		"token=abc=def==",
		"note=alpha,beta",
	})
	if err != nil {
		t.Fatalf("parseFilterSpecs: %v", err)
	}
	wantFilters := map[string]string{
		"bucket": "my-bucket",
		"object": "submissions.json",
		"token":  "abc=def==",
		"note":   "alpha,beta",
	}
	for k, w := range wantFilters {
		if parsed[k] != w {
			t.Fatalf("parsed[%q] = %q, want %q", k, parsed[k], w)
		}
	}
	if _, err := parseFilterSpecs([]string{"missing_equals"}); err == nil {
		t.Fatalf("expected parseFilterSpecs error for missing '='")
	}

	// 2. --on matching (empty, "*", exact, wildcard pr.*).
	if !MatchEvent(Rule{}, EventEnvelope{EventType: "anything"}) {
		t.Fatalf("empty On must match any event_type")
	}
	if !MatchEvent(Rule{On: []string{"*"}}, EventEnvelope{EventType: "object.updated"}) {
		t.Fatalf("wildcard '*' On must match any event_type")
	}
	if !MatchEvent(Rule{On: []string{"pr.opened", "issue.opened"}}, EventEnvelope{EventType: "PR.OPENED"}) {
		t.Fatalf("exact On match should be case-insensitive")
	}
	if MatchEvent(Rule{On: []string{"pr.opened"}}, EventEnvelope{EventType: "pr.closed"}) {
		t.Fatalf("exact On must not match different event_type")
	}
	if !MatchEvent(Rule{On: []string{"pr.*"}}, EventEnvelope{EventType: "pr.review_requested"}) {
		t.Fatalf("wildcard pr.* must match pr.review_requested")
	}
	if MatchEvent(Rule{On: []string{"pr.*"}}, EventEnvelope{EventType: "issue.opened"}) {
		t.Fatalf("wildcard pr.* must not match issue.opened")
	}
	if MatchEvent(Rule{On: []string{"pr.*"}}, EventEnvelope{EventType: "pr"}) {
		t.Fatalf("wildcard pr.* must require 'pr.' prefix")
	}

	// 3. --filter matching: AND logic, top-level fields, Meta, Payload nested dot paths, scalars, array membership.
	env := EventEnvelope{
		ID:        "evt_123",
		Source:    "github",
		EventType: "pr.opened",
		DedupeKey: "gh-pr-42",
		Actor:     "contributor",
		Title:     "Add event bus",
		URL:       "https://github.com/AcaiHi/waking-agents/pull/42",
		Meta: map[string]any{
			"channel": "releases",
			"nested":  map[string]any{"env": "ci"},
		},
		Payload: json.RawMessage(`{
			"repo": "AcaiHi/waking-agents",
			"number": 42,
			"draft": false,
			"labels": ["bug", "enhancement"],
			"pull_request": {
				"base": { "ref": "main" }
			}
		}`),
	}

	matchingCases := []map[string]string{
		{"actor": "contributor", "repo": "AcaiHi/waking-agents"},
		{"payload.repo": "AcaiHi/waking-agents", "pull_request.base.ref": "main"},
		{"payload.pull_request.base.ref": "main", "number": "42", "draft": "false"},
		{"labels": "bug", "meta.channel": "releases", "channel": "releases", "meta.nested.env": "ci"},
		{"labels": "enhancement"},
	}
	for i, flt := range matchingCases {
		if !MatchEvent(Rule{On: []string{"pr.*"}, Filter: flt}, env) {
			t.Fatalf("case %d: expected filter %v to match", i, flt)
		}
	}

	nonMatchingCases := []map[string]string{
		{"repo": "AcaiHi/waking-agents", "draft": "true"},          // AND logic: one fails
		{"labels": "documentation"},                                // array miss
		{"pull_request.base.ref": "develop"},                       // nested path miss
		{"meta.channel": "random"},                                 // meta miss
		{"nonexistent.key": "val"},                                 // missing key
	}
	for i, flt := range nonMatchingCases {
		if MatchEvent(Rule{On: []string{"pr.*"}, Filter: flt}, env) {
			t.Fatalf("non-match case %d: expected filter %v NOT to match", i, flt)
		}
	}
}

func TestDedupeWindowIsolationExpiryDisableAndBypass(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// Two separate rules sharing the same source & event_type to verify (rule_id, dedupe_key) isolation.
	seedNonFSRule(t, store, Rule{
		ID:           "r-dedupe-a",
		Enabled:      true,
		Source:       "gcs",
		On:           []string{"object.updated"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "220ms",
		Once:         false,
		Prompt:       "A {{event.title}}",
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-dedupe-b",
		Enabled:      true,
		Source:       "gcs",
		On:           []string{"object.updated"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "220ms",
		Once:         false,
		Prompt:       "B {{event.title}}",
	})
	waitForActiveRules(t, addr, token, 2)

	emit := func(key string, source string) emitHTTPResponse {
		body, _ := json.Marshal(EventEnvelope{
			Source:    source,
			EventType: "object.updated",
			DedupeKey: key,
			Title:     "submissions.json",
		})
		code, resp := postEmitJSON(t, addr, token, body)
		if code != http.StatusOK {
			t.Fatalf("POST /v1/emit status=%d body=%s", code, string(resp))
		}
		var out emitHTTPResponse
		if err := json.Unmarshal(resp, &out); err != nil {
			t.Fatalf("unmarshal emit response: %v", err)
		}
		return out
	}

	// 1. First emit dispatches to both rules.
	r1 := emit("gcs:my-bucket/submissions.json:1", "gcs")
	if r1.MatchedRules != 2 || disp.Count() != 2 {
		t.Fatalf("expected 2 dispatches on first emit, got resp=%+v count=%d", r1, disp.Count())
	}

	// 2. Immediate duplicate is suppressed as "deduped" for both rules.
	r2 := emit("gcs:my-bucket/submissions.json:1", "gcs")
	if r2.MatchedRules != 2 || disp.Count() != 2 {
		t.Fatalf("expected dedupe suppression, got resp=%+v count=%d", r2, disp.Count())
	}
	for _, item := range r2.Results {
		if item.Status != "deduped" {
			t.Fatalf("expected status=deduped, got %+v", item)
		}
	}

	// 3. Empty dedupe_key bypasses dedupe even inside active window.
	rEmpty1 := emit("", "gcs")
	rEmpty2 := emit("", "gcs")
	if len(rEmpty1.Results) != 2 || len(rEmpty2.Results) != 2 || disp.Count() != 6 {
		t.Fatalf("empty dedupe_key must bypass dedupe window, count=%d", disp.Count())
	}

	// 4. Wait past 220ms expiry; same dedupe_key must dispatch again.
	time.Sleep(290 * time.Millisecond)
	r3 := emit("gcs:my-bucket/submissions.json:1", "gcs")
	if disp.Count() != 8 {
		t.Fatalf("expected dispatch after dedupe window expiry, count=%d resp=%+v", disp.Count(), r3)
	}

	// 5. DedupeWindow "0s" disables deduplication.
	seedNonFSRule(t, store, Rule{
		ID:           "r-dedupe-zero",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"ping"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "ping {{event.id}}",
	})
	waitForActiveRules(t, addr, token, 3)
	for i := 0; i < 2; i++ {
		body, _ := json.Marshal(EventEnvelope{
			Source:    "custom",
			EventType: "ping",
			DedupeKey: "same-key",
		})
		code, resp := postEmitJSON(t, addr, token, body)
		if code != http.StatusOK {
			t.Fatalf("emit 0s dedupe #%d failed: %d %s", i, code, string(resp))
		}
	}
	if disp.Count() != 10 {
		t.Fatalf("expected DedupeWindow=0s to allow both dispatches, got count=%d", disp.Count())
	}
}

func TestDedupeCacheBoundedCapacityAndEviction(t *testing.T) {
	cache := NewDedupeCache()
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	// Per-rule isolation, empty key bypass, and 0s window disabled.
	if cache.SeenOrAdd("r1", "", time.Minute, base) {
		t.Fatalf("empty dedupe key must bypass cache")
	}
	if cache.SeenOrAdd("r1", "k1", 0, base) || cache.SeenOrAdd("r1", "k1", 0, base) {
		t.Fatalf("zero window must disable dedupe")
	}
	if cache.SeenOrAdd("r1", "k1", time.Minute, base) {
		t.Fatalf("first insert for r1/k1 should not be seen")
	}
	if !cache.SeenOrAdd("r1", "k1", time.Minute, base.Add(10*time.Second)) {
		t.Fatalf("second insert for r1/k1 inside window should be deduped")
	}
	if cache.SeenOrAdd("r2", "k1", time.Minute, base.Add(10*time.Second)) {
		t.Fatalf("r2/k1 must be isolated from r1/k1")
	}

	// Fill up to maxDedupeEntries with short-lived entries, then advance past expiry and insert one more:
	// lazy cleanup must prune expired entries and keep size bounded.
	shortCache := NewDedupeCache()
	for i := 0; i < maxDedupeEntries; i++ {
		if shortCache.SeenOrAdd("r-exp", string(rune('a'+i%26))+"-"+string(rune('0'+i%10))+"-"+time.Duration(i).String(), 5*time.Second, base) {
			t.Fatalf("unexpected collision at %d", i)
		}
	}
	if len(shortCache.entries) != maxDedupeEntries {
		t.Fatalf("expected %d entries, got %d", maxDedupeEntries, len(shortCache.entries))
	}
	if shortCache.SeenOrAdd("r-exp", "after-expiry", time.Minute, base.Add(10*time.Second)) {
		t.Fatalf("new key after expiry should not be seen")
	}
	if len(shortCache.entries) != 1 {
		t.Fatalf("expected expired entries to be lazily cleaned up leaving 1 entry, got %d", len(shortCache.entries))
	}

	// Fill beyond maxDedupeEntries with active (non-expired) entries and staggered expiries:
	// capacity must remain <= maxDedupeEntries and earliest-expiring entry must be evicted.
	activeCache := NewDedupeCache()
	for i := 0; i < maxDedupeEntries; i++ {
		window := time.Duration(i+10) * time.Second
		if activeCache.SeenOrAdd("r-cap", "key-"+time.Duration(i).String(), window, base) {
			t.Fatalf("unexpected duplicate at %d", i)
		}
	}
	// Insert 50 more entries at base+1s (so all initial entries are still active; key-0ns..key-49ns expire earliest).
	for i := 0; i < 50; i++ {
		if activeCache.SeenOrAdd("r-cap", "extra-"+time.Duration(i).String(), 24*time.Hour, base.Add(time.Second)) {
			t.Fatalf("unexpected duplicate for extra-%d", i)
		}
	}
	if len(activeCache.entries) > maxDedupeEntries {
		t.Fatalf("cache exceeded maxDedupeEntries: got %d > %d", len(activeCache.entries), maxDedupeEntries)
	}
	// Earliest-expiring entry ("key-0s") should have been evicted.
	if activeCache.SeenOrAdd("r-cap", "key-0s", time.Minute, base.Add(2*time.Second)) {
		t.Fatalf("expected earliest-expiring entry to be evicted")
	}
	// Latest-expiring extra entry ("extra-49ns") should still be present.
	if !activeCache.SeenOrAdd("r-cap", "extra-49ns", time.Minute, base.Add(2*time.Second)) {
		t.Fatalf("expected latest entry extra-49ns to remain in cache")
	}
}

func TestRenderEventPromptVariablesTruncationSanitizationAndSummary(t *testing.T) {
	now := time.Date(2026, 12, 13, 16, 30, 0, 0, time.UTC)

	// 1. All v1 + {{event.*}} + {{event.meta.*}} placeholders + \x00 stripping.
	ruleAll := Rule{
		ID:     "w-render",
		Name:   "PR Monitor",
		Path:   "/workspace/AcaiHi/waking-agents",
		Source: "github",
		Prompt: strings.Join([]string{
			"v1={{rule_id}}|{{rule_name}}|{{path}}|{{count}}|{{time}}|{{events}}",
			"ev={{event.id}}|{{event.source}}|{{event.type}}|{{event.actor}}|{{event.title}}|{{event.url}}|{{event.summary}}",
			"payload={{event.payload}}",
			"meta={{event.meta.branch}}|missing={{event.meta.nonexistent}}",
		}, "\n"),
	}
	envAll := EventEnvelope{
		ID:        "evt_abc",
		Source:    "github",
		EventType: "pr.opened",
		Actor:     "dev\x00user",
		Title:     "Fix\x00 issue",
		URL:       "https://github.com/AcaiHi/waking-agents/pull/13",
		Summary:   "Clean\x00 summary",
		Payload:   json.RawMessage("{\n  \"repo\": \"AcaiHi/waking-agents\",\n  \"ok\": true\n}"),
		Meta: map[string]any{
			"branch": "feat/bus\x00-v2",
		},
	}
	out := RenderEventPrompt(ruleAll, envAll, now)
	if strings.ContainsRune(out, '\x00') {
		t.Fatalf("rendered prompt must strip NUL bytes")
	}
	for _, want := range []string{
		"v1=w-render|PR Monitor|/workspace/AcaiHi/waking-agents|1|2026-12-13T16:30:00Z|[github/pr.opened] (devuser) Fix issue",
		"ev=evt_abc|github|pr.opened|devuser|Fix issue|https://github.com/AcaiHi/waking-agents/pull/13|Clean summary",
		`payload={"repo":"AcaiHi/waking-agents","ok":true}`,
		"meta=feat/bus-v2|missing=",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("rendered prompt missing %q\ngot:\n%s", want, out)
		}
	}

	// 2. UTF-8 rune-safe truncation limits: title 256, summary 1000, payload 2000, meta 256, total 8000.
	cjk := func(n int) string { return strings.Repeat("中", n) }

	titleOut := RenderEventPrompt(Rule{ID: "w-t", Source: "custom", Prompt: "{{event.title}}"}, EventEnvelope{
		Source: "custom", EventType: "t", Title: cjk(300),
	}, now)
	if !utf8.ValidString(titleOut) || utf8.RuneCountInString(titleOut) > 256 || !strings.HasSuffix(titleOut, "...[truncated]") {
		t.Fatalf("title truncation invalid: runes=%d valid=%v", utf8.RuneCountInString(titleOut), utf8.ValidString(titleOut))
	}

	summaryOut := RenderEventPrompt(Rule{ID: "w-s", Source: "custom", Prompt: "{{event.summary}}"}, EventEnvelope{
		Source: "custom", EventType: "t", Summary: cjk(1200),
	}, now)
	if !utf8.ValidString(summaryOut) || utf8.RuneCountInString(summaryOut) > 1000 || !strings.HasSuffix(summaryOut, "...[truncated]") {
		t.Fatalf("summary truncation invalid: runes=%d valid=%v", utf8.RuneCountInString(summaryOut), utf8.ValidString(summaryOut))
	}

	longPayload, _ := json.Marshal(map[string]string{"text": cjk(2200)})
	payloadOut := RenderEventPrompt(Rule{ID: "w-p", Source: "custom", Prompt: "{{event.payload}}"}, EventEnvelope{
		Source: "custom", EventType: "t", Payload: longPayload,
	}, now)
	if !utf8.ValidString(payloadOut) || utf8.RuneCountInString(payloadOut) > 2000 || !strings.HasSuffix(payloadOut, "...[truncated]") {
		t.Fatalf("payload truncation invalid: runes=%d valid=%v", utf8.RuneCountInString(payloadOut), utf8.ValidString(payloadOut))
	}

	metaOut := RenderEventPrompt(Rule{ID: "w-m", Source: "custom", Prompt: "{{event.meta.note}}"}, EventEnvelope{
		Source: "custom", EventType: "t", Meta: map[string]any{"note": cjk(300)},
	}, now)
	if !utf8.ValidString(metaOut) || utf8.RuneCountInString(metaOut) > 256 || !strings.HasSuffix(metaOut, "...[truncated]") {
		t.Fatalf("meta truncation invalid: runes=%d valid=%v", utf8.RuneCountInString(metaOut), utf8.ValidString(metaOut))
	}

	hugeOut := RenderEventPrompt(Rule{
		ID:     "w-total",
		Source: "custom",
		Prompt: strings.Repeat("甲", 8500) + " {{event.title}}",
	}, EventEnvelope{
		Source: "custom", EventType: "t", Title: "done",
	}, now)
	if !utf8.ValidString(hugeOut) || utf8.RuneCountInString(hugeOut) > 8000 || !strings.HasSuffix(hugeOut, "\n...[truncated]") {
		t.Fatalf("total prompt truncation invalid: runes=%d valid=%v", utf8.RuneCountInString(hugeOut), utf8.ValidString(hugeOut))
	}

	// 3. Non-fs rule without placeholders appends structured event notification block.
	noPlaceholderOut := RenderEventPrompt(Rule{
		ID:     "w-noph",
		Source: "gcs",
		Prompt: "New upload arrived",
	}, EventEnvelope{
		Source:    "gcs",
		EventType: "object.updated",
		Actor:     "storage-sync",
		Title:     "gs://my-bucket/submissions.json",
		URL:       "https://storage.googleapis.com/my-bucket/submissions.json",
		Summary:   "generation=42",
	}, now)
	if strings.Contains(noPlaceholderOut, "[Agent Wakeup 觸發通知") {
		t.Fatalf("non-fs prompt must not use v1 fs summary header: %s", noPlaceholderOut)
	}
	for _, want := range []string{
		"[Agent Wakeup 事件通知 | rule=w-noph | source=gcs | type=object.updated | time=2026-12-13T16:30:00Z]",
		"actor: storage-sync",
		"title: gs://my-bucket/submissions.json",
		"url: https://storage.googleapis.com/my-bucket/submissions.json",
		"summary: generation=42",
	} {
		if !strings.Contains(noPlaceholderOut, want) {
			t.Fatalf("missing non-fs summary line %q in:\n%s", want, noPlaceholderOut)
		}
	}
}

func TestWebhookEnvValidationAndNoPlaintextSecrets(t *testing.T) {
	home := t.TempDir()

	badSecrets := []string{
		"ghp_exampleToken123456",
		"gho_exampleToken123456",
		"ghu_exampleToken123456",
		"ghs_exampleToken123456",
		"ghr_exampleToken123456",
		"github_pat_exampleToken123456",
		"glpat-exampleToken123456",
		"xoxb-example-token",
		"xoxp-example-token",
		"sk-exampleToken123456",
		"AKIAEXAMPLEKEY123456",
		"AIzaExampleKey123456",
		"ya29.exampleAccessToken",
		"eyJhbGciOiJIUzI1NiJ9.example",
		"MY_TOKEN=plaintext",
		"MY TOKEN",
		"123_STARTS_WITH_DIGIT",
	}
	for _, bad := range badSecrets {
		err := cmdAdd([]string{
			"--home", home,
			"--source", "ci",
			"--on", "build.done",
			"--webhook",
			"--webhook-token-env", bad,
			"--session", "sess-example",
			"--prompt", "check build",
		})
		if err == nil {
			t.Fatalf("expected --webhook-token-env %q to be rejected", bad)
		}
		err = cmdAdd([]string{
			"--home", home,
			"--source", "ci",
			"--on", "build.done",
			"--webhook",
			"--webhook-hmac-env", bad,
			"--session", "sess-example",
			"--prompt", "check build",
		})
		if err == nil {
			t.Fatalf("expected --webhook-hmac-env %q to be rejected", bad)
		}
	}

	const secretVal = "ghp_syntheticSecretNeverPersisted12345"
	t.Setenv("EXAMPLE_WEBHOOK_TOKEN", secretVal)

	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-sec-ok",
		"--source", "ci",
		"--on", "build.done",
		"--webhook",
		"--webhook-token-env", "EXAMPLE_WEBHOOK_TOKEN",
		"--session", "sess-example",
		"--prompt", "Build {{event.title}}",
	}); err != nil {
		t.Fatalf("cmdAdd valid --webhook-token-env failed: %v", err)
	}

	disp := newMockDispatcher()
	_, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	body, _ := json.Marshal(EventEnvelope{
		Source:    "ci",
		EventType: "build.done",
		Title:     "Update docs",
	})
	code, resp := postEmitJSON(t, addr, token, body)
	if code != http.StatusOK {
		t.Fatalf("POST /v1/emit status=%d body=%s", code, string(resp))
	}

	rulesBytes, err := os.ReadFile(filepath.Join(home, "rules.json"))
	if err != nil {
		t.Fatalf("read rules.json: %v", err)
	}
	if !strings.Contains(string(rulesBytes), "EXAMPLE_WEBHOOK_TOKEN") {
		t.Fatalf("expected env var name in rules.json")
	}
	if strings.Contains(string(rulesBytes), secretVal) {
		t.Fatalf("plaintext secret leaked into rules.json")
	}

	eventsBytes, err := os.ReadFile(filepath.Join(home, "events.jsonl"))
	if err != nil {
		t.Fatalf("read events.jsonl: %v", err)
	}
	if strings.Contains(string(eventsBytes), secretVal) {
		t.Fatalf("plaintext secret leaked into events.jsonl")
	}
}

func TestLoopbackIPCServerAuthStatusesAndOnceRollback(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)

	// 1. Verify loopback binding and 0600 permissions on non-Windows.
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", addr, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		t.Fatalf("IPC server must bind to loopback, got %q", addr)
	}
	if len(token) != 64 {
		t.Fatalf("expected 64-char hex token (32 bytes), got len=%d", len(token))
	}
	if runtime.GOOS != "windows" {
		for _, p := range []string{store.DaemonTokenPath(), store.DaemonAddrPath()} {
			info, statErr := os.Stat(p)
			if statErr != nil {
				t.Fatalf("stat %s: %v", p, statErr)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Fatalf("%s permissions = %o, want 0600", p, perm)
			}
		}
	}

	// 2. Auth enforcement on /v1/health and /v1/emit (missing & wrong token -> 401).
	client := &http.Client{Timeout: 5 * time.Second}
	for _, badTok := range []string{"", "wrong-token"} {
		reqH, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/health", nil)
		if badTok != "" {
			reqH.Header.Set("Authorization", "Bearer "+badTok)
		}
		respH, err := client.Do(reqH)
		if err != nil {
			t.Fatalf("health request err: %v", err)
		}
		_ = respH.Body.Close()
		if respH.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET /v1/health with token %q status=%d, want 401", badTok, respH.StatusCode)
		}

		code, _ := postEmitJSON(t, addr, badTok, []byte(`{"source":"custom","event_type":"ping"}`))
		if code != http.StatusUnauthorized {
			t.Fatalf("POST /v1/emit with token %q status=%d, want 401", badTok, code)
		}
	}

	// Valid /v1/health must return ok=true and never leak daemon.token.
	reqOK, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/health", nil)
	reqOK.Header.Set("Authorization", "Bearer "+token)
	respOK, err := client.Do(reqOK)
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	healthBytes, _ := io.ReadAll(respOK.Body)
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health status=%d body=%s", respOK.StatusCode, string(healthBytes))
	}
	if strings.Contains(string(healthBytes), token) {
		t.Fatalf("/v1/health leaked daemon token")
	}

	// 3. Test debounced status.
	seedNonFSRule(t, store, Rule{
		ID:           "r-debounced",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"deb.evt"},
		Debounce:     "120ms",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "debounced {{event.title}}",
	})
	waitForActiveRules(t, addr, token, 1)
	debBody, _ := json.Marshal(EventEnvelope{Source: "custom", EventType: "deb.evt", Title: "batch-1"})
	code, raw := postEmitJSON(t, addr, token, debBody)
	if code != http.StatusOK {
		t.Fatalf("debounced emit status=%d body=%s", code, string(raw))
	}
	var debResp emitHTTPResponse
	_ = json.Unmarshal(raw, &debResp)
	if len(debResp.Results) != 1 || debResp.Results[0].Status != "debounced" {
		t.Fatalf("expected status=debounced, got %+v", debResp)
	}
	select {
	case rec := <-disp.notify:
		if !strings.Contains(rec.Prompt, "batch-1") {
			t.Fatalf("unexpected debounced prompt: %q", rec.Prompt)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for debounced flush")
	}

	// 4. Test cooldown_deferred status.
	seedNonFSRule(t, store, Rule{
		ID:           "r-cool",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"cool.evt"},
		Debounce:     "0s",
		Cooldown:     "350ms",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "cool {{event.title}}",
	})
	waitForActiveRules(t, addr, token, 2)
	cool1, _ := json.Marshal(EventEnvelope{Source: "custom", EventType: "cool.evt", Title: "first"})
	code, raw = postEmitJSON(t, addr, token, cool1)
	if code != http.StatusOK {
		t.Fatalf("cool1 status=%d", code)
	}
	var c1Resp emitHTTPResponse
	_ = json.Unmarshal(raw, &c1Resp)
	if len(c1Resp.Results) != 1 || c1Resp.Results[0].Status != "dispatched" {
		t.Fatalf("expected cool1 dispatched, got %+v", c1Resp)
	}
	<-disp.notify

	cool2, _ := json.Marshal(EventEnvelope{Source: "custom", EventType: "cool.evt", Title: "second"})
	code, raw = postEmitJSON(t, addr, token, cool2)
	if code != http.StatusOK {
		t.Fatalf("cool2 status=%d", code)
	}
	var c2Resp emitHTTPResponse
	_ = json.Unmarshal(raw, &c2Resp)
	if len(c2Resp.Results) != 1 || c2Resp.Results[0].Status != "cooldown_deferred" || c2Resp.Results[0].RetryAfter == "" {
		t.Fatalf("expected cooldown_deferred with retry_after, got %+v", c2Resp)
	}
	select {
	case rec := <-disp.notify:
		if !strings.Contains(rec.Prompt, "second") {
			t.Fatalf("expected deferred event 'second' to flush, got %q", rec.Prompt)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for cooldown_deferred flush")
	}

	// 5. Test error status + once reservation & failure rollback.
	seedNonFSRule(t, store, Rule{
		ID:           "r-once-fail",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"once.fail"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         true,
		Prompt:       "once {{event.title}}",
	})
	waitForActiveRules(t, addr, token, 3)
	setMockFailErr(disp, errors.New("simulated dispatch failure"))
	failBody, _ := json.Marshal(EventEnvelope{Source: "custom", EventType: "once.fail", Title: "attempt-1"})
	code, raw = postEmitJSON(t, addr, token, failBody)
	if code != http.StatusOK {
		t.Fatalf("once.fail status=%d body=%s", code, string(raw))
	}
	var failResp emitHTTPResponse
	_ = json.Unmarshal(raw, &failResp)
	if len(failResp.Results) != 1 || failResp.Results[0].Status != "error" {
		t.Fatalf("expected status=error, got %+v", failResp)
	}
	// Rule must remain enabled after failed once dispatch (rollback), and enter >=10s cooldown backoff.
	rfAfterFail, _ := store.LoadRules()
	var foundOnceFail *Rule
	for i := range rfAfterFail.Rules {
		if rfAfterFail.Rules[i].ID == "r-once-fail" {
			foundOnceFail = &rfAfterFail.Rules[i]
		}
	}
	if foundOnceFail == nil || !foundOnceFail.Enabled {
		t.Fatalf("expected once-rule to stay enabled after failed dispatch, got %+v", foundOnceFail)
	}
	// Immediate retry must be cooldown_deferred due to >=10s failure backoff.
	setMockFailErr(disp, nil)
	code, raw = postEmitJSON(t, addr, token, failBody)
	if code != http.StatusOK {
		t.Fatalf("retry after fail status=%d", code)
	}
	var retryResp emitHTTPResponse
	_ = json.Unmarshal(raw, &retryResp)
	if len(retryResp.Results) != 1 || retryResp.Results[0].Status != "cooldown_deferred" {
		t.Fatalf("expected cooldown_deferred backoff after failure rollback, got %+v", retryResp)
	}

	// 6. Concurrent burst against once=true rule must dispatch at most once.
	seedNonFSRule(t, store, Rule{
		ID:           "r-once-race",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"once.race"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         true,
		Prompt:       "race {{event.id}}",
	})
	waitForActiveRules(t, addr, token, 4)
	beforeRace := disp.Count()
	var wg sync.WaitGroup
	dispatchedCount := 0
	var mu sync.Mutex
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, _ := json.Marshal(EventEnvelope{Source: "custom", EventType: "once.race"})
			c, r := postEmitJSON(t, addr, token, b)
			if c == http.StatusOK {
				var er emitHTTPResponse
				_ = json.Unmarshal(r, &er)
				for _, item := range er.Results {
					if item.RuleID == "r-once-race" && item.Status == "dispatched" {
						mu.Lock()
						dispatchedCount++
						mu.Unlock()
					}
				}
			}
		}()
	}
	wg.Wait()
	if dispatchedCount != 1 || disp.Count() != beforeRace+1 {
		t.Fatalf("once-rule reservation failed under concurrency: dispatchedCount=%d totalDelta=%d", dispatchedCount, disp.Count()-beforeRace)
	}

	// 7. Clean shutdown removes daemon.addr and daemon.token.
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("daemon.Run returned error: %v", err)
	}
	if _, err := os.Stat(store.DaemonAddrPath()); !os.IsNotExist(err) {
		t.Fatalf("expected daemon.addr to be removed on shutdown")
	}
	if _, err := os.Stat(store.DaemonTokenPath()); !os.IsNotExist(err) {
		t.Fatalf("expected daemon.token to be removed on shutdown")
	}
}

func TestWakeAddV2FlagsAndWakeEmitCLI(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()

	// 1. fs rule default debounce is "1s"; --on must be rejected on fs.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-fs-def",
		"--path", watchDir,
		"--session", "sess-example",
		"--prompt", "fs changed",
	}); err != nil {
		t.Fatalf("cmdAdd fs default: %v", err)
	}
	if err := cmdAdd([]string{
		"--home", home,
		"--path", watchDir,
		"--on", "pr.opened",
		"--session", "sess-example",
		"--prompt", "bad",
	}); err == nil {
		t.Fatalf("expected --on on source=fs to fail")
	}

	// 2. Non-fs rule: --path optional, default debounce "0s", --events rejected.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-gh-def",
		"--source", "github",
		"--on", "pr.opened,pr.*",
		"--filter", "repo=AcaiHi/waking-agents,base=main",
		"--filter", "token=k=v==",
		"--session", "sess-example",
		"--prompt", "PR {{event.title}} ({{event.meta.env}})",
	}); err != nil {
		t.Fatalf("cmdAdd non-fs: %v", err)
	}
	if err := cmdAdd([]string{
		"--home", home,
		"--source", "github",
		"--events", "create",
		"--session", "sess-example",
		"--prompt", "bad",
	}); err == nil {
		t.Fatalf("expected --events on source!=fs to fail")
	}

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	byID := map[string]Rule{}
	for _, r := range rf.Rules {
		byID[r.ID] = r
	}
	if byID["r-fs-def"].Debounce != "1s" {
		t.Fatalf("fs default debounce = %q, want 1s", byID["r-fs-def"].Debounce)
	}
	gh := byID["r-gh-def"]
	if gh.Debounce != "0s" || gh.EffectiveSource() != "github" || gh.Filter["repo"] != "AcaiHi/waking-agents" || gh.Filter["token"] != "k=v==" {
		t.Fatalf("unexpected non-fs rule stored: %+v", gh)
	}

	// cmdList and cmdLogs should handle non-fs rules & records cleanly.
	if err := cmdList([]string{"--home", home, "--all"}); err != nil {
		t.Fatalf("cmdList text: %v", err)
	}
	if err := cmdList([]string{"--home", home, "--all", "--json"}); err != nil {
		t.Fatalf("cmdList json: %v", err)
	}
	_ = store.AppendEventLog(EventRecord{
		Time:       time.Now().Format(time.RFC3339),
		RuleID:     "r-gh-def",
		Source:     "github",
		EventType:  "pr.opened",
		EventID:    "evt_log1",
		TargetMode: "session",
		SessionID:  "sess-example",
		Status:     "ok",
	})
	if err := cmdLogs([]string{"--home", home, "--tail", "5"}); err != nil {
		t.Fatalf("cmdLogs text: %v", err)
	}

	// 3. wake emit fails cleanly when daemon is not running.
	if err := cmdEmit([]string{"--home", t.TempDir(), "--source", "github", "--type", "pr.opened"}); err == nil {
		t.Fatalf("expected cmdEmit to fail when daemon is not running")
	}

	// 4. Start live daemon and test cmdEmit (--payload-file -, --meta, exit error on dispatch failure).
	disp := newMockDispatcher()
	_, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// Mutually exclusive --payload and --payload-file.
	if err := cmdEmit([]string{
		"--home", home,
		"--source", "github",
		"--type", "pr.opened",
		"--payload", `{}`,
		"--payload-file", "-",
	}); err == nil {
		t.Fatalf("expected error when both --payload and --payload-file are provided")
	}

	// Pipe JSON payload via stdin ("--payload-file -").
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	origStdin := os.Stdin
	os.Stdin = rPipe
	go func() {
		_, _ = wPipe.Write([]byte(`{"repo":"AcaiHi/waking-agents","base":"main","token":"k=v=="}`))
		_ = wPipe.Close()
	}()
	emitErr := cmdEmit([]string{
		"--home", home,
		"--source", "github",
		"--type", "pr.opened",
		"--title", "Issue #13 Phase 1",
		"--meta", "env=staging",
		"--payload-file", "-",
		"--json",
	})
	os.Stdin = origStdin
	if emitErr != nil {
		t.Fatalf("cmdEmit stdin payload failed: %v", emitErr)
	}

	calls := mockCallsSnapshot(disp)
	if len(calls) != 1 || !strings.Contains(calls[0].Prompt, "PR Issue #13 Phase 1 (staging)") {
		t.Fatalf("unexpected dispatch from cmdEmit stdin: %+v", calls)
	}

	// Zero matched rules returns nil.
	if err := cmdEmit([]string{"--home", home, "--source", "gcs", "--type", "object.updated"}); err != nil {
		t.Fatalf("expected nil error when 0 rules match, got %v", err)
	}

	// Matched rule dispatch error returns non-nil error (CLI exit 1).
	seedNonFSRule(t, store, Rule{
		ID:           "r-cli-err",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"fail.now"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "fail",
	})
	waitForActiveRules(t, addr, token, 2)
	setMockFailErr(disp, errors.New("agentapi down"))
	if err := cmdEmit([]string{"--home", home, "--source", "custom", "--type", "fail.now"}); err == nil {
		t.Fatalf("expected cmdEmit to return error when matched rule dispatch errors")
	}
}

func TestEventBusIngestRuleIsolationVsIngestBroadcast(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	disp := newMockDispatcher()

	// Seed two identical non-fs rules listening to the same source & event_type.
	seedNonFSRule(t, store, Rule{
		ID:           "r-iso-1",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "60s",
		Once:         false,
		Prompt:       "rule1 {{event.title}}",
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-iso-2",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "60s",
		Once:         false,
		Prompt:       "rule2 {{event.title}}",
	})

	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	bus := NewEventBus(store, disp, nil)
	bus.SyncRules(rf.Rules)
	ctx := context.Background()

	// 1. IngestRule must strictly deliver ONLY to target ruleID (r-iso-1), never r-iso-2.
	res := bus.IngestRule(ctx, "r-iso-1", EventEnvelope{
		Source:    "github",
		EventType: "pr.opened",
		DedupeKey: "isolated-key",
		Title:     "Targeted PR",
	})
	resBytes, _ := json.Marshal(res)
	var resMap map[string]any
	_ = json.Unmarshal(resBytes, &resMap)
	if resMap["rule_id"] != "r-iso-1" || resMap["status"] != "dispatched" {
		t.Fatalf("expected IngestRule to dispatch r-iso-1 only, got %s", string(resBytes))
	}
	if disp.Count() != 1 {
		t.Fatalf("IngestRule must trigger exactly 1 rule, got %d dispatches", disp.Count())
	}
	calls := mockCallsSnapshot(disp)
	if calls[0].Rule.ID != "r-iso-1" {
		t.Fatalf("IngestRule dispatched wrong rule %q", calls[0].Rule.ID)
	}

	// 2. Ingest broadcasts to all matching active rules; r-iso-1 is deduped for "isolated-key" while r-iso-2 dispatches!
	bcast := bus.Ingest(ctx, EventEnvelope{
		Source:    "github",
		EventType: "pr.opened",
		DedupeKey: "isolated-key",
		Title:     "Broadcast PR",
	})
	bcastBytes, _ := json.Marshal(bcast)
	var bcastResp emitHTTPResponse
	_ = json.Unmarshal(bcastBytes, &bcastResp)
	if bcastResp.MatchedRules != 2 {
		t.Fatalf("expected broadcast matched_rules=2, got %+v", bcastResp)
	}
	statuses := map[string]string{}
	for _, item := range bcastResp.Results {
		statuses[item.RuleID] = item.Status
	}
	if statuses["r-iso-1"] != "deduped" || statuses["r-iso-2"] != "dispatched" {
		t.Fatalf("expected r-iso-1=deduped and r-iso-2=dispatched (proving per-rule dedupe isolation), got %+v", statuses)
	}
}

func TestWakeEmitStdinNDJSONStream(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-stream",
		Enabled:      true,
		Source:       "app",
		On:           []string{"order.*"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "stream {{event.type}} | {{event.title}}",
	})
	waitForActiveRules(t, addr, token, 1)

	// 1. Mutual exclusion: --stdin rejects all per-event CLI flags cleanly.
	disallowedFlags := [][]string{
		{"--payload", "{}"},
		{"--payload-file", "-"},
		{"--actor", "alice"},
		{"--title", "t"},
		{"--url", "https://example.invalid"},
		{"--summary", "s"},
		{"--dedupe-key", "k"},
		{"--id", "evt_1"},
		{"--timestamp", time.Now().Format(time.RFC3339)},
		{"--meta", "k=v"},
	}
	for _, pair := range disallowedFlags {
		args := append([]string{"--home", home, "--stdin"}, pair...)
		if err := cmdEmitWithIO(args, strings.NewReader(""), io.Discard, io.Discard); err == nil {
			t.Fatalf("expected error combining --stdin with %v", pair)
		}
	}

	// 2. Multi-line NDJSON stream with blank lines, UTF-8 BOM, fallback --source/--type, and explicit fields.
	streamOK := strings.Join([]string{
		"\uFEFF" + `{"title":"Fallback Alice"}`,
		"",
		`   `,
		`{"source":"app","event_type":"order.updated","title":"Explicit Bob","dedupe_key":"k-bob"}`,
		`{"event_type":"order.canceled","title":"Partial Carol"}`,
	}, "\n")
	var jsonOutBuf, errBuf bytes.Buffer
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--stdin",
		"--source", "app",
		"--type", "order.created",
		"--json",
	}, strings.NewReader(streamOK), &jsonOutBuf, &errBuf); err != nil {
		t.Fatalf("cmdEmitWithIO --stdin valid stream failed: %v (stderr=%q)", err, errBuf.String())
	}

	// Verify --stdin --json wrote valid one-JSON-object-per-line NDJSON to stdout.
	ndjsonLines := strings.Split(strings.TrimSpace(jsonOutBuf.String()), "\n")
	if len(ndjsonLines) != 3 {
		t.Fatalf("expected 3 NDJSON output lines, got %d (%q)", len(ndjsonLines), jsonOutBuf.String())
	}
	for i, line := range ndjsonLines {
		var parsed IngestResponse
		if err := json.Unmarshal([]byte(line), &parsed); err != nil {
			t.Fatalf("stdout line %d is not valid JSON (%q): %v", i, line, err)
		}
		if parsed.EventID == "" || parsed.MatchedRules != 1 || len(parsed.Results) != 1 || parsed.Results[0].Status != EventStatusDispatched {
			t.Fatalf("unexpected NDJSON line %d: %+v", i, parsed)
		}
	}

	calls := mockCallsSnapshot(disp)
	if len(calls) != 3 {
		t.Fatalf("expected 3 dispatches from valid NDJSON stream, got %d (%+v)", len(calls), calls)
	}
	wantSubstrings := []string{
		"stream order.created | Fallback Alice",
		"stream order.updated | Explicit Bob",
		"stream order.canceled | Partial Carol",
	}
	for i, want := range wantSubstrings {
		if !strings.Contains(calls[i].Prompt, want) {
			t.Fatalf("call[%d] prompt = %q, want substring %q", i, calls[i].Prompt, want)
		}
	}

	// 3. Resilient streaming: malformed line and missing source/event_type (without CLI fallback)
	// return non-nil error at EOF while valid events before and after still dispatch cleanly.
	streamWithBadLine := strings.Join([]string{
		`{"source":"app","event_type":"order.created","title":"Before Bad"}`,
		`{not-valid-json`,
		`{"title":"Missing Source And Type"}`,
		`{"source":"app","event_type":"order.created","title":"After Bad"}`,
	}, "\n")
	errBuf.Reset()
	if err := cmdEmitWithIO([]string{
		"--home", home,
		"--stdin",
	}, strings.NewReader(streamWithBadLine), io.Discard, &errBuf); err == nil {
		t.Fatalf("expected non-nil error at EOF when stream contains malformed JSON and missing fields")
	} else if !strings.Contains(err.Error(), "2 failed event(s)") {
		t.Fatalf("expected 2 failed events, got: %v (stderr=%q)", err, errBuf.String())
	}

	callsAfter := mockCallsSnapshot(disp)
	if len(callsAfter) != 5 {
		t.Fatalf("expected valid events before and after bad lines to dispatch (total 5), got %d", len(callsAfter))
	}
	if !strings.Contains(callsAfter[3].Prompt, "Before Bad") || !strings.Contains(callsAfter[4].Prompt, "After Bad") {
		t.Fatalf("unexpected prompts around bad lines: [3]=%q [4]=%q", callsAfter[3].Prompt, callsAfter[4].Prompt)
	}
}

type selectiveFailDispatcher struct {
	mu          sync.Mutex
	failSubstr  string
	calls       []recordedDispatch
}

func (d *selectiveFailDispatcher) Describe() string { return "selective-fail-mock" }

func (d *selectiveFailDispatcher) Dispatch(_ context.Context, rule Rule, prompt string, changes []string) (DispatchResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, recordedDispatch{
		Rule:    rule,
		Prompt:  prompt,
		Changes: append([]string(nil), changes...),
		At:      time.Now(),
	})
	if d.failSubstr != "" && strings.Contains(prompt, d.failSubstr) {
		return DispatchResult{}, errors.New("simulated dispatch error")
	}
	return DispatchResult{Output: "ok"}, nil
}

func TestWakeEmitStdinEdgeCasesAndSelfHealing(t *testing.T) {
	t.Run("dispatch_error_non_zero_and_continues", func(t *testing.T) {
		home := t.TempDir()
		disp := &selectiveFailDispatcher{failSubstr: "Boom"}
		store, addr, token, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-disp-err",
			Enabled:      true,
			Source:       "app",
			On:           []string{"order.*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "evt {{event.title}}",
		})
		waitForActiveRules(t, addr, token, 1)

		stream := strings.Join([]string{
			`{"source":"app","event_type":"order.created","title":"Boom"}`,
			`{"source":"app","event_type":"order.created","title":"Recovered"}`,
		}, "\n")
		var stderrBuf bytes.Buffer
		err := cmdEmitWithIO([]string{"--home", home, "--stdin"}, strings.NewReader(stream), io.Discard, &stderrBuf)
		if err == nil {
			t.Fatalf("expected non-nil error when a line's rule dispatch fails")
		}
		disp.mu.Lock()
		n := len(disp.calls)
		var p0, p1 string
		if n >= 2 {
			p0, p1 = disp.calls[0].Prompt, disp.calls[1].Prompt
		}
		disp.mu.Unlock()
		if n != 2 || !strings.Contains(p0, "Boom") || !strings.Contains(p1, "Recovered") {
			t.Fatalf("expected both lines to be attempted (2 calls), got %d (%q, %q)", n, p0, p1)
		}
	})

	t.Run("large_line_128kb_ok_and_over_2mib_errors", func(t *testing.T) {
		home := t.TempDir()
		disp := newMockDispatcher()
		store, addr, token, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-big",
			Enabled:      true,
			Source:       "app",
			On:           []string{"order.*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "big {{event.title}}",
		})
		waitForActiveRules(t, addr, token, 1)

		bigBlob := strings.Repeat("a", 128*1024)
		line128k := fmt.Sprintf(`{"source":"app","event_type":"order.created","title":"128KB-OK","payload":{"blob":"%s"}}`, bigBlob)
		if err := cmdEmitWithIO([]string{"--home", home, "--stdin"}, strings.NewReader(line128k+"\n"), io.Discard, io.Discard); err != nil {
			t.Fatalf("128KB NDJSON line should succeed without truncation: %v", err)
		}
		calls := mockCallsSnapshot(disp)
		if len(calls) != 1 || !strings.Contains(calls[0].Prompt, "128KB-OK") {
			t.Fatalf("expected 128KB line dispatch, got %+v", calls)
		}

		// > 2 MiB line must safely fail scanner without panic.
		hugeLine := fmt.Sprintf(`{"source":"app","event_type":"order.created","title":"TooBig","payload":"%s"}`, strings.Repeat("x", (2<<20)+1024))
		if err := cmdEmitWithIO([]string{"--home", home, "--stdin"}, strings.NewReader(hugeLine+"\n"), io.Discard, io.Discard); err == nil {
			t.Fatalf("expected error for > 2 MiB NDJSON line")
		}
	})

	t.Run("sidecar_restart_new_port_and_token_self_heals", func(t *testing.T) {
		home := t.TempDir()
		disp1 := newMockDispatcher()
		store1, addr1, token1, cancel1, done1 := startTestDaemon(t, home, disp1)

		seedNonFSRule(t, store1, Rule{
			ID:           "r-heal",
			Enabled:      true,
			Source:       "app",
			On:           []string{"deploy.*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "heal {{event.title}}",
		})
		waitForActiveRules(t, addr1, token1, 1)

		pr, pw := io.Pipe()
		streamDone := make(chan error, 1)
		go func() {
			streamDone <- cmdEmitWithIO([]string{"--home", home, "--stdin"}, pr, io.Discard, io.Discard)
		}()

		// 1. Send first line to daemon #1.
		_, _ = io.WriteString(pw, `{"source":"app","event_type":"deploy.started","title":"BeforeRestart"}`+"\n")
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && disp1.Count() < 1 {
			time.Sleep(15 * time.Millisecond)
		}
		if disp1.Count() != 1 {
			_ = pw.Close()
			cancel1()
			<-done1
			t.Fatalf("expected line 1 to dispatch on daemon #1, got %d", disp1.Count())
		}

		// 2. Restart daemon on same home (new ephemeral port + new daemon.token).
		cancel1()
		<-done1

		disp2 := newMockDispatcher()
		_, addr2, token2, cancel2, done2 := startTestDaemon(t, home, disp2)
		defer func() {
			cancel2()
			<-done2
		}()
		waitForActiveRules(t, addr2, token2, 1)
		if addr1 == addr2 && token1 == token2 {
			t.Fatalf("expected restarted daemon to have new addr or token")
		}

		// 3. Send second line; streamEmitNDJSON must detect connection failure, reload daemon.addr/token, and deliver to daemon #2.
		_, _ = io.WriteString(pw, `{"source":"app","event_type":"deploy.finished","title":"AfterRestart"}`+"\n")
		_ = pw.Close()

		if err := <-streamDone; err != nil {
			t.Fatalf("expected self-healed stream to finish with nil error, got: %v", err)
		}
		calls2 := mockCallsSnapshot(disp2)
		if len(calls2) != 1 || !strings.Contains(calls2[0].Prompt, "AfterRestart") {
			t.Fatalf("expected daemon #2 to receive AfterRestart after self-heal, got %+v", calls2)
		}
	})

	t.Run("http_401_token_rotation_self_heals", func(t *testing.T) {
		home := t.TempDir()
		disp := newMockDispatcher()
		store, addr, token, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-heal-401",
			Enabled:      true,
			Source:       "app",
			On:           []string{"deploy.*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "heal401 {{event.title}}",
		})
		waitForActiveRules(t, addr, token, 1)

		// Stub server returning 401 simulates stale token before reload.
		staleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSONResponse(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		}))
		defer staleSrv.Close()
		staleAddr := strings.TrimPrefix(staleSrv.URL, "http://")

		err := streamEmitNDJSON(
			strings.NewReader(`{"source":"app","event_type":"deploy.ok","title":"After401"}`+"\n"),
			io.Discard,
			io.Discard,
			home,
			&http.Client{Timeout: 5 * time.Second},
			staleAddr,
			"stale-token",
			"",
			"",
			false,
		)
		if err != nil {
			t.Fatalf("expected HTTP 401 to reload daemon.addr/token and succeed, got: %v", err)
		}
		calls := mockCallsSnapshot(disp)
		if len(calls) != 1 || !strings.Contains(calls[0].Prompt, "After401") {
			t.Fatalf("expected dispatch after 401 reload, got %+v", calls)
		}
	})
}

func TestEventEnvelopeIdentifierAndDedupeValidation(t *testing.T) {
	// 1. Valid boundaries: 128-byte source/event_type with allowed charset and 256-byte dedupe_key.
	maxSrc := strings.Repeat("a", maxEventIdentifierBytes)
	maxType := "Order.Created:v1/us-west_2-" + strings.Repeat("b", maxEventIdentifierBytes-len("Order.Created:v1/us-west_2-"))
	maxKey := strings.Repeat("k", maxDedupeKeyBytes)
	validEnv := EventEnvelope{
		Source:    maxSrc,
		EventType: maxType,
		DedupeKey: maxKey,
	}
	if err := validEnv.Normalize(); err != nil {
		t.Fatalf("expected boundary-length valid envelope to pass, got: %v", err)
	}
	if validEnv.EventType != strings.ToLower(maxType) {
		t.Fatalf("expected lowercased event_type, got %q", validEnv.EventType)
	}

	// 2. Invalid source, event_type, and dedupe_key cases.
	badCases := []struct {
		name string
		env  EventEnvelope
	}{
		{"source_too_long", EventEnvelope{Source: strings.Repeat("s", maxEventIdentifierBytes+1), EventType: "ok"}},
		{"source_newline", EventEnvelope{Source: "app\ninjected", EventType: "ok"}},
		{"source_space", EventEnvelope{Source: "my app", EventType: "ok"}},
		{"source_invalid_char", EventEnvelope{Source: "app;rm", EventType: "ok"}},
		{"type_too_long", EventEnvelope{Source: "app", EventType: strings.Repeat("t", maxEventIdentifierBytes+1)}},
		{"type_newline", EventEnvelope{Source: "app", EventType: "order.created\nfake"}},
		{"type_control", EventEnvelope{Source: "app", EventType: "order\x00created"}},
		{"type_space", EventEnvelope{Source: "app", EventType: "order created"}},
		{"dedupe_too_long", EventEnvelope{Source: "app", EventType: "ok", DedupeKey: strings.Repeat("d", maxDedupeKeyBytes+1)}},
		{"dedupe_newline", EventEnvelope{Source: "app", EventType: "ok", DedupeKey: "k1\nk2"}},
		{"dedupe_cr", EventEnvelope{Source: "app", EventType: "ok", DedupeKey: "k1\rk2"}},
	}
	for _, tc := range badCases {
		if err := tc.env.Normalize(); err == nil {
			t.Fatalf("case %s: expected Normalize error, got nil", tc.name)
		}
	}

	// 3. HTTP /v1/emit rejects invalid envelope with 400 Bad Request.
	home := t.TempDir()
	disp := newMockDispatcher()
	_, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	for _, tc := range badCases {
		body, _ := json.Marshal(tc.env)
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/emit", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("case %s: POST /v1/emit: %v", tc.name, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("case %s: expected HTTP 400, got %d", tc.name, resp.StatusCode)
		}
	}

	// 4. cmdAdd rejects invalid --source.
	if err := cmdAdd([]string{"--home", home, "--source", "bad source", "--new-conversation", "--prompt", "hi"}); err == nil {
		t.Fatalf("expected cmdAdd to reject --source with whitespace")
	}

	// 5. RenderEventPrompt guards unnormalized oversized/newline identifiers.
	rendered := RenderEventPrompt(Rule{ID: "r1", Prompt: "{{event.source}}|{{event.type}}"}, EventEnvelope{
		Source:    "bad\n" + strings.Repeat("x", 200),
		EventType: "evt\r\n" + strings.Repeat("y", 200),
	}, time.Now())
	if strings.ContainsAny(rendered, "\r\n") {
		t.Fatalf("expected RenderEventPrompt to strip newlines from source/event_type, got %q", rendered)
	}
}
