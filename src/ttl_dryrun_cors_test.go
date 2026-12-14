package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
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

	// Zero or negative --expires-in must fail.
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

	// Valid --expires-in and --until persist RFC3339 expires_at.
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

	// Add one short-lived repeat rule (expires in 900ms) and one long-lived active repeat rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-short-ttl",
		"--source", "moocs",
		"--on", "video.paused",
		"--repeat",
		"--cooldown", "0s",
		"--dedupe-window", "0s",
		"--expires-in", "900ms",
		"--session", "s-ttl",
		"--prompt", "short {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-short-ttl: %v", err)
	}
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-long-ttl",
		"--source", "moocs",
		"--on", "video.ended",
		"--repeat",
		"--expires-in", "2h",
		"--session", "s-ttl",
		"--prompt", "long {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-long-ttl: %v", err)
	}
	waitForActiveRules(t, addr, token, 2)

	// Before expiry, r-short-ttl dispatches normally.
	code, raw := postEmitJSON(t, addr, token, []byte(`{"source":"moocs","event_type":"video.paused","title":"before-expiry"}`))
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

	// Wait until daemon auto-disables the expired rule.
	deadline := time.Now().Add(4 * time.Second)
	expiredDisabled := false
	for time.Now().Before(deadline) {
		rf, err := store.LoadRules()
		if err == nil {
			for _, r := range rf.Rules {
				if r.ID == "r-short-ttl" && !r.Enabled && r.LastStatus == "expired" {
					expiredDisabled = true
					break
				}
			}
		}
		if expiredDisabled {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !expiredDisabled {
		t.Fatalf("expected daemon to auto-disable expired rule r-short-ttl with last_status=expired")
	}

	// After expiry, emitting matching event must NOT trigger r-short-ttl.
	code, raw = postEmitJSON(t, addr, token, []byte(`{"source":"moocs","event_type":"video.paused","title":"after-expiry"}`))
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

	// Re-enabling an expired rule must fail with a clear error.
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

func TestEmitDryRunZeroSideEffectsAndDiagnostics(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// 1. Matching once-rule (verifies dry-run does NOT consume --once or dedupe cache).
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-match",
		"--name", "Video Ended Watcher",
		"--source", "moocs",
		"--on", "video.ended",
		"--filter", "course=10149174",
		"--once",
		"--dedupe-window", "60s",
		"--session", "s-dry",
		"--prompt", "Done: {{event.title}} ({{event.meta.pct}}%)",
	}); err != nil {
		t.Fatalf("add r-match: %v", err)
	}
	// 2. Non-matching event_type rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wrong-type",
		"--source", "moocs",
		"--on", "video.paused",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "paused",
	}); err != nil {
		t.Fatalf("add r-wrong-type: %v", err)
	}
	// 3. Non-matching filter rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wrong-filter",
		"--source", "moocs",
		"--on", "video.ended",
		"--filter", "course=99999999",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "other course",
	}); err != nil {
		t.Fatalf("add r-wrong-filter: %v", err)
	}
	// 4. Disabled same-source rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-disabled",
		"--source", "moocs",
		"--on", "video.ended",
		"--repeat",
		"--session", "s-dry",
		"--prompt", "disabled",
	}); err != nil {
		t.Fatalf("add r-disabled: %v", err)
	}
	if err := cmdSetEnabled([]string{"--home", home, "r-disabled"}, false); err != nil {
		t.Fatalf("disable r-disabled: %v", err)
	}

	waitForActiveRules(t, addr, token, 3)

	// Dry-run single event via CLI.
	var stdout, stderr bytes.Buffer
	err := cmdEmitWithIO([]string{
		"--home", home,
		"--source", "moocs",
		"--type", "video.ended",
		"--title", "Security Training",
		"--dedupe-key", "dry-key-1",
		"--meta", "course=10149174,pct=100",
		"--dry-run",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("cmdEmitWithIO --dry-run failed: %v (stderr=%s)", err, stderr.String())
	}

	var dryResp IngestResponse
	if err := json.Unmarshal(stdout.Bytes(), &dryResp); err != nil {
		t.Fatalf("decode dry-run JSON: %v (out=%s)", err, stdout.String())
	}
	if !dryResp.DryRun {
		t.Fatalf("expected dry_run=true, got %+v", dryResp)
	}
	if dryResp.MatchedRules != 1 || len(dryResp.Results) != 1 {
		t.Fatalf("expected 1 matched rule, got %+v", dryResp)
	}
	r0 := dryResp.Results[0]
	if r0.RuleID != "r-match" || r0.Status != EventStatusWouldDispatch {
		t.Fatalf("unexpected dry-run match result: %+v", r0)
	}
	if r0.RenderedPrompt != "Done: Security Training (100%)" {
		t.Fatalf("unexpected rendered_prompt: %q", r0.RenderedPrompt)
	}

	// Verify skipped diagnostics explain all 3 non-matching same-source rules.
	skipReasons := map[string]string{}
	for _, s := range dryResp.Skipped {
		skipReasons[s.RuleID] = s.Reason
	}
	if !strings.Contains(skipReasons["r-wrong-type"], "did not match on") {
		t.Fatalf("expected event_type mismatch reason for r-wrong-type, got %q", skipReasons["r-wrong-type"])
	}
	if !strings.Contains(skipReasons["r-wrong-filter"], "course=") {
		t.Fatalf("expected filter mismatch reason for r-wrong-filter, got %q", skipReasons["r-wrong-filter"])
	}
	if !strings.Contains(skipReasons["r-disabled"], "disabled") {
		t.Fatalf("expected disabled reason for r-disabled, got %q", skipReasons["r-disabled"])
	}

	// Zero side effects: no dispatch, no event logs, rule still enabled with 0 triggers.
	if calls := len(mockCallsSnapshot(disp)); calls != 0 {
		t.Fatalf("dry-run must not dispatch, got %d calls", calls)
	}
	logs, err := store.ReadEventLogs(10)
	if err != nil {
		t.Fatalf("ReadEventLogs: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("dry-run must not append event logs, got %d", len(logs))
	}

	// Real emit with the SAME dedupe_key must still succeed (proving dry-run did NOT pollute DedupeCache).
	stdout.Reset()
	stderr.Reset()
	err = cmdEmitWithIO([]string{
		"--home", home,
		"--source", "moocs",
		"--type", "video.ended",
		"--title", "Security Training",
		"--dedupe-key", "dry-key-1",
		"--meta", "course=10149174,pct=100",
		"--json",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("real emit after dry-run failed: %v", err)
	}
	var realResp IngestResponse
	if err := json.Unmarshal(stdout.Bytes(), &realResp); err != nil {
		t.Fatalf("decode real emit JSON: %v", err)
	}
	if realResp.MatchedRules != 1 || realResp.Results[0].Status != EventStatusDispatched {
		t.Fatalf("expected real emit to dispatch after dry-run, got %+v", realResp)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected 1 dispatch after real emit, got %d", calls)
	}

	// Also verify --stdin --dry-run works without dispatching.
	stdout.Reset()
	stderr.Reset()
	ndjson := "{\"source\":\"moocs\",\"event_type\":\"video.paused\",\"title\":\"line1\"}\n"
	err = cmdEmitWithIO([]string{
		"--home", home,
		"--stdin",
		"--dry-run",
		"--json",
	}, strings.NewReader(ndjson), &stdout, &stderr)
	if err != nil {
		t.Fatalf("stdin dry-run failed: %v (stderr=%s)", err, stderr.String())
	}
	var stdinResp IngestResponse
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &stdinResp); err != nil {
		t.Fatalf("decode stdin dry-run JSON: %v", err)
	}
	if !stdinResp.DryRun || stdinResp.MatchedRules != 1 || stdinResp.Results[0].RuleID != "r-wrong-type" || stdinResp.Results[0].Status != EventStatusWouldDispatch {
		t.Fatalf("unexpected stdin dry-run response: %+v", stdinResp)
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("stdin dry-run must not dispatch, got %d total calls", calls)
	}
}

func TestWebhookCORSOriginValidation(t *testing.T) {
	home := t.TempDir()

	// Reject wildcard, null, paths, queries, userinfo, invalid schemes, and control chars.
	invalidOrigins := []string{
		"*",
		"null",
		"https://example.com/path",
		"https://example.com?q=1",
		"https://example.com#frag",
		"https://user:pass@example.com",
		"ftp://example.com",
		"javascript:alert(1)",
		"https://example.com\r\nX-Injected: 1",
		"not-a-url",
	}
	for _, bad := range invalidOrigins {
		if _, err := validateAndNormalizeOrigin(bad); err == nil {
			t.Fatalf("expected origin %q to be rejected", bad)
		}
	}

	// Accept and normalize valid explicit origins.
	validCases := map[string]string{
		"HTTPS://Example.COM/":               "https://example.com",
		"http://localhost:3000":              "http://localhost:3000",
		"chrome-extension://abcdefghijklmnop": "chrome-extension://abcdefghijklmnop",
		"moz-extension://1234-5678":          "moz-extension://1234-5678",
	}
	for input, want := range validCases {
		got, err := validateAndNormalizeOrigin(input)
		if err != nil {
			t.Fatalf("expected origin %q to be valid, got err: %v", input, err)
		}
		if got != want {
			t.Fatalf("normalize(%q) = %q, want %q", input, got, want)
		}
	}

	// Passing --webhook-cors-origin without --webhook must fail.
	if err := cmdAdd([]string{
		"--home", home,
		"--source", "browser",
		"--session", "s-cors",
		"--prompt", "test",
		"--webhook-cors-origin", "https://example.com",
	}); err == nil || !strings.Contains(err.Error(), "--webhook is required") {
		t.Fatalf("expected --webhook required error, got %v", err)
	}
}

func TestWebhookCORSPreflightAndPNAEnforcement(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	t.Setenv("TEST_WH_CORS_TOKEN", "cors-secret-token-123")

	_, _, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	// Rule 1: Webhook without CORS configured (default fail-closed for browser preflight).
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wh-nocors",
		"--source", "app",
		"--on", "ping",
		"--repeat",
		"--webhook",
		"--webhook-token-env", "TEST_WH_CORS_TOKEN",
		"--session", "s-cors",
		"--prompt", "nocors {{event.type}}",
	}); err != nil {
		t.Fatalf("add r-wh-nocors: %v", err)
	}

	// Rule 2: Webhook with explicit CORS/PNA whitelist and custom signature header.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wh-cors",
		"--source", "browser",
		"--on", "video.ended",
		"--repeat",
		"--webhook",
		"--webhook-token-env", "TEST_WH_CORS_TOKEN",
		"--webhook-sig-header", "X-Custom-Sig",
		"--webhook-cors-origin", "HTTPS://App.Example.com/",
		"--webhook-cors-origin", "chrome-extension://ext12345",
		"--session", "s-cors",
		"--prompt", "cors {{event.title}}",
	}); err != nil {
		t.Fatalf("add r-wh-cors: %v", err)
	}

	// Rule 3: Expired webhook rule (must return 404 for both OPTIONS and POST).
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-wh-expired",
		"--source", "browser",
		"--on", "video.ended",
		"--repeat",
		"--expires-in", "200ms",
		"--webhook",
		"--webhook-token-env", "TEST_WH_CORS_TOKEN",
		"--webhook-cors-origin", "https://app.example.com",
		"--session", "s-cors",
		"--prompt", "expired",
	}); err != nil {
		t.Fatalf("add r-wh-expired: %v", err)
	}

	client := &http.Client{Timeout: 5 * time.Second}

	doReq := func(method, path string, headers map[string]string, body []byte) (*http.Response, []byte) {
		t.Helper()
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, "http://"+whAddr+path, reader)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp, raw
	}

	// 1. Default rule without CORS rejects OPTIONS preflight with 403 and no ACAO header.
	resp, _ := doReq(http.MethodOptions, "/v1/webhooks/r-wh-nocors", map[string]string{
		"Origin":                                 "https://app.example.com",
		"Access-Control-Request-Method":          "POST",
		"Access-Control-Request-Private-Network": "true",
	}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for OPTIONS on non-CORS rule, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("unexpected ACAO header on non-CORS rule: %q", resp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 2. Whitelisted origin OPTIONS preflight returns 204 with exact ACAO, PNA, and custom sig header.
	resp, _ = doReq(http.MethodOptions, "/v1/webhooks/r-wh-cors", map[string]string{
		"Origin":                                 "https://app.example.com",
		"Access-Control-Request-Method":          "POST",
		"Access-Control-Request-Headers":         "authorization, content-type",
		"Access-Control-Request-Private-Network": "true",
	}, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for whitelisted OPTIONS preflight, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Fatalf("ACAO = %q, want https://app.example.com", got)
	}
	if got := resp.Header.Get("Access-Control-Allow-Private-Network"); got != "true" {
		t.Fatalf("ACAPN = %q, want true", got)
	}
	allowHeaders := resp.Header.Get("Access-Control-Allow-Headers")
	if !strings.Contains(allowHeaders, "Authorization") || !strings.Contains(allowHeaders, "X-Custom-Sig") {
		t.Fatalf("expected Authorization and X-Custom-Sig in Allow-Headers, got %q", allowHeaders)
	}

	// 3. Disallowed origin OPTIONS preflight returns 403 and no ACAO.
	resp, _ = doReq(http.MethodOptions, "/v1/webhooks/r-wh-cors", map[string]string{
		"Origin":                        "https://evil.example.com",
		"Access-Control-Request-Method": "POST",
	}, nil)
	if resp.StatusCode != http.StatusForbidden || resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected 403 without ACAO for evil origin preflight, got status=%d acao=%q", resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 4. Disallowed origin POST even with valid Bearer token is blocked fail-closed with 403.
	body := []byte(`{"event_type":"video.ended","title":"training"}`)
	resp, _ = doReq(http.MethodPost, "/v1/webhooks/r-wh-cors", map[string]string{
		"Content-Type":  "application/json",
		"Origin":        "https://evil.example.com",
		"Authorization": "Bearer cors-secret-token-123",
	}, body)
	if resp.StatusCode != http.StatusForbidden || resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected 403 without ACAO for evil origin POST, got status=%d acao=%q", resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"))
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 0 {
		t.Fatalf("disallowed origin POST must not dispatch, got %d calls", calls)
	}

	// 5. Whitelisted origin POST with wrong token returns 401 WITH ACAO so caller can inspect error.
	resp, _ = doReq(http.MethodPost, "/v1/webhooks/r-wh-cors", map[string]string{
		"Content-Type":  "application/json",
		"Origin":        "https://app.example.com",
		"Authorization": "Bearer wrong-token",
	}, body)
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("expected 401 with ACAO for whitelisted origin wrong token, got status=%d acao=%q", resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 6. Whitelisted origin POST with valid token succeeds with 200, ACAO, and dispatches.
	resp, raw := doReq(http.MethodPost, "/v1/webhooks/r-wh-cors", map[string]string{
		"Content-Type":  "application/json",
		"Origin":        "https://app.example.com",
		"Authorization": "Bearer cors-secret-token-123",
	}, body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("expected 200 with ACAO for valid whitelisted POST, got status=%d acao=%q body=%s", resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"), string(raw))
	}
	if calls := len(mockCallsSnapshot(disp)); calls != 1 {
		t.Fatalf("expected 1 dispatch from whitelisted browser webhook POST, got %d", calls)
	}

	// 7. Expired webhook rule returns 404 after TTL elapses.
	time.Sleep(350 * time.Millisecond)
	resp, _ = doReq(http.MethodOptions, "/v1/webhooks/r-wh-expired", map[string]string{
		"Origin": "https://app.example.com",
	}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for expired webhook rule OPTIONS, got %d", resp.StatusCode)
	}
	resp, _ = doReq(http.MethodPost, "/v1/webhooks/r-wh-expired", map[string]string{
		"Content-Type":  "application/json",
		"Origin":        "https://app.example.com",
		"Authorization": "Bearer cors-secret-token-123",
	}, body)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for expired webhook rule POST, got %d", resp.StatusCode)
	}
}
