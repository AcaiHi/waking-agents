package proto

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReadConfigValidAndDefaults(t *testing.T) {
	input := `{"protocol_version":1,"rule_id":"  r-100  ","source":"  GitHub  ","on":["pr.opened"],"filter":{"repo":"AcaiHi/waking-agents"},"config":{"poll_interval":"15s"},"secret_env":"GITHUB_TOKEN","secret":"example-secret-value"}` + "\nignored second line\n"
	cfg, err := ReadConfig(strings.NewReader(input))
	if err != nil {
		t.Fatalf("ReadConfig valid failed: %v", err)
	}
	if cfg.ProtocolVersion != 1 {
		t.Fatalf("ProtocolVersion = %d, want 1", cfg.ProtocolVersion)
	}
	if cfg.RuleID != "r-100" {
		t.Fatalf("RuleID = %q, want r-100", cfg.RuleID)
	}
	if cfg.Source != "github" {
		t.Fatalf("Source = %q, want github", cfg.Source)
	}
	if cfg.Filter["repo"] != "AcaiHi/waking-agents" {
		t.Fatalf("Filter mismatch: %+v", cfg.Filter)
	}
	if cfg.SecretEnv != "GITHUB_TOKEN" || cfg.Secret != "example-secret-value" {
		t.Fatalf("Secret fields mismatch: env=%q secret=%q", cfg.SecretEnv, cfg.Secret)
	}

	// protocol_version omitted (0) defaults to ProtocolVersion (1), EOF without trailing newline works.
	cfgNoNL, err := ReadConfig(strings.NewReader(`{"rule_id":"r-eof","source":"gcs"}`))
	if err != nil {
		t.Fatalf("ReadConfig without newline failed: %v", err)
	}
	if cfgNoNL.ProtocolVersion != ProtocolVersion || cfgNoNL.RuleID != "r-eof" || cfgNoNL.Source != "gcs" {
		t.Fatalf("unexpected cfgNoNL: %+v", cfgNoNL)
	}
}

func TestReadConfigErrors(t *testing.T) {
	if _, err := ReadConfig(nil); err == nil {
		t.Fatalf("expected error for nil reader")
	}
	if _, err := ReadConfig(strings.NewReader("   \n")); err == nil {
		t.Fatalf("expected error for empty stdin")
	}
	if _, err := ReadConfig(strings.NewReader("{not-json\n")); err == nil {
		t.Fatalf("expected error for invalid JSON")
	}
	if _, err := ReadConfig(strings.NewReader(`{"protocol_version":99,"rule_id":"r1","source":"github"}` + "\n")); err == nil {
		t.Fatalf("expected error for unsupported protocol_version")
	}

	oversized := bytes.Repeat([]byte("a"), MaxConfigLineBytes+16)
	if _, err := ReadConfig(bytes.NewReader(oversized)); err == nil {
		t.Fatalf("expected error for oversized config line")
	}
}

func TestWriteEventValidationNormalizationAndConcurrency(t *testing.T) {
	if err := WriteEvent(nil, nil, EventEnvelope{Source: "github", EventType: "pr.opened"}); err == nil {
		t.Fatalf("expected error for nil writer")
	}
	var buf bytes.Buffer
	if err := WriteEvent(&buf, nil, EventEnvelope{EventType: "pr.opened"}); err == nil {
		t.Fatalf("expected error for missing source")
	}
	if err := WriteEvent(&buf, nil, EventEnvelope{Source: "github"}); err == nil {
		t.Fatalf("expected error for missing event_type")
	}

	buf.Reset()
	err := WriteEvent(&buf, nil, EventEnvelope{
		Source:    "  GitHub ",
		EventType: " PR.Opened ",
		DedupeKey: "gh:AcaiHi/waking-agents:pr:1",
		Actor:     "contributor",
		Title:     "Add feature",
		URL:       "https://github.com/AcaiHi/waking-agents/pull/1",
		Summary:   "Opened PR #1",
		Payload:   json.RawMessage(`{"number":1}`),
		Meta:      map[string]any{"repo": "AcaiHi/waking-agents"},
	})
	if err != nil {
		t.Fatalf("WriteEvent failed: %v", err)
	}

	rawLine := buf.String()
	if !strings.HasSuffix(rawLine, "\n") || strings.Count(rawLine, "\n") != 1 {
		t.Fatalf("expected single NDJSON line, got %q", rawLine)
	}
	var decoded EventEnvelope
	if err := json.Unmarshal([]byte(strings.TrimSpace(rawLine)), &decoded); err != nil {
		t.Fatalf("unmarshal written event: %v", err)
	}
	if !strings.HasPrefix(decoded.ID, "evt_") || len(decoded.ID) <= 4 {
		t.Fatalf("expected auto evt_ ID, got %q", decoded.ID)
	}
	if decoded.Source != "github" || decoded.EventType != "pr.opened" {
		t.Fatalf("expected lowercase normalized source/event_type, got %+v", decoded)
	}
	if _, err := time.Parse(time.RFC3339, decoded.Timestamp); err != nil {
		t.Fatalf("expected valid RFC3339 timestamp, got %q (%v)", decoded.Timestamp, err)
	}

	// Concurrent writes guarded by mu must remain valid single-line JSON entries under -race.
	var out syncSafeBuffer
	var mu sync.Mutex
	var wg sync.WaitGroup
	const workers = 16
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = WriteEvent(&out, &mu, EventEnvelope{
				Source:    "gcs",
				EventType: "object.updated",
				Title:     "submissions.json",
				Meta:      map[string]any{"idx": idx},
			})
		}(i)
	}
	wg.Wait()

	scanner := bufio.NewScanner(bytes.NewReader(out.Bytes()))
	count := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev EventEnvelope
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("corrupted concurrent NDJSON line %q: %v", line, err)
		}
		count++
	}
	if count != workers {
		t.Fatalf("expected %d NDJSON lines, got %d", workers, count)
	}
}

type syncSafeBuffer struct {
	buf bytes.Buffer
}

func (s *syncSafeBuffer) Write(p []byte) (int, error) {
	return s.buf.Write(p)
}

func (s *syncSafeBuffer) Bytes() []byte {
	return s.buf.Bytes()
}

func TestWatchStdinEOFCancelsOnClose(t *testing.T) {
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		WatchStdinEOF(pr, cancel)
		close(done)
	}()

	// Write bytes while keeping stdin open: context must remain active.
	if _, err := pw.Write([]byte("keepalive\n")); err != nil {
		t.Fatalf("write pipe: %v", err)
	}
	select {
	case <-ctx.Done():
		t.Fatalf("context cancelled before stdin EOF")
	case <-time.After(60 * time.Millisecond):
	}

	// Close stdin writer: WatchStdinEOF must cancel context and exit promptly.
	if err := pw.Close(); err != nil {
		t.Fatalf("close pipe writer: %v", err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for WatchStdinEOF to cancel context on EOF")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("WatchStdinEOF goroutine did not exit")
	}

	// Edge cases: nil reader cancels immediately; nil cancel is a safe no-op.
	ctxNil, cancelNil := context.WithCancel(context.Background())
	WatchStdinEOF(nil, cancelNil)
	select {
	case <-ctxNil.Done():
	default:
		t.Fatalf("expected nil reader to cancel immediately")
	}
	WatchStdinEOF(strings.NewReader(""), nil)
}

func TestHelpersMatchOnAndConfigParsing(t *testing.T) {
	if !MatchOn(nil, "anything") || !MatchOn([]string{"*"}, "pr.opened") {
		t.Fatalf("empty or '*' MatchOn should match")
	}
	if !MatchOn([]string{"pr.*"}, "PR.MERGED") || MatchOn([]string{"pr.*"}, "issue.opened") {
		t.Fatalf("wildcard prefix MatchOn mismatch")
	}
	if !MatchOn([]string{"object.created", "object.updated"}, "object.updated") {
		t.Fatalf("exact MatchOn mismatch")
	}

	cfg := map[string]any{
		"api_base":     " https://example.test ",
		"emit_initial": "true",
		"poll_str":     "250ms",
		"poll_float":   1.5,
		"bad_dur":      "-5s",
	}
	if got := ConfigString(cfg, "api_base", "def"); got != "https://example.test" {
		t.Fatalf("ConfigString = %q", got)
	}
	if got := ConfigString(cfg, "missing", "def"); got != "def" {
		t.Fatalf("ConfigString default = %q", got)
	}
	if !ConfigBool(cfg, "emit_initial", false) || ConfigBool(cfg, "missing", false) {
		t.Fatalf("ConfigBool mismatch")
	}
	if d, err := ConfigDuration(cfg, "poll_str", time.Second); err != nil || d != 250*time.Millisecond {
		t.Fatalf("ConfigDuration string got (%v, %v)", d, err)
	}
	if d, err := ConfigDuration(cfg, "poll_float", time.Second); err != nil || d != 1500*time.Millisecond {
		t.Fatalf("ConfigDuration float got (%v, %v)", d, err)
	}
	if _, err := ConfigDuration(cfg, "bad_dur", time.Second); err == nil {
		t.Fatalf("expected error for negative duration")
	}
}
