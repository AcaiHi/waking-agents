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

func startEventReader(r io.Reader) (<-chan proto.EventEnvelope, <-chan error) {
	events := make(chan proto.EventEnvelope, 32)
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

func readOneEvent(t *testing.T, ch <-chan proto.EventEnvelope, timeout time.Duration) proto.EventEnvelope {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatalf("event channel closed unexpectedly")
		}
		return ev
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for GCS event")
		return proto.EventEnvelope{}
	}
}

func assertNoEvent(t *testing.T, ch <-chan proto.EventEnvelope, wait time.Duration) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("expected no event, but received %+v", ev)
		}
	case <-time.After(wait):
	}
}

func TestGCSConnectorBaselineLifecycleDedupeKeyAndStdinEOF(t *testing.T) {
	var mu sync.Mutex
	var pollStep atomic.Int32
	var authHeader string
	var seenPrefix string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		authHeader = r.Header.Get("Authorization")
		seenPrefix = r.URL.Query().Get("prefix")
		mu.Unlock()

		if r.URL.Path != "/storage/v1/b/my-bucket/o" {
			http.NotFound(w, r)
			return
		}

		pageToken := r.URL.Query().Get("pageToken")
		step := pollStep.Load()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case step == 0 || step == 1:
			// Step 0 (initial baseline) and Step 1 (unchanged poll): same object & generation/metageneration.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"name":           "submissions.json",
						"bucket":         "my-bucket",
						"generation":     "100",
						"metageneration": "1",
						"size":           "256",
						"contentType":    "application/json",
						"timeCreated":    "2026-12-13T10:00:00Z",
						"updated":        "2026-12-13T10:00:00Z",
					},
				},
			})
		case step == 2:
			// Generation changed -> object.updated.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"name":           "submissions.json",
						"bucket":         "my-bucket",
						"generation":     "101",
						"metageneration": "1",
						"size":           "512",
						"contentType":    "application/json",
						"updated":        "2026-12-13T10:05:00Z",
					},
				},
			})
		case step == 3:
			// Metageneration changed -> object.updated.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"name":           "submissions.json",
						"bucket":         "my-bucket",
						"generation":     "101",
						"metageneration": "2",
						"size":           "512",
						"contentType":    "application/json",
						"updated":        "2026-12-13T10:06:00Z",
					},
				},
			})
		default:
			// Paginated response introducing a brand new object -> object.created.
			if pageToken == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextPageToken": "page-2",
					"items": []map[string]any{
						{
							"name":           "submissions.json",
							"bucket":         "my-bucket",
							"generation":     "101",
							"metageneration": "2",
							"updated":        "2026-12-13T10:06:00Z",
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"name":           "submissions.json.bak",
						"bucket":         "my-bucket",
						"generation":     "200",
						"metageneration": "1",
						"updated":        "2026-12-13T10:07:00Z",
					},
				},
			})
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderr safeBuffer
	eventsCh, scanErrCh := startEventReader(stdoutR)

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
		RuleID:          "r-gcs-1",
		Source:          "gcs",
		On:              []string{"object.created", "object.updated"},
		Filter: map[string]string{
			"bucket": "my-bucket",
			"object": "submissions.json",
		},
		Config: map[string]any{
			"api_base":      srv.URL,
			"poll_interval": "35ms",
			"emit_initial":  false,
		},
		SecretEnv: "GCS_TOKEN",
		Secret:    "synthetic-gcs-token",
	})
	if _, err := stdinW.Write(append(cfgLine, '\n')); err != nil {
		t.Fatalf("write config line: %v", err)
	}

	// Step 0 (baseline) & Step 1 (unchanged): must emit nothing.
	time.Sleep(80 * time.Millisecond)
	pollStep.Store(1)
	assertNoEvent(t, eventsCh, 100*time.Millisecond)

	mu.Lock()
	gotAuth := authHeader
	gotPrefix := seenPrefix
	mu.Unlock()
	if gotAuth != "Bearer synthetic-gcs-token" {
		t.Fatalf("Authorization header = %q, want Bearer synthetic-gcs-token", gotAuth)
	}
	if gotPrefix != "submissions.json" {
		t.Fatalf("prefix query = %q, want submissions.json", gotPrefix)
	}

	// Step 2: generation 100 -> 101 emits object.updated.
	pollStep.Store(2)
	ev1 := readOneEvent(t, eventsCh, 2*time.Second)
	if ev1.Source != "gcs" || ev1.EventType != "object.updated" {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}
	if ev1.DedupeKey != "gcs:my-bucket/submissions.json:101:1" {
		t.Fatalf("ev1.DedupeKey = %q, want gcs:my-bucket/submissions.json:101:1", ev1.DedupeKey)
	}
	if ev1.Title != "gs://my-bucket/submissions.json" {
		t.Fatalf("ev1.Title = %q", ev1.Title)
	}

	// Step 3: metageneration 1 -> 2 emits object.updated.
	pollStep.Store(3)
	ev2 := readOneEvent(t, eventsCh, 2*time.Second)
	if ev2.EventType != "object.updated" || ev2.DedupeKey != "gcs:my-bucket/submissions.json:101:2" {
		t.Fatalf("unexpected ev2: %+v", ev2)
	}

	// Step 4: new paginated object emits object.created.
	pollStep.Store(4)
	ev3 := readOneEvent(t, eventsCh, 2*time.Second)
	if ev3.EventType != "object.created" || ev3.DedupeKey != "gcs:my-bucket/submissions.json.bak:200:1" {
		t.Fatalf("unexpected ev3: %+v", ev3)
	}

	// Close stdin -> connector must exit cleanly with nil error.
	if err := stdinW.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Run returned error on stdin EOF: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for GCS connector exit on stdin EOF")
	}
	if err := <-scanErrCh; err != nil {
		t.Fatalf("stdout scan error: %v", err)
	}
}

func TestGCSConnectorEmitInitialAndExactObjectAndValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"name":           "submissions.json",
					"bucket":         "my-bucket",
					"generation":     10,
					"metageneration": 1,
				},
				{
					"name":           "submissions.json.tmp",
					"bucket":         "my-bucket",
					"generation":     11,
					"metageneration": 1,
				},
			},
		})
	}))
	defer srv.Close()

	// Missing bucket must fail cleanly.
	if err := Run(context.Background(), strings.NewReader(`{"rule_id":"r1","source":"gcs"}`+"\n"), io.Discard, io.Discard); err == nil {
		t.Fatalf("expected error when filter.bucket is missing")
	}

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	eventsCh, scanErrCh := startEventReader(stdoutR)

	runErrCh := make(chan error, 1)
	go func() {
		err := Run(context.Background(), stdinR, stdoutW, io.Discard)
		_ = stdoutW.Close()
		runErrCh <- err
	}()

	cfgLine, _ := json.Marshal(proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-gcs-init",
		Source:          "gcs",
		On:              []string{"object.created"},
		Filter: map[string]string{
			"bucket": "my-bucket",
			"object": "submissions.json",
		},
		Config: map[string]any{
			"api_base":      srv.URL,
			"poll_interval": "50ms",
			"emit_initial":  true,
			"exact_object":  true,
		},
	})
	_, _ = stdinW.Write(append(cfgLine, '\n'))

	ev := readOneEvent(t, eventsCh, 2*time.Second)
	if ev.EventType != "object.created" || ev.DedupeKey != "gcs:my-bucket/submissions.json:10:1" {
		t.Fatalf("unexpected initial event: %+v", ev)
	}
	assertNoEvent(t, eventsCh, 90*time.Millisecond)

	_ = stdinW.Close()
	if err := <-runErrCh; err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if err := <-scanErrCh; err != nil {
		t.Fatalf("scan error: %v", err)
	}
}

func TestGCSConnectorPrefixFilterMatchesObjects(t *testing.T) {
	var mu sync.Mutex
	var gotPrefixes []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPrefixes = append(gotPrefixes, r.URL.Query().Get("prefix"))
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"name":           "dir/sub/file1.json",
					"bucket":         "my-bucket",
					"generation":     "301",
					"metageneration": "1",
					"updated":        "2026-12-13T12:00:00Z",
				},
				{
					"name":           "other/ignored.json",
					"bucket":         "my-bucket",
					"generation":     "302",
					"metageneration": "1",
					"updated":        "2026-12-13T12:00:00Z",
				},
			},
		})
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	eventsCh, scanErrCh := startEventReader(stdoutR)

	runErrCh := make(chan error, 1)
	go func() {
		err := Run(context.Background(), stdinR, stdoutW, io.Discard)
		_ = stdoutW.Close()
		runErrCh <- err
	}()

	cfgLine, _ := json.Marshal(proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-gcs-prefix",
		Source:          "gcs",
		On:              []string{"object.created"},
		Filter: map[string]string{
			"bucket": "my-bucket",
			"prefix": "dir/",
		},
		Config: map[string]any{
			"api_base":      srv.URL,
			"poll_interval": "50ms",
			"emit_initial":  true,
		},
	})
	if _, err := stdinW.Write(append(cfgLine, '\n')); err != nil {
		t.Fatalf("write config: %v", err)
	}

	ev := readOneEvent(t, eventsCh, 2*time.Second)
	if ev.EventType != "object.created" || ev.DedupeKey != "gcs:my-bucket/dir/sub/file1.json:301:1" {
		t.Fatalf("unexpected prefix-matched event: %+v", ev)
	}
	if gotObj, _ := ev.Meta["object"].(string); gotObj != "dir/sub/file1.json" {
		t.Fatalf("expected meta.object=dir/sub/file1.json, got %v", ev.Meta["object"])
	}
	assertNoEvent(t, eventsCh, 90*time.Millisecond)

	mu.Lock()
	prefixesCopy := append([]string(nil), gotPrefixes...)
	mu.Unlock()
	if len(prefixesCopy) == 0 || prefixesCopy[0] != "dir/" {
		t.Fatalf("expected GCS query prefix=dir/, got %v", prefixesCopy)
	}

	_ = stdinW.Close()
	if err := <-runErrCh; err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if err := <-scanErrCh; err != nil {
		t.Fatalf("scan error: %v", err)
	}
}
