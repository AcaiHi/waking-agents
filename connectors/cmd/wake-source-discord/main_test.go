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

	"github.com/coder/websocket"

	"wake-connectors/internal/proto"
)

type safeBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

type gwFrame struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d,omitempty"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
}

func wsSendJSON(ctx context.Context, conn *websocket.Conn, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

func startDiscordEventReader(r io.Reader) (<-chan proto.EventEnvelope, <-chan error) {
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

func collectDiscordEvents(t *testing.T, ch <-chan proto.EventEnvelope, count int, timeout time.Duration) []proto.EventEnvelope {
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

func assertNoMoreDiscordEvents(t *testing.T, ch <-chan proto.EventEnvelope, wait time.Duration) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("unexpected extra event emitted: %+v", ev)
		}
	case <-time.After(wait):
	}
}

func writeRuleConfigLine(t *testing.T, w io.Writer, cfg proto.RuleConfig) {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal RuleConfig: %v", err)
	}
	b = append(b, '\n')
	if _, err := w.Write(b); err != nil {
		t.Fatalf("write RuleConfig to stdin pipe: %v", err)
	}
}

func toWSURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func TestDiscordGatewayLifecycleFiltersAndAntiSelfTrigger(t *testing.T) {
	const testToken = "discord-synthetic-bot-token"
	const selfBotID = "bot-self-1"

	var mu sync.Mutex
	var identifiedToken string
	var identifiedIntents int
	var heartbeatCount atomic.Int32
	var ackSentCount atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		ctx := r.Context()
		if err := wsSendJSON(ctx, conn, map[string]any{
			"op": 10,
			"d":  map[string]any{"heartbeat_interval": 45},
		}); err != nil {
			return
		}

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var frame gwFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}

			switch frame.Op {
			case 1: // Heartbeat
				heartbeatCount.Add(1)
				if err := wsSendJSON(ctx, conn, map[string]any{"op": 11}); err != nil {
					return
				}
				ackSentCount.Add(1)

			case 2: // Identify
				var ident struct {
					Token   string `json:"token"`
					Intents int    `json:"intents"`
				}
				_ = json.Unmarshal(frame.D, &ident)
				mu.Lock()
				identifiedToken = ident.Token
				identifiedIntents = ident.Intents
				mu.Unlock()

				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0,
					"t":  "READY",
					"s":  1,
					"d": map[string]any{
						"session_id":         "sess-gw-1",
						"resume_gateway_url": toWSURL(srv.URL),
						"user": map[string]any{
							"id":       selfBotID,
							"username": "wake-bot",
							"bot":      true,
						},
					},
				}); err != nil {
					return
				}

				dispatches := []map[string]any{
					// 1. Dropped: author.bot == true
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 2,
						"d": map[string]any{
							"id": "msg-bot", "channel_id": "chan-1", "guild_id": "guild-1",
							"content":   "deploy automated bot notice",
							"timestamp": "2026-12-13T11:00:01Z",
							"author":    map[string]any{"id": "other-bot", "username": "relay-bot", "bot": true},
						},
					},
					// 2. Dropped: author.id == self_bot_id (even if bot flag false)
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 3,
						"d": map[string]any{
							"id": "msg-self", "channel_id": "chan-1", "guild_id": "guild-1",
							"content":   "deploy self echo message",
							"timestamp": "2026-12-13T11:00:02Z",
							"author":    map[string]any{"id": selfBotID, "username": "wake-bot", "bot": false},
						},
					},
					// 3. Dropped: guild mismatch
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 4,
						"d": map[string]any{
							"id": "msg-guild-miss", "channel_id": "chan-1", "guild_id": "guild-other",
							"content":   "deploy wrong guild",
							"timestamp": "2026-12-13T11:00:03Z",
							"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
						},
					},
					// 4. Dropped: channel mismatch
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 5,
						"d": map[string]any{
							"id": "msg-chan-miss", "channel_id": "chan-other", "guild_id": "guild-1",
							"content":   "deploy wrong channel",
							"timestamp": "2026-12-13T11:00:04Z",
							"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
						},
					},
					// 5. Dropped: keyword mismatch
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 6,
						"d": map[string]any{
							"id": "msg-kw-miss", "channel_id": "chan-1", "guild_id": "guild-1",
							"content":   "general discussion without keyword",
							"timestamp": "2026-12-13T11:00:05Z",
							"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
						},
					},
					// 6. Accepted: message.created
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 7,
						"d": map[string]any{
							"id": "msg-1", "channel_id": "chan-1", "guild_id": "guild-1",
							"content":   "please DEPLOY release v2",
							"timestamp": "2026-12-13T11:00:06Z",
							"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
						},
					},
					// 7. Accepted: message.mention
					{
						"op": 0, "t": "MESSAGE_CREATE", "s": 8,
						"d": map[string]any{
							"id": "msg-2", "channel_id": "chan-1", "guild_id": "guild-1",
							"content":   "hey <@" + selfBotID + "> deploy now",
							"timestamp": "2026-12-13T11:00:07Z",
							"author":    map[string]any{"id": "user-43", "username": "bob", "bot": false},
							"mentions":  []map[string]any{{"id": selfBotID, "username": "wake-bot"}},
						},
					},
					// 8. Dropped: THREAD_CREATE with owner_id == self_bot_id
					{
						"op": 0, "t": "THREAD_CREATE", "s": 9,
						"d": map[string]any{
							"id": "thr-self", "guild_id": "guild-1", "parent_id": "chan-1",
							"owner_id": selfBotID, "name": "Deploy self thread",
						},
					},
					// 9. Accepted: THREAD_CREATE
					{
						"op": 0, "t": "THREAD_CREATE", "s": 10,
						"d": map[string]any{
							"id": "thr-1", "guild_id": "guild-1", "parent_id": "chan-1",
							"owner_id": "user-42", "name": "Deploy checklist",
						},
					},
				}
				for _, d := range dispatches {
					if err := wsSendJSON(ctx, conn, d); err != nil {
						return
					}
				}
			}
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderrBuf safeBuf

	eventsCh, readerDone := startDiscordEventReader(stdoutR)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderrBuf)
		_ = stdoutW.Close()
		runDone <- err
	}()

	writeRuleConfigLine(t, stdinW, proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-discord-main",
		Source:          "discord",
		Filter: map[string]string{
			"guild":   "guild-1",
			"channel": "chan-1",
			"keyword": "deploy",
		},
		Config: map[string]any{
			"gateway_url": toWSURL(srv.URL),
		},
		SecretEnv: "DISCORD_BOT_TOKEN",
		Secret:    testToken,
	})

	got := collectDiscordEvents(t, eventsCh, 3, 5*time.Second)

	// Wait briefly to verify dropped bot/self/filtered messages do NOT appear and heartbeat/ACK runs.
	assertNoMoreDiscordEvents(t, eventsCh, 140*time.Millisecond)

	if heartbeatCount.Load() < 1 || ackSentCount.Load() < 1 {
		t.Fatalf("expected >=1 heartbeat and ACK, got hb=%d ack=%d", heartbeatCount.Load(), ackSentCount.Load())
	}

	mu.Lock()
	gotTok := identifiedToken
	gotIntents := identifiedIntents
	mu.Unlock()
	if gotTok != testToken {
		t.Fatalf("Identify token = %q, want %q", gotTok, testToken)
	}
	if gotIntents != 33281 {
		t.Fatalf("Identify default intents = %d, want 33281", gotIntents)
	}

	// Verify the 3 accepted events.
	if got[0].EventType != "message.created" || got[0].DedupeKey != "discord:chan-1:msg-1" || got[0].Actor != "alice" {
		t.Fatalf("unexpected event[0]: %+v", got[0])
	}
	if got[1].EventType != "message.mention" || got[1].DedupeKey != "discord:chan-1:msg-2" || got[1].Actor != "bob" {
		t.Fatalf("unexpected event[1]: %+v", got[1])
	}
	if got[2].EventType != "thread.created" || got[2].DedupeKey != "discord:thread:thr-1" || got[2].Actor != "user-42" {
		t.Fatalf("unexpected event[2]: %+v", got[2])
	}
	for i, ev := range got {
		if ev.Source != "discord" {
			t.Fatalf("event[%d].Source = %q, want discord", i, ev.Source)
		}
	}

	// Clean shutdown on stdin EOF.
	_ = stdinW.Close()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error on stdin EOF: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("Run did not exit cleanly on stdin EOF")
	}
	if err := <-readerDone; err != nil {
		t.Fatalf("stdout reader error: %v", err)
	}

	if strings.Contains(stderrBuf.String(), testToken) {
		t.Fatalf("bot secret leaked into stderr")
	}
}

func TestDiscordGatewayMissedACKZombieReconnectAndResume(t *testing.T) {
	const testToken = "discord-resume-secret"
	const selfBotID = "bot-self-resume"

	var connCounter atomic.Int32
	var mu sync.Mutex
	var resumedSession string
	var resumedSeq int64
	var resumeSeen bool
	var zombieClosed atomic.Bool

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connIdx := connCounter.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		ctx := r.Context()
		if err := wsSendJSON(ctx, conn, map[string]any{
			"op": 10,
			"d":  map[string]any{"heartbeat_interval": 35},
		}); err != nil {
			return
		}

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				if connIdx == 1 {
					zombieClosed.Store(true)
				}
				return
			}
			var frame gwFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}

			switch frame.Op {
			case 1: // Heartbeat
				if connIdx == 1 {
					// Withhold Heartbeat ACK (op 11) on conn 1 to trigger zombie detection!
					continue
				}
				_ = wsSendJSON(ctx, conn, map[string]any{"op": 11})

			case 2: // Identify (conn 1)
				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0,
					"t":  "READY",
					"s":  1,
					"d": map[string]any{
						"session_id":         "sess-resume-1",
						"resume_gateway_url": toWSURL(srv.URL),
						"user":               map[string]any{"id": selfBotID, "username": "wake-bot", "bot": true},
					},
				}); err != nil {
					return
				}
				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "MESSAGE_CREATE", "s": 7,
					"d": map[string]any{
						"id": "msg-pre", "channel_id": "chan-1", "guild_id": "guild-1",
						"content":   "before zombie",
						"timestamp": "2026-12-13T11:05:00Z",
						"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
					},
				}); err != nil {
					return
				}

			case 6: // Resume (conn 2)
				var res struct {
					Token     string `json:"token"`
					SessionID string `json:"session_id"`
					Seq       int64  `json:"seq"`
				}
				_ = json.Unmarshal(frame.D, &res)
				mu.Lock()
				resumeSeen = true
				resumedSession = res.SessionID
				resumedSeq = res.Seq
				mu.Unlock()

				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "RESUMED", "s": 8, "d": map[string]any{},
				}); err != nil {
					return
				}
				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "MESSAGE_CREATE", "s": 9,
					"d": map[string]any{
						"id": "msg-post", "channel_id": "chan-1", "guild_id": "guild-1",
						"content":   "after resume",
						"timestamp": "2026-12-13T11:05:05Z",
						"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
					},
				}); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderrBuf safeBuf

	eventsCh, readerDone := startDiscordEventReader(stdoutR)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderrBuf)
		_ = stdoutW.Close()
		runDone <- err
	}()

	writeRuleConfigLine(t, stdinW, proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-discord-resume",
		Source:          "discord",
		Config: map[string]any{
			"gateway_url":         toWSURL(srv.URL),
			"reconnect_delay":     "15ms",
			"max_reconnect_delay": "50ms",
		},
		Secret: testToken,
	})

	got := collectDiscordEvents(t, eventsCh, 2, 6*time.Second)

	if got[0].DedupeKey != "discord:chan-1:msg-pre" {
		t.Fatalf("unexpected pre-zombie event: %+v", got[0])
	}
	if got[1].DedupeKey != "discord:chan-1:msg-post" {
		t.Fatalf("unexpected post-resume event: %+v", got[1])
	}
	if connCounter.Load() < 2 || !zombieClosed.Load() {
		t.Fatalf("expected zombie close and reconnect (conns=%d, zombieClosed=%v)", connCounter.Load(), zombieClosed.Load())
	}

	mu.Lock()
	okResume := resumeSeen
	sess := resumedSession
	seq := resumedSeq
	mu.Unlock()
	if !okResume || sess != "sess-resume-1" || seq != 7 {
		t.Fatalf("expected Resume(op 6) with session=sess-resume-1 seq=7, got seen=%v sess=%q seq=%d", okResume, sess, seq)
	}

	_ = stdinW.Close()
	if err := <-runDone; err != nil {
		t.Fatalf("Run error on stdin EOF: %v", err)
	}
	if err := <-readerDone; err != nil {
		t.Fatalf("stdout reader error: %v", err)
	}
}

func TestDiscordGatewayReconnectOp7AndInvalidSessionOp9(t *testing.T) {
	const testToken = "discord-op7-op9-secret"
	const selfBotID = "bot-self-op9"

	var connCounter atomic.Int32
	var identifyCount atomic.Int32
	var resumeCount atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connIdx := connCounter.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		ctx := r.Context()
		if err := wsSendJSON(ctx, conn, map[string]any{
			"op": 10,
			"d":  map[string]any{"heartbeat_interval": 120},
		}); err != nil {
			return
		}

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var frame gwFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}

			switch frame.Op {
			case 1:
				_ = wsSendJSON(ctx, conn, map[string]any{"op": 11})

			case 2:
				n := identifyCount.Add(1)
				if connIdx == 1 && n == 1 {
					if err := wsSendJSON(ctx, conn, map[string]any{
						"op": 0, "t": "READY", "s": 3,
						"d": map[string]any{
							"session_id":         "sess-op7",
							"resume_gateway_url": toWSURL(srv.URL),
							"user":               map[string]any{"id": selfBotID, "username": "wake-bot", "bot": true},
						},
					}); err != nil {
						return
					}
					// Force server-requested reconnect (op 7).
					_ = wsSendJSON(ctx, conn, map[string]any{"op": 7})
					return
				}

				// Fresh Identify after Invalid Session (op 9, d=false).
				if err := wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "READY", "s": 1,
					"d": map[string]any{
						"session_id":         "sess-fresh",
						"resume_gateway_url": toWSURL(srv.URL),
						"user":               map[string]any{"id": selfBotID, "username": "wake-bot", "bot": true},
					},
				}); err != nil {
					return
				}
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "MESSAGE_CREATE", "s": 2,
					"d": map[string]any{
						"id": "msg-fresh", "channel_id": "chan-1", "guild_id": "guild-1",
						"content":   "fresh after invalid session",
						"timestamp": "2026-12-13T11:10:00Z",
						"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
					},
				})

			case 6:
				resumeCount.Add(1)
				// Reject Resume with non-resumable Invalid Session (op 9, d=false).
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 9,
					"d":  false,
				})
			}
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderrBuf safeBuf

	eventsCh, readerDone := startDiscordEventReader(stdoutR)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderrBuf)
		_ = stdoutW.Close()
		runDone <- err
	}()

	writeRuleConfigLine(t, stdinW, proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-discord-op7-op9",
		Source:          "discord",
		Config: map[string]any{
			"gateway_url":         toWSURL(srv.URL),
			"reconnect_delay":     "15ms",
			"max_reconnect_delay": "50ms",
		},
		Secret: testToken,
	})

	got := collectDiscordEvents(t, eventsCh, 1, 6*time.Second)
	if got[0].DedupeKey != "discord:chan-1:msg-fresh" {
		t.Fatalf("unexpected event after op7+op9 recovery: %+v", got[0])
	}
	if resumeCount.Load() < 1 || identifyCount.Load() < 2 {
		t.Fatalf("expected >=1 Resume (after op7) and >=2 Identify (after op9), got resume=%d identify=%d",
			resumeCount.Load(), identifyCount.Load())
	}

	_ = stdinW.Close()
	if err := <-runDone; err != nil {
		t.Fatalf("Run error on stdin EOF: %v", err)
	}
	if err := <-readerDone; err != nil {
		t.Fatalf("stdout reader error: %v", err)
	}
}

func TestDiscordOnFilterAndSanitization(t *testing.T) {
	const testToken = "discord-on-filter-secret"
	const selfBotID = "bot-self-on"

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		ctx := r.Context()
		_ = wsSendJSON(ctx, conn, map[string]any{
			"op": 10,
			"d":  map[string]any{"heartbeat_interval": 120},
		})

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var frame gwFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}
			switch frame.Op {
			case 1:
				_ = wsSendJSON(ctx, conn, map[string]any{"op": 11})
			case 2:
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "READY", "s": 1,
					"d": map[string]any{
						"session_id":         "sess-on",
						"resume_gateway_url": toWSURL(srv.URL),
						"user":               map[string]any{"id": selfBotID, "username": "wake-bot", "bot": true},
					},
				})
				// Plain message.created -> filtered out by On=["message.mention"]
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "MESSAGE_CREATE", "s": 2,
					"d": map[string]any{
						"id": "msg-plain", "channel_id": "chan-1", "guild_id": "guild-1",
						"content":   "hello channel",
						"timestamp": "2026-12-13T11:15:00Z",
						"author":    map[string]any{"id": "user-42", "username": "alice", "bot": false},
					},
				})
				// thread.created -> filtered out by On=["message.mention"]
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "THREAD_CREATE", "s": 3,
					"d": map[string]any{
						"id": "thr-only", "guild_id": "guild-1", "parent_id": "chan-1",
						"owner_id": "user-42", "name": "New thread",
					},
				})
				// Mention -> passes On=["message.mention"] & channel_id / guild_id filter aliases
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "MESSAGE_CREATE", "s": 4,
					"d": map[string]any{
						"id": "msg-mention-only", "channel_id": "chan-1", "guild_id": "guild-1",
						"content":   "<@!" + selfBotID + "> check status",
						"timestamp": "2026-12-13T11:15:01Z",
						"author":    map[string]any{"id": "user-43", "global_name": "Bob Display", "bot": false},
					},
				})
			}
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderrBuf safeBuf

	eventsCh, readerDone := startDiscordEventReader(stdoutR)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderrBuf)
		_ = stdoutW.Close()
		runDone <- err
	}()

	writeRuleConfigLine(t, stdinW, proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-discord-on",
		Source:          "discord",
		On:              []string{"message.mention"},
		Filter: map[string]string{
			"guild_id":   "guild-1",
			"channel_id": "chan-1",
		},
		Config: map[string]any{
			"gateway_url": toWSURL(srv.URL),
		},
		Secret: testToken,
	})

	got := collectDiscordEvents(t, eventsCh, 1, 5*time.Second)
	assertNoMoreDiscordEvents(t, eventsCh, 120*time.Millisecond)

	ev := got[0]
	if ev.EventType != "message.mention" || ev.DedupeKey != "discord:chan-1:msg-mention-only" || ev.Actor != "Bob Display" {
		t.Fatalf("unexpected mention event: %+v", ev)
	}
	rawEV, _ := json.Marshal(ev)
	if strings.Contains(string(rawEV), testToken) {
		t.Fatalf("bot secret leaked into EventEnvelope JSON")
	}

	_ = stdinW.Close()
	if err := <-runDone; err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if err := <-readerDone; err != nil {
		t.Fatalf("stdout reader error: %v", err)
	}
}

func TestDiscordThreadCreateChannelAndGuildIDMetaRegression(t *testing.T) {
	const testToken = "discord-thread-meta-secret"
	const selfBotID = "bot-self-thread"

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		ctx := r.Context()
		_ = wsSendJSON(ctx, conn, map[string]any{
			"op": 10,
			"d":  map[string]any{"heartbeat_interval": 120},
		})

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var frame gwFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}
			switch frame.Op {
			case 1:
				_ = wsSendJSON(ctx, conn, map[string]any{"op": 11})
			case 2:
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "READY", "s": 1,
					"d": map[string]any{
						"session_id":         "sess-thr-meta",
						"resume_gateway_url": toWSURL(srv.URL),
						"user":               map[string]any{"id": selfBotID, "username": "wake-bot", "bot": true},
					},
				})
				// Wrong guild_id -> dropped.
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "THREAD_CREATE", "s": 2,
					"d": map[string]any{
						"id": "thr-wrong-guild", "guild_id": "guild-other", "parent_id": "chan-1",
						"owner_id": "user-42", "name": "Wrong guild thread",
					},
				})
				// Wrong parent_id/channel_id -> dropped.
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "THREAD_CREATE", "s": 3,
					"d": map[string]any{
						"id": "thr-wrong-chan", "guild_id": "guild-1", "parent_id": "chan-other",
						"owner_id": "user-42", "name": "Wrong channel thread",
					},
				})
				// Matching guild_id and channel_id (parent_id) -> emitted with meta["channel_id"] & meta["guild_id"].
				_ = wsSendJSON(ctx, conn, map[string]any{
					"op": 0, "t": "THREAD_CREATE", "s": 4,
					"d": map[string]any{
						"id": "thr-match-1", "guild_id": "guild-1", "parent_id": "chan-1",
						"owner_id": "user-42", "name": "Release triage thread",
					},
				})
			}
		}
	}))
	defer srv.Close()

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()
	var stderrBuf safeBuf

	eventsCh, readerDone := startDiscordEventReader(stdoutR)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		err := Run(ctx, stdinR, stdoutW, &stderrBuf)
		_ = stdoutW.Close()
		runDone <- err
	}()

	writeRuleConfigLine(t, stdinW, proto.RuleConfig{
		ProtocolVersion: 1,
		RuleID:          "r-discord-thread-meta",
		Source:          "discord",
		On:              []string{"thread.created"},
		Filter: map[string]string{
			"guild_id":   "guild-1",
			"channel_id": "chan-1",
		},
		Config: map[string]any{
			"gateway_url": toWSURL(srv.URL),
		},
		Secret: testToken,
	})

	got := collectDiscordEvents(t, eventsCh, 1, 5*time.Second)
	assertNoMoreDiscordEvents(t, eventsCh, 120*time.Millisecond)

	ev := got[0]
	if ev.EventType != "thread.created" || ev.DedupeKey != "discord:thread:thr-match-1" {
		t.Fatalf("unexpected thread event: %+v", ev)
	}
	if ev.Meta["channel_id"] != "chan-1" || ev.Meta["channel"] != "chan-1" || ev.Meta["parent_id"] != "chan-1" {
		t.Fatalf("expected meta channel_id=chan-1, channel=chan-1, parent_id=chan-1, got %+v", ev.Meta)
	}
	if ev.Meta["guild_id"] != "guild-1" || ev.Meta["guild"] != "guild-1" {
		t.Fatalf("expected meta guild_id=guild-1, guild=guild-1, got %+v", ev.Meta)
	}
	if ev.Meta["thread_id"] != "thr-match-1" || ev.Meta["owner_id"] != "user-42" {
		t.Fatalf("unexpected thread_id/owner_id in meta: %+v", ev.Meta)
	}

	_ = stdinW.Close()
	if err := <-runDone; err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if err := <-readerDone; err != nil {
		t.Fatalf("stdout reader error: %v", err)
	}
}
