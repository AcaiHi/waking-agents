package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"

	"wake-connectors/internal/proto"
)

const (
	defaultDiscordGatewayURL     = "wss://gateway.discord.gg/?v=10&encoding=json"
	defaultDiscordIntents        = 33281 // Guilds (1<<0) + GuildMessages (1<<9) + MessageContent (1<<15)
	defaultReconnectDelay        = 1 * time.Second
	defaultMaxReconnectDelay     = 60 * time.Second
	defaultStableDuration        = 60 * time.Second
	maxGatewayFrameBytes   int64 = 4 << 20 // 4 MiB
	wsCloseGraceTimeout          = 200 * time.Millisecond
)

// Discord Gateway v10 opcodes.
const (
	opDispatch        = 0
	opHeartbeat       = 1
	opIdentify        = 2
	opResume          = 6
	opReconnect       = 7
	opInvalidSession  = 9
	opHello           = 10
	opHeartbeatACK    = 11
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := Run(ctx, os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "wake-source-discord: %v\n", err)
		os.Exit(1)
	}
}

// Run executes the Discord Gateway v10 connector using Stdio NDJSON over stdin/stdout/stderr.
func Run(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	cfg, err := proto.ReadConfig(stdin)
	if err != nil {
		return err
	}

	gatewayURL := proto.ConfigString(cfg.Config, "gateway_url", defaultDiscordGatewayURL)
	if _, err := normalizeGatewayURL(gatewayURL, false); err != nil {
		return fmt.Errorf("invalid config.gateway_url: %w", err)
	}

	intents, err := parseIntents(cfg.Config, defaultDiscordIntents)
	if err != nil {
		return err
	}

	reconnectDelay, err := proto.ConfigDuration(cfg.Config, "reconnect_delay", defaultReconnectDelay)
	if err != nil {
		return err
	}
	maxReconnectDelay, err := proto.ConfigDuration(cfg.Config, "max_reconnect_delay", defaultMaxReconnectDelay)
	if err != nil {
		return err
	}
	if maxReconnectDelay < reconnectDelay {
		maxReconnectDelay = reconnectDelay
	}
	stableDuration, err := proto.ConfigDuration(cfg.Config, "stable_duration", defaultStableDuration)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go proto.WatchStdinEOF(stdin, cancel)

	c := &discordConnector{
		cfg:               cfg,
		gatewayURL:        gatewayURL,
		intents:           intents,
		token:             strings.TrimSpace(cfg.Secret),
		guildFilter:       firstNonEmpty(cfg.Filter["guild"], cfg.Filter["guild_id"]),
		channelFilter:     firstNonEmpty(cfg.Filter["channel"], cfg.Filter["channel_id"]),
		keywordFilter:     strings.TrimSpace(cfg.Filter["keyword"]),
		reconnectDelay:    reconnectDelay,
		maxReconnectDelay: maxReconnectDelay,
		stableDuration:    stableDuration,
		stdout:            stdout,
		stderr:            stderr,
	}

	fmt.Fprintf(stderr, "connecting Discord gateway (intents=%d, guild=%q, channel=%q)\n",
		c.intents, c.guildFilter, c.channelFilter)

	return c.runLoop(runCtx)
}

type discordConnector struct {
	cfg               proto.RuleConfig
	gatewayURL        string
	intents           int
	token             string
	guildFilter       string
	channelFilter     string
	keywordFilter     string
	reconnectDelay    time.Duration
	maxReconnectDelay time.Duration
	stableDuration    time.Duration

	stdout  io.Writer
	stderr  io.Writer
	writeMu sync.Mutex

	mu               sync.Mutex
	selfBotID        string
	sessionID        string
	resumeGatewayURL string
	seq              int64
	hasSeq           bool
	canResume        bool
	awaitingACK      bool
}

type gatewayPayload struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d,omitempty"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
}

type helloData struct {
	HeartbeatInterval float64 `json:"heartbeat_interval"`
}

type readyData struct {
	SessionID        string `json:"session_id"`
	ResumeGatewayURL string `json:"resume_gateway_url"`
	User             struct {
		ID       string `json:"id"`
		Username string `json:"username"`
		Bot      bool   `json:"bot"`
	} `json:"user"`
}

type discordUser struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	Bot        bool   `json:"bot"`
}

type discordMessage struct {
	ID        string        `json:"id"`
	ChannelID string        `json:"channel_id"`
	GuildID   string        `json:"guild_id"`
	Content   string        `json:"content"`
	Timestamp string        `json:"timestamp"`
	Author    discordUser   `json:"author"`
	Mentions  []discordUser `json:"mentions"`
}

type discordThread struct {
	ID             string `json:"id"`
	GuildID        string `json:"guild_id"`
	ParentID       string `json:"parent_id"`
	OwnerID        string `json:"owner_id"`
	Name           string `json:"name"`
	Type           int    `json:"type"`
	ThreadMetadata struct {
		CreateTimestamp string `json:"create_timestamp"`
	} `json:"thread_metadata"`
}

type sessionOutcome int

const (
	outcomeShutdown sessionOutcome = iota
	outcomeReconnect
	outcomeFatal
)

func (c *discordConnector) runLoop(ctx context.Context) error {
	backoff := c.reconnectDelay

	for {
		if ctx.Err() != nil {
			return nil
		}

		connStart := time.Now()
		outcome, err := c.runSession(ctx)
		if ctx.Err() != nil || outcome == outcomeShutdown {
			return nil
		}
		if outcome == outcomeFatal {
			return err
		}
		if err != nil {
			fmt.Fprintf(c.stderr, "discord gateway disconnected: %v\n", err)
		}

		if time.Since(connStart) >= c.stableDuration {
			backoff = c.reconnectDelay
		}

		fmt.Fprintf(c.stderr, "reconnecting Discord gateway in %s\n", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}

		backoff *= 2
		if backoff > c.maxReconnectDelay {
			backoff = c.maxReconnectDelay
		}
	}
}

func (c *discordConnector) runSession(ctx context.Context) (sessionOutcome, error) {
	targetURL, isResume := c.pickGatewayURL()
	dialURL, err := normalizeGatewayURL(targetURL, isResume)
	if err != nil {
		return outcomeReconnect, err
	}

	connCtx, connCancel := context.WithCancel(ctx)
	defer connCancel()

	conn, _, err := websocket.Dial(connCtx, dialURL, nil)
	if err != nil {
		if ctx.Err() != nil {
			return outcomeShutdown, nil
		}
		return outcomeReconnect, fmt.Errorf("dial gateway: %w", err)
	}
	conn.SetReadLimit(maxGatewayFrameBytes)

	var wsWriteMu sync.Mutex
	closeConn := func(code websocket.StatusCode, reason string) {
		done := make(chan struct{})
		go func() {
			_ = conn.Close(code, reason)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(wsCloseGraceTimeout):
			_ = conn.CloseNow()
			<-done
		}
	}
	defer func() {
		_ = conn.CloseNow()
	}()

	// Wait for Hello (op 10) frame before starting heartbeat and Identify/Resume.
	var helloFrame gatewayPayload
	for {
		frame, readErr := readGatewayFrame(connCtx, conn)
		if readErr != nil {
			return classifyCloseError(ctx, readErr, c)
		}
		if frame.Op == opHello {
			helloFrame = frame
			break
		}
		if frame.Op == opReconnect {
			closeConn(websocket.StatusNormalClosure, "server requested reconnect")
			return outcomeReconnect, errors.New("server requested reconnect before hello")
		}
		if frame.Op == opInvalidSession {
			var resumable bool
			_ = json.Unmarshal(frame.D, &resumable)
			if !resumable {
				c.clearSession()
			}
			closeConn(websocket.StatusNormalClosure, "invalid session")
			return outcomeReconnect, fmt.Errorf("invalid session (resumable=%v)", resumable)
		}
	}

	var hello helloData
	if err := json.Unmarshal(helloFrame.D, &hello); err != nil {
		closeConn(websocket.StatusProtocolError, "invalid hello")
		return outcomeReconnect, fmt.Errorf("decode hello: %w", err)
	}
	if hello.HeartbeatInterval <= 0 {
		closeConn(websocket.StatusProtocolError, "invalid heartbeat_interval")
		return outcomeReconnect, fmt.Errorf("invalid heartbeat_interval: %v", hello.HeartbeatInterval)
	}
	hbInterval := time.Duration(hello.HeartbeatInterval * float64(time.Millisecond))
	if hbInterval <= 0 {
		hbInterval = time.Millisecond
	}

	c.mu.Lock()
	c.awaitingACK = false
	shouldResume := c.canResume && c.sessionID != ""
	sessionID := c.sessionID
	seq := c.seq
	c.mu.Unlock()

	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		c.heartbeatLoop(connCtx, connCancel, conn, &wsWriteMu, hbInterval, closeConn)
	}()
	defer func() {
		connCancel()
		hbWG.Wait()
	}()

	if shouldResume {
		if err := sendResume(connCtx, conn, &wsWriteMu, c.token, sessionID, seq); err != nil {
			return classifyCloseError(ctx, err, c)
		}
	} else {
		if err := sendIdentify(connCtx, conn, &wsWriteMu, c.token, c.intents); err != nil {
			return classifyCloseError(ctx, err, c)
		}
	}

	for {
		frame, readErr := readGatewayFrame(connCtx, conn)
		if readErr != nil {
			if ctx.Err() != nil {
				closeConn(websocket.StatusNormalClosure, "shutdown")
				return outcomeShutdown, nil
			}
			return classifyCloseError(ctx, readErr, c)
		}

		if frame.S != nil {
			c.mu.Lock()
			c.seq = *frame.S
			c.hasSeq = true
			c.mu.Unlock()
		}

		switch frame.Op {
		case opDispatch:
			if err := c.handleDispatch(frame.T, frame.D); err != nil {
				fmt.Fprintf(c.stderr, "discord dispatch %s error: %v\n", frame.T, err)
			}

		case opHeartbeat:
			c.mu.Lock()
			curSeq := c.seq
			hasSeq := c.hasSeq
			c.mu.Unlock()
			if err := sendHeartbeat(connCtx, conn, &wsWriteMu, curSeq, hasSeq); err != nil {
				return classifyCloseError(ctx, err, c)
			}

		case opHeartbeatACK:
			c.mu.Lock()
			c.awaitingACK = false
			c.mu.Unlock()

		case opReconnect:
			fmt.Fprintf(c.stderr, "discord gateway requested reconnect (op 7)\n")
			closeConn(websocket.StatusNormalClosure, "reconnect")
			return outcomeReconnect, errors.New("gateway op 7 reconnect")

		case opInvalidSession:
			var resumable bool
			_ = json.Unmarshal(frame.D, &resumable)
			fmt.Fprintf(c.stderr, "discord gateway invalid session (op 9, resumable=%v)\n", resumable)
			if !resumable {
				c.clearSession()
			}
			closeConn(websocket.StatusNormalClosure, "invalid session")
			return outcomeReconnect, fmt.Errorf("gateway op 9 invalid session (resumable=%v)", resumable)

		case opHello:
			// Already initialized; ignore duplicate hello frames.
		}
	}
}

func (c *discordConnector) heartbeatLoop(
	connCtx context.Context,
	connCancel context.CancelFunc,
	conn *websocket.Conn,
	writeMu *sync.Mutex,
	interval time.Duration,
	closeConn func(websocket.StatusCode, string),
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-connCtx.Done():
			return
		case <-ticker.C:
			c.mu.Lock()
			missed := c.awaitingACK
			seq := c.seq
			hasSeq := c.hasSeq
			if !missed {
				c.awaitingACK = true
			}
			c.mu.Unlock()

			if missed {
				fmt.Fprintf(c.stderr, "discord gateway missed heartbeat ACK (zombie connection), closing and reconnecting\n")
				closeConn(websocket.StatusPolicyViolation, "missed heartbeat ack")
				connCancel()
				return
			}

			if err := sendHeartbeat(connCtx, conn, writeMu, seq, hasSeq); err != nil {
				if connCtx.Err() == nil {
					fmt.Fprintf(c.stderr, "discord gateway heartbeat send failed: %v\n", err)
					connCancel()
				}
				return
			}
		}
	}
}

func (c *discordConnector) handleDispatch(eventName string, raw json.RawMessage) error {
	switch eventName {
	case "READY":
		var ready readyData
		if err := json.Unmarshal(raw, &ready); err != nil {
			return fmt.Errorf("decode READY: %w", err)
		}
		c.mu.Lock()
		c.selfBotID = strings.TrimSpace(ready.User.ID)
		c.sessionID = strings.TrimSpace(ready.SessionID)
		c.resumeGatewayURL = strings.TrimSpace(ready.ResumeGatewayURL)
		c.canResume = c.sessionID != ""
		c.mu.Unlock()
		fmt.Fprintf(c.stderr, "discord gateway READY (self_bot_id=%s)\n", ready.User.ID)
		return nil

	case "RESUMED":
		c.mu.Lock()
		c.canResume = c.sessionID != ""
		c.mu.Unlock()
		fmt.Fprintf(c.stderr, "discord gateway RESUMED\n")
		return nil

	case "MESSAGE_CREATE":
		return c.handleMessageCreate(raw)

	case "THREAD_CREATE":
		return c.handleThreadCreate(raw)

	default:
		return nil
	}
}

func (c *discordConnector) handleMessageCreate(raw json.RawMessage) error {
	var msg discordMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		return fmt.Errorf("decode MESSAGE_CREATE: %w", err)
	}

	c.mu.Lock()
	selfID := c.selfBotID
	c.mu.Unlock()

	// Mandatory, non-overridable anti-bot and anti-self-trigger filter.
	if msg.Author.Bot {
		return nil
	}
	if selfID != "" && msg.Author.ID == selfID {
		return nil
	}

	if c.guildFilter != "" && msg.GuildID != c.guildFilter {
		return nil
	}
	if c.channelFilter != "" && msg.ChannelID != c.channelFilter {
		return nil
	}
	if c.keywordFilter != "" && !strings.Contains(strings.ToLower(msg.Content), strings.ToLower(c.keywordFilter)) {
		return nil
	}

	mentioned := isBotMentioned(selfID, msg.Mentions, msg.Content)
	eventType := "message.created"
	if mentioned {
		eventType = "message.mention"
	}

	if !proto.MatchOn(c.cfg.On, eventType) {
		return nil
	}

	actor := firstNonEmpty(msg.Author.Username, msg.Author.GlobalName, msg.Author.ID)
	title := fmt.Sprintf("Message by %s in channel %s", actor, msg.ChannelID)
	if mentioned {
		title = fmt.Sprintf("Mention by %s in channel %s", actor, msg.ChannelID)
	}

	var msgURL string
	if msg.ChannelID != "" && msg.ID != "" {
		if msg.GuildID != "" {
			msgURL = fmt.Sprintf("https://discord.com/channels/%s/%s/%s", msg.GuildID, msg.ChannelID, msg.ID)
		} else {
			msgURL = fmt.Sprintf("https://discord.com/channels/@me/%s/%s", msg.ChannelID, msg.ID)
		}
	}

	meta := map[string]any{
		"channel":    msg.ChannelID,
		"channel_id": msg.ChannelID,
		"message_id": msg.ID,
		"author_id":  msg.Author.ID,
		"mentioned":  mentioned,
	}
	if msg.GuildID != "" {
		meta["guild"] = msg.GuildID
		meta["guild_id"] = msg.GuildID
	}

	env := proto.EventEnvelope{
		Source:    "discord",
		EventType: eventType,
		DedupeKey: fmt.Sprintf("discord:%s:%s", msg.ChannelID, msg.ID),
		Timestamp: strings.TrimSpace(msg.Timestamp),
		Actor:     actor,
		Title:     title,
		URL:       msgURL,
		Summary:   firstNonEmpty(msg.Content, fmt.Sprintf("Discord %s by %s", eventType, actor)),
		Payload:   compactRaw(raw),
		Meta:      meta,
	}
	return proto.WriteEvent(c.stdout, &c.writeMu, env)
}

func (c *discordConnector) handleThreadCreate(raw json.RawMessage) error {
	var th discordThread
	if err := json.Unmarshal(raw, &th); err != nil {
		return fmt.Errorf("decode THREAD_CREATE: %w", err)
	}

	c.mu.Lock()
	selfID := c.selfBotID
	c.mu.Unlock()

	// Mandatory, non-overridable anti-self-trigger filter for threads.
	if selfID != "" && th.OwnerID == selfID {
		return nil
	}

	if c.guildFilter != "" && th.GuildID != c.guildFilter {
		return nil
	}
	if c.channelFilter != "" && th.ParentID != c.channelFilter && th.ID != c.channelFilter {
		return nil
	}
	if c.keywordFilter != "" && !strings.Contains(strings.ToLower(th.Name), strings.ToLower(c.keywordFilter)) {
		return nil
	}

	const eventType = "thread.created"
	if !proto.MatchOn(c.cfg.On, eventType) {
		return nil
	}

	ch := firstNonEmpty(th.ParentID, th.ID)
	var thURL string
	if th.GuildID != "" && th.ID != "" {
		thURL = fmt.Sprintf("https://discord.com/channels/%s/%s", th.GuildID, th.ID)
	}

	meta := map[string]any{
		"channel":    ch,
		"channel_id": ch,
		"thread_id":  th.ID,
		"owner_id":   th.OwnerID,
	}
	if th.ParentID != "" {
		meta["parent_id"] = th.ParentID
	}
	if th.GuildID != "" {
		meta["guild"] = th.GuildID
		meta["guild_id"] = th.GuildID
	}

	env := proto.EventEnvelope{
		Source:    "discord",
		EventType: eventType,
		DedupeKey: fmt.Sprintf("discord:thread:%s", th.ID),
		Timestamp: strings.TrimSpace(th.ThreadMetadata.CreateTimestamp),
		Actor:     th.OwnerID,
		Title:     firstNonEmpty(th.Name, fmt.Sprintf("Discord thread %s", th.ID)),
		URL:       thURL,
		Summary:   fmt.Sprintf("Thread %q created in channel %s", th.Name, ch),
		Payload:   compactRaw(raw),
		Meta:      meta,
	}
	return proto.WriteEvent(c.stdout, &c.writeMu, env)
}

func (c *discordConnector) pickGatewayURL() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.canResume && c.sessionID != "" {
		if c.resumeGatewayURL != "" {
			return c.resumeGatewayURL, true
		}
		return c.gatewayURL, true
	}
	return c.gatewayURL, false
}

func (c *discordConnector) clearSession() {
	c.mu.Lock()
	c.sessionID = ""
	c.resumeGatewayURL = ""
	c.seq = 0
	c.hasSeq = false
	c.canResume = false
	c.awaitingACK = false
	c.mu.Unlock()
}

func classifyCloseError(ctx context.Context, err error, c *discordConnector) (sessionOutcome, error) {
	if ctx.Err() != nil {
		return outcomeShutdown, nil
	}
	code := websocket.CloseStatus(err)
	switch code {
	case 4004, 4010, 4011, 4012, 4013, 4014:
		return outcomeFatal, fmt.Errorf("discord gateway fatal close code %d: %w", code, err)
	case 4007, 4009:
		c.clearSession()
		return outcomeReconnect, fmt.Errorf("discord gateway close code %d (session reset): %w", code, err)
	default:
		return outcomeReconnect, err
	}
}

func readGatewayFrame(ctx context.Context, conn *websocket.Conn) (gatewayPayload, error) {
	_, data, err := conn.Read(ctx)
	if err != nil {
		return gatewayPayload{}, err
	}
	var frame gatewayPayload
	if err := json.Unmarshal(data, &frame); err != nil {
		return gatewayPayload{}, fmt.Errorf("decode gateway payload: %w", err)
	}
	return frame, nil
}

func sendGatewayJSON(ctx context.Context, conn *websocket.Conn, writeMu *sync.Mutex, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	writeMu.Lock()
	defer writeMu.Unlock()
	return conn.Write(ctx, websocket.MessageText, data)
}

func sendHeartbeat(ctx context.Context, conn *websocket.Conn, writeMu *sync.Mutex, seq int64, hasSeq bool) error {
	var d any
	if hasSeq {
		d = seq
	}
	return sendGatewayJSON(ctx, conn, writeMu, map[string]any{
		"op": opHeartbeat,
		"d":  d,
	})
}

func sendIdentify(ctx context.Context, conn *websocket.Conn, writeMu *sync.Mutex, token string, intents int) error {
	return sendGatewayJSON(ctx, conn, writeMu, map[string]any{
		"op": opIdentify,
		"d": map[string]any{
			"token":   token,
			"intents": intents,
			"properties": map[string]string{
				"os":      runtime.GOOS,
				"browser": "waking-agents",
				"device":  "waking-agents",
			},
		},
	})
}

func sendResume(ctx context.Context, conn *websocket.Conn, writeMu *sync.Mutex, token, sessionID string, seq int64) error {
	return sendGatewayJSON(ctx, conn, writeMu, map[string]any{
		"op": opResume,
		"d": map[string]any{
			"token":      token,
			"session_id": sessionID,
			"seq":        seq,
		},
	})
}

func normalizeGatewayURL(raw string, isResume bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("gateway URL is empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", err
	}
	switch strings.ToLower(u.Scheme) {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("missing host in gateway URL")
	}
	if isResume && u.RawQuery == "" && strings.HasSuffix(strings.ToLower(u.Hostname()), ".discord.gg") {
		u.RawQuery = "v=10&encoding=json"
	}
	return u.String(), nil
}

func parseIntents(cfg map[string]any, def int) (int, error) {
	if cfg == nil {
		return def, nil
	}
	raw, ok := cfg["intents"]
	if !ok || raw == nil {
		return def, nil
	}
	switch v := raw.(type) {
	case float64:
		if v < 0 {
			return 0, fmt.Errorf("intents must be non-negative: %v", v)
		}
		return int(v), nil
	case int:
		if v < 0 {
			return 0, fmt.Errorf("intents must be non-negative: %d", v)
		}
		return v, nil
	case int64:
		if v < 0 {
			return 0, fmt.Errorf("intents must be non-negative: %d", v)
		}
		return int(v), nil
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return def, nil
		}
		n, err := strconv.Atoi(trimmed)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("invalid intents %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("unsupported intents type %T", raw)
	}
}

func isBotMentioned(selfBotID string, mentions []discordUser, content string) bool {
	if selfBotID == "" {
		return false
	}
	for _, m := range mentions {
		if m.ID == selfBotID {
			return true
		}
	}
	if strings.Contains(content, "<@"+selfBotID+">") || strings.Contains(content, "<@!"+selfBotID+">") {
		return true
	}
	return false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func compactRaw(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return buf.Bytes()
	}
	return append(json.RawMessage(nil), trimmed...)
}
