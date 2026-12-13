package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func computeGitHubHMAC(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func postWebhookRequest(t *testing.T, addr, path string, headers map[string]string, body []byte) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read webhook response: %v", err)
	}
	return resp.StatusCode, raw
}

func startWebhookTestDaemon(t *testing.T, home string, disp Dispatcher, webhookAddr string) (*Daemon, *Store, string, string, string, context.CancelFunc, <-chan error) {
	t.Helper()
	t.Setenv("WAKE_IPC_ADDR", "127.0.0.1:0")
	if webhookAddr == "" {
		t.Setenv("WAKE_WEBHOOK_ADDR", "")
	}

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	daemon := NewDaemon(store, disp, 40*time.Millisecond)
	daemon.WebhookAddr = webhookAddr

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()

	deadline := time.Now().Add(4 * time.Second)
	var ipcAddr, token, whAddr string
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
						ipcAddr = adr
						token = tok
						whAddr = daemon.BoundWebhookAddr()
						if whAddr != "" {
							break
						}
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if ipcAddr == "" || token == "" || whAddr == "" {
		cancel()
		<-done
		t.Fatalf("daemon did not become ready within timeout (ipc=%q wh=%q)", ipcAddr, whAddr)
	}

	return daemon, store, ipcAddr, token, whAddr, cancel, done
}

func TestWebhookLoopbackEnforcementAndSeparateListener(t *testing.T) {
	// 1. Direct NewWebhookServer rejects non-loopback addresses.
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	bus := NewEventBus(store, newMockDispatcher(), nil)
	for _, badAddr := range []string{"0.0.0.0:8080", "192.168.1.50:8080", "invalid-no-port"} {
		if _, err := NewWebhookServer(badAddr, store, bus); err == nil {
			t.Fatalf("expected NewWebhookServer(%q) to fail loopback validation", badAddr)
		}
	}

	// 2. Daemon.Run rejects non-loopback WebhookAddr and non-loopback WAKE_WEBHOOK_ADDR.
	t.Run("daemon_rejects_non_loopback_field", func(t *testing.T) {
		t.Setenv("WAKE_IPC_ADDR", "127.0.0.1:0")
		t.Setenv("WAKE_WEBHOOK_ADDR", "")
		st, _ := NewStore(t.TempDir())
		d := NewDaemon(st, newMockDispatcher(), 50*time.Millisecond)
		d.WebhookAddr = "0.0.0.0:8080"
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := d.Run(ctx); err == nil {
			t.Fatalf("expected Daemon.Run to reject non-loopback WebhookAddr")
		}
	})

	t.Run("daemon_rejects_non_loopback_env", func(t *testing.T) {
		t.Setenv("WAKE_IPC_ADDR", "127.0.0.1:0")
		t.Setenv("WAKE_WEBHOOK_ADDR", "0.0.0.0:8080")
		st, _ := NewStore(t.TempDir())
		d := NewDaemon(st, newMockDispatcher(), 50*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := d.Run(ctx); err == nil {
			t.Fatalf("expected Daemon.Run to reject non-loopback WAKE_WEBHOOK_ADDR")
		}
	})

	// 3. Default empty WebhookAddr shares primary IPCServer.
	t.Run("shared_ipc_listener_by_default", func(t *testing.T) {
		home := t.TempDir()
		disp := newMockDispatcher()
		_, st, ipcAddr, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
		defer func() {
			cancel()
			<-done
		}()
		if whAddr != ipcAddr {
			t.Fatalf("expected BoundWebhookAddr() %q == IPC.Addr() %q", whAddr, ipcAddr)
		}
		if _, err := os.Stat(filepath.Join(st.HomeDir, "webhook.addr")); !os.IsNotExist(err) {
			t.Fatalf("expected no webhook.addr when sharing primary IPCServer")
		}
	})

	// 4. Separate loopback listener via 127.0.0.1:0 isolates webhook routes and writes webhook.addr.
	t.Run("separate_loopback_listener_127_0_0_1_0", func(t *testing.T) {
		home := t.TempDir()
		disp := newMockDispatcher()
		t.Setenv("WH_SEP_TOKEN", "sep-secret-token")

		_, st, ipcAddr, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "127.0.0.1:0")
		if whAddr == ipcAddr {
			cancel()
			<-done
			t.Fatalf("expected separate webhook addr %q != ipc addr %q", whAddr, ipcAddr)
		}
		host, _, err := net.SplitHostPort(whAddr)
		if err != nil {
			cancel()
			<-done
			t.Fatalf("SplitHostPort(%q): %v", whAddr, err)
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			cancel()
			<-done
			t.Fatalf("webhook listener must be loopback, got %q", whAddr)
		}

		// Verify webhook.addr file exists (and 0600 on non-Windows).
		whAddrPath := filepath.Join(home, "webhook.addr")
		data, err := os.ReadFile(whAddrPath)
		if err != nil || strings.TrimSpace(string(data)) != whAddr {
			cancel()
			<-done
			t.Fatalf("unexpected webhook.addr content=%q err=%v (want %q)", string(data), err, whAddr)
		}
		if runtime.GOOS != "windows" {
			info, statErr := os.Stat(whAddrPath)
			if statErr != nil || info.Mode().Perm() != 0o600 {
				cancel()
				<-done
				t.Fatalf("expected webhook.addr mode 0600, got %v (err=%v)", info.Mode().Perm(), statErr)
			}
		}

		seedNonFSRule(t, st, Rule{
			ID:           "r-sep-wh",
			Enabled:      true,
			Source:       "custom",
			On:           []string{"webhook.received"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "sep {{event.title}}",
			Webhook: &WebhookConfig{
				Enabled:  true,
				TokenEnv: "WH_SEP_TOKEN",
			},
		})

		// Separate webhook listener must NOT serve /v1/health.
		respHealth, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + whAddr + "/v1/health")
		if err != nil {
			cancel()
			<-done
			t.Fatalf("GET /v1/health on separate webhook listener: %v", err)
		}
		_ = respHealth.Body.Close()
		if respHealth.StatusCode == http.StatusOK {
			cancel()
			<-done
			t.Fatalf("separate webhook listener must not expose /v1/health, got 200")
		}

		// Webhook route works on separate listener.
		code, body := postWebhookRequest(t, whAddr, "/v1/webhooks/r-sep-wh", map[string]string{
			"Authorization": "Bearer sep-secret-token",
		}, []byte(`{"title":"separate-ok"}`))
		if code != http.StatusOK {
			cancel()
			<-done
			t.Fatalf("POST /v1/webhooks/r-sep-wh status=%d body=%s", code, string(body))
		}
		if disp.Count() != 1 {
			cancel()
			<-done
			t.Fatalf("expected 1 dispatch on separate webhook listener, got %d", disp.Count())
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("daemon.Run error: %v", err)
		}
		if _, err := os.Stat(whAddrPath); !os.IsNotExist(err) {
			t.Fatalf("expected webhook.addr to be removed on shutdown")
		}
	})

	// 5. WAKE_WEBHOOK_ADDR env var is respected when WebhookAddr is empty.
	t.Run("wake_webhook_addr_env_loopback", func(t *testing.T) {
		home := t.TempDir()
		disp := newMockDispatcher()
		t.Setenv("WAKE_IPC_ADDR", "127.0.0.1:0")
		t.Setenv("WAKE_WEBHOOK_ADDR", "127.0.0.1:0")
		st, _ := NewStore(home)
		d := NewDaemon(st, disp, 40*time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- d.Run(ctx) }()

		whAddrPath := filepath.Join(home, "webhook.addr")
		var ipcAddr, whAddr string
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			bIPC, err1 := os.ReadFile(st.DaemonAddrPath())
			bWH, err2 := os.ReadFile(whAddrPath)
			if err1 == nil && err2 == nil {
				ipcAddr = strings.TrimSpace(string(bIPC))
				whAddr = strings.TrimSpace(string(bWH))
				if ipcAddr != "" && whAddr != "" {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		if ipcAddr == "" || whAddr == "" || whAddr == ipcAddr {
			cancel()
			<-done
			t.Fatalf("expected WAKE_WEBHOOK_ADDR=127.0.0.1:0 to start separate webhook listener (ipc=%q wh=%q)", ipcAddr, whAddr)
		}
		if bound := d.BoundWebhookAddr(); bound != whAddr {
			cancel()
			<-done
			t.Fatalf("BoundWebhookAddr() = %q, want %q", bound, whAddr)
		}
		cancel()
		<-done
	})
}

func TestWebhookFailClosedSecurity(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()

	t.Setenv("WH_VALID_TOKEN", "bearer-valid-secret-123")
	t.Setenv("WH_VALID_HMAC", "hmac-valid-secret-456")
	t.Setenv("WH_EMPTY_TOKEN", "")
	t.Setenv("WH_EMPTY_HMAC", "")
	// WH_UNSET_TOKEN and WH_UNSET_HMAC are intentionally not set in env.

	_, store, _, daemonToken, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seed := func(id string, enabled bool, wh *WebhookConfig) {
		seedNonFSRule(t, store, Rule{
			ID:           id,
			Enabled:      enabled,
			Source:       "github",
			On:           []string{"*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "sec {{event.type}}",
			Webhook:      wh,
		})
	}

	seed("r-disabled", false, &WebhookConfig{Enabled: true, TokenEnv: "WH_VALID_TOKEN"})
	seed("r-no-wh", true, nil)
	seed("r-wh-off", true, &WebhookConfig{Enabled: false, TokenEnv: "WH_VALID_TOKEN"})
	seed("r-no-auth-cfg", true, &WebhookConfig{Enabled: true})
	seed("r-unset-tok", true, &WebhookConfig{Enabled: true, TokenEnv: "WH_UNSET_TOKEN"})
	seed("r-empty-tok", true, &WebhookConfig{Enabled: true, TokenEnv: "WH_EMPTY_TOKEN"})
	seed("r-unset-hmac", true, &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_UNSET_HMAC"})
	seed("r-empty-hmac", true, &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_EMPTY_HMAC"})
	seed("r-dual-one-unset", true, &WebhookConfig{Enabled: true, TokenEnv: "WH_VALID_TOKEN", HMACSecretEnv: "WH_UNSET_HMAC"})
	seed("r-tok-only", true, &WebhookConfig{Enabled: true, TokenEnv: "WH_VALID_TOKEN"})
	seed("r-hmac-only", true, &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_VALID_HMAC"})
	seed("r-custom-hdr", true, &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_VALID_HMAC", SignatureHeader: "X-Custom-Sig"})

	payload := []byte(`{"event_type":"pr.opened","title":"Security probe"}`)

	// 1. Missing, disabled, or webhook-disabled rules -> 404.
	for _, id := range []string{"r-missing", "r-disabled", "r-no-wh", "r-wh-off"} {
		code, body := postWebhookRequest(t, whAddr, "/v1/webhooks/"+id, map[string]string{
			"Authorization": "Bearer bearer-valid-secret-123",
		}, payload)
		if code != http.StatusNotFound {
			t.Fatalf("rule %s: expected 404, got %d (%s)", id, code, string(body))
		}
	}

	// 2. Webhook enabled without TokenEnv or HMACSecretEnv -> 403.
	code, body := postWebhookRequest(t, whAddr, "/v1/webhooks/r-no-auth-cfg", nil, payload)
	if code != http.StatusForbidden {
		t.Fatalf("r-no-auth-cfg: expected 403, got %d (%s)", code, string(body))
	}

	// 3. Configured env var unset or empty -> 503 (never accepts empty Bearer or empty HMAC secret!).
	for _, id := range []string{"r-unset-tok", "r-empty-tok"} {
		for _, authHdr := range []string{"", "Bearer ", "Bearer"} {
			hdrs := map[string]string{}
			if authHdr != "" {
				hdrs["Authorization"] = authHdr
			}
			c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/"+id, hdrs, payload)
			if c != http.StatusServiceUnavailable {
				t.Fatalf("%s with auth=%q: expected 503, got %d (%s)", id, authHdr, c, string(b))
			}
		}
	}

	emptyHMACSig := computeGitHubHMAC("", payload)
	for _, id := range []string{"r-unset-hmac", "r-empty-hmac"} {
		c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/"+id, map[string]string{
			"X-Hub-Signature-256": emptyHMACSig,
		}, payload)
		if c != http.StatusServiceUnavailable {
			t.Fatalf("%s with empty-secret HMAC: expected 503, got %d (%s)", id, c, string(b))
		}
	}

	// Dual configured where one env var is unset -> 503 even if the other secret is presented.
	c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/r-dual-one-unset", map[string]string{
		"Authorization":       "Bearer bearer-valid-secret-123",
		"X-Hub-Signature-256": emptyHMACSig,
	}, payload)
	if c != http.StatusServiceUnavailable {
		t.Fatalf("r-dual-one-unset: expected 503, got %d (%s)", c, string(b))
	}

	// 4. daemon.token MUST NOT bypass webhook auth (both Token-protected and HMAC-only rules -> 401).
	for _, id := range []string{"r-tok-only", "r-hmac-only"} {
		c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/"+id, map[string]string{
			"Authorization": "Bearer " + daemonToken,
		}, payload)
		if c != http.StatusUnauthorized {
			t.Fatalf("daemon.token bypass check on %s: expected 401, got %d (%s)", id, c, string(b))
		}
	}

	// 5. Wrong/missing/malformed Bearer token -> 401.
	for _, auth := range []string{"", "Basic dXNlcjpwYXNz", "Bearer ", "Bearer wrong-token"} {
		hdrs := map[string]string{}
		if auth != "" {
			hdrs["Authorization"] = auth
		}
		c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/r-tok-only", hdrs, payload)
		if c != http.StatusUnauthorized {
			t.Fatalf("r-tok-only with auth=%q: expected 401, got %d (%s)", auth, c, string(b))
		}
	}

	// 6. Missing/malformed/invalid X-Hub-Signature-256 -> 401.
	badSigs := []string{
		"",
		"deadbeef",
		"sha1=" + strings.Repeat("a", 40),
		"sha256=not-hex",
		"sha256=abcd",
		computeGitHubHMAC("wrong-secret", payload),
	}
	for _, sig := range badSigs {
		hdrs := map[string]string{}
		if sig != "" {
			hdrs["X-Hub-Signature-256"] = sig
		}
		c, b := postWebhookRequest(t, whAddr, "/v1/webhooks/r-hmac-only", hdrs, payload)
		if c != http.StatusUnauthorized {
			t.Fatalf("r-hmac-only with sig=%q: expected 401, got %d (%s)", sig, c, string(b))
		}
	}

	// 7. Custom SignatureHeader enforces custom header and ignores default header alone.
	validSig := computeGitHubHMAC("hmac-valid-secret-456", payload)
	c, b = postWebhookRequest(t, whAddr, "/v1/webhooks/r-custom-hdr", map[string]string{
		"X-Hub-Signature-256": validSig,
	}, payload)
	if c != http.StatusUnauthorized {
		t.Fatalf("r-custom-hdr with default header only: expected 401, got %d (%s)", c, string(b))
	}
	c, b = postWebhookRequest(t, whAddr, "/v1/webhooks/r-custom-hdr", map[string]string{
		"X-Custom-Sig": validSig,
	}, payload)
	if c != http.StatusOK {
		t.Fatalf("r-custom-hdr with custom header: expected 200, got %d (%s)", c, string(b))
	}

	// 8. Payload > 1 MiB rejected with 413.
	hugeBody := bytes.Repeat([]byte("a"), (1<<20)+512)
	c, b = postWebhookRequest(t, whAddr, "/v1/webhooks/r-tok-only", map[string]string{
		"Authorization": "Bearer bearer-valid-secret-123",
	}, hugeBody)
	if c != http.StatusRequestEntityTooLarge {
		t.Fatalf(">1 MiB payload: expected 413, got %d (%s)", c, string(b))
	}

	// 9. Non-POST method rejected with 405.
	getReq, _ := http.NewRequest(http.MethodGet, "http://"+whAddr+"/v1/webhooks/r-tok-only", nil)
	getReq.Header.Set("Authorization", "Bearer bearer-valid-secret-123")
	getResp, err := (&http.Client{Timeout: 2 * time.Second}).Do(getReq)
	if err != nil {
		t.Fatalf("GET webhook: %v", err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET webhook: expected 405, got %d", getResp.StatusCode)
	}

	// Only r-custom-hdr's single valid request should have dispatched.
	if disp.Count() != 1 {
		t.Fatalf("expected exactly 1 dispatch across fail-closed security suite, got %d", disp.Count())
	}
}

func TestWebhookAuthModesAndRoutes(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()

	const tokSecret = "mode-bearer-token-abc"
	const hmacSecret = "mode-hmac-secret-xyz"
	t.Setenv("WH_MODE_TOK", tokSecret)
	t.Setenv("WH_MODE_HMAC", hmacSecret)

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-bearer-mode",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"webhook.received"},
		Filter:       map[string]string{"env": "prod"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "bearer {{event.source}} {{event.type}} {{event.payload}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_MODE_TOK"},
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-hmac-mode",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"custom.alert"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "hmac {{event.title}}",
		Webhook:      &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_MODE_HMAC"},
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-dual-mode",
		Enabled:      true,
		Source:       "custom",
		On:           []string{"*"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "dual {{event.title}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_MODE_TOK", HMACSecretEnv: "WH_MODE_HMAC"},
	})

	// 1. Bearer-only on /v1/webhooks/{id} with generic JSON object (defaults to webhook.received + rule source).
	genericBody := []byte(`{"env":"prod","status":"ready"}`)
	code, raw := postWebhookRequest(t, whAddr, "/v1/webhooks/r-bearer-mode", map[string]string{
		"Authorization": "Bearer " + tokSecret,
	}, genericBody)
	if code != http.StatusOK {
		t.Fatalf("bearer-only /v1/webhooks: status=%d body=%s", code, string(raw))
	}

	// 2. HMAC-only on alias route /webhooks/{id}.
	hmacBody := []byte(`{"event_type":"custom.alert","title":"Alias Route OK"}`)
	code, raw = postWebhookRequest(t, whAddr, "/webhooks/r-hmac-mode", map[string]string{
		"X-Hub-Signature-256": computeGitHubHMAC(hmacSecret, hmacBody),
	}, hmacBody)
	if code != http.StatusOK {
		t.Fatalf("hmac-only /webhooks alias: status=%d body=%s", code, string(raw))
	}

	// 3. Dual Bearer + HMAC: missing either -> 401; both valid -> 200.
	dualBody := []byte(`{"event_type":"deploy.done","title":"Dual Auth OK"}`)
	dualSig := computeGitHubHMAC(hmacSecret, dualBody)

	cOnlyTok, _ := postWebhookRequest(t, whAddr, "/v1/webhooks/r-dual-mode", map[string]string{
		"Authorization": "Bearer " + tokSecret,
	}, dualBody)
	if cOnlyTok != http.StatusUnauthorized {
		t.Fatalf("dual auth with bearer only: expected 401, got %d", cOnlyTok)
	}

	cOnlyHMAC, _ := postWebhookRequest(t, whAddr, "/v1/webhooks/r-dual-mode", map[string]string{
		"X-Hub-Signature-256": dualSig,
	}, dualBody)
	if cOnlyHMAC != http.StatusUnauthorized {
		t.Fatalf("dual auth with hmac only: expected 401, got %d", cOnlyHMAC)
	}

	code, raw = postWebhookRequest(t, whAddr, "/v1/webhooks/r-dual-mode", map[string]string{
		"Authorization":       "Bearer " + tokSecret,
		"X-Hub-Signature-256": dualSig,
	}, dualBody)
	if code != http.StatusOK {
		t.Fatalf("dual auth with both valid: status=%d body=%s", code, string(raw))
	}

	calls := mockCallsSnapshot(disp)
	if len(calls) != 3 {
		t.Fatalf("expected 3 dispatches across auth modes, got %d", len(calls))
	}
	if !strings.Contains(calls[0].Prompt, "bearer custom webhook.received") {
		t.Fatalf("unexpected bearer prompt: %q", calls[0].Prompt)
	}
	if !strings.Contains(calls[1].Prompt, "hmac Alias Route OK") {
		t.Fatalf("unexpected hmac alias prompt: %q", calls[1].Prompt)
	}
	if !strings.Contains(calls[2].Prompt, "dual Dual Auth OK") {
		t.Fatalf("unexpected dual prompt: %q", calls[2].Prompt)
	}
}

func TestWebhookGitHubNormalizationAndDedupe(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()

	const whSecret = "gh-webhook-hmac-secret"
	t.Setenv("WH_GH_HMAC", whSecret)

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-gh-wh",
		Enabled:      true,
		Source:       "github",
		On:           []string{"*"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "60s",
		Once:         false,
		Prompt:       "type={{event.type}}|actor={{event.actor}}|title={{event.title}}|url={{event.url}}",
		Webhook:      &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_GH_HMAC"},
	})

	sendGH := func(event, delivery string, payload map[string]any) (int, IngestResult) {
		raw, _ := json.Marshal(payload)
		hdrs := map[string]string{
			"X-GitHub-Event":      event,
			"X-Hub-Signature-256": computeGitHubHMAC(whSecret, raw),
		}
		if delivery != "" {
			hdrs["X-GitHub-Delivery"] = delivery
		}
		code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-gh-wh", hdrs, raw)
		var res IngestResult
		_ = json.Unmarshal(respBytes, &res)
		return code, res
	}

	cases := []struct {
		name      string
		ghEvent   string
		delivery  string
		payload   map[string]any
		wantType  string
		wantActor string
		wantTitle string
		wantURL   string
	}{
		{
			name:     "pr_opened",
			ghEvent:  "pull_request",
			delivery: "deliv-1",
			payload: map[string]any{
				"action":     "opened",
				"sender":     map[string]any{"login": "contributor"},
				"repository": map[string]any{"full_name": "AcaiHi/waking-agents"},
				"pull_request": map[string]any{
					"number":   42,
					"title":    "Add webhook gateway",
					"html_url": "https://github.com/AcaiHi/waking-agents/pull/42",
					"user":     map[string]any{"login": "contributor"},
				},
			},
			wantType:  "pr.opened",
			wantActor: "contributor",
			wantTitle: "Add webhook gateway",
			wantURL:   "https://github.com/AcaiHi/waking-agents/pull/42",
		},
		{
			name:     "pr_review_requested",
			ghEvent:  "pull_request",
			delivery: "deliv-2",
			payload: map[string]any{
				"action": "review_requested",
				"sender": map[string]any{"login": "maintainer"},
				"pull_request": map[string]any{
					"number":   42,
					"title":    "Add webhook gateway",
					"html_url": "https://github.com/AcaiHi/waking-agents/pull/42",
				},
			},
			wantType:  "pr.review_requested",
			wantActor: "maintainer",
		},
		{
			name:     "pr_synchronize_to_updated",
			ghEvent:  "pull_request",
			delivery: "deliv-3",
			payload: map[string]any{
				"action": "synchronize",
				"sender": map[string]any{"login": "contributor"},
				"pull_request": map[string]any{
					"number": 42,
					"title":  "Add webhook gateway",
				},
			},
			wantType: "pr.updated",
		},
		{
			name:     "pr_closed_merged",
			ghEvent:  "pull_request",
			delivery: "deliv-4",
			payload: map[string]any{
				"action": "closed",
				"sender": map[string]any{"login": "maintainer"},
				"pull_request": map[string]any{
					"number": 42,
					"title":  "Add webhook gateway",
					"merged": true,
				},
			},
			wantType: "pr.merged",
		},
		{
			name:     "pr_closed_unmerged",
			ghEvent:  "pull_request",
			delivery: "deliv-5",
			payload: map[string]any{
				"action": "closed",
				"sender": map[string]any{"login": "maintainer"},
				"pull_request": map[string]any{
					"number": 43,
					"title":  "Closed PR",
					"merged": false,
				},
			},
			wantType: "pr.closed",
		},
		{
			name:     "issue_opened",
			ghEvent:  "issues",
			delivery: "deliv-6",
			payload: map[string]any{
				"action": "opened",
				"sender": map[string]any{"login": "reporter"},
				"issue": map[string]any{
					"number":   13,
					"title":    "Connector framework",
					"html_url": "https://github.com/AcaiHi/waking-agents/issues/13",
				},
			},
			wantType:  "issue.opened",
			wantActor: "reporter",
			wantTitle: "Connector framework",
			wantURL:   "https://github.com/AcaiHi/waking-agents/issues/13",
		},
		{
			name:     "issue_comment_created",
			ghEvent:  "issue_comment",
			delivery: "deliv-7",
			payload: map[string]any{
				"action": "created",
				"sender": map[string]any{"login": "reviewer"},
				"issue": map[string]any{
					"number": 13,
					"title":  "Connector framework",
				},
				"comment": map[string]any{
					"body":     "Looks clean",
					"html_url": "https://github.com/AcaiHi/waking-agents/issues/13#issuecomment-1",
				},
			},
			wantType:  "issue_comment.created",
			wantActor: "reviewer",
			wantURL:   "https://github.com/AcaiHi/waking-agents/issues/13#issuecomment-1",
		},
		{
			name:     "check_run_failed",
			ghEvent:  "check_run",
			delivery: "deliv-8",
			payload: map[string]any{
				"action": "completed",
				"sender": map[string]any{"login": "ci-runner"},
				"check_run": map[string]any{
					"name":       "go test -race",
					"conclusion": "failure",
					"html_url":   "https://github.com/AcaiHi/waking-agents/runs/99",
				},
			},
			wantType:  "check_run.failed",
			wantTitle: "go test -race",
			wantURL:   "https://github.com/AcaiHi/waking-agents/runs/99",
		},
	}

	for i, tc := range cases {
		code, res := sendGH(tc.ghEvent, tc.delivery, tc.payload)
		if code != http.StatusOK || res.Status != EventStatusDispatched {
			t.Fatalf("case %s: status=%d res=%+v", tc.name, code, res)
		}
		calls := mockCallsSnapshot(disp)
		if len(calls) != i+1 {
			t.Fatalf("case %s: expected %d calls, got %d", tc.name, i+1, len(calls))
		}
		p := calls[i].Prompt
		if !strings.Contains(p, "type="+tc.wantType) {
			t.Fatalf("case %s: prompt %q missing type=%s", tc.name, p, tc.wantType)
		}
		if tc.wantActor != "" && !strings.Contains(p, "actor="+tc.wantActor) {
			t.Fatalf("case %s: prompt %q missing actor=%s", tc.name, p, tc.wantActor)
		}
		if tc.wantTitle != "" && !strings.Contains(p, "title="+tc.wantTitle) {
			t.Fatalf("case %s: prompt %q missing title=%s", tc.name, p, tc.wantTitle)
		}
		if tc.wantURL != "" && !strings.Contains(p, "url="+tc.wantURL) {
			t.Fatalf("case %s: prompt %q missing url=%s", tc.name, p, tc.wantURL)
		}
	}

	// Duplicate X-GitHub-Delivery ("deliv-1") must be deduplicated without triggering a new dispatch.
	beforeDedupe := disp.Count()
	code, dupRes := sendGH("pull_request", "deliv-1", cases[0].payload)
	if code != http.StatusOK || dupRes.Status != EventStatusDeduped {
		t.Fatalf("duplicate X-GitHub-Delivery: expected 200 + deduped, got %d %+v", code, dupRes)
	}
	if disp.Count() != beforeDedupe {
		t.Fatalf("duplicate delivery dispatched unexpectedly: count=%d want=%d", disp.Count(), beforeDedupe)
	}

	// Check events.jsonl recorded non-empty dedupe_key for deliv-1.
	recs, err := store.ReadEventLogs(20)
	if err != nil || len(recs) == 0 {
		t.Fatalf("ReadEventLogs: %v (len=%d)", err, len(recs))
	}
	foundDedupe := false
	for _, r := range recs {
		if strings.Contains(r.DedupeKey, "deliv-1") {
			foundDedupe = true
			break
		}
	}
	if !foundDedupe {
		t.Fatalf("expected events.jsonl to record X-GitHub-Delivery dedupe_key containing deliv-1")
	}
}

func TestWebhookSingleRuleIsolation(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()

	t.Setenv("WH_ISO_A", "iso-secret-a")
	t.Setenv("WH_ISO_B", "iso-secret-b")

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "ruleA",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Filter:       map[string]string{"repository.full_name": "AcaiHi/waking-agents"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "ruleA {{event.title}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_ISO_A"},
	})
	seedNonFSRule(t, store, Rule{
		ID:           "ruleB",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Filter:       map[string]string{"repository.full_name": "AcaiHi/waking-agents"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "ruleB {{event.title}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_ISO_B"},
	})

	prPayload, _ := json.Marshal(map[string]any{
		"action":     "opened",
		"sender":     map[string]any{"login": "contributor"},
		"repository": map[string]any{"full_name": "AcaiHi/waking-agents"},
		"pull_request": map[string]any{
			"number":   77,
			"title":    "Isolated webhook",
			"html_url": "https://github.com/AcaiHi/waking-agents/pull/77",
		},
	})

	// Hitting /v1/webhooks/ruleA MUST ONLY trigger ruleA, NEVER ruleB.
	code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/ruleA", map[string]string{
		"Authorization":     "Bearer iso-secret-a",
		"X-GitHub-Event":    "pull_request",
		"X-GitHub-Delivery": "iso-delivery-1",
	}, prPayload)
	if code != http.StatusOK {
		t.Fatalf("POST /v1/webhooks/ruleA status=%d body=%s", code, string(respBytes))
	}
	var res IngestResult
	if err := json.Unmarshal(respBytes, &res); err != nil {
		t.Fatalf("unmarshal webhook result: %v", err)
	}
	if res.RuleID != "ruleA" || res.Status != EventStatusDispatched {
		t.Fatalf("expected ruleA dispatched, got %+v", res)
	}
	calls := mockCallsSnapshot(disp)
	if len(calls) != 1 || calls[0].Rule.ID != "ruleA" {
		t.Fatalf("single-rule isolation violated: calls=%+v", calls)
	}

	// Non-matching filter on ruleA returns ignored and does not dispatch to either rule.
	otherRepoPayload, _ := json.Marshal(map[string]any{
		"action":     "opened",
		"repository": map[string]any{"full_name": "AcaiHi/other-repo"},
		"pull_request": map[string]any{
			"number": 78,
			"title":  "Other repo",
		},
	})
	code, respBytes = postWebhookRequest(t, whAddr, "/v1/webhooks/ruleA", map[string]string{
		"Authorization":     "Bearer iso-secret-a",
		"X-GitHub-Event":    "pull_request",
		"X-GitHub-Delivery": "iso-delivery-2",
	}, otherRepoPayload)
	if code != http.StatusOK {
		t.Fatalf("non-matching filter status=%d body=%s", code, string(respBytes))
	}
	var ignoredRes IngestResult
	_ = json.Unmarshal(respBytes, &ignoredRes)
	if ignoredRes.Status != EventStatusIgnored {
		t.Fatalf("expected ignored for non-matching filter, got %+v", ignoredRes)
	}
	if disp.Count() != 1 {
		t.Fatalf("expected total dispatches to remain 1, got %d", disp.Count())
	}
}

func TestWakeAddWebhookCLIValidationAndSanitization(t *testing.T) {
	home := t.TempDir()
	watchDir := t.TempDir()

	// 1. Reject --webhook on source=fs.
	if err := cmdAdd([]string{
		"--home", home,
		"--path", watchDir,
		"--webhook",
		"--webhook-token-env", "WH_CLI_TOK",
		"--session", "sess-example",
		"--prompt", "bad fs webhook",
	}); err == nil {
		t.Fatalf("expected --webhook on source=fs to fail")
	}

	// 2. Reject --webhook without --webhook-token-env or --webhook-hmac-env.
	if err := cmdAdd([]string{
		"--home", home,
		"--source", "github",
		"--webhook",
		"--session", "sess-example",
		"--prompt", "missing auth env",
	}); err == nil {
		t.Fatalf("expected --webhook without auth env vars to fail")
	}

	// 3. Reject plaintext secret prefixes and invalid env var names on --webhook-token-env / --webhook-hmac-env.
	badEnvInputs := []string{
		"ghp_exampleplaintexttoken",
		"github_pat_example",
		"sk-examplekey",
		"xoxb-example",
		"AKIAEXAMPLEKEY1234",
		"glpat-example",
		"eyJhbGciOiJIUzI1NiJ9",
		"BAD=VAL",
		"HAS SPACE",
	}
	for _, bad := range badEnvInputs {
		if err := cmdAdd([]string{
			"--home", home,
			"--source", "github",
			"--webhook",
			"--webhook-token-env", bad,
			"--session", "sess-example",
			"--prompt", "bad token env",
		}); err == nil {
			t.Fatalf("expected --webhook-token-env %q to be rejected", bad)
		}
		if err := cmdAdd([]string{
			"--home", home,
			"--source", "github",
			"--webhook",
			"--webhook-hmac-env", bad,
			"--session", "sess-example",
			"--prompt", "bad hmac env",
		}); err == nil {
			t.Fatalf("expected --webhook-hmac-env %q to be rejected", bad)
		}
	}

	// 4. Valid CLI creation persists env var names only, zero secrets in rules.json / events.jsonl.
	const tokVal = "super-sensitive-webhook-bearer-value"
	const hmacVal = "super-sensitive-webhook-hmac-value"
	t.Setenv("WH_CLI_TOK", tokVal)
	t.Setenv("WH_CLI_HMAC", hmacVal)

	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-cli-wh",
		"--source", "github",
		"--on", "pr.opened",
		"--webhook",
		"--webhook-token-env", "WH_CLI_TOK",
		"--webhook-hmac-env", "WH_CLI_HMAC",
		"--webhook-sig-header", "X-Custom-Hook-Sig",
		"--session", "sess-example",
		"--prompt", "CLI webhook {{event.title}}",
	}); err != nil {
		t.Fatalf("cmdAdd --webhook valid: %v", err)
	}

	if err := cmdList([]string{"--home", home, "--all"}); err != nil {
		t.Fatalf("cmdList with webhook rule: %v", err)
	}

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil || len(rf.Rules) != 1 {
		t.Fatalf("LoadRules: %+v err=%v", rf, err)
	}
	r := rf.Rules[0]
	if r.Webhook == nil || !r.Webhook.Enabled ||
		r.Webhook.TokenEnv != "WH_CLI_TOK" ||
		r.Webhook.HMACSecretEnv != "WH_CLI_HMAC" ||
		r.Webhook.SignatureHeader != "X-Custom-Hook-Sig" {
		t.Fatalf("unexpected persisted webhook config: %+v", r.Webhook)
	}

	// Start daemon, send a valid dual-auth webhook request, verify zero secret leakage on disk.
	disp := newMockDispatcher()
	_, _, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	body := []byte(`{"action":"opened","pull_request":{"title":"Zero secret leak"}}`)
	code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-cli-wh", map[string]string{
		"Authorization":     "Bearer " + tokVal,
		"X-Custom-Hook-Sig": computeGitHubHMAC(hmacVal, body),
		"X-GitHub-Event":    "pull_request",
		"X-GitHub-Delivery": "cli-deliv-1",
	}, body)
	if code != http.StatusOK {
		t.Fatalf("POST CLI webhook rule status=%d body=%s", code, string(respBytes))
	}

	rulesBytes, err := os.ReadFile(store.RulesPath())
	if err != nil {
		t.Fatalf("read rules.json: %v", err)
	}
	if strings.Contains(string(rulesBytes), tokVal) || strings.Contains(string(rulesBytes), hmacVal) {
		t.Fatalf("plaintext webhook secret leaked into rules.json")
	}

	eventsBytes, err := os.ReadFile(store.EventsLogPath())
	if err != nil {
		t.Fatalf("read events.jsonl: %v", err)
	}
	if strings.Contains(string(eventsBytes), tokVal) || strings.Contains(string(eventsBytes), hmacVal) {
		t.Fatalf("plaintext webhook secret leaked into events.jsonl")
	}
}

func TestDiscordThreadEnvelopeFilterFallbackRegression(t *testing.T) {
	home := t.TempDir()
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-discord-thr-id",
		"--source", "discord",
		"--on", "thread.created",
		"--filter", "channel_id=chan-1,guild_id=guild-1",
		"--debounce", "0s",
		"--cooldown", "0s",
		"--dedupe-window", "0s",
		"--repeat",
		"--session", "sess-example",
		"--prompt", "thread {{event.title}}",
	}); err != nil {
		t.Fatalf("cmdAdd discord thread rule: %v", err)
	}

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	seedNonFSRule(t, store, Rule{
		ID:           "r-discord-thr-alias",
		Enabled:      true,
		Source:       "discord",
		On:           []string{"thread.created"},
		Filter:       map[string]string{"channel": "chan-1", "guild": "guild-1"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "alias {{event.title}}",
	})

	rf, err := store.LoadRules()
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}
	disp := newMockDispatcher()
	bus := NewEventBus(store, disp, nil)
	bus.SyncRules(rf.Rules)
	ctx := context.Background()

	// 1. Envelope carrying only meta.channel / meta.parent_id / meta.guild (no meta.channel_id / meta.guild_id)
	// must still match a rule configured with --filter channel_id=...,guild_id=...
	legacyThreadEnv := EventEnvelope{
		Source:    "discord",
		EventType: "thread.created",
		DedupeKey: "discord:thread:thr-legacy",
		Actor:     "user-42",
		Title:     "Legacy Thread Meta",
		Summary:   "Thread \"Legacy Thread Meta\" created in channel chan-1",
		Meta: map[string]any{
			"channel":   "chan-1",
			"parent_id": "chan-1",
			"guild":     "guild-1",
			"thread_id": "thr-legacy",
		},
	}
	res := bus.IngestRule(ctx, "r-discord-thr-id", legacyThreadEnv)
	if res.Status != EventStatusDispatched {
		t.Fatalf("expected legacy thread meta to match channel_id/guild_id filter, got %+v", res)
	}

	// 2. Envelope carrying meta.channel_id / meta.guild_id / meta.parent_id must match both channel_id and channel rules.
	fullThreadEnv := EventEnvelope{
		Source:    "discord",
		EventType: "thread.created",
		DedupeKey: "discord:thread:thr-full",
		Actor:     "user-42",
		Title:     "Full Thread Meta",
		Meta: map[string]any{
			"channel":    "chan-1",
			"channel_id": "chan-1",
			"parent_id":  "chan-1",
			"guild":      "guild-1",
			"guild_id":   "guild-1",
			"thread_id":  "thr-full",
		},
	}
	if resID := bus.IngestRule(ctx, "r-discord-thr-id", fullThreadEnv); resID.Status != EventStatusDispatched {
		t.Fatalf("expected full thread meta to dispatch on channel_id rule, got %+v", resID)
	}
	if resAlias := bus.IngestRule(ctx, "r-discord-thr-alias", fullThreadEnv); resAlias.Status != EventStatusDispatched {
		t.Fatalf("expected full thread meta to dispatch on channel alias rule, got %+v", resAlias)
	}

	// 3. Envelope with meta.channel == thread_id and meta.parent_id == chan-1 must still match channel_id=chan-1.
	parentFallbackEnv := EventEnvelope{
		Source:    "discord",
		EventType: "thread.created",
		Title:     "Parent Fallback Thread",
		Meta: map[string]any{
			"channel":   "thr-parent-fb",
			"parent_id": "chan-1",
			"guild":     "guild-1",
		},
		Payload: json.RawMessage(`{"id":"thr-parent-fb","parent_id":"chan-1","guild_id":"guild-1"}`),
	}
	if resParent := bus.IngestRule(ctx, "r-discord-thr-id", parentFallbackEnv); resParent.Status != EventStatusDispatched {
		t.Fatalf("expected parent_id fallback to match channel_id=chan-1, got %+v", resParent)
	}

	// 4. Non-matching guild or channel must be ignored.
	mismatchEnv := EventEnvelope{
		Source:    "discord",
		EventType: "thread.created",
		Title:     "Wrong Channel Thread",
		Meta: map[string]any{
			"channel":    "chan-other",
			"channel_id": "chan-other",
			"parent_id":  "chan-other",
			"guild":      "guild-1",
			"guild_id":   "guild-1",
		},
	}
	if resMiss := bus.IngestRule(ctx, "r-discord-thr-id", mismatchEnv); resMiss.Status != EventStatusIgnored {
		t.Fatalf("expected ignored for mismatched channel_id, got %+v", resMiss)
	}

	if disp.Count() != 4 {
		t.Fatalf("expected 4 total dispatches, got %d", disp.Count())
	}
}

func TestEventBusConcurrentSyncRulesIngestRuleAndWebhookRace(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	const whTok = "race-webhook-token"
	t.Setenv("WH_RACE_TOK", whTok)

	daemon, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	baseRules := []Rule{
		{
			ID:           "r-race-bus-1",
			Enabled:      true,
			Source:       "discord",
			On:           []string{"thread.created"},
			Filter:       map[string]string{"channel_id": "chan-1", "guild_id": "guild-1"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			TargetMode:   "session",
			SessionID:    "sess-example",
			Prompt:       "bus {{event.title}}",
		},
		{
			ID:           "r-race-wh-2",
			Enabled:      true,
			Source:       "custom",
			On:           []string{"*"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			TargetMode:   "session",
			SessionID:    "sess-example",
			Prompt:       "wh {{event.title}}",
			Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_RACE_TOK"},
		},
	}
	for _, r := range baseRules {
		seedNonFSRule(t, store, r)
	}

	errCh := make(chan error, 32)
	ctx := context.Background()
	var wg sync.WaitGroup

	// Goroutine group A: concurrent SyncRules updates (updating rule config & transient rules).
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				updated := make([]Rule, len(baseRules), len(baseRules)+1)
				copy(updated, baseRules)
				updated[0].Prompt = fmt.Sprintf("bus-%d-%d {{event.title}}", gid, i)
				if i%2 == 0 {
					updated = append(updated, Rule{
						ID:           fmt.Sprintf("r-transient-%d", gid),
						Enabled:      true,
						Source:       "custom",
						On:           []string{"*"},
						Debounce:     "0s",
						Cooldown:     "0s",
						DedupeWindow: "0s",
						TargetMode:   "session",
						SessionID:    "sess-example",
						Prompt:       "transient",
					})
				}
				daemon.Bus.SyncRules(updated)
				time.Sleep(2 * time.Millisecond)
			}
		}(g)
	}

	// Goroutine group B: concurrent IngestRule & Ingest calls.
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				env := EventEnvelope{
					Source:    "discord",
					EventType: "thread.created",
					Title:     fmt.Sprintf("thr-%d-%d", gid, i),
					Meta: map[string]any{
						"channel_id": "chan-1",
						"guild_id":   "guild-1",
					},
				}
				_ = daemon.Bus.IngestRule(ctx, "r-race-bus-1", env)
				_ = daemon.Bus.Ingest(ctx, env)
			}
		}(g)
	}

	// Goroutine group C: concurrent Webhook HTTP bursts while SyncRules runs.
	client := &http.Client{Timeout: 3 * time.Second}
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				body := []byte(fmt.Sprintf(`{"event_type":"ping","title":"wh-%d-%d"}`, gid, i))
				req, err := http.NewRequest(http.MethodPost, "http://"+whAddr+"/v1/webhooks/r-race-wh-2", bytes.NewReader(body))
				if err != nil {
					errCh <- err
					return
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+whTok)
				resp, err := client.Do(req)
				if err != nil {
					errCh <- err
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
					errCh <- fmt.Errorf("unexpected webhook status %d", resp.StatusCode)
					return
				}
			}
		}(g)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent webhook/sync error: %v", err)
		}
	}
}
