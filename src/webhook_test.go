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
	for _, badAddr := range []string{"0.0.0.0:8080", "203.0.113.50:8080", "invalid-no-port"} {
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

func TestWebhookGenericNormalizationHeadersAndDedupe(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()

	const whSecret = "generic-webhook-hmac-secret"
	t.Setenv("WH_GEN_HMAC", whSecret)

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-gen-wh",
		Enabled:      true,
		Source:       "app",
		On:           []string{"*"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "60s",
		Once:         false,
		Prompt:       "src={{event.source}}|type={{event.type}}|actor={{event.actor}}|title={{event.title}}|url={{event.url}}",
		Webhook:      &WebhookConfig{Enabled: true, HMACSecretEnv: "WH_GEN_HMAC"},
	})

	sendWH := func(hdrs map[string]string, payload map[string]any) (int, IngestResult) {
		raw, _ := json.Marshal(payload)
		allHdrs := map[string]string{
			"X-Hub-Signature-256": computeGitHubHMAC(whSecret, raw),
		}
		for k, v := range hdrs {
			allHdrs[k] = v
		}
		code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-gen-wh", allHdrs, raw)
		var res IngestResult
		_ = json.Unmarshal(respBytes, &res)
		return code, res
	}

	// 1. Full EventEnvelope JSON body with explicit event_type (omitting source defaults to rule source).
	code, res1 := sendWH(nil, map[string]any{
		"event_type": "order.submitted",
		"actor":      "alice",
		"title":      "New Order",
		"url":        "https://example.invalid/orders/1",
		"dedupe_key": "env-key-1",
	})
	if code != http.StatusOK || res1.Status != EventStatusDispatched {
		t.Fatalf("envelope case: status=%d res=%+v", code, res1)
	}

	// 2. Arbitrary JSON body with X-Event-Type header and X-Delivery-ID.
	code, res2 := sendWH(map[string]string{
		"X-Event-Type":  "order.updated",
		"X-Delivery-ID": "deliv-hdr-1",
	}, map[string]any{
		"name":  "Bob",
		"count": 2,
	})
	if code != http.StatusOK || res2.Status != EventStatusDispatched {
		t.Fatalf("X-Event-Type case: status=%d res=%+v", code, res2)
	}

	// 3. Arbitrary JSON body without X-Event-Type falls back to webhook.received and X-Request-ID dedupe.
	code, res3 := sendWH(map[string]string{
		"X-Request-ID": "req-fallback-1",
	}, map[string]any{
		"ping": true,
	})
	if code != http.StatusOK || res3.Status != EventStatusDispatched {
		t.Fatalf("default fallback case: status=%d res=%+v", code, res3)
	}

	calls := mockCallsSnapshot(disp)
	if len(calls) != 3 {
		t.Fatalf("expected 3 dispatches, got %d", len(calls))
	}
	if !strings.Contains(calls[0].Prompt, "src=app|type=order.submitted|actor=alice|title=New Order|url=https://example.invalid/orders/1") {
		t.Fatalf("unexpected envelope prompt: %q", calls[0].Prompt)
	}
	if !strings.Contains(calls[1].Prompt, "src=app|type=order.updated") {
		t.Fatalf("unexpected X-Event-Type prompt: %q", calls[1].Prompt)
	}
	if !strings.Contains(calls[2].Prompt, "src=app|type=webhook.received") {
		t.Fatalf("unexpected default fallback prompt: %q", calls[2].Prompt)
	}

	// Duplicate X-Delivery-ID ("deliv-hdr-1") must be deduplicated without dispatching.
	beforeDedupe := disp.Count()
	code, dupRes := sendWH(map[string]string{
		"X-Event-Type":  "order.updated",
		"X-Delivery-ID": "deliv-hdr-1",
	}, map[string]any{"name": "Bob"})
	if code != http.StatusOK || dupRes.Status != EventStatusDeduped {
		t.Fatalf("duplicate X-Delivery-ID: expected 200 + deduped, got %d %+v", code, dupRes)
	}
	// Duplicate X-Request-ID ("req-fallback-1") must also be deduplicated.
	code, dupReqRes := sendWH(map[string]string{
		"X-Request-ID": "req-fallback-1",
	}, map[string]any{"ping": true})
	if code != http.StatusOK || dupReqRes.Status != EventStatusDeduped {
		t.Fatalf("duplicate X-Request-ID: expected 200 + deduped, got %d %+v", code, dupReqRes)
	}
	if disp.Count() != beforeDedupe {
		t.Fatalf("duplicate deliveries dispatched unexpectedly: count=%d want=%d", disp.Count(), beforeDedupe)
	}

	recs, err := store.ReadEventLogs(20)
	if err != nil || len(recs) == 0 {
		t.Fatalf("ReadEventLogs: %v (len=%d)", err, len(recs))
	}
	foundDedupe := false
	for _, r := range recs {
		if strings.Contains(r.DedupeKey, "deliv-hdr-1") {
			foundDedupe = true
			break
		}
	}
	if !foundDedupe {
		t.Fatalf("expected events.jsonl to record X-Delivery-ID dedupe_key containing deliv-hdr-1")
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
		"event_type": "pr.opened",
		"actor":      "contributor",
		"title":      "Isolated webhook",
		"url":        "https://github.com/AcaiHi/waking-agents/pull/77",
		"payload": map[string]any{
			"repository": map[string]any{"full_name": "AcaiHi/waking-agents"},
		},
	})

	// Hitting /v1/webhooks/ruleA MUST ONLY trigger ruleA, NEVER ruleB.
	code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/ruleA", map[string]string{
		"Authorization": "Bearer iso-secret-a",
		"X-Delivery-ID": "iso-delivery-1",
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
		"event_type": "pr.opened",
		"title":      "Other repo",
		"payload": map[string]any{
			"repository": map[string]any{"full_name": "AcaiHi/other-repo"},
		},
	})
	code, respBytes = postWebhookRequest(t, whAddr, "/v1/webhooks/ruleA", map[string]string{
		"Authorization": "Bearer iso-secret-a",
		"X-Delivery-ID": "iso-delivery-2",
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

	body := []byte(`{"event_type":"pr.opened","title":"Zero secret leak"}`)
	code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-cli-wh", map[string]string{
		"Authorization":     "Bearer " + tokVal,
		"X-Custom-Hook-Sig": computeGitHubHMAC(hmacVal, body),
		"X-Delivery-ID":     "cli-deliv-1",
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

func TestWebhookTopLevelEventTypePreservesBusinessFields(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	const tok = "biz-fields-tok"
	t.Setenv("WH_BIZ_TOK", tok)

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-biz",
		Enabled:      true,
		Source:       "backend",
		On:           []string{"order.created"},
		Filter:       map[string]string{"payload.tier": "pro"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "type={{event.type}}|payload={{event.payload}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_BIZ_TOK"},
	})

	// 1. Third-party JSON with top-level "event_type" and custom business fields (no explicit "payload"):
	// raw JSON must be preserved into env.Payload so --filter payload.* and {{event.payload}} work.
	bizBody := []byte(`{"event_type":"order.created","order_id":"ord-99","amount":250,"tier":"pro"}`)
	code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-biz", map[string]string{
		"Authorization": "Bearer " + tok,
	}, bizBody)
	var res WebhookIngestResponse
	_ = json.Unmarshal(respBytes, &res)
	if code != http.StatusOK || res.Status != EventStatusDispatched {
		t.Fatalf("expected 200 dispatched for top-level event_type with business fields, got %d %+v", code, res)
	}
	calls := mockCallsSnapshot(disp)
	if len(calls) != 1 || !strings.Contains(calls[0].Prompt, `"order_id":"ord-99"`) || !strings.Contains(calls[0].Prompt, `"amount":250`) {
		t.Fatalf("expected preserved business fields in {{event.payload}}, got %+v", calls)
	}

	// 2. Non-matching custom business field must be filtered out (ignored).
	ignoredBody := []byte(`{"event_type":"order.created","order_id":"ord-100","tier":"free"}`)
	code, respBytes = postWebhookRequest(t, whAddr, "/v1/webhooks/r-biz", map[string]string{
		"Authorization": "Bearer " + tok,
	}, ignoredBody)
	_ = json.Unmarshal(respBytes, &res)
	if code != http.StatusOK || res.Status != EventStatusIgnored {
		t.Fatalf("expected ignored for tier=free, got %d %+v", code, res)
	}

	// 3. Pure EventEnvelope (only known 11 keys, no payload) keeps env.Payload empty.
	req, _ := http.NewRequest(http.MethodPost, "/v1/webhooks/r-biz", nil)
	pureEnv, err := normalizeWebhookEvent(req, []byte(`{"event_type":"order.created","actor":"alice","title":"Pure"}`), Rule{Source: "backend"})
	if err != nil {
		t.Fatalf("normalize pure envelope: %v", err)
	}
	if len(pureEnv.Payload) != 0 {
		t.Fatalf("expected empty Payload for pure EventEnvelope without extra keys, got %s", string(pureEnv.Payload))
	}

	// 4. Explicit payload alongside extra keys preserves explicit payload without overwriting.
	explicitEnv, err := normalizeWebhookEvent(req, []byte(`{"event_type":"order.created","extra":1,"payload":{"inner":"kept"}}`), Rule{Source: "backend"})
	if err != nil {
		t.Fatalf("normalize explicit payload envelope: %v", err)
	}
	if string(explicitEnv.Payload) != `{"inner":"kept"}` {
		t.Fatalf("expected explicit payload preserved, got %s", string(explicitEnv.Payload))
	}
}

func TestWebhookHeaderValidationLimitsAndCharset(t *testing.T) {
	home := t.TempDir()
	disp := newMockDispatcher()
	const tok = "hdr-val-tok"
	t.Setenv("WH_HDR_TOK", tok)

	_, store, _, _, whAddr, cancel, done := startWebhookTestDaemon(t, home, disp, "")
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-hdr-val",
		Enabled:      true,
		Source:       "backend",
		On:           []string{"*"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "60s",
		Once:         false,
		Prompt:       "ok {{event.type}}",
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_HDR_TOK"},
	})

	badCases := []struct {
		name string
		hdrs map[string]string
		body []byte
	}{
		{
			name: "x_event_type_too_long",
			hdrs: map[string]string{"X-Event-Type": strings.Repeat("e", maxEventIdentifierBytes+1)},
			body: []byte(`{"ok":true}`),
		},
		{
			name: "x_event_type_whitespace",
			hdrs: map[string]string{"X-Event-Type": "order created"},
			body: []byte(`{"ok":true}`),
		},
		{
			name: "x_event_type_invalid_chars",
			hdrs: map[string]string{"X-Event-Type": "order;inject"},
			body: []byte(`{"ok":true}`),
		},
		{
			name: "x_delivery_id_too_long",
			hdrs: map[string]string{"X-Event-Type": "order.created", "X-Delivery-ID": strings.Repeat("d", maxDedupeKeyBytes+1)},
			body: []byte(`{"ok":true}`),
		},
		{
			name: "x_request_id_too_long",
			hdrs: map[string]string{"X-Event-Type": "order.created", "X-Request-ID": strings.Repeat("r", maxDedupeKeyBytes+1)},
			body: []byte(`{"ok":true}`),
		},
		{
			name: "envelope_event_type_newline",
			hdrs: nil,
			body: []byte(`{"event_type":"order\ninjected"}`),
		},
		{
			name: "envelope_dedupe_key_newline",
			hdrs: nil,
			body: []byte(`{"event_type":"order.created","dedupe_key":"k1\nk2"}`),
		},
	}

	for _, tc := range badCases {
		hdrs := map[string]string{"Authorization": "Bearer " + tok}
		for k, v := range tc.hdrs {
			hdrs[k] = v
		}
		code, respBytes := postWebhookRequest(t, whAddr, "/v1/webhooks/r-hdr-val", hdrs, tc.body)
		if code != http.StatusBadRequest {
			t.Fatalf("case %s: expected HTTP 400, got %d (%s)", tc.name, code, string(respBytes))
		}
	}

	// Valid boundary headers must succeed with 200 OK.
	validCode, validBody := postWebhookRequest(t, whAddr, "/v1/webhooks/r-hdr-val", map[string]string{
		"Authorization": "Bearer " + tok,
		"X-Event-Type":  "Order.Created:v1/us-west_2",
		"X-Delivery-ID": strings.Repeat("k", maxDedupeKeyBytes),
	}, []byte(`{"ok":true}`))
	if validCode != http.StatusOK {
		t.Fatalf("expected 200 for valid boundary headers, got %d (%s)", validCode, string(validBody))
	}
}
