package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const mockConnectorSourceCode = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type ruleCfg struct {
	ProtocolVersion int               ` + "`json:\"protocol_version\"`" + `
	RuleID          string            ` + "`json:\"rule_id\"`" + `
	Source          string            ` + "`json:\"source\"`" + `
	On              []string          ` + "`json:\"on,omitempty\"`" + `
	Filter          map[string]string ` + "`json:\"filter,omitempty\"`" + `
	Config          map[string]any    ` + "`json:\"config,omitempty\"`" + `
	SecretEnv       string            ` + "`json:\"secret_env,omitempty\"`" + `
	Secret          string            ` + "`json:\"secret,omitempty\"`" + `
}

func cfgStr(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

func appendLine(path, line string) {
	if path == "" {
		return
	}
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, line)
	_ = f.Close()
}

func main() {
	br := bufio.NewReader(os.Stdin)
	line, err := br.ReadString('\n')
	if err != nil && len(strings.TrimSpace(line)) == 0 {
		fmt.Fprintf(os.Stderr, "failed reading config: %v\n", err)
		os.Exit(2)
	}

	var cfg ruleCfg
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "invalid config json: %v\n", err)
		os.Exit(2)
	}

	exePath, _ := os.Executable()
	mode := cfgStr(cfg.Config, "mode")
	if mode == "" {
		mode = "emit_and_wait"
	}

	if spawnLog := cfgStr(cfg.Config, "spawn_log"); spawnLog != "" {
		appendLine(spawnLog, fmt.Sprintf("%d|%s|%s|%s",
			time.Now().UnixNano(), cfg.RuleID, exePath, strings.Join(os.Args[1:], ",")))
	}

	fmt.Fprintf(os.Stderr, "mock connector started rule=%s source=%s mode=%s\n", cfg.RuleID, cfg.Source, mode)

	switch mode {
	case "crash_fast":
		fmt.Fprintln(os.Stderr, "simulated crash")
		os.Exit(1)
	case "ignore_eof":
		if readyFile := cfgStr(cfg.Config, "ready_file"); readyFile != "" {
			_ = os.WriteFile(readyFile, []byte("started\n"), 0o644)
		}
		time.Sleep(30 * time.Second)
		return
	case "skip_emit_wait_eof":
		_, _ = io.Copy(io.Discard, br)
		return
	case "gcs_prefix_emit":
		out, _ := json.Marshal(map[string]any{
			"id":         "evt_gcs_" + cfg.RuleID,
			"source":     "gcs",
			"event_type": "object.created",
			"dedupe_key": "gcs:my-bucket/dir/sub/file1.json:301:1",
			"timestamp":  time.Now().UTC().Format(time.RFC3339),
			"title":      "gs://my-bucket/dir/sub/file1.json",
			"meta": map[string]any{
				"bucket":         "my-bucket",
				"object":         "dir/sub/file1.json",
				"generation":     "301",
				"metageneration": "1",
			},
		})
		fmt.Fprintln(os.Stdout, string(out))
		_, _ = io.Copy(io.Discard, br)
		return
	case "oversized_then_valid":
		// Emit a >2 MiB line first, then a normal valid NDJSON event.
		huge := strings.Repeat("x", (2<<20)+65536)
		fmt.Fprintf(os.Stdout, "{\"id\":\"evt_huge\",\"source\":\"%s\",\"event_type\":\"pr.opened\",\"title\":\"%s\"}\n", cfg.Source, huge)
		out, _ := json.Marshal(map[string]any{
			"id":         "evt_after_huge_" + cfg.RuleID,
			"source":     cfg.Source,
			"event_type": "pr.opened",
			"timestamp":  time.Now().UTC().Format(time.RFC3339),
			"title":      "Survived oversized line",
		})
		fmt.Fprintln(os.Stdout, string(out))
		_, _ = io.Copy(io.Discard, br)
		return
	case "protocol_noise_and_emit":
		// Blank lines and invalid JSON lines must be tolerated by supervisor.
		fmt.Fprintln(os.Stdout, "")
		fmt.Fprintln(os.Stdout, "   ")
		fmt.Fprintln(os.Stdout, "{not-valid-json")
		// Mismatched source must be dropped with warning without dispatching.
		mismatch, _ := json.Marshal(map[string]any{
			"id":         "evt_wrong_src",
			"source":     "other-source",
			"event_type": "pr.opened",
			"title":      "Should be dropped",
		})
		fmt.Fprintln(os.Stdout, string(mismatch))
		// Omitted source must be filled from rule source by supervisor.
		noSource, _ := json.Marshal(map[string]any{
			"id":         "evt_fill_src",
			"event_type": "pr.opened",
			"title":      "Filled source event",
		})
		fmt.Fprintln(os.Stdout, string(noSource))
	}

	expectSecretEnv := cfgStr(cfg.Config, "expect_secret_env")
	secretMatched := "false"
	if expectSecretEnv == "" || cfg.Secret == os.Getenv(expectSecretEnv) {
		secretMatched = "true"
	}

	evType := cfgStr(cfg.Config, "emit_type")
	if evType == "" {
		evType = "pr.opened"
	}
	dedupeKey := cfgStr(cfg.Config, "dedupe_key")
	title := cfgStr(cfg.Config, "emit_title")
	if title == "" {
		title = "Synthetic event for " + cfg.RuleID
	}

	out, _ := json.Marshal(map[string]any{
		"id":         "evt_" + cfg.RuleID,
		"source":     cfg.Source,
		"event_type": evType,
		"dedupe_key": dedupeKey,
		"timestamp":  time.Now().UTC().Format(time.RFC3339),
		"actor":      "contributor",
		"title":      title,
		"url":        "https://github.com/AcaiHi/waking-agents/pull/13",
		"summary":    "mock connector payload",
		"meta": map[string]any{
			"exe":            exePath,
			"args":           strings.Join(os.Args[1:], ","),
			"secret_matched": secretMatched,
			"secret_len":     len(cfg.Secret),
			"secret_env":     cfg.SecretEnv,
			"rule_id":        cfg.RuleID,
		},
	})
	fmt.Fprintln(os.Stdout, string(out))

	// Wait cleanly until supervisor closes stdin (EOF).
	_, _ = io.Copy(io.Discard, br)
	if exitLog := cfgStr(cfg.Config, "exit_log"); exitLog != "" {
		appendLine(exitLog, fmt.Sprintf("clean-exit|%s", cfg.RuleID))
	}
}
`

func buildMockConnectorBinary(t *testing.T) string {
	t.Helper()
	srcDir := t.TempDir()
	mainPath := filepath.Join(srcDir, "main.go")
	if err := os.WriteFile(mainPath, []byte(mockConnectorSourceCode), 0o644); err != nil {
		t.Fatalf("write mock connector source: %v", err)
	}
	binName := "mock-connector"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(srcDir, binName)
	cmd := exec.Command("go", "build", "-o", binPath, mainPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build mock connector binary: %v\n%s", err, string(out))
	}
	return binPath
}

func copyExecutable(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("MkdirAll %s: %v", filepath.Dir(dst), err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

func connectorExeName(source string) string {
	name := "wake-source-" + source
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return name
}

func writeConnectorsRegistry(t *testing.T, home string, entries map[string]map[string]any) {
	t.Helper()
	payload := map[string]any{
		"connectors": entries,
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		t.Fatalf("marshal connectors.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, "connectors.json"), raw, 0o644); err != nil {
		t.Fatalf("write connectors.json: %v", err)
	}
}

func waitForDispatches(t *testing.T, disp *mockDispatcher, want int, timeout time.Duration) []recordedDispatch {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := mockCallsSnapshot(disp)
		if len(snap) >= want {
			return snap
		}
		time.Sleep(25 * time.Millisecond)
	}
	snap := mockCallsSnapshot(disp)
	t.Fatalf("timed out waiting for %d dispatch(es), got %d (%+v)", want, len(snap), snap)
	return nil
}

func TestSupervisorDiscoveryPriorityRegistryDirPath(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)

	// Case 1: connectors.json overrides <home>/connectors/ and PATH.
	t.Run("registry_wins_over_dir_and_path", func(t *testing.T) {
		home := t.TempDir()
		pathDir := t.TempDir()
		t.Setenv("PATH", pathDir+string(os.PathListSeparator)+os.Getenv("PATH"))

		regBin := filepath.Join(t.TempDir(), connectorExeName("prioreg"))
		dirBin := filepath.Join(home, "connectors", connectorExeName("prioreg"))
		pathBin := filepath.Join(pathDir, connectorExeName("prioreg"))
		copyExecutable(t, baseBin, regBin)
		copyExecutable(t, baseBin, dirBin)
		copyExecutable(t, baseBin, pathBin)

		writeConnectorsRegistry(t, home, map[string]map[string]any{
			"prioreg": {
				"command": regBin,
				"args":    []string{"--origin=registry"},
			},
		})

		disp := newMockDispatcher()
		store, _, _, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-prio-reg",
			Enabled:      true,
			Source:       "prioreg",
			On:           []string{"pr.opened"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "exe={{event.meta.exe}}|args={{event.meta.args}}",
		})

		calls := waitForDispatches(t, disp, 1, 5*time.Second)
		if !strings.Contains(calls[0].Prompt, regBin) || !strings.Contains(calls[0].Prompt, "--origin=registry") {
			t.Fatalf("expected connectors.json binary %q to win, got prompt %q", regBin, calls[0].Prompt)
		}
	})

	// Case 2: <home>/connectors/wake-source-<name>[.exe] wins over PATH when not in connectors.json.
	t.Run("dir_wins_over_path", func(t *testing.T) {
		home := t.TempDir()
		pathDir := t.TempDir()
		t.Setenv("PATH", pathDir+string(os.PathListSeparator)+os.Getenv("PATH"))

		dirBin := filepath.Join(home, "connectors", connectorExeName("priodir"))
		pathBin := filepath.Join(pathDir, connectorExeName("priodir"))
		copyExecutable(t, baseBin, dirBin)
		copyExecutable(t, baseBin, pathBin)

		disp := newMockDispatcher()
		store, _, _, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-prio-dir",
			Enabled:      true,
			Source:       "priodir",
			On:           []string{"pr.opened"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "exe={{event.meta.exe}}",
		})

		calls := waitForDispatches(t, disp, 1, 5*time.Second)
		if !strings.Contains(strings.ToLower(calls[0].Prompt), strings.ToLower(dirBin)) {
			t.Fatalf("expected <home>/connectors binary %q to win over PATH, got prompt %q", dirBin, calls[0].Prompt)
		}
	})

	// Case 3: PATH fallback works when neither connectors.json nor <home>/connectors/ has the connector.
	t.Run("path_fallback", func(t *testing.T) {
		home := t.TempDir()
		pathDir := t.TempDir()
		t.Setenv("PATH", pathDir+string(os.PathListSeparator)+os.Getenv("PATH"))

		pathBin := filepath.Join(pathDir, connectorExeName("priopath"))
		copyExecutable(t, baseBin, pathBin)

		disp := newMockDispatcher()
		store, _, _, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:           "r-prio-path",
			Enabled:      true,
			Source:       "priopath",
			On:           []string{"pr.opened"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			Prompt:       "exe={{event.meta.exe}}",
		})

		calls := waitForDispatches(t, disp, 1, 5*time.Second)
		if !strings.Contains(strings.ToLower(calls[0].Prompt), strings.ToLower(pathBin)) {
			t.Fatalf("expected PATH binary %q to be used, got prompt %q", pathBin, calls[0].Prompt)
		}
	})
}

func TestSupervisorStdioProtocolSecretIsolationAndSingleRuleRouting(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)
	home := t.TempDir()
	copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("github")))

	const secretValue = "ghp_syntheticSupervisorSecret987654"
	t.Setenv("MOCK_GITHUB_SECRET", secretValue)
	t.Setenv("MOCK_EXPECT_SECRET", secretValue)

	disp := newMockDispatcher()
	store, _, _, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	// Rule 1 emits protocol noise (blank lines, bad JSON, mismatched source, omitted source) + normal event.
	seedNonFSRule(t, store, Rule{
		ID:           "r-proto-1",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		SecretEnv:    "MOCK_GITHUB_SECRET",
		ConnectorConfig: map[string]any{
			"mode":              "protocol_noise_and_emit",
			"expect_secret_env": "MOCK_EXPECT_SECRET",
		},
		Prompt: "rule={{rule_id}}|title={{event.title}}|matched={{event.meta.secret_matched}}",
	})

	// Rule 2 shares source="github" and On=["pr.opened"] but its own connector stays idle on stdin EOF wait.
	// It must NOT receive Rule 1's stdout events (IngestRule isolation).
	seedNonFSRule(t, store, Rule{
		ID:           "r-proto-2",
		Enabled:      true,
		Source:       "github",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		SecretEnv:    "MOCK_GITHUB_SECRET",
		ConnectorConfig: map[string]any{
			"mode": "skip_emit_wait_eof",
		},
		Prompt: "should-never-fire {{event.title}}",
	})

	// Expect exactly 2 dispatches from r-proto-1 (Filled source event + main event) and 0 from r-proto-2.
	calls := waitForDispatches(t, disp, 2, 5*time.Second)
	time.Sleep(250 * time.Millisecond)
	calls = mockCallsSnapshot(disp)
	if len(calls) != 2 {
		t.Fatalf("expected exactly 2 dispatches (mismatched source dropped, r-proto-2 isolated), got %d: %+v", len(calls), calls)
	}
	for _, c := range calls {
		if c.Rule.ID != "r-proto-1" {
			t.Fatalf("cross-rule delivery leak! expected r-proto-1 only, got %q (%q)", c.Rule.ID, c.Prompt)
		}
		if strings.Contains(c.Prompt, "Should be dropped") {
			t.Fatalf("mismatched source event was not dropped: %q", c.Prompt)
		}
	}
	if !strings.Contains(calls[0].Prompt, "Filled source event") || !strings.Contains(calls[1].Prompt, "matched=true") {
		t.Fatalf("unexpected protocol dispatch prompts: %+v", calls)
	}

	// Ensure plaintext secret never hits rules.json, events.jsonl, or daemon.json.
	for _, p := range []string{store.RulesPath(), store.EventsLogPath(), store.HeartbeatPath()} {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if strings.Contains(string(raw), secretValue) {
			t.Fatalf("plaintext secret leaked into %s", p)
		}
	}
}

func TestSupervisorMissingSecretEnvMissingConnectorAndWebhookSkip(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)
	home := t.TempDir()
	copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("mocksec")))
	copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("mockwh")))

	spawnLog := filepath.Join(t.TempDir(), "spawns.log")

	// 1. Missing/empty SecretEnv blocks spawning subprocess, writes non-secret last_error, zero crash-loop.
	t.Setenv("EMPTY_SECRET_VAR", "")
	disp := newMockDispatcher()
	store, addr, token, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-missing-sec",
		Enabled:      true,
		Source:       "mocksec",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		SecretEnv:    "UNSET_MOCK_SECRET_VAR",
		ConnectorConfig: map[string]any{
			"spawn_log": spawnLog,
		},
		Prompt: "missing sec",
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-empty-sec",
		Enabled:      true,
		Source:       "mocksec",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		SecretEnv:    "EMPTY_SECRET_VAR",
		ConnectorConfig: map[string]any{
			"spawn_log": spawnLog,
		},
		Prompt: "empty sec",
	})

	// 2. Missing connector for non-fs rule must NOT error or crash-loop (push-only mode via wake emit).
	seedNonFSRule(t, store, Rule{
		ID:           "r-push-only",
		Enabled:      true,
		Source:       "pushonly",
		On:           []string{"custom.ping"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Prompt:       "push={{event.title}}",
	})

	// 3. Webhook.Enabled == true skips spawning subprocess unless ConnectorConfig["enable_connector"] == true.
	seedNonFSRule(t, store, Rule{
		ID:           "r-wh-skip",
		Enabled:      true,
		Source:       "mockwh",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_TOK_ENV"},
		ConnectorConfig: map[string]any{
			"spawn_log": spawnLog,
		},
		Prompt: "wh skip",
	})

	// Wait for supervisor to record LastError on missing/empty secret rules.
	deadline := time.Now().Add(4 * time.Second)
	var byID map[string]Rule
	for time.Now().Before(deadline) {
		rf, _ := store.LoadRules()
		byID = make(map[string]Rule, len(rf.Rules))
		for _, r := range rf.Rules {
			byID[r.ID] = r
		}
		if byID["r-missing-sec"].LastError != "" && byID["r-empty-sec"].LastError != "" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	if !strings.Contains(byID["r-missing-sec"].LastError, "UNSET_MOCK_SECRET_VAR") {
		t.Fatalf("expected non-secret last_error referencing UNSET_MOCK_SECRET_VAR, got %q", byID["r-missing-sec"].LastError)
	}
	if !strings.Contains(byID["r-empty-sec"].LastError, "EMPTY_SECRET_VAR") {
		t.Fatalf("expected non-secret last_error referencing EMPTY_SECRET_VAR, got %q", byID["r-empty-sec"].LastError)
	}
	if byID["r-push-only"].LastError != "" || !byID["r-push-only"].Enabled {
		t.Fatalf("push-only rule without connector must stay enabled with no error, got %+v", byID["r-push-only"])
	}
	if byID["r-wh-skip"].LastError != "" {
		t.Fatalf("webhook skip rule should have no error, got %+v", byID["r-wh-skip"])
	}

	// Confirm NONE of the above rules spawned a connector subprocess.
	time.Sleep(250 * time.Millisecond)
	if _, err := os.Stat(spawnLog); err == nil {
		raw, _ := os.ReadFile(spawnLog)
		t.Fatalf("expected zero connector spawns for missing-secret and webhook-only rules, got:\n%s", string(raw))
	}

	// Verify push-only rule still works via POST /v1/emit (wake emit).
	emitBody, _ := json.Marshal(EventEnvelope{
		Source:    "pushonly",
		EventType: "custom.ping",
		Title:     "via-emit",
	})
	code, resp := postEmitJSON(t, addr, token, emitBody)
	if code != 200 {
		t.Fatalf("POST /v1/emit pushonly failed: %d %s", code, string(resp))
	}
	calls := waitForDispatches(t, disp, 1, 3*time.Second)
	if calls[0].Rule.ID != "r-push-only" || !strings.Contains(calls[0].Prompt, "push=via-emit") {
		t.Fatalf("unexpected pushonly dispatch: %+v", calls[0])
	}

	// Now enable ConnectorConfig["enable_connector"] = true on a Webhook.Enabled rule -> MUST spawn!
	seedNonFSRule(t, store, Rule{
		ID:           "r-wh-enable-conn",
		Enabled:      true,
		Source:       "mockwh",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		Webhook:      &WebhookConfig{Enabled: true, TokenEnv: "WH_TOK_ENV"},
		ConnectorConfig: map[string]any{
			"enable_connector": true,
			"spawn_log":        spawnLog,
			"emit_title":       "hybrid-webhook-connector",
		},
		Prompt: "hybrid={{event.title}}",
	})

	calls = waitForDispatches(t, disp, 2, 5*time.Second)
	if calls[1].Rule.ID != "r-wh-enable-conn" || !strings.Contains(calls[1].Prompt, "hybrid=hybrid-webhook-connector") {
		t.Fatalf("expected hybrid webhook+connector rule to spawn and dispatch, got %+v", calls[1])
	}
}

func TestSupervisorCrashBackoffAndGracefulShutdown(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)

	// Part A: Crash exponential backoff (1s -> 2s ...).
	t.Run("exponential_backoff_on_crash", func(t *testing.T) {
		home := t.TempDir()
		copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("crashy")))
		spawnLog := filepath.Join(t.TempDir(), "crash-spawns.log")

		disp := newMockDispatcher()
		store, _, _, cancel, done := startTestDaemon(t, home, disp)
		defer func() {
			cancel()
			<-done
		}()

		seedNonFSRule(t, store, Rule{
			ID:       "r-crash",
			Enabled:  true,
			Source:   "crashy",
			On:       []string{"pr.opened"},
			Debounce: "0s",
			Cooldown: "0s",
			Once:     false,
			ConnectorConfig: map[string]any{
				"mode":      "crash_fast",
				"spawn_log": spawnLog,
			},
			Prompt: "crash",
		})

		// Wait until at least 3 spawns occur: initial (t0) -> ~1s (t1) -> ~2s (t2).
		deadline := time.Now().Add(6 * time.Second)
		var lines []string
		for time.Now().Before(deadline) {
			raw, err := os.ReadFile(spawnLog)
			if err == nil {
				var nonEmpty []string
				for _, l := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
					if strings.TrimSpace(l) != "" {
						nonEmpty = append(nonEmpty, l)
					}
				}
				if len(nonEmpty) >= 3 {
					lines = nonEmpty
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		if len(lines) < 3 {
			t.Fatalf("expected >= 3 spawn attempts within 6s, got %d (%v)", len(lines), lines)
		}

		parseTS := func(line string) int64 {
			parts := strings.SplitN(line, "|", 2)
			var ts int64
			_, _ = fmt.Sscan(parts[0], &ts)
			return ts
		}
		t0 := time.Unix(0, parseTS(lines[0]))
		t1 := time.Unix(0, parseTS(lines[1]))
		t2 := time.Unix(0, parseTS(lines[2]))
		d1 := t1.Sub(t0)
		d2 := t2.Sub(t1)
		if d1 < 750*time.Millisecond {
			t.Fatalf("first restart backoff too short (crash-loop?): %v", d1)
		}
		if d2 < 1500*time.Millisecond || d2 <= d1 {
			t.Fatalf("expected exponential backoff d2 (~2s) > d1 (~1s), got d1=%v d2=%v", d1, d2)
		}
	})

	// Part B: Graceful shutdown via stdin EOF (<3s) AND forced kill on hung child (~3s) without leaked handles.
	t.Run("graceful_stdin_eof_and_forced_timeout_shutdown", func(t *testing.T) {
		home := t.TempDir()
		copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("graceful")))
		copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("hung")))

		exitLog := filepath.Join(t.TempDir(), "exit.log")
		readyFile := filepath.Join(t.TempDir(), "hung.ready")

		disp := newMockDispatcher()
		store, _, _, cancel, done := startTestDaemon(t, home, disp)

		seedNonFSRule(t, store, Rule{
			ID:           "r-graceful",
			Enabled:      true,
			Source:       "graceful",
			On:           []string{"pr.opened"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			ConnectorConfig: map[string]any{
				"mode":     "emit_and_wait",
				"exit_log": exitLog,
			},
			Prompt: "graceful={{event.title}}",
		})
		seedNonFSRule(t, store, Rule{
			ID:           "r-hung",
			Enabled:      true,
			Source:       "hung",
			On:           []string{"pr.opened"},
			Debounce:     "0s",
			Cooldown:     "0s",
			DedupeWindow: "0s",
			Once:         false,
			ConnectorConfig: map[string]any{
				"mode":       "ignore_eof",
				"ready_file": readyFile,
			},
			Prompt: "hung",
		})

		waitForDispatches(t, disp, 1, 5*time.Second)
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(readyFile); err == nil {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, err := os.Stat(readyFile); err != nil {
			cancel()
			<-done
			t.Fatalf("hung child did not start in time")
		}

		shutStart := time.Now()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("daemon.Run error on shutdown: %v", err)
			}
		case <-time.After(6 * time.Second):
			t.Fatalf("daemon shutdown hung waiting for connectors (exceeded 6s)")
		}
		shutElapsed := time.Since(shutStart)
		if shutElapsed < 2500*time.Millisecond {
			t.Fatalf("expected daemon to wait ~3s graceful window before force-killing hung child, finished in %v", shutElapsed)
		}

		// Graceful connector must have exited cleanly on stdin EOF.
		rawExit, err := os.ReadFile(exitLog)
		if err != nil || !strings.Contains(string(rawExit), "clean-exit|r-graceful") {
			t.Fatalf("expected clean-exit log for r-graceful, got %q (err=%v)", string(rawExit), err)
		}
	})
}

func TestConnectorsCLIListAndTest(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)

	// Compile the real wake CLI binary to test `wake connectors list` & `wake connectors test` black-box.
	wakeBinName := "wake"
	if runtime.GOOS == "windows" {
		wakeBinName += ".exe"
	}
	wakeBin := filepath.Join(t.TempDir(), wakeBinName)
	buildCmd := exec.Command("go", "build", "-o", wakeBin, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build wake CLI: %v\n%s", err, string(out))
	}

	home := t.TempDir()
	pathDir := t.TempDir()
	t.Setenv("PATH", pathDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	regBin := filepath.Join(t.TempDir(), connectorExeName("regsrc"))
	dirBin := filepath.Join(home, "connectors", connectorExeName("dirsrc"))
	pathBin := filepath.Join(pathDir, connectorExeName("pathsrc"))
	copyExecutable(t, baseBin, regBin)
	copyExecutable(t, baseBin, dirBin)
	copyExecutable(t, baseBin, pathBin)

	writeConnectorsRegistry(t, home, map[string]map[string]any{
		"regsrc": {
			"command": regBin,
			"args":    []string{"--from=registry"},
		},
	})

	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	seedNonFSRule(t, store, Rule{
		ID:       "r-cli-dir",
		Enabled:  true,
		Source:   "dirsrc",
		On:       []string{"pr.opened"},
		Debounce: "0s",
		Cooldown: "0s",
		Once:     false,
		Prompt:   "test",
	})

	// 1. wake connectors list --json
	listOut, err := exec.Command(wakeBin, "connectors", "list", "--home", home, "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("wake connectors list --json failed: %v\n%s", err, string(listOut))
	}
	listText := string(listOut)
	for _, want := range []string{"regsrc", "dirsrc", "pathsrc", "registry", "dir", "path"} {
		if !strings.Contains(listText, want) {
			t.Fatalf("wake connectors list --json missing %q:\n%s", want, listText)
		}
	}

	// Text mode must also succeed cleanly.
	if out, err := exec.Command(wakeBin, "connectors", "list", "--home", home).CombinedOutput(); err != nil {
		t.Fatalf("wake connectors list text failed: %v\n%s", err, string(out))
	}

	// 2. wake connectors test <name> --on ... --filter ... --secret-env ... --timeout 600ms --json
	const cliSecret = "ghp_syntheticCLITestSecret12345"
	t.Setenv("CLI_MOCK_SECRET", cliSecret)

	testCmd := exec.Command(wakeBin,
		"connectors", "test", "dirsrc",
		"--home", home,
		"--on", "pr.opened",
		"--filter", "repo=AcaiHi/waking-agents",
		"--secret-env", "CLI_MOCK_SECRET",
		"--timeout", "800ms",
		"--json",
	)
	var testStdout, testStderr bytes.Buffer
	testCmd.Stdout = &testStdout
	testCmd.Stderr = &testStderr
	if err := testCmd.Run(); err != nil {
		t.Fatalf("wake connectors test dirsrc failed: %v\nstdout:\n%s\nstderr:\n%s", err, testStdout.String(), testStderr.String())
	}
	combined := testStdout.String() + "\n" + testStderr.String()
	if strings.Contains(combined, cliSecret) {
		t.Fatalf("wake connectors test leaked plaintext secret into output!")
	}
	if !strings.Contains(testStdout.String(), "pr.opened") {
		t.Fatalf("expected collected pr.opened event in wake connectors test stdout, got:\n%s", testStdout.String())
	}

	// 3. wake connectors test with missing secret env var or missing connector must fail non-zero.
	t.Setenv("MISSING_CLI_SECRET", "")
	errMissingSec := exec.Command(wakeBin, "connectors", "test", "dirsrc", "--home", home, "--secret-env", "MISSING_CLI_SECRET", "--timeout", "300ms").Run()
	if errMissingSec == nil {
		t.Fatalf("expected wake connectors test with empty --secret-env to fail")
	}
	var exitErr *exec.ExitError
	if errMissingConn := exec.Command(wakeBin, "connectors", "test", "does-not-exist", "--home", home, "--timeout", "300ms").Run(); errMissingConn == nil || !errors.As(errMissingConn, &exitErr) {
		t.Fatalf("expected wake connectors test for missing connector to exit non-zero, got %v", errMissingConn)
	}
}

func TestSupervisorGCSPrefixFilterDispatch(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)
	home := t.TempDir()
	copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("gcs")))

	disp := newMockDispatcher()
	store, _, _, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-gcs-obj-prefix",
		Enabled:      true,
		Source:       "gcs",
		On:           []string{"object.created"},
		Filter:       map[string]string{"bucket": "my-bucket", "object": "dir/"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		ConnectorConfig: map[string]any{
			"mode": "gcs_prefix_emit",
		},
		Prompt: "obj={{event.meta.object}}",
	})
	seedNonFSRule(t, store, Rule{
		ID:           "r-gcs-pfx",
		Enabled:      true,
		Source:       "gcs",
		On:           []string{"object.created"},
		Filter:       map[string]string{"bucket": "my-bucket", "prefix": "dir/"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		ConnectorConfig: map[string]any{
			"mode": "gcs_prefix_emit",
		},
		Prompt: "pfx={{event.meta.object}}",
	})

	calls := waitForDispatches(t, disp, 2, 5*time.Second)
	gotIDs := map[string]string{}
	for _, c := range calls {
		gotIDs[c.Rule.ID] = c.Prompt
	}
	if gotIDs["r-gcs-obj-prefix"] != "obj=dir/sub/file1.json" {
		t.Fatalf("expected r-gcs-obj-prefix to match and dispatch, got %+v", gotIDs)
	}
	if gotIDs["r-gcs-pfx"] != "pfx=dir/sub/file1.json" {
		t.Fatalf("expected r-gcs-pfx to match and dispatch, got %+v", gotIDs)
	}
}

func TestSupervisorOversizedStdoutLineRecovery(t *testing.T) {
	baseBin := buildMockConnectorBinary(t)
	home := t.TempDir()
	copyExecutable(t, baseBin, filepath.Join(home, "connectors", connectorExeName("hugeout")))

	disp := newMockDispatcher()
	store, _, _, cancel, done := startTestDaemon(t, home, disp)
	defer func() {
		cancel()
		<-done
	}()

	seedNonFSRule(t, store, Rule{
		ID:           "r-huge-line",
		Enabled:      true,
		Source:       "hugeout",
		On:           []string{"pr.opened"},
		Debounce:     "0s",
		Cooldown:     "0s",
		DedupeWindow: "0s",
		Once:         false,
		ConnectorConfig: map[string]any{
			"mode": "oversized_then_valid",
		},
		Prompt: "title={{event.title}}",
	})

	calls := waitForDispatches(t, disp, 1, 5*time.Second)
	if len(calls) != 1 || calls[0].Prompt != "title=Survived oversized line" {
		t.Fatalf("expected supervisor to survive >2 MiB line and dispatch subsequent event, got %+v", calls)
	}
}
