package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

func TestFlagAfterPositionalArgs(t *testing.T) {
	// Point default WAKE_HOME to an empty directory so ignoring --home fails deterministically.
	t.Setenv("WAKE_HOME", t.TempDir())

	home := t.TempDir()
	watchDir := t.TempDir()

	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-pos",
		"--name", "Positional Flag Test",
		"--path", watchDir,
		"--session", "sess-1",
		"--prompt", "changed: {{events}}",
	}); err != nil {
		t.Fatalf("cmdAdd: %v", err)
	}

	// Flags AFTER positional <rule-id> (matches printUsage documentation).
	if err := cmdSetEnabled([]string{"r-pos", "--home", home}, false); err != nil {
		t.Fatalf("disable <id> --home <dir> failed: %v", err)
	}
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil || len(rf.Rules) != 1 || rf.Rules[0].Enabled {
		t.Fatalf("expected rule r-pos to be disabled, got %+v (err=%v)", rf.Rules, err)
	}

	// Test --home=<dir> syntax after positional arg.
	if err := cmdSetEnabled([]string{"r-pos", "--home=" + home}, true); err != nil {
		t.Fatalf("enable <id> --home=<dir> failed: %v", err)
	}
	rf, _ = store.LoadRules()
	if len(rf.Rules) != 1 || !rf.Rules[0].Enabled {
		t.Fatalf("expected rule r-pos to be re-enabled, got %+v", rf.Rules)
	}

	if err := cmdRemove([]string{"r-pos", "--home", home}); err != nil {
		t.Fatalf("remove <id> --home <dir> failed: %v", err)
	}
	rf, _ = store.LoadRules()
	if len(rf.Rules) != 0 {
		t.Fatalf("expected rule r-pos to be removed, got %+v", rf.Rules)
	}
}

func TestReorderFlagsEdgeCases(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	all := fs.Bool("all", false, "bool flag")
	home := fs.String("home", "", "value flag")

	// Bool flag must NOT swallow following positional arg; "--" stops reordering.
	reordered := reorderFlags(fs, []string{"pos1", "--all", "pos2", "--home", "/tmp/x", "--", "--literal"})
	if err := fs.Parse(reordered); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	if !*all || *home != "/tmp/x" {
		t.Fatalf("unexpected parsed flags: all=%v home=%q", *all, *home)
	}
	wantPos := []string{"pos1", "pos2", "--literal"}
	if fs.NArg() != len(wantPos) {
		t.Fatalf("positional args got %v, want %v", fs.Args(), wantPos)
	}
	for i, w := range wantPos {
		if fs.Arg(i) != w {
			t.Fatalf("arg[%d]=%q, want %q", i, fs.Arg(i), w)
		}
	}
}

func TestBatUnwrapFallbackWarns(t *testing.T) {
	dir := t.TempDir()

	// Case 1: unparseable .bat must warn and fall back cleanly.
	badBat := filepath.Join(dir, "agentapi.bat")
	if err := os.WriteFile(badBat, []byte("@echo off\r\necho custom shim\r\n"), 0o644); err != nil {
		t.Fatalf("write bad bat: %v", err)
	}

	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	exe, prefix := unwrapBatWrapper(badBat)
	if exe != badBat || len(prefix) != 0 {
		t.Fatalf("expected fallback to (%s, nil), got (%s, %v)", badBat, exe, prefix)
	}
	if !strings.Contains(strings.ToLower(logBuf.String()), "warn") {
		t.Fatalf("expected explicit warning when .bat unwrap fails, got log: %q", logBuf.String())
	}

	// Case 2: .bat pointing to non-existent .exe must warn and fall back.
	logBuf.Reset()
	missingTargetBat := filepath.Join(dir, "missing_target.bat")
	missingExe := filepath.Join(dir, "does_not_exist.exe")
	if err := os.WriteFile(missingTargetBat, []byte("\""+missingExe+"\" agentapi %*\r\n"), 0o644); err != nil {
		t.Fatalf("write missing target bat: %v", err)
	}
	exe, prefix = unwrapBatWrapper(missingTargetBat)
	if exe != missingTargetBat || len(prefix) != 0 {
		t.Fatalf("expected fallback for missing target exe, got (%s, %v)", exe, prefix)
	}
	if !strings.Contains(strings.ToLower(logBuf.String()), "warn") {
		t.Fatalf("expected warning when target exe missing, got: %q", logBuf.String())
	}

	// Case 3: unreadable/missing .bat file must warn and fall back.
	logBuf.Reset()
	nonExistentBat := filepath.Join(dir, "nope.bat")
	exe, prefix = unwrapBatWrapper(nonExistentBat)
	if exe != nonExistentBat || len(prefix) != 0 {
		t.Fatalf("expected fallback for unreadable bat, got (%s, %v)", exe, prefix)
	}
	if !strings.Contains(strings.ToLower(logBuf.String()), "warn") {
		t.Fatalf("expected warning when bat cannot be read, got: %q", logBuf.String())
	}

	// Case 4: valid .bat pointing to an existing exe must unwrap with zero warnings.
	logBuf.Reset()
	fakeLS := filepath.Join(dir, "language_server.exe")
	if err := os.WriteFile(fakeLS, []byte("stub"), 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}
	goodBat := filepath.Join(dir, "good_agentapi.bat")
	content := "@echo off\r\n\"" + fakeLS + "\" agentapi %*\r\n"
	if err := os.WriteFile(goodBat, []byte(content), 0o644); err != nil {
		t.Fatalf("write good bat: %v", err)
	}
	exe, prefix = unwrapBatWrapper(goodBat)
	if exe != fakeLS || len(prefix) != 1 || prefix[0] != "agentapi" {
		t.Fatalf("expected unwrapped (%s, [agentapi]), got (%s, %v)", fakeLS, exe, prefix)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("expected no warning on successful unwrap, got: %q", logBuf.String())
	}
}

func TestBuildAgentAPIArgsAndDescribe(t *testing.T) {
	d1 := &AgentAPIDispatcher{ExePath: "/usr/bin/agentapi"}
	if got := d1.Describe(); got != "/usr/bin/agentapi" {
		t.Fatalf("Describe without prefix: got %q", got)
	}
	d2 := &AgentAPIDispatcher{ExePath: "C:\\ls.exe", PrefixArgs: []string{"agentapi"}}
	if got := d2.Describe(); got != "C:\\ls.exe agentapi" {
		t.Fatalf("Describe with prefix: got %q", got)
	}

	// Session mode with as_user=true and model: MUST omit --title (mutually exclusive with --as-user).
	args, err := buildAgentAPIArgs([]string{"agentapi"}, Rule{
		ID:         "r-1",
		Name:       "PDF Watch",
		TargetMode: "session",
		SessionID:  "conv-99",
		AsUser:     true,
		Model:      "flash",
	}, "hello\nworld")
	if err != nil {
		t.Fatalf("buildAgentAPIArgs session: %v", err)
	}
	joined := strings.Join(args, "|")
	want := "agentapi|send-message|--as-user|--model=flash|--|conv-99|hello\nworld"
	if joined != want {
		t.Fatalf("session as_user=true args got %q, want %q", joined, want)
	}
	for _, a := range args {
		if strings.HasPrefix(a, "--title") {
			t.Fatalf("session as_user=true must never pass --title, got args: %v", args)
		}
	}

	// Session mode with empty name falls back to default title; as_user=false includes --title and omits --as-user/--model.
	args, err = buildAgentAPIArgs(nil, Rule{
		ID:         "r-2",
		TargetMode: "session",
		SessionID:  "conv-100",
		AsUser:     false,
		Model:      "pro",
	}, "msg")
	if err != nil {
		t.Fatalf("buildAgentAPIArgs session no-user: %v", err)
	}
	wantNoUser := "send-message|--title=Agent Wakeup: r-2|--|conv-100|msg"
	if strings.Join(args, "|") != wantNoUser {
		t.Fatalf("session as_user=false args got %q, want %q", strings.Join(args, "|"), wantNoUser)
	}

	// Empty session_id returns error.
	if _, err := buildAgentAPIArgs(nil, Rule{ID: "r-empty", TargetMode: "session"}, "msg"); err == nil {
		t.Fatalf("expected error for empty session_id")
	}

	// New conversation mode with model keeps --title.
	args, err = buildAgentAPIArgs(nil, Rule{
		ID:         "r-new",
		Name:       "Daily Summary",
		TargetMode: "new_conversation",
		Model:      "pro",
	}, "summarize")
	if err != nil {
		t.Fatalf("buildAgentAPIArgs new_conversation: %v", err)
	}
	wantNew := "new-conversation|--title=Daily Summary|--model=pro|--|summarize"
	if strings.Join(args, "|") != wantNew {
		t.Fatalf("new_conversation args got %q, want %q", strings.Join(args, "|"), wantNew)
	}

	// Dispatch with empty session_id fails fast before exec.
	if _, err := d1.Dispatch(context.Background(), Rule{ID: "r-bad", TargetMode: "session"}, "hi", nil); err == nil {
		t.Fatalf("expected Dispatch error for empty session_id")
	}
}

func TestAgentAPISendMessageFlagContract(t *testing.T) {
	// Verify mutual exclusion invariant across all mode / as_user / name / model combinations:
	// agentapi send-message forbids combining --title with --as-user.
	cases := []struct {
		name      string
		rule      Rule
		wantTitle bool
		wantUser  bool
		wantModel bool
	}{
		{
			name:      "session_as_user_named_with_model",
			rule:      Rule{ID: "c1", Name: "Watch A", TargetMode: "session", SessionID: "s1", AsUser: true, Model: "flash"},
			wantTitle: false,
			wantUser:  true,
			wantModel: true,
		},
		{
			name:      "session_as_user_unnamed_no_model",
			rule:      Rule{ID: "c2", TargetMode: "session", SessionID: "s2", AsUser: true},
			wantTitle: false,
			wantUser:  true,
			wantModel: false,
		},
		{
			name:      "session_default_mode_as_user",
			rule:      Rule{ID: "c3", Name: "Watch Default", TargetMode: "", SessionID: "s3", AsUser: true},
			wantTitle: false,
			wantUser:  true,
			wantModel: false,
		},
		{
			name:      "session_agent_message_named",
			rule:      Rule{ID: "c4", Name: "Watch B", TargetMode: "session", SessionID: "s4", AsUser: false, Model: "pro"},
			wantTitle: true,
			wantUser:  false,
			wantModel: false,
		},
		{
			name:      "session_agent_message_unnamed",
			rule:      Rule{ID: "c5", TargetMode: "session", SessionID: "s5", AsUser: false},
			wantTitle: true,
			wantUser:  false,
			wantModel: false,
		},
		{
			name:      "new_conversation_named",
			rule:      Rule{ID: "c6", Name: "New Conv", TargetMode: "new_conversation", AsUser: true, Model: "flash"},
			wantTitle: true,
			wantUser:  false,
			wantModel: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args, err := buildAgentAPIArgs(nil, tc.rule, "payload")
			if err != nil {
				t.Fatalf("buildAgentAPIArgs: %v", err)
			}
			var hasTitle, hasUser, hasModel bool
			for _, a := range args {
				if a == "--" {
					break
				}
				if strings.HasPrefix(a, "--title=") || a == "--title" {
					hasTitle = true
				}
				if a == "--as-user" {
					hasUser = true
				}
				if strings.HasPrefix(a, "--model=") || a == "--model" {
					hasModel = true
				}
			}
			if hasTitle && hasUser {
				t.Fatalf("contract violation: --title and --as-user are mutually exclusive, got %v", args)
			}
			if hasTitle != tc.wantTitle || hasUser != tc.wantUser || hasModel != tc.wantModel {
				t.Fatalf("flags mismatch: got (title=%v user=%v model=%v), want (title=%v user=%v model=%v), args=%v",
					hasTitle, hasUser, hasModel, tc.wantTitle, tc.wantUser, tc.wantModel, args)
			}
		})
	}

	// Optional live CLI contract check when agentapi is installed locally (skipped in CI without agentapi).
	exe, prefix := resolveAgentAPIBinary()
	if filepath.IsAbs(exe) {
		if _, err := os.Stat(exe); err != nil {
			t.Logf("agentapi not installed locally (%v); skipping live --help contract check", err)
			return
		}
	} else if _, err := exec.LookPath(exe); err != nil {
		t.Logf("agentapi not on PATH (%v); skipping live --help contract check", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	helpArgs := append(append([]string(nil), prefix...), "send-message", "--help")
	out, err := exec.CommandContext(ctx, exe, helpArgs...).CombinedOutput()
	if err != nil {
		t.Fatalf("live agentapi send-message --help failed: %v (%s)", err, string(out))
	}
	helpText := string(out)
	if !strings.Contains(helpText, "--as-user") || !strings.Contains(helpText, "--title") {
		t.Fatalf("unexpected agentapi send-message --help output (missing expected flags): %s", helpText)
	}
}

func TestCLISubcommandsLifecycleAndValidation(t *testing.T) {
	tmpUserHome := setTempUserHome(t)
	home := t.TempDir()
	watchDir := t.TempDir()
	t.Setenv("WAKE_HOME", home)
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")

	// Validation error paths on cmdAdd.
	badCases := [][]string{
		{"--home", home, "--prompt", "hi"},
		{"--home", home, "--path", watchDir},
		{"--home", home, "--path", filepath.Join(watchDir, "nonexistent"), "--prompt", "hi", "--new-conversation"},
		{"--home", home, "--path", watchDir, "--prompt", "hi"}, // missing session and no env
		{"--home", home, "--path", watchDir, "--prompt", "hi", "--new-conversation", "--events", "bogus"},
		{"--home", home, "--path", watchDir, "--prompt", "hi", "--new-conversation", "--debounce", "bad"},
		{"--home", home, "--path", watchDir, "--prompt", "hi", "--new-conversation", "--cooldown", "-1s"},
	}
	for _, tc := range badCases {
		if err := cmdAdd(tc); err == nil {
			t.Fatalf("expected cmdAdd(%v) to fail, got nil", tc)
		}
	}

	// Empty list (text & json).
	if err := cmdList([]string{"--home", home}); err != nil {
		t.Fatalf("cmdList empty: %v", err)
	}
	if err := cmdList([]string{"--home", home, "--all"}); err != nil {
		t.Fatalf("cmdList --all empty: %v", err)
	}

	// Add via ANTIGRAVITY_CONVERSATION_ID env var.
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "env-conv-42")
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-env",
		"--path", watchDir,
		"--glob", "*.pdf",
		"--ignore", "*.bak",
		"--no-default-ignore",
		"--prompt", "check pdf",
		"--json",
	}); err != nil {
		t.Fatalf("cmdAdd env session: %v", err)
	}

	// Duplicate ID must fail.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-env",
		"--path", watchDir,
		"--prompt", "dup",
	}); err == nil {
		t.Fatalf("expected duplicate rule id error")
	}

	// Add new-conversation repeat rule.
	if err := cmdAdd([]string{
		"--home", home,
		"--id", "r-newc",
		"--name", "Auto Report",
		"--path", watchDir,
		"--new-conversation",
		"--repeat",
		"--model", "flash",
		"--prompt", "report",
	}); err != nil {
		t.Fatalf("cmdAdd new-conversation: %v", err)
	}

	// Mark r-env as triggered-disabled to exercise TRIGGERED and DISABLED states in cmdList.
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		for i := range rf.Rules {
			if rf.Rules[i].ID == "r-env" {
				rf.Rules[i].Enabled = false
				rf.Rules[i].TriggeredCount = 1
				rf.Rules[i].LastStatus = "error"
				rf.Rules[i].LastError = "sample err"
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateRules: %v", err)
	}

	if err := cmdList([]string{"--home", home, "--all"}); err != nil {
		t.Fatalf("cmdList --all: %v", err)
	}
	if err := cmdList([]string{"--home", home, "--all", "--json"}); err != nil {
		t.Fatalf("cmdList --json: %v", err)
	}

	// Remove / enable / disable error paths.
	if err := cmdRemove([]string{"--home", home}); err == nil {
		t.Fatalf("expected usage error when remove has no id")
	}
	if err := cmdRemove([]string{"missing-id", "--home", home}); err == nil {
		t.Fatalf("expected not-found error on remove")
	}
	if err := cmdSetEnabled([]string{"--home", home}, true); err == nil {
		t.Fatalf("expected usage error when enable has no id")
	}
	if err := cmdSetEnabled([]string{"missing-id", "--home", home}, false); err == nil {
		t.Fatalf("expected not-found error on disable")
	}

	// Status (with live heartbeat and config.json check).
	cfgDir := filepath.Join(tmpUserHome, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatalf("MkdirAll config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "config.json"), []byte(`{"sidecars":{"agent-wakeup":{"enabled":true}}}`), 0o644); err != nil {
		t.Fatalf("write config.json: %v", err)
	}
	if !checkSidecarEnabledInConfig("agent-wakeup") {
		t.Fatalf("expected checkSidecarEnabledInConfig to return true")
	}
	_ = store.WriteHeartbeat(DaemonHeartbeat{
		PID:        os.Getpid(),
		StartedAt:  time.Now().Format(time.RFC3339),
		LastSeenAt: time.Now().Format(time.RFC3339),
		HomeDir:    home,
	})
	if err := cmdStatus([]string{"--home", home}); err != nil {
		t.Fatalf("cmdStatus text: %v", err)
	}
	if err := cmdStatus([]string{"--home", home, "--json"}); err != nil {
		t.Fatalf("cmdStatus json: %v", err)
	}

	// Logs (empty, then with ok + error records, text & json).
	if err := cmdLogs([]string{"--home", home}); err != nil {
		t.Fatalf("cmdLogs empty: %v", err)
	}
	_ = store.AppendEventLog(EventRecord{
		Time:       time.Now().Format(time.RFC3339),
		RuleID:     "r-env",
		TargetMode: "session",
		SessionID:  "env-conv-42",
		Changes:    []string{"[create] a.pdf"},
		Status:     "error",
		Error:      "timeout",
	})
	if err := cmdLogs([]string{"--home", home, "--tail", "5"}); err != nil {
		t.Fatalf("cmdLogs text: %v", err)
	}
	if err := cmdLogs([]string{"--home", home, "--json"}); err != nil {
		t.Fatalf("cmdLogs json: %v", err)
	}

	// cmdWait validation & timeout & real trigger.
	if err := cmdWait(nil); err == nil {
		t.Fatalf("expected cmdWait without --path to fail")
	}
	if err := cmdWait([]string{"--path", watchDir, "--timeout", "80ms", "--debounce", "20ms"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded from cmdWait, got %v", err)
	}

	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- cmdWait([]string{"--path", watchDir, "--glob", "*.txt", "--debounce", "80ms", "--timeout", "3s", "--json"})
	}()
	time.Sleep(150 * time.Millisecond)
	_ = os.WriteFile(filepath.Join(watchDir, "trigger.txt"), []byte("go"), 0o644)
	if err := <-waitErrCh; err != nil {
		t.Fatalf("cmdWait trigger failed: %v", err)
	}
}

func TestStoreStaleLockAndCorruptDataHandling(t *testing.T) {
	home := t.TempDir()
	store, err := NewStore(home)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Stale lock recovery (>30s old mod time).
	lockPath := store.LockPath()
	if err := os.WriteFile(lockPath, []byte("99999 stale\n"), 0o644); err != nil {
		t.Fatalf("seed stale lock: %v", err)
	}
	old := time.Now().Add(-2 * time.Minute)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatalf("chtimes stale lock: %v", err)
	}
	if _, err := store.UpdateRules(func(rf *RuleFile) error {
		rf.Rules = append(rf.Rules, Rule{ID: "r-stale-ok"})
		return nil
	}); err != nil {
		t.Fatalf("UpdateRules should recover stale lock, got: %v", err)
	}

	// Empty rules.json returns empty slice.
	if err := os.WriteFile(store.RulesPath(), []byte("   \n"), 0o644); err != nil {
		t.Fatalf("write empty rules: %v", err)
	}
	rf, err := store.LoadRules()
	if err != nil || len(rf.Rules) != 0 {
		t.Fatalf("expected empty RuleFile for whitespace file, got %+v (err=%v)", rf, err)
	}

	// Corrupt rules.json returns explicit error.
	if err := os.WriteFile(store.RulesPath(), []byte("{not-json"), 0o644); err != nil {
		t.Fatalf("write corrupt rules: %v", err)
	}
	if _, err := store.LoadRules(); err == nil {
		t.Fatalf("expected parse error for corrupt rules.json")
	}

	// ReadEventLogs skips corrupt JSONL lines and respects tail.
	logContent := "{\"rule_id\":\"r1\",\"status\":\"ok\"}\n{corrupt-line\n{\"rule_id\":\"r2\",\"status\":\"ok\"}\n{\"rule_id\":\"r3\",\"status\":\"ok\"}\n"
	if err := os.WriteFile(store.EventsLogPath(), []byte(logContent), 0o644); err != nil {
		t.Fatalf("write mixed events.jsonl: %v", err)
	}
	recs, err := store.ReadEventLogs(2)
	if err != nil || len(recs) != 2 || recs[0].RuleID != "r2" || recs[1].RuleID != "r3" {
		t.Fatalf("unexpected ReadEventLogs(2): %+v (err=%v)", recs, err)
	}

	// parseDurationOrDefault edge cases.
	if d, err := parseDurationOrDefault("", 5*time.Second); err != nil || d != 5*time.Second {
		t.Fatalf("expected default 5s, got %v (err=%v)", d, err)
	}
	if _, err := parseDurationOrDefault("-2s", time.Second); err == nil {
		t.Fatalf("expected error for negative duration")
	}
	if _, err := parseDurationOrDefault("invalid", time.Second); err == nil {
		t.Fatalf("expected error for invalid duration")
	}
}

func TestMatcherAndRenderPromptEdges(t *testing.T) {
	// validateEventTypes defaults, deduplication, and error.
	evs, err := validateEventTypes(nil)
	if err != nil || len(evs) != len(defaultEventTypes) {
		t.Fatalf("default events got %v (err=%v)", evs, err)
	}
	evs, err = validateEventTypes([]string{"Create", "WRITE", "create", "remove", "rename", "chmod"})
	if err != nil || len(evs) != 5 {
		t.Fatalf("dedup events got %v (err=%v)", evs, err)
	}
	if _, err := validateEventTypes([]string{"unknown"}); err == nil {
		t.Fatalf("expected error for unsupported event type")
	}

	// normalizeEventName all ops.
	allOps := normalizeEventName(fsnotify.Create | fsnotify.Write | fsnotify.Remove | fsnotify.Rename | fsnotify.Chmod)
	if len(allOps) != 5 {
		t.Fatalf("expected 5 op names, got %v", allOps)
	}

	// isIgnored matches nested directory segments (e.g. .git/objects/abc).
	root := filepath.Join(t.TempDir(), "repo")
	nestedGit := filepath.Join(root, ".git", "objects", "abc")
	if !isIgnored(root, nestedGit, defaultIgnorePatterns) {
		t.Fatalf("expected nested .git path to be ignored")
	}

	// renderPrompt: with placeholders vs without placeholders vs empty prompt.
	now := time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC)
	changes := []string{"[create] /tmp/a.pdf", "[write] /tmp/b.pdf"}

	withVars := renderPrompt(Rule{
		ID:     "w-1",
		Name:   "Papers",
		Path:   "/tmp",
		Prompt: "{{rule_id}}|{{rule_name}}|{{count}}|{{path}}|{{time}}\n{{events}}",
	}, changes, now)
	if !strings.Contains(withVars, "w-1|Papers|2|/tmp|2026-12-11T16:00:00Z") || strings.Contains(withVars, "[Agent Wakeup 觸發通知") {
		t.Fatalf("unexpected placeholder expansion: %s", withVars)
	}

	noVars := renderPrompt(Rule{
		ID:     "w-2",
		Path:   "/tmp",
		Prompt: "請處理最新檔案",
	}, changes, now)
	if !strings.Contains(noVars, "[Agent Wakeup 觸發通知 | rule=w-2") || !strings.Contains(noVars, "[create] /tmp/a.pdf") {
		t.Fatalf("expected auto-appended summary when no placeholders: %s", noVars)
	}

	emptyPrompt := renderPrompt(Rule{ID: "w-3", Path: "/tmp"}, changes, now)
	if !strings.Contains(emptyPrompt, "[Agent Wakeup w-3]") {
		t.Fatalf("expected fallback prompt for empty template: %s", emptyPrompt)
	}

	// Heartbeat edge checks.
	if isHeartbeatAlive(nil) || isHeartbeatAlive(&DaemonHeartbeat{PID: 0}) || isHeartbeatAlive(&DaemonHeartbeat{PID: os.Getpid(), LastSeenAt: "bad-time"}) {
		t.Fatalf("expected invalid heartbeats to return false")
	}
	if nonEmpty("  ", "fb") != "fb" || nonEmpty("ok", "fb") != "ok" {
		t.Fatalf("nonEmpty failed")
	}
}
