package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const sidecarConfigRelative = `.gemini/config/config.json`

// version is injected at build time via -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

func formatVersion() string {
	return "wake " + version
}

func main() {
	log.SetFlags(log.LstdFlags)

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	sub := strings.ToLower(strings.TrimSpace(os.Args[1]))
	args := os.Args[2:]

	var err error
	switch sub {
	case "add":
		err = cmdAdd(args)
	case "list", "ls":
		err = cmdList(args)
	case "remove", "rm", "delete":
		err = cmdRemove(args)
	case "enable":
		err = cmdSetEnabled(args, true)
	case "disable":
		err = cmdSetEnabled(args, false)
	case "prune":
		err = cmdPrune(args)
	case "status":
		err = cmdStatus(args)
	case "logs":
		err = cmdLogs(args)
	case "wait":
		err = cmdWait(args)
	case "daemon":
		err = cmdDaemon(args)
	case "install-sidecar":
		err = cmdInstallSidecar(args)
	case "uninstall-sidecar":
		err = cmdUninstallSidecar(args)
	case "version", "--version", "-version", "-v":
		fmt.Println(formatVersion())
		return
	case "help", "-h", "--help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", sub)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			fmt.Fprintf(os.Stderr, "timeout: %v\n", err)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`wake - Event-driven session wakeup tool for Antigravity agents

Usage:
  wake add     --path <dir|file> --prompt <text> [options]
  wake list    [--all] [--json] [--home <dir>]
  wake remove  <rule-id> [--home <dir>]
  wake enable            <rule-id> [--home <dir>]
  wake disable           <rule-id> [--home <dir>]
  wake prune             [--days 0] [--include-disabled] [--dry-run] [--json] [--home <dir>]
  wake status            [--json] [--home <dir>]
  wake logs    [--tail 20] [--json] [--home <dir>]
  wake wait              --path <dir|file> [options]
  wake daemon            [--poll 500ms] [--home <dir>]
  wake install-sidecar   [--config-dir <dir>] [--binary <path>] [--json]
  wake uninstall-sidecar [--config-dir <dir>] [--json]
  wake version           (or --version / -v)

Run "wake <subcommand> --help" for detailed options.
`)
}

// reorderFlags moves flag tokens ahead of positional arguments so Go's standard flag.FlagSet
// accepts flags both before and after positional args (e.g. "wake remove <id> --home <dir>").
func reorderFlags(fs *flag.FlagSet, args []string) []string {
	boolFlags := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) {
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			boolFlags[f.Name] = true
		}
	})

	var flags []string
	var positionals []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positionals = append(positionals, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			flags = append(flags, arg)
			if strings.Contains(arg, "=") {
				continue
			}
			name := strings.TrimLeft(arg, "-")
			if name == "h" || name == "help" || boolFlags[name] {
				continue
			}
			if fs.Lookup(name) != nil && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positionals = append(positionals, arg)
	}
	if len(positionals) == 0 {
		return flags
	}
	return append(append(flags, "--"), positionals...)
}

func cmdAdd(args []string) error {
	fs := flag.NewFlagSet("add", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory (default: ~/.gemini/antigravity/waking-agents)")
	targetPath := fs.String("path", "", "Directory or file path to watch (required)")
	prompt := fs.String("prompt", "", "Message sent to the target session when triggered (required)")
	name := fs.String("name", "", "Human-readable label for the rule")
	id := fs.String("id", "", "Custom rule ID (auto-generated if omitted)")
	sessionID := fs.String("session", "", "Target conversation ID (defaults to ANTIGRAVITY_CONVERSATION_ID)")
	newConv := fs.Bool("new-conversation", false, "Start a new conversation instead of messaging an existing session")
	asUser := fs.Bool("as-user", true, "Use agentapi send-message --as-user (Sidecar only; default true)")
	model := fs.String("model", "", "Optional model tier/ID for --as-user or --new-conversation (e.g. flash, pro)")
	eventsCSV := fs.String("events", strings.Join(defaultEventTypes, ","), "Comma-separated events: create,write,remove,rename,chmod")
	globCSV := fs.String("glob", "", "Comma-separated filename glob patterns (e.g. '*.pdf,report_*.json')")
	ignoreCSV := fs.String("ignore", "", "Additional comma-separated ignore patterns")
	noDefaultIgnore := fs.Bool("no-default-ignore", false, "Disable built-in temp/system file ignore patterns")
	recursive := fs.Bool("recursive", false, "Recursively watch subdirectories (including newly created ones)")
	debounceStr := fs.String("debounce", defaultDebounce, "Quiet window before firing (e.g. 500ms, 1s)")
	cooldownStr := fs.String("cooldown", defaultCooldown, "Minimum interval between repeat triggers (e.g. 3s, 30s)")
	once := fs.Bool("once", true, "Auto-disable rule after first successful trigger (set --once=false for repeat)")
	repeat := fs.Bool("repeat", false, "Shorthand for --once=false (keep watching after each trigger)")
	jsonOut := fs.Bool("json", false, "Print created rule as JSON")

	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	if strings.TrimSpace(*targetPath) == "" {
		return errors.New("--path is required")
	}
	if strings.TrimSpace(*prompt) == "" {
		return errors.New("--prompt is required")
	}

	absPath, err := filepath.Abs(strings.TrimSpace(*targetPath))
	if err != nil {
		return fmt.Errorf("resolve path: %w", err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("target path does not exist: %w", err)
	}

	events, err := validateEventTypes(parseCSV(*eventsCSV))
	if err != nil {
		return err
	}
	if _, err := parseDurationOrDefault(*debounceStr, time.Second); err != nil {
		return fmt.Errorf("invalid --debounce: %w", err)
	}
	if _, err := parseDurationOrDefault(*cooldownStr, 3*time.Second); err != nil {
		return fmt.Errorf("invalid --cooldown: %w", err)
	}

	targetMode := "session"
	resolvedSession := strings.TrimSpace(*sessionID)
	if *newConv {
		targetMode = "new_conversation"
		resolvedSession = ""
	} else {
		if resolvedSession == "" {
			resolvedSession = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
		}
		if resolvedSession == "" {
			return errors.New("--session is required when ANTIGRAVITY_CONVERSATION_ID is not set (or pass --new-conversation)")
		}
	}

	var ignores []string
	if !*noDefaultIgnore {
		ignores = append(ignores, defaultIgnorePatterns...)
	}
	ignores = append(ignores, parseCSV(*ignoreCSV)...)

	ruleID := strings.TrimSpace(*id)
	if ruleID == "" {
		ruleID = generateRuleID()
	}

	effectiveOnce := *once
	if *repeat {
		effectiveOnce = false
	}

	now := time.Now().Format(time.RFC3339)
	rule := Rule{
		ID:         ruleID,
		Name:       strings.TrimSpace(*name),
		Enabled:    true,
		Path:       absPath,
		IsFile:     !info.IsDir(),
		Recursive:  *recursive && info.IsDir(),
		Events:     events,
		Globs:      parseCSV(*globCSV),
		Ignores:    ignores,
		Debounce:   strings.TrimSpace(*debounceStr),
		Cooldown:   strings.TrimSpace(*cooldownStr),
		Once:       effectiveOnce,
		TargetMode: targetMode,
		SessionID:  resolvedSession,
		AsUser:     *asUser,
		Model:      strings.TrimSpace(*model),
		Prompt:     strings.TrimSpace(*prompt),
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		for _, existing := range rf.Rules {
			if existing.ID == rule.ID {
				return fmt.Errorf("rule id %q already exists", rule.ID)
			}
		}
		rf.Rules = append(rf.Rules, rule)
		return nil
	})
	if err != nil {
		return err
	}

	if *jsonOut {
		return printJSON(rule)
	}

	fmt.Printf("Added watch rule %s\n", rule.ID)
	fmt.Printf("  Path:      %s (recursive=%v, is_file=%v)\n", rule.Path, rule.Recursive, rule.IsFile)
	if rule.TargetMode == "new_conversation" {
		fmt.Printf("  Target:    new conversation\n")
	} else {
		fmt.Printf("  Target:    session %s (as_user=%v)\n", rule.SessionID, rule.AsUser)
	}
	fmt.Printf("  Events:    %s | debounce=%s | once=%v\n", strings.Join(rule.Events, ","), rule.Debounce, rule.Once)
	if len(rule.Globs) > 0 {
		fmt.Printf("  Globs:     %s\n", strings.Join(rule.Globs, ","))
	}

	// Surface a helpful warning if the daemon isn't running yet.
	if !isDaemonHealthy(store) {
		fmt.Println("  Notice:    Agent Wakeup daemon is not currently running. Enable 'Agent Wakeup' in Antigravity Automations Dashboard so this rule executes persistently.")
	}
	return nil
}

func cmdList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	showAll := fs.Bool("all", false, "Include disabled and completed rules")
	jsonOut := fs.Bool("json", false, "Output as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	rf, err := store.LoadRules()
	if err != nil {
		return err
	}

	filtered := make([]Rule, 0, len(rf.Rules))
	for _, r := range rf.Rules {
		if *showAll || r.Enabled {
			filtered = append(filtered, r)
		}
	}

	if *jsonOut {
		return printJSON(filtered)
	}
	if len(filtered) == 0 {
		if *showAll {
			fmt.Println("No watch rules configured.")
		} else {
			fmt.Println("No active watch rules. Use --all to inspect disabled/completed rules.")
		}
		return nil
	}

	for _, r := range filtered {
		state := "ACTIVE"
		if !r.Enabled {
			if r.Once && r.TriggeredCount > 0 {
				state = "TRIGGERED"
			} else {
				state = "DISABLED"
			}
		}
		label := r.ID
		if r.Name != "" {
			label = fmt.Sprintf("%s (%s)", r.ID, r.Name)
		}
		target := "new-conversation"
		if r.TargetMode != "new_conversation" {
			target = "session:" + r.SessionID
		}
		fmt.Printf("[%s] %s\n", state, label)
		fmt.Printf("  path=%s recursive=%v once=%v events=%s\n", r.Path, r.Recursive, r.Once, strings.Join(r.Events, ","))
		if len(r.Globs) > 0 {
			fmt.Printf("  globs=%s\n", strings.Join(r.Globs, ","))
		}
		fmt.Printf("  target=%s triggered=%d last=%s status=%s\n", target, r.TriggeredCount, nonEmpty(r.LastTriggeredAt, "-"), nonEmpty(r.LastStatus, "-"))
		if r.LastError != "" {
			fmt.Printf("  last_error=%s\n", r.LastError)
		}
	}
	return nil
}

func cmdRemove(args []string) error {
	fs := flag.NewFlagSet("remove", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("usage: wake remove <rule-id>")
	}
	ruleID := strings.TrimSpace(fs.Arg(0))
	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}

	found := false
	_, err = store.UpdateRules(func(rf *RuleFile) error {
		next := make([]Rule, 0, len(rf.Rules))
		for _, r := range rf.Rules {
			if r.ID == ruleID {
				found = true
				continue
			}
			next = append(next, r)
		}
		if !found {
			return fmt.Errorf("rule %q not found", ruleID)
		}
		rf.Rules = next
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("Removed rule %s\n", ruleID)
	return nil
}

func cmdSetEnabled(args []string, enabled bool) error {
	verb := "enable"
	if !enabled {
		verb = "disable"
	}
	fs := flag.NewFlagSet(verb, flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return fmt.Errorf("usage: wake %s <rule-id>", verb)
	}
	ruleID := strings.TrimSpace(fs.Arg(0))
	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}

	_, err = store.UpdateRules(func(rf *RuleFile) error {
		for i := range rf.Rules {
			if rf.Rules[i].ID == ruleID {
				rf.Rules[i].Enabled = enabled
				rf.Rules[i].UpdatedAt = time.Now().Format(time.RFC3339)
				return nil
			}
		}
		return fmt.Errorf("rule %q not found", ruleID)
	})
	if err != nil {
		return err
	}
	fmt.Printf("Set rule %s enabled=%v\n", ruleID, enabled)
	return nil
}

func isRulePrunable(r Rule, includeDisabled bool, cutoff time.Time) bool {
	// Never prune active rules.
	if r.Enabled {
		return false
	}
	isTriggeredOnce := r.Once && r.TriggeredCount > 0
	if !includeDisabled && !isTriggeredOnce {
		return false
	}
	if !cutoff.IsZero() {
		tsStr := nonEmpty(r.LastTriggeredAt, nonEmpty(r.UpdatedAt, r.CreatedAt))
		ts, err := time.Parse(time.RFC3339, tsStr)
		if err != nil {
			return false
		}
		if !ts.Before(cutoff) {
			return false
		}
	}
	return true
}

func cmdPrune(args []string) error {
	fs := flag.NewFlagSet("prune", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	days := fs.Int("days", 0, "Only prune rules older than N days (0 = all matching completed rules)")
	includeDisabled := fs.Bool("include-disabled", false, "Also prune manually disabled rules in addition to completed one-shot rules")
	dryRun := fs.Bool("dry-run", false, "Preview rules that would be pruned without modifying rules.json")
	jsonOut := fs.Bool("json", false, "Output prune summary as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}
	if *days < 0 {
		return errors.New("--days cannot be negative")
	}

	var cutoff time.Time
	if *days > 0 {
		cutoff = time.Now().Add(-time.Duration(*days) * 24 * time.Hour)
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}

	var removedIDs []string
	var remaining int

	if *dryRun {
		rf, err := store.LoadRules()
		if err != nil {
			return err
		}
		for _, r := range rf.Rules {
			if isRulePrunable(r, *includeDisabled, cutoff) {
				removedIDs = append(removedIDs, r.ID)
			} else {
				remaining++
			}
		}
	} else {
		rf, err := store.UpdateRules(func(rf *RuleFile) error {
			kept := make([]Rule, 0, len(rf.Rules))
			for _, r := range rf.Rules {
				if isRulePrunable(r, *includeDisabled, cutoff) {
					removedIDs = append(removedIDs, r.ID)
					continue
				}
				kept = append(kept, r)
			}
			rf.Rules = kept
			return nil
		})
		if err != nil {
			return err
		}
		remaining = len(rf.Rules)
	}

	if removedIDs == nil {
		removedIDs = []string{}
	}
	if *jsonOut {
		return printJSON(map[string]any{
			"dry_run":     *dryRun,
			"pruned":      len(removedIDs),
			"pruned_ids":  removedIDs,
			"remaining":   remaining,
			"rules_path":  store.RulesPath(),
		})
	}

	if len(removedIDs) == 0 {
		fmt.Printf("No rules eligible for pruning (%d remaining).\n", remaining)
		return nil
	}
	if *dryRun {
		fmt.Printf("[dry-run] Would prune %d rule(s) (%d remaining): %s\n", len(removedIDs), remaining, strings.Join(removedIDs, ", "))
		return nil
	}
	fmt.Printf("Pruned %d rule(s) (%d remaining): %s\n", len(removedIDs), remaining, strings.Join(removedIDs, ", "))
	return nil
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	jsonOut := fs.Bool("json", false, "Output status as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	rf, err := store.LoadRules()
	if err != nil {
		return err
	}
	activeCount := 0
	for _, r := range rf.Rules {
		if r.Enabled {
			activeCount++
		}
	}
	hb, _ := store.ReadHeartbeat()
	running := isHeartbeatAlive(hb)
	sidecarEnabled := checkSidecarEnabledInConfig("agent-wakeup")

	status := map[string]any{
		"daemon_running":  running,
		"sidecar_enabled": sidecarEnabled,
		"home_dir":        store.HomeDir,
		"rules_path":      store.RulesPath(),
		"events_log_path": store.EventsLogPath(),
		"total_rules":     len(rf.Rules),
		"active_rules":    activeCount,
		"heartbeat":       hb,
	}
	if *jsonOut {
		return printJSON(status)
	}

	fmt.Printf("Daemon running:   %v\n", running)
	fmt.Printf("Sidecar enabled:  %v\n", sidecarEnabled)
	if hb != nil {
		fmt.Printf("Daemon PID:       %d (last seen %s, has_ls=%v)\n", hb.PID, hb.LastSeenAt, hb.HasLSAddress)
		fmt.Printf("Watched dirs:     %d\n", hb.WatchedDirs)
	}
	fmt.Printf("Rules:            %d active / %d total (%s)\n", activeCount, len(rf.Rules), store.RulesPath())
	fmt.Printf("Events log:       %s\n", store.EventsLogPath())
	return nil
}

func cmdLogs(args []string) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	tail := fs.Int("tail", 20, "Number of recent event records to show")
	jsonOut := fs.Bool("json", false, "Output as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	recs, err := store.ReadEventLogs(*tail)
	if err != nil {
		return err
	}
	if *jsonOut {
		return printJSON(recs)
	}
	if len(recs) == 0 {
		fmt.Println("No event dispatch logs yet.")
		return nil
	}
	for _, r := range recs {
		fmt.Printf("%s [%s] rule=%s mode=%s session=%s changes=%d\n",
			r.Time, strings.ToUpper(r.Status), r.RuleID, r.TargetMode, nonEmpty(r.SessionID, "-"), len(r.Changes))
		for _, c := range r.Changes {
			fmt.Printf("  %s\n", c)
		}
		if r.Error != "" {
			fmt.Printf("  error: %s\n", r.Error)
		}
	}
	return nil
}

func cmdWait(args []string) error {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	targetPath := fs.String("path", "", "Directory or file path to watch (required)")
	eventsCSV := fs.String("events", strings.Join(defaultEventTypes, ","), "Comma-separated events: create,write,remove,rename,chmod")
	globCSV := fs.String("glob", "", "Comma-separated filename glob patterns")
	ignoreCSV := fs.String("ignore", "", "Additional comma-separated ignore patterns")
	noDefaultIgnore := fs.Bool("no-default-ignore", false, "Disable built-in temp/system file ignore patterns")
	recursive := fs.Bool("recursive", false, "Recursively watch subdirectories")
	debounceStr := fs.String("debounce", defaultDebounce, "Quiet window before returning (e.g. 500ms, 1s)")
	timeoutStr := fs.String("timeout", "0s", "Maximum wait time before exiting with code 2 (0s = wait forever)")
	jsonOut := fs.Bool("json", false, "Output triggered event payload as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	if strings.TrimSpace(*targetPath) == "" {
		return errors.New("--path is required")
	}
	absPath, err := filepath.Abs(strings.TrimSpace(*targetPath))
	if err != nil {
		return err
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("target path does not exist: %w", err)
	}
	events, err := validateEventTypes(parseCSV(*eventsCSV))
	if err != nil {
		return err
	}
	timeout, err := parseDurationOrDefault(*timeoutStr, 0)
	if err != nil {
		return fmt.Errorf("invalid --timeout: %w", err)
	}
	if _, err := parseDurationOrDefault(*debounceStr, time.Second); err != nil {
		return fmt.Errorf("invalid --debounce: %w", err)
	}

	var ignores []string
	if !*noDefaultIgnore {
		ignores = append(ignores, defaultIgnorePatterns...)
	}
	ignores = append(ignores, parseCSV(*ignoreCSV)...)

	rule := Rule{
		ID:        "wait",
		Enabled:   true,
		Path:      absPath,
		IsFile:    !info.IsDir(),
		Recursive: *recursive && info.IsDir(),
		Events:    events,
		Globs:     parseCSV(*globCSV),
		Ignores:   ignores,
		Debounce:  strings.TrimSpace(*debounceStr),
		Once:      true,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	changes, at, err := RunWait(ctx, rule, timeout)
	if err != nil {
		return err
	}

	if *jsonOut {
		return printJSON(map[string]any{
			"path":    absPath,
			"time":    at.Format(time.RFC3339),
			"count":   len(changes),
			"changes": changes,
		})
	}
	fmt.Printf("Triggered at %s (%d change(s) under %s):\n", at.Format(time.RFC3339), len(changes), absPath)
	for _, c := range changes {
		fmt.Printf("  %s\n", c)
	}
	return nil
}

func cmdDaemon(args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	pollStr := fs.String("poll", "500ms", "Interval for hot-reloading rules.json")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	poll, err := parseDurationOrDefault(*pollStr, 500*time.Millisecond)
	if err != nil {
		return fmt.Errorf("invalid --poll: %w", err)
	}
	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	d := NewDaemon(store, NewAgentAPIDispatcher(), poll)
	return d.Run(ctx)
}

func isHeartbeatAlive(hb *DaemonHeartbeat) bool {
	if hb == nil || hb.PID <= 0 {
		return false
	}
	if !isPIDAlive(hb.PID) {
		return false
	}
	lastSeen, err := time.Parse(time.RFC3339, hb.LastSeenAt)
	if err != nil {
		return false
	}
	return time.Since(lastSeen) < 20*time.Second
}

func isDaemonHealthy(store *Store) bool {
	hb, err := store.ReadHeartbeat()
	if err != nil {
		return false
	}
	return isHeartbeatAlive(hb)
}

func checkSidecarEnabledInConfig(sidecarID string) bool {
	home, err := os.UserHomeDir()
	if err != nil {
		return false
	}
	data, err := os.ReadFile(filepath.Join(home, filepath.FromSlash(sidecarConfigRelative)))
	if err != nil {
		return false
	}
	var cfg struct {
		Sidecars map[string]struct {
			Enabled bool `json:"enabled"`
		} `json:"sidecars"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return false
	}
	entry, ok := cfg.Sidecars[sidecarID]
	return ok && entry.Enabled
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}
