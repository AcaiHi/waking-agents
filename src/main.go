package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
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
	case "emit":
		err = cmdEmit(args)
	case "connectors":
		err = cmdConnectors(args)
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
  wake add     [--source <name>] --path <dir|file> --prompt <text> [options]
  wake emit    --source <name> --type <event_type> [options]
  wake connectors list   [--home <dir>] [--json]
  wake connectors test   <name> [--rule <id>] [--on <t1,t2>] [--filter <k=v>] [--secret-env <VAR>] [--timeout 10s] [--home <dir>] [--json]
  wake list    [--all] [--json] [--home <dir>]
  wake remove  <rule-id> [--home <dir>]
  wake enable            <rule-id> [--home <dir>]
  wake disable           <rule-id> [--home <dir>]
  wake prune             [--days 0] [--include-disabled] [--dry-run] [--json] [--home <dir>]
  wake status            [--json] [--home <dir>]
  wake logs    [--tail 20] [--json] [--home <dir>]
  wake wait              --path <dir|file> [options]
  wake daemon            [--poll 500ms] [--listen 127.0.0.1:0] [--webhook-addr <addr>] [--home <dir>]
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

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

var envVarNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

var knownTokenPrefixes = []string{
	"ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_",
	"glpat-", "xoxb-", "xoxp-", "sk-", "AKIA", "AIza", "ya29.", "eyJ",
}

func validateEnvVarName(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("env var name cannot be empty")
	}
	if strings.ContainsAny(raw, " \t\r\n=") {
		return "", fmt.Errorf("invalid env var name %q: must not contain whitespace or '='", raw)
	}
	for _, prefix := range knownTokenPrefixes {
		if strings.HasPrefix(raw, prefix) {
			return "", fmt.Errorf("invalid env var name %q: looks like a plaintext token (%s...); pass an environment variable name instead", raw, prefix)
		}
	}
	if !envVarNamePattern.MatchString(raw) {
		return "", fmt.Errorf("invalid env var name %q: must match ^[A-Za-z_][A-Za-z0-9_]*$", raw)
	}
	return raw, nil
}

func normalizeOnTypes(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, item := range items {
		low := strings.ToLower(strings.TrimSpace(item))
		if low == "" || seen[low] {
			continue
		}
		seen[low] = true
		out = append(out, low)
	}
	return out
}

func formatFilterMap(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, m[k]))
	}
	return strings.Join(parts, ",")
}

func cmdAdd(args []string) error {
	fs := flag.NewFlagSet("add", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory (default: ~/.gemini/antigravity/waking-agents)")
	sourceStr := fs.String("source", "fs", "Event source (default: fs; e.g. github, gcs, discord, custom)")
	targetPath := fs.String("path", "", "Directory or file path to watch (required for source=fs)")
	prompt := fs.String("prompt", "", "Message sent to the target session when triggered (required)")
	name := fs.String("name", "", "Human-readable label for the rule")
	id := fs.String("id", "", "Custom rule ID (auto-generated if omitted)")
	sessionID := fs.String("session", "", "Target conversation ID (defaults to ANTIGRAVITY_CONVERSATION_ID)")
	newConv := fs.Bool("new-conversation", false, "Start a new conversation instead of messaging an existing session")
	asUser := fs.Bool("as-user", true, "Use agentapi send-message --as-user (Sidecar only; default true)")
	model := fs.String("model", "", "Optional model tier/ID for --as-user or --new-conversation (e.g. flash, pro)")
	eventsCSV := fs.String("events", strings.Join(defaultEventTypes, ","), "Comma-separated fs events: create,write,remove,rename,chmod")
	onCSV := fs.String("on", "", "Comma-separated event types for non-fs sources (e.g. pr.opened,pr.*)")
	var filterSpecs stringSliceFlag
	fs.Var(&filterSpecs, "filter", "Key=value filter for non-fs events (repeatable or comma-separated)")
	globCSV := fs.String("glob", "", "Comma-separated filename glob patterns (e.g. '*.pdf,report_*.json')")
	ignoreCSV := fs.String("ignore", "", "Additional comma-separated ignore patterns")
	noDefaultIgnore := fs.Bool("no-default-ignore", false, "Disable built-in temp/system file ignore patterns")
	recursive := fs.Bool("recursive", false, "Recursively watch subdirectories (including newly created ones)")
	debounceStr := fs.String("debounce", "", "Quiet window before firing (default: 1s for fs, 0s for non-fs)")
	cooldownStr := fs.String("cooldown", defaultCooldown, "Minimum interval between repeat triggers (e.g. 3s, 30s)")
	dedupeWindowStr := fs.String("dedupe-window", defaultDedupeWindow, "Sliding dedupe_key window for non-fs events (e.g. 60s, 0s to disable)")
	secretEnv := fs.String("secret-env", "", "Environment variable name holding connector secret (never stores plaintext secret)")
	webhookEnabled := fs.Bool("webhook", false, "Enable inbound loopback webhook endpoint for this rule (non-fs only)")
	webhookTokenEnv := fs.String("webhook-token-env", "", "Environment variable name holding inbound webhook Bearer token")
	webhookHMACEnv := fs.String("webhook-hmac-env", "", "Environment variable name holding inbound webhook HMAC-SHA256 secret")
	webhookSigHeader := fs.String("webhook-sig-header", "", "HTTP header carrying webhook HMAC signature (default: X-Hub-Signature-256)")
	once := fs.Bool("once", true, "Auto-disable rule after first successful trigger (set --once=false for repeat)")
	repeat := fs.Bool("repeat", false, "Shorthand for --once=false (keep watching after each trigger)")
	jsonOut := fs.Bool("json", false, "Print created rule as JSON")

	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	source := strings.ToLower(strings.TrimSpace(*sourceStr))
	if source == "" {
		source = "fs"
	}

	if strings.TrimSpace(*prompt) == "" {
		return errors.New("--prompt is required")
	}

	var absPath string
	var isFile bool
	var isDir bool
	var events []string
	var ignores []string
	var globs []string
	var onTypes []string
	var filters map[string]string

	if source == "fs" {
		if visited["on"] || strings.TrimSpace(*onCSV) != "" {
			return errors.New("--on is only supported for non-fs sources (use --events for fs)")
		}
		if strings.TrimSpace(*targetPath) == "" {
			return errors.New("--path is required")
		}
		var err error
		absPath, err = filepath.Abs(strings.TrimSpace(*targetPath))
		if err != nil {
			return fmt.Errorf("resolve path: %w", err)
		}
		info, err := os.Stat(absPath)
		if err != nil {
			return fmt.Errorf("target path does not exist: %w", err)
		}
		isFile = !info.IsDir()
		isDir = info.IsDir()

		events, err = validateEventTypes(parseCSV(*eventsCSV))
		if err != nil {
			return err
		}
		if !*noDefaultIgnore {
			ignores = append(ignores, defaultIgnorePatterns...)
		}
		ignores = append(ignores, parseCSV(*ignoreCSV)...)
		globs = parseCSV(*globCSV)
	} else {
		if visited["events"] {
			return errors.New("--events is only supported for source=fs (use --on for non-fs sources)")
		}
		if strings.TrimSpace(*targetPath) != "" {
			absPath = strings.TrimSpace(*targetPath)
		}
		onTypes = normalizeOnTypes(parseCSV(*onCSV))
		var err error
		filters, err = parseFilterSpecs(filterSpecs)
		if err != nil {
			return err
		}
	}

	resolvedDebounce := strings.TrimSpace(*debounceStr)
	if resolvedDebounce == "" {
		if source == "fs" {
			resolvedDebounce = defaultDebounce
		} else {
			resolvedDebounce = defaultNonFSDebounce
		}
	}
	if _, err := parseDurationOrDefault(resolvedDebounce, 0); err != nil {
		return fmt.Errorf("invalid --debounce: %w", err)
	}
	if _, err := parseDurationOrDefault(*cooldownStr, 3*time.Second); err != nil {
		return fmt.Errorf("invalid --cooldown: %w", err)
	}
	if _, err := parseDurationOrDefault(*dedupeWindowStr, 60*time.Second); err != nil {
		return fmt.Errorf("invalid --dedupe-window: %w", err)
	}

	validatedSecretEnv := ""
	if visited["secret-env"] || *secretEnv != "" {
		var err error
		validatedSecretEnv, err = validateEnvVarName(*secretEnv)
		if err != nil {
			return err
		}
	}

	hasWebhookFlags := *webhookEnabled || visited["webhook-token-env"] || visited["webhook-hmac-env"] || visited["webhook-sig-header"]
	var webhookCfg *WebhookConfig
	if hasWebhookFlags {
		if source == "fs" {
			return errors.New("--webhook and webhook auth flags are only supported for non-fs sources")
		}
		if !*webhookEnabled {
			return errors.New("--webhook is required when specifying --webhook-token-env, --webhook-hmac-env, or --webhook-sig-header")
		}
		validatedWHTokenEnv := ""
		if visited["webhook-token-env"] || *webhookTokenEnv != "" {
			var err error
			validatedWHTokenEnv, err = validateEnvVarName(*webhookTokenEnv)
			if err != nil {
				return err
			}
		}
		validatedWHHMACEnv := ""
		if visited["webhook-hmac-env"] || *webhookHMACEnv != "" {
			var err error
			validatedWHHMACEnv, err = validateEnvVarName(*webhookHMACEnv)
			if err != nil {
				return err
			}
		}
		if validatedWHTokenEnv == "" && validatedWHHMACEnv == "" {
			return errors.New("--webhook requires at least one of --webhook-token-env or --webhook-hmac-env")
		}
		sigHeader := strings.TrimSpace(*webhookSigHeader)
		if strings.ContainsAny(sigHeader, "\r\n") {
			return errors.New("--webhook-sig-header must not contain CR or LF")
		}
		webhookCfg = &WebhookConfig{
			Enabled:         true,
			TokenEnv:        validatedWHTokenEnv,
			HMACSecretEnv:   validatedWHHMACEnv,
			SignatureHeader: sigHeader,
		}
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
		IsFile:     isFile,
		Recursive:  *recursive && isDir,
		Events:     events,
		Globs:      globs,
		Ignores:    ignores,
		Debounce:   resolvedDebounce,
		Cooldown:   strings.TrimSpace(*cooldownStr),
		Once:       effectiveOnce,
		TargetMode: targetMode,
		SessionID:  resolvedSession,
		AsUser:     *asUser,
		Model:      strings.TrimSpace(*model),
		Prompt:     strings.TrimSpace(*prompt),
		CreatedAt:  now,
		UpdatedAt:  now,
		On:         onTypes,
		Filter:     filters,
		SecretEnv:  validatedSecretEnv,
		Webhook:    webhookCfg,
	}
	if source != "fs" {
		rule.Source = source
		rule.DedupeWindow = strings.TrimSpace(*dedupeWindowStr)
	} else if visited["dedupe-window"] {
		rule.DedupeWindow = strings.TrimSpace(*dedupeWindowStr)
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
	fmt.Printf("  Source:    %s\n", rule.EffectiveSource())
	if rule.EffectiveSource() == "fs" {
		fmt.Printf("  Path:      %s (recursive=%v, is_file=%v)\n", rule.Path, rule.Recursive, rule.IsFile)
	} else {
		onDisp := "*"
		if len(rule.On) > 0 {
			onDisp = strings.Join(rule.On, ",")
		}
		fmt.Printf("  On:        %s\n", onDisp)
		if len(rule.Filter) > 0 {
			fmt.Printf("  Filter:    %s\n", formatFilterMap(rule.Filter))
		}
		if rule.SecretEnv != "" {
			fmt.Printf("  SecretEnv: %s\n", rule.SecretEnv)
		}
		if rule.Webhook != nil && rule.Webhook.Enabled {
			fmt.Printf("  Webhook:   enabled (/v1/webhooks/%s)\n", rule.ID)
			if rule.Webhook.TokenEnv != "" {
				fmt.Printf("  WHToken:   %s\n", rule.Webhook.TokenEnv)
			}
			if rule.Webhook.HMACSecretEnv != "" {
				fmt.Printf("  WHHMAC:    %s (header=%s)\n", rule.Webhook.HMACSecretEnv, nonEmpty(rule.Webhook.SignatureHeader, defaultWebhookSignatureHeader))
			}
		}
	}
	if rule.TargetMode == "new_conversation" {
		fmt.Printf("  Target:    new conversation\n")
	} else {
		fmt.Printf("  Target:    session %s (as_user=%v)\n", rule.SessionID, rule.AsUser)
	}
	if rule.EffectiveSource() == "fs" {
		fmt.Printf("  Events:    %s | debounce=%s | once=%v\n", strings.Join(rule.Events, ","), rule.Debounce, rule.Once)
		if len(rule.Globs) > 0 {
			fmt.Printf("  Globs:     %s\n", strings.Join(rule.Globs, ","))
		}
	} else {
		fmt.Printf("  Timing:    debounce=%s | cooldown=%s | dedupe=%s | once=%v\n",
			rule.Debounce, rule.Cooldown, nonEmpty(rule.DedupeWindow, defaultDedupeWindow), rule.Once)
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
		src := r.EffectiveSource()
		fmt.Printf("[%s] %s\n", state, label)
		if src == "fs" {
			fmt.Printf("  source=%s path=%s recursive=%v once=%v events=%s\n", src, r.Path, r.Recursive, r.Once, strings.Join(r.Events, ","))
			if len(r.Globs) > 0 {
				fmt.Printf("  globs=%s\n", strings.Join(r.Globs, ","))
			}
		} else {
			onDisp := "*"
			if len(r.On) > 0 {
				onDisp = strings.Join(r.On, ",")
			}
			line := fmt.Sprintf("  source=%s on=%s once=%v debounce=%s dedupe=%s",
				src, onDisp, r.Once, nonEmpty(r.Debounce, defaultNonFSDebounce), nonEmpty(r.DedupeWindow, defaultDedupeWindow))
			if r.Path != "" {
				line += " path=" + r.Path
			}
			fmt.Println(line)
			if len(r.Filter) > 0 {
				fmt.Printf("  filter=%s\n", formatFilterMap(r.Filter))
			}
			if r.SecretEnv != "" {
				fmt.Printf("  secret_env=%s\n", r.SecretEnv)
			}
			if r.Webhook != nil && r.Webhook.Enabled {
				whLine := "  webhook=enabled"
				if r.Webhook.TokenEnv != "" {
					whLine += " token_env=" + r.Webhook.TokenEnv
				}
				if r.Webhook.HMACSecretEnv != "" {
					whLine += " hmac_env=" + r.Webhook.HMACSecretEnv
					if r.Webhook.SignatureHeader != "" {
						whLine += " sig_header=" + r.Webhook.SignatureHeader
					}
				}
				fmt.Println(whLine)
			}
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
		extra := ""
		if r.Source != "" || r.EventType != "" {
			extra = fmt.Sprintf(" source=%s type=%s", nonEmpty(r.Source, "-"), nonEmpty(r.EventType, "-"))
		}
		if len(r.Changes) > 0 {
			fmt.Printf("%s [%s] rule=%s%s mode=%s session=%s changes=%d\n",
				r.Time, strings.ToUpper(r.Status), r.RuleID, extra, r.TargetMode, nonEmpty(r.SessionID, "-"), len(r.Changes))
			for _, c := range r.Changes {
				fmt.Printf("  %s\n", c)
			}
		} else {
			fmt.Printf("%s [%s] rule=%s%s mode=%s session=%s event_id=%s\n",
				r.Time, strings.ToUpper(r.Status), r.RuleID, extra, r.TargetMode, nonEmpty(r.SessionID, "-"), nonEmpty(r.EventID, "-"))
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

func cmdEmit(args []string) error {
	return cmdEmitWithInput(args, os.Stdin)
}

func cmdEmitWithInput(args []string, stdin io.Reader) error {
	fs := flag.NewFlagSet("emit", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	source := fs.String("source", "", "Event source name (required, e.g. github, gcs, custom)")
	eventType := fs.String("type", "", "Event type (required, e.g. pr.opened, build.done)")
	actor := fs.String("actor", "", "Event actor or sender")
	title := fs.String("title", "", "Short event title")
	urlStr := fs.String("url", "", "Associated URL")
	summary := fs.String("summary", "", "Human-readable event summary")
	dedupeKey := fs.String("dedupe-key", "", "Deduplication key for sliding dedupe window")
	id := fs.String("id", "", "Custom event ID (auto-generated if omitted)")
	timestamp := fs.String("timestamp", "", "RFC3339 event timestamp (defaults to current time)")
	payloadStr := fs.String("payload", "", "JSON payload or plain text")
	payloadFile := fs.String("payload-file", "", "Read payload from file path or '-' for stdin")
	var metaSpecs stringSliceFlag
	fs.Var(&metaSpecs, "meta", "Metadata key=value pairs (repeatable or comma-separated)")
	jsonOut := fs.Bool("json", false, "Output server response as JSON")

	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	if strings.TrimSpace(*source) == "" {
		return errors.New("--source is required")
	}
	if strings.TrimSpace(*eventType) == "" {
		return errors.New("--type is required")
	}
	if visited["payload"] && visited["payload-file"] {
		return errors.New("--payload and --payload-file are mutually exclusive")
	}

	var rawPayload []byte
	if visited["payload-file"] {
		pf := strings.TrimSpace(*payloadFile)
		if pf == "" {
			return errors.New("--payload-file cannot be empty")
		}
		if pf == "-" {
			data, err := io.ReadAll(io.LimitReader(stdin, maxEventPayloadBytes+1))
			if err != nil {
				return fmt.Errorf("read payload from stdin: %w", err)
			}
			if len(data) > maxEventPayloadBytes {
				return fmt.Errorf("stdin payload exceeds %d bytes limit", maxEventPayloadBytes)
			}
			rawPayload = data
		} else {
			data, err := os.ReadFile(pf)
			if err != nil {
				return fmt.Errorf("read payload file %s: %w", pf, err)
			}
			if len(data) > maxEventPayloadBytes {
				return fmt.Errorf("payload file %s exceeds %d bytes limit", pf, maxEventPayloadBytes)
			}
			rawPayload = data
		}
	} else if visited["payload"] {
		rawPayload = []byte(*payloadStr)
		if len(rawPayload) > maxEventPayloadBytes {
			return fmt.Errorf("payload exceeds %d bytes limit", maxEventPayloadBytes)
		}
	}

	metaMap, err := parseKeyValueSpecs(metaSpecs, "meta")
	if err != nil {
		return err
	}
	var metaAny map[string]any
	if len(metaMap) > 0 {
		metaAny = make(map[string]any, len(metaMap))
		for k, v := range metaMap {
			metaAny[k] = v
		}
	}

	env := EventEnvelope{
		ID:        strings.TrimSpace(*id),
		Source:    *source,
		EventType: *eventType,
		DedupeKey: strings.TrimSpace(*dedupeKey),
		Timestamp: strings.TrimSpace(*timestamp),
		Actor:     strings.TrimSpace(*actor),
		Title:     strings.TrimSpace(*title),
		URL:       strings.TrimSpace(*urlStr),
		Summary:   strings.TrimSpace(*summary),
		Payload:   json.RawMessage(rawPayload),
		Meta:      metaAny,
	}
	if err := env.Normalize(); err != nil {
		return err
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	addrBytes, err := os.ReadFile(store.DaemonAddrPath())
	if err != nil {
		return fmt.Errorf("daemon IPC address unavailable (%s): %w", store.DaemonAddrPath(), err)
	}
	tokenBytes, err := os.ReadFile(store.DaemonTokenPath())
	if err != nil {
		return fmt.Errorf("daemon IPC token unavailable (%s): %w", store.DaemonTokenPath(), err)
	}
	addr := strings.TrimSpace(string(addrBytes))
	token := strings.TrimSpace(string(tokenBytes))
	if addr == "" || token == "" {
		return errors.New("daemon IPC address or token is empty; ensure wake daemon is running")
	}

	reqBody, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encode event envelope: %w", err)
	}

	client := &http.Client{Timeout: 45 * time.Second}
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/emit", bytes.NewReader(reqBody))
	if err != nil {
		return fmt.Errorf("build emit request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("emit to daemon (%s): %w", addr, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return fmt.Errorf("read daemon response: %w", err)
	}
	if resp.StatusCode >= 400 {
		var errObj struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(respBytes, &errObj) == nil && errObj.Error != "" {
			return fmt.Errorf("daemon rejected emit (%d): %s", resp.StatusCode, errObj.Error)
		}
		return fmt.Errorf("daemon rejected emit (%d): %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	var ingestResp IngestResponse
	if err := json.Unmarshal(respBytes, &ingestResp); err != nil {
		return fmt.Errorf("decode daemon response: %w", err)
	}

	if *jsonOut {
		if err := printJSON(ingestResp); err != nil {
			return err
		}
	} else {
		fmt.Printf("Event %s processed (matched_rules=%d)\n", ingestResp.EventID, ingestResp.MatchedRules)
		for _, r := range ingestResp.Results {
			line := fmt.Sprintf("  rule=%s status=%s", r.RuleID, r.Status)
			if r.RetryAfter != "" {
				line += " retry_after=" + r.RetryAfter
			}
			if r.Error != "" {
				line += " error=" + r.Error
			}
			fmt.Println(line)
		}
	}

	for _, r := range ingestResp.Results {
		if r.Status == EventStatusError {
			return fmt.Errorf("one or more matched rules failed during dispatch (rule=%s: %s)", r.RuleID, r.Error)
		}
	}
	return nil
}

// ConnectorListItem represents one entry returned by `wake connectors list --json`.
type ConnectorListItem struct {
	Name        string   `json:"name"`
	Origin      string   `json:"origin"`
	Path        string   `json:"path"`
	Args        []string `json:"args,omitempty"`
	ActiveRules int      `json:"active_rules"`
	Status      string   `json:"status"`
}

func printConnectorsUsage() {
	fmt.Print(`Usage:
  wake connectors list [--home <dir>] [--json]
  wake connectors test <name> [--rule <id>] [--on <t1,t2>] [--filter <k=v>] [--secret-env <VAR>] [--timeout 10s] [--home <dir>] [--json]
`)
}

func cmdConnectors(args []string) error {
	if len(args) == 0 {
		printConnectorsUsage()
		return errors.New("usage: wake connectors <list|test> [options]")
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdConnectorsList(rest)
	case "test":
		return cmdConnectorsTest(rest)
	case "help", "-h", "--help":
		printConnectorsUsage()
		return nil
	default:
		printConnectorsUsage()
		return fmt.Errorf("unknown connectors subcommand %q (expected list or test)", sub)
	}
}

func summarizeConnectorStatus(activeRules int, live []ConnectorProcessStatus, daemonUp bool) string {
	if !daemonUp {
		return "stopped"
	}
	if len(live) == 0 {
		if activeRules > 0 {
			return "inactive"
		}
		return "available"
	}
	seen := map[string]bool{}
	var states []string
	for _, st := range live {
		if st.State == "" || seen[st.State] {
			continue
		}
		seen[st.State] = true
		states = append(states, st.State)
	}
	if len(states) == 0 {
		return "available"
	}
	sort.Strings(states)
	return strings.Join(states, ",")
}

func buildConnectorsList(store *Store) ([]ConnectorListItem, error) {
	discovered, err := DiscoverConnectors(store.HomeDir)
	if err != nil {
		return nil, err
	}
	rf, err := store.LoadRules()
	if err != nil {
		return nil, err
	}

	activeCounts := map[string]int{}
	for _, r := range rf.Rules {
		if r.Enabled {
			src := r.EffectiveSource()
			if src != "fs" {
				activeCounts[src]++
			}
		}
	}

	liveStatuses, daemonUp := queryDaemonConnectors(store)
	liveBySource := map[string][]ConnectorProcessStatus{}
	for _, st := range liveStatuses {
		liveBySource[st.Source] = append(liveBySource[st.Source], st)
	}

	items := make([]ConnectorListItem, 0, len(discovered))
	for _, d := range discovered {
		active := activeCounts[d.Name]
		items = append(items, ConnectorListItem{
			Name:        d.Name,
			Origin:      d.Origin,
			Path:        d.Path,
			Args:        d.Args,
			ActiveRules: active,
			Status:      summarizeConnectorStatus(active, liveBySource[d.Name], daemonUp),
		})
	}
	return items, nil
}

func cmdConnectorsList(args []string) error {
	fs := flag.NewFlagSet("connectors list", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	jsonOut := fs.Bool("json", false, "Output discovered connectors as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}
	items, err := buildConnectorsList(store)
	if err != nil {
		return err
	}

	if *jsonOut {
		return printJSON(items)
	}
	if len(items) == 0 {
		fmt.Println("No connectors found in connectors.json, connectors/, or PATH.")
		return nil
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tORIGIN\tACTIVE_RULES\tSTATUS\tPATH")
	for _, item := range items {
		cmdDisp := item.Path
		if len(item.Args) > 0 {
			cmdDisp += " " + strings.Join(item.Args, " ")
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n",
			item.Name, item.Origin, item.ActiveRules, item.Status, cmdDisp)
	}
	return tw.Flush()
}

func cmdConnectorsTest(args []string) error {
	fs := flag.NewFlagSet("connectors test", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	ruleID := fs.String("rule", "", "Load settings from an existing rule ID")
	onCSV := fs.String("on", "", "Comma-separated event types (e.g. pr.opened,pr.*)")
	var filterSpecs stringSliceFlag
	fs.Var(&filterSpecs, "filter", "Key=value filter (repeatable or comma-separated)")
	secretEnv := fs.String("secret-env", "", "Environment variable name holding connector secret")
	timeoutStr := fs.String("timeout", "10s", "Collection timeout before graceful stop (e.g. 5s, 10s)")
	jsonOut := fs.Bool("json", false, "Output test result as JSON")

	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("usage: wake connectors test <name> [--rule <id>] [--on <t1,t2>] [--filter <k=v>] [--secret-env <VAR>] [--timeout 10s] [--home <dir>] [--json]")
	}

	source, err := validateConnectorSourceName(fs.Arg(0))
	if err != nil {
		return err
	}
	if source == "fs" {
		return errors.New("connector name cannot be \"fs\"")
	}

	timeout, err := parseDurationOrDefault(*timeoutStr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("invalid --timeout: %w", err)
	}
	if timeout <= 0 {
		return errors.New("--timeout must be greater than 0")
	}

	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	store, err := NewStore(*homeDir)
	if err != nil {
		return err
	}

	testRule := Rule{
		ID:     "test-" + source,
		Source: source,
	}
	if strings.TrimSpace(*ruleID) != "" {
		rf, loadErr := store.LoadRules()
		if loadErr != nil {
			return loadErr
		}
		targetID := strings.TrimSpace(*ruleID)
		found := false
		for _, r := range rf.Rules {
			if r.ID == targetID {
				if r.EffectiveSource() != source {
					return fmt.Errorf("rule %q has source %q, expected %q", r.ID, r.EffectiveSource(), source)
				}
				testRule = r
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("rule %q not found", targetID)
		}
	}

	if visited["on"] {
		testRule.On = normalizeOnTypes(parseCSV(*onCSV))
	}
	if len(filterSpecs) > 0 {
		parsedFilters, filterErr := parseFilterSpecs(filterSpecs)
		if filterErr != nil {
			return filterErr
		}
		if testRule.Filter == nil {
			testRule.Filter = parsedFilters
		} else {
			merged := make(map[string]string, len(testRule.Filter)+len(parsedFilters))
			for k, v := range testRule.Filter {
				merged[k] = v
			}
			for k, v := range parsedFilters {
				merged[k] = v
			}
			testRule.Filter = merged
		}
	}
	if visited["secret-env"] {
		if strings.TrimSpace(*secretEnv) == "" {
			testRule.SecretEnv = ""
		} else {
			validated, envErr := validateEnvVarName(*secretEnv)
			if envErr != nil {
				return envErr
			}
			testRule.SecretEnv = validated
		}
	}

	secret := ""
	if testRule.SecretEnv != "" {
		if _, envErr := validateEnvVarName(testRule.SecretEnv); envErr != nil {
			return errors.New("invalid secret_env configuration")
		}
		secret = os.Getenv(testRule.SecretEnv)
		if strings.TrimSpace(secret) == "" {
			return fmt.Errorf("missing or empty env var %s", testRule.SecretEnv)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, runErr := RunConnectorTest(ctx, store.HomeDir, testRule, secret, timeout)
	if *jsonOut {
		if printErr := printJSON(res); printErr != nil {
			return printErr
		}
		return runErr
	}

	fmt.Printf("Connector: %s (%s: %s)\n", res.Connector, res.Origin, res.Path)
	fmt.Printf("Rule ID:   %s | Timeout: %s | Events: %d\n", res.RuleID, res.Timeout, len(res.Events))
	for _, w := range res.Warnings {
		fmt.Printf("  warn: %s\n", w)
	}
	for _, line := range res.Stderr {
		fmt.Printf("  stderr: %s\n", line)
	}
	for i, ev := range res.Events {
		fmt.Printf("  [%d] id=%s type=%s actor=%s title=%q dedupe=%s\n",
			i+1, ev.ID, ev.EventType, nonEmpty(ev.Actor, "-"), ev.Title, nonEmpty(ev.DedupeKey, "-"))
	}
	return runErr
}

func cmdDaemon(args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	homeDir := fs.String("home", "", "Override wake state directory")
	pollStr := fs.String("poll", "500ms", "Interval for hot-reloading rules.json")
	listenAddr := fs.String("listen", "", "Loopback IPC HTTP listen address (default: WAKE_IPC_ADDR or 127.0.0.1:0)")
	webhookAddr := fs.String("webhook-addr", "", "Optional separate loopback HTTP listen address for webhooks (default: WAKE_WEBHOOK_ADDR, or empty to share IPC server)")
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
	d.ListenAddr = strings.TrimSpace(*listenAddr)
	d.WebhookAddr = strings.TrimSpace(*webhookAddr)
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
