package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

// DispatchResult captures the outcome of sending a trigger notification.
type DispatchResult struct {
	Output string
}

// Dispatcher delivers a rendered notification to its target (e.g. via agentapi).
type Dispatcher interface {
	Dispatch(ctx context.Context, rule Rule, renderedPrompt string, changes []string) (DispatchResult, error)
	Describe() string
}

// AgentAPIDispatcher invokes Antigravity's agentapi CLI.
type AgentAPIDispatcher struct {
	ExePath    string
	PrefixArgs []string
	Timeout    time.Duration
}

var batExePattern = regexp.MustCompile(`"([^"]+\.exe)"\s+agentapi`)

// NewAgentAPIDispatcher locates agentapi and resolves direct language_server.exe on Windows
// to avoid cmd.exe mangling newlines, quotes, and special characters in multi-line prompts.
func NewAgentAPIDispatcher() *AgentAPIDispatcher {
	exe, prefix := resolveAgentAPIBinary()
	return &AgentAPIDispatcher{
		ExePath:    exe,
		PrefixArgs: prefix,
		Timeout:    30 * time.Second,
	}
}

func resolveAgentAPIBinary() (string, []string) {
	candidates := []string{}
	if p, err := exec.LookPath("agentapi"); err == nil {
		candidates = append(candidates, p)
	}
	if home, err := os.UserHomeDir(); err == nil {
		if runtime.GOOS == "windows" {
			candidates = append(candidates,
				filepath.Join(home, ".gemini", "antigravity", "bin", "agentapi.bat"), // skill-lint:allow:no-hardcoded-engine-dir
				filepath.Join(home, ".gemini", "antigravity", "bin", "agentapi.exe"), // skill-lint:allow:no-hardcoded-engine-dir
			)
		} else {
			candidates = append(candidates,
				filepath.Join(home, ".gemini", "antigravity", "bin", "agentapi"), // skill-lint:allow:no-hardcoded-engine-dir
			)
		}
	}

	for _, c := range candidates {
		info, err := os.Stat(c)
		if err != nil || info.IsDir() {
			continue
		}
		if runtime.GOOS == "windows" && strings.EqualFold(filepath.Ext(c), ".bat") {
			return unwrapBatWrapper(c)
		}
		return c, nil
	}
	return "agentapi", nil
}

// unwrapBatWrapper inspects a Windows agentapi.bat shim to invoke language_server.exe directly.
// If unwrapping fails, it logs an explicit warning before falling back to the .bat wrapper.
func unwrapBatWrapper(batPath string) (string, []string) {
	data, err := os.ReadFile(batPath)
	if err != nil {
		log.Printf("warn: failed to read %s (%v); falling back to .bat wrapper (multi-line prompts may be mangled by cmd.exe)", batPath, err)
		return batPath, nil
	}
	m := batExePattern.FindSubmatch(data)
	if len(m) != 2 {
		log.Printf("warn: failed to unwrap %s (pattern '\"<path>.exe\" agentapi' not found); falling back to .bat wrapper (multi-line prompts may be mangled by cmd.exe)", batPath)
		return batPath, nil
	}
	directExe := string(m[1])
	if _, statErr := os.Stat(directExe); statErr != nil {
		log.Printf("warn: unwrapped target %s from %s does not exist (%v); falling back to .bat wrapper", directExe, batPath, statErr)
		return batPath, nil
	}
	return directExe, []string{"agentapi"}
}

func buildAgentAPIArgs(prefix []string, rule Rule, renderedPrompt string) ([]string, error) {
	args := append([]string(nil), prefix...)
	title := strings.TrimSpace(rule.Name)
	if title == "" {
		title = "Agent Wakeup: " + rule.ID
	}

	switch rule.TargetMode {
	case "new_conversation":
		args = append(args, "new-conversation", "--title="+title)
		if strings.TrimSpace(rule.Model) != "" {
			args = append(args, "--model="+strings.TrimSpace(rule.Model))
		}
		args = append(args, "--", renderedPrompt)
	default: // "session"
		if strings.TrimSpace(rule.SessionID) == "" {
			return nil, fmt.Errorf("rule %s has empty session_id", rule.ID)
		}
		args = append(args, "send-message")
		if rule.AsUser {
			// agentapi send-message treats --title and --as-user as mutually exclusive.
			args = append(args, "--as-user")
			if strings.TrimSpace(rule.Model) != "" {
				args = append(args, "--model="+strings.TrimSpace(rule.Model))
			}
		} else {
			args = append(args, "--title="+title)
		}
		args = append(args, "--", strings.TrimSpace(rule.SessionID), renderedPrompt)
	}
	return args, nil
}

func (d *AgentAPIDispatcher) Describe() string {
	if len(d.PrefixArgs) > 0 {
		return d.ExePath + " " + strings.Join(d.PrefixArgs, " ")
	}
	return d.ExePath
}

func (d *AgentAPIDispatcher) Dispatch(ctx context.Context, rule Rule, renderedPrompt string, _ []string) (DispatchResult, error) {
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	args, err := buildAgentAPIArgs(d.PrefixArgs, rule, renderedPrompt)
	if err != nil {
		return DispatchResult{}, err
	}

	cmd := exec.CommandContext(runCtx, d.ExePath, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err = cmd.Run()
	combined := strings.TrimSpace(strings.TrimSpace(stdout.String()) + "\n" + strings.TrimSpace(stderr.String()))
	combined = strings.TrimSpace(combined)
	if err != nil {
		if combined != "" {
			return DispatchResult{Output: combined}, fmt.Errorf("agentapi failed: %w (%s)", err, combined)
		}
		return DispatchResult{}, fmt.Errorf("agentapi failed: %w", err)
	}
	return DispatchResult{Output: combined}, nil
}
