package main

import (
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
)

var defaultIgnorePatterns = []string{
	"*.tmp",
	"*.temp",
	"*.part",
	"*.crdownload",
	"~*",
	".git",
	".DS_Store",
	"Thumbs.db",
	"desktop.ini",
}

var defaultEventTypes = []string{"create", "write", "rename"}

func normalizeEventName(op fsnotify.Op) []string {
	var names []string
	if op.Has(fsnotify.Create) {
		names = append(names, "create")
	}
	if op.Has(fsnotify.Write) {
		names = append(names, "write")
	}
	if op.Has(fsnotify.Remove) {
		names = append(names, "remove")
	}
	if op.Has(fsnotify.Rename) {
		names = append(names, "rename")
	}
	if op.Has(fsnotify.Chmod) {
		names = append(names, "chmod")
	}
	return names
}

func parseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	var out []string
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func validateEventTypes(events []string) ([]string, error) {
	if len(events) == 0 {
		return append([]string(nil), defaultEventTypes...), nil
	}
	allowed := map[string]bool{
		"create": true,
		"write":  true,
		"remove": true,
		"rename": true,
		"chmod":  true,
	}
	seen := map[string]bool{}
	var out []string
	for _, ev := range events {
		low := strings.ToLower(strings.TrimSpace(ev))
		if low == "" {
			continue
		}
		if !allowed[low] {
			return nil, fmt.Errorf("unsupported event type %q (allowed: create, write, remove, rename, chmod)", ev)
		}
		if !seen[low] {
			seen[low] = true
			out = append(out, low)
		}
	}
	if len(out) == 0 {
		return append([]string(nil), defaultEventTypes...), nil
	}
	return out, nil
}

func matchPattern(pattern, name string) bool {
	if runtime.GOOS == "windows" {
		pattern = strings.ToLower(pattern)
		name = strings.ToLower(name)
	}
	ok, err := filepath.Match(pattern, name)
	return err == nil && ok
}

func samePath(a, b string) bool {
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}

// isIgnored checks every path segment relative to the watch root (or base name) against ignore patterns.
func isIgnored(watchRoot, fullPath string, ignores []string) bool {
	if len(ignores) == 0 {
		return false
	}
	base := filepath.Base(fullPath)
	for _, pat := range ignores {
		if matchPattern(pat, base) {
			return true
		}
	}
	rel, err := filepath.Rel(watchRoot, fullPath)
	if err != nil {
		return false
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			continue
		}
		for _, pat := range ignores {
			if matchPattern(pat, seg) {
				return true
			}
		}
	}
	return false
}

// matchRuleEvent decides whether an fsnotify event matches the given rule and returns the matched action name.
func matchRuleEvent(rule Rule, ev fsnotify.Event) (string, bool) {
	evPath := filepath.Clean(ev.Name)
	if rule.IsFile {
		if !samePath(evPath, rule.Path) {
			return "", false
		}
	} else {
		if samePath(evPath, rule.Path) {
			return "", false
		}
		if isIgnored(rule.Path, evPath, rule.Ignores) {
			return "", false
		}
		if len(rule.Globs) > 0 {
			base := filepath.Base(evPath)
			matched := false
			for _, g := range rule.Globs {
				if matchPattern(g, base) {
					matched = true
					break
				}
			}
			if !matched {
				return "", false
			}
		}
	}

	opNames := normalizeEventName(ev.Op)
	if len(opNames) == 0 {
		return "", false
	}
	allowed := map[string]bool{}
	for _, e := range rule.Events {
		allowed[strings.ToLower(e)] = true
	}
	var matchedOps []string
	for _, name := range opNames {
		if allowed[name] {
			matchedOps = append(matchedOps, name)
		}
	}
	if len(matchedOps) == 0 {
		return "", false
	}
	return strings.Join(matchedOps, "+"), true
}

// formatChanges produces sorted, deterministic human-readable change lines.
func formatChanges(changes map[string]string) []string {
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	lines := make([]string, 0, len(keys))
	for _, p := range keys {
		lines = append(lines, fmt.Sprintf("[%s] %s", changes[p], p))
	}
	return lines
}

// renderPrompt expands template placeholders or appends a change summary when no placeholder is present.
func renderPrompt(rule Rule, changeLines []string, triggeredAt time.Time) string {
	eventsBlock := strings.Join(changeLines, "\n")
	timeStr := triggeredAt.Format(time.RFC3339)
	ruleName := rule.Name
	if ruleName == "" {
		ruleName = rule.ID
	}

	template := strings.TrimSpace(rule.Prompt)
	hasPlaceholder := strings.Contains(template, "{{events}}") ||
		strings.Contains(template, "{{path}}") ||
		strings.Contains(template, "{{count}}") ||
		strings.Contains(template, "{{time}}") ||
		strings.Contains(template, "{{rule_id}}") ||
		strings.Contains(template, "{{rule_name}}")

	if template == "" {
		template = fmt.Sprintf("[Agent Wakeup %s] 偵測到路徑變動：%s", ruleName, rule.Path)
	}

	replacer := strings.NewReplacer(
		"{{path}}", rule.Path,
		"{{events}}", eventsBlock,
		"{{count}}", strconv.Itoa(len(changeLines)),
		"{{time}}", timeStr,
		"{{rule_id}}", rule.ID,
		"{{rule_name}}", ruleName,
	)
	rendered := replacer.Replace(template)
	if !hasPlaceholder {
		rendered = fmt.Sprintf("%s\n\n[Agent Wakeup 觸發通知 | rule=%s | path=%s | count=%d | time=%s]\n%s",
			rendered, rule.ID, rule.Path, len(changeLines), timeStr, eventsBlock)
	}
	return rendered
}
