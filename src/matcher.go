package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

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

const (
	maxPromptTitleRunes   = 256
	maxPromptSummaryRunes = 1000
	maxPromptPayloadRunes = 2000
	maxPromptMetaRunes    = 256
	maxPromptTotalRunes   = 8000
	truncatedSuffix       = "...[truncated]"
	promptTruncatedSuffix = "\n...[truncated]"
)

var metaPlaceholderPattern = regexp.MustCompile(`\{\{event\.meta\.([^{}]+)\}\}`)

// parseFilterSpecs parses repeatable and/or comma-separated key=value filter expressions.
func parseFilterSpecs(inputs []string) (map[string]string, error) {
	return parseKeyValueSpecs(inputs, "filter")
}

func parseKeyValueSpecs(inputs []string, label string) (map[string]string, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	out := map[string]string{}
	for _, raw := range inputs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		parts := strings.Split(trimmed, ",")
		var entries []string
		for _, part := range parts {
			if len(entries) == 0 {
				entries = append(entries, part)
				continue
			}
			// Split at comma only when the segment after the comma starts a new key=value pair.
			if eq := strings.IndexByte(part, '='); eq > 0 {
				keyCandidate := strings.TrimSpace(part[:eq])
				if keyCandidate != "" && !strings.ContainsAny(keyCandidate, " \t\r\n") {
					entries = append(entries, part)
					continue
				}
			}
			entries[len(entries)-1] += "," + part
		}
		for _, entry := range entries {
			kv := strings.SplitN(entry, "=", 2)
			if len(kv) != 2 {
				return nil, fmt.Errorf("invalid %s %q: expected key=value", label, strings.TrimSpace(entry))
			}
			k := strings.TrimSpace(kv[0])
			if k == "" {
				return nil, fmt.Errorf("invalid %s %q: empty key", label, strings.TrimSpace(entry))
			}
			out[k] = kv[1]
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func isGCSRuleOrEnvelope(r Rule, env EventEnvelope) bool {
	return r.EffectiveSource() == "gcs" || strings.EqualFold(strings.TrimSpace(env.Source), "gcs")
}

func isDiscordRuleOrEnvelope(r Rule, env EventEnvelope) bool {
	return r.EffectiveSource() == "discord" || strings.EqualFold(strings.TrimSpace(env.Source), "discord")
}

func isGCSExactObject(r Rule) bool {
	if r.ConnectorConfig == nil {
		return false
	}
	v, ok := r.ConnectorConfig["exact_object"].(bool)
	return ok && v
}

func matchCaseInsensitiveSubstring(got any, needleLower string) bool {
	if got == nil {
		return false
	}
	if arr, ok := got.([]any); ok {
		for _, elem := range arr {
			if s, ok := scalarToString(elem); ok && strings.Contains(strings.ToLower(s), needleLower) {
				return true
			}
		}
		return false
	}
	if s, ok := scalarToString(got); ok {
		return strings.Contains(strings.ToLower(s), needleLower)
	}
	return false
}

func matchDiscordKeyword(env EventEnvelope, want string, payloadMap *map[string]any, payloadParsed *bool) bool {
	needle := strings.ToLower(want)
	if needle == "" {
		return true
	}
	if strings.Contains(strings.ToLower(env.Summary), needle) {
		return true
	}
	if content, ok := lookupEnvelopeValue(env, "payload.content", payloadMap, payloadParsed); ok {
		if matchCaseInsensitiveSubstring(content, needle) {
			return true
		}
	}
	if env.Meta != nil {
		if kw, ok := env.Meta["keyword"]; ok {
			if matchCaseInsensitiveSubstring(kw, needle) {
				return true
			}
		}
	}
	return false
}

func matchDiscordAnyKey(env EventEnvelope, keys []string, want string, payloadMap *map[string]any, payloadParsed *bool) bool {
	for _, key := range keys {
		if got, ok := lookupEnvelopeValue(env, key, payloadMap, payloadParsed); ok {
			if matchFilterValue(got, want) {
				return true
			}
		}
	}
	return false
}

// MatchEvent checks whether an EventEnvelope satisfies the rule's --on and --filter criteria.
func MatchEvent(r Rule, env EventEnvelope) bool {
	if !matchEventOn(r.On, env.EventType) {
		return false
	}
	if len(r.Filter) == 0 {
		return true
	}

	isGCS := isGCSRuleOrEnvelope(r, env)
	isDiscord := isDiscordRuleOrEnvelope(r, env)
	exactGCSObject := isGCSExactObject(r)

	var payloadMap map[string]any
	payloadParsed := false
	for k, want := range r.Filter {
		if isDiscord {
			switch k {
			case "keyword":
				if !matchDiscordKeyword(env, want, &payloadMap, &payloadParsed) {
					return false
				}
				continue
			case "channel", "channel_id":
				if !matchDiscordAnyKey(env, []string{
					"meta.channel",
					"meta.channel_id",
					"meta.parent_id",
					"payload.channel_id",
					"payload.parent_id",
					"payload.channel",
				}, want, &payloadMap, &payloadParsed) {
					return false
				}
				continue
			case "guild", "guild_id":
				if !matchDiscordAnyKey(env, []string{
					"meta.guild",
					"meta.guild_id",
					"payload.guild_id",
					"payload.guild",
				}, want, &payloadMap, &payloadParsed) {
					return false
				}
				continue
			}
		}

		if isGCS && k == "prefix" {
			got, ok := lookupEnvelopeValue(env, "object", &payloadMap, &payloadParsed)
			if !ok {
				got, ok = lookupEnvelopeValue(env, "name", &payloadMap, &payloadParsed)
			}
			if !ok {
				got, ok = lookupEnvelopeValue(env, "prefix", &payloadMap, &payloadParsed)
			}
			if !ok || !matchFilterPrefix(got, want) {
				return false
			}
			continue
		}

		got, ok := lookupEnvelopeValue(env, k, &payloadMap, &payloadParsed)
		if !ok && isGCS && k == "object" {
			got, ok = lookupEnvelopeValue(env, "name", &payloadMap, &payloadParsed)
		}
		if !ok {
			return false
		}
		if isGCS && k == "object" && !exactGCSObject && strings.HasSuffix(want, "/") {
			if !matchFilterPrefix(got, want) {
				return false
			}
			continue
		}
		if !matchFilterValue(got, want) {
			return false
		}
	}
	return true
}

func matchEventOn(on []string, eventType string) bool {
	if len(on) == 0 {
		return true
	}
	ev := strings.ToLower(strings.TrimSpace(eventType))
	hasEffectivePattern := false
	for _, raw := range on {
		pat := strings.ToLower(strings.TrimSpace(raw))
		if pat == "" {
			continue
		}
		hasEffectivePattern = true
		if pat == "*" {
			return true
		}
		if strings.HasSuffix(pat, "*") {
			prefix := strings.TrimSuffix(pat, "*")
			if strings.HasPrefix(ev, prefix) {
				return true
			}
			continue
		}
		if ev == pat {
			return true
		}
	}
	return !hasEffectivePattern
}

func lookupEnvelopeValue(env EventEnvelope, key string, payloadMap *map[string]any, payloadParsed *bool) (any, bool) {
	switch key {
	case "source":
		return env.Source, true
	case "event_type":
		return env.EventType, true
	case "actor":
		return env.Actor, true
	case "title":
		return env.Title, true
	case "url":
		return env.URL, true
	case "id":
		return env.ID, true
	case "dedupe_key":
		return env.DedupeKey, true
	case "summary":
		return env.Summary, true
	}

	if env.Meta != nil {
		if v, ok := env.Meta[key]; ok {
			return v, true
		}
		if strings.HasPrefix(key, "meta.") {
			sub := strings.TrimPrefix(key, "meta.")
			if v, ok := env.Meta[sub]; ok {
				return v, true
			}
			if v, ok := lookupDotPath(env.Meta, sub); ok {
				return v, true
			}
		} else if v, ok := lookupDotPath(env.Meta, key); ok {
			return v, true
		}
	}

	if !*payloadParsed {
		*payloadParsed = true
		trimmed := bytes.TrimSpace(env.Payload)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err == nil {
				*payloadMap = m
			}
		}
	}
	if *payloadMap != nil {
		if strings.HasPrefix(key, "payload.") {
			sub := strings.TrimPrefix(key, "payload.")
			if v, ok := (*payloadMap)[sub]; ok {
				return v, true
			}
			if v, ok := lookupDotPath(*payloadMap, sub); ok {
				return v, true
			}
		} else {
			if v, ok := (*payloadMap)[key]; ok {
				return v, true
			}
			if v, ok := lookupDotPath(*payloadMap, key); ok {
				return v, true
			}
		}
	}
	return nil, false
}

func lookupDotPath(root map[string]any, path string) (any, bool) {
	if root == nil || path == "" {
		return nil, false
	}
	parts := strings.Split(path, ".")
	var cur any = root
	for _, part := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := m[part]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

func matchScalarFilter(actual, want string) bool {
	if strings.HasSuffix(want, "*") {
		return strings.HasPrefix(actual, strings.TrimSuffix(want, "*"))
	}
	return actual == want
}

func matchFilterValue(got any, want string) bool {
	if got == nil {
		return false
	}
	if arr, ok := got.([]any); ok {
		for _, elem := range arr {
			if s, ok := scalarToString(elem); ok && matchScalarFilter(s, want) {
				return true
			}
		}
		return false
	}
	if s, ok := scalarToString(got); ok {
		return matchScalarFilter(s, want)
	}
	return false
}

func matchFilterPrefix(got any, want string) bool {
	if got == nil {
		return false
	}
	prefix := strings.TrimSuffix(want, "*")
	if arr, ok := got.([]any); ok {
		for _, elem := range arr {
			if s, ok := scalarToString(elem); ok && strings.HasPrefix(s, prefix) {
				return true
			}
		}
		return false
	}
	if s, ok := scalarToString(got); ok {
		return strings.HasPrefix(s, prefix)
	}
	return false
}

func scalarToString(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case json.Number:
		return t.String(), true
	case bool:
		return strconv.FormatBool(t), true
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(t), 'f', -1, 32), true
	case int:
		return strconv.Itoa(t), true
	case int64:
		return strconv.FormatInt(t, 10), true
	case int32:
		return strconv.FormatInt(int64(t), 10), true
	case uint64:
		return strconv.FormatUint(t, 10), true
	case uint:
		return strconv.FormatUint(uint64(t), 10), true
	default:
		return "", false
	}
}

func sanitizeControl(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	return s
}

func sanitizeAndTruncateRunes(s string, maxRunes int, suffix string) string {
	s = sanitizeControl(s)
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	suffixRunes := utf8.RuneCountInString(suffix)
	keep := maxRunes - suffixRunes
	if keep < 0 {
		keep = 0
	}
	var b strings.Builder
	b.Grow(len(s))
	count := 0
	for _, r := range s {
		if count >= keep {
			break
		}
		b.WriteRune(r)
		count++
	}
	b.WriteString(suffix)
	return b.String()
}

func compactPayloadJSON(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return buf.String()
	}
	return string(trimmed)
}

func formatEnvelopeSummaryLine(env EventEnvelope) string {
	src := env.Source
	if src == "" {
		src = "event"
	}
	typ := env.EventType
	if typ == "" {
		typ = "unknown"
	}
	detail := strings.TrimSpace(env.Title)
	if detail == "" {
		detail = strings.TrimSpace(env.Summary)
	}
	if detail == "" {
		detail = env.ID
	}
	detail = sanitizeAndTruncateRunes(detail, maxPromptTitleRunes, truncatedSuffix)
	if env.Actor != "" {
		return fmt.Sprintf("[%s/%s] (%s) %s", src, typ, sanitizeControl(env.Actor), detail)
	}
	return fmt.Sprintf("[%s/%s] %s", src, typ, detail)
}

// RenderEventPrompt expands v1 and {{event.*}} placeholders for an EventEnvelope with UTF-8 rune truncation.
func RenderEventPrompt(r Rule, env EventEnvelope, now time.Time) string {
	return renderEventBatchPrompt(r, []EventEnvelope{env}, now)
}

func renderEventBatchPrompt(r Rule, batch []EventEnvelope, now time.Time) string {
	if len(batch) == 0 {
		return sanitizeAndTruncateRunes(r.Prompt, maxPromptTotalRunes, promptTruncatedSuffix)
	}
	latest := batch[len(batch)-1]

	summaryLines := make([]string, 0, len(batch))
	for _, item := range batch {
		summaryLines = append(summaryLines, formatEnvelopeSummaryLine(item))
	}
	eventsBlock := strings.Join(summaryLines, "\n")

	timeStr := now.Format(time.RFC3339)
	ruleName := r.Name
	if ruleName == "" {
		ruleName = r.ID
	}

	template := strings.TrimSpace(r.Prompt)
	hasPlaceholder := strings.Contains(template, "{{events}}") ||
		strings.Contains(template, "{{path}}") ||
		strings.Contains(template, "{{count}}") ||
		strings.Contains(template, "{{time}}") ||
		strings.Contains(template, "{{rule_id}}") ||
		strings.Contains(template, "{{rule_name}}") ||
		strings.Contains(template, "{{event.id}}") ||
		strings.Contains(template, "{{event.source}}") ||
		strings.Contains(template, "{{event.type}}") ||
		strings.Contains(template, "{{event.actor}}") ||
		strings.Contains(template, "{{event.title}}") ||
		strings.Contains(template, "{{event.url}}") ||
		strings.Contains(template, "{{event.summary}}") ||
		strings.Contains(template, "{{event.payload}}") ||
		strings.Contains(template, "{{event.meta.")

	if template == "" {
		template = fmt.Sprintf("[Agent Wakeup %s] 收到來源事件：%s (%s)",
			sanitizeControl(ruleName), sanitizeControl(latest.Source), sanitizeControl(latest.EventType))
	}

	safeTitle := sanitizeAndTruncateRunes(latest.Title, maxPromptTitleRunes, truncatedSuffix)
	safeSummary := sanitizeAndTruncateRunes(latest.Summary, maxPromptSummaryRunes, truncatedSuffix)
	safePayload := sanitizeAndTruncateRunes(compactPayloadJSON(latest.Payload), maxPromptPayloadRunes, truncatedSuffix)

	replacer := strings.NewReplacer(
		"{{path}}", sanitizeControl(r.Path),
		"{{events}}", eventsBlock,
		"{{count}}", strconv.Itoa(len(batch)),
		"{{time}}", timeStr,
		"{{rule_id}}", sanitizeControl(r.ID),
		"{{rule_name}}", sanitizeControl(ruleName),
		"{{event.id}}", sanitizeControl(latest.ID),
		"{{event.source}}", sanitizeControl(latest.Source),
		"{{event.type}}", sanitizeControl(latest.EventType),
		"{{event.actor}}", sanitizeControl(latest.Actor),
		"{{event.title}}", safeTitle,
		"{{event.url}}", sanitizeControl(latest.URL),
		"{{event.summary}}", safeSummary,
		"{{event.payload}}", safePayload,
	)
	rendered := replacer.Replace(template)

	if strings.Contains(rendered, "{{event.meta.") {
		rendered = metaPlaceholderPattern.ReplaceAllStringFunc(rendered, func(m string) string {
			sub := metaPlaceholderPattern.FindStringSubmatch(m)
			if len(sub) != 2 || latest.Meta == nil {
				return ""
			}
			rawVal, ok := latest.Meta[sub[1]]
			if !ok {
				if nested, found := lookupDotPath(latest.Meta, sub[1]); found {
					rawVal = nested
					ok = true
				}
			}
			if !ok || rawVal == nil {
				return ""
			}
			var strVal string
			if s, isScalar := scalarToString(rawVal); isScalar {
				strVal = s
			} else if b, err := json.Marshal(rawVal); err == nil {
				strVal = string(b)
			}
			return sanitizeAndTruncateRunes(strVal, maxPromptMetaRunes, truncatedSuffix)
		})
	}

	if !hasPlaceholder {
		var sb strings.Builder
		sb.WriteString(rendered)
		sb.WriteString(fmt.Sprintf("\n\n[Agent Wakeup 事件通知 | rule=%s | source=%s | type=%s | time=%s]",
			sanitizeControl(r.ID), sanitizeControl(latest.Source), sanitizeControl(latest.EventType), timeStr))
		if len(batch) > 1 {
			sb.WriteString(fmt.Sprintf("\ncount=%d", len(batch)))
		}
		if latest.Actor != "" {
			sb.WriteString("\nactor: " + sanitizeControl(latest.Actor))
		}
		if safeTitle != "" {
			sb.WriteString("\ntitle: " + safeTitle)
		}
		if latest.URL != "" {
			sb.WriteString("\nurl: " + sanitizeControl(latest.URL))
		}
		if safeSummary != "" {
			sb.WriteString("\nsummary: " + safeSummary)
		}
		if len(batch) > 1 {
			sb.WriteString("\nevents:\n" + eventsBlock)
		}
		rendered = sb.String()
	}

	return sanitizeAndTruncateRunes(rendered, maxPromptTotalRunes, promptTruncatedSuffix)
}
