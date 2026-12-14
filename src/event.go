package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	maxEventPayloadBytes    = 1 << 20 // 1 MiB
	maxEventIdentifierBytes = 128
	maxDedupeKeyBytes       = 256
	maxDedupeEntries        = 10000
	onceRetryCooldown       = 10 * time.Second
)

var eventIdentifierPattern = regexp.MustCompile(`^[a-z0-9._:/-]+$`)

func hasControlChars(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return true
		}
	}
	return false
}

func validateEventIdentifier(field, raw string) (string, error) {
	if hasControlChars(raw) {
		return "", fmt.Errorf("invalid %s: must not contain control characters or newlines", field)
	}
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return "", fmt.Errorf("%s is required", field)
	}
	if len(v) > maxEventIdentifierBytes {
		return "", fmt.Errorf("%s exceeds %d bytes limit", field, maxEventIdentifierBytes)
	}
	if !eventIdentifierPattern.MatchString(v) {
		return "", fmt.Errorf("invalid %s %q: must match ^[a-zA-Z0-9._:/-]+$", field, raw)
	}
	return v, nil
}

func validateDedupeKey(raw string) (string, error) {
	if hasControlChars(raw) {
		return "", errors.New("invalid dedupe_key: must not contain control characters or newlines")
	}
	v := strings.TrimSpace(raw)
	if len(v) > maxDedupeKeyBytes {
		return "", fmt.Errorf("dedupe_key exceeds %d bytes limit", maxDedupeKeyBytes)
	}
	return v, nil
}

const (
	EventStatusDispatched       = "dispatched"
	EventStatusWouldDispatch    = "would_dispatch"
	EventStatusDeduped          = "deduped"
	EventStatusCooldownDeferred = "cooldown_deferred"
	EventStatusDebounced        = "debounced"
	EventStatusError            = "error"
	EventStatusIgnored          = "ignored"
	EventStatusSkipped          = "skipped"
)

// EventEnvelope is the unified event payload routed through EventBus across all sources.
type EventEnvelope struct {
	ID        string          `json:"id"`
	Source    string          `json:"source"`
	EventType string          `json:"event_type"`
	DedupeKey string          `json:"dedupe_key,omitempty"`
	Timestamp string          `json:"timestamp"`
	Actor     string          `json:"actor,omitempty"`
	Title     string          `json:"title,omitempty"`
	URL       string          `json:"url,omitempty"`
	Summary   string          `json:"summary,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Meta      map[string]any  `json:"meta,omitempty"`
}

// Normalize validates and canonicalizes an EventEnvelope using the current wall clock.
func (e *EventEnvelope) Normalize() error {
	return e.NormalizeAt(time.Now())
}

// NormalizeAt validates and canonicalizes an EventEnvelope using the provided reference time.
func (e *EventEnvelope) NormalizeAt(now time.Time) error {
	src, err := validateEventIdentifier("event source", e.Source)
	if err != nil {
		return err
	}
	e.Source = src

	evType, err := validateEventIdentifier("event_type", e.EventType)
	if err != nil {
		return err
	}
	e.EventType = evType

	dedupeKey, err := validateDedupeKey(e.DedupeKey)
	if err != nil {
		return err
	}
	e.DedupeKey = dedupeKey

	e.ID = strings.TrimSpace(e.ID)
	if e.ID == "" {
		e.ID = "evt_" + randomHex(8)
	}

	e.Timestamp = strings.TrimSpace(e.Timestamp)
	if e.Timestamp == "" {
		e.Timestamp = now.Format(time.RFC3339)
	} else {
		if _, err := time.Parse(time.RFC3339Nano, e.Timestamp); err != nil {
			return fmt.Errorf("invalid timestamp %q: %w", e.Timestamp, err)
		}
	}

	trimmedPayload := bytes.TrimSpace(e.Payload)
	if len(trimmedPayload) == 0 {
		e.Payload = nil
	} else {
		if len(trimmedPayload) > maxEventPayloadBytes {
			return fmt.Errorf("payload exceeds %d bytes limit", maxEventPayloadBytes)
		}
		if !json.Valid(trimmedPayload) {
			wrapped, err := json.Marshal(string(e.Payload))
			if err != nil {
				return fmt.Errorf("encode text payload: %w", err)
			}
			if len(wrapped) > maxEventPayloadBytes {
				return fmt.Errorf("encoded payload exceeds %d bytes limit", maxEventPayloadBytes)
			}
			e.Payload = wrapped
		} else {
			e.Payload = append(json.RawMessage(nil), trimmedPayload...)
		}
	}
	return nil
}

// DedupeCache maintains per-rule sliding deduplication windows bounded to maxEntries.
type DedupeCache struct {
	mu         sync.Mutex
	maxEntries int
	entries    map[string]time.Time
}

// NewDedupeCache creates a bounded sliding-window deduplication cache.
func NewDedupeCache() *DedupeCache {
	return &DedupeCache{
		maxEntries: maxDedupeEntries,
		entries:    make(map[string]time.Time),
	}
}

func dedupeCompositeKey(ruleID, dedupeKey string) string {
	return ruleID + "\x00" + dedupeKey
}

// SeenOrAdd checks whether (ruleID, dedupeKey) is active within the window, recording it if not.
func (c *DedupeCache) SeenOrAdd(ruleID, dedupeKey string, window time.Duration, now time.Time) bool {
	if dedupeKey == "" || window <= 0 {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	k := dedupeCompositeKey(ruleID, dedupeKey)
	if exp, ok := c.entries[k]; ok {
		if exp.After(now) {
			return true
		}
		delete(c.entries, k)
	}

	if len(c.entries) >= c.maxEntries {
		for ek, exp := range c.entries {
			if !exp.After(now) {
				delete(c.entries, ek)
			}
		}
	}
	for len(c.entries) >= c.maxEntries {
		var oldestKey string
		var oldestExp time.Time
		first := true
		for ek, exp := range c.entries {
			if first || exp.Before(oldestExp) {
				oldestKey = ek
				oldestExp = exp
				first = false
			}
		}
		if oldestKey == "" {
			break
		}
		delete(c.entries, oldestKey)
	}

	c.entries[k] = now.Add(window)
	return false
}

// IsSeen reports whether (ruleID, dedupeKey) is currently active in the cache without mutating it.
func (c *DedupeCache) IsSeen(ruleID, dedupeKey string, window time.Duration, now time.Time) bool {
	if dedupeKey == "" || window <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	exp, ok := c.entries[dedupeCompositeKey(ruleID, dedupeKey)]
	return ok && exp.After(now)
}

// DeleteRule removes all deduplication entries belonging to ruleID.
func (c *DedupeCache) DeleteRule(ruleID string) {
	prefix := ruleID + "\x00"
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.entries {
		if strings.HasPrefix(k, prefix) {
			delete(c.entries, k)
		}
	}
}

// IngestResult describes the handling outcome of one matched (or evaluated) rule for an incoming event.
type IngestResult struct {
	RuleID         string `json:"rule_id"`
	RuleName       string `json:"rule_name,omitempty"`
	Status         string `json:"status"`
	TargetMode     string `json:"target_mode,omitempty"`
	SessionID      string `json:"session_id,omitempty"`
	RetryAfter     string `json:"retry_after,omitempty"`
	RenderedPrompt string `json:"rendered_prompt,omitempty"`
	Reason         string `json:"reason,omitempty"`
	Error          string `json:"error,omitempty"`
}

// IngestResponse summarizes the broadcast result of POST /v1/emit.
type IngestResponse struct {
	EventID      string         `json:"event_id"`
	DryRun       bool           `json:"dry_run,omitempty"`
	MatchedRules int            `json:"matched_rules"`
	Results      []IngestResult `json:"results"`
	Skipped      []IngestResult `json:"skipped,omitempty"`
}

type ruleBusState struct {
	mu                     sync.Mutex
	rule                   Rule
	fingerprint            string
	inFlightOnce           bool
	onceCompleted          bool
	oncePrevTriggeredCount int
	stopped                bool
	lastFired              time.Time
	cooldownUntil          time.Time
	pending                []EventEnvelope
	timer                  *time.Timer
	timerGen               uint64
}

// EventBus routes normalized EventEnvelopes to matching non-fs rules with dedupe, debounce, and cooldown.
type EventBus struct {
	store      *Store
	dispatcher Dispatcher
	dedupe     *DedupeCache
	wg         *sync.WaitGroup
	onDispatch func()

	mu      sync.Mutex
	baseCtx context.Context
	stopped bool
	states  map[string]*ruleBusState
}

// NewEventBus constructs an EventBus backed by store, dispatcher, and an optional WaitGroup.
func NewEventBus(store *Store, dispatcher Dispatcher, wg *sync.WaitGroup) *EventBus {
	if wg == nil {
		wg = &sync.WaitGroup{}
	}
	return &EventBus{
		store:      store,
		dispatcher: dispatcher,
		dedupe:     NewDedupeCache(),
		wg:         wg,
		baseCtx:    context.Background(),
		states:     make(map[string]*ruleBusState),
	}
}

// SetContext sets the parent context used by background timer-driven dispatches.
func (b *EventBus) SetContext(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ctx != nil {
		b.baseCtx = ctx
	}
}

// SyncRules reconciles active non-fs rules while preserving runtime state for unchanged rules.
func (b *EventBus) SyncRules(rules []Rule) {
	now := time.Now()
	desired := make(map[string]Rule)
	for _, r := range rules {
		if r.Enabled && r.EffectiveSource() != "fs" && !r.IsExpiredAt(now) {
			desired[r.ID] = r
		}
	}

	var toStop []*ruleBusState
	var resetIDs []string

	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return
	}
	for id, st := range b.states {
		next, ok := desired[id]
		if !ok {
			delete(b.states, id)
			toStop = append(toStop, st)
			resetIDs = append(resetIDs, id)
			continue
		}
		st.mu.Lock()
		completed := st.onceCompleted
		prevCount := st.oncePrevTriggeredCount
		fpMatch := ruleConfigFingerprint(next) == st.fingerprint
		if completed {
			if b.store == nil || next.TriggeredCount <= prevCount {
				// Keep completed once-rule state intact until SyncRules observes Enabled=false or reactivation.
				st.mu.Unlock()
				continue
			}
			st.mu.Unlock()
			delete(b.states, id)
			toStop = append(toStop, st)
			resetIDs = append(resetIDs, id)
			continue
		}
		if !fpMatch {
			st.mu.Unlock()
			delete(b.states, id)
			toStop = append(toStop, st)
			resetIDs = append(resetIDs, id)
			continue
		}
		st.rule.TriggeredCount = next.TriggeredCount
		st.mu.Unlock()
	}
	for id, r := range desired {
		if _, exists := b.states[id]; exists {
			continue
		}
		b.states[id] = &ruleBusState{
			rule:        r,
			fingerprint: ruleConfigFingerprint(r),
		}
	}
	b.mu.Unlock()

	for _, st := range toStop {
		st.mu.Lock()
		st.stopped = true
		st.timerGen++
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = nil
		st.mu.Unlock()
	}
	for _, id := range resetIDs {
		b.dedupe.DeleteRule(id)
	}
}

// ActiveRuleCount returns the number of active non-fs rules registered in the EventBus.
func (b *EventBus) ActiveRuleCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	count := 0
	for _, st := range b.states {
		st.mu.Lock()
		active := !st.stopped && !st.onceCompleted
		st.mu.Unlock()
		if active {
			count++
		}
	}
	return count
}

// Shutdown stops all pending rule timers and prevents new background dispatches from starting.
func (b *EventBus) Shutdown() {
	b.mu.Lock()
	b.stopped = true
	list := make([]*ruleBusState, 0, len(b.states))
	for _, st := range b.states {
		list = append(list, st)
	}
	b.states = make(map[string]*ruleBusState)
	b.mu.Unlock()

	for _, st := range list {
		st.mu.Lock()
		st.stopped = true
		st.timerGen++
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = nil
		st.mu.Unlock()
	}
}

// Ingest normalizes env and broadcasts it to all active non-fs rules whose source, --on, and --filter match.
func (b *EventBus) Ingest(ctx context.Context, env EventEnvelope) IngestResponse {
	if err := env.Normalize(); err != nil {
		return IngestResponse{
			EventID: env.ID,
			Results: []IngestResult{{Status: EventStatusError, Error: err.Error()}},
		}
	}

	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return IngestResponse{EventID: env.ID, Results: []IngestResult{}}
	}
	type ruleCandidate struct {
		id string
		st *ruleBusState
	}
	now := time.Now()
	candidates := make([]ruleCandidate, 0, len(b.states))
	for _, st := range b.states {
		st.mu.Lock()
		active := !st.stopped && !st.onceCompleted
		rule := st.rule
		st.mu.Unlock()
		if active && !rule.IsExpiredAt(now) && rule.EffectiveSource() == env.Source && MatchEvent(rule, env) {
			candidates = append(candidates, ruleCandidate{id: rule.ID, st: st})
		}
	}
	b.mu.Unlock()

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].id < candidates[j].id
	})

	results := make([]IngestResult, 0, len(candidates))
	for _, cand := range candidates {
		results = append(results, b.ingestIntoState(ctx, cand.st, env))
	}

	return IngestResponse{
		EventID:      env.ID,
		MatchedRules: len(candidates),
		Results:      results,
	}
}

// IngestRule delivers env exclusively to ruleID without broadcasting across other rules.
func (b *EventBus) IngestRule(ctx context.Context, ruleID string, env EventEnvelope) IngestResult {
	if err := env.Normalize(); err != nil {
		return IngestResult{RuleID: ruleID, Status: EventStatusError, Error: err.Error()}
	}

	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return IngestResult{RuleID: ruleID, Status: EventStatusError, Error: "event bus is stopped"}
	}
	st, ok := b.states[ruleID]
	var active bool
	var rule Rule
	if ok {
		st.mu.Lock()
		active = !st.stopped && !st.onceCompleted
		rule = st.rule
		st.mu.Unlock()
	}
	b.mu.Unlock()

	if !ok || !active || rule.IsExpiredAt(time.Now()) {
		return IngestResult{RuleID: ruleID, Status: EventStatusError, Error: fmt.Sprintf("rule %q not found or disabled", ruleID)}
	}
	if rule.EffectiveSource() != env.Source || !MatchEvent(rule, env) {
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusIgnored,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
		}
	}
	return b.ingestIntoState(ctx, st, env)
}

// DryRun evaluates env against all same-source non-fs rules without mutating bus state, writing logs, or dispatching.
func (b *EventBus) DryRun(env EventEnvelope) IngestResponse {
	if err := env.Normalize(); err != nil {
		return IngestResponse{
			EventID: env.ID,
			DryRun:  true,
			Results: []IngestResult{{Status: EventStatusError, Error: err.Error()}},
		}
	}

	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return IngestResponse{EventID: env.ID, DryRun: true, Results: []IngestResult{}}
	}
	b.mu.Unlock()

	now := time.Now()
	var allRules []Rule
	if b.store != nil {
		if rf, err := b.store.LoadRules(); err == nil {
			allRules = rf.Rules
		}
	}
	if allRules == nil {
		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			return IngestResponse{EventID: env.ID, DryRun: true, Results: []IngestResult{}}
		}
		for _, st := range b.states {
			st.mu.Lock()
			allRules = append(allRules, st.rule)
			st.mu.Unlock()
		}
		b.mu.Unlock()
	}

	sort.Slice(allRules, func(i, j int) bool {
		return allRules[i].ID < allRules[j].ID
	})

	results := make([]IngestResult, 0)
	skipped := make([]IngestResult, 0)

	for _, r := range allRules {
		if r.EffectiveSource() == "fs" || r.EffectiveSource() != env.Source {
			continue
		}
		if !r.Enabled {
			reason := "rule is disabled"
			if r.Once && r.TriggeredCount > 0 && r.LastStatus != "expired" {
				reason = "one-shot rule already completed"
			} else if r.IsExpiredAt(now) {
				reason = fmt.Sprintf("rule expired at %s", r.ExpiresAt)
			}
			skipped = append(skipped, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusSkipped,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Reason:     reason,
			})
			continue
		}
		if r.IsExpiredAt(now) {
			skipped = append(skipped, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusSkipped,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Reason:     fmt.Sprintf("rule expired at %s", r.ExpiresAt),
			})
			continue
		}

		matched, mismatchReason := ExplainEventMatch(r, env)
		if !matched {
			skipped = append(skipped, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusSkipped,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Reason:     mismatchReason,
			})
			continue
		}

		debounce, _, dedupeWindow, err := parseRuleDurations(r)
		if err != nil {
			results = append(results, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusError,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Error:      err.Error(),
			})
			continue
		}

		var inFlightOnce, onceCompleted, stateStopped bool
		var cooldownUntil time.Time
		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			return IngestResponse{EventID: env.ID, DryRun: true, Results: []IngestResult{}}
		}
		st, hasState := b.states[r.ID]
		if hasState {
			st.mu.Lock()
			inFlightOnce = st.inFlightOnce
			onceCompleted = st.onceCompleted
			stateStopped = st.stopped
			cooldownUntil = st.cooldownUntil
			st.mu.Unlock()
		}
		b.mu.Unlock()

		if onceCompleted {
			skipped = append(skipped, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusSkipped,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Reason:     "one-shot rule already completed",
			})
			continue
		}
		if stateStopped {
			skipped = append(skipped, IngestResult{
				RuleID:     r.ID,
				RuleName:   r.Name,
				Status:     EventStatusSkipped,
				TargetMode: r.TargetMode,
				SessionID:  r.SessionID,
				Reason:     "rule runtime state is stopped",
			})
			continue
		}

		rendered := RenderEventPrompt(r, env, now)
		res := IngestResult{
			RuleID:         r.ID,
			RuleName:       r.Name,
			TargetMode:     r.TargetMode,
			SessionID:      r.SessionID,
			RenderedPrompt: rendered,
		}

		switch {
		case r.Once && inFlightOnce:
			res.Status = EventStatusDeduped
			res.Reason = "one-shot rule dispatch currently in flight"
		case b.dedupe.IsSeen(r.ID, env.DedupeKey, dedupeWindow, now):
			res.Status = EventStatusDeduped
			res.Reason = fmt.Sprintf("dedupe_key %q is active in window (%s)", env.DedupeKey, dedupeWindow)
		case debounce > 0:
			res.Status = EventStatusDebounced
			res.RetryAfter = debounce.String()
		case !cooldownUntil.IsZero() && now.Before(cooldownUntil):
			res.Status = EventStatusCooldownDeferred
			res.RetryAfter = cooldownUntil.Sub(now).Round(time.Millisecond).String()
		default:
			res.Status = EventStatusWouldDispatch
		}
		results = append(results, res)
	}

	return IngestResponse{
		EventID:      env.ID,
		DryRun:       true,
		MatchedRules: len(results),
		Results:      results,
		Skipped:      skipped,
	}
}

func parseRuleDurations(r Rule) (debounce, cooldown, dedupeWindow time.Duration, err error) {
	debounce, err = parseDurationOrDefault(r.Debounce, 0)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid debounce: %w", err)
	}
	cooldown, err = parseDurationOrDefault(r.Cooldown, 3*time.Second)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid cooldown: %w", err)
	}
	dedupeWindow, err = parseDurationOrDefault(r.DedupeWindow, 60*time.Second)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid dedupe_window: %w", err)
	}
	return debounce, cooldown, dedupeWindow, nil
}

func (b *EventBus) ingestIntoState(ctx context.Context, st *ruleBusState, env EventEnvelope) IngestResult {
	now := time.Now()

	st.mu.Lock()
	rule := st.rule
	if st.stopped || st.onceCompleted || rule.IsExpiredAt(now) {
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusIgnored,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
		}
	}
	debounce, cooldown, dedupeWindow, err := parseRuleDurations(rule)
	if err != nil {
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusError,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
			Error:      err.Error(),
		}
	}
	if rule.Once && st.inFlightOnce {
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusDeduped,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
		}
	}

	if b.dedupe.SeenOrAdd(rule.ID, env.DedupeKey, dedupeWindow, now) {
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusDeduped,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
		}
	}

	if debounce > 0 {
		st.pending = append(st.pending, env)
		b.scheduleTimerLocked(st, debounce, true)
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusDebounced,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
			RetryAfter: debounce.String(),
		}
	}

	if !st.cooldownUntil.IsZero() && now.Before(st.cooldownUntil) {
		remaining := st.cooldownUntil.Sub(now)
		st.pending = append(st.pending, env)
		b.scheduleTimerLocked(st, remaining, false)
		st.mu.Unlock()
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusCooldownDeferred,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
			RetryAfter: remaining.Round(time.Millisecond).String(),
		}
	}

	if rule.Once {
		st.inFlightOnce = true
	}
	st.lastFired = now
	if cooldown > 0 {
		st.cooldownUntil = now.Add(cooldown)
	} else {
		st.cooldownUntil = time.Time{}
	}
	batch := make([]EventEnvelope, 0, len(st.pending)+1)
	batch = append(batch, st.pending...)
	batch = append(batch, env)
	st.pending = nil
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
		st.timerGen++
	}
	st.mu.Unlock()

	dispatchErr := b.dispatchBatch(ctx, rule, st, batch, now)
	if dispatchErr != nil {
		return IngestResult{
			RuleID:     rule.ID,
			Status:     EventStatusError,
			TargetMode: rule.TargetMode,
			SessionID:  rule.SessionID,
			Error:      dispatchErr.Error(),
		}
	}
	return IngestResult{
		RuleID:     rule.ID,
		Status:     EventStatusDispatched,
		TargetMode: rule.TargetMode,
		SessionID:  rule.SessionID,
	}
}

// scheduleTimerLocked assumes st.mu is held.
func (b *EventBus) scheduleTimerLocked(st *ruleBusState, delay time.Duration, resetExisting bool) {
	if delay <= 0 {
		delay = 10 * time.Millisecond
	}
	if st.timer != nil && !resetExisting {
		return
	}
	if st.timer != nil {
		st.timer.Stop()
	}
	st.timerGen++
	gen := st.timerGen
	ruleID := st.rule.ID
	st.timer = time.AfterFunc(delay, func() {
		b.flushRule(ruleID, gen)
	})
}

func (b *EventBus) flushRule(ruleID string, gen uint64) {
	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return
	}
	st, ok := b.states[ruleID]
	if !ok {
		b.mu.Unlock()
		return
	}
	baseCtx := b.baseCtx

	st.mu.Lock()
	if st.stopped || st.onceCompleted || gen != st.timerGen || len(st.pending) == 0 {
		st.mu.Unlock()
		b.mu.Unlock()
		return
	}

	now := time.Now()
	if st.rule.IsExpiredAt(now) {
		st.pending = nil
		st.timer = nil
		st.mu.Unlock()
		b.mu.Unlock()
		return
	}
	if !st.cooldownUntil.IsZero() && now.Before(st.cooldownUntil) {
		remaining := st.cooldownUntil.Sub(now)
		st.timer = nil
		b.scheduleTimerLocked(st, remaining, true)
		st.mu.Unlock()
		b.mu.Unlock()
		return
	}
	if st.rule.Once && st.inFlightOnce {
		st.mu.Unlock()
		b.mu.Unlock()
		return
	}

	_, cooldown, _, err := parseRuleDurations(st.rule)
	if err != nil {
		cooldown = 3 * time.Second
	}

	if st.rule.Once {
		st.inFlightOnce = true
	}
	st.lastFired = now
	if cooldown > 0 {
		st.cooldownUntil = now.Add(cooldown)
	} else {
		st.cooldownUntil = time.Time{}
	}
	batch := st.pending
	st.pending = nil
	st.timer = nil
	rule := st.rule

	// Register in WaitGroup while holding b.mu with b.stopped == false so wg.Add never races with wg.Wait.
	b.wg.Add(1)
	st.mu.Unlock()
	b.mu.Unlock()

	defer b.wg.Done()
	_ = b.dispatchBatch(baseCtx, rule, st, batch, now)
}

func (b *EventBus) dispatchBatch(ctx context.Context, rule Rule, st *ruleBusState, batch []EventEnvelope, at time.Time) error {
	if len(batch) == 0 {
		return nil
	}
	rendered := renderEventBatchPrompt(rule, batch, at)
	changes := make([]string, 0, len(batch))
	for _, item := range batch {
		changes = append(changes, formatEnvelopeSummaryLine(item))
	}

	var res DispatchResult
	var err error
	if b.dispatcher != nil {
		res, err = b.dispatcher.Dispatch(ctx, rule, rendered, changes)
	}

	latest := batch[len(batch)-1]
	rec := EventRecord{
		Time:       at.Format(time.RFC3339),
		RuleID:     rule.ID,
		RuleName:   rule.Name,
		Source:     latest.Source,
		EventType:  latest.EventType,
		EventID:    latest.ID,
		DedupeKey:  latest.DedupeKey,
		Path:       rule.Path,
		TargetMode: rule.TargetMode,
		SessionID:  rule.SessionID,
		Changes:    changes,
		Output:     res.Output,
	}
	if err != nil {
		rec.Status = "error"
		rec.Error = err.Error()
		log.Printf("[rule=%s] event dispatch error: %v", rule.ID, err)
	} else {
		rec.Status = "ok"
		log.Printf("[rule=%s] dispatched %d event(s) (source=%s type=%s) -> mode=%s session=%s",
			rule.ID, len(batch), latest.Source, latest.EventType, rule.TargetMode, rule.SessionID)
	}

	preTriggeredCount := rule.TriggeredCount
	if b.store != nil {
		if logErr := b.store.AppendEventLog(rec); logErr != nil {
			log.Printf("[rule=%s] warn: append event log: %v", rule.ID, logErr)
		}
		_, updateErr := b.store.UpdateRules(func(rf *RuleFile) error {
			for i := range rf.Rules {
				if rf.Rules[i].ID == rule.ID {
					preTriggeredCount = rf.Rules[i].TriggeredCount
					alreadyExpired := !rf.Rules[i].Enabled && rf.Rules[i].LastStatus == "expired"
					rf.Rules[i].TriggeredCount++
					rf.Rules[i].LastTriggeredAt = at.Format(time.RFC3339)
					rf.Rules[i].UpdatedAt = time.Now().Format(time.RFC3339)
					if !alreadyExpired {
						rf.Rules[i].LastStatus = rec.Status
					}
					rf.Rules[i].LastError = rec.Error
					if err == nil && rf.Rules[i].Once {
						rf.Rules[i].Enabled = false
					}
					break
				}
			}
			return nil
		})
		if updateErr != nil {
			log.Printf("[rule=%s] warn: update rule status: %v", rule.ID, updateErr)
		}
	}

	if st != nil {
		st.mu.Lock()
		if rule.Once {
			if err != nil {
				// Roll back reservation and enforce >= 10s retry cooldown on dispatch failure.
				st.inFlightOnce = false
				backoffUntil := time.Now().Add(onceRetryCooldown)
				if st.cooldownUntil.Before(backoffUntil) {
					st.cooldownUntil = backoffUntil
				}
			} else {
				st.onceCompleted = true
				st.oncePrevTriggeredCount = preTriggeredCount
				st.stopped = true
				if st.timer != nil {
					st.timer.Stop()
					st.timer = nil
					st.timerGen++
				}
			}
		}
		st.mu.Unlock()
	}

	if b.onDispatch != nil {
		b.onDispatch()
	}
	return err
}
