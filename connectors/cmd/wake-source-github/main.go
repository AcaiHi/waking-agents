package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"wake-connectors/internal/proto"
)

const (
	defaultGitHubAPIBase      = "https://api.github.com"
	defaultGitHubPollInterval = 30 * time.Second
	defaultCheckRef           = "HEAD"
	httpRequestTimeout        = 15 * time.Second
	maxResponseBytes          = 8 << 20 // 8 MiB
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := Run(ctx, os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "wake-source-github: %v\n", err)
		os.Exit(1)
	}
}

// Run executes the GitHub polling connector using Stdio NDJSON over stdin/stdout/stderr.
func Run(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	cfg, err := proto.ReadConfig(stdin)
	if err != nil {
		return err
	}

	repo := strings.TrimSpace(cfg.Filter["repo"])
	if repo == "" {
		repo = proto.ConfigString(cfg.Config, "repo", "")
	}
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || strings.TrimSpace(owner) == "" || strings.TrimSpace(name) == "" || strings.Contains(name, "/") {
		return fmt.Errorf("filter.repo is required in owner/name format, got %q", repo)
	}
	repo = strings.TrimSpace(owner) + "/" + strings.TrimSpace(name)

	apiBase := strings.TrimRight(proto.ConfigString(cfg.Config, "api_base", defaultGitHubAPIBase), "/")
	pollInterval, err := proto.ConfigDuration(cfg.Config, "poll_interval", defaultGitHubPollInterval)
	if err != nil {
		return err
	}
	emitInitial := proto.ConfigBool(cfg.Config, "emit_initial", false)
	includeBots := proto.ConfigBool(cfg.Config, "include_bots", false)
	checkRef := proto.ConfigString(cfg.Config, "check_ref", "")
	if checkRef == "" {
		checkRef = strings.TrimSpace(cfg.Filter["ref"])
	}
	if checkRef == "" {
		checkRef = defaultCheckRef
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go proto.WatchStdinEOF(stdin, cancel)

	c := &githubConnector{
		cfg:         cfg,
		repo:        repo,
		owner:       strings.TrimSpace(owner),
		name:        strings.TrimSpace(name),
		apiBase:     apiBase,
		checkRef:    checkRef,
		token:       strings.TrimSpace(cfg.Secret),
		emitInitial: emitInitial,
		includeBots: includeBots,
		client:      &http.Client{Timeout: httpRequestTimeout},
		stdout:      stdout,
		stderr:      stderr,
		etags:       make(map[string]string),
		pulls:       make(map[int]prSnapshot),
		issues:      make(map[int]issueSnapshot),
		comments:    make(map[int64]string),
		checks:      make(map[int64]checkSnapshot),
	}

	fmt.Fprintf(stderr, "watching GitHub repo %s (api_base=%s, poll_interval=%s, emit_initial=%v, include_bots=%v)\n",
		c.repo, c.apiBase, pollInterval, c.emitInitial, c.includeBots)

	c.pollAll(runCtx)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-ticker.C:
			c.pollAll(runCtx)
		}
	}
}

type prSnapshot struct {
	updatedAt string
	state     string
	merged    bool
	reviewers map[string]struct{}
}

type issueSnapshot struct {
	updatedAt string
	state     string
}

type checkSnapshot struct {
	status     string
	conclusion string
}

type githubConnector struct {
	cfg         proto.RuleConfig
	repo        string
	owner       string
	name        string
	apiBase     string
	checkRef    string
	token       string
	emitInitial bool
	includeBots bool

	client  *http.Client
	stdout  io.Writer
	stderr  io.Writer
	writeMu sync.Mutex

	etags               map[string]string
	pulls               map[int]prSnapshot
	issues              map[int]issueSnapshot
	comments            map[int64]string
	checks              map[int64]checkSnapshot
	pullsInitialized    bool
	issuesInitialized   bool
	commentsInitialized bool
	checksInitialized   bool
}

type ghUser struct {
	Login string `json:"login"`
	Type  string `json:"type"`
}

type ghPullRequest struct {
	ID                 int64    `json:"id"`
	Number             int      `json:"number"`
	State              string   `json:"state"`
	Title              string   `json:"title"`
	HTMLURL            string   `json:"html_url"`
	CreatedAt          string   `json:"created_at"`
	UpdatedAt          string   `json:"updated_at"`
	ClosedAt           string   `json:"closed_at"`
	MergedAt           string   `json:"merged_at"`
	Merged             bool     `json:"merged"`
	User               ghUser   `json:"user"`
	RequestedReviewers []ghUser `json:"requested_reviewers"`
	Head               struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type ghIssue struct {
	ID          int64           `json:"id"`
	Number      int             `json:"number"`
	State       string          `json:"state"`
	Title       string          `json:"title"`
	HTMLURL     string          `json:"html_url"`
	CreatedAt   string          `json:"created_at"`
	UpdatedAt   string          `json:"updated_at"`
	ClosedAt    string          `json:"closed_at"`
	User        ghUser          `json:"user"`
	PullRequest json.RawMessage `json:"pull_request,omitempty"`
}

type ghIssueComment struct {
	ID        int64  `json:"id"`
	Body      string `json:"body"`
	HTMLURL   string `json:"html_url"`
	IssueURL  string `json:"issue_url"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
	User      ghUser `json:"user"`
}

type ghCheckRunsResponse struct {
	TotalCount int               `json:"total_count"`
	CheckRuns  []json.RawMessage `json:"check_runs"`
}

type ghCheckRun struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	HeadSHA     string `json:"head_sha"`
	Status      string `json:"status"`
	Conclusion  string `json:"conclusion"`
	HTMLURL     string `json:"html_url"`
	StartedAt   string `json:"started_at"`
	CompletedAt string `json:"completed_at"`
	App         struct {
		Slug string `json:"slug"`
		Name string `json:"name"`
	} `json:"app"`
	Output struct {
		Title   string `json:"title"`
		Summary string `json:"summary"`
	} `json:"output"`
}

func (c *githubConnector) pollAll(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if err := c.pollPulls(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(c.stderr, "poll pulls error: %v\n", err)
	}
	if ctx.Err() != nil {
		return
	}
	if err := c.pollIssues(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(c.stderr, "poll issues error: %v\n", err)
	}
	if ctx.Err() != nil {
		return
	}
	if err := c.pollIssueComments(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(c.stderr, "poll issue comments error: %v\n", err)
	}
	if ctx.Err() != nil {
		return
	}
	if err := c.pollCheckRuns(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(c.stderr, "poll check-runs error: %v\n", err)
	}
}

func (c *githubConnector) doGet(ctx context.Context, endpoint string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "waking-agents-github-connector/2.0")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if etag := c.etags[endpoint]; etag != "" {
		req.Header.Set("If-None-Match", etag)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode == http.StatusOK {
		if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" {
			c.etags[endpoint] = etag
		}
	}
	return body, resp.StatusCode, nil
}

func (c *githubConnector) pollPulls(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/pulls?state=all&sort=updated&direction=desc&per_page=30",
		c.apiBase, url.PathEscape(c.owner), url.PathEscape(c.name))

	body, status, err := c.doGet(ctx, endpoint)
	if err != nil {
		return err
	}
	if status == http.StatusNotModified {
		c.pullsInitialized = true
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d from pulls endpoint", status)
	}

	var rawItems []json.RawMessage
	if err := json.Unmarshal(body, &rawItems); err != nil {
		return fmt.Errorf("decode pulls: %w", err)
	}

	isFirst := !c.pullsInitialized
	c.pullsInitialized = true

	// Process oldest to newest so emitted events preserve chronological order.
	for i := len(rawItems) - 1; i >= 0; i-- {
		raw := rawItems[i]
		var pr ghPullRequest
		if err := json.Unmarshal(raw, &pr); err != nil {
			continue
		}
		isMerged := pr.Merged || strings.TrimSpace(pr.MergedAt) != ""
		reviewers := make(map[string]struct{}, len(pr.RequestedReviewers))
		for _, r := range pr.RequestedReviewers {
			if r.Login != "" {
				reviewers[r.Login] = struct{}{}
			}
		}

		prev, seen := c.pulls[pr.Number]
		c.pulls[pr.Number] = prSnapshot{
			updatedAt: pr.UpdatedAt,
			state:     strings.ToLower(pr.State),
			merged:    isMerged,
			reviewers: reviewers,
		}

		var eventType string
		if isFirst {
			if !c.emitInitial {
				continue
			}
			eventType = classifyInitialPR(pr.State, isMerged)
		} else if !seen {
			eventType = classifyInitialPR(pr.State, isMerged)
		} else if prev.updatedAt != pr.UpdatedAt ||
			prev.state != strings.ToLower(pr.State) ||
			prev.merged != isMerged ||
			!equalStringSets(prev.reviewers, reviewers) {
			eventType = classifyUpdatedPR(prev, strings.ToLower(pr.State), isMerged, reviewers)
		} else {
			continue
		}

		if !c.includeBots && isBotUser(pr.User) {
			continue
		}
		if !proto.MatchOn(c.cfg.On, eventType) {
			continue
		}

		ts := firstNonEmpty(pr.UpdatedAt, pr.CreatedAt)
		env := proto.EventEnvelope{
			Source:    "github",
			EventType: eventType,
			DedupeKey: fmt.Sprintf("github:%s#%d:%s:%s", c.repo, pr.Number, eventType, ts),
			Timestamp: ts,
			Actor:     pr.User.Login,
			Title:     pr.Title,
			URL:       pr.HTMLURL,
			Summary:   fmt.Sprintf("PR #%d (%s) by %s", pr.Number, eventType, pr.User.Login),
			Payload:   compactRaw(raw),
			Meta: map[string]any{
				"repo":     c.repo,
				"number":   pr.Number,
				"state":    strings.ToLower(pr.State),
				"merged":   isMerged,
				"head_ref": pr.Head.Ref,
				"base_ref": pr.Base.Ref,
			},
		}
		if err := proto.WriteEvent(c.stdout, &c.writeMu, env); err != nil {
			return err
		}
	}
	return nil
}

func (c *githubConnector) pollIssues(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/issues?state=all&sort=updated&direction=desc&per_page=30",
		c.apiBase, url.PathEscape(c.owner), url.PathEscape(c.name))

	body, status, err := c.doGet(ctx, endpoint)
	if err != nil {
		return err
	}
	if status == http.StatusNotModified {
		c.issuesInitialized = true
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d from issues endpoint", status)
	}

	var rawItems []json.RawMessage
	if err := json.Unmarshal(body, &rawItems); err != nil {
		return fmt.Errorf("decode issues: %w", err)
	}

	isFirst := !c.issuesInitialized
	c.issuesInitialized = true

	for i := len(rawItems) - 1; i >= 0; i-- {
		raw := rawItems[i]
		var iss ghIssue
		if err := json.Unmarshal(raw, &iss); err != nil {
			continue
		}
		// GitHub's /issues endpoint includes pull requests with a pull_request object.
		trimmedPR := bytes.TrimSpace(iss.PullRequest)
		if len(trimmedPR) > 0 && !bytes.Equal(trimmedPR, []byte("null")) {
			continue
		}

		state := strings.ToLower(iss.State)
		prev, seen := c.issues[iss.Number]
		c.issues[iss.Number] = issueSnapshot{
			updatedAt: iss.UpdatedAt,
			state:     state,
		}

		var eventType string
		if isFirst {
			if !c.emitInitial {
				continue
			}
			if state == "closed" {
				eventType = "issue.closed"
			} else {
				eventType = "issue.opened"
			}
		} else if !seen {
			if state == "closed" {
				eventType = "issue.closed"
			} else {
				eventType = "issue.opened"
			}
		} else if prev.updatedAt != iss.UpdatedAt || prev.state != state {
			if prev.state != "closed" && state == "closed" {
				eventType = "issue.closed"
			} else {
				eventType = "issue.updated"
			}
		} else {
			continue
		}

		if !c.includeBots && isBotUser(iss.User) {
			continue
		}
		if !proto.MatchOn(c.cfg.On, eventType) {
			continue
		}

		ts := firstNonEmpty(iss.UpdatedAt, iss.CreatedAt)
		env := proto.EventEnvelope{
			Source:    "github",
			EventType: eventType,
			DedupeKey: fmt.Sprintf("github:%s#%d:%s:%s", c.repo, iss.Number, eventType, ts),
			Timestamp: ts,
			Actor:     iss.User.Login,
			Title:     iss.Title,
			URL:       iss.HTMLURL,
			Summary:   fmt.Sprintf("Issue #%d (%s) by %s", iss.Number, eventType, iss.User.Login),
			Payload:   compactRaw(raw),
			Meta: map[string]any{
				"repo":   c.repo,
				"number": iss.Number,
				"state":  state,
			},
		}
		if err := proto.WriteEvent(c.stdout, &c.writeMu, env); err != nil {
			return err
		}
	}
	return nil
}

func (c *githubConnector) pollIssueComments(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/issues/comments?sort=updated&direction=desc&per_page=30",
		c.apiBase, url.PathEscape(c.owner), url.PathEscape(c.name))

	body, status, err := c.doGet(ctx, endpoint)
	if err != nil {
		return err
	}
	if status == http.StatusNotModified {
		c.commentsInitialized = true
		return nil
	}
	if status == http.StatusNotFound {
		c.commentsInitialized = true
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d from issue comments endpoint", status)
	}

	var rawItems []json.RawMessage
	if err := json.Unmarshal(body, &rawItems); err != nil {
		return fmt.Errorf("decode issue comments: %w", err)
	}

	isFirst := !c.commentsInitialized
	c.commentsInitialized = true

	for i := len(rawItems) - 1; i >= 0; i-- {
		raw := rawItems[i]
		var cm ghIssueComment
		if err := json.Unmarshal(raw, &cm); err != nil {
			continue
		}

		ts := firstNonEmpty(cm.CreatedAt, cm.UpdatedAt)
		_, seen := c.comments[cm.ID]
		c.comments[cm.ID] = firstNonEmpty(cm.UpdatedAt, cm.CreatedAt)

		if isFirst && !c.emitInitial {
			continue
		}
		if !isFirst && seen {
			continue
		}

		if !c.includeBots && isBotUser(cm.User) {
			continue
		}
		const eventType = "issue_comment.created"
		if !proto.MatchOn(c.cfg.On, eventType) {
			continue
		}

		title := fmt.Sprintf("Comment #%d on %s", cm.ID, c.repo)
		meta := map[string]any{
			"repo":       c.repo,
			"comment_id": cm.ID,
		}
		if cm.IssueURL != "" {
			meta["issue_url"] = cm.IssueURL
			if idx := strings.LastIndex(strings.TrimRight(cm.IssueURL, "/"), "/"); idx >= 0 {
				if num := strings.TrimSpace(cm.IssueURL[idx+1:]); num != "" {
					title = fmt.Sprintf("Comment on #%s", num)
					meta["issue_number"] = num
				}
			}
		}

		env := proto.EventEnvelope{
			Source:    "github",
			EventType: eventType,
			DedupeKey: fmt.Sprintf("github:%s#comment-%d:%s:%s", c.repo, cm.ID, eventType, ts),
			Timestamp: ts,
			Actor:     cm.User.Login,
			Title:     title,
			URL:       cm.HTMLURL,
			Summary:   firstNonEmpty(cm.Body, fmt.Sprintf("Comment #%d by %s", cm.ID, cm.User.Login)),
			Payload:   compactRaw(raw),
			Meta:      meta,
		}
		if err := proto.WriteEvent(c.stdout, &c.writeMu, env); err != nil {
			return err
		}
	}
	return nil
}

func (c *githubConnector) pollCheckRuns(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/commits/%s/check-runs?per_page=30",
		c.apiBase, url.PathEscape(c.owner), url.PathEscape(c.name), url.PathEscape(c.checkRef))

	body, status, err := c.doGet(ctx, endpoint)
	if err != nil {
		return err
	}
	if status == http.StatusNotModified {
		c.checksInitialized = true
		return nil
	}
	if status == http.StatusNotFound || status == http.StatusUnprocessableEntity {
		// Repository has no commits or ref does not exist yet; keep baseline empty without error spam.
		c.checksInitialized = true
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d from check-runs endpoint", status)
	}

	var parsed ghCheckRunsResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("decode check-runs: %w", err)
	}

	isFirst := !c.checksInitialized
	c.checksInitialized = true

	for i := len(parsed.CheckRuns) - 1; i >= 0; i-- {
		raw := parsed.CheckRuns[i]
		var cr ghCheckRun
		if err := json.Unmarshal(raw, &cr); err != nil {
			continue
		}

		statusNorm := strings.ToLower(strings.TrimSpace(cr.Status))
		concNorm := strings.ToLower(strings.TrimSpace(cr.Conclusion))

		prev, seen := c.checks[cr.ID]
		c.checks[cr.ID] = checkSnapshot{
			status:     statusNorm,
			conclusion: concNorm,
		}

		var eventType string
		if isFirst {
			if !c.emitInitial {
				continue
			}
			eventType = classifyCheckRun(statusNorm, concNorm, true)
		} else if !seen {
			eventType = classifyCheckRun(statusNorm, concNorm, true)
		} else if prev.status != statusNorm || prev.conclusion != concNorm {
			eventType = classifyCheckRun(statusNorm, concNorm, false)
		} else {
			continue
		}

		if !proto.MatchOn(c.cfg.On, eventType) {
			continue
		}

		actor := firstNonEmpty(cr.App.Slug, cr.App.Name, "github-actions")
		title := cr.Name
		if concNorm != "" {
			title = fmt.Sprintf("%s (%s)", cr.Name, concNorm)
		}
		summary := firstNonEmpty(
			cr.Output.Title,
			cr.Output.Summary,
			fmt.Sprintf("Check run %s: status=%s conclusion=%s", cr.Name, statusNorm, concNorm),
		)
		ts := firstNonEmpty(cr.CompletedAt, cr.StartedAt)

		env := proto.EventEnvelope{
			Source:    "github",
			EventType: eventType,
			DedupeKey: fmt.Sprintf("github:%s#check-%d:%s:%s:%s", c.repo, cr.ID, eventType, statusNorm, concNorm),
			Timestamp: ts,
			Actor:     actor,
			Title:     title,
			URL:       cr.HTMLURL,
			Summary:   summary,
			Payload:   compactRaw(raw),
			Meta: map[string]any{
				"repo":         c.repo,
				"check_run_id": cr.ID,
				"name":         cr.Name,
				"status":       statusNorm,
				"conclusion":   concNorm,
				"head_sha":     cr.HeadSHA,
			},
		}
		if err := proto.WriteEvent(c.stdout, &c.writeMu, env); err != nil {
			return err
		}
	}
	return nil
}

func classifyInitialPR(state string, merged bool) string {
	if merged {
		return "pr.merged"
	}
	if strings.EqualFold(state, "closed") {
		return "pr.closed"
	}
	return "pr.opened"
}

func classifyUpdatedPR(prev prSnapshot, state string, merged bool, reviewers map[string]struct{}) string {
	if !prev.merged && merged {
		return "pr.merged"
	}
	if prev.state != "closed" && state == "closed" && !merged {
		return "pr.closed"
	}
	if hasNewSetEntry(prev.reviewers, reviewers) {
		return "pr.review_requested"
	}
	return "pr.updated"
}

func classifyCheckRun(status, conclusion string, isNew bool) string {
	switch conclusion {
	case "failure", "timed_out", "action_required":
		return "check_run.failed"
	}
	if status == "completed" {
		return "check_run.completed"
	}
	if isNew {
		return "check_run.created"
	}
	if status != "" {
		return "check_run." + status
	}
	return "check_run.updated"
}

func isBotUser(u ghUser) bool {
	if strings.EqualFold(strings.TrimSpace(u.Type), "Bot") {
		return true
	}
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(u.Login)), "[bot]")
}

func equalStringSets(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func hasNewSetEntry(prev, curr map[string]struct{}) bool {
	for k := range curr {
		if _, ok := prev[k]; !ok {
			return true
		}
	}
	return false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func compactRaw(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return buf.Bytes()
	}
	return append(json.RawMessage(nil), trimmed...)
}
