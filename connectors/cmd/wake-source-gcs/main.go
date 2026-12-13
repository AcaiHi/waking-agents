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
	defaultGCSAPIBase      = "https://storage.googleapis.com"
	defaultGCSPollInterval = 15 * time.Second
	httpRequestTimeout     = 15 * time.Second
	maxResponseBytes       = 16 << 20 // 16 MiB
	maxListPages           = 50
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := Run(ctx, os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "wake-source-gcs: %v\n", err)
		os.Exit(1)
	}
}

// Run executes the GCS polling connector using Stdio NDJSON over stdin/stdout/stderr.
func Run(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) error {
	if stderr == nil {
		stderr = io.Discard
	}
	cfg, err := proto.ReadConfig(stdin)
	if err != nil {
		return err
	}

	bucket := strings.TrimSpace(cfg.Filter["bucket"])
	if bucket == "" {
		bucket = proto.ConfigString(cfg.Config, "bucket", "")
	}
	if bucket == "" {
		return errors.New("filter.bucket is required")
	}

	objectFilter := strings.TrimSpace(cfg.Filter["object"])
	hasExplicitObject := objectFilter != ""
	filterPrefix := strings.TrimSpace(cfg.Filter["prefix"])
	if !hasExplicitObject {
		objectFilter = filterPrefix
	}
	if objectFilter == "" {
		objectFilter = proto.ConfigString(cfg.Config, "prefix", "")
	}

	apiBase := strings.TrimRight(proto.ConfigString(cfg.Config, "api_base", defaultGCSAPIBase), "/")
	pollInterval, err := proto.ConfigDuration(cfg.Config, "poll_interval", defaultGCSPollInterval)
	if err != nil {
		return err
	}
	emitInitial := proto.ConfigBool(cfg.Config, "emit_initial", false)
	exactObject := hasExplicitObject && proto.ConfigBool(cfg.Config, "exact_object", false)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go proto.WatchStdinEOF(stdin, cancel)

	c := &gcsConnector{
		cfg:          cfg,
		bucket:       bucket,
		objectFilter: objectFilter,
		filterPrefix: filterPrefix,
		exactObject:  exactObject,
		apiBase:      apiBase,
		token:        strings.TrimSpace(cfg.Secret),
		emitInitial:  emitInitial,
		client:       &http.Client{Timeout: httpRequestTimeout},
		stdout:       stdout,
		stderr:       stderr,
		seen:         make(map[string]objState),
	}

	fmt.Fprintf(stderr, "watching GCS bucket %s (object=%q, api_base=%s, poll_interval=%s, emit_initial=%v)\n",
		c.bucket, c.objectFilter, c.apiBase, pollInterval, c.emitInitial)

	if err := c.pollOnce(runCtx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "poll error: %v\n", err)
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-ticker.C:
			if err := c.pollOnce(runCtx); err != nil && !errors.Is(err, context.Canceled) {
				fmt.Fprintf(stderr, "poll error: %v\n", err)
			}
		}
	}
}

type objState struct {
	generation     string
	metageneration string
}

type gcsConnector struct {
	cfg          proto.RuleConfig
	bucket       string
	objectFilter string
	filterPrefix string
	exactObject  bool
	apiBase      string
	token        string
	emitInitial  bool

	client  *http.Client
	stdout  io.Writer
	stderr  io.Writer
	writeMu sync.Mutex

	seen        map[string]objState
	initialized bool
}

// flexString accepts both JSON string values ("123") and JSON numbers (123).
type flexString string

func (f *flexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*f = flexString(s)
		return nil
	}
	*f = flexString(string(trimmed))
	return nil
}

type gcsObject struct {
	Name           string     `json:"name"`
	Bucket         string     `json:"bucket"`
	Generation     flexString `json:"generation"`
	Metageneration flexString `json:"metageneration"`
	Size           flexString `json:"size"`
	ContentType    string     `json:"contentType"`
	TimeCreated    string     `json:"timeCreated"`
	Updated        string     `json:"updated"`
	MediaLink      string     `json:"mediaLink"`
	SelfLink       string     `json:"selfLink"`
}

type gcsListResponse struct {
	Items         []json.RawMessage `json:"items"`
	NextPageToken string            `json:"nextPageToken"`
}

func (c *gcsConnector) listObjects(ctx context.Context) ([]json.RawMessage, error) {
	var all []json.RawMessage
	pageToken := ""

	for page := 0; page < maxListPages; page++ {
		q := url.Values{}
		if c.objectFilter != "" {
			q.Set("prefix", c.objectFilter)
		}
		if pageToken != "" {
			q.Set("pageToken", pageToken)
		}
		endpoint := fmt.Sprintf("%s/storage/v1/b/%s/o", c.apiBase, url.PathEscape(c.bucket))
		if encoded := q.Encode(); encoded != "" {
			endpoint += "?" + encoded
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "waking-agents-gcs-connector/2.0")
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}

		resp, err := c.client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d from GCS list endpoint", resp.StatusCode)
		}

		var parsed gcsListResponse
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("decode GCS list response: %w", err)
		}
		all = append(all, parsed.Items...)
		if strings.TrimSpace(parsed.NextPageToken) == "" {
			break
		}
		pageToken = parsed.NextPageToken
	}

	return all, nil
}

func (c *gcsConnector) pollOnce(ctx context.Context) error {
	rawItems, err := c.listObjects(ctx)
	if err != nil {
		return err
	}

	isFirst := !c.initialized
	nextSeen := make(map[string]objState, len(rawItems))

	for _, raw := range rawItems {
		var obj gcsObject
		if err := json.Unmarshal(raw, &obj); err != nil {
			continue
		}
		if obj.Name == "" {
			continue
		}
		if !c.matchesObjectFilter(obj.Name) {
			continue
		}

		gen := string(obj.Generation)
		metagen := string(obj.Metageneration)
		nextSeen[obj.Name] = objState{
			generation:     gen,
			metageneration: metagen,
		}

		var eventType string
		if isFirst {
			if !c.emitInitial {
				continue
			}
			eventType = "object.created"
		} else {
			prev, exists := c.seen[obj.Name]
			if !exists {
				eventType = "object.created"
			} else if prev.generation != gen || prev.metageneration != metagen {
				eventType = "object.updated"
			} else {
				continue
			}
		}

		if !proto.MatchOn(c.cfg.On, eventType) {
			continue
		}

		bucketName := obj.Bucket
		if bucketName == "" {
			bucketName = c.bucket
		}
		ts := firstNonEmpty(obj.Updated, obj.TimeCreated)
		objURL := firstNonEmpty(
			obj.MediaLink,
			obj.SelfLink,
			fmt.Sprintf("https://storage.googleapis.com/%s/%s", url.PathEscape(bucketName), escapeGCSObjectPath(obj.Name)),
		)

		meta := map[string]any{
			"bucket":         bucketName,
			"object":         obj.Name,
			"generation":     gen,
			"metageneration": metagen,
			"content_type":   obj.ContentType,
			"size":           string(obj.Size),
		}
		if c.filterPrefix != "" {
			meta["prefix"] = c.filterPrefix
		}

		env := proto.EventEnvelope{
			Source:    "gcs",
			EventType: eventType,
			DedupeKey: fmt.Sprintf("gcs:%s/%s:%s:%s", bucketName, obj.Name, gen, metagen),
			Timestamp: ts,
			Title:     fmt.Sprintf("gs://%s/%s", bucketName, obj.Name),
			URL:       objURL,
			Summary:   fmt.Sprintf("Object %s (%s, gen=%s, metagen=%s)", obj.Name, eventType, gen, metagen),
			Payload:   compactRaw(raw),
			Meta:      meta,
		}
		if err := proto.WriteEvent(c.stdout, &c.writeMu, env); err != nil {
			return err
		}
	}

	c.seen = nextSeen
	c.initialized = true
	return nil
}

func (c *gcsConnector) matchesObjectFilter(name string) bool {
	if c.objectFilter == "" {
		return true
	}
	if c.exactObject {
		return name == c.objectFilter
	}
	return strings.HasPrefix(name, c.objectFilter)
}

func escapeGCSObjectPath(name string) string {
	parts := strings.Split(name, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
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
