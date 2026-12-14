# External Producers & Unix Pipe Composition Guide

`waking-agents` follows the Unix philosophy: **do one thing well** -- act as a local event-to-agent wakeup router (`Event -> Match / Dedupe / Cooldown -> Wake Agent`). It embeds no GitHub, GCP, or Discord clients and stores no third-party platform credentials.

Use existing authenticated tools (`gh`, `gcloud`), your own backend services, or short scripts in any language to fetch external state, then pipe events into `wake emit --stdin` or post to the loopback webhook gateway.

**Language**: [繁體中文](producers.md) | **English**

---

## Minimal `EventEnvelope` Schema

Whether ingested via `wake emit`, `wake emit --stdin`, or the loopback webhook gateway, every event normalizes to `EventEnvelope`:

| Field | Required | Description |
|---|---|---|
| `source` | Yes (optional default via `--source` in `--stdin` mode) | Event source name (e.g., `gcs`, `github`, `tangyuan`, `ci`) |
| `event_type` | Yes (optional default via `--type` in `--stdin` mode) | Normalized event type (e.g., `object.updated`, `pr.opened`, `rsvp.created`) |
| `id` | No | Custom event ID (auto-generated as `evt_...` if omitted) |
| `dedupe_key` | No | Sliding deduplication key (duplicates within `60s` default window are suppressed) |
| `timestamp` | No | RFC3339 timestamp (defaults to current wall-clock time) |
| `actor` | No | Triggering user or service |
| `title` | No | Short title (capped at 256 runes during prompt rendering) |
| `url` | No | Associated link |
| `summary` | No | Human-readable summary (capped at 1,000 runes) |
| `payload` | No | Arbitrary JSON value (compacted and capped at 2,000 runes; filterable via `--filter payload.*`) |
| `meta` | No | Metadata map (filterable via `--filter meta.*` and expanded via `{{event.meta.<key>}}`) |

---

## Pattern 1: Single-Event Push (`wake emit`)

Best for build steps, test runners, or scripts notifying an agent session upon completion:

```bash
# 1. Register a non-fs rule
wake add --source custom --on build.done --repeat \
  --prompt "Build done: {{event.title}} (payload={{event.payload}})"

# 2. Push one event when done
echo '{"passed":true,"duration_sec":42}' | wake emit \
  --source custom \
  --type build.done \
  --title "Nightly eval finished" \
  --dedupe-key "nightly-20261214" \
  --payload-file -
```

---

## Pattern 2: Streaming NDJSON Pipe (`wake emit --stdin`)

Pipe newline-delimited JSON objects into `wake emit --stdin`. Lines omitting `source` or `event_type` inherit the CLI `--source` / `--type` flags. Malformed lines log an error to stderr without aborting subsequent valid events in the stream, and the process exits non-zero at EOF if any line failed.

### Example A: Poll GCS with Your Existing `gcloud` Login (Zero Custom OAuth)

```bash
# 1. Register rule
wake add --source gcs --on object.updated --filter bucket=my-bucket --repeat \
  --prompt "GCS updated: {{event.title}} (gen={{event.meta.generation}})"

# 2a. Bash / macOS / Linux (with jq)
gcloud storage objects list gs://my-bucket/submissions.json --format=json \
  | jq -c '.[] | {dedupe_key: ("gcs:" + .name + ":" + (.generation|tostring)), title: .name, meta: {bucket: .bucket, generation: (.generation|tostring)}, payload: .}' \
  | wake emit --stdin --source gcs --type object.updated
```

On Windows PowerShell (zero external dependencies, no `jq` required):

```powershell
# 2b. Native Windows PowerShell (no jq required)
gcloud storage objects describe gs://my-bucket/submissions.json --format="json(name,bucket,generation,metageneration,size)" |
  ConvertFrom-Json |
  ForEach-Object {
    [ordered]@{
      dedupe_key = "gcs:$($_.bucket)/$($_.name):$($_.generation):$($_.metageneration)"
      title      = "gs://$($_.bucket)/$($_.name)"
      meta       = @{ bucket = $_.bucket; generation = "$($_.generation)"; size = "$($_.size)" }
      payload    = $_
    } | ConvertTo-Json -Compress -Depth 6
  } |
  & $WAKE emit --stdin --source gcs --type object.updated
```

> **Stateless vs. Stateful Polling Boundary**: `--dedupe-window` is kept in daemon memory to suppress short-term bursts and retries (it resets when the daemon restarts). For long-running periodic pollers, persist your last-seen `generation` or cursor on the caller side and pipe to `wake emit` only when state actually changes.

### Example B: Pipe GitHub PRs via Your Existing `gh` Session

```bash
wake add --source github --on pr.opened --repeat \
  --prompt "PR #{{event.meta.number}}: {{event.title}} ({{event.url}})"

gh pr list --repo my-org/my-repo --state open --json number,title,url,author,updatedAt \
  | jq -c '.[] | {dedupe_key: ("pr-" + (.number|tostring) + "-" + .updatedAt), actor: .author.login, title: .title, url: .url, meta: {number: (.number|tostring)}}' \
  | wake emit --stdin --source github --type pr.opened
```

### Example C: ~25-Line Python NDJSON Producer

```python
import json, subprocess, sys, time

proc = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "lab", "--type", "metric.ready"],
    stdin=subprocess.PIPE,
    text=True,
)
try:
    for epoch in range(1, 4):
        event = {
            "dedupe_key": f"exp-01-epoch-{epoch}",
            "title": f"Epoch {epoch} finished",
            "payload": {"epoch": epoch, "val_loss": round(0.5 / epoch, 4)},
        }
        proc.stdin.write(json.dumps(event) + "\n")
        proc.stdin.flush()
        time.sleep(1)
finally:
    proc.stdin.close()
    sys.exit(proc.wait())
```

---

## Pattern 3: Generic Loopback Webhook (`--webhook`)

Expose a fail-closed loopback HTTP endpoint (`127.0.0.1` only; `daemon.token` is rejected) for local relays or Cloud Run / reverse-proxy forwards:

```bash
# 1. Create webhook-enabled rule (stores env var name only)
wake add --source tangyuan --on rsvp.created --repeat \
  --webhook --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "New RSVP: {{event.title}} | {{event.payload}}"

# 2. Discover active loopback ipc_addr / webhook_addr
wake status --json
```

`POST http://<ipc_addr>/v1/webhooks/<rule_id>` accepts:
- **Full `EventEnvelope` JSON** (when `event_type` is present): unmarshaled directly, defaulting `source` to the rule's `source` and `dedupe_key` to `X-Delivery-ID` / `X-Request-ID`.
- **Any valid JSON body + headers**: `X-Event-Type` sets `event_type` (default `webhook.received`), `X-Delivery-ID` / `X-Request-ID` sets `dedupe_key`, and the raw JSON body becomes `payload` (filterable via `--filter payload.*`).

```bash
BODY='{"name":"Alice","count":2}'
SIG="sha256=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$WEBHOOK_HMAC_SECRET" -hex | awk '{print $2}')"

curl -sS -X POST "http://127.0.0.1:<port>/v1/webhooks/<rule_id>" \
  -H "Content-Type: application/json" \
  -H "X-Event-Type: rsvp.created" \
  -H "X-Delivery-ID: rsvp-20261214-01" \
  -H "X-Hub-Signature-256: $SIG" \
  -d "$BODY"
```
