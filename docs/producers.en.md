# External Producers & Unix Pipe Composition Guide

`waking-agents` follows the Unix philosophy: **do one thing well** -- act as a local event-to-agent wakeup router (`Event -> Match / Dedupe / Cooldown -> Wake Agent`). It embeds no GitHub, GCP, or Discord clients and stores no third-party platform credentials.

Use existing authenticated tools (`gh`, `gcloud`), your own backend services, or short scripts in any language to fetch external state, then pipe events into `wake emit --stdin` or post to the loopback webhook gateway.

**Language**: [繁體中文](producers.md) | **English**

---

## Minimal `EventEnvelope` Schema

Whether ingested via `wake emit`, `wake emit --stdin`, or the loopback webhook gateway, every event normalizes to `EventEnvelope`:

| Field | Required | Description |
|---|---|---|
| `source` | Yes (optional default via `--source` in `--stdin` mode) | Event source name (e.g., `gcs`, `github`, `app`, `ci`; <= 128 bytes, charset `a-z0-9._:/-`) |
| `event_type` | Yes (optional default via `--type` in `--stdin` mode) | Normalized event type (e.g., `object.updated`, `pr.opened`, `order.created`; <= 128 bytes, charset `a-z0-9._:/-`) |
| `id` | No | Custom event ID (auto-generated as `evt_...` if omitted) |
| `dedupe_key` | No | Sliding deduplication key (duplicates within `60s` default window are suppressed; <= 256 bytes, no control chars/newlines) |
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
# 2b. Native Windows PowerShell (no jq required; assumes wake is on PATH)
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
  wake emit --stdin --source gcs --type object.updated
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
wake add --source app --on order.created --repeat \
  --webhook --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "New order: {{event.title}} | {{event.payload}}"

# 2. Discover active loopback ipc_addr / webhook_addr
wake status --json
```

> **Injecting Webhook Secrets into the Sidecar Environment**: The persistent `wake daemon` Sidecar runs as a separate background process independent of your interactive terminal shell. Setting `export WEBHOOK_HMAC_SECRET=...` or `$env:WEBHOOK_HMAC_SECRET = ...` only in a terminal session does **not** propagate to the Sidecar, causing requests to fail closed with HTTP `503`. Provide `WEBHOOK_HMAC_SECRET` / `WEBHOOK_BEARER_TOKEN` in the `env` block of `~/.gemini/config/sidecars/agent-wakeup/sidecar.json` (then restart the Sidecar) or configure them as OS user/system environment variables before starting Antigravity.

`POST http://<ipc_addr>/v1/webhooks/<rule_id>` accepts:
- **Full `EventEnvelope` JSON** (when top-level `event_type` is present): unmarshaled directly, defaulting `source` to the rule's `source` and `dedupe_key` to `X-Delivery-ID` / `X-Request-ID`. If `payload` is omitted and the JSON object carries custom business fields outside the 11 standard envelope keys, the raw JSON body is automatically preserved in `payload` so `--filter payload.*` and `{{event.payload}}` never lose data.
- **Any valid JSON body + headers**: `X-Event-Type` sets `event_type` (default `webhook.received`; <= 128 bytes, charset `a-zA-Z0-9._:/-`), `X-Delivery-ID` / `X-Request-ID` sets `dedupe_key` (<= 256 bytes, no control chars/newlines), and the raw JSON body becomes `payload` (filterable via `--filter payload.*`). Invalid or oversized headers return HTTP `400`.

```bash
BODY='{"order_id":"ord-101","amount":250}'
SIG="sha256=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$WEBHOOK_HMAC_SECRET" -hex | awk '{print $2}')"

curl -sS -X POST "http://127.0.0.1:<port>/v1/webhooks/<rule_id>" \
  -H "Content-Type: application/json" \
  -H "X-Event-Type: order.created" \
  -H "X-Delivery-ID: order-20261214-01" \
  -H "X-Hub-Signature-256: $SIG" \
  -d "$BODY"
```

### Browser Cross-Origin Calls (Opt-In CORS & Private Network Access Whitelist)

By default, Loopback Webhooks reject browser cross-origin preflight requests (`OPTIONS` returns `403`). To allow `fetch` calls from a specific web origin or browser extension, pass explicit whitelisted origins via `--webhook-cors-origin` (repeatable; `*` and `null` are rejected):

```bash
wake add --source browser --on video.ended,video.paused --repeat --expires-in 4h \
  --webhook --webhook-token-env WEBHOOK_BEARER_TOKEN \
  --webhook-cors-origin "https://app.example.com" \
  --prompt "Browser event ({{event.type}}): {{event.title}}"
```

Whitelisted origins receive `204 No Content` on `OPTIONS` preflight with `Access-Control-Allow-Origin` and `Access-Control-Allow-Private-Network: true`; non-whitelisted origins fail closed with `403` on both `OPTIONS` and `POST`.

### Dry-Run Diagnostics (`--dry-run`)

Before wiring up a live producer, pass `--dry-run` (supported for both single events and `--stdin`) to inspect rule matching, skipped reasons, active dedupe/cooldown state, and rendered prompts without mutating state or dispatching:

```bash
wake emit --source browser --type video.ended --title "Training" --dry-run --json
```
