# External Producers Cookbook

`waking-agents` follows the Unix philosophy: **do one thing well** -- act as a local event-to-agent wakeup router (`Event -> Match / Dedupe / Cooldown -> Wake Agent`). It embeds no GitHub, GCP, Google Drive, or Discord clients, embeds no browser CORS/PNA proxy, and stores no third-party platform credentials.

Keep authentication, cursor tracking, polling, and browser-protocol bridging outside `wake` in existing CLIs (`gh`, `gcloud`, `rclone`), short scripts, Browser Extension Native Messaging, or a local reverse proxy. Pipe newline-delimited JSON into `wake emit --stdin` or post to the loopback webhook gateway to reuse the exact same matching, Rule TTL, sliding deduplication, and `agentapi` dispatch engine.

**Language**: [繁體中文](producers.md) | **English**

---

## Recipe Index

| Source / Scenario | Recommended Pattern | Outer Tooling / Approach |
|---|---|---|
| Build scripts, tests, or cron jobs | Single push `wake emit` | Invoke `wake emit` at script completion |
| Google Cloud Storage (`gs://`) | Pipe `wake emit --stdin` | Existing `gcloud` (Bash `jq` or native Windows PowerShell) |
| GitHub PRs / Issues | Pipe `wake emit --stdin` | Existing `gh` CLI poller or relay |
| Google Drive file updates | Pipe `wake emit --stdin` or Webhook | `rclone lsjson` / Drive API `changes` cursor poller, or Apps Script relay |
| Discord channel / mention alerts | Pipe `wake emit --stdin` | ~25-line `discord.py` with mandatory `author.bot` loop guard |
| Any custom app / lab monitor | Pipe `wake emit --stdin` | Any language printing one JSON object per line (NDJSON) |
| Cloud services / backend pushes | Loopback Webhook `--webhook` | `POST 127.0.0.1:<port>/v1/webhooks/<rule_id>` (Bearer + HMAC) |
| Browser tabs / web extensions | Outer bridge (zero core bloat) | **Recipe A**: Extension Native Messaging (recommended); **Recipe B**: Local Caddy reverse proxy for CORS & PNA |

---

## Minimal `EventEnvelope` Schema

Whether ingested via `wake emit`, `wake emit --stdin`, or the loopback webhook gateway, every event normalizes to `EventEnvelope`:

| Field | Required | Description |
|---|---|---|
| `source` | Yes (optional default via `--source` in `--stdin` mode) | Event source name (e.g., `gcs`, `github`, `gdrive`, `discord`, `app`, `ci`; <= 128 bytes, charset `a-z0-9._:/-`) |
| `event_type` | Yes (optional default via `--type` in `--stdin` mode) | Normalized event type (e.g., `object.updated`, `pr.opened`, `file.updated`, `message.mention`; <= 128 bytes, charset `a-z0-9._:/-`) |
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

## Debugging Workflow: Rule TTL + `wake emit --dry-run`

When wiring up a new producer, attach a temporary TTL (`--expires-in` or `--until`) and validate your filters and prompt templates with `--dry-run` before sending live events:

```bash
# 1. Register a time-bounded repeat rule (auto-disabled at expiry and reclaimable via wake prune)
wake add --source ci --on "build.done" --filter pipeline=42 --repeat --expires-in 4h \
  --prompt "Build done: {{event.title}} (status={{event.meta.status}})"

# 2. Dry-run evaluation (supports single events and --stdin): zero side effects, zero dispatches
wake emit --source ci --type build.done \
  --title "Nightly Suite" \
  --dedupe-key "nightly-42" \
  --meta pipeline=42,status=passed \
  --dry-run --json
```

`--dry-run` reports:
- `results`: matched rules with their exact predicted status (`would_dispatch`, `deduped`, `cooldown_deferred`, `debounced`) and expanded `rendered_prompt`.
- `skipped`: every same-source non-matching rule with an explicit diagnostic reason (`event_type` mismatch, missing/mismatched filter key, disabled, expired, or completed one-shot rule).
- Filesystem isolation: `wake emit --source fs --dry-run` explicitly skips `fs` rules (returning 0 matches) so `fsnotify` rules are never falsely reported as `would_dispatch`.

---

## Recipe 1: Single-Event Push (`wake emit`)

Best for build steps, test runners, or cron scripts notifying an agent session upon completion:

```bash
# 1. Register a non-fs rule (optional --expires-in bounds rule lifetime)
wake add --source custom --on build.done --repeat --expires-in 12h \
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

## Recipe 2: Streaming NDJSON Pipe (`wake emit --stdin`)

Pipe newline-delimited JSON objects into `wake emit --stdin`. Lines omitting `source` or `event_type` inherit the CLI `--source` / `--type` flags. Malformed lines log an error to stderr without aborting subsequent valid events in the stream, and the process exits non-zero at EOF if any line failed.

> **Stateless vs. Stateful Polling Boundary**: `--dedupe-window` is kept in daemon memory to suppress short-term bursts and retries (it resets when the daemon restarts). For long-running periodic pollers, persist your last-seen `generation`, `pageToken`, or timestamp cursor on the caller side and emit only when state actually changes.

### Recipe 2A: Google Cloud Storage (`gs://`) via Existing `gcloud` (Zero Custom OAuth)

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

### Recipe 2B: GitHub PRs / Issues via Existing `gh` Session

```bash
wake add --source github --on pr.opened --repeat \
  --prompt "PR #{{event.meta.number}}: {{event.title}} ({{event.url}})"

gh pr list --repo my-org/my-repo --state open --json number,title,url,author,updatedAt \
  | jq -c '.[] | {dedupe_key: ("pr-" + (.number|tostring) + "-" + .updatedAt), actor: .author.login, title: .title, url: .url, meta: {number: (.number|tostring)}}' \
  | wake emit --stdin --source github --type pr.opened
```

### Recipe 2C: Google Drive Updates via `rclone` Cursor Poller or Apps Script

Use an authenticated `rclone` remote with a caller-owned cursor file and `file_id + modifiedTime` as `dedupe_key`:

```bash
# 1. Register rule
wake add --source gdrive --on file.updated --repeat \
  --prompt "Google Drive file updated: {{event.title}} (id={{event.meta.file_id}}, mod={{event.meta.modified_time}})"

# 2. Poll with rclone lsjson against a local cursor file (emit only newer modifications)
CURSOR_FILE="./.gdrive-cursor"
LAST_MOD="$(cat "$CURSOR_FILE" 2>/dev/null || echo '1970-01-01T00:00:00Z')"

rclone lsjson "gdrive:shared-reports" --files-only --recursive \
  | jq -c --arg since "$LAST_MOD" '
      .[] | select(.ModTime > $since)
      | {
          dedupe_key: ("gdrive:" + .ID + ":" + .ModTime),
          title: .Path,
          meta: {file_id: .ID, modified_time: .ModTime},
          payload: {id: .ID, path: .Path, size: .Size, mime: .MimeType}
        }' \
  | wake emit --stdin --source gdrive --type file.updated

# Advance local cursor (or persist nextStartPageToken when using Drive API changes.list)
date -u +"%Y-%m-%dT%H:%M:%SZ" > "$CURSOR_FILE"
```

For cloud-side triggers (for example, Google Workspace form submissions or Drive triggers), Google Apps Script can call `UrlFetchApp.fetch` with an HMAC-SHA256 signature through your tunnel/relay to the Loopback Webhook (Recipe 3), passing `file_id + modifiedTime` in `X-Delivery-ID`.

### Recipe 2D: Discord Mentions via Minimal `discord.py` Pipe

Keep `DISCORD_BOT_TOKEN` in the caller's environment (never in `rules.json`) and always guard against bot-to-bot infinite loops with `if message.author.bot: return`:

```bash
# 1. Register rule (optionally scoped by channel_id)
wake add --source discord --on message.mention --filter channel_id=1234567890 --repeat \
  --prompt "Discord mention [{{event.actor}}]: {{event.summary}}"
```

```python
import json, os, subprocess, discord

intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)
wake = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "discord", "--type", "message.mention"],
    stdin=subprocess.PIPE,
    text=True,
)

@client.event
async def on_message(message: discord.Message):
    if message.author.bot:  # Mandatory guard: ignore bot messages to prevent feedback loops
        return
    if client.user not in message.mentions:
        return
    event = {
        "dedupe_key": f"discord:{message.id}",
        "actor": str(message.author),
        "title": f"#{getattr(message.channel, 'name', message.channel.id)}",
        "summary": message.content,
        "meta": {"channel_id": str(message.channel.id), "message_id": str(message.id)},
    }
    wake.stdin.write(json.dumps(event, ensure_ascii=False) + "\n")
    wake.stdin.flush()

client.run(os.environ["DISCORD_BOT_TOKEN"])
```

### Recipe 2E: ~25-Line Generic Python NDJSON Producer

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

## Recipe 3: Generic Loopback Webhook (`--webhook`)

Expose a fail-closed loopback HTTP endpoint (`127.0.0.1` only, `POST` only; `daemon.token` is rejected and expired rules return `404`) for local relays or Cloud Run / reverse-proxy forwards:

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

---

## Recipe 4: Browser Events via Outer Bridges (Zero Core Bloat)

To preserve `wake` as a lean pure Unix router, the core Loopback Webhook **intentionally excludes browser CORS and Chrome Private Network Access (PNA)** (`OPTIONS` returns `405 Method Not Allowed`). To wake an agent from browser pages or extensions, choose one of these two outer-layer recipes:

> **Security Red Line -- Never Embed Secrets in Public Web Frontends**: Any Bearer Token or HMAC Secret shipped inside browser JavaScript, userscripts, or public frontend bundles can be extracted instantly via DevTools. **Never** embed `WEBHOOK_BEARER_TOKEN` or `WEBHOOK_HMAC_SECRET` in public page code. Prefer **Recipe A (Native Messaging)**, or keep signing credentials inside a local/backend reverse proxy under your control (Recipe B).

### Recipe A (Recommended): Browser Extension Native Messaging -> `wake emit --stdin`

Use the browser's built-in **Native Messaging** API to bridge extension background scripts to a tiny local host process that pipes events straight into `wake emit --stdin`:
- **Zero HTTP / CORS / PNA surface**: communicates purely over OS stdin/stdout pipes.
- **Zero exposed secrets**: the browser never touches `daemon.token` or webhook secrets; `wake emit` reads `0600` `daemon.token` locally.
- **Strict caller allowlist**: the OS-level Native Messaging manifest enforces `allowed_origins` for your exact extension ID.

Minimal Python Native Messaging host (~20 lines):

```python
#!/usr/bin/env python3
import json, struct, subprocess, sys

wake = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "browser", "--type", "tab.event"],
    stdin=subprocess.PIPE,
    text=True,
)
while True:
    raw_len = sys.stdin.buffer.read(4)
    if len(raw_len) < 4:
        break
    msg_len = struct.unpack("<I", raw_len)[0]
    msg = json.loads(sys.stdin.buffer.read(msg_len).decode("utf-8"))
    wake.stdin.write(json.dumps(msg, ensure_ascii=False) + "\n")
    wake.stdin.flush()
    ack = json.dumps({"ok": True}).encode("utf-8")
    sys.stdout.buffer.write(struct.pack("<I", len(ack)) + ack)
    sys.stdout.buffer.flush()
```

### Recipe B: Local Reverse Proxy (Caddy) for CORS & Chrome PNA

When a trusted local web app or internal browser tool must call via `fetch`, place a lightweight local reverse proxy (such as Caddy) in front of `127.0.0.1:<wake_port>` to handle explicit `Origin` allowlisting, `OPTIONS` preflight, `Access-Control-Allow-Private-Network: true`, and server-side header injection (keeping credentials out of browser code):

```caddyfile
127.0.0.1:18443 {
    @allowed_origin header Origin https://app.example.com

    @preflight {
        method OPTIONS
        header Origin https://app.example.com
    }
    handle @preflight {
        header Access-Control-Allow-Origin "https://app.example.com"
        header Access-Control-Allow-Methods "POST, OPTIONS"
        header Access-Control-Allow-Headers "Content-Type, X-Event-Type, X-Delivery-ID"
        header Access-Control-Allow-Private-Network "true"
        header Vary "Origin, Access-Control-Request-Method, Access-Control-Request-Headers, Access-Control-Request-Private-Network"
        respond 204
    }

    handle @allowed_origin {
        header Access-Control-Allow-Origin "https://app.example.com"
        header Vary "Origin"
        reverse_proxy 127.0.0.1:<wake_port> {
            # Inject Bearer token on the local proxy side, never in browser JS
            header_up Authorization "Bearer {$WEBHOOK_BEARER_TOKEN}"
        }
    }

    respond 403
}
```

Combine either bridge with `--expires-in` and `wake emit --dry-run` to debug browser workflows cleanly without bloating the Unix router core.
