# waking-agents v2.0.0 Connector Protocol Specification

[繁體中文](connector-protocol.md) | **English**

`waking-agents` v2.0.0 extends the local filesystem watcher (`fsnotify`) into a pluggable Event Bus and language-agnostic Connector Framework. External events enter the persistent `Agent Wakeup` daemon through three complementary ingestion paths, normalize into a single `EventEnvelope`, and flow through unified `--on` / `--filter` matching, sliding `dedupe_key` deduplication, debounce/cooldown coalescing, and UTF-8 safe template truncation before waking target sessions.

The core `wake` binary (`src/go.mod`) remains free of heavyweight frameworks and cloud SDKs. Any language that can speak newline-delimited JSON over `stdin`/`stdout`, invoke `wake emit`, or send loopback HTTP POST requests can integrate cleanly.

---

## Contents

- [1. Three Ingestion Paths Overview](#1-three-ingestion-paths-overview)
- [2. Unified EventEnvelope Schema](#2-unified-eventenvelope-schema)
- [3. Path 1: Stdio NDJSON Connector Supervisor](#3-path-1-stdio-ndjson-connector-supervisor)
  - [3.1 Discovery Precedence and `connectors.json` Registry](#31-discovery-precedence-and-connectorsjson-registry)
  - [3.2 Stdin `RuleConfig` JSON Schema](#32-stdin-ruleconfig-json-schema)
  - [3.3 Stdout NDJSON `EventEnvelope` Stream](#33-stdout-ndjson-eventenvelope-stream)
  - [3.4 Stderr Logging Contract](#34-stderr-logging-contract)
  - [3.5 Lifecycle, Exponential Backoff, and 3s Graceful Shutdown](#35-lifecycle-exponential-backoff-and-3s-graceful-shutdown)
  - [3.6 Complete ~30-Line Python Stdio NDJSON Connector Example](#36-complete-30-line-python-stdio-ndjson-connector-example)
  - [3.7 Discovery and Dry-Run CLI (`wake connectors`)](#37-discovery-and-dry-run-cli-wake-connectors)
- [4. Path 2: `wake emit` and Protected Loopback IPC](#4-path-2-wake-emit-and-protected-loopback-ipc)
- [5. Path 3: Loopback Webhook Gateway](#5-path-3-loopback-webhook-gateway)
- [6. `--secret-env` Memory-Only Secret Isolation](#6---secret-env-memory-only-secret-isolation)
- [7. Official Connectors and EventBus Matching / Truncation Reference](#7-official-connectors-and-eventbus-matching--truncation-reference)

---

## 1. Three Ingestion Paths Overview

| Ingestion Path | Transport | Routing Isolation | Auth & Security Boundary | Primary Use Case |
|---|---|---|---|---|
| **Stdio NDJSON Supervisor** | Subprocess `stdin` / `stdout` / `stderr` | `EventBus.IngestRule` (strict single-rule delivery) | In-memory `--secret-env` resolution; no shell invocation | Long-lived polling or WebSocket streams (`github`, `gcs`, `discord`, custom Python scripts) |
| **`wake emit` Loopback IPC** | Local HTTP (`POST /v1/emit`) | `EventBus.Ingest` (broadcast to matching non-`fs` rules) | `127.0.0.1` only + `0600` `daemon.token` (constant-time compare) | Scripts, CI hooks, and background jobs pushing ad-hoc events |
| **Loopback Webhook Gateway** | Local HTTP (`POST /v1/webhooks/{rule_id}`) | `EventBus.IngestRule` (strict single-rule delivery) | Fail-closed per-rule Bearer + HMAC-SHA256 `X-Hub-Signature-256` (never accepts `daemon.token`) | Inbound GitHub or third-party webhooks forwarded through a local tunnel/reverse proxy |

> Backward compatibility: Rules with omitted `source` or `"source": "fs"` continue to run exclusively on the existing `fsnotify` watcher with zero migration required.

---

## 2. Unified EventEnvelope Schema

Every event entering the Event Bus is normalized into an 11-field `EventEnvelope` JSON object:

```json
{
  "id": "evt_9f8e7d6c5b4a3210",
  "source": "github",
  "event_type": "pr.opened",
  "dedupe_key": "github:AcaiHi/waking-agents:pr:42:opened",
  "timestamp": "2026-12-13T18:00:00Z",
  "actor": "octocat",
  "title": "feat: support pluggable connectors",
  "url": "https://github.com/AcaiHi/waking-agents/pull/42",
  "summary": "Opened PR #42 on AcaiHi/waking-agents",
  "payload": {
    "repository": { "full_name": "AcaiHi/waking-agents" },
    "number": 42,
    "labels": ["enhancement"]
  },
  "meta": {
    "repo": "AcaiHi/waking-agents",
    "base_ref": "main"
  }
}
```

### Field Reference & Normalization Rules

| Field | Type | Required | Normalization & Defaults |
|---|---|---|---|
| `id` | `string` | No | Auto-generated as `"evt_" + 16 hex chars` when empty or whitespace. |
| `source` | `string` | **Yes** | Normalized with `strings.ToLower(strings.TrimSpace(...))`. Connector `stdout` may omit it (supervisor fills the rule's `source`), but if provided and mismatched, the event is logged with `warn:` and dropped. |
| `event_type` | `string` | **Yes** | Normalized with `strings.ToLower(strings.TrimSpace(...))`; must be non-empty. |
| `dedupe_key` | `string` | No | When non-empty, enables per-rule `(rule_id, dedupe_key)` sliding deduplication; omitted skips dedupe. |
| `timestamp` | `string` | No | Valid `RFC3339` or `RFC3339Nano` timestamp; defaults to current `RFC3339` time if empty. Invalid formats are rejected. |
| `actor` | `string` | No | Event originator or sender identifier (`{{event.actor}}`, `--filter actor=...`). |
| `title` | `string` | No | Short event headline (`{{event.title}}` capped at 256 runes). |
| `url` | `string` | No | Associated link (`{{event.url}}`). |
| `summary` | `string` | No | Human-readable summary (`{{event.summary}}` capped at 1,000 runes). |
| `payload` | JSON Value | No | Any valid JSON value up to **1 MiB**. `wake emit --payload` automatically JSON-encodes plain text strings so `payload` is always valid JSON. |
| `meta` | `object` | No | Arbitrary structured key-value map (`map[string]any`) for `--filter` and `{{event.meta.<key>}}`. |

---

## 3. Path 1: Stdio NDJSON Connector Supervisor

For enabled rules where `source != "fs"` and webhook-only mode is not active (`webhook.enabled == true` without `connector_config.enable_connector = true`), the daemon's `ConnectorSupervisor` spawns and manages one subprocess per rule.

### 3.1 Discovery Precedence and `connectors.json` Registry

Both the supervisor and `wake connectors` resolve `<name>` (lowercased, rejecting `/`, `\`, and `..`) in strict precedence order:

1. **`<home>/connectors.json`** (`origin: "registry"`, highest precedence)
2. **`<home>/connectors/wake-source-<name>[.exe]`** (`origin: "dir"`; `.exe` checked before extensionless on Windows)
3. **`PATH` lookup for `wake-source-<name>`** (`origin: "path"`)

Default `<home>` is `~/.gemini/antigravity/waking-agents` (overridable via `WAKE_HOME` or `--home`).

Schema for `<home>/connectors.json`:

```json
{
  "connectors": {
    "custom": {
      "command": "python3",
      "args": ["/path/to/my_connector.py"]
    },
    "github": {
      "command": "/usr/local/bin/wake-source-github",
      "args": []
    }
  }
}
```

- **No shell wrapping**: Subprocesses are always started directly via `exec.CommandContext(procCtx, command, args...)`—never through `sh -c` or `cmd /c`.
- **Push-only compatibility**: If no connector binary or registry entry exists for `source`, the rule enters `push_only` state (ready for `wake emit`) without spawning errors or crash-loops.

### 3.2 Stdin `RuleConfig` JSON Schema

Immediately after process start, the supervisor writes a **single-line JSON** object terminated by `\n` to `stdin` and **keeps the `stdin` pipe open** until shutdown:

```json
{"protocol_version":1,"rule_id":"w-abc123","source":"github","on":["pr.opened","pr.*"],"filter":{"repo":"AcaiHi/waking-agents"},"config":{"poll_interval":"30s","emit_initial":false},"secret_env":"GITHUB_TOKEN","secret":"..."}
```

| Field | Type | Description |
|---|---|---|
| `protocol_version` | `int` | Protocol version; currently `1`. |
| `rule_id` | `string` | Rule ID from `rules.json`. |
| `source` | `string` | Normalized lowercase event source name. |
| `on` | `[]string` | Rule `--on` patterns (omitted when matching all types). |
| `filter` | `map[string]string` | Rule `--filter` key-value pairs (optional). |
| `config` | `map[string]any` | Extra connector settings from `rule.connector_config` (`{}` when unset). |
| `secret_env` | `string` | Environment variable name configured on the rule (optional). |
| `secret` | `string` | In-memory value of `os.Getenv(secret_env)` injected directly over the pipe (optional; never written to disk or logs). |

### 3.3 Stdout NDJSON `EventEnvelope` Stream

Connectors emit **NDJSON (Newline-Delimited JSON)** on `stdout`:

- One valid `EventEnvelope` JSON object per line terminated by `\n`, flushed immediately.
- Maximum line length is **2 MiB** (`maxConnectorLineBytes = 2 << 20`); oversized lines are drained and logged with `warn:` without stalling subsequent events.
- Blank lines are ignored; malformed JSON, invalid envelopes, or mismatched `source` values emit a `warn:` log and are skipped without crashing the supervisor.
- Valid envelopes are delivered exclusively through **`EventBus.IngestRule(ctx, rule.ID, env)`**—never broadcast to other rules.
- If `rule.Once` is `true` and dispatch succeeds, the supervisor automatically initiates graceful shutdown for that rule's subprocess.

### 3.4 Stderr Logging Contract

Connectors must write all diagnostic logs and errors to `stderr` (never `stdout`, which is reserved strictly for NDJSON events):

- The supervisor reads `stderr` line-by-line (512 KiB max line buffer) and prefixes every line in daemon logs:

```text
[connector=<name> rule=<id>] <raw stderr line>
```

- **Never log `cfg["secret"]` to `stderr`.**

### 3.5 Lifecycle, Exponential Backoff, and 3s Graceful Shutdown

1. **Pre-spawn secret check (no crash-loops)**:
   - When `secret_env` is configured, the supervisor checks that the environment variable is set and non-empty before each spawn.
   - If unset or empty, it skips spawning and records a non-secret error (`missing or empty env var <VAR>`) in `rule.LastError`.
2. **Hot-reload isolation**:
   - Subprocesses restart only when `ruleConfigFingerprint(rule)` or resolved executable/args change—updating `triggered_count` or `last_status` never restarts running connectors.
3. **Stdin-EOF 3s graceful shutdown**:
   - Subprocesses use an independent `procCtx` (never directly bound to `daemonCtx`) so daemon shutdown preserves the grace period:
     1. Supervisor closes `stdin` as a cross-platform shutdown signal.
     2. Starts a **3-second grace timer** (`defaultConnectorGraceTimeout = 3s`).
     3. Calls `procCancel()` to terminate the child only if it has not exited within 3 seconds.
     4. Waits for `ioWG.Wait()` (stdout/stderr readers drained to EOF) strictly before calling `cmd.Wait()`.
4. **Exponential backoff**:
   - Unexpected exits while the rule remains active trigger restarts with exponential backoff:
     `1s -> 2s -> 4s -> 8s -> 16s -> 32s -> 60s` (capped at **60s**).
   - Running stably for **>= 60s** resets the backoff delay back to **1s**.

### 3.6 Complete ~30-Line Python Stdio NDJSON Connector Example

This stdlib-only Python 3 example (`datetime`, `json`, `sys`, `threading`, `time`) reads `RuleConfig` from `sys.stdin.readline()`, monitors `stdin` EOF via a daemon thread for cross-platform graceful exit, logs safely to `sys.stderr`, and emits valid `EventEnvelope` NDJSON lines to `sys.stdout` with `flush=True`:

```python
#!/usr/bin/env python3
import datetime, json, sys, threading, time

line = sys.stdin.readline()
if not line:
    sys.exit(0)
cfg = json.loads(line)
source = cfg.get("source") or "custom"
interval = float((cfg.get("config") or {}).get("poll_interval_sec", 5))
print(f"started rule={cfg.get('rule_id')} has_secret={bool(cfg.get('secret'))}", file=sys.stderr, flush=True)

stop = threading.Event()
threading.Thread(target=lambda: (sys.stdin.read(), stop.set()), daemon=True).start()

seq = 0
while not stop.is_set():
    seq += 1
    env = {
        "id": f"evt_{cfg.get('rule_id', 'py')}_{seq}",
        "source": source,
        "event_type": "heartbeat.tick",
        "dedupe_key": f"{source}:{cfg.get('rule_id')}:{seq}",
        "timestamp": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "actor": "python-connector",
        "title": f"Tick #{seq}",
        "url": "https://example.com/events/" + str(seq),
        "summary": "Periodic synthetic event from Python stdio connector",
        "payload": {"seq": seq, "unix": int(time.time()), "filter": cfg.get("filter") or {}},
        "meta": {"protocol_version": cfg.get("protocol_version", 1)},
    }
    print(json.dumps(env, ensure_ascii=False), file=sys.stdout, flush=True)
    stop.wait(interval)
```

Register this script in `~/.gemini/antigravity/waking-agents/connectors.json` under `"custom"` and test it immediately with `wake connectors test custom`.

### 3.7 Discovery and Dry-Run CLI (`wake connectors`)

```bash
# List discovered connectors (origin, active rules, and live daemon state)
wake connectors list [--home <dir>] [--json]

# Dry-run a connector over Stdio NDJSON and collect events/stderr until timeout
wake connectors test <name> \
  [--rule <rule-id>] \
  [--on <t1,t2>] \
  [--filter <k=v>] \
  [--secret-env <VAR>] \
  [--timeout 10s] \
  [--home <dir>] \
  [--json]
```

---

## 4. Path 2: `wake emit` and Protected Loopback IPC

Scripts and local tools can push events directly through `wake emit` or the protected loopback HTTP API.

### Startup Ordering & Discovery Files

To prevent hot-restarts from pairing a new address with a stale token, the IPC server starts in strict order:

1. Generate a 32-byte cryptographically random token (`crypto/rand` -> 64 hex chars) and atomically write `<home>/daemon.token` with mode **`0600`** first.
2. Bind TCP listener (default `127.0.0.1:0`; `--listen` / `WAKE_IPC_ADDR` must resolve to loopback `127.0.0.1`, `::1`, or `localhost`).
3. Start `http.Server` (`ReadHeaderTimeout: 5s`).
4. Atomically write the bound `host:port` to `<home>/daemon.addr` with mode **`0600`** last.
5. On graceful shutdown (5s timeout), both `daemon.addr` and `daemon.token` (along with `daemon.json`) are removed.

### HTTP Endpoints

All IPC endpoints require `Authorization: Bearer <token>` validated with `crypto/subtle.ConstantTimeCompare` (`401 Unauthorized` on failure):

- **`GET /v1/health`**: Returns `{"ok":true,"pid":...,"active_rules":...,"connectors":0}` (never echoes the token).
- **`GET /v1/connectors`**: Returns live `ConnectorProcessStatus` snapshots (`connectors` array).
- **`POST /v1/emit`**:
  - Enforces **1 MiB** request body limit (`http.MaxBytesReader`, `413` on overflow).
  - Validates and normalizes `EventEnvelope` (`400` on invalid JSON or malformed timestamp/source/type).
  - Calls **`EventBus.Ingest(ctx, env)`** to broadcast across all active matching non-`fs` rules and returns HTTP `200`:

```json
{
  "event_id": "evt_9f8e7d6c5b4a3210",
  "matched_rules": 1,
  "results": [
    {
      "rule_id": "w-abc123",
      "status": "dispatched",
      "target_mode": "session",
      "session_id": "sess-example"
    }
  ]
}
```

### `wake emit` CLI & Exit Codes

```bash
wake emit \
  --source custom \
  --type build.done \
  --actor ci-runner \
  --title "Build #42 passed" \
  --dedupe-key "build:42" \
  --payload '{"status":"green"}' \
  --meta branch=main
```

- Supports `--payload-file -` to read payload from `stdin` (1 MiB cap; mutually exclusive with `--payload`).
- Uses a **45s** HTTP client timeout (exceeding `AgentAPIDispatcher`'s 30s timeout) so synchronous dispatch results are reliably returned.
- Possible per-rule statuses: `dispatched`, `deduped`, `cooldown_deferred`, `debounced` (with `retry_after`), and `error`. Exits **1** if any matched rule returns `error`, or **0** otherwise.

---

## 5. Path 3: Loopback Webhook Gateway

The Loopback Webhook Gateway shares the core `http.ServeMux` by default, or binds a separate validated loopback address when `--webhook-addr` / `WAKE_WEBHOOK_ADDR` is specified.

### Routes & Fail-Closed Authentication

- Routes: `POST /v1/webhooks/{rule_id}` (alias `POST /webhooks/{rule_id}`).
- **Strict isolation**: Authenticates strictly against the target rule's configured secrets and **never accepts `daemon.token` as a fallback**.

Request pipeline (after reading up to **1 MiB** exact `rawBody`):

1. **Rule lookup**: Target rule must exist, be enabled, have `source != "fs"`, and have `webhook.enabled == true` (otherwise `404 Not Found`).
2. **Fail-closed config & env check**:
   - Missing both `token_env` and `hmac_secret_env` (or invalid env var name) returns `403 Forbidden`.
   - Configured `token_env` or `hmac_secret_env` unset or empty at runtime returns `503 Service Unavailable`—never compares against empty secrets.
3. **Bearer verification** (when `token_env` is set): Constant-time comparison of `Authorization: Bearer <secret>` (`401 Unauthorized` on mismatch).
4. **HMAC-SHA256 verification** (when `hmac_secret_env` is set): Reads header (default `X-Hub-Signature-256`, customizable via `--webhook-sig-header`), requires `sha256=<64-hex>` format, computes HMAC-SHA256 over exact `rawBody`, and checks with `hmac.Equal` (`401 Unauthorized` on mismatch).
5. **Normalization**:
   - **GitHub webhooks** (`X-GitHub-Event` header present): Sets `source="github"`, maps `X-GitHub-Delivery` to `dedupe_key`, extracts `actor`/`title`/`url`/`summary`/`meta`, and maps event types:
     - `pull_request`: `opened` -> `pr.opened`, `review_requested` -> `pr.review_requested`, `synchronize`/`edited`/`reopened` -> `pr.updated`, `closed` (`merged==true` -> `pr.merged`, else `pr.closed`)
     - `issues`: `opened` -> `issue.opened`, other `<action>` -> `issue.<action>`
     - `issue_comment`: `created` -> `issue_comment.created`
     - `check_run`: `conclusion` in `{failure, timed_out, action_required}` -> `check_run.failed`, else `check_run.<action>`
     - Other events: `<github_event>.<action>` if `action` is non-empty, else `<github_event>`
   - **Generic JSON webhooks**: If the JSON object has a non-empty `event_type`, unmarshals as `EventEnvelope` (defaulting `source` to the rule's source and `dedupe_key` to `X-Delivery-ID` / `X-Request-ID`); otherwise wraps the JSON body in `payload` with `event_type="webhook.received"`.
6. **Isolated delivery**: Dispatches via **`EventBus.IngestRule(ctx, rule.ID, env)`** exclusively to `{rule_id}`.

---

## 6. `--secret-env` Memory-Only Secret Isolation

1. **Env var names only on disk**: `--secret-env`, `--webhook-token-env`, and `--webhook-hmac-env` persist only environment variable names in `rules.json`, never plaintext secrets.
2. **Plaintext token rejection**: `validateEnvVarName` enforces `^[A-Za-z_][A-Za-z0-9_]*$` and rejects whitespace, `=`, and known plaintext token prefixes (`ghp_`, `gho_`, `ghu_`, `ghs_`, `ghr_`, `github_pat_`, `glpat-`, `xoxb-`, `xoxp-`, `sk-`, `AKIA`, `AIza`, `ya29.`, `eyJ`).
3. **Memory-only transit**: Stdio connectors receive `secret` solely over the in-memory `stdin` pipe; webhook secrets are read in memory for auth checks; `events.jsonl` stores only metadata (`source`, `event_type`, `event_id`, `dedupe_key`, short summary) and never secrets or raw payloads.

---

## 7. Official Connectors and EventBus Matching / Truncation Reference

### Official Example Connectors (`connectors/` independent Go module)

| Binary | Source & Protocol | Default Settings | Built-In Safeguards |
|---|---|---|---|
| `wake-source-github` | GitHub REST API (`net/http`) | `poll_interval=30s`, `emit_initial=false` | `ETag`/`If-None-Match` rate-limit protection, `repo` (`owner/name`) & `check_ref` filters, default `Bot`/`[bot]` actor suppression (`include_bots=true` to override), deterministic `dedupe_key` |
| `wake-source-gcs` | Google Cloud Storage JSON API (`net/http`) | `poll_interval=15s`, `emit_initial=false` | Tracks `(object, generation, metageneration)`, supports `bucket`/`object`/`prefix` & `exact_object`, baseline snapshot on first poll without replaying historical objects |
| `wake-source-discord` | Discord Gateway v10 WebSocket | `reconnect_delay=1s..60s`, `intents=33281` | `Hello`/`Identify`/`Heartbeat`/`ACK`/`Resume` state machine, Missed-ACK zombie connection recovery, non-overridable `author.bot` & `self_bot_id` anti-self-trigger filter on `MESSAGE_CREATE` and `THREAD_CREATE` |

### EventBus Matching, Dedupe, and Truncation Caps

- **`--on` matching**: Exact match or trailing `*` prefix wildcard (`pr.*`); empty or `*` matches all types.
- **`--filter` matching**: AND across all `key=val` pairs; resolves top-level fields (`source`, `event_type`, `actor`, `title`, `url`, `id`, `dedupe_key`), `meta.<key>`, and nested `payload.<dot.path>`; matches array elements and trailing `*` wildcards.
- **Sliding `dedupe_key` window**: Default `60s` (`0s` to disable), scoped per `(rule_id, dedupe_key)`, bounded at 10,000 entries.
- **UTF-8 safe rune truncation** (strips `\x00`, preserves valid UTF-8 runes, appends `...[truncated]`):
  - `{{event.title}}`: **256** runes
  - `{{event.summary}}`: **1,000** runes
  - `{{event.payload}}`: **2,000** runes (compacted single-line JSON)
  - `{{event.meta.<key>}}`: **256** runes
  - Total rendered prompt: **8,000** runes
