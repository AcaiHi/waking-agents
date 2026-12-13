# waking-agents: Pluggable Event Bus & Wakeup Framework for AI Agents

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[繁體中文](README.md) | **English**

When working with AI agents, you are often waiting on an external event rather than a clock tick: a job dropping metrics into a folder, a GitHub PR or failing CI check, a GCS bucket update, a Discord mention, or a script finishing a long build and wanting to wake the exact session that kicked it off.

A fragile background shell `watch` dies on restart and cannot wake another session or open a new conversation. Meanwhile, built-in `/automation` timers handle cron schedules, not event-driven workflows.

`waking-agents` (`v2.0.0`) solves this with a **single Go Event Bus & CLI (`wake`)**, a **persistent Antigravity Sidecar (`Agent Wakeup`)**, and a **pluggable Connector Framework**. The core binary stays lean (zero heavy framework dependencies) while supporting **local filesystem watches (`fs`)**, **protected loopback IPC pushes (`wake emit`)**, **out-of-process Stdio NDJSON Connectors (`github`, `gcs`, `discord`, or any language)**, and a **Loopback Webhook Gateway**.

**Contents**: [What It Can Do](#what-it-can-do) · [Four Event Ingestion Modes](#four-event-ingestion-modes) · [How It Works](#how-it-works) · [Evidence-Driven Evolution & Benchmarks](#evidence-driven-evolution--benchmarks) · [CLI Quick Reference](#cli-quick-reference) · [FAQ](#faq) · [Project Layout](#project-layout) · [Installation & Upgrading](#installation--upgrading) · [Changelog](CHANGELOG.md)

---

## What It Can Do

| Goal | Ask your agent naturally |
|---|---|
| Wake on new local files | "Watch `./downloads/papers` and wake this session to summarize whenever a new PDF arrives." |
| React to GitHub PRs or CI failures | "Watch `my-org/my-repo` for opened PRs or failed checks and wake me up (token is in `GITHUB_TOKEN`)." |
| Track GCS bucket updates | "Monitor `my-bucket` under `exports/` and notify session `<id>` when objects are created or updated." |
| Wake on Discord channel mentions | "Listen for mentions in my Discord channel, ignore bot self-messages, and wake this session." |
| Push events from scripts/pipelines | "Register a `custom` rule for `build.done` so my training script can wake a fresh session via `wake emit`." |
| Receive local authenticated webhooks | "Open a loopback webhook for this rule enforcing both Bearer Token and HMAC-SHA256 verification." |
| One-off wait without Sidecar | "Wait in the background for a `.csv` under `./outputs` with a 30-minute timeout." |
| Inspect, test, and clean up rules | "List discovered connectors, test the GitHub connector, and prune completed one-shot rules." |

---

## Four Event Ingestion Modes

`waking-agents` v2.0.0 stays 100% backward compatible with existing `v1` `rules.json` files (omitted `source` defaults to `fs`) while routing all four ingestion paths into a unified `EventBus`:

| Mode | Best For | Transport & Process Model | Security & Routing Boundary |
|---|---|---|---|
| **1. Local Filesystem (`fs`)** | Directories, build outputs, single config files | Built-in `fsnotify` (parent-dir watch for single files; dynamic subtree attach for `--recursive`) | `1s` default debounce, temp/system ignore list |
| **2. Loopback IPC (`wake emit`)** | Local scripts, CI steps, custom tools pushing events | CLI reads stdin/JSON and posts to `POST /v1/emit` (45s client timeout) | Loopback `127.0.0.1` only, `0600` 32-byte `daemon.token` + `daemon.addr` |
| **3. Stdio NDJSON Connectors** | External pollers or streams (`github`, `gcs`, `discord`, Python/JS scripts) | Supervisor spawns child process; stdin sends config JSON, stdout reads NDJSON, stderr logs | Missing `SecretEnv` blocks spawn (no crash-loop); exponential backoff; isolated via `IngestRule` |
| **4. Loopback Webhook Gateway** | Local relays or reverse proxies forwarding webhooks | Shared IPC HTTP server (or `--webhook-addr`) exposing `POST /v1/webhooks/{rule_id}` | Fail-closed per-rule Bearer + HMAC-SHA256 (`X-Hub-Signature-256`), never accepts `daemon.token` |

Want to build a connector in Python, Node.js, or any other language? Read one JSON line from stdin and emit one JSON envelope per line to stdout. See [docs/connector-protocol.en.md](docs/connector-protocol.en.md) ([繁體中文](docs/connector-protocol.md)) for the full contract and a runnable ~30-line Python example.

---

## How It Works

Real-world event pipelines fail in predictable ways: editors fire bursts on atomic saves, Windows `agentapi.bat` mangles multi-line prompts via `cmd.exe`, unauthenticated local HTTP endpoints invite spoofing, bot replies trigger infinite self-loops, and oversized payloads blow up LLM context windows.

`waking-agents` handles these inside a lean Go Event Bus core while isolating official external connectors in a separate `connectors/` Go module:

![waking-agents Event Bus & Connector Architecture](docs/diagrams/architecture-en.png)

> Diagram compiled from declarative YAML using the `actflow` Go UML renderer ([Vector SVG](docs/diagrams/architecture-en.svg) · [YAML Spec](docs/diagrams/architecture-en.yaml)).

### Key Engineering Safeguards

- **100% v1 `rules.json` Backward Compatibility**: Existing v1 rules load without migration. Missing `source` defaults to `fs`, preserving `1s` debounce, non-dropping `3s` cooldown deferral, atomic-save single-file watching, safe Windows `.bat` unwrapping to `language_server.exe`, and the `agentapi --as-user`/`--title` mutual-exclusion contract.
- **`--on`, `--filter`, and Per-Rule Sliding `dedupe_key`**: `--on` supports exact event types and suffix wildcards (`pr.*`); `--filter key=val` applies AND logic across top-level fields, `meta.*`/`payload.*` dot paths, and JSON arrays; `DedupeCache` isolates keys per `(rule_id, dedupe_key)` (`60s` default window, bounded to 10,000 entries).
- **Single-Rule Routing Isolation & Once Rollback**: `wake emit` broadcasts via `EventBus.Ingest`, whereas Connector stdout and `/v1/webhooks/{rule_id}` dispatch via `EventBus.IngestRule` strictly to the owning rule. If a `--once` dispatch fails, `inFlightOnce` rolls back with a `10s` retry cooldown.
- **Credential Isolation & Fail-Closed Loopback**: `--secret-env`, `--webhook-token-env`, and `--webhook-hmac-env` store environment variable **names only** (rejecting known token prefixes such as `ghp_`, `github_pat_`, `sk-`, `xoxb-`, whitespace, or `=`). Neither `rules.json`, `events.jsonl`, nor `daemon.json` ever persists plaintext secrets. Both IPC and Webhook listeners default to `127.0.0.1` and fail closed (`403`/`503`) if configured env vars are empty at runtime.
- **Anti-Bot / Anti-Self-Trigger & UTF-8 Rune Safety**: `wake-source-discord` unconditionally drops `author.bot == true`, `author.id == self_bot_id`, and `THREAD_CREATE` (`owner_id == self_bot_id`), and detects zombie WebSocket connections via missed `Heartbeat ACK` + `Resume (op 6)`. `wake-source-github` ignores bot actors by default. `{{event.*}}` placeholders and total rendered prompts are truncated safely on UTF-8 rune boundaries (title/meta 256, summary 1,000, payload 2,000, total prompt 8,000 runes).
- **Zero Bloat in Core**: `src/go.mod` depends solely on `github.com/fsnotify/fsnotify` and `golang.org/x/sys`. All HTTP, HMAC, supervisor, and CLI plumbing uses the Go standard library; official `github` and `gcs` connectors are pure stdlib, and only `discord` uses `github.com/coder/websocket` inside `connectors/go.mod`.

---

## Evidence-Driven Evolution & Benchmarks

`waking-agents` evolved from `v0.1.0` (filesystem prototype) through `v1.0.0` / `v1.0.1` (sidecar installer, flag reordering, 5 MB rotation, `wake prune`, `agentapi` flag fix) to `v2.0.0` (Issue `#13`, delivered across four sequentially CI-gated PRs). See [CHANGELOG.md](CHANGELOG.md) and [evals/eval-record.json](evals/eval-record.json) for full history and fresh eval evidence.

### Race-Tested Suite & Statement Coverage (`go test -race -cover`)

All tests run hermetically using `t.TempDir()` and Mock HTTP / WebSocket servers with zero reliance on live external accounts:

| Module / Package | Scope | `-race` Status | Statement Coverage |
|---|---|---|---|
| `src/` (`wake` core) | 43 top-level tests + 16 subtests (v1 compat, EventBus, IPC, Supervisor, Webhook, concurrency) | PASS | **69.9%** |
| `connectors/internal/proto` | Stdio NDJSON config parsing, stdin EOF watch, envelope validation & concurrent writes (5 tests) | PASS | **83.0%** |
| `connectors/cmd/wake-source-gcs` | GCS baseline snapshot, `emit_initial`, prefix filtering, generation tracking (3 tests) | PASS | **81.6%** |
| `connectors/cmd/wake-source-github` | PR/Issue/Comment/Check Run mapping, ETag caching, bot filtering, stdin EOF (2 tests) | PASS | **76.5%** |
| `connectors/cmd/wake-source-discord` | Gateway v10 lifecycle, missed-ACK zombie reconnect, Resume/op7/op9, anti-self-trigger (5 tests) | PASS | **74.0%** |

### Micro-Benchmarks & Binary Footprint

Measured on Intel Core i7-14700F (Windows amd64, Go 1.24). Reproduce via `cd src && go test -run=NONE -bench=Benchmark -benchmem -count=3 .`:

| Benchmark / Artifact | Workload | Measured Result | Memory / Notes |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | Multi-glob + 9 default ignore patterns | **2.81 us/op** (avg) | `144 B/op` (7 allocs), zero regression vs `v1.0.1` |
| `BenchmarkRenderPrompt` | 20 file changes + 6 template placeholder expansions | **2.04 us/op** (avg) | `6,192 B/op` (29 allocs), zero regression vs `v1.0.1` |
| `BenchmarkStoreLoadRules100` | Read and unmarshal `rules.json` with 100 rules | **0.88 ms/op** (avg) | `410 KB/op` (3,524 allocs) |
| `wake.exe` (`-ldflags "-s -w"`) | Windows amd64 core binary (IPC + Webhook + Supervisor) | **7.21 MB** | Only `fsnotify` + `x/sys` dependencies |
| Official Connectors (`-ldflags "-s -w"`) | `github` / `gcs` / `discord` binaries | **5.81 / 5.79 / 5.96 MB** | Placed in `~/.gemini/antigravity/waking-agents/connectors/` |

---

## CLI Quick Reference

All subcommands accept flags before or after positional arguments:

```bash
# Primary path under .agents-hub (fallback to ~/.claude or ~/.gemini/config if needed)
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"   # wake.exe on Windows
# In PowerShell, prefix variable invocation with `&`: & $WAKE status

# 1. Version, Sidecar manifest setup, and health check
$WAKE --version
$WAKE install-sidecar                          # writes sidecar.json; never touches config.json
$WAKE status

# 2. Local filesystem rule (fs, defaults: --once=true, --as-user=true, --debounce 1s)
$WAKE add --name "New Paper PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "New PDF arrived. Please summarize:\n{{events}}"

# 3. External Stdio NDJSON Connectors (stores env var names only, never plaintext secrets)
$WAKE add --source github --on "pr.opened,check_run.failed" --filter repo=my-org/my-repo \
  --secret-env GITHUB_TOKEN --repeat --cooldown 30s \
  --prompt "GitHub update: [{{event.type}}] {{event.title}} ({{event.url}})"

$WAKE add --source gcs --on "object.created,object.updated" --filter bucket=my-bucket,prefix=exports/ \
  --secret-env GCS_ACCESS_TOKEN --prompt "GCS object update: {{event.title}}"

$WAKE add --source discord --on "message.mention" --filter channel=1234567890 \
  --secret-env DISCORD_BOT_TOKEN --repeat --prompt "Discord mention by {{event.actor}}: {{event.summary}}"

# 4. Protected loopback event push (wake emit with stdin payload & dedupe key)
echo '{"step":"eval","passed":true}' | $WAKE emit --source custom --type build.done \
  --title "Pipeline completed" --dedupe-key "eval-42" --payload-file -

# 5. Loopback Webhook Gateway (per-rule Bearer + HMAC-SHA256, fail-closed)
$WAKE add --source github --on "pr.opened" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "Webhook received: {{event.title}}"

# 6. Connector discovery/testing, escape hatch, and housekeeping
$WAKE connectors list
$WAKE connectors test github --filter repo=my-org/my-repo --secret-env GITHUB_TOKEN --timeout 10s
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
$WAKE list --all
$WAKE logs --tail 20
$WAKE prune --dry-run
```

See [SKILL.md](SKILL.md) for `{{event.*}}` template variables and agent instructions, and [docs/connector-protocol.en.md](docs/connector-protocol.en.md) for custom connector development.

---

## FAQ

**Q: Does `wake install-sidecar` modify `~/.gemini/config/config.json`?**
Never. `install-sidecar` and `uninstall-sidecar` only manage `~/.gemini/config/sidecars/agent-wakeup/sidecar.json` and never create or touch `config.json`. Enabling `Agent Wakeup` is always done explicitly by the user in Antigravity Automations Dashboard.

**Q: Do I need to migrate my `v1` `rules.json` when upgrading to `v2.0.0`?**
No. Existing v1 rules without a `source` field automatically resolve to `fs` and retain identical behavior.

**Q: How are API tokens and webhook secrets protected?**
`--secret-env`, `--webhook-token-env`, and `--webhook-hmac-env` accept environment variable names only. The CLI rejects plaintext token prefixes and `=`, and secrets are resolved strictly in memory when spawning a connector or verifying an inbound webhook.

**Q: How is this different from `/automation` or `/schedule`?**
`/automation` and `/schedule` are time-driven (cron). `waking-agents` is event-driven (reacting to filesystem changes, `wake emit` calls, external connectors, or webhooks).

---

## Project Layout

```text
waking-agents/
├── README.md                  Traditional Chinese guide
├── README.en.md               English guide (this file)
├── CHANGELOG.md               Full evolution history (v0.1.0 -> v2.0.0)
├── LICENSE                    MIT License
├── SKILL.md                   Agent skill spec, v2 workflow & security boundaries
├── sidecar.example.json       Sample Antigravity Sidecar manifest
├── .github/workflows/         CI (Ubuntu + Windows dual-module -race) & 4-target Release pipeline
├── docs/
│   ├── connector-protocol.md     Stdio NDJSON + Webhook spec & Python example (zh-TW)
│   ├── connector-protocol.en.md  Stdio NDJSON + Webhook spec & Python example (en)
│   └── diagrams/                 Bilingual UML diagrams compiled via actflow (YAML / SVG / 2x PNG)
├── src/                       Go 1.24 core (depends only on fsnotify + golang.org/x/sys)
│   ├── main.go                CLI subcommands, flag reordering, emit / connectors / prune
│   ├── event.go               EventEnvelope, EventBus (Ingest vs IngestRule), sliding dedupe
│   ├── ipc.go                 127.0.0.1 protected loopback IPC (0600 daemon.token / daemon.addr)
│   ├── webhook.go             Loopback Webhook Gateway (Bearer + HMAC-SHA256 fail-closed)
│   ├── supervisor.go          Out-of-process Stdio NDJSON Connector Supervisor & backoff
│   ├── watcher.go             fsnotify engine, hot-reload daemon & lifecycle management
│   ├── store.go               Decoupled rules.lock/events.lock, 0600 atomic writes, 5 MB rotation
│   ├── matcher.go             --on / --filter matching & UTF-8 rune-safe {{event.*}} templates
│   ├── dispatcher.go          agentapi invocation & Windows .bat safe unwrapping
│   ├── sidecar.go             install-sidecar / uninstall-sidecar manifest management
│   ├── pid_{windows,other}.go Cross-platform PID liveness checks
│   ├── *_test.go              43 top-level tests (-race 69.9% coverage) & 3 Go benchmarks
│   └── go.mod
├── connectors/                Separate Go module (wake-connectors, zero bloat in src/go.mod)
│   ├── internal/proto/        Stdio NDJSON config/envelope contract & stdin EOF watch (83.0%)
│   ├── cmd/wake-source-github/  GitHub PR / Issue / Comment / Check Run connector (76.5%)
│   ├── cmd/wake-source-gcs/     GCS object creation & generation tracking connector (81.6%)
│   ├── cmd/wake-source-discord/ Discord Gateway v10 WebSocket + anti-bot self-trigger (74.0%)
│   └── go.mod                 Single lightweight github.com/coder/websocket dependency
└── evals/                     Eval scenarios (evals.json) & Fresh Eval evidence (eval-record.json)
```

---

## Installation & Upgrading

### Option 1: Prebuilt 4-Platform Binaries from GitHub Releases (No Go Required)

Available for **Windows (`amd64`)**, **macOS (`arm64` / `amd64`)**, and **Linux (`amd64`)**:

1. Clone into your agent skills directory (e.g., `~/.agents-hub/skills/waking-agents`, `~/.claude/skills/waking-agents`, or `~/.gemini/config/skills/waking-agents`):
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
   ```
2. Download `wake` from [GitHub Releases](https://github.com/AcaiHi/waking-agents/releases) into `<skill-dir>/bin/wake` (`wake.exe` on Windows). If using official external connectors, place `wake-source-github`, `wake-source-gcs`, and `wake-source-discord` into `~/.gemini/antigravity/waking-agents/connectors/` (or anywhere on `PATH`).
3. Register the Sidecar manifest and enable **`Agent Wakeup`** once in Antigravity Automations Dashboard:
   ```bash
   ~/.agents-hub/skills/waking-agents/bin/wake install-sidecar
   ```

### Option 2: Build from Source (Go 1.24+)

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
cd ~/.agents-hub/skills/waking-agents/src
go build -ldflags "-s -w -X main.version=v2.0.0" -o ../bin/wake .   # wake.exe on Windows

# Optional: build official connectors into the default discovery directory
cd ../connectors
mkdir -p ~/.gemini/antigravity/waking-agents/connectors
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-github ./cmd/wake-source-github
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-gcs ./cmd/wake-source-gcs
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-discord ./cmd/wake-source-discord

# Register Sidecar manifest (does not touch config.json)
../bin/wake install-sidecar
```

### Upgrading a Running Windows Sidecar from v1.x

Windows locks running `.exe` binaries. With `sidecar.json` set to `restart_policy: always`, stop the running process before overwriting `bin\wake.exe` (your existing `rules.json` remains untouched and intact):

```powershell
Stop-Process -Name wake
# Copy/build the new bin\wake.exe (Sidecar automatically restarts it)
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" --version
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" status
```
