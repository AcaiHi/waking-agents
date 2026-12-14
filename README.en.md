# waking-agents: Pure Unix Event-Driven Wakeup Router for AI Agents

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[繁體中文](README.md) | **English**

When working with AI agents, you are often waiting on an external event rather than a clock tick: a job dropping metrics into a folder, a GitHub PR or failing CI check, a GCS bucket update, a Discord mention, or a script finishing a long build and wanting to wake the exact session that kicked it off.

A fragile background shell `watch` dies on restart and cannot wake another session or open a new conversation. Meanwhile, built-in `/automation` timers handle cron schedules, not event-driven workflows.

`waking-agents` follows the Unix philosophy ("do one thing well"): a **single zero-bloat Go binary (`wake`)** paired with a **persistent Antigravity Sidecar (`Agent Wakeup`)**, acting purely as a local event-to-agent wakeup router (`Event -> Match / Dedupe / Cooldown -> Wake Agent`). The core supports **local filesystem watches (`fs`)**, **protected loopback IPC & NDJSON pipe pushes (`wake emit` / `wake emit --stdin`)**, and a **generic Loopback Webhook Gateway**. External authentication and polling stay outside in tools you already have (`gh`, `gcloud`, or short scripts) -- never bundled inside `wake`.

**Contents**: [What It Can Do](#what-it-can-do) · [Three Platform-Agnostic Ingestion Modes](#three-platform-agnostic-ingestion-modes) · [How It Works](#how-it-works) · [Evidence-Driven Evolution & Benchmarks](#evidence-driven-evolution--benchmarks) · [CLI Quick Reference](#cli-quick-reference) · [FAQ](#faq) · [Project Layout](#project-layout) · [Installation & Upgrading](#installation--upgrading) · [Changelog](CHANGELOG.md)

---

## What It Can Do

| Goal | Ask your agent naturally |
|---|---|
| Wake on new local files | "Watch `./downloads/papers` and wake this session to summarize whenever a new PDF arrives." |
| Pipe external events via existing CLIs | "Have my `gcloud` or `gh` script pipe updates into `wake emit --stdin` to wake this session." |
| Push events from scripts/pipelines | "Register a `custom` rule for `build.done` so my training script can wake a fresh session via `wake emit`." |
| Receive local authenticated webhooks | "Open a loopback webhook enforcing Bearer + HMAC-SHA256 verification with `X-Event-Type` routing." |
| One-off wait without Sidecar | "Wait in the background for a `.csv` under `./outputs` with a 30-minute timeout." |
| Inspect IPC address and clean up rules | "Check `wake status` for the active `ipc_addr`, and prune completed one-shot rules." |

---

## Three Platform-Agnostic Ingestion Modes

`waking-agents` stays 100% backward compatible with existing `v1` and `v2.0.0` `rules.json` files (omitted `source` defaults to `fs`) while routing three platform-agnostic paths into a unified `EventBus`:

| Mode | Best For | Transport & Process Model | Security & Routing Boundary |
|---|---|---|---|
| **1. Local Filesystem (`fs`)** | Directories, build outputs, single config files | Built-in `fsnotify` (parent-dir watch for single files; dynamic subtree attach for `--recursive`) | `1s` default debounce, temp/system ignore list |
| **2. Loopback IPC & Pipe (`wake emit` / `--stdin`)** | Local scripts, CI steps, `gh` / `gcloud` / Python pipes | Single push or line-by-line NDJSON stream (`--stdin`, 2 MiB line cap, resilient per-line error reporting) to `POST /v1/emit` | Loopback `127.0.0.1` only, `0600` 32-byte `daemon.token` + `daemon.addr` |
| **3. Loopback Webhook Gateway** | Local relays, Cloud Run, or reverse proxies forwarding webhooks | Shared IPC HTTP server (or `--webhook-addr`) exposing `POST /v1/webhooks/{rule_id}` | Fail-closed per-rule Bearer + HMAC-SHA256 (`X-Hub-Signature-256`), never accepts `daemon.token`, supports `X-Event-Type` |

See [docs/producers.en.md](docs/producers.en.md) ([繁體中文](docs/producers.md)) for the minimal `EventEnvelope` schema and runnable `gcloud`, `gh`, Python NDJSON, and HMAC webhook examples.

---

## How It Works

Real-world event pipelines fail in predictable ways: editors fire bursts on atomic saves, Windows `agentapi.bat` mangles multi-line prompts via `cmd.exe`, unauthenticated local HTTP endpoints invite spoofing, duplicate bursts wake sessions repeatedly, and oversized payloads blow up LLM context windows.

`waking-agents` solves these inside a single lean Go binary with zero third-party platform clients:

![waking-agents Pure Unix Event Wakeup Router Architecture](docs/diagrams/architecture-en.png)

> Diagram compiled from declarative YAML using the `actflow` Go UML renderer ([Vector SVG](docs/diagrams/architecture-en.svg) · [YAML Spec](docs/diagrams/architecture-en.yaml)).

### Key Engineering Safeguards

- **100% Backward Compatibility with Existing `rules.json`**: Existing v1 and v2.0.0 rules load without migration. Missing `source` defaults to `fs`, preserving `1s` debounce, non-dropping `3s` cooldown deferral, atomic-save single-file watching, safe Windows `.bat` unwrapping to `language_server.exe`, and the `agentapi --as-user`/`--title` mutual-exclusion contract.
- **Generic `--on`, `--filter`, and Per-Rule Sliding `dedupe_key`**: `--on` supports exact event types and suffix wildcards (`order.*`); `--filter key=val` applies generic AND logic across top-level fields, `meta.*`/`payload.*` dot paths, and JSON arrays; `DedupeCache` isolates keys per `(rule_id, dedupe_key)` (`60s` default window, bounded to 10,000 entries).
- **Broadcast vs Single-Rule Isolation & Once Rollback**: `wake emit` / `--stdin` broadcasts via `EventBus.Ingest`, whereas `/v1/webhooks/{rule_id}` dispatches via `EventBus.IngestRule` strictly to the owning rule. If a `--once` dispatch fails, `inFlightOnce` rolls back with a `10s` retry cooldown.
- **Credential Isolation & Fail-Closed Loopback**: `--webhook-token-env` and `--webhook-hmac-env` store environment variable **names only** (rejecting known token prefixes such as `ghp_`, `github_pat_`, `sk-`, `xoxb-`, whitespace, or `=`). Neither `rules.json`, `events.jsonl`, nor `daemon.json` ever persists plaintext secrets. Both IPC and Webhook listeners default to `127.0.0.1` and fail closed (`403`/`503`) if configured env vars are empty at runtime. Because the persistent Sidecar runs independently of your interactive shell, inject webhook secret env vars via `sidecar.json`'s `env` block (and restart the Sidecar) or OS-level user/system environment variables.
- **UTF-8 Rune Safety & Zero Bloat Core**: `{{event.*}}` placeholders and total rendered prompts are truncated safely on UTF-8 rune boundaries (title/meta 256, summary 1,000, payload 2,000, total prompt 8,000 runes). `src/go.mod` depends solely on `github.com/fsnotify/fsnotify` and `golang.org/x/sys`.

---

## Evidence-Driven Evolution & Benchmarks

`waking-agents` evolved from `v0.1.0` (filesystem prototype) through `v1.0.0` / `v1.0.1` (sidecar installer, flag reordering, 5 MB rotation, `wake prune`, `agentapi` flag fix) and `v2.0.0` (event bus, Issue `#13`) to the **`v3.0.0` Unix core simplification** (removing bundled platform connectors and process supervision while adding resilient `wake emit --stdin` NDJSON piping with BOM stripping and Sidecar restart self-healing, generic `X-Event-Type` webhook headers with business-field preservation, and strict identifier validation). See [CHANGELOG.md](CHANGELOG.md) and [evals/eval-record.json](evals/eval-record.json) for full history and migration notes.

### Race-Tested Suite & Statement Coverage (`go test -race -cover`)

All tests run hermetically using `t.TempDir()` and local Mock HTTP servers with zero reliance on live external accounts:

| Module | Scope | `-race` Status | Statement Coverage |
|---|---|---|---|
| `src/` (single `wake` binary) | 40 top-level tests (v1/v2 compat, EventBus, IPC + `--stdin` BOM/self-healing streaming, fail-closed Webhooks & input validation, concurrency) | PASS | **81.7%** |

### Micro-Benchmarks & Binary Footprint

Measured on Intel Core i7-14700F (Windows amd64, Go 1.24). Reproduce via `cd src && go test -run=NONE -bench=Benchmark -benchmem -count=3 .`:

| Benchmark / Artifact | Workload | Measured Result | Memory / Notes |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | Multi-glob + 9 default ignore patterns | **2.64 us/op** (avg) | `144 B/op` (7 allocs) |
| `BenchmarkRenderPrompt` | 20 file changes + 6 template placeholder expansions | **2.01 us/op** (avg) | `6,192 B/op` (29 allocs) |
| `BenchmarkStoreLoadRules100` | Read and unmarshal `rules.json` with 100 rules | **0.87 ms/op** (avg) | `382 KB/op` (3,524 allocs) |
| `wake` (`-ldflags "-s -w"`) | Single cross-platform binary (Windows / Linux / macOS arm64 / macOS amd64) | **7.06 / 6.77 / 6.53 / 6.95 MB** | Only `fsnotify` + `x/sys` dependencies |

---

## CLI Quick Reference

All subcommands accept flags before or after positional arguments:

```bash
# Primary path under .agents-hub (fallback to ~/.claude or ~/.gemini/config if needed)
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"   # wake.exe on Windows
# In PowerShell, prefix variable invocation with `&`: & $WAKE status

# 1. Version, Sidecar manifest setup, and health/address check
$WAKE --version
$WAKE install-sidecar                          # writes sidecar.json; never touches config.json
$WAKE status

# 2. Local filesystem rule (fs, defaults: --once=true, --as-user=true, --debounce 1s)
$WAKE add --name "New Paper PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "New PDF arrived. Please summarize:\n{{events}}"

# 3. Non-fs rule + single or NDJSON piped pushes via wake emit
$WAKE add --source app --on "order.*" --repeat --cooldown 10s \
  --prompt "Order update: [{{event.type}}] {{event.title}} | {{event.payload}}"

echo '{"step":"eval","passed":true}' | $WAKE emit --source custom --type build.done \
  --title "Pipeline completed" --dedupe-key "eval-42" --payload-file -

# Stream NDJSON envelopes (omitted source/event_type inherit CLI defaults)
my-producer --ndjson | $WAKE emit --stdin --source app --type order.updated

# 4. Loopback Webhook Gateway (per-rule Bearer + HMAC-SHA256, fail-closed)
$WAKE add --source app --on "order.created" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "Webhook received ({{event.type}}): {{event.title}}"

# 5. Escape hatch and housekeeping
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
$WAKE list --all
$WAKE logs --tail 20
$WAKE prune --dry-run
```

See [SKILL.md](SKILL.md) for `{{event.*}}` template variables and agent instructions, and [docs/producers.en.md](docs/producers.en.md) for external producer pipe examples.

---

## FAQ

**Q: Does `wake install-sidecar` modify `~/.gemini/config/config.json`?**
Never. `install-sidecar` and `uninstall-sidecar` only manage `~/.gemini/config/sidecars/agent-wakeup/sidecar.json` and never create or touch `config.json`. Enabling `Agent Wakeup` is always done explicitly by the user in Antigravity Automations Dashboard.

**Q: Do I need to migrate my `v1` or `v2.0.0` `rules.json`?**
No. Existing rules load without modification; omitted `source` resolves to `fs`, and removed v2.0.0 connector fields are cleanly ignored.

**Q: Why aren't GitHub / GCS / Discord clients built into `wake`?**
In true Unix fashion, existing tools like `gh`, `gcloud`, or your own service already know how to authenticate and talk to external APIs. Keeping `wake` as a pure local event router avoids OAuth refresh headaches, credential lifecycle bloat, and extra binaries.

**Q: How is this different from `/automation` or `/schedule`?**
`/automation` and `/schedule` are time-driven (cron). `waking-agents` is event-driven (reacting to filesystem changes, `wake emit` / `--stdin` pipes, or loopback webhooks).

---

## Project Layout

```text
waking-agents/
├── README.md                  Traditional Chinese guide
├── README.en.md               English guide (this file)
├── CHANGELOG.md               Full evolution history (v0.1.0 -> present)
├── LICENSE                    MIT License
├── SKILL.md                   Agent skill spec & security boundaries
├── sidecar.example.json       Sample Antigravity Sidecar manifest
├── .github/workflows/         CI (Ubuntu + Windows -race) & 4-target Release pipeline
├── docs/
│   ├── producers.md           External Producers & Unix Pipe Guide (zh-TW)
│   ├── producers.en.md        External Producers & Unix Pipe Guide (en)
│   └── diagrams/              Bilingual UML diagrams compiled via actflow (YAML / SVG / 2x PNG)
├── src/                       Go 1.24 single core (depends only on fsnotify + golang.org/x/sys)
│   ├── main.go                CLI subcommands, flag reordering, emit / --stdin / status / prune
│   ├── event.go               EventEnvelope, EventBus (Ingest vs IngestRule), sliding dedupe
│   ├── ipc.go                 127.0.0.1 protected loopback IPC (0600 daemon.token / daemon.addr)
│   ├── webhook.go             Loopback Webhook Gateway (Bearer + HMAC-SHA256 fail-closed)
│   ├── watcher.go             fsnotify engine, hot-reload daemon & lifecycle management
│   ├── store.go               Decoupled rules.lock/events.lock, 0600 atomic writes, 5 MB rotation
│   ├── matcher.go             Generic --on / --filter matching & UTF-8 rune-safe templates
│   ├── dispatcher.go          agentapi invocation & Windows .bat safe unwrapping
│   ├── sidecar.go             install-sidecar / uninstall-sidecar manifest management
│   ├── pid_{windows,other}.go Cross-platform PID liveness checks
│   ├── *_test.go              40 top-level tests (-race 81.7% coverage) & 3 Go benchmarks
│   └── go.mod
└── evals/                     Eval scenarios (evals.json) & Fresh Eval evidence (eval-record.json)
```

---

## Installation & Upgrading

### Option 1: Prebuilt 4-Platform Binary from GitHub Releases (No Go Required)

Available for **Windows (`amd64`)**, **macOS (`arm64` / `amd64`)**, and **Linux (`amd64`)**:

1. Clone into your agent skills directory (e.g., `~/.agents-hub/skills/waking-agents`, `~/.claude/skills/waking-agents`, or `~/.gemini/config/skills/waking-agents`):
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
   ```
2. Download `wake` from [GitHub Releases](https://github.com/AcaiHi/waking-agents/releases) into `<skill-dir>/bin/wake` (`wake.exe` on Windows).
3. Register the Sidecar manifest and enable **`Agent Wakeup`** once in Antigravity Automations Dashboard:
   ```bash
   ~/.agents-hub/skills/waking-agents/bin/wake install-sidecar
   ```

### Option 2: Build from Source (Go 1.24+)

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
cd ~/.agents-hub/skills/waking-agents/src
go build -ldflags "-s -w -X main.version=dev" -o ../bin/wake .   # wake.exe on Windows

# Register Sidecar manifest (does not touch config.json)
../bin/wake install-sidecar
```

### Upgrading a Running Windows Sidecar (v1.x / v2.0.0 -> v3.0.0)

Windows locks running `.exe` binaries. With `sidecar.json` set to `restart_policy: always`, stop the running process before overwriting `bin\wake.exe` (your existing `rules.json` remains untouched and intact):

```powershell
Stop-Process -Name wake
# Copy/build the new bin\wake.exe (Sidecar automatically restarts it)
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" --version
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" status
```
