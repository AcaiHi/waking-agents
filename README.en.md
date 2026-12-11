# waking-agents: Event-Driven Filesystem Wakeup for AI Agents

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[繁體中文](README.md) | **English**

When collaborating with AI agents, you often wait on external outputs: a training job writing metrics, a build producing artifacts, or a new PDF landing in a folder. You want the agent itself to register a trigger so that **the moment the file changes, the target session wakes up and picks up right where it left off**.

A one-off background shell watcher dies on restart and cannot wake another session or launch a fresh conversation. Meanwhile, built-in `/automation` schedules only handle cron timers, not filesystem events.

`waking-agents` closes that gap with a **single Go CLI (`wake`)**, a **persistent Antigravity Sidecar (`Agent Wakeup`)**, and an **Agent Skill**. Enable the Sidecar once in Antigravity Automations Dashboard, and any agent in any session can self-register, list, disable, or prune filesystem watch rules with sub-second hot reload. For short-lived tasks that do not need a daemon, `wake wait` provides a zero-service escape hatch.

**Contents**: [What It Can Do](#what-it-can-do) · [How It Works](#how-it-works) · [Evidence-Driven Evolution & Benchmarks](#evidence-driven-evolution--benchmarks) · [CLI Quick Reference](#cli-quick-reference) · [FAQ](#faq) · [Project Layout](#project-layout) · [Installation](#installation) · [Changelog](CHANGELOG.md)

---

## What It Can Do

| Goal | Ask your agent naturally |
|---|---|
| Wake the current session on new files | "Watch `./downloads/papers` and wake this session to summarize whenever a new PDF arrives." |
| Cross-session handoff reminder | "Monitor `./experiments/outputs` and notify session `<id>` when new metrics land." |
| Launch a fresh conversation per report | "Whenever `summary_*.json` appears under `./reports`, open a new conversation to triage failures." |
| Watch a single config or status file | "Watch `./status.json` and notify me as soon as it gets updated." |
| Continuous monitoring without spam | "Recursively watch `./build/artifacts` and notify at most once every 30 seconds." |
| Lightweight wait without Sidecar | "Wait in the background for a `.csv` under `./outputs` with a 30-minute timeout." |
| Audit and clean up old triggers | "List all watch rules, show recent dispatch logs, and prune completed one-shot rules." |

---

## How It Works

Real-world filesystem watching is full of subtle pitfalls: editors fire bursts of events during atomic saves, browsers drop `.crdownload`/`.part` noise, single-file inode watches break on rename-overwrites, and on Windows invoking `agentapi.bat` through `cmd.exe` mangles multi-line prompts and special characters.

`waking-agents` solves these deterministically inside a **~3.13 MB static Go binary (`wake`)** paired with a single persistent `Agent Wakeup` Sidecar:

![waking-agents Event-Driven Wakeup Workflow](docs/diagrams/architecture-en.png)

> Diagram compiled from declarative YAML using the `actflow` Go UML renderer ([Vector SVG](docs/diagrams/architecture-en.svg) · [YAML Spec](docs/diagrams/architecture-en.yaml)).

### Key Engineering Safeguards

- **Single Persistent Sidecar + Hot Reload**: Rules live in `~/.gemini/antigravity/waking-agents/rules.json` (protected by `rules.lock` and atomic file swaps). The Sidecar hot-reloads changes every 500 ms and automatically restores all `ACTIVE` rules across IDE or OS restarts.
- **One-Shot by Default + Non-Dropping Cooldown**: Rules default to `--once=true` (auto-disabling after one successful wakeup so forgotten triggers never burn quota). Repeat rules (`--repeat`) coalesce bursts with debounce and hold events arriving during cooldown until the window elapses instead of dropping them.
- **Atomic-Save Single-File Watch + Dynamic Recursive Subtrees**: Watching a single file monitors its parent directory and matches by filename; recursive watches automatically attach newly created subdirectories and sweep files created in the mkdir-to-watch window.
- **Safe Windows `.bat` Unwrapping**: Unwraps `agentapi.bat` to call `language_server.exe` directly so multi-line prompts survive intact, and logs an explicit `warn:` if unwrapping ever fails instead of silently degrading.
- **Decoupled Event Lock & 5 MB Auto-Rotation**: `events.jsonl` uses a separate `events.lock` so logging never blocks rule updates, atomically rotates at 5 MB keeping the latest 1,000 valid JSONL records, and pairs with `wake prune` for completed one-shot rule cleanup.

---

## Evidence-Driven Evolution & Benchmarks

After shipping the initial `v0.1.0` core, we audited real-world friction points and delivered `v1.0.0` through four focused GitHub Issues and PRs (#1–#7), each gated by Red -> Green regression tests and cross-platform CI (Ubuntu + Windows + 4-target builds). See [CHANGELOG.md](CHANGELOG.md) for the complete history.

Isolated Baseline (`v0.1.0`) vs. Candidate (`v1.0.0`) evaluation results ([evals/eval-record.json](evals/eval-record.json)):

| Metric | v0.1.0 (Baseline) | v1.0.0 (Candidate) | Improvement |
|---|---|---|---|
| Sidecar setup & version inspection | `install-sidecar` and `--version` exited 1 (`unknown subcommand`); stale `// indirect` in `go.mod` | `wake install-sidecar` writes valid `sidecar.json` via `os.Executable()` without touching `config.json`; `--version` exits 0 | Zero-config onboarding with intact security boundary |
| Flags placed after positional args | `disable/remove r-1 --home <dir>` silently ignored `--home` and exited 1 (`rule not found`) | All subcommands reorder flags cleanly (including `--` and bool flags); 3/3 commands exit 0 | Eliminated CLI trap contradicting `--help` |
| Long-running state & log hygiene | Shared `rules.lock`, unbounded `events.jsonl`, no `prune` command | Independent `events.lock`, atomic 5 MB rotation (latest 1,000 rows), `wake prune` preserves all `ACTIVE` rules | Eliminated lock contention and unbounded growth |
| Automated tests & coverage (`-race`) | 5 tests, 44.2% statement coverage, 0 benchmarks | 12 test suites passing, **79.4%** coverage, 3 Go benchmarks | **+35.2%** coverage across Ubuntu + Windows CI |

### Micro-Benchmarks

Measured on Intel Core i7-14700F (Windows amd64, Go 1.24). Reproduce via `cd src && go test -run='^$' -bench=. -benchmem .`:

| Benchmark | Workload | Latency | Memory |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | Multi-glob (`*.pdf`, `report_*.json`, `metrics_*.csv`) + 9 default ignore patterns | **2.86 us/op** | 144 B/op (7 allocs) |
| `BenchmarkRenderPrompt` | 20 file changes + 6 template placeholder expansions | **2.01 us/op** | 6,192 B/op (29 allocs) |
| `BenchmarkStoreLoadRules100` | Read and unmarshal `rules.json` containing 100 persistent rules | **0.61 ms/op** | 377 KB/op |
| Stripped binary size (`-ldflags "-s -w"`) | Single static Windows amd64 executable | **3.13 MB** | — |

---

## CLI Quick Reference

All subcommands accept flags either before or after positional arguments:

```bash
# Primary path under .agents-hub (fallback to ~/.claude or ~/.gemini/config if not using .agents-hub)
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"   # wake.exe on Windows
# In PowerShell, prefix variable invocation with `&`: & $WAKE status

# 1. Version, Sidecar manifest setup, and health check
$WAKE --version
$WAKE install-sidecar                          # writes sidecar.json; never touches config.json
$WAKE status

# 2. Register a persistent one-shot rule (defaults: --once=true, --as-user=true, --debounce 1s)
$WAKE add \
  --name "New Paper PDF" \
  --path "./downloads/papers" \
  --glob "*.pdf" \
  --session "<conversation-id>" \
  --prompt "New PDF arrived. Please summarize:\n{{events}}"

# 3. Recursive repeat watch with cooldown, or launch a fresh conversation
$WAKE add --path "./experiments/outputs" --recursive --repeat --cooldown 30s --session "<id>" --prompt "Check new outputs."
$WAKE add --path "./reports" --glob "summary_*.json" --new-conversation --model flash --prompt "Summarize this report."

# 4. Escape hatch: one-shot blocking wait without Sidecar (exit code 2 on timeout)
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m

# 5. Inspect, manage, and prune (flags work before or after <rule-id>)
$WAKE list --all
$WAKE logs --tail 20
$WAKE disable <rule-id> --home ./custom-state
$WAKE enable <rule-id> --home ./custom-state
$WAKE remove <rule-id> --home ./custom-state
$WAKE prune --dry-run
$WAKE prune --days 7
```

See [SKILL.md](SKILL.md) for prompt template variables (`{{path}}`, `{{events}}`, `{{count}}`, `{{time}}`, `{{rule_id}}`, `{{rule_name}}`) and full agent guidance.

---

## FAQ

**Q: Does `wake install-sidecar` modify `~/.gemini/config/config.json`?**
Never. That security invariant is enforced in code and covered by automated tests. `install-sidecar` and `uninstall-sidecar` only manage `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`; users explicitly enable `Agent Wakeup` once in Antigravity Automations Dashboard.

**Q: How is this different from `/automation` or `/schedule`?**
`/automation` and `/schedule` are time-driven (cron). `waking-agents` is filesystem event-driven (reacting immediately to file creation, modification, or rename).

**Q: Can a forgotten watch rule spam my session and burn quota?**
Rules default to `--once=true` and auto-disable immediately after the first successful dispatch. Repeat rules enforce debounce (`1s` default), cooldown (`3s` default), and built-in temp-file ignore filters (`*.tmp`, `~*`, `.git`, `*.crdownload`, etc.).

---

## Project Layout

```text
waking-agents/
├── README.md              Traditional Chinese guide
├── README.en.md           English guide (this file)
├── CHANGELOG.md           Full evolution history (v0.1.0 -> v1.0.1)
├── LICENSE                MIT License
├── SKILL.md               Agent skill definition & cross-platform path guide
├── sidecar.example.json   Sample Antigravity Sidecar manifest
├── .github/workflows/     CI (Ubuntu + Windows + 4-target build) & automated Releases
├── docs/diagrams/         Bilingual UML diagrams compiled via actflow (YAML / SVG / 2x PNG)
├── src/                   Go 1.24 core, regression tests & micro-benchmarks
│   ├── main.go            CLI subcommands, flag reordering, and wake prune
│   ├── sidecar.go         install-sidecar / uninstall-sidecar manifest management
│   ├── watcher.go         fsnotify rule watchers, debounce/cooldown, and hot-reload daemon
│   ├── store.go           Decoupled rules.lock/events.lock, atomic writes & 5 MB log rotation
│   ├── matcher.go         Event filtering, glob/ignore matching & prompt template expansion
│   ├── dispatcher.go      agentapi invocation & Windows .bat safe unwrapping
│   ├── pid_windows.go     Windows PID liveness check
│   ├── pid_other.go       Unix PID liveness check
│   ├── *_test.go          Unit, regression, stress tests (79.4% coverage) & Go benchmarks
│   └── go.mod
└── evals/                 Eval scenarios (evals.json) & Baseline vs. Candidate evidence (eval-record.json)
```

---

## Installation

### Option 1: Prebuilt Binary from GitHub Releases (No Go Required)

1. Clone into your agent skills directory (e.g., `~/.agents-hub/skills/waking-agents`, `~/.claude/skills/waking-agents`, or `~/.gemini/config/skills/waking-agents`):
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
   ```
2. Download the binary for your OS/arch from [GitHub Releases](https://github.com/AcaiHi/waking-agents/releases) and place it at `<skill-dir>/bin/wake` (`wake.exe` on Windows).
3. Register the Sidecar manifest and enable **`Agent Wakeup`** once in Antigravity Automations Dashboard:
   ```bash
   ~/.agents-hub/skills/waking-agents/bin/wake install-sidecar
   ```

### Option 2: Build from Source (Go 1.24+)

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
cd ~/.agents-hub/skills/waking-agents/src
go build -ldflags "-s -w -X main.version=v1.0.1" -o ../bin/wake .   # append .exe on Windows

# Register Sidecar manifest (does not touch config.json)
../bin/wake install-sidecar

# Optional: run full test suite with race detector and benchmarks
go test -race -cover -v ./...
go test -run='^$' -bench=. -benchmem .
```
