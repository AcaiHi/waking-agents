# AGENTS.md — waking-agents

## Mission & Scope
- Single responsibility: route local filesystem, NDJSON pipe, and loopback webhook events to wake agents via `wake`.
- Core deliverables: `wake` Go CLI and `Agent Wakeup` sidecar (`src/`), `SKILL.md`, `docs/`, bilingual READMEs, and `actflow` diagrams.
- Source of truth: modify event/dedupe/webhook/IPC routing in `src/` and wakeup rules in `SKILL.md`; keep `evals/eval-record.json` current.

## Non-Goals (Out of Scope)
- Do not manage cron time schedules, non-interactive CLI calls (use `calling-agents`), or tool hooks (`hooks.json`).
- Do not embed external platform OAuth/polling clients (GitHub, GCS, Discord) into `wake`; consume external streams via `wake emit` or webhooks.
- Move producer integration recipes to `docs/` instead of bloating `SKILL.md`.

## Engineering & Hygiene Red Lines
- Run `go vet ./...` and `go test -race -count=1 ./...` in `src/` before pushing.
- Run `skill-lint check . --profile oss-skill --git-log --strict` (zero Emoji, zero PII, zero `Co-Authored-By`).
- Never push binaries, live `rules.json`, or machine-local paths; keep `SKILL.md` concise and `PATH`-based.
