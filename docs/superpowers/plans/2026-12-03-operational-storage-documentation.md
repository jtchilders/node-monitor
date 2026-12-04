# Operational Storage Documentation Implementation Plan

> **For agentic workers:** Execute this documentation-only plan in the isolated worktree. Do not modify collector behavior, database schema, retention, API behavior, or archived artifacts.

**Goal:** Make repository documentation accurately describe the PostgreSQL-backed node-monitor operational data model, including selective historical process samples and sensitive full command arguments.

**Architecture:** Add one durable storage reference under `docs/` and link it from the README. The README remains an entry point; the new reference owns table grains, retention, analytical limits, and sensitive-telemetry handling. Existing M3 smoke documentation is corrected only where it contradicts the deployed full-detail policy.

**Tech Stack:** Markdown, Git, repository documentation checks.

---

### Task 1: Add the operational storage reference

**Files:**
- Create: `docs/data-storage.md`

- [ ] Document PostgreSQL as the current operational source of truth.
- [ ] Define `live_processes`, `process_samples`, `command_lines`, `node_metrics_1m`, `user_usage_5m`, and `node_usage_5m` by grain, retained fields, retention, and intended analysis.
- [ ] State exact historical coverage: notable processes each census; all user processes at minute zero each hour; command-line catalog sightings for every observed user process.
- [ ] State that `process_samples` is not an every-process/every-minute archive.
- [ ] State that command lines may contain full arguments and, together with executable/parent/project context, are sensitive operational telemetry accessible only through authorized ALCF accounts/services.

### Task 2: Link and reconcile existing documentation

**Files:**
- Modify: `README.md`
- Modify: `docs/m3-smoke.md`

- [ ] Replace vague or contradictory history wording with a concise link to `docs/data-storage.md`.
- [ ] Correct `redacted cmdline` claims that conflict with the approved full-detail retention policy; do not claim automatic secret detection or universal redaction.
- [ ] Preserve useful M0 soak/replay documentation; do not document the Polaris Phase 0 archive directory.

### Task 3: Validate documentation consistency

**Files:**
- Verify: `README.md`, `docs/data-storage.md`, `docs/m3-smoke.md`

- [ ] Search all changed documentation for obsolete assertions that diagnostic JSONL is the operational process-history store or that process samples are universally retained each minute.
- [ ] Verify Markdown links and literal table/retention claims against `node_monitor/database/migrations/0003_history.sql`, `node_monitor/pipeline/node_pipeline.py`, and `node_monitor/config.py`.
- [ ] Run the available documentation/build checks; if the isolated environment lacks project dependencies, report that limitation explicitly and at minimum perform a Markdown/link/reference scan.
- [ ] Commit only documentation files with `docs: describe operational process storage`.
