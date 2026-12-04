# Data storage reference

This is the operator-facing reference for what node-monitor stores, at what grain, for how
long, and what questions the data can and cannot answer. Other documents (README, smoke
notes, milestone follow-ups) link here instead of restating it.

## Source of truth

PostgreSQL is the active operational store. The collector writes every record to the
`node_monitor` schema through the owner role (`database.url`); the CLI and web dashboard read
it through the read-only role (`web.database_url`). See the README's Database section for
roles, migration and bootstrap.

Nothing else is the operational store:

- **Spool files** (`<working_dir>/state/spool`) are a transient on-disk buffer used only
  while PostgreSQL is unreachable. They are replayed into PostgreSQL once it answers; they
  are not a history and are not meant to be queried.
- **`soak run` captures** (JSONL files from the M0 soak tooling) and `soak replay
  --write-records` output are diagnostic artifacts. They are not the operational store,
  and the collector does not archive its stream to JSONL.

## Tables at a glance

| Table | Grain (primary key) | Holds | Default retention |
| --- | --- | --- | --- |
| `live_processes` | `(system, node, pid, start_time)` | Latest census only, replaced per node | none (current state) |
| `process_samples` | `(system, node, ts, pid, start_time)` | Selective per-process history | 30 days |
| `command_lines` | `(system, username, cmdline_hash)` | Distinct command-line catalog | 730 days from `last_seen` |
| `node_metrics_1m` | `(system, node, minute)` | Node load, memory, network, GPU, probe health | 730 days |
| `user_usage_5m` | `(system, node, username, interval_start)` | Per-user 5-minute aggregates | 730 days |
| `node_usage_5m` | `(system, node, interval_start)` | Per-node 5-minute aggregates | 730 days |
| `collection_events` | `(id, ts)` | Collector and session events | 180 days |

Retention is configured under `[retention]` (`process_samples_days`, `command_lines_days`,
`node_metrics_days`, `usage_summary_days`, `collection_events_days`); the values above are
the defaults. Partitioned tables drop a whole partition once its upper bound is older than
the cutoff: `process_samples` uses daily partitions, the other partitioned tables use
monthly ones, so up to one extra month of those can remain.

## live_processes

Current state only. Every process in each node's most recent census (system processes
included), replaced in one transaction per node on every census. It carries no history:
once a process disappears from the latest census, its row is gone. Use it for "what is
running right now" (`node-monitor top`, `users`, `idle`, the dashboard overview).

## process_samples

One row per `(system, node, ts, pid, start_time)`, in daily partitions, kept 30 days.
`start_time` makes a recycled pid a different process.

**Selective coverage.** The collector runs a census every `collection.census_interval_sec`
(default 60 s). From each census it stores:

1. every *notable* process: CPU time since the previous census of at least 0.1 s
   (`classification.notable_cpu_seconds_per_min`), resident memory of at least 1 GiB
   (`classification.notable_rss_mb`), category `ai_agent`, or any tag; and
2. at minute zero of each hour, every user process (`hourly = true`), notable or not.

So `process_samples` is not every process in every minute. A quiet, small, untagged user
process appears only in the hourly rows. System processes (uid below
`classification.min_user_uid`) appear only if they are notable.

**Fields.** Each row keeps:

- identity: system, node, `ts`, `pid`, `start_time`, `username`, `uid`;
- program: `comm`, `exe`, `argv0`, the full `cmdline`, and `cmdline_hash`;
- lineage: `ppid`, `parent_comm`, `parent_exe`, `parent_kind`;
- classification: `category`, `activity`, `tags`;
- state and resources: process `state`, `threads`, `cpu_seconds`, `rss_kb`, `gpu_mem_mb`;
- interactivity and dormancy: `interactive`, `under_screen_or_tmux`, `cpu_state`,
  `idle_for_sec`, `idle_for_is_lower_bound`, `idle_bucket`, `owner_presence`;
- `hourly`, which marks rows kept because of the minute-zero rule.

## command_lines

A catalog of distinct command lines, one row per `(system, username, cmdline_hash)`, where
`cmdline_hash` is the SHA-256 of the stored command line. Every census contributes every
distinct process command line it observes, including system processes and user processes too
quiet to qualify for `process_samples`. For user-process analysis, this table is the most
complete record of what users ran.

Each row keeps the `cmdline` text, `exe`, `category`, `activity` and `tags` from the latest
sighting, `first_seen`, `last_seen`, `sample_count` and the `nodes` it was seen on. It does
not record when a command ran beyond those bounds, nor its resource use; join to
`process_samples` through `cmdline_hash` for that, within the 30-day window.

Rows are deleted when `last_seen` is older than 730 days; a command line that keeps being
seen is kept.

## node_metrics_1m, user_usage_5m and node_usage_5m

- `node_metrics_1m`: one row per node per minute with load, memory, swap, socket and
  process counts, CPU percentages, network and Lustre rates, GPU readings, and probe health
  (`sample_count` vs `expected_count`, latency, probe CPU and RSS).
- `user_usage_5m` and `node_usage_5m`: one row per interval of
  `collection.summary_interval_sec` (default 300 s) per user per node, or per node. They hold
  process-count, CPU-seconds, RSS, GPU-memory and thread statistics, the D-state and
  interactive fractions, and breakdowns by category, activity and dormancy, with
  `sample_count`, `expected_count` and `unmeasured_count` to show how complete each interval is.
  Usage summaries cover user processes only; system processes are excluded. They are
  computed from each full census, so unlike `process_samples` they are not affected by the
  notable-process filter.

## collection_events

Collector and session events (for example session starts and losses, spool drops and spool
quarantines), kept 180 days. Use it to explain gaps in the other tables.

## What the data can answer

- Which users, applications, categories, activities or tags were present on which nodes, and
  how much CPU, memory and GPU memory they used, at the sample coverage described above.
- Fleet and per-user trends over two years from the aggregate tables, and node health.
- Which distinct commands a user ran, and when each was first and last seen, over two years.
- Per-process detail (parentage, idle time, dormancy) for notable processes in the last
  30 days, and for all user processes once an hour.

It cannot prove that every process was present in every minute. Absence of a process from
`process_samples` is not evidence it was not running: it may have been below the notable
thresholds, or between hourly rows. Gaps in a node's data can also come from probe or
collector outages; check `collection_events` and the `sample_count`/`expected_count`
columns before drawing conclusions.

## Sensitive data and access

The collector retains complete command arguments except where its best-effort masking rules
replace recognized secret-shaped values. `cmdline`, `argv0`, and the correlated executable,
parent and project-path context (`exe`, `parent_exe`, paths inside arguments, `username`) are
sensitive operational telemetry. They can reveal what a user was working on, file and project
locations, hostnames, and values passed on the command line.

- node-monitor does not detect secrets. The pipeline applies best-effort pattern masking to
  some well-known secret shapes (`pipeline/redact.py`, extendable with
  `redaction.extra_patterns`), but that is not a guarantee: treat every stored command line
  as potentially containing credentials and personal data.
- Limit access to the database, the read-only role, CLI and web output (JSON and CSV carry
  full command lines), exports, and any copies or backups to appropriately authorized ALCF
  accounts and services. Do not distribute them outside that group.
- The web dashboard binds to loopback only; reach it through an SSH tunnel, as the README
  describes.
