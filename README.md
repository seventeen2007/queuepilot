# QueuePilot

**A durable local task queue with SQLite, idempotent enqueue, bounded retries, lease recovery and audit history.**

Original independent Fin Studio software portfolio project, developed with AI assistance and tested exclusively with synthetic inputs. This is not a client deployment or a hosted service. Python 3.10+; no packages or accounts required.

## Quick start

```sh
python -m queuepilot --db demo.sqlite3 init
python -m queuepilot --db demo.sqlite3 enqueue sum '{"numbers":[12,8,10]}' --key sales-sample
python -m queuepilot --db demo.sqlite3 enqueue wordcount '{"text":"example task"}' --priority 3
python -m queuepilot --db demo.sqlite3 work --worker worker-1
python -m queuepilot --db demo.sqlite3 status
python -m queuepilot --db demo.sqlite3 report
python -m queuepilot --db demo.sqlite3 list --state succeeded
python -m queuepilot --db demo.sqlite3 show TASK_ID
```

The CLI emits JSON, returns code 0 on success, and code 2 for invalid arguments, conflicts or database errors. Always pass `--db` before the subcommand. Use a local directory that you control; SQLite creates its database and optional WAL/SHM files there.

## Architecture / semantics

```
      enqueue (unique optional key)
                 |
                 v
              pending <---------- retry due / explicit dead requeue
                 |                         ^
                 | atomic claim            | transient error / lease expired
                 v                         |
              running ---------------------+
                 | \
       fenced    |  \ attempts exhausted
       complete  v   v
             succeeded   dead
```

- SQLite WAL mode, `synchronous=FULL`, foreign keys, busy timeout and transactional writes. `BEGIN IMMEDIATE` serializes competing writes; independent processes can claim safely from the same local database.
- A claim selects a ready pending task by descending priority, ascending availability and creation time, then ID. It increments the attempt counter and assigns a random token and time-limited lease. The worker receives the token internally, while `list` and `show` omit it.
- Completion and failure use the current unexpired token. Expired/stale workers cannot acknowledge a task after its lease has changed. `recover` and subsequent `claim` calls move expired tasks back to pending with backoff, or dead if attempts are exhausted.
- Backoff is `min(300, 2^(attempt−1))` seconds, no jitter; attempts count claims, including expired ones. Retry exhaustion enters a dead state. `requeue` only accepts dead tasks, resets the attempt counter and preserves audit history and the original idempotency key.
- Optional idempotency keys are unique for the lifetime of a database. Reusing a key with identical job kind, canonical payload, max attempts and priority returns the original ID; conflicting reuse fails. Initial delay is used only for the first enqueue and is not part of the key compatibility check, so retrying a submitted request does not reschedule it.
- Task mutations and event insertions share one transaction. Reports include current state counts and cumulative event counts; event history is per task. `status` is a single query; `report` uses a transactional snapshot.

## Commands

| Command | Purpose |
|---|---|
| `init` | Initialize/open database |
| `enqueue KIND JSON [--key KEY] [--priority N] [--delay SEC] [--max-attempts N]` | Schedule a local whitelisted job |
| `work [--worker NAME] [--lease SEC] [--limit N] [--wait SEC]` | Process currently ready tasks, optionally poll for short bounded idle time |
| `list [--state STATE] [--limit N]` | View latest tasks |
| `show ID` | View payload, result, state and history |
| `status` | Count pending/running/succeeded/dead |
| `report` | Counts plus event summary |
| `recover` | Recover expired leases without executing jobs |
| `requeue ID` | Requeue a dead task only |

`--wait` limits idle time (0–60 seconds), not total runtime; each processed task resets the idle timer. `--limit` is 1–1000, `--lease` 0.1–3600 seconds, `--max-attempts` 1–20, `--priority` −100 to 100, `--delay` 0–86400 seconds. Payload JSON is at most 64 KiB in canonical UTF-8 form; results at most 256 KiB. A worker that loses a lease reports `lease_lost` without claiming success. Worker count is local and not managed by a scheduler.

### Built-in jobs (no arbitrary code execution)

| Kind | Expected payload | Result |
|---|---|---|
| `sum` | `{"numbers":[1,2,3]}` | `{"count":3,"total":6.0}` |
| `uppercase` | `{"text":"hello"}` | `{"text":"HELLO"}` |
| `sha256` | `{"text":"abc"}` | SHA-256 hex digest |
| `wordcount` | `{"text":"hello world"}` | Character and whitespace-delimited word counts |

Number inputs are finite, absolute value ≤1e12, at most 1,000 items; booleans are not numbers. Text jobs perform no network calls, file reads, shell commands or external effects.

## Verify

```sh
python -m unittest discover -s tests -v
python demo/run_demo.py
```

The demo invokes the actual CLI in an isolated temporary database and checks four jobs, idempotency and report output. Tests include invalid inputs, transactional claims, concurrent workers, idempotent concurrent enqueues, retry and dead-letter transitions, lease expiry and stale-token fencing, persistence across close/reopen, and CLI behavior. The tests use controlled clocks for precise lease and retry boundaries; concurrency tests use independent SQLite connections.

## Limits and operational cautions

This is a local queue demonstration, not a production distributed scheduler. Execution is **at least once**: if a worker crashes after computing a result but before recording it, another worker may execute the job. Built-ins are deterministic and side-effect-free, so this is safe here. Do not add external side effects without an idempotency strategy. There is no automatic heartbeat, remote access, authentication, secret vault, cron, distributed locking beyond SQLite, or arbitrary task execution. Choose leases longer than bounded task runtime; recovery depends on a reasonably stable system clock. Keep the database on local storage, not shared network filesystems. Database contents are plaintext; do not use private information in payloads. No background process is launched automatically. Retain or back up databases that matter and use SQLite-aware backup tooling; simply copying a live WAL-enabled database may omit uncheckpointed changes. Deleting database files is not part of this CLI. No claim of hardware crash durability beyond SQLite/filesystem guarantees.
