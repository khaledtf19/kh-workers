<div align="center">

# kh-workers

**A fast, crash-safe, PostgreSQL-backed background job queue in Rust.**

No Redis. No external broker. Single-statement `SKIP LOCKED` batching, `LISTEN`/`NOTIFY` wakeups, and lease-based recovery.

[![CI](https://github.com/khaledtf19/kh-workers/actions/workflows/ci.yml/badge.svg)](https://github.com/khaledtf19/kh-workers/actions/workflows/ci.yml)
![Rust 1.85+](https://img.shields.io/badge/rust-1.85%2B%20%282024%29-orange?logo=rust)
![PostgreSQL 19](https://img.shields.io/badge/PostgreSQL-19-4169E1?logo=postgresql&logoColor=white)
![forbid(unsafe_code)](https://img.shields.io/badge/unsafe-forbidden-brightgreen)

[Features](#features) · [Architecture](#architecture) · [Workspace Layout](#workspace-layout) · [Quick Start](#quick-start) · [Library Usage](#library-usage) · [CLI Reference](#cli-reference) · [Benchmarking](#benchmarking)

</div>

---

## Features

- **PostgreSQL-only architecture** — Zero external brokers. Postgres handles durable storage, concurrent job locking (`FOR UPDATE SKIP LOCKED`), and push wakeups (`LISTEN`/`NOTIFY` on `kh_jobs_ready` with automatic reconnect and a polling fallback). Targets PostgreSQL 19 for improved `NOTIFY` behavior.
- **Batched hot path** — Each worker slot claims up to `WORKER_BATCH_SIZE` due jobs in a single CTE `UPDATE ... RETURNING` statement and buffers completions to flush in bulk via `complete_many`, paying roughly two commits per batch instead of two per job.
- **Owner-scoped leases & heartbeats** — Every mutation guards on `status = 'running' AND worker_id = $worker`. In-flight batches renew their leases together via `heartbeat_many` at the tightest cadence in the batch (`clamp(timeout / 3, 1s, 30s)`); if a lease is lost, execution is abandoned cleanly.
- **Self-healing & panic-proof** — A background reaper sweeps running jobs whose heartbeat is older than `STALE_AFTER_SECS`, requeuing them or marking them `failed` once `attempts >= max_attempts`. Handler panics are caught with `catch_unwind` so a single crashing job never takes down a worker slot.
- **Exponential backoff with jitter** — Handlers return `HandlerError::Retryable` (rescheduled at `min(base * 2^(attempt - 1), max)` with configurable random jitter, capped at `max`) or `HandlerError::Fatal` (fails immediately). Unknown job kinds are marked `failed` right away.
- **Graceful shutdown** — On `SIGINT` or `SIGTERM`, slots stop claiming immediately, refund unstarted jobs in the current batch back to `pending` (decrementing `attempts`) via `release_many`, and wait up to `SHUTDOWN_GRACE_SECS` for active handlers to finish before aborting.

## Architecture

### System Overview

```mermaid
flowchart LR
    Producer["Producer (PgJobs::enqueue / kh-worker enqueue)"] -->|"INSERT + NOTIFY kh_jobs_ready"| DB[("PostgreSQL jobs table")]
    DB -->|"LISTEN kh_jobs_ready"| Listener["JobListener"]
    Listener -->|"tokio::sync::Notify"| Slots

    subgraph Worker["Worker Runtime"]
        Listener
        Slots["N Concurrent Slots"]
        Registry["Handler Registry"]
        Reaper["Background Reaper"]
    end

    Slots -->|"1. CTE claim SKIP LOCKED"| DB
    Slots -->|"2. Dispatch by kind"| Registry
    Slots -->|"3. heartbeat_many / complete_many"| DB
    Slots -->|"4. retry / fail / release_many"| DB
    Reaper -->|"Periodic reap of stale leases"| DB
```

### Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending : enqueue
    pending --> running : claim via SKIP LOCKED, attempts + 1
    running --> completed : handler Ok, flushed by complete_many
    running --> pending : Retryable error with remaining attempts, backoff applied
    running --> pending : shutdown before start via release_many, attempts - 1
    running --> pending : reaped stale lease with remaining attempts
    running --> failed : Fatal error, panic, unknown kind, or attempts exhausted
    failed --> pending : requeue_failed resets attempts to 0
    completed --> [*]
```

## Workspace Layout

| Crate | Purpose | Notes |
| --- | --- | --- |
| [`kh-core`](crates/kh-core) | Pure domain types (`Job`, `JobId`, `JobStatus`, `NewJob`, `JobContext`, `Handler`, `HandlerError`) | Zero runtime/DB deps; `#![forbid(unsafe_code)]` |
| [`kh-db`](crates/kh-db) | `sqlx` Postgres pool, embedded migrations, `PgJobs` repository, and `JobListener` | `#![forbid(unsafe_code)]` |
| [`kh-queue`](crates/kh-queue) | Tokio `Worker` runtime, `Registry`, `QueueConfig`, `BackoffPolicy`, batching, heartbeats, reaper | `#![forbid(unsafe_code)]` |
| [`kh-worker`](crates/kh-worker) | Worker daemon & admin CLI binary with `.env` config and `SIGINT`/`SIGTERM` handling | Ships built-in `echo` and `sleep` handlers |
| [`kh-bench`](crates/kh-bench) | Dedicated load generator and latency percentile benchmark harness | `#![forbid(unsafe_code)]` |

## Quick Start

1. **Start PostgreSQL 19 and copy the sample environment:**

   > `docker-compose.yml` binds host port `5433` so it won't clash with a local Postgres server on `5432`.

   ```bash
   docker compose up -d
   cp .env.example .env
   ```

2. **Start the worker** (applies embedded migrations automatically on startup):

   ```bash
   cargo run -p kh-worker -- run
   ```

3. **In another terminal, enqueue and inspect jobs:**

   ```bash
   cargo run -p kh-worker -- enqueue echo '{"msg": "hello from kh-workers"}'
   cargo run -p kh-worker -- enqueue sleep '{"ms": 2000}' --delay-secs 5 --timeout-secs 30
   cargo run -p kh-worker -- stats
   cargo run -p kh-worker -- get 1
   ```

## Library Usage

Embed `kh-core`, `kh-db`, and `kh-queue` directly in your own Rust service:

```rust
use async_trait::async_trait;
use chrono::Duration;
use kh_core::{Handler, HandlerError, JobContext, NewJob};
use kh_db::{Db, DbConfig};
use kh_queue::{QueueConfig, Registry, Worker};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

struct SendEmail;

#[async_trait]
impl Handler for SendEmail {
    async fn handle(&self, ctx: &JobContext, payload: Value) -> Result<(), HandlerError> {
        let Some(to) = payload.get("to").and_then(Value::as_str) else {
            return Err(HandlerError::fatal("missing `to` field"));
        };

        tracing::info!(job_id = %ctx.job_id, attempt = ctx.attempt, max = ctx.max_attempts, to, "sending email");

        // Return HandlerError::retryable("...") on transient failures to trigger exponential backoff.
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Db::connect(&DbConfig::new("postgres://kh:kh@localhost:5433/kh_workers")).await?;
    db.migrate().await?;

    // Enqueue a job with custom retry and timeout overrides
    db.jobs()
        .enqueue(
            &NewJob::new("send_email", json!({ "to": "ada@example.com" }))
                .max_attempts(5)
                .timeout(Duration::minutes(2)),
        )
        .await?;

    let registry = Registry::new().with("send_email", SendEmail);
    let worker = Worker::new(db, registry, QueueConfig::default()).with_worker_id("worker-1");

    let shutdown = CancellationToken::new();
    // Cancel `shutdown` from your signal handler when ready to drain and stop.
    worker.run(shutdown).await?;
    Ok(())
}
```

## CLI Reference

`kh-worker` serves as both the worker daemon and an admin CLI.

| Command | Description |
| --- | --- |
| `kh-worker run [--no-migrate]` | Run worker slots, `LISTEN`/`NOTIFY` listener, and stale-job reaper until `SIGINT`/`SIGTERM`. |
| `kh-worker migrate` | Apply pending embedded migrations and exit. |
| `kh-worker enqueue <KIND> [PAYLOAD] [OPTIONS]` | Enqueue a job (`PAYLOAD` defaults to `{}`). Options: `--max-attempts <N>` (default `3`), `--timeout-secs <N>` (default `300`), `--delay-secs <N>` (default `0`). |
| `kh-worker stats` | Print current job counts for `pending`, `running`, `completed`, and `failed`. |
| `kh-worker get <ID>` | Fetch a job by id and pretty-print it as JSON. |
| `kh-worker requeue [--kind <KIND>] [--limit <N>]` | Reset up to `limit` (default `100`) failed jobs back to `pending` with `attempts = 0` and wake workers. |

**Built-in handlers** registered by `kh-worker`:
- `echo` — Logs the JSON payload and completes immediately.
- `sleep` — Sleeps for `payload.ms` (`u64`) milliseconds; missing or non-integer `ms` returns a fatal error.

## Configuration

`kh-worker` loads `.env` (via `dotenvy`) and reads the following environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | *(required)* | PostgreSQL connection string |
| `DATABASE_MAX_CONNECTIONS` | `10` | Maximum connections in the `sqlx` pool |
| `WORKER_CONCURRENCY` | `4` | Number of concurrent worker slots |
| `WORKER_BATCH_SIZE` | `8` | Max jobs claimed and completions flushed per transaction |
| `POLL_INTERVAL_MS` | `5000` | Fallback poll interval when no `NOTIFY` arrives |
| `SHUTDOWN_GRACE_SECS` | `30` | Grace period for in-flight handlers after shutdown signal |
| `REAPER_INTERVAL_SECS` | `30` | How often the reaper checks for stale running jobs |
| `STALE_AFTER_SECS` | `120` | Heartbeat age threshold before a running job is reaped |
| `BACKOFF_BASE_MS` | `5000` | Base retry delay after the first failed attempt |
| `BACKOFF_MAX_MS` | `300000` | Maximum retry delay cap |
| `BACKOFF_JITTER` | `0.2` | Random jitter fraction (`0.0` to `1.0`) applied to retry delays |
| `WORKER_ID` | `worker-<pid>-<rand>` | Optional worker identifier written to `jobs.worker_id` |
| `RUST_LOG` | `info,kh_db=debug,kh_queue=debug` | `tracing` `EnvFilter` directive |

## Benchmarking

`kh-bench` measures end-to-end queue drain throughput and latency percentiles against a **dedicated** Postgres database.

**Safety guards:** `kh-bench` truncates `jobs` before every run, so it refuses to run without `--reset`, requires the target database name to contain `bench`, and caps estimated pool usage (`workers * (concurrency + 4) + 4`) at `90` connections.

```bash
# 1. Create a dedicated benchmark database
docker compose exec postgres createdb -U kh kh_workers_bench

# 2. Run the load test in release mode
cargo run --release -p kh-bench -- \
  --url postgres://kh:kh@localhost:5433/kh_workers_bench \
  --jobs 10000 --workers 2 --concurrency 4 --batch 8 --runs 3 --reset
```

| Flag / Env | Default | Description |
| --- | --- | --- |
| `--url <URL>` | *(required)* | Postgres URL whose database name contains `bench` |
| `--jobs <N>` | `10000` | Jobs seeded per run |
| `--workers <N>` | `1` | Independent in-process `Worker` instances (each with its own pool & listener) |
| `--concurrency <N>` | `4` | Concurrent slots per worker |
| `--batch <N>` | `8` | Claim and completion batch size per slot |
| `--work-us <N>` | `0` | Simulated async sleep per job in microseconds |
| `--runs <N>` | `1` | Number of measured runs |
| `--reset` | `false` | Required confirmation to `TRUNCATE jobs RESTART IDENTITY` before each run |
| `BENCH_LOG` | `warn,sqlx=error` | `tracing` filter override for benchmark output |

Output is emitted as TSV including `seed_ms`, `elapsed_s`, `jobs_per_s`, processing latency percentiles (`p50_proc_ms`, `p95_proc_ms`, `p99_proc_ms`), queue wait percentiles (`p50_wait_ms`, `p95_wait_ms`), `completed`, and `failed`.

## Under the Hood

The schema in [`0001_init.sql`](crates/kh-db/migrations/0001_init.sql) stores all jobs in a single `jobs` table (`BIGINT GENERATED ALWAYS AS IDENTITY`, constrained `status`, `JSONB` payload, `attempts`/`max_attempts`, `run_at`, `claimed_at`, `heartbeat_at`, `completed_at`, `timeout INTERVAL`, `worker_id`, `last_error`, `created_at`) backed by two partial indexes so historical `completed` and `failed` rows stay off the hot paths:

- `idx_jobs_poll` on `(run_at, created_at) WHERE status = 'pending'` — keeps `FOR UPDATE SKIP LOCKED` claims fast.
- `idx_jobs_reaper` on `(heartbeat_at) WHERE status = 'running'` — keeps stale-lease sweeps fast.

## Development

Integration tests in `kh-db` and `kh-queue` use `#[sqlx::test]`, which creates and drops isolated ephemeral databases automatically. Run the same checks as [CI](.github/workflows/ci.yml):

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
DATABASE_URL=postgres://kh:kh@localhost:5433/kh_workers cargo test --locked --workspace
```
