//! Load generator for the kh-workers queue.
//!
//! Seeds a dedicated database with `--jobs` pending jobs, starts one or more
//! in-process workers, and measures how quickly the queue drains.
//!
//! This measures queue overhead, not business logic: the default handler does
//! no work. Use `--work-us` to simulate handlers that spend time waiting.

#![forbid(unsafe_code)]

use std::fmt;
use std::process::ExitCode;
use std::time::{Duration as StdDuration, Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use clap::Parser;
use kh_core::{Handler, HandlerError, JobContext};
use kh_db::{Db, DbConfig, JOBS_READY_CHANNEL};
use kh_queue::{QueueConfig, Registry, Worker};
use serde_json::Value;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "kh-bench",
    version,
    about = "Load-test the kh-workers queue against a dedicated database"
)]
struct Args {
    /// Postgres URL. The database name must contain `bench`.
    #[arg(long)]
    url: String,

    /// Number of jobs to seed per run.
    #[arg(long, default_value_t = 10_000)]
    jobs: i64,

    /// Independent workers, each with its own pool and listener.
    #[arg(long, default_value_t = 1)]
    workers: usize,

    /// Job slots per worker.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,

    /// Jobs claimed and completions flushed per transaction per slot.
    #[arg(long, default_value_t = 8)]
    batch: usize,

    /// Simulated work per job, in microseconds.
    #[arg(long, default_value_t = 0)]
    work_us: u64,

    /// Number of measured runs.
    #[arg(long, default_value_t = 1)]
    runs: u32,

    /// Truncate the jobs table before each run. Required.
    #[arg(long)]
    reset: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    init_tracing();

    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    validate(&args)?;

    let control = connect(&args.url, 4).await?;
    control.migrate().await.context("failed to migrate")?;

    println!(
        "run\tjobs\tworkers\tslots\tbatch\tseed_ms\telapsed_s\tjobs_per_s\tp50_proc_ms\tp95_proc_ms\tp99_proc_ms\tp50_wait_ms\tp95_wait_ms\tcompleted\tfailed"
    );

    for run in 1..=args.runs {
        let sample = run_once(&args, &control, run).await?;
        println!("{sample}");
    }

    Ok(())
}

fn validate(args: &Args) -> Result<()> {
    if !args.reset {
        bail!("refusing to run without --reset: this truncates the jobs table");
    }
    if !database_name(&args.url).contains("bench") {
        bail!(
            "refusing to truncate database `{}`: use a dedicated database whose name contains `bench`",
            database_name(&args.url)
        );
    }
    if args.jobs <= 0 {
        bail!("--jobs must be positive");
    }
    if args.workers == 0 {
        bail!("--workers must be at least 1");
    }
    if args.concurrency == 0 {
        bail!("--concurrency must be at least 1");
    }
    if args.batch == 0 {
        bail!("--batch must be at least 1");
    }
    if args.runs == 0 {
        bail!("--runs must be at least 1");
    }

    let connections = args.workers.saturating_mul(args.concurrency + 4) + 4;
    if connections > 90 {
        bail!(
            "configuration wants about {connections} connections; reduce --workers/--concurrency (Postgres max_connections is usually 100)"
        );
    }

    Ok(())
}

fn database_name(url: &str) -> &str {
    let without_query = url.split('?').next().unwrap_or(url);
    without_query.rsplit('/').next().unwrap_or_default()
}

async fn run_once(args: &Args, control: &Db, run: u32) -> Result<Sample> {
    let seed_started = Instant::now();
    seed(control, args).await?;
    let seed_ms = seed_started.elapsed().as_millis();

    let registry = Registry::new().with(
        "bench",
        BenchHandler {
            work_us: args.work_us,
        },
    );
    let queue = queue_config(args);

    // Build the worker pools and open their connections before timing starts.
    let mut databases = Vec::with_capacity(args.workers);
    for _ in 0..args.workers {
        let db = connect(&args.url, (args.concurrency + 4) as u32).await?;
        warm_pool(db.pool(), args.concurrency + 4).await?;
        databases.push(db);
    }

    let start: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(control.pool())
        .await?;

    let shutdown = CancellationToken::new();
    let mut handles = Vec::with_capacity(args.workers);
    for (index, db) in databases.into_iter().enumerate() {
        let worker = Worker::new(db, registry.clone(), queue.clone())
            .with_worker_id(format!("bench-{run}-{index}"));
        let stop = shutdown.clone();
        handles.push(tokio::spawn(async move { worker.run(stop).await }));
    }

    let mut ticker = tokio::time::interval(StdDuration::from_millis(100));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        ticker.tick().await;

        let drained: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT 1 FROM jobs WHERE status IN ('pending', 'running'))",
        )
        .fetch_one(control.pool())
        .await?;
        if drained {
            break;
        }
        if handles.iter().any(|handle| handle.is_finished()) {
            bail!("a worker exited before the queue drained");
        }
    }

    let end: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT max(completed_at) FROM jobs")
        .fetch_one(control.pool())
        .await?;
    let end = end.context("no job reached a terminal state")?;

    shutdown.cancel();
    for handle in handles {
        handle.await.context("worker task panicked")??;
    }

    let elapsed_us = (end - start)
        .num_microseconds()
        .context("elapsed time overflowed")?;
    if elapsed_us <= 0 {
        bail!("non-positive elapsed time");
    }
    let elapsed = elapsed_us as f64 / 1_000_000.0;

    let metrics = metrics(control).await?;
    if metrics.completed + metrics.failed != args.jobs {
        bail!(
            "expected {} terminal jobs, found {} completed + {} failed",
            args.jobs,
            metrics.completed,
            metrics.failed
        );
    }
    if metrics.failed > 0 {
        eprintln!("warning: {} job(s) failed", metrics.failed);
    }

    Ok(Sample {
        run,
        jobs: args.jobs,
        workers: args.workers,
        slots: args.workers * args.concurrency,
        batch: args.batch,
        seed_ms,
        elapsed,
        throughput: metrics.completed as f64 / elapsed,
        p50_proc_ms: metrics.p50_proc * 1_000.0,
        p95_proc_ms: metrics.p95_proc * 1_000.0,
        p99_proc_ms: metrics.p99_proc * 1_000.0,
        p50_wait_ms: metrics.p50_wait * 1_000.0,
        p95_wait_ms: metrics.p95_wait * 1_000.0,
        completed: metrics.completed,
        failed: metrics.failed,
    })
}

async fn seed(control: &Db, args: &Args) -> Result<()> {
    sqlx::query("TRUNCATE jobs RESTART IDENTITY")
        .execute(control.pool())
        .await?;

    sqlx::query(
        r#"
        INSERT INTO jobs (kind, payload, max_attempts, run_at, timeout)
        SELECT 'bench', $1, 3, now(), $2
        FROM generate_series(1, $3)
        "#,
    )
    .bind(serde_json::json!({ "us": args.work_us }))
    .bind(ChronoDuration::minutes(5))
    .bind(args.jobs)
    .execute(control.pool())
    .await?;

    sqlx::query("SELECT pg_notify($1, '')")
        .bind(JOBS_READY_CHANNEL)
        .execute(control.pool())
        .await?;

    Ok(())
}

async fn metrics(control: &Db) -> Result<Metrics> {
    let metrics = sqlx::query_as::<_, Metrics>(
        r#"
        SELECT
            count(*) FILTER (WHERE status = 'completed') AS completed,
            count(*) FILTER (WHERE status = 'failed') AS failed,
            COALESCE(percentile_cont(0.50) WITHIN GROUP (
                ORDER BY extract(epoch FROM (completed_at - claimed_at))::float8
            ), 0) AS p50_proc,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (
                ORDER BY extract(epoch FROM (completed_at - claimed_at))::float8
            ), 0) AS p95_proc,
            COALESCE(percentile_cont(0.99) WITHIN GROUP (
                ORDER BY extract(epoch FROM (completed_at - claimed_at))::float8
            ), 0) AS p99_proc,
            COALESCE(percentile_cont(0.50) WITHIN GROUP (
                ORDER BY extract(epoch FROM (claimed_at - run_at))::float8
            ), 0) AS p50_wait,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (
                ORDER BY extract(epoch FROM (claimed_at - run_at))::float8
            ), 0) AS p95_wait
        FROM jobs
        WHERE completed_at IS NOT NULL
        "#,
    )
    .fetch_one(control.pool())
    .await?;

    Ok(metrics)
}

async fn connect(url: &str, max_connections: u32) -> Result<Db> {
    Db::connect(&DbConfig::new(url).max_connections(max_connections))
        .await
        .context("failed to connect to the database")
}

async fn warm_pool(pool: &sqlx::PgPool, connections: usize) -> Result<()> {
    let mut held = Vec::with_capacity(connections);
    for _ in 0..connections {
        held.push(
            pool.acquire()
                .await
                .context("failed to warm connection pool")?,
        );
    }
    Ok(())
}

fn queue_config(args: &Args) -> QueueConfig {
    QueueConfig {
        concurrency: args.concurrency,
        batch_size: args.batch,
        poll_interval: StdDuration::from_secs(1),
        shutdown_grace: StdDuration::from_secs(5),
        ..QueueConfig::default()
    }
}

fn init_tracing() {
    let filter =
        EnvFilter::try_from_env("BENCH_LOG").unwrap_or_else(|_| EnvFilter::new("warn,sqlx=error"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

struct BenchHandler {
    work_us: u64,
}

#[async_trait]
impl Handler for BenchHandler {
    async fn handle(&self, _ctx: &JobContext, _payload: Value) -> Result<(), HandlerError> {
        if self.work_us > 0 {
            tokio::time::sleep(StdDuration::from_micros(self.work_us)).await;
        }
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
struct Metrics {
    completed: i64,
    failed: i64,
    p50_proc: f64,
    p95_proc: f64,
    p99_proc: f64,
    p50_wait: f64,
    p95_wait: f64,
}

struct Sample {
    run: u32,
    jobs: i64,
    workers: usize,
    slots: usize,
    batch: usize,
    seed_ms: u128,
    elapsed: f64,
    throughput: f64,
    p50_proc_ms: f64,
    p95_proc_ms: f64,
    p99_proc_ms: f64,
    p50_wait_ms: f64,
    p95_wait_ms: f64,
    completed: i64,
    failed: i64,
}

impl fmt::Display for Sample {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{:.1}\t{:.3}\t{:.3}\t{:.3}\t{:.1}\t{:.1}\t{}\t{}",
            self.run,
            self.jobs,
            self.workers,
            self.slots,
            self.batch,
            self.seed_ms,
            self.elapsed,
            self.throughput,
            self.p50_proc_ms,
            self.p95_proc_ms,
            self.p99_proc_ms,
            self.p50_wait_ms,
            self.p95_wait_ms,
            self.completed,
            self.failed,
        )
    }
}
