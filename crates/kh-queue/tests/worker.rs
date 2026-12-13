use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use kh_core::{Handler, HandlerError, Job, JobContext, JobId, JobStatus, NewJob};
use kh_db::{Db, PgJobs};
use kh_queue::{BackoffPolicy, QueueConfig, QueueError, Registry, Worker};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Adapts a closure into a [`Handler`] so each test can define its behaviour
/// inline.
struct TestHandler<F> {
    f: F,
}

#[async_trait]
impl<F, Fut> Handler for TestHandler<F>
where
    F: Fn(JobContext, Value) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), HandlerError>> + Send,
{
    async fn handle(&self, ctx: &JobContext, payload: Value) -> Result<(), HandlerError> {
        (self.f)(ctx.clone(), payload).await
    }
}

fn jobs(pool: &PgPool) -> PgJobs {
    Db::from_pool(pool.clone()).jobs()
}

fn config() -> QueueConfig {
    QueueConfig {
        concurrency: 2,
        batch_size: 1,
        poll_interval: Duration::from_millis(50),
        shutdown_grace: Duration::from_secs(2),
        reaper_interval: Duration::from_secs(60),
        stale_after: Duration::from_secs(120),
        backoff: BackoffPolicy {
            base: Duration::from_millis(20),
            max: Duration::from_secs(1),
            jitter: 0.0,
        },
    }
}

fn start_worker(
    pool: &PgPool,
    registry: Registry,
    config: QueueConfig,
) -> (CancellationToken, JoinHandle<Result<(), QueueError>>) {
    let worker =
        Worker::new(Db::from_pool(pool.clone()), registry, config).with_worker_id("test-worker");
    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(worker.run(shutdown.clone()));
    (shutdown, handle)
}

async fn stop_worker(shutdown: CancellationToken, handle: JoinHandle<Result<(), QueueError>>) {
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("worker did not stop in time")
        .expect("worker task panicked")
        .expect("worker returned an error");
}

async fn wait_for_status(jobs: &PgJobs, id: JobId, status: JobStatus) -> Job {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);

    loop {
        let job = jobs.get(id).await.expect("load job").expect("job exists");
        if job.status == status {
            return job;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "job {id} stayed {:?}, expected {status}",
            job.status
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn completes_job(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(None::<(i32, String, Value)>));

    let calls_handler = calls.clone();
    let seen_handler = seen.clone();
    let registry = Registry::new().with(
        "greet",
        TestHandler {
            f: move |ctx: JobContext, payload: Value| {
                let calls = calls_handler.clone();
                let seen = seen_handler.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    *seen.lock().unwrap() = Some((ctx.attempt, ctx.worker_id, payload));
                    Ok(())
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs
        .enqueue(&NewJob::new("greet", json!({ "name": "kh" })))
        .await?;

    let (shutdown, handle) = start_worker(&pool, registry, config());
    let stored = wait_for_status(&jobs, job.id, JobStatus::Completed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 1);
    assert!(stored.completed_at.is_some());
    assert!(stored.last_error.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let (attempt, worker_id, payload) = seen.lock().unwrap().take().expect("handler ran");
    assert_eq!(attempt, 1);
    assert_eq!(worker_id, "test-worker");
    assert_eq!(payload, json!({ "name": "kh" }));
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn retries_until_success(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = calls.clone();
    let registry = Registry::new().with(
        "flaky",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let calls = calls_handler.clone();
                async move {
                    let attempt = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    if attempt < 3 {
                        Err(HandlerError::retryable(format!("failure {attempt}")))
                    } else {
                        Ok(())
                    }
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs
        .enqueue(&NewJob::new("flaky", json!({})).max_attempts(3))
        .await?;

    let (shutdown, handle) = start_worker(&pool, registry, config());
    let stored = wait_for_status(&jobs, job.id, JobStatus::Completed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 3);
    assert!(stored.last_error.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn fatal_error_fails_immediately(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = calls.clone();
    let registry = Registry::new().with(
        "bad",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let calls = calls_handler.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(HandlerError::fatal("invalid payload"))
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs.enqueue(&NewJob::new("bad", json!({}))).await?;

    let (shutdown, handle) = start_worker(&pool, registry, config());
    let stored = wait_for_status(&jobs, job.id, JobStatus::Failed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 1);
    assert!(stored.completed_at.is_some());
    assert_eq!(
        stored.last_error.as_deref(),
        Some("fatal job failure: invalid payload")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn retryable_error_fails_after_max_attempts(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = calls.clone();
    let registry = Registry::new().with(
        "always_flaky",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let calls = calls_handler.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(HandlerError::retryable("boom"))
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs
        .enqueue(&NewJob::new("always_flaky", json!({})).max_attempts(2))
        .await?;

    let (shutdown, handle) = start_worker(&pool, registry, config());
    let stored = wait_for_status(&jobs, job.id, JobStatus::Failed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 2);
    assert!(stored.completed_at.is_some());
    assert_eq!(
        stored.last_error.as_deref(),
        Some("retryable job failure: boom")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn unknown_kind_is_failed(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let jobs = jobs(&pool);
    let job = jobs.enqueue(&NewJob::new("nobody", json!({}))).await?;

    let (shutdown, handle) = start_worker(&pool, Registry::new(), config());
    let stored = wait_for_status(&jobs, job.id, JobStatus::Failed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 1);
    assert_eq!(
        stored.last_error.as_deref(),
        Some("unknown job kind: nobody")
    );
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn shuts_down_when_idle(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let (shutdown, handle) = start_worker(&pool, Registry::new(), config());

    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    stop_worker(shutdown, handle).await;
    assert!(started.elapsed() < Duration::from_secs(2));

    assert_eq!(jobs(&pool).stats().await?.pending, 0);
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn heartbeats_keep_long_jobs_alive(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = calls.clone();
    let registry = Registry::new().with(
        "slow",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let calls = calls_handler.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok(())
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs
        .enqueue(&NewJob::new("slow", json!({})).timeout(chrono::Duration::seconds(6)))
        .await?;

    let mut config = config();
    config.stale_after = Duration::from_secs(3);

    let (shutdown, handle) = start_worker(&pool, registry, config);
    wait_for_status(&jobs, job.id, JobStatus::Running).await;

    // The heartbeat interval is timeout / 3 = 2s, so by 3.5s the lease must
    // have been renewed even though the handler is still running.
    tokio::time::sleep(Duration::from_millis(3_500)).await;

    let running = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(
        running.status,
        JobStatus::Running,
        "job finished before the stale check"
    );

    let reaped = jobs.reap(chrono::Duration::seconds(3)).await?;
    assert_eq!(reaped.requeued, 0);
    assert_eq!(reaped.failed, 0);

    let stored = wait_for_status(&jobs, job.id, JobStatus::Completed).await;
    stop_worker(shutdown, handle).await;

    assert_eq!(stored.attempts, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn slow_job_does_not_block_fast_jobs_in_same_batch(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let registry = Registry::new()
        .with(
            "slow",
            TestHandler {
                f: |_ctx: JobContext, _payload: Value| async {
                    tokio::time::sleep(Duration::from_millis(800)).await;
                    Ok(())
                },
            },
        )
        .with(
            "fast",
            TestHandler {
                f: |_ctx: JobContext, _payload: Value| async { Ok(()) },
            },
        );

    let jobs = jobs(&pool);
    let slow = jobs.enqueue(&NewJob::new("slow", json!({}))).await?;
    let mut fast_ids = Vec::new();
    for i in 0..3 {
        fast_ids.push(
            jobs.enqueue(&NewJob::new("fast", json!({ "i": i })))
                .await?
                .id,
        );
    }

    let mut cfg = config();
    cfg.concurrency = 2;
    cfg.batch_size = 4;

    let started = tokio::time::Instant::now();
    let (shutdown, handle) = start_worker(&pool, registry, cfg);

    for id in fast_ids {
        wait_for_status(&jobs, id, JobStatus::Completed).await;
    }
    assert!(
        started.elapsed() < Duration::from_millis(450),
        "fast jobs waited behind slow job in the same batch ({:?})",
        started.elapsed()
    );

    wait_for_status(&jobs, slow.id, JobStatus::Completed).await;
    stop_worker(shutdown, handle).await;
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn heartbeats_survive_consecutive_sub_interval_jobs(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let registry = Registry::new()
        .with(
            "slow",
            TestHandler {
                f: |_ctx: JobContext, _payload: Value| async {
                    tokio::time::sleep(Duration::from_secs(4)).await;
                    Ok(())
                },
            },
        )
        .with(
            "fast",
            TestHandler {
                f: |_ctx: JobContext, _payload: Value| async {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    Ok(())
                },
            },
        );

    let jobs = jobs(&pool);
    let slow = jobs
        .enqueue(&NewJob::new("slow", json!({})).timeout(chrono::Duration::seconds(6)))
        .await?;

    let mut cfg = config();
    cfg.concurrency = 2;
    cfg.batch_size = 1;
    cfg.stale_after = Duration::from_secs(3);

    let (shutdown, handle) = start_worker(&pool, registry, cfg);
    wait_for_status(&jobs, slow.id, JobStatus::Running).await;

    // Continuously feed fast jobs (< 2s heartbeat interval) while slow runs.
    let mut fast_ids = Vec::new();
    for i in 0..15 {
        let fast = jobs
            .enqueue(&NewJob::new("fast", json!({ "i": i })))
            .await?;
        fast_ids.push(fast.id);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let running = jobs.get(slow.id).await?.expect("slow job exists");
    assert_eq!(running.status, JobStatus::Running);

    let reaped = jobs.reap(chrono::Duration::seconds(3)).await?;
    assert_eq!(reaped.requeued, 0);
    assert_eq!(reaped.failed, 0);

    wait_for_status(&jobs, slow.id, JobStatus::Completed).await;
    for id in fast_ids {
        wait_for_status(&jobs, id, JobStatus::Completed).await;
    }
    stop_worker(shutdown, handle).await;
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn lost_lease_abandons_running_handler(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::atomic::AtomicBool;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let started_handler = started.clone();
    let dropped_handler = dropped.clone();

    let registry = Registry::new().with(
        "long",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let started = started_handler.clone();
                let dropped = dropped_handler.clone();
                async move {
                    let _guard = DropFlag(dropped);
                    started.notify_one();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(())
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let job = jobs
        .enqueue(&NewJob::new("long", json!({})).timeout(chrono::Duration::seconds(3)))
        .await?;

    let mut cfg = config();
    cfg.concurrency = 1;
    cfg.batch_size = 1;

    let (shutdown, handle) = start_worker(&pool, registry, cfg);
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("handler did not start");

    // Simulate lease loss to another worker.
    sqlx::query("UPDATE jobs SET worker_id = 'other-worker' WHERE id = $1")
        .bind(job.id.0)
        .execute(&pool)
        .await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while !dropped.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "handler was not cancelled after lease loss"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    stop_worker(shutdown, handle).await;
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn wakeup_is_not_lost_with_long_poll_interval(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let registry = Registry::new().with(
        "ping",
        TestHandler {
            f: |_ctx: JobContext, _payload: Value| async { Ok(()) },
        },
    );

    let mut cfg = config();
    cfg.concurrency = 2;
    cfg.batch_size = 2;
    cfg.poll_interval = Duration::from_secs(30);

    let (shutdown, handle) = start_worker(&pool, registry, cfg);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let jobs = jobs(&pool);
    let started = tokio::time::Instant::now();
    let mut ids = Vec::new();
    for i in 0..5 {
        ids.push(
            jobs.enqueue(&NewJob::new("ping", json!({ "i": i })))
                .await?
                .id,
        );
    }

    for id in ids {
        wait_for_status(&jobs, id, JobStatus::Completed).await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "worker missed NOTIFY and fell back to 30s poll ({:?})",
        started.elapsed()
    );

    stop_worker(shutdown, handle).await;
    Ok(())
}

#[sqlx::test(migrations = "../kh-db/migrations")]
async fn shutdown_releases_unstarted_buffered_jobs(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let started = Arc::new(tokio::sync::Notify::new());
    let started_handler = started.clone();

    let registry = Registry::new().with(
        "slow",
        TestHandler {
            f: move |_ctx: JobContext, _payload: Value| {
                let started = started_handler.clone();
                async move {
                    started.notify_one();
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    Ok(())
                }
            },
        },
    );

    let jobs = jobs(&pool);
    let mut ids = Vec::new();
    for i in 0..4 {
        ids.push(
            jobs.enqueue(&NewJob::new("slow", json!({ "i": i })))
                .await?
                .id,
        );
    }

    let mut cfg = config();
    cfg.concurrency = 1;
    cfg.batch_size = 4;

    let (shutdown, handle) = start_worker(&pool, registry, cfg);
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("first job did not start");

    stop_worker(shutdown, handle).await;

    let mut completed = 0;
    let mut pending = 0;
    for id in ids {
        let stored = jobs.get(id).await?.expect("job exists");
        match stored.status {
            JobStatus::Completed => completed += 1,
            JobStatus::Pending => {
                pending += 1;
                assert_eq!(stored.attempts, 0);
                assert!(stored.worker_id.is_none());
                assert!(stored.claimed_at.is_none());
                assert!(stored.heartbeat_at.is_none());
            }
            other => panic!("unexpected status {other:?} for job {id}"),
        }
    }

    assert_eq!(completed, 1);
    assert_eq!(pending, 3);
    Ok(())
}
