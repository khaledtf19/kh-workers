use std::any::Any;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use kh_core::{Job, JobContext, JobId};
use kh_db::{Db, JobListener, PgJobs};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::config::QueueConfig;
use crate::error::QueueError;
use crate::registry::Registry;

/// Runs jobs from Postgres.
#[derive(Clone)]
pub struct Worker {
    db: Db,
    registry: Registry,
    config: QueueConfig,
    worker_id: String,
}

impl Worker {
    pub fn new(db: Db, registry: Registry, config: QueueConfig) -> Self {
        Self {
            db,
            registry,
            config,
            worker_id: default_worker_id(),
        }
    }

    /// Override the identifier written to `jobs.worker_id`.
    pub fn with_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = worker_id.into();
        self
    }

    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Run until `shutdown` is cancelled.
    ///
    /// Workers stop claiming immediately. In-flight jobs get
    /// [`QueueConfig::shutdown_grace`] to finish; after that their tasks are
    /// aborted and the jobs are left for the reaper.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), QueueError> {
        let stop = shutdown.child_token();
        let jobs = self.db.jobs();
        let notify = Arc::new(Notify::new());

        let listener_task = tokio::spawn(listen_loop(
            self.db.listener(),
            notify.clone(),
            stop.clone(),
        ));

        let mut slots = JoinSet::new();
        for _ in 0..self.config.concurrency.max(1) {
            let jobs = jobs.clone();
            let registry = self.registry.clone();
            let config = self.config.clone();
            let worker_id = self.worker_id.clone();
            let notify = notify.clone();
            let stop = stop.clone();

            slots.spawn(async move {
                run_slot(jobs, registry, config, worker_id, notify, stop).await;
            });
        }

        let reaper_task = tokio::spawn(reaper_loop(
            jobs,
            self.config.reaper_interval.max(Duration::from_millis(1)),
            self.config.stale_after,
            stop.clone(),
        ));

        let mut failure = None;

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                joined = slots.join_next() => match joined {
                    Some(Ok(())) => {
                        if !stop.is_cancelled() {
                            tracing::warn!("worker slot exited unexpectedly");
                        }
                    }
                    Some(Err(error)) => {
                        failure = Some(QueueError::Join(error));
                        stop.cancel();
                        break;
                    }
                    None => break,
                },
            }
        }

        let grace = tokio::time::sleep(self.config.shutdown_grace);
        tokio::pin!(grace);

        loop {
            tokio::select! {
                _ = &mut grace => {
                    slots.abort_all();
                    break;
                }
                joined = slots.join_next() => match joined {
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        if !error.is_cancelled() && failure.is_none() {
                            failure = Some(QueueError::Join(error));
                        }
                    }
                    None => break,
                },
            }
        }

        reaper_task.abort();
        listener_task.abort();

        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

async fn run_slot(
    jobs: PgJobs,
    registry: Registry,
    config: QueueConfig,
    worker_id: String,
    notify: Arc<Notify>,
    shutdown: CancellationToken,
) {
    let poll_interval = config.poll_interval.max(Duration::from_millis(1));
    let batch_size = config.batch_size.max(1) as i64;

    while !shutdown.is_cancelled() {
        match jobs.claim(&worker_id, batch_size).await {
            Ok(claimed) if claimed.is_empty() => {
                wait_for_work(&notify, poll_interval, &shutdown).await;
            }
            Ok(claimed) => {
                process_batch(&jobs, &registry, &config, &worker_id, claimed, &shutdown).await;
            }
            Err(error) => {
                tracing::error!(%error, worker_id = %worker_id, "failed to claim jobs");
                tokio::select! {
                    _ = shutdown.cancelled() => {}
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
    }
}

/// Process one claimed batch on a single slot.
///
/// Jobs are handled in order. Completions are buffered and written in one
/// statement per [`QueueConfig::batch_size`], so a slot pays roughly two
/// commits per batch instead of two per job. Retries and failures are rare
/// enough to write individually.
async fn process_batch(
    jobs: &PgJobs,
    registry: &Registry,
    config: &QueueConfig,
    worker_id: &str,
    claimed: Vec<Job>,
    shutdown: &CancellationToken,
) {
    let batch_size = config.batch_size.max(1);

    // Jobs later in the batch sit `running` until their turn, so heartbeat the
    // whole batch on the tightest cadence it contains. One statement keeps
    // leases fresh without a commit per job.
    let heartbeat = claimed
        .iter()
        .map(|job| heartbeat_interval(job.timeout))
        .min()
        .unwrap_or_else(|| Duration::from_secs(30));

    let mut queue: VecDeque<Job> = claimed.into();
    let mut outstanding: Vec<JobId> = queue.iter().map(|job| job.id).collect();
    // Keep completed jobs leased until their buffered completion is flushed.
    // Otherwise a slow job later in the batch could let an earlier completion
    // expire and be claimed by another worker.
    let mut leased: Vec<JobId> = outstanding.clone();
    let mut completed: Vec<JobId> = Vec::with_capacity(batch_size);

    while let Some(job) = queue.pop_front() {
        let id = job.id;
        debug_assert_eq!(outstanding.first().copied(), Some(id));

        if shutdown.is_cancelled() {
            // Not started yet, so leave it in `outstanding` and release it
            // below rather than making the reaper wait for the lease.
            break;
        }

        let outcome = process_job(jobs, registry, config, worker_id, job, &leased, heartbeat).await;
        outstanding.remove(0);

        match outcome {
            JobOutcome::Completed(id) => {
                completed.push(id);
                if completed.len() >= batch_size {
                    let completed_batch = completed.clone();
                    flush_completed(jobs, worker_id, &mut completed).await;
                    leased.retain(|leased_id| !completed_batch.contains(leased_id));
                }
            }
            JobOutcome::Retry { id, run_at, error } => {
                mark_retry(jobs, id, worker_id, run_at, &error).await;
                leased.retain(|leased_id| *leased_id != id);
            }
            JobOutcome::Failed { id, error } => {
                mark_failed(jobs, id, worker_id, &error).await;
                leased.retain(|leased_id| *leased_id != id);
            }
            JobOutcome::Abandoned => {
                leased.retain(|leased_id| *leased_id != id);
            }
        }
    }

    if !outstanding.is_empty() {
        release_unstarted(jobs, worker_id, &outstanding).await;
    }

    let completed_batch = completed.clone();
    flush_completed(jobs, worker_id, &mut completed).await;
    leased.retain(|leased_id| !completed_batch.contains(leased_id));
}

async fn process_job(
    jobs: &PgJobs,
    registry: &Registry,
    config: &QueueConfig,
    worker_id: &str,
    job: Job,
    outstanding: &[JobId],
    heartbeat: Duration,
) -> JobOutcome {
    let Job {
        id,
        kind,
        payload,
        attempts,
        max_attempts,
        timeout,
        ..
    } = job;

    let Some(handler) = registry.get(&kind) else {
        tracing::error!(job_id = %id, %kind, "no handler registered for job kind");
        return JobOutcome::Failed {
            id,
            error: format!("unknown job kind: {kind}"),
        };
    };

    let ctx = JobContext {
        job_id: id,
        kind,
        attempt: attempts,
        max_attempts,
        worker_id: worker_id.to_owned(),
        timeout,
    };

    let mut ticker = tokio::time::interval(heartbeat);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker.tick().await;

    let handler_fut = AssertUnwindSafe(handler.handle(&ctx, payload)).catch_unwind();
    tokio::pin!(handler_fut);

    let outcome = loop {
        tokio::select! {
            _ = ticker.tick() => {
                match jobs.heartbeat_many(outstanding, worker_id).await {
                    Ok(renewed) => {
                        if !renewed.contains(&id) {
                            tracing::warn!(job_id = %id, "lease lost; abandoning handler");
                            break None;
                        }
                    }
                    Err(error) => tracing::warn!(job_id = %id, %error, "heartbeat failed"),
                }
            }
            result = &mut handler_fut => break Some(result),
        }
    };

    let Some(outcome) = outcome else {
        return JobOutcome::Abandoned;
    };

    match outcome {
        Ok(Ok(())) => JobOutcome::Completed(id),
        Ok(Err(error)) => {
            let message = error.to_string();

            if error.is_retryable() && attempts < max_attempts {
                let delay = chrono::Duration::from_std(config.backoff.delay_for(attempts))
                    .unwrap_or_else(|_| chrono::Duration::minutes(5));
                let run_at = Utc::now() + delay;

                tracing::info!(job_id = %id, attempt = attempts, "job failed; scheduling retry");
                JobOutcome::Retry {
                    id,
                    run_at,
                    error: message,
                }
            } else {
                tracing::error!(job_id = %id, attempt = attempts, %message, "job failed permanently");
                JobOutcome::Failed { id, error: message }
            }
        }
        Err(panic) => {
            let message = format!("handler panicked: {}", panic_message(panic));
            tracing::error!(job_id = %id, %message);
            JobOutcome::Failed { id, error: message }
        }
    }
}

/// Write buffered completions in one statement.
async fn flush_completed(jobs: &PgJobs, worker_id: &str, completed: &mut Vec<JobId>) {
    if completed.is_empty() {
        return;
    }

    let batch = std::mem::take(completed);
    match jobs.complete_many(&batch, worker_id).await {
        Ok(done) => {
            for id in &done {
                tracing::info!(job_id = %id, "job completed");
            }
            if done.len() != batch.len() {
                tracing::warn!(
                    worker_id,
                    expected = batch.len(),
                    completed = done.len(),
                    "lease lost before some completions"
                );
            }
        }
        Err(error) => {
            tracing::error!(
                worker_id,
                count = batch.len(),
                %error,
                "failed to mark jobs completed"
            );
        }
    }
}

async fn release_unstarted(jobs: &PgJobs, worker_id: &str, ids: &[JobId]) {
    match jobs.release_many(ids, worker_id).await {
        Ok(released) => {
            tracing::info!(
                worker_id,
                count = released.len(),
                "released unstarted jobs on shutdown"
            );
        }
        Err(error) => {
            tracing::error!(worker_id, %error, "failed to release unstarted jobs");
        }
    }
}

async fn mark_retry(jobs: &PgJobs, id: JobId, worker_id: &str, run_at: DateTime<Utc>, error: &str) {
    match jobs.retry(id, worker_id, run_at, error).await {
        Ok(true) => {}
        Ok(false) => tracing::warn!(job_id = %id, "lease lost before retry"),
        Err(error) => tracing::error!(job_id = %id, %error, "failed to schedule retry"),
    }
}

async fn mark_failed(jobs: &PgJobs, id: JobId, worker_id: &str, error: &str) {
    match jobs.fail(id, worker_id, error).await {
        Ok(true) => {}
        Ok(false) => tracing::warn!(job_id = %id, "lease lost before failing"),
        Err(error) => tracing::error!(job_id = %id, %error, "failed to mark job failed"),
    }
}

/// Outcome of one handler attempt, applied by [`process_batch`].
enum JobOutcome {
    Completed(JobId),
    Retry {
        id: JobId,
        run_at: DateTime<Utc>,
        error: String,
    },
    Failed {
        id: JobId,
        error: String,
    },
    /// The lease was lost while the handler ran; nothing should be written.
    Abandoned,
}

async fn wait_for_work(notify: &Notify, poll_interval: Duration, shutdown: &CancellationToken) {
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = notify.notified() => {}
        _ = tokio::time::sleep(poll_interval) => {}
    }
}

async fn listen_loop(mut listener: JobListener, notify: Arc<Notify>, shutdown: CancellationToken) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            signal = listener.recv() => match signal {
                Some(()) => notify.notify_waiters(),
                None => break,
            },
        }
    }
}

async fn reaper_loop(
    jobs: PgJobs,
    interval: Duration,
    stale_after: Duration,
    shutdown: CancellationToken,
) {
    let stale_after =
        chrono::Duration::from_std(stale_after).unwrap_or_else(|_| chrono::Duration::minutes(5));
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = ticker.tick() => {
                match jobs.reap(stale_after).await {
                    Ok(stats) if stats.requeued > 0 || stats.failed > 0 => {
                        tracing::warn!(
                            requeued = stats.requeued,
                            failed = stats.failed,
                            "reaped stale jobs"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => tracing::error!(%error, "reaper failed"),
                }
            }
        }
    }
}

fn heartbeat_interval(timeout: chrono::Duration) -> Duration {
    let third = timeout.to_std().unwrap_or(Duration::from_secs(30)) / 3;

    third.clamp(Duration::from_secs(1), Duration::from_secs(30))
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

fn default_worker_id() -> String {
    format!(
        "worker-{}-{:08x}",
        std::process::id(),
        rand::random::<u32>()
    )
}
