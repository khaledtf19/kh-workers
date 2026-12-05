use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use kh_core::{Job, JobContext, JobId};
use kh_db::{Db, JobListener, PgJobs};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::config::QueueConfig;
use crate::error::QueueError;
use crate::registry::Registry;

/// Runs jobs from Postgres using a pipelined claimer, a pool of executor tasks,
/// a centralized lease heartbeater, and an adaptive group-commit flusher.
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
    /// The claimer stops claiming immediately and refunds any unstarted
    /// buffered jobs via `release_many`. In-flight handlers get
    /// [`QueueConfig::shutdown_grace`] to finish while the heartbeater stays
    /// active; after that their tasks are aborted and any completed jobs are
    /// flushed before exiting.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), QueueError> {
        let stop = shutdown.child_token();
        let aux_stop = CancellationToken::new();
        let jobs = self.db.jobs();

        let concurrency = self.config.concurrency.max(1);
        let batch_size = self.config.batch_size.max(1);

        let db_notify = Arc::new(Notify::new());
        let work_queue = Arc::new(WorkQueue::new());
        let leases = Arc::new(LeaseTracker::new());
        let ema_job_us = Arc::new(AtomicU64::new(0));
        let (completed_tx, completed_rx) = mpsc::unbounded_channel();

        let listener_task = tokio::spawn(listen_loop(
            self.db.listener(),
            db_notify.clone(),
            aux_stop.clone(),
        ));

        let reaper_task = tokio::spawn(reaper_loop(
            jobs.clone(),
            self.config.reaper_interval.max(Duration::from_millis(1)),
            self.config.stale_after,
            aux_stop.clone(),
        ));

        let heartbeater_task = tokio::spawn(heartbeat_loop(
            jobs.clone(),
            self.worker_id.clone(),
            leases.clone(),
            aux_stop.clone(),
        ));

        let flusher_task = tokio::spawn(flusher_loop(
            jobs.clone(),
            self.worker_id.clone(),
            leases.clone(),
            completed_rx,
            (concurrency * batch_size).max(64),
        ));

        let mut executors = JoinSet::new();
        for _ in 0..concurrency {
            let jobs = jobs.clone();
            let registry = self.registry.clone();
            let config = self.config.clone();
            let worker_id = self.worker_id.clone();
            let work_queue = work_queue.clone();
            let leases = leases.clone();
            let completed_tx = completed_tx.clone();
            let ema_job_us = ema_job_us.clone();

            executors.spawn(async move {
                executor_loop(
                    jobs,
                    registry,
                    config,
                    worker_id,
                    work_queue,
                    leases,
                    completed_tx,
                    ema_job_us,
                )
                .await;
            });
        }
        drop(completed_tx);

        let mut claimer_task = Some(tokio::spawn(claimer_loop(
            jobs.clone(),
            self.config.clone(),
            self.worker_id.clone(),
            db_notify,
            work_queue.clone(),
            leases.clone(),
            ema_job_us,
            stop.clone(),
        )));

        let mut failure = None;

        loop {
            let claimer_ref = claimer_task
                .as_mut()
                .expect("claimer task is present while running");
            tokio::select! {
                _ = shutdown.cancelled() => break,
                joined = claimer_ref => {
                    claimer_task = None;
                    match joined {
                        Ok(()) => {
                            if !stop.is_cancelled() {
                                tracing::warn!("claimer task exited unexpectedly");
                            }
                        }
                        Err(error) => {
                            failure = Some(QueueError::Join(error));
                            stop.cancel();
                            break;
                        }
                    }
                    let unstarted = work_queue.close_and_drain();
                    if !unstarted.is_empty() {
                        release_unstarted(&jobs, &self.worker_id, &unstarted).await;
                        leases.remove_many(&unstarted);
                    }
                    break;
                }
                joined = executors.join_next() => match joined {
                    Some(Ok(())) => {
                        if !stop.is_cancelled() {
                            tracing::warn!("worker executor exited unexpectedly");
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

        let deadline = tokio::time::Instant::now() + self.config.shutdown_grace;

        if let Some(mut handle) = claimer_task {
            match tokio::time::timeout_at(deadline, &mut handle).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    if !error.is_cancelled() && failure.is_none() {
                        failure = Some(QueueError::Join(error));
                    }
                    let unstarted = work_queue.close_and_drain();
                    if !unstarted.is_empty() {
                        release_unstarted(&jobs, &self.worker_id, &unstarted).await;
                        leases.remove_many(&unstarted);
                    }
                }
                Err(_) => {
                    handle.abort();
                    let unstarted = work_queue.close_and_drain();
                    if !unstarted.is_empty() {
                        release_unstarted(&jobs, &self.worker_id, &unstarted).await;
                        leases.remove_many(&unstarted);
                    }
                }
            }
        }

        let grace = tokio::time::sleep_until(deadline);
        tokio::pin!(grace);

        loop {
            tokio::select! {
                _ = &mut grace => {
                    executors.abort_all();
                    while let Some(joined) = executors.join_next().await {
                        if let Err(error) = joined
                            && !error.is_cancelled()
                            && failure.is_none()
                        {
                            failure = Some(QueueError::Join(error));
                        }
                    }
                    break;
                }
                joined = executors.join_next() => match joined {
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

        if let Err(error) = flusher_task.await
            && !error.is_cancelled()
            && failure.is_none()
        {
            failure = Some(QueueError::Join(error));
        }

        aux_stop.cancel();
        heartbeater_task.abort();
        reaper_task.abort();
        listener_task.abort();

        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

struct QueueState {
    pending: VecDeque<Job>,
    busy: usize,
    closed: bool,
}

/// Thread-safe in-memory buffer feeding executor tasks from the single claimer.
struct WorkQueue {
    state: Mutex<QueueState>,
    work_ready: Notify,
    capacity_changed: Notify,
}

impl WorkQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new(QueueState {
                pending: VecDeque::new(),
                busy: 0,
                closed: false,
            }),
            work_ready: Notify::new(),
            capacity_changed: Notify::new(),
        }
    }

    /// Wait until the claimer should fetch another batch, returning the current
    /// busy slot count, or `None` on shutdown.
    async fn wait_claim_opportunity(
        &self,
        concurrency: usize,
        batch_size: usize,
        ema_job_us: &AtomicU64,
        ema_claim_us: f64,
        shutdown: &CancellationToken,
    ) -> Option<usize> {
        loop {
            if shutdown.is_cancelled() {
                return None;
            }

            let notified = self.capacity_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.closed {
                    return None;
                }

                let job_us = ema_job_us.load(Ordering::Relaxed);
                let fast_jobs = batch_size > 1 && job_us > 0 && (job_us as f64) < ema_claim_us;
                let ready = (state.pending.is_empty() && state.busy < concurrency)
                    || (fast_jobs && state.pending.len() <= concurrency);
                if ready {
                    return Some(state.busy);
                }
            }

            tokio::select! {
                _ = shutdown.cancelled() => return None,
                _ = &mut notified => {}
            }
        }
    }

    fn push_batch(&self, jobs: Vec<Job>) {
        let count = jobs.len();
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                return;
            }
            state.pending.extend(jobs);
        }
        if count == 1 {
            self.work_ready.notify_one();
        } else if count > 1 {
            self.work_ready.notify_waiters();
        }
    }

    async fn pop_or_wait(&self, concurrency: usize) -> Option<Job> {
        loop {
            let notified = self.work_ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let outcome = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(job) = state.pending.pop_front() {
                    state.busy += 1;
                    let remaining = state.pending.len();
                    let wake_claimer = remaining == 0 || remaining <= concurrency;
                    Some((Some(job), wake_claimer))
                } else if state.closed {
                    Some((None, false))
                } else {
                    None
                }
            };

            match outcome {
                Some((Some(job), wake_claimer)) => {
                    if wake_claimer {
                        self.capacity_changed.notify_one();
                    }
                    return Some(job);
                }
                Some((None, _)) => return None,
                None => notified.await,
            }
        }
    }

    fn finish_busy(&self) {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.busy = state.busy.saturating_sub(1);
        }
        self.capacity_changed.notify_one();
    }

    fn close_and_drain(&self) -> Vec<JobId> {
        let drained = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.pending.drain(..).map(|job| job.id).collect()
        };
        self.work_ready.notify_waiters();
        self.capacity_changed.notify_waiters();
        drained
    }
}

struct BusyGuard<'a>(&'a WorkQueue);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.finish_busy();
    }
}

#[derive(Clone)]
enum LeaseState {
    Buffered,
    Running(CancellationToken),
    Completing,
}

struct LeaseEntry {
    interval: Duration,
    next_due: tokio::time::Instant,
    state: LeaseState,
}

/// Tracks all jobs currently leased by this worker so one centralized loop
/// renews every active lease in a single `heartbeat_many` call.
struct LeaseTracker {
    entries: Mutex<HashMap<JobId, LeaseEntry>>,
    notify: Notify,
}

impl LeaseTracker {
    fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            notify: Notify::new(),
        }
    }

    fn register_batch(&self, jobs: &[Job]) {
        if jobs.is_empty() {
            return;
        }
        let now = tokio::time::Instant::now();
        {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            for job in jobs {
                let interval = heartbeat_interval(job.timeout);
                entries.insert(
                    job.id,
                    LeaseEntry {
                        interval,
                        next_due: now + interval,
                        state: LeaseState::Buffered,
                    },
                );
            }
        }
        self.notify.notify_one();
    }

    /// Attach a cancellation token for a job starting execution. Returns `None`
    /// if the lease was already lost while buffered.
    fn attach_running(&self, id: JobId) -> Option<CancellationToken> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let entry = entries.get_mut(&id)?;
        let token = CancellationToken::new();
        entry.state = LeaseState::Running(token.clone());
        Some(token)
    }

    /// Keep the job leased until `complete_many` commits, without treating a
    /// concurrent flush completion as a lost lease.
    fn mark_completing(&self, id: JobId) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries.get_mut(&id) {
            entry.state = LeaseState::Completing;
        }
    }

    fn remove(&self, id: JobId) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.remove(&id);
    }

    fn remove_many(&self, ids: &[JobId]) {
        if ids.is_empty() {
            return;
        }
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        for id in ids {
            entries.remove(id);
        }
    }

    fn earliest_due(&self) -> Option<tokio::time::Instant> {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.values().map(|entry| entry.next_due).min()
    }

    fn snapshot_if_due(&self, now: tokio::time::Instant) -> (Vec<JobId>, Vec<JobId>) {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut due_ids = Vec::new();
        let mut all_ids = Vec::with_capacity(entries.len());
        for (&id, entry) in &*entries {
            all_ids.push(id);
            if entry.next_due <= now {
                due_ids.push(id);
            }
        }
        (due_ids, all_ids)
    }

    fn apply_renewal(&self, checked: &[JobId], renewed: &[JobId], now: tokio::time::Instant) {
        let renewed_set: HashSet<JobId> = renewed.iter().copied().collect();
        let mut cancelled = Vec::new();

        {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            for &id in checked {
                if renewed_set.contains(&id) {
                    if let Some(entry) = entries.get_mut(&id) {
                        entry.next_due = now + entry.interval;
                    }
                } else if let Some(entry) = entries.remove(&id) {
                    match entry.state {
                        LeaseState::Running(token) => {
                            tracing::warn!(job_id = %id, "lease lost; abandoning handler");
                            cancelled.push(token);
                        }
                        LeaseState::Buffered => {
                            tracing::warn!(job_id = %id, "lease lost while queued; dropping job");
                        }
                        LeaseState::Completing => {
                            // Likely completed concurrently by flusher_loop; if the lease
                            // really expired before complete_many, flusher logs it.
                        }
                    }
                }
            }
        }

        for token in cancelled {
            token.cancel();
        }
    }

    fn backoff_due(&self, due_ids: &[JobId], delay: Duration) {
        let retry_at = tokio::time::Instant::now() + delay;
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        for id in due_ids {
            if let Some(entry) = entries.get_mut(id) {
                entry.next_due = retry_at;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn claimer_loop(
    jobs: PgJobs,
    config: QueueConfig,
    worker_id: String,
    db_notify: Arc<Notify>,
    work_queue: Arc<WorkQueue>,
    leases: Arc<LeaseTracker>,
    ema_job_us: Arc<AtomicU64>,
    shutdown: CancellationToken,
) {
    let concurrency = config.concurrency.max(1);
    let batch_size = config.batch_size.max(1);
    let poll_interval = config.poll_interval.max(Duration::from_millis(1));
    let mut ema_claim_us: f64 = 500.0;

    while let Some(busy) = work_queue
        .wait_claim_opportunity(
            concurrency,
            batch_size,
            &ema_job_us,
            ema_claim_us,
            &shutdown,
        )
        .await
    {
        let claim_limit = compute_claim_limit(
            concurrency,
            batch_size,
            busy,
            ema_job_us.load(Ordering::Relaxed),
            ema_claim_us,
        );

        // Pre-register the wake-up future BEFORE executing `claim()` so a
        // NOTIFY arriving concurrently with an empty SELECT is never lost.
        let notified = db_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let started = Instant::now();
        match jobs.claim(&worker_id, claim_limit as i64).await {
            Ok(claimed) if claimed.is_empty() => {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
            Ok(claimed) => {
                let claim_us = started.elapsed().as_micros().max(1) as f64;
                ema_claim_us = ema_claim_us * 0.75 + claim_us * 0.25;

                leases.register_batch(&claimed);
                work_queue.push_batch(claimed);
            }
            Err(error) => {
                tracing::error!(%error, worker_id = %worker_id, "failed to claim jobs");
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
    }

    let unstarted = work_queue.close_and_drain();
    if !unstarted.is_empty() {
        release_unstarted(&jobs, &worker_id, &unstarted).await;
        leases.remove_many(&unstarted);
    }
}

fn compute_claim_limit(
    concurrency: usize,
    batch_size: usize,
    busy: usize,
    job_us: u64,
    ema_claim_us: f64,
) -> usize {
    let available = concurrency.saturating_sub(busy).max(1);
    let cap = concurrency.saturating_mul(batch_size).max(batch_size);
    let max_claim = available.saturating_mul(batch_size).max(1).min(cap);

    if batch_size == 1 {
        return available;
    }

    if job_us == 0 {
        return available.max(batch_size).min(cap);
    }

    let fast_jobs = (job_us as f64) < ema_claim_us;
    let slots = if fast_jobs {
        concurrency as f64
    } else {
        available as f64
    };
    let target = (slots * (4.0 * ema_claim_us / (job_us as f64))).ceil() as usize;
    let upper = if fast_jobs { cap } else { max_claim };
    target.clamp(available, upper)
}

#[allow(clippy::too_many_arguments)]
async fn executor_loop(
    jobs: PgJobs,
    registry: Registry,
    config: QueueConfig,
    worker_id: String,
    work_queue: Arc<WorkQueue>,
    leases: Arc<LeaseTracker>,
    completed_tx: mpsc::UnboundedSender<JobId>,
    ema_job_us: Arc<AtomicU64>,
) {
    let concurrency = config.concurrency.max(1);

    while let Some(job) = work_queue.pop_or_wait(concurrency).await {
        let _busy = BusyGuard(&work_queue);

        let outcome = process_job(&registry, &config, &worker_id, job, &leases, &ema_job_us).await;

        match outcome {
            JobOutcome::Completed(id) => {
                leases.mark_completing(id);
                if completed_tx.send(id).is_err() {
                    leases.remove(id);
                }
            }
            JobOutcome::Retry { id, run_at, error } => {
                leases.remove(id);
                mark_retry(&jobs, id, &worker_id, run_at, &error).await;
            }
            JobOutcome::Failed { id, error } => {
                leases.remove(id);
                mark_failed(&jobs, id, &worker_id, &error).await;
            }
            JobOutcome::Abandoned => {}
        }
    }
}

async fn process_job(
    registry: &Registry,
    config: &QueueConfig,
    worker_id: &str,
    job: Job,
    leases: &LeaseTracker,
    ema_job_us: &AtomicU64,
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

    let Some(lease_lost) = leases.attach_running(id) else {
        return JobOutcome::Abandoned;
    };

    let ctx = JobContext {
        job_id: id,
        kind,
        attempt: attempts,
        max_attempts,
        worker_id: worker_id.to_owned(),
        timeout,
    };

    let started = Instant::now();
    let handler_fut = AssertUnwindSafe(handler.handle(&ctx, payload)).catch_unwind();
    tokio::pin!(handler_fut);

    let outcome = tokio::select! {
        _ = lease_lost.cancelled() => None,
        result = &mut handler_fut => Some(result),
    };

    let Some(outcome) = outcome else {
        return JobOutcome::Abandoned;
    };

    let sample_us = started.elapsed().as_micros().clamp(1, u64::MAX as u128) as u64;
    update_ema(ema_job_us, sample_us);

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

fn update_ema(ema: &AtomicU64, sample: u64) {
    let mut old = ema.load(Ordering::Relaxed);
    loop {
        let next = if old == 0 {
            sample
        } else {
            old.saturating_mul(7).saturating_add(sample) / 8
        };
        match ema.compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(current) => old = current,
        }
    }
}

/// Adaptive group-commit flusher: blocks only for the first completion, then
/// drains everything already waiting in the channel into one `complete_many`.
async fn flusher_loop(
    jobs: PgJobs,
    worker_id: String,
    leases: Arc<LeaseTracker>,
    mut rx: mpsc::UnboundedReceiver<JobId>,
    max_flush: usize,
) {
    let max_flush = max_flush.max(1);
    let mut batch = Vec::with_capacity(max_flush.min(64));

    while let Some(first) = rx.recv().await {
        batch.clear();
        batch.push(first);

        while batch.len() < max_flush {
            match rx.try_recv() {
                Ok(id) => batch.push(id),
                Err(_) => break,
            }
        }

        flush_completed(&jobs, &worker_id, &batch).await;
        leases.remove_many(&batch);
    }
}

async fn heartbeat_loop(
    jobs: PgJobs,
    worker_id: String,
    leases: Arc<LeaseTracker>,
    shutdown: CancellationToken,
) {
    loop {
        let notified = leases.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        match leases.earliest_due() {
            None => {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = &mut notified => continue,
                }
            }
            Some(due) => {
                let now = tokio::time::Instant::now();
                if due > now {
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = &mut notified => continue,
                        _ = tokio::time::sleep_until(due) => {}
                    }
                }
            }
        }

        if shutdown.is_cancelled() {
            break;
        }

        let now = tokio::time::Instant::now();
        let (due_ids, all_ids) = leases.snapshot_if_due(now);
        if due_ids.is_empty() {
            continue;
        }

        match jobs.heartbeat_many(&all_ids, &worker_id).await {
            Ok(renewed) => {
                leases.apply_renewal(&all_ids, &renewed, tokio::time::Instant::now());
            }
            Err(error) => {
                tracing::warn!(%error, count = all_ids.len(), "heartbeat failed");
                leases.backoff_due(&due_ids, Duration::from_secs(1));
            }
        }
    }
}

/// Write buffered completions in one statement.
async fn flush_completed(jobs: &PgJobs, worker_id: &str, batch: &[JobId]) {
    if batch.is_empty() {
        return;
    }

    match jobs.complete_many(batch, worker_id).await {
        Ok(done) => {
            for id in &done {
                tracing::debug!(job_id = %id, "job completed");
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

/// Outcome of one handler attempt, applied by [`executor_loop`].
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

async fn listen_loop(mut listener: JobListener, notify: Arc<Notify>, shutdown: CancellationToken) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            signal = listener.recv() => match signal {
                Some(()) => notify.notify_one(),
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
