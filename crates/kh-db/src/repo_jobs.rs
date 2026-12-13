use chrono::{DateTime, Duration, Utc};
use kh_core::{Job, JobId, NewJob};
use sqlx::PgPool;
use sqlx::postgres::types::PgInterval;

use crate::error::DbError;
use crate::listener::JOBS_READY_CHANNEL;

/// PostgreSQL-backed job repository.
#[derive(Debug, Clone)]
pub struct PgJobs {
    pool: PgPool,
}

impl PgJobs {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Insert a new job and notify listeners once the insert commits if the
    /// job is already due.
    ///
    /// Runs as a single-statement CTE (`1` round-trip instead of `BEGIN` +
    /// `INSERT` + `pg_notify` + `COMMIT`).
    pub async fn enqueue(&self, job: &NewJob) -> Result<Job, DbError> {
        let row = sqlx::query_as::<_, JobRow>(
            r#"
            WITH inserted AS (
                INSERT INTO jobs (kind, payload, max_attempts, run_at, timeout)
                VALUES ($1, $2, $3, COALESCE($4, now()), $5)
                RETURNING *
            ),
            notified AS MATERIALIZED (
                SELECT CASE
                    WHEN EXISTS (SELECT 1 FROM inserted WHERE run_at <= now())
                    THEN pg_notify($6, '')
                END AS _done
            )
            SELECT inserted.*
            FROM inserted
            CROSS JOIN notified
            "#,
        )
        .bind(&job.kind)
        .bind(&job.payload)
        .bind(job.max_attempts)
        .bind(job.run_at)
        .bind(job.timeout)
        .bind(JOBS_READY_CHANNEL)
        .fetch_one(&self.pool)
        .await?;

        Job::try_from(row)
    }

    /// Insert a batch of jobs in a single `UNNEST` statement and send at most
    /// one `NOTIFY` if any inserted job is already due.
    pub async fn enqueue_many(&self, jobs: &[NewJob]) -> Result<Vec<Job>, DbError> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }

        let mut kinds = Vec::with_capacity(jobs.len());
        let mut payloads = Vec::with_capacity(jobs.len());
        let mut max_attempts = Vec::with_capacity(jobs.len());
        let mut run_ats = Vec::with_capacity(jobs.len());
        let mut timeouts = Vec::with_capacity(jobs.len());

        for job in jobs {
            kinds.push(job.kind.as_str());
            payloads.push(&job.payload);
            max_attempts.push(job.max_attempts);
            run_ats.push(job.run_at);
            timeouts.push(duration_to_pg_interval(job.timeout)?);
        }

        let rows = sqlx::query_as::<_, JobRow>(
            r#"
            WITH inserted AS (
                INSERT INTO jobs (kind, payload, max_attempts, run_at, timeout)
                SELECT
                    u.kind,
                    u.payload,
                    u.max_attempts,
                    COALESCE(u.run_at, now()),
                    u.timeout
                FROM UNNEST(
                    $1::text[],
                    $2::jsonb[],
                    $3::int4[],
                    $4::timestamptz[],
                    $5::interval[]
                ) AS u(kind, payload, max_attempts, run_at, timeout)
                RETURNING *
            ),
            notified AS MATERIALIZED (
                SELECT CASE
                    WHEN EXISTS (SELECT 1 FROM inserted WHERE run_at <= now())
                    THEN pg_notify($6, '')
                END AS _done
            )
            SELECT inserted.*
            FROM inserted
            CROSS JOIN notified
            "#,
        )
        .bind(&kinds)
        .bind(&payloads)
        .bind(&max_attempts)
        .bind(&run_ats)
        .bind(&timeouts)
        .bind(JOBS_READY_CHANNEL)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter()
            .map(Job::try_from)
            .collect::<Result<Vec<_>, _>>()
    }

    /// Claim up to `limit` due jobs for `worker_id`.
    ///
    /// The claim is a single statement: a `FOR UPDATE SKIP LOCKED` CTE picks
    /// due rows by `ctid`, and the outer `UPDATE` joins on `ctid` (a direct
    /// `Tid Scan` with no secondary B-tree lookup) to mark them `running`.
    pub async fn claim(&self, worker_id: &str, limit: i64) -> Result<Vec<Job>, DbError> {
        if limit <= 0 {
            return Ok(Vec::new());
        }

        let rows = sqlx::query_as::<_, JobRow>(
            r#"
            WITH picked AS (
                SELECT ctid
                FROM jobs
                WHERE status = 'pending'
                  AND run_at <= now()
                ORDER BY run_at, id
                FOR UPDATE SKIP LOCKED
                LIMIT $1
            )
            UPDATE jobs AS j
            SET status = 'running',
                worker_id = $2,
                claimed_at = now(),
                heartbeat_at = now(),
                attempts = j.attempts + 1
            FROM picked
            WHERE j.ctid = picked.ctid
            RETURNING j.*
            "#,
        )
        .bind(limit)
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await?;

        tracing::debug!(worker_id, claimed = rows.len(), "claimed jobs");

        rows.into_iter()
            .map(Job::try_from)
            .collect::<Result<Vec<_>, _>>()
    }

    /// Extend the lease of a running job owned by `worker_id`.
    ///
    /// Returns `false` if the worker no longer owns the job.
    pub async fn heartbeat(&self, id: JobId, worker_id: &str) -> Result<bool, DbError> {
        Ok(!self
            .heartbeat_many(std::slice::from_ref(&id), worker_id)
            .await?
            .is_empty())
    }

    /// Extend the leases of several running jobs in one statement.
    ///
    /// Returns the ids the worker still owns. Ids missing from the result have
    /// been reaped or claimed by someone else.
    pub async fn heartbeat_many(
        &self,
        ids: &[JobId],
        worker_id: &str,
    ) -> Result<Vec<JobId>, DbError> {
        let ids = job_ids(ids);
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let renewed = sqlx::query_scalar::<_, i64>(
            r#"
            UPDATE jobs
            SET heartbeat_at = now()
            WHERE id = ANY($1)
              AND status = 'running'
              AND worker_id = $2
            RETURNING id
            "#,
        )
        .bind(&ids)
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(renewed.into_iter().map(JobId).collect())
    }

    /// Mark a running job as completed.
    ///
    /// Returns `false` if the worker no longer owns the job.
    pub async fn complete(&self, id: JobId, worker_id: &str) -> Result<bool, DbError> {
        Ok(!self
            .complete_many(std::slice::from_ref(&id), worker_id)
            .await?
            .is_empty())
    }

    /// Mark several running jobs as completed in one statement.
    ///
    /// Returns the ids that were still owned by `worker_id`; ids missing from
    /// the result lost their lease before the write landed.
    pub async fn complete_many(
        &self,
        ids: &[JobId],
        worker_id: &str,
    ) -> Result<Vec<JobId>, DbError> {
        let ids = job_ids(ids);
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let completed = sqlx::query_scalar::<_, i64>(
            r#"
            UPDATE jobs
            SET status = 'completed',
                completed_at = now(),
                last_error = NULL
            WHERE id = ANY($1)
              AND status = 'running'
              AND worker_id = $2
            RETURNING id
            "#,
        )
        .bind(&ids)
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(completed.into_iter().map(JobId).collect())
    }

    /// Return leased jobs that were never started to `pending` in one
    /// statement, unwinding the attempt the claim consumed.
    ///
    /// Returns the ids that were still owned by `worker_id`.
    pub async fn release_many(
        &self,
        ids: &[JobId],
        worker_id: &str,
    ) -> Result<Vec<JobId>, DbError> {
        let ids = job_ids(ids);
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let released = sqlx::query_scalar::<_, i64>(
            r#"
            UPDATE jobs
            SET status = 'pending',
                attempts = GREATEST(attempts - 1, 0),
                worker_id = NULL,
                claimed_at = NULL,
                heartbeat_at = NULL
            WHERE id = ANY($1)
              AND status = 'running'
              AND worker_id = $2
            RETURNING id
            "#,
        )
        .bind(&ids)
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(released.into_iter().map(JobId).collect())
    }

    /// Return a running job to `pending`, scheduled at `run_at`.
    ///
    /// Returns `false` if the worker no longer owns the job.
    pub async fn retry(
        &self,
        id: JobId,
        worker_id: &str,
        run_at: DateTime<Utc>,
        error: &str,
    ) -> Result<bool, DbError> {
        let result = sqlx::query(
            r#"
            UPDATE jobs
            SET status = 'pending',
                run_at = $3,
                worker_id = NULL,
                claimed_at = NULL,
                heartbeat_at = NULL,
                last_error = $4
            WHERE id = $1
              AND status = 'running'
              AND worker_id = $2
            "#,
        )
        .bind(id.0)
        .bind(worker_id)
        .bind(run_at)
        .bind(error)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// Mark a running job as permanently failed.
    ///
    /// Returns `false` if the worker no longer owns the job.
    pub async fn fail(&self, id: JobId, worker_id: &str, error: &str) -> Result<bool, DbError> {
        let result = sqlx::query(
            r#"
            UPDATE jobs
            SET status = 'failed',
                completed_at = now(),
                last_error = $3
            WHERE id = $1
              AND status = 'running'
              AND worker_id = $2
            "#,
        )
        .bind(id.0)
        .bind(worker_id)
        .bind(error)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// Move up to `limit` failed jobs back to `pending` with a fresh attempt
    /// budget, optionally limited to one `kind`.
    ///
    /// Returns the number of jobs requeued.
    pub async fn requeue_failed(&self, kind: Option<&str>, limit: i64) -> Result<u64, DbError> {
        if limit <= 0 {
            return Ok(0);
        }

        let requeued = sqlx::query_scalar::<_, i64>(
            r#"
            WITH picked AS (
                SELECT ctid
                FROM jobs
                WHERE status = 'failed'
                  AND ($1::text IS NULL OR kind = $1)
                ORDER BY completed_at, id
                FOR UPDATE SKIP LOCKED
                LIMIT $2
            ),
            updated AS (
                UPDATE jobs AS j
                SET status = 'pending',
                    attempts = 0,
                    run_at = now(),
                    worker_id = NULL,
                    claimed_at = NULL,
                    heartbeat_at = NULL,
                    completed_at = NULL,
                    last_error = NULL
                FROM picked
                WHERE j.ctid = picked.ctid
                RETURNING j.id
            ),
            notified AS MATERIALIZED (
                SELECT CASE
                    WHEN EXISTS (SELECT 1 FROM updated)
                    THEN pg_notify($3, '')
                END AS _done
            )
            SELECT count(updated.id)
            FROM notified
            LEFT JOIN updated ON true
            "#,
        )
        .bind(kind)
        .bind(limit)
        .bind(JOBS_READY_CHANNEL)
        .fetch_one(&self.pool)
        .await?;

        Ok(requeued.max(0) as u64)
    }

    /// Requeue or fail running jobs whose heartbeat is older than
    /// `stale_after`. Exhausted jobs move to `failed`; the rest go back to
    /// `pending`.
    pub async fn reap(&self, stale_after: Duration) -> Result<ReapStats, DbError> {
        let stats = sqlx::query_as::<_, ReapStats>(
            r#"
            WITH reaped AS (
                UPDATE jobs
                SET status = CASE
                        WHEN attempts >= max_attempts THEN 'failed'
                        ELSE 'pending'
                    END,
                    run_at = CASE
                        WHEN attempts >= max_attempts THEN run_at
                        ELSE now()
                    END,
                    completed_at = CASE
                        WHEN attempts >= max_attempts THEN now()
                        ELSE NULL
                    END,
                    worker_id = NULL,
                    claimed_at = NULL,
                    heartbeat_at = NULL,
                    last_error = 'worker heartbeat expired'
                WHERE status = 'running'
                  AND COALESCE(heartbeat_at, claimed_at) < now() - $1::interval
                RETURNING status
            )
            SELECT
                count(*) FILTER (WHERE status = 'pending') AS requeued,
                count(*) FILTER (WHERE status = 'failed') AS failed
            FROM reaped
            "#,
        )
        .bind(stale_after)
        .fetch_one(&self.pool)
        .await?;

        Ok(stats)
    }

    /// Fetch a single job by id.
    pub async fn get(&self, id: JobId) -> Result<Option<Job>, DbError> {
        let row = sqlx::query_as::<_, JobRow>("SELECT * FROM jobs WHERE id = $1")
            .bind(id.0)
            .fetch_optional(&self.pool)
            .await?;

        match row {
            Some(row) => Ok(Some(Job::try_from(row)?)),
            None => Ok(None),
        }
    }

    /// Count jobs by status.
    pub async fn stats(&self) -> Result<JobStats, DbError> {
        let stats = sqlx::query_as::<_, JobStats>(
            r#"
            SELECT
                count(*) FILTER (WHERE status = 'pending') AS pending,
                count(*) FILTER (WHERE status = 'running') AS running,
                count(*) FILTER (WHERE status = 'completed') AS completed,
                count(*) FILTER (WHERE status = 'failed') AS failed
            FROM jobs
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(stats)
    }
}

/// Sort and deduplicate job ids so multi-row `ANY($1)` updates acquire tuple
/// locks in a deterministic order.
fn job_ids(ids: &[JobId]) -> Vec<i64> {
    let mut out: Vec<i64> = ids.iter().map(|id| id.0).collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Convert a `chrono::Duration` to a plain day/microsecond [`PgInterval`].
fn duration_to_pg_interval(duration: Duration) -> Result<PgInterval, DbError> {
    const US_PER_DAY: i64 = 86_400_000_000;

    let total_us = duration
        .num_microseconds()
        .ok_or_else(|| DbError::UnsupportedInterval("interval out of range".to_owned()))?;
    let days = i32::try_from(total_us / US_PER_DAY)
        .map_err(|_| DbError::UnsupportedInterval("interval out of range".to_owned()))?;
    let microseconds = total_us % US_PER_DAY;

    Ok(PgInterval {
        months: 0,
        days,
        microseconds,
    })
}

/// Counts returned by [`PgJobs::reap`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct ReapStats {
    pub requeued: i64,
    pub failed: i64,
}

/// Current job counts by status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct JobStats {
    pub pending: i64,
    pub running: i64,
    pub completed: i64,
    pub failed: i64,
}

#[derive(sqlx::FromRow)]
struct JobRow {
    id: i64,
    status: String,
    kind: String,
    payload: serde_json::Value,
    attempts: i32,
    max_attempts: i32,
    run_at: DateTime<Utc>,
    claimed_at: Option<DateTime<Utc>>,
    heartbeat_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    timeout: PgInterval,
    worker_id: Option<String>,
    last_error: Option<String>,
    created_at: DateTime<Utc>,
}

impl TryFrom<JobRow> for Job {
    type Error = DbError;

    fn try_from(row: JobRow) -> Result<Self, Self::Error> {
        Ok(Self {
            id: JobId(row.id),
            status: row.status.parse()?,
            kind: row.kind,
            payload: row.payload,
            attempts: row.attempts,
            max_attempts: row.max_attempts,
            run_at: row.run_at,
            claimed_at: row.claimed_at,
            heartbeat_at: row.heartbeat_at,
            completed_at: row.completed_at,
            timeout: interval_to_duration(row.timeout)?,
            worker_id: row.worker_id,
            last_error: row.last_error,
            created_at: row.created_at,
        })
    }
}

/// Convert a Postgres `INTERVAL` into a duration.
///
/// Job timeouts are stored as plain intervals (no months), so a month
/// component means the row was written by something we do not understand.
fn interval_to_duration(interval: PgInterval) -> Result<Duration, DbError> {
    if interval.months != 0 {
        return Err(DbError::UnsupportedInterval(format!(
            "{} months cannot be represented as a duration",
            interval.months
        )));
    }

    Duration::try_days(i64::from(interval.days))
        .and_then(|duration| duration.checked_add(&Duration::microseconds(interval.microseconds)))
        .ok_or_else(|| DbError::UnsupportedInterval("interval out of range".to_owned()))
}
