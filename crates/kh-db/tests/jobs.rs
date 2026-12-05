use std::collections::HashSet;

use chrono::{Duration, Utc};
use kh_core::{Job, JobId, JobStatus, NewJob};
use kh_db::{Db, DbError, JOBS_READY_CHANNEL, PgJobs, ReapStats};
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgListener;

fn repo(pool: PgPool) -> PgJobs {
    Db::from_pool(pool).jobs()
}

async fn make_stale(pool: &PgPool, id: JobId) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET heartbeat_at = now() - interval '5 minutes' WHERE id = $1")
        .bind(id.0)
        .execute(pool)
        .await?;
    Ok(())
}

#[sqlx::test]
async fn enqueue_persists_defaults(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);

    let job = jobs
        .enqueue(&NewJob::new("send_email", json!({ "to": "a@b.c" })))
        .await?;

    assert_eq!(job.status, JobStatus::Pending);
    assert_eq!(job.kind, "send_email");
    assert_eq!(job.payload, json!({ "to": "a@b.c" }));
    assert_eq!(job.attempts, 0);
    assert_eq!(job.max_attempts, 3);
    assert_eq!(job.timeout, Duration::minutes(5));
    assert!(job.worker_id.is_none());
    assert!(job.completed_at.is_none());
    Ok(())
}

#[sqlx::test]
async fn claim_marks_running_and_increments_attempts(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let job = jobs.enqueue(&NewJob::new("work", json!({}))).await?;

    let claimed = jobs.claim("worker-a", 10).await?;

    assert_eq!(claimed.len(), 1);
    let claimed = &claimed[0] as &Job;
    assert_eq!(claimed.id, job.id);
    assert_eq!(claimed.status, JobStatus::Running);
    assert_eq!(claimed.attempts, 1);
    assert_eq!(claimed.worker_id.as_deref(), Some("worker-a"));
    assert!(claimed.claimed_at.is_some());
    assert!(claimed.heartbeat_at.is_some());
    Ok(())
}

#[sqlx::test]
async fn claim_skips_jobs_that_are_not_due(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);

    jobs.enqueue(&NewJob::new("later", json!({})).delay(Duration::hours(1)))
        .await?;

    assert!(jobs.claim("worker-a", 10).await?.is_empty());
    Ok(())
}

#[sqlx::test]
async fn concurrent_claims_are_disjoint(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);

    for i in 0..50 {
        jobs.enqueue(&NewJob::new("bulk", json!({ "i": i })))
            .await?;
    }

    let mut handles = Vec::new();
    for worker in 0..8 {
        let jobs = jobs.clone();
        handles.push(tokio::spawn(async move {
            jobs.claim(&format!("worker-{worker}"), 10).await
        }));
    }

    let mut ids = Vec::new();
    for handle in handles {
        let claimed = handle.await.expect("claim task panicked")?;
        ids.extend(claimed.into_iter().map(|job| job.id));
    }

    assert_eq!(ids.len(), 50);
    assert_eq!(ids.iter().copied().collect::<HashSet<_>>().len(), 50);
    Ok(())
}

#[sqlx::test]
async fn lease_is_owner_scoped(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let job = jobs.enqueue(&NewJob::new("work", json!({}))).await?;
    jobs.claim("worker-a", 1).await?;

    assert!(!jobs.heartbeat(job.id, "worker-b").await?);
    assert!(jobs.heartbeat(job.id, "worker-a").await?);

    assert!(!jobs.complete(job.id, "worker-b").await?);
    assert!(jobs.complete(job.id, "worker-a").await?);

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Completed);
    assert!(stored.completed_at.is_some());
    Ok(())
}

#[sqlx::test]
async fn retry_reschedules_and_clears_lease(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let job = jobs.enqueue(&NewJob::new("work", json!({}))).await?;
    jobs.claim("worker-a", 1).await?;

    let next_run = Utc::now() + Duration::hours(1);
    assert!(jobs.retry(job.id, "worker-a", next_run, "boom").await?);

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Pending);
    assert_eq!(stored.attempts, 1);
    assert!(stored.claimed_at.is_none());
    assert!(stored.heartbeat_at.is_none());
    assert!(stored.worker_id.is_none());
    assert_eq!(stored.last_error.as_deref(), Some("boom"));
    assert!(jobs.claim("worker-a", 10).await?.is_empty());
    Ok(())
}

#[sqlx::test]
async fn fail_marks_job_terminal(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let job = jobs.enqueue(&NewJob::new("work", json!({}))).await?;
    jobs.claim("worker-a", 1).await?;

    assert!(jobs.fail(job.id, "worker-a", "nope").await?);

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Failed);
    assert!(stored.completed_at.is_some());
    assert_eq!(stored.last_error.as_deref(), Some("nope"));
    Ok(())
}

#[sqlx::test]
async fn reap_requeues_stale_running_jobs(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool.clone());
    let job = jobs.enqueue(&NewJob::new("work", json!({}))).await?;
    jobs.claim("worker-a", 1).await?;

    make_stale(&pool, job.id).await?;

    let stats = jobs.reap(Duration::minutes(1)).await?;
    assert_eq!(
        stats,
        ReapStats {
            requeued: 1,
            failed: 0
        }
    );

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Pending);
    assert_eq!(stored.attempts, 1);
    Ok(())
}

#[sqlx::test]
async fn reap_fails_exhausted_jobs(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool.clone());
    let job = jobs
        .enqueue(&NewJob::new("work", json!({})).max_attempts(1))
        .await?;
    jobs.claim("worker-a", 1).await?;

    make_stale(&pool, job.id).await?;

    let stats = jobs.reap(Duration::minutes(1)).await?;
    assert_eq!(
        stats,
        ReapStats {
            requeued: 0,
            failed: 1
        }
    );

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Failed);
    assert!(stored.completed_at.is_some());
    assert_eq!(
        stored.last_error.as_deref(),
        Some("worker heartbeat expired")
    );
    Ok(())
}

#[sqlx::test]
async fn stats_counts_jobs_by_status(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);

    jobs.enqueue(&NewJob::new("a", json!({}))).await?;
    jobs.enqueue(&NewJob::new("b", json!({}))).await?;

    let claimed = jobs.claim("worker-a", 1).await?;
    jobs.fail(claimed[0].id, "worker-a", "boom").await?;

    let stats = jobs.stats().await?;
    assert_eq!(stats.pending, 1);
    assert_eq!(stats.running, 0);
    assert_eq!(stats.completed, 0);
    assert_eq!(stats.failed, 1);
    Ok(())
}

#[sqlx::test]
async fn requeue_failed_resets_attempts_and_schedules(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let job = jobs
        .enqueue(&NewJob::new("work", json!({})).max_attempts(1))
        .await?;
    jobs.claim("worker-a", 1).await?;
    jobs.fail(job.id, "worker-a", "boom").await?;

    assert_eq!(jobs.requeue_failed(None, 10).await?, 1);

    let stored = jobs.get(job.id).await?.expect("job exists");
    assert_eq!(stored.status, JobStatus::Pending);
    assert_eq!(stored.attempts, 0);
    assert!(stored.claimed_at.is_none());
    assert!(stored.heartbeat_at.is_none());
    assert!(stored.completed_at.is_none());
    assert!(stored.worker_id.is_none());
    assert!(stored.last_error.is_none());
    Ok(())
}

#[sqlx::test]
async fn requeue_failed_can_filter_by_kind(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let email = jobs
        .enqueue(&NewJob::new("email", json!({})).max_attempts(1))
        .await?;
    let resize = jobs
        .enqueue(&NewJob::new("resize", json!({})).max_attempts(1))
        .await?;
    jobs.claim("worker-a", 10).await?;
    jobs.fail(email.id, "worker-a", "boom").await?;
    jobs.fail(resize.id, "worker-a", "boom").await?;

    assert_eq!(jobs.requeue_failed(Some("email"), 10).await?, 1);

    assert_eq!(
        jobs.get(email.id).await?.expect("job exists").status,
        JobStatus::Pending
    );
    assert_eq!(
        jobs.get(resize.id).await?.expect("job exists").status,
        JobStatus::Failed
    );
    Ok(())
}

#[sqlx::test]
async fn enqueue_notifies_listeners(pool: PgPool) -> Result<(), DbError> {
    let mut listener = PgListener::connect_with(&pool).await?;
    listener.listen(JOBS_READY_CHANNEL).await?;

    let jobs = repo(pool);
    jobs.enqueue(&NewJob::new("notify", json!({}))).await?;

    let notification = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv())
        .await
        .expect("timed out waiting for notification")?;
    assert_eq!(notification.channel(), JOBS_READY_CHANNEL);
    Ok(())
}

#[sqlx::test]
async fn complete_many_only_touches_owned_jobs(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let mine = jobs.claim("worker-a", 2).await?;
    let other = jobs.enqueue(&NewJob::new("work", json!({}))).await?;
    jobs.claim("worker-b", 10).await?;

    let mut ids: Vec<JobId> = mine.iter().map(|job| job.id).collect();
    ids.push(other.id);

    let completed = jobs.complete_many(&ids, "worker-a").await?;
    assert_eq!(
        completed
            .into_iter()
            .collect::<std::collections::HashSet<_>>(),
        mine.iter().map(|job| job.id).collect()
    );

    for job in mine {
        assert_eq!(
            jobs.get(job.id).await?.expect("job exists").status,
            JobStatus::Completed
        );
    }
    assert_eq!(
        jobs.get(other.id).await?.expect("job exists").status,
        JobStatus::Running
    );
    Ok(())
}

#[sqlx::test]
async fn heartbeat_many_reports_lost_leases(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let claimed = jobs.claim("worker-a", 2).await?;
    let ids: Vec<JobId> = claimed.iter().map(|job| job.id).collect();

    assert_eq!(jobs.heartbeat_many(&ids, "worker-b").await?.len(), 0);
    assert_eq!(
        jobs.heartbeat_many(&ids, "worker-a").await?.len(),
        ids.len()
    );
    Ok(())
}

#[sqlx::test]
async fn release_many_refunds_unstarted_attempts(pool: PgPool) -> Result<(), DbError> {
    let jobs = repo(pool);
    let claimed = jobs.claim("worker-a", 2).await?;
    let ids: Vec<JobId> = claimed.iter().map(|job| job.id).collect();

    assert_eq!(jobs.release_many(&ids, "worker-a").await?.len(), ids.len());

    for id in &ids {
        let stored = jobs.get(*id).await?.expect("job exists");
        assert_eq!(stored.status, JobStatus::Pending);
        assert_eq!(stored.attempts, 0);
        assert!(stored.worker_id.is_none());
        assert!(stored.claimed_at.is_none());
        assert!(stored.heartbeat_at.is_none());
    }

    let reclaimed = jobs.claim("worker-b", 10).await?;
    assert_eq!(reclaimed.len(), ids.len());
    assert!(reclaimed.iter().all(|job| job.attempts == 1));
    Ok(())
}

#[sqlx::test]
async fn enqueue_many_persists_and_notifies_once(pool: PgPool) -> Result<(), DbError> {
    let mut listener = PgListener::connect_with(&pool).await?;
    listener.listen(JOBS_READY_CHANNEL).await?;

    let jobs = repo(pool);
    let batch = vec![
        NewJob::new("email", json!({ "i": 1 })).max_attempts(5),
        NewJob::new("resize", json!({ "i": 2 })).timeout(Duration::minutes(2)),
    ];

    let inserted = jobs.enqueue_many(&batch).await?;
    assert_eq!(inserted.len(), 2);
    assert_eq!(inserted[0].kind, "email");
    assert_eq!(inserted[0].max_attempts, 5);
    assert_eq!(inserted[0].status, JobStatus::Pending);
    assert_eq!(inserted[1].kind, "resize");
    assert_eq!(inserted[1].timeout, Duration::minutes(2));

    let notification = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv())
        .await
        .expect("timed out waiting for batch notification")?;
    assert_eq!(notification.channel(), JOBS_READY_CHANNEL);

    let extra = tokio::time::timeout(std::time::Duration::from_millis(100), listener.recv()).await;
    assert!(extra.is_err(), "expected at most one NOTIFY per batch");
    Ok(())
}

#[sqlx::test]
async fn delayed_enqueue_does_not_notify_immediately(pool: PgPool) -> Result<(), DbError> {
    let mut listener = PgListener::connect_with(&pool).await?;
    listener.listen(JOBS_READY_CHANNEL).await?;

    let jobs = repo(pool);
    jobs.enqueue(&NewJob::new("later", json!({})).delay(Duration::hours(1)))
        .await?;

    let single = tokio::time::timeout(std::time::Duration::from_millis(120), listener.recv()).await;
    assert!(
        single.is_err(),
        "delayed enqueue should not fire immediate NOTIFY"
    );

    jobs.enqueue_many(&[
        NewJob::new("later_a", json!({})).delay(Duration::hours(1)),
        NewJob::new("later_b", json!({})).delay(Duration::hours(2)),
    ])
    .await?;

    let batch = tokio::time::timeout(std::time::Duration::from_millis(120), listener.recv()).await;
    assert!(
        batch.is_err(),
        "all-delayed enqueue_many should not fire immediate NOTIFY"
    );
    Ok(())
}
