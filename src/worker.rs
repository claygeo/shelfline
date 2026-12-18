//! A worker claims a job, reads the store, and ends the job one of three ways:
//! published, rejected (the data was wrong, retrying won't fix it), or put back
//! for later (the source had a bad moment).

use crate::collect::{CollectError, Collector};
use crate::db::{self, DbError, Outcome};
use sqlx::PgPool;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub owner: String,
    pub lease: Duration,
    pub backoff: Duration,
}

#[derive(Debug, Clone)]
pub enum Event {
    Published {
        store: String,
        attempt: i32,
    },
    Rejected {
        store: String,
        attempt: i32,
        reason: String,
    },
    Retrying {
        store: String,
        attempt: i32,
        error: String,
    },
    LeaseLost {
        store: String,
    },
}

/// Handle one claimed job end to end.
pub async fn run_job(
    pool: &PgPool,
    collector: &Collector,
    cfg: &WorkerConfig,
    job: &db::Claimed,
) -> Result<Event, DbError> {
    // Keep the lease alive while the collection runs.
    let renewer = {
        let (pool, owner, lease, id) = (pool.clone(), cfg.owner.clone(), cfg.lease, job.id);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(lease / 3).await;
                if !db::renew(&pool, id, &owner, lease).await.unwrap_or(false) {
                    break;
                }
            }
        })
    };
    let result = collector.collect(&job.store_id).await;
    renewer.abort();

    let store = job.store_id.clone();
    let attempt = job.attempts;
    let event = match result {
        Ok(menu) => match db::publish(pool, job.id, &cfg.owner, &menu).await {
            Ok(Outcome::Published { .. }) => Event::Published { store, attempt },
            Ok(Outcome::Rejected { reason, .. }) => Event::Rejected { store, attempt, reason },
            Err(DbError::LeaseLost(_)) => Event::LeaseLost { store },
            Err(e) => return Err(e),
        },
        Err(CollectError::Incomplete(reason)) => match db::reject(pool, job.id, &cfg.owner, &reason).await {
            Ok(_) => Event::Rejected { store, attempt, reason },
            Err(DbError::LeaseLost(_)) => Event::LeaseLost { store },
            Err(e) => return Err(e),
        },
        Err(CollectError::Transient(error)) => {
            match db::retry_later(pool, job.id, &cfg.owner, &error, cfg.backoff).await {
                Ok(()) => Event::Retrying { store, attempt, error },
                Err(DbError::LeaseLost(_)) => Event::LeaseLost { store },
                Err(e) => return Err(e),
            }
        }
    };
    Ok(event)
}

/// Work until no job for `slot` is queued or in flight.
pub async fn drain(pool: &PgPool, collector: &Collector, cfg: &WorkerConfig, slot: &str) -> anyhow::Result<Vec<Event>> {
    let mut events = Vec::new();
    loop {
        let jobs = db::claim(pool, &cfg.owner, cfg.lease, 1).await?;
        if let Some(job) = jobs.first() {
            events.push(run_job(pool, collector, cfg, job).await?);
            continue;
        }
        db::fail_exhausted(pool).await?;
        let open: i64 =
            sqlx::query_scalar("select count(*) from job where slot = $1 and status in ('queued', 'claimed')")
                .bind(slot)
                .fetch_one(pool)
                .await?;
        if open == 0 {
            return Ok(events);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
