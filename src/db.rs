//! Postgres is the queue, the store and the lock. One service to back up,
//! and every piece of state is visible in plain SQL.

use crate::collect::Menu;
use crate::market::Market;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Executor, Row};
use std::collections::BTreeMap;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DbError {
    /// This worker no longer holds the job. Whatever it was about to write
    /// is stale, and another worker may already have written the real result.
    #[error("lease lost on job {0}")]
    LeaseLost(i64),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
}

pub async fn connect(url: &str, schema: Option<&str>) -> anyhow::Result<PgPool> {
    let schema = schema.map(str::to_string);
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .after_connect(move |conn, _| {
            let schema = schema.clone();
            Box::pin(async move {
                if let Some(s) = schema {
                    conn.execute(format!("create schema if not exists {s}; set search_path to {s}").as_str())
                        .await?;
                }
                Ok(())
            })
        })
        .connect(url)
        .await?;
    Ok(pool)
}

pub async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(include_str!("../migrations/0001_init.sql"))
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn upsert_stores(pool: &PgPool, market: &Market) -> anyhow::Result<()> {
    for s in market.stores.values() {
        sqlx::query("insert into store (id, chain) values ($1, $2) on conflict (id) do nothing")
            .bind(&s.id)
            .bind(s.chain)
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// Queue one collection job per store for `slot`. Idempotent: ticking twice,
/// restarting mid-tick or running two schedulers cannot double-book a slot.
pub async fn schedule(pool: &PgPool, slot: &str) -> anyhow::Result<u64> {
    let r = sqlx::query(
        "insert into job (store_id, kind, slot)
         select id, 'collect', $1 from store
         on conflict (store_id, kind, slot) do nothing",
    )
    .bind(slot)
    .execute(pool)
    .await?;
    Ok(r.rows_affected())
}

#[derive(Debug, Clone)]
pub struct Claimed {
    pub id: i64,
    pub store_id: String,
    pub slot: String,
    pub attempts: i32,
}

/// Claim up to `limit` due jobs. `FOR UPDATE SKIP LOCKED` lets any number of
/// workers claim concurrently without ever taking the same row. A job whose
/// lease expired (its worker died) is claimable again, so nothing is stranded.
pub async fn claim(pool: &PgPool, owner: &str, lease: Duration, limit: i64) -> Result<Vec<Claimed>, DbError> {
    let rows = sqlx::query(
        "update job set status = 'claimed', lease_owner = $1,
                lease_until = now() + make_interval(secs => $2), attempts = attempts + 1
         where id in (
             select id from job
             where attempts < max_attempts
               and ((status = 'queued' and due_at <= now())
                 or (status = 'claimed' and lease_until < now()))
             order by due_at, id
             for update skip locked
             limit $3)
         returning id, store_id, slot, attempts",
    )
    .bind(owner)
    .bind(lease.as_secs_f64())
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| Claimed {
            id: r.get("id"),
            store_id: r.get("store_id"),
            slot: r.get("slot"),
            attempts: r.get("attempts"),
        })
        .collect())
}

/// Extend a lease we still hold. Returns false if it was lost.
pub async fn renew(pool: &PgPool, job_id: i64, owner: &str, lease: Duration) -> Result<bool, DbError> {
    let r = sqlx::query(
        "update job set lease_until = now() + make_interval(secs => $3)
         where id = $1 and lease_owner = $2 and status = 'claimed' and lease_until >= now()",
    )
    .bind(job_id)
    .bind(owner)
    .bind(lease.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// Put a job back after a transient failure, with backoff. Out of attempts: failed.
pub async fn retry_later(pool: &PgPool, job_id: i64, owner: &str, err: &str, backoff: Duration) -> Result<(), DbError> {
    let r = sqlx::query(
        "update job set
             status = case when attempts >= max_attempts then 'failed' else 'queued' end,
             outcome = case when attempts >= max_attempts then 'gave_up' else null end,
             due_at = now() + make_interval(secs => $4),
             lease_owner = null, lease_until = null, last_error = $3
         where id = $1 and lease_owner = $2 and status = 'claimed'",
    )
    .bind(job_id)
    .bind(owner)
    .bind(err)
    .bind(backoff.as_secs_f64())
    .execute(pool)
    .await?;
    if r.rows_affected() == 0 {
        return Err(DbError::LeaseLost(job_id));
    }
    Ok(())
}

/// Expired leases with no attempts left will never be claimed again; mark them.
pub async fn fail_exhausted(pool: &PgPool) -> Result<u64, DbError> {
    let r = sqlx::query(
        "update job set status = 'failed', outcome = 'gave_up', last_error = coalesce(last_error, 'lease expired')
         where status = 'claimed' and lease_until < now() and attempts >= max_attempts",
    )
    .execute(pool)
    .await?;
    Ok(r.rows_affected())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Published { run_id: i64 },
    Rejected { run_id: i64, reason: String },
}

/// A category that had at least this many items last time is checked for collapse.
const SHAPE_MIN_BASELINE: i64 = 10;

/// Compare a new menu's shape with the store's current published snapshot.
/// A menu can be internally consistent (totals add up) and still be wrong:
/// the source simply stopped returning most of a category. Only history shows it.
pub fn shape_violation(previous: &BTreeMap<String, i64>, next: &BTreeMap<String, i64>) -> Option<String> {
    for (cat, &before) in previous {
        if before < SHAPE_MIN_BASELINE {
            continue;
        }
        let after = next.get(cat).copied().unwrap_or(0);
        if after * 2 < before {
            return Some(format!(
                "category {cat:?} fell from {before} to {after} items since the last published run"
            ));
        }
    }
    None
}

/// Lock the job row and confirm we still own it. Every write that ends a job
/// goes through this fence, so a worker that stalled past its lease cannot
/// overwrite the result of the worker that took over.
async fn fence(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, job_id: i64, owner: &str) -> Result<String, DbError> {
    let row = sqlx::query(
        "select store_id from job
         where id = $1 and lease_owner = $2 and status = 'claimed' and lease_until >= now()
         for update",
    )
    .bind(job_id)
    .bind(owner)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|r| r.get("store_id")).ok_or(DbError::LeaseLost(job_id))
}

/// Write a run and, if it passes the shape check, move the store's head to it.
/// All in one transaction: readers see the old snapshot or the new one, never half.
pub async fn publish(pool: &PgPool, job_id: i64, owner: &str, menu: &Menu) -> Result<Outcome, DbError> {
    let mut tx = pool.begin().await?;
    let store_id = fence(&mut tx, job_id, owner).await?;

    let previous: BTreeMap<String, i64> = sqlx::query(
        "select s.category, s.item_count from store_head h join run_shape s on s.run_id = h.run_id where h.store_id = $1",
    )
    .bind(&store_id)
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .map(|r| (r.get("category"), r.get("item_count")))
    .collect();

    if let Some(reason) = shape_violation(&previous, &menu.shape) {
        let run_id = insert_run(
            &mut tx,
            &store_id,
            job_id,
            "rejected",
            Some(&reason),
            menu.observations.len(),
        )
        .await?;
        finish_job(&mut tx, job_id, "rejected").await?;
        tx.commit().await?;
        return Ok(Outcome::Rejected { run_id, reason });
    }

    let run_id = insert_run(&mut tx, &store_id, job_id, "published", None, menu.observations.len()).await?;
    let o = &menu.observations;
    sqlx::query(
        "insert into observation (run_id, sku, category, name, regular_cents, price_cents, price_kind)
         select $1, * from unnest($2::text[], $3::text[], $4::text[], $5::bigint[], $6::bigint[], $7::text[])",
    )
    .bind(run_id)
    .bind(o.iter().map(|x| x.sku.clone()).collect::<Vec<_>>())
    .bind(o.iter().map(|x| x.category.clone()).collect::<Vec<_>>())
    .bind(o.iter().map(|x| x.name.clone()).collect::<Vec<_>>())
    .bind(o.iter().map(|x| x.regular_cents).collect::<Vec<_>>())
    .bind(o.iter().map(|x| x.price_cents).collect::<Vec<_>>())
    .bind(o.iter().map(|x| x.kind.as_str().to_string()).collect::<Vec<_>>())
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "insert into run_shape (run_id, category, item_count) select $1, * from unnest($2::text[], $3::bigint[])",
    )
    .bind(run_id)
    .bind(menu.shape.keys().cloned().collect::<Vec<_>>())
    .bind(menu.shape.values().copied().collect::<Vec<_>>())
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "insert into store_head (store_id, run_id) values ($1, $2)
         on conflict (store_id) do update set run_id = excluded.run_id, moved_at = now()",
    )
    .bind(&store_id)
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    finish_job(&mut tx, job_id, "published").await?;
    tx.commit().await?;
    Ok(Outcome::Published { run_id })
}

/// Record a run the collector refused. The head does not move.
pub async fn reject(pool: &PgPool, job_id: i64, owner: &str, reason: &str) -> Result<Outcome, DbError> {
    let mut tx = pool.begin().await?;
    let store_id = fence(&mut tx, job_id, owner).await?;
    let run_id = insert_run(&mut tx, &store_id, job_id, "rejected", Some(reason), 0).await?;
    finish_job(&mut tx, job_id, "rejected").await?;
    tx.commit().await?;
    Ok(Outcome::Rejected {
        run_id,
        reason: reason.to_string(),
    })
}

async fn insert_run(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store_id: &str,
    job_id: i64,
    status: &str,
    reason: Option<&str>,
    items: usize,
) -> Result<i64, DbError> {
    let id = sqlx::query_scalar(
        "insert into run (store_id, job_id, status, reason, item_count) values ($1, $2, $3, $4, $5) returning id",
    )
    .bind(store_id)
    .bind(job_id)
    .bind(status)
    .bind(reason)
    .bind(items as i32)
    .fetch_one(&mut **tx)
    .await?;
    Ok(id)
}

async fn finish_job(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, job_id: i64, outcome: &str) -> Result<(), DbError> {
    sqlx::query("update job set status = 'done', outcome = $2, lease_owner = null, lease_until = null where id = $1")
        .bind(job_id)
        .bind(outcome)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub async fn head_run(pool: &PgPool, store_id: &str) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar("select run_id from store_head where store_id = $1")
        .bind(store_id)
        .fetch_optional(pool)
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(pairs: &[(&str, i64)]) -> BTreeMap<String, i64> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[test]
    fn collapse_is_caught_and_normal_churn_is_not() {
        let before = shape(&[("dairy", 60), ("bakery", 40), ("frozen", 6)]);
        assert_eq!(
            shape_violation(&before, &shape(&[("dairy", 55), ("bakery", 41), ("frozen", 6)])),
            None
        );
        assert!(shape_violation(&before, &shape(&[("dairy", 18), ("bakery", 40), ("frozen", 6)])).is_some());
        assert!(
            shape_violation(&before, &shape(&[("bakery", 40), ("frozen", 6)])).is_some(),
            "a vanished category counts"
        );
        // Tiny categories are too noisy to judge.
        assert_eq!(
            shape_violation(&before, &shape(&[("dairy", 60), ("bakery", 40), ("frozen", 1)])),
            None
        );
        // First run: nothing to compare against.
        assert_eq!(shape_violation(&BTreeMap::new(), &shape(&[("dairy", 1)])), None);
    }
}
