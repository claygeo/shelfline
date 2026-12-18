//! Each test injects one failure a real pipeline meets and checks the
//! invariant that is supposed to survive it. They need a Postgres:
//! `DATABASE_URL=postgres://... cargo test`. Every test gets its own schema.

use shelfline::collect::Collector;
use shelfline::db::{self, DbError, Outcome};
use shelfline::market::Market;
use shelfline::mock::{Fault, MockRetailer};
use shelfline::worker::{self, WorkerConfig};
use sqlx::PgPool;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

static COUNTER: AtomicU32 = AtomicU32::new(0);

struct Env {
    pool: PgPool,
    mock: MockRetailer,
    base_url: String,
    stores: Vec<String>,
}

async fn env(chains: usize, stores_per_chain: usize) -> Env {
    let url = std::env::var("DATABASE_URL").expect("set DATABASE_URL to a Postgres you can create schemas in");
    let schema = format!("t_{}_{}", std::process::id(), COUNTER.fetch_add(1, Ordering::SeqCst));
    let pool = db::connect(&url, Some(&schema)).await.unwrap();
    db::migrate(&pool).await.unwrap();
    let market = Market::generate(11, chains, stores_per_chain);
    db::upsert_stores(&pool, &market).await.unwrap();
    let stores = market.stores.keys().cloned().collect();
    let mock = MockRetailer::new(market);
    let base_url = mock.clone().serve().await.unwrap();
    Env {
        pool,
        mock,
        base_url,
        stores,
    }
}

fn cfg(owner: &str) -> WorkerConfig {
    WorkerConfig {
        owner: owner.into(),
        lease: Duration::from_secs(30),
        backoff: Duration::from_millis(20),
    }
}

impl Env {
    async fn cycle(&self, slot: &str) {
        db::schedule(&self.pool, slot).await.unwrap();
        worker::drain(&self.pool, &Collector::new(&self.base_url), &cfg("w"), slot)
            .await
            .unwrap();
    }

    async fn head(&self, store: &str) -> Option<i64> {
        db::head_run(&self.pool, store).await.unwrap()
    }

    async fn last_reason(&self, store: &str) -> Option<String> {
        sqlx::query_scalar("select reason from run where store_id = $1 order by id desc limit 1")
            .bind(store)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn a_second_scheduler_tick_books_nothing() {
    let e = env(1, 5).await;
    assert_eq!(db::schedule(&e.pool, "s1").await.unwrap(), 5);
    assert_eq!(db::schedule(&e.pool, "s1").await.unwrap(), 0);
    let total: i64 = sqlx::query_scalar("select count(*) from job")
        .fetch_one(&e.pool)
        .await
        .unwrap();
    assert_eq!(total, 5);
}

#[tokio::test]
async fn concurrent_workers_never_claim_the_same_job() {
    let e = env(2, 25).await;
    db::schedule(&e.pool, "s1").await.unwrap();
    let mut handles = Vec::new();
    for w in 0..8 {
        let pool = e.pool.clone();
        handles.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            loop {
                let got = db::claim(&pool, &format!("w{w}"), Duration::from_secs(30), 3)
                    .await
                    .unwrap();
                if got.is_empty() {
                    return mine;
                }
                mine.extend(got.into_iter().map(|j| j.id));
            }
        }));
    }
    let mut all = Vec::new();
    for h in handles {
        all.extend(h.await.unwrap());
    }
    let unique: HashSet<_> = all.iter().collect();
    assert_eq!(all.len(), 50, "every job claimed");
    assert_eq!(unique.len(), 50, "no job claimed twice");
}

#[tokio::test]
async fn a_crashed_workers_job_is_reclaimed_and_the_stale_worker_cannot_publish() {
    let e = env(1, 1).await;
    db::schedule(&e.pool, "s1").await.unwrap();
    let short = Duration::from_millis(500);

    // Worker A claims, then stalls past its lease (a GC pause, a hung socket, a dead box).
    let a = db::claim(&e.pool, "A", short, 1).await.unwrap().remove(0);
    let collector = Collector::new(&e.base_url);
    let menu_a = collector.collect(&a.store_id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Worker B finds the expired lease and takes the job over.
    let b = db::claim(&e.pool, "B", Duration::from_secs(30), 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(b.id, a.id);
    assert_eq!(b.attempts, 2);

    // A wakes up and tries to publish what it read. The fence refuses it.
    let err = db::publish(&e.pool, a.id, "A", &menu_a).await.unwrap_err();
    assert!(matches!(err, DbError::LeaseLost(_)));

    let menu_b = collector.collect(&b.store_id).await.unwrap();
    let Outcome::Published { run_id } = db::publish(&e.pool, b.id, "B", &menu_b).await.unwrap() else {
        panic!("B should publish")
    };
    assert_eq!(e.head(&b.store_id).await, Some(run_id));
    let runs: i64 = sqlx::query_scalar("select count(*) from run")
        .fetch_one(&e.pool)
        .await
        .unwrap();
    assert_eq!(runs, 1, "only the live owner wrote a run");
}

#[tokio::test]
async fn an_empty_200_category_is_rejected_and_readers_keep_the_last_good_snapshot() {
    let e = env(1, 2).await;
    e.cycle("s1").await;
    let store = &e.stores[0];
    let before = e.head(store).await.unwrap();

    e.mock.set_fault(store, Fault::EmptyCategory("dairy".into()));
    e.cycle("s2").await;

    assert_eq!(e.head(store).await, Some(before), "head must not move");
    assert!(e.last_reason(store).await.unwrap().contains("returned 0 items"));
    assert_ne!(e.head(&e.stores[1]).await, Some(before), "healthy store still advanced");
}

#[tokio::test]
async fn a_missing_last_page_is_rejected() {
    let e = env(1, 1).await;
    e.cycle("s1").await;
    let store = &e.stores[0];
    let before = e.head(store).await;
    e.mock.set_fault(store, Fault::TruncatedPagination);
    e.cycle("s2").await;
    assert_eq!(e.head(store).await, before);
    assert!(e.last_reason(store).await.unwrap().contains("promised"));
}

#[tokio::test]
async fn a_consistent_but_collapsed_category_is_caught_by_history() {
    let e = env(1, 1).await;
    let store = e.stores[0].clone();

    // On a first run there is no history, so the collapse would publish.
    // That is the honest limit of a shape check; the test documents it.
    e.cycle("s1").await;
    let before = e.head(&store).await;

    e.mock.set_fault(&store, Fault::CategoryCollapse("produce".into()));
    // The collector alone accepts it: every total agrees.
    assert!(Collector::new(&e.base_url).collect(&store).await.is_ok());
    e.cycle("s2").await;
    assert_eq!(e.head(&store).await, before);
    assert!(e.last_reason(&store).await.unwrap().contains("fell from"));
}

#[tokio::test]
async fn transient_errors_retry_with_backoff_then_give_up() {
    let e = env(1, 2).await;
    e.mock.set_fault(&e.stores[0], Fault::Flaky(2));
    e.mock.set_fault(&e.stores[1], Fault::Flaky(100));
    e.cycle("s1").await;

    assert!(e.head(&e.stores[0]).await.is_some(), "recovered on attempt 3");
    assert_eq!(e.head(&e.stores[1]).await, None, "never published");
    let (status, outcome, attempts): (String, Option<String>, i32) =
        sqlx::query_as("select status, outcome, attempts from job where store_id = $1")
            .bind(&e.stores[1])
            .fetch_one(&e.pool)
            .await
            .unwrap();
    assert_eq!(
        (status.as_str(), outcome.as_deref(), attempts),
        ("failed", Some("gave_up"), 4)
    );
}

#[tokio::test]
async fn published_snapshots_cannot_be_edited() {
    let e = env(1, 1).await;
    e.cycle("s1").await;
    let upd = sqlx::query("update observation set price_cents = price_cents + 1")
        .execute(&e.pool)
        .await;
    assert!(upd.unwrap_err().to_string().contains("immutable"));
    let del = sqlx::query("delete from run").execute(&e.pool).await;
    assert!(del.unwrap_err().to_string().contains("immutable"));
}

#[tokio::test]
async fn readers_see_whole_snapshots_only() {
    let e = env(1, 3).await;
    e.cycle("s1").await;
    e.cycle("s2").await;
    for s in &e.stores {
        let (visible, promised): (i64, i32) = sqlx::query_as(
            "select (select count(*) from current_price where store_id = $1),
                    (select r.item_count from store_head h join run r on r.id = h.run_id where h.store_id = $1)",
        )
        .bind(s)
        .fetch_one(&e.pool)
        .await
        .unwrap();
        assert_eq!(visible, promised as i64, "{s}");
    }
}
