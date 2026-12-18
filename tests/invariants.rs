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

static CLEANUP: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

/// Drop schemas left behind by earlier test runs (every `t_<pid>_<n>` but ours).
async fn clean_old_schemas(url: &str) {
    let admin = db::connect(url, None).await.unwrap();
    let ours = format!("t_{}_", std::process::id());
    let old: Vec<String> = sqlx::query_scalar(
        "select nspname from pg_namespace where nspname ~ '^t_[0-9]+_[0-9]+$' and left(nspname, length($1)) <> $1",
    )
    .bind(&ours)
    .fetch_all(&admin)
    .await
    .unwrap();
    for s in old {
        sqlx::query(&format!("drop schema if exists {s} cascade"))
            .execute(&admin)
            .await
            .unwrap();
    }
}

async fn env(chains: usize, stores_per_chain: usize) -> Env {
    let url = std::env::var("DATABASE_URL").expect("set DATABASE_URL to a Postgres you can create schemas in");
    CLEANUP.get_or_init(|| clean_old_schemas(&url)).await;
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
async fn a_crashed_workers_job_is_reclaimed_and_the_stale_worker_cannot_publish_even_with_the_same_name() {
    let e = env(1, 1).await;
    db::schedule(&e.pool, "s1").await.unwrap();
    let short = Duration::from_millis(500);

    // Two processes running the same worker config, so the same owner name.
    // Worker A claims, then stalls past its lease (a GC pause, a hung socket, a dead box).
    let a = db::claim(&e.pool, "w", short, 1).await.unwrap().remove(0);
    let collector = Collector::new(&e.base_url);
    let catalog_a = collector.collect(&a.store_id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Worker B finds the expired lease and takes the job over.
    let b = db::claim(&e.pool, "w", Duration::from_secs(30), 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(b.id, a.id);
    assert_eq!(b.attempts, 2);

    // A wakes up and tries to publish what it read. Same owner name, but its
    // fencing token (attempt 1) is stale, so the fence refuses it.
    let err = db::publish(&e.pool, &a, "w", &catalog_a).await.unwrap_err();
    assert!(matches!(err, DbError::LeaseLost(_)));

    let catalog_b = collector.collect(&b.store_id).await.unwrap();
    let Outcome::Published { run_id } = db::publish(&e.pool, &b, "w", &catalog_b).await.unwrap() else {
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
    assert!(e
        .last_reason(&store)
        .await
        .unwrap()
        .contains("recent published runs had up to"));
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
    let trunc = sqlx::query("truncate observation cascade").execute(&e.pool).await;
    assert!(trunc.unwrap_err().to_string().contains("immutable"));
    let shape = sqlx::query("update run_shape set item_count = 0")
        .execute(&e.pool)
        .await;
    assert!(shape.unwrap_err().to_string().contains("immutable"));
}

#[tokio::test]
async fn readers_see_whole_snapshots_only() {
    let e = env(1, 3).await;
    e.cycle("s1").await;
    // A reader checks every store, as fast as it can, while three more cycles
    // publish underneath it. A half-written snapshot would show up as a head
    // whose visible rows don't match the run's item count.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let (pool, stop) = (e.pool.clone(), stop.clone());
        tokio::spawn(async move {
            let mut reads = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let bad: i64 = sqlx::query_scalar(
                    "select count(*) from (
                         select h.store_id
                         from store_head h join run r on r.id = h.run_id
                         left join observation o on o.run_id = h.run_id
                         group by h.store_id, r.item_count
                         having count(o.sku) <> r.item_count) x",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(bad, 0, "a reader saw a partial snapshot");
                reads += 1;
            }
            reads
        })
    };
    for slot in ["s2", "s3", "s4"] {
        e.cycle(slot).await;
    }
    stop.store(true, Ordering::Relaxed);
    assert!(reader.await.unwrap() > 0);
}

#[tokio::test]
async fn the_head_never_moves_backwards() {
    let e = env(1, 1).await;
    db::schedule(&e.pool, "older").await.unwrap();
    db::schedule(&e.pool, "newer").await.unwrap();
    let mut jobs = db::claim(&e.pool, "w", Duration::from_secs(30), 2).await.unwrap();
    jobs.sort_by_key(|j| j.id);
    let (older, newer) = (jobs[0].clone(), jobs[1].clone());
    let c = Collector::new(&e.base_url);
    let catalog = c.collect(&e.stores[0]).await.unwrap();

    // The newer slot's job finishes first; the older one arrives late.
    let Outcome::Published { run_id } = db::publish(&e.pool, &newer, "w", &catalog).await.unwrap() else {
        panic!("newer should publish")
    };
    let late = db::publish(&e.pool, &older, "w", &catalog).await.unwrap();
    assert!(matches!(late, Outcome::Rejected { ref reason, .. } if reason.starts_with("superseded")));
    assert_eq!(e.head(&e.stores[0]).await, Some(run_id));
}

#[tokio::test]
async fn a_collapse_stays_refused_on_every_cycle() {
    // Rejected runs never become the baseline: the shape check compares with
    // the largest count in recent *published* runs, so a broken category
    // can't make itself the new normal by being refused once.
    let e = env(1, 1).await;
    let store = e.stores[0].clone();
    e.cycle("s1").await;
    let good = e.head(&store).await;
    e.mock.set_fault(&store, Fault::CategoryCollapse("produce".into()));
    e.cycle("s2").await;
    e.cycle("s3").await;
    let rejected: i64 = sqlx::query_scalar("select count(*) from run where store_id = $1 and status = 'rejected'")
        .bind(&store)
        .fetch_one(&e.pool)
        .await
        .unwrap();
    assert_eq!(rejected, 2);
    assert_eq!(e.head(&store).await, good);
}
