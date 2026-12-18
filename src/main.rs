use anyhow::Context;
use clap::Parser;
use shelfline::collect::Collector;
use shelfline::market::Market;
use shelfline::mock::{Fault, MockRetailer};
use shelfline::worker::{self, Event, WorkerConfig};
use shelfline::{audit, db};
use sqlx::{PgPool, Row};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Run two collection cycles over a fictional grocery market, the second one
/// with injected faults, then audit what was published.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 4)]
    chains: usize,
    #[arg(long, default_value_t = 6)]
    stores_per_chain: usize,
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Postgres schema the demo owns. Dropped and recreated on every run.
    #[arg(long, default_value = "shelfline_demo")]
    schema: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let admin = db::connect(&args.database_url, None)
        .await
        .context("connecting to Postgres")?;
    anyhow::ensure!(
        db::valid_schema(&args.schema),
        "--schema must be a plain lowercase identifier other than public"
    );
    anyhow::ensure!(
        args.chains * args.stores_per_chain >= 24,
        "the demo injects faults across 24 stores; use at least 24"
    );
    sqlx::query(&format!("drop schema if exists {} cascade", args.schema))
        .execute(&admin)
        .await?;
    let pool = db::connect(&args.database_url, Some(&args.schema)).await?;
    db::migrate(&pool).await?;

    let market = Market::generate(args.seed, args.chains, args.stores_per_chain);
    println!(
        "market: {} fictional stores across {} chains, {} listings\n",
        market.stores.len(),
        args.chains,
        market.item_count()
    );
    db::upsert_stores(&pool, &market).await?;
    let stores: Vec<String> = market.stores.keys().cloned().collect();
    let mock = MockRetailer::new(market);
    let base_url = mock.clone().serve().await?;

    // Cycle 1: a clean read of every store.
    println!("== cycle 1: clean");
    let events = cycle(&pool, &base_url, "cycle-1", args.workers).await?;
    report_cycle(&pool, &events).await?;

    // Cycle 2: the same market, with real-world faults injected.
    let faults: Vec<(String, Fault)> = vec![
        (stores[1].clone(), Fault::EmptyCategory("dairy".into())),
        (stores[7].clone(), Fault::TruncatedPagination),
        (stores[13].clone(), Fault::Flaky(2)),
        (stores[19].clone(), Fault::CategoryCollapse("produce".into())),
        (stores[22].clone(), Fault::PriceDrift),
    ];
    for (s, f) in &faults {
        mock.set_fault(s, f.clone());
    }
    let heads_before = heads(&pool).await?;
    println!("\n== cycle 2: faults injected");
    let events = cycle(&pool, &base_url, "cycle-2", args.workers).await?;
    report_cycle(&pool, &events).await?;
    let heads_after = heads(&pool).await?;

    println!();
    for (s, f) in &faults {
        let head = if heads_before.get(s) == heads_after.get(s) {
            "the previous good snapshot, unchanged"
        } else {
            "the new snapshot"
        };
        println!("{s}  fault: {}", fault_name(f));
        println!("        did:   {}", describe(&events, s));
        println!("        readers see {head}");
    }

    // Audit: compare a sample of published prices with each item's product page.
    let collector = Collector::new(&base_url);
    let report = audit::run(&pool, &collector, 40, args.seed).await?;
    println!(
        "\n== audit: {} of {} sampled direct prices match the product page to the cent, Wilson 95% [{:.1}%, {:.1}%]",
        report.exact,
        report.checked,
        100.0 * report.low,
        100.0 * report.high
    );
    let clean = report.stores.iter().filter(|s| s.exact == s.checked).count();
    println!("{clean} of {} stores matched every sampled price", report.stores.len());
    for s in report.stores.iter().filter(|s| s.exact < s.checked) {
        println!(
            "{}  {} of {} exact, Wilson 95% [{:.1}%, {:.1}%]: flag for review",
            s.store,
            s.exact,
            s.checked,
            100.0 * s.low,
            100.0 * s.high
        );
        for m in report.mismatches.iter().filter(|m| m.store == s.store).take(2) {
            println!(
                "        {}: published {}, product page {}",
                m.sku,
                shelfline::money::format_cents(m.published),
                m.page
                    .map(shelfline::money::format_cents)
                    .unwrap_or_else(|| "missing".into())
            );
        }
    }
    Ok(())
}

async fn cycle(pool: &PgPool, base_url: &str, slot: &str, workers: usize) -> anyhow::Result<Vec<Event>> {
    let queued = db::schedule(pool, slot).await?;
    // A second scheduler tick for the same slot, as after a restart: adds nothing.
    let again = db::schedule(pool, slot).await?;
    println!("scheduler ticked twice: {queued} jobs queued, second tick added {again}");
    let start = Instant::now();
    let mut handles = Vec::new();
    for w in 0..workers {
        let (pool, base_url, slot) = (pool.clone(), base_url.to_string(), slot.to_string());
        handles.push(tokio::spawn(async move {
            let cfg = WorkerConfig {
                owner: format!("worker-{w}"),
                lease: Duration::from_secs(30),
                backoff: Duration::from_millis(200),
            };
            worker::drain(&pool, &Collector::new(base_url), &cfg, &slot).await
        }));
    }
    let mut events = Vec::new();
    for h in handles {
        events.extend(h.await??);
    }
    println!(
        "{queued} jobs, {workers} workers, {:.1}s",
        start.elapsed().as_secs_f64()
    );
    Ok(events)
}

async fn report_cycle(pool: &PgPool, events: &[Event]) -> anyhow::Result<()> {
    let (mut published, mut rejected, mut retried) = (0, 0, 0);
    for e in events {
        match e {
            Event::Published { .. } => published += 1,
            Event::Rejected { .. } => rejected += 1,
            Event::Retrying { .. } => retried += 1,
            Event::LeaseLost { .. } => {}
        }
    }
    println!("published {published}, rejected {rejected}, transient errors retried {retried}");
    let kinds = sqlx::query("select price_kind, count(*) n from current_price group by 1 order by 2 desc")
        .fetch_all(pool)
        .await?;
    let kinds: Vec<String> = kinds
        .iter()
        .map(|r| format!("{} {}", r.get::<i64, _>("n"), r.get::<String, _>("price_kind")))
        .collect();
    println!("live prices by kind: {}", kinds.join(", "));
    Ok(())
}

async fn heads(pool: &PgPool) -> anyhow::Result<BTreeMap<String, i64>> {
    Ok(sqlx::query("select store_id, run_id from store_head")
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|r| (r.get("store_id"), r.get("run_id")))
        .collect())
}

fn describe(events: &[Event], store: &str) -> String {
    let mut parts = Vec::new();
    for e in events {
        match e {
            Event::Retrying { store: s, attempt, .. } if s == store => {
                parts.push((*attempt, format!("attempt {attempt}: 500, retried")))
            }
            Event::Published { store: s, attempt } if s == store => {
                parts.push((*attempt, format!("attempt {attempt}: published")))
            }
            Event::Rejected {
                store: s,
                reason,
                attempt,
            } if s == store => parts.push((*attempt, format!("rejected: {reason}"))),
            _ => {}
        }
    }
    parts.sort();
    parts.into_iter().map(|(_, p)| p).collect::<Vec<_>>().join("; ")
}

fn fault_name(f: &Fault) -> String {
    match f {
        Fault::EmptyCategory(c) => format!("200 + empty {c}"),
        Fault::TruncatedPagination => "last page missing".into(),
        Fault::Flaky(n) => format!("{n} x HTTP 500"),
        Fault::CategoryCollapse(c) => format!("{c} lost 70%, totals agree"),
        Fault::PriceDrift => "product page disagrees".into(),
    }
}
