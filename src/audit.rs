//! Check published prices against a second representation of the same item.
//!
//! The audit re-reads a sample of published `direct` prices from each item's
//! product page and compares them to the cent. It must never re-run our own
//! pricing rules over the source: an audit that recomputes what the pipeline
//! computed only confirms itself.

use crate::collect::Collector;
use rand::seq::SliceRandom;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use sqlx::{PgPool, Row};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct Mismatch {
    pub store: String,
    pub sku: String,
    pub published: i64,
    pub page: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct StoreAudit {
    pub store: String,
    pub checked: u32,
    pub exact: u32,
    pub low: f64,
    pub high: f64,
}

#[derive(Debug, Clone)]
pub struct AuditReport {
    pub checked: u32,
    pub exact: u32,
    pub low: f64,
    pub high: f64,
    /// Per store, because one bad store hides easily inside a good average.
    pub stores: Vec<StoreAudit>,
    pub mismatches: Vec<Mismatch>,
}

/// Wilson score interval at 95%. With small samples a raw percentage
/// overstates certainty: 10 of 10 exact only supports a lower bound near 72%.
pub fn wilson(successes: u32, n: u32) -> (f64, f64) {
    if n == 0 {
        return (0.0, 1.0);
    }
    let z = 1.959_963_984_540_054_f64;
    let (n, p) = (n as f64, successes as f64 / n as f64);
    let denom = 1.0 + z * z / n;
    let centre = (p + z * z / (2.0 * n)) / denom;
    let margin = z * ((p * (1.0 - p) / n) + z * z / (4.0 * n * n)).sqrt() / denom;
    ((centre - margin).max(0.0), (centre + margin).min(1.0))
}

/// Sample up to `per_store` published direct prices from every store's
/// current snapshot and re-read each from its product page.
pub async fn run(pool: &PgPool, collector: &Collector, per_store: usize, seed: u64) -> anyhow::Result<AuditReport> {
    let rows = sqlx::query(
        "select store_id, sku, price_cents from current_price where price_kind = 'direct' order by store_id, sku",
    )
    .fetch_all(pool)
    .await?;
    let mut by_store: BTreeMap<String, Vec<(String, i64)>> = BTreeMap::new();
    for r in rows {
        by_store
            .entry(r.get("store_id"))
            .or_default()
            .push((r.get("sku"), r.get("price_cents")));
    }
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let (mut checked, mut exact) = (0, 0);
    let mut stores = Vec::new();
    let mut mismatches = Vec::new();
    for (store, mut items) in by_store {
        items.shuffle(&mut rng);
        items.truncate(per_store);
        let mut ok = 0;
        for (sku, published) in &items {
            let page = collector.detail_price(&store, sku).await.ok().flatten();
            if page == Some(*published) {
                ok += 1;
            } else {
                mismatches.push(Mismatch {
                    store: store.clone(),
                    sku: sku.clone(),
                    published: *published,
                    page,
                });
            }
        }
        let n = items.len() as u32;
        let (low, high) = wilson(ok, n);
        stores.push(StoreAudit {
            store,
            checked: n,
            exact: ok,
            low,
            high,
        });
        checked += n;
        exact += ok;
    }
    let (low, high) = wilson(exact, checked);
    Ok(AuditReport {
        checked,
        exact,
        low,
        high,
        stores,
        mismatches,
    })
}

#[cfg(test)]
mod tests {
    use super::wilson;

    #[test]
    fn small_perfect_samples_are_not_proof() {
        let (lo, hi) = wilson(10, 10);
        assert!((lo - 0.7225).abs() < 0.001, "lo = {lo}");
        assert!(hi > 0.9999, "hi = {hi}");
        let (lo, _) = wilson(1000, 1000);
        assert!(lo > 0.996);
    }

    #[test]
    fn known_value() {
        // 45 of 50: Wilson 95% is about [0.786, 0.957].
        let (lo, hi) = wilson(45, 50);
        assert!((lo - 0.786).abs() < 0.002, "lo = {lo}");
        assert!((hi - 0.957).abs() < 0.002, "hi = {hi}");
    }
}
