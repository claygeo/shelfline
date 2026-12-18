//! Read one store's whole catalog and prove it is complete before anyone sees it.
//!
//! The rule: a partial catalog must never publish. A catalog with 40 items missing
//! looks exactly like 40 price changes, or 40 products leaving the shelf, to
//! everything downstream. So the collector either returns a catalog it can
//! account for item by item, or a reason it refused.

use crate::money;
use crate::pricing::{classify, Listing, Offer, PriceKind};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Clone)]
pub struct Observation {
    pub sku: String,
    pub category: String,
    pub name: String,
    pub regular_cents: Option<i64>,
    pub price_cents: Option<i64>,
    pub kind: PriceKind,
}

#[derive(Debug)]
pub struct Catalog {
    pub observations: Vec<Observation>,
    /// Item count per category, used by the shape check.
    pub shape: BTreeMap<String, i64>,
}

#[derive(Debug, Error)]
pub enum CollectError {
    /// Worth retrying later: the network or the source had a bad moment.
    #[error("transient: {0}")]
    Transient(String),
    /// The source answered, but what it said cannot be proven complete.
    /// Retrying won't help; publishing would be wrong.
    #[error("incomplete: {0}")]
    Incomplete(String),
}

#[derive(Deserialize)]
struct Categories {
    categories: Vec<Category>,
}

#[derive(Deserialize)]
struct Category {
    slug: String,
}

#[derive(Deserialize)]
struct Page {
    page: usize,
    page_count: usize,
    total: usize,
    items: Vec<Value>,
}

pub struct Collector {
    http: reqwest::Client,
    base_url: String,
}

impl Collector {
    pub fn new(base_url: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("http client");
        Self {
            http,
            base_url: base_url.into(),
        }
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T, CollectError> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CollectError::Transient(format!("{path}: {e}")))?;
        let status = resp.status();
        if status.is_server_error() || status.as_u16() == 429 {
            return Err(CollectError::Transient(format!("{path}: HTTP {status}")));
        }
        if !status.is_success() {
            return Err(CollectError::Incomplete(format!("{path}: HTTP {status}")));
        }
        let text = resp
            .text()
            .await
            .map_err(|e| CollectError::Transient(format!("{path}: {e}")))?;
        serde_json::from_str(&text).map_err(|e| CollectError::Incomplete(format!("{path}: bad body: {e}")))
    }

    pub async fn collect(&self, store: &str) -> Result<Catalog, CollectError> {
        let cats: Categories = self.get(&format!("/api/{store}/categories")).await?;
        if cats.categories.is_empty() {
            return Err(CollectError::Incomplete("store lists no categories".into()));
        }
        let mut observations = Vec::new();
        let mut shape = BTreeMap::new();
        let mut seen = HashSet::new();

        for cat in &cats.categories {
            let first: Page = self
                .get(&format!("/api/{store}/catalog?category={}&page=1", cat.slug))
                .await?;
            let (page_count, total) = (first.page_count, first.total);
            // A category the store advertises but serves empty is the classic
            // silent failure: HTTP 200, valid JSON, zero rows. Refuse it.
            if total == 0 {
                return Err(CollectError::Incomplete(format!(
                    "category {:?} is advertised but returned 0 items",
                    cat.slug
                )));
            }
            let mut items = first.items;
            for p in 2..=page_count {
                let page: Page = self
                    .get(&format!("/api/{store}/catalog?category={}&page={p}", cat.slug))
                    .await?;
                if page.page != p || page.page_count != page_count || page.total != total {
                    return Err(CollectError::Incomplete(format!(
                        "category {:?} changed shape mid-walk on page {p}",
                        cat.slug
                    )));
                }
                items.extend(page.items);
            }
            // Completeness proof: every item the source promised, accounted for.
            if items.len() != total {
                return Err(CollectError::Incomplete(format!(
                    "category {:?} promised {total} items, walk returned {}",
                    cat.slug,
                    items.len()
                )));
            }
            for raw in &items {
                let obs = parse_item(raw, &cat.slug)?;
                if !seen.insert(obs.sku.clone()) {
                    return Err(CollectError::Incomplete(format!("duplicate sku {}", obs.sku)));
                }
                observations.push(obs);
            }
            shape.insert(cat.slug.clone(), total as i64);
        }
        Ok(Catalog { observations, shape })
    }

    /// The second representation of one item: its product page price.
    pub async fn detail_price(&self, store: &str, sku: &str) -> Result<Option<i64>, CollectError> {
        let v: Value = self.get(&format!("/api/{store}/items/{sku}")).await?;
        money::parse_json(&v["price"]).map_err(|e| CollectError::Incomplete(e.to_string()))
    }
}

fn parse_item(raw: &Value, category: &str) -> Result<Observation, CollectError> {
    let field = |k: &str| raw.get(k).cloned().unwrap_or(Value::Null);
    let sku = field("sku").as_str().map(str::to_string);
    let name = field("name").as_str().map(str::to_string);
    let (Some(sku), Some(name)) = (sku, name) else {
        return Err(CollectError::Incomplete(format!("item without sku/name in {category}")));
    };
    let bad = |e: money::MoneyError| CollectError::Incomplete(format!("{sku}: {e}"));
    let regular = money::parse_json(&field("regular")).map_err(bad)?;
    let sale = money::parse_json(&field("sale")).map_err(bad)?;
    let offer: Option<Offer> =
        serde_json::from_value(field("offer")).map_err(|e| CollectError::Incomplete(format!("{sku}: offer: {e}")))?;
    let bundle_only = field("bundle_only").as_bool().unwrap_or(false);
    let priced = classify(&Listing {
        regular,
        sale,
        offer,
        bundle_only,
    });
    Ok(Observation {
        sku,
        category: category.to_string(),
        name,
        regular_cents: regular,
        price_cents: priced.cents,
        kind: priced.kind,
    })
}
