//! A mock retailer API serving the synthetic market over real HTTP, with
//! switchable faults. Every fault here is one a real menu API has produced:
//! a 200 with an empty list, pagination that stops early, a category that
//! quietly loses most of its items, a product page that disagrees with the
//! listing, and plain 500s.

use crate::market::{Market, CATEGORIES};
use crate::money::{format_cents, Cents};
use crate::pricing::{classify, Listing, PriceKind};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Number, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

pub const PAGE_SIZE: usize = 25;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// The category is still advertised, but its menu answers 200 with no items.
    EmptyCategory(String),
    /// The last page of every category comes back empty; totals still claim the full count.
    TruncatedPagination,
    /// The next `n` requests to this store fail with 500.
    Flaky(u32),
    /// The category serves only its first 30% of items, with totals that agree.
    /// Internally consistent, so only history can catch it.
    CategoryCollapse(String),
    /// The product page shows a different price than the listing for every 8th item.
    PriceDrift,
}

#[derive(Default)]
struct Inner {
    faults: HashMap<String, Fault>,
}

#[derive(Clone)]
pub struct MockRetailer {
    market: Arc<Market>,
    inner: Arc<Mutex<Inner>>,
}

impl MockRetailer {
    pub fn new(market: Market) -> Self {
        Self {
            market: Arc::new(market),
            inner: Arc::default(),
        }
    }

    pub fn market(&self) -> &Market {
        &self.market
    }

    pub fn set_fault(&self, store: &str, fault: Fault) {
        self.inner.lock().unwrap().faults.insert(store.to_string(), fault);
    }

    pub fn clear_faults(&self) {
        self.inner.lock().unwrap().faults.clear();
    }

    fn fault(&self, store: &str) -> Option<Fault> {
        self.inner.lock().unwrap().faults.get(store).cloned()
    }

    /// Returns true if this request should fail with a 500.
    fn take_flake(&self, store: &str) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if let Some(Fault::Flaky(n)) = inner.faults.get_mut(store) {
            if *n > 0 {
                *n -= 1;
                return true;
            }
        }
        false
    }

    /// Serve on an ephemeral localhost port. Returns the base URL.
    pub async fn serve(self) -> anyhow::Result<String> {
        let app = Router::new()
            .route("/api/{store}/categories", get(categories))
            .route("/api/{store}/menu", get(menu))
            .route("/api/{store}/items/{sku}", get(item))
            .with_state(self);
        let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(format!("http://{addr}"))
    }
}

fn price(c: Option<Cents>) -> Value {
    match c {
        // Emit a JSON number token like 4.35, the way real menu APIs do.
        Some(c) => Value::Number(Number::from_str(&format_cents(c)).expect("valid number")),
        None => Value::Null,
    }
}

fn server_error() -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, "upstream timeout").into_response()
}

async fn categories(State(m): State<MockRetailer>, Path(store): Path<String>) -> Response {
    if m.take_flake(&store) {
        return server_error();
    }
    if !m.market.stores.contains_key(&store) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let cats: Vec<Value> = CATEGORIES
        .iter()
        .map(|(slug, name)| json!({"slug": slug, "name": name}))
        .collect();
    Json(json!({ "categories": cats })).into_response()
}

#[derive(Deserialize)]
struct MenuQuery {
    category: String,
    page: usize,
}

async fn menu(State(m): State<MockRetailer>, Path(store): Path<String>, Query(q): Query<MenuQuery>) -> Response {
    if m.take_flake(&store) {
        return server_error();
    }
    let Some(s) = m.market.stores.get(&store) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let fault = m.fault(&store);
    let mut items: Vec<_> = s.items.iter().filter(|i| i.category == q.category).collect();
    match &fault {
        Some(Fault::EmptyCategory(c)) if *c == q.category => items.clear(),
        Some(Fault::CategoryCollapse(c)) if *c == q.category => items.truncate(items.len() * 3 / 10),
        _ => {}
    }
    let total = items.len();
    let page_count = total.div_ceil(PAGE_SIZE).max(1);
    let start = (q.page.saturating_sub(1)) * PAGE_SIZE;
    let mut page: Vec<Value> = items
        .iter()
        .skip(start)
        .take(PAGE_SIZE)
        .map(|i| {
            json!({
                "sku": i.sku,
                "name": i.name,
                "size": i.size,
                "regular": price(i.regular),
                "sale": price(i.sale),
                "offer": i.offer,
                "bundle_only": i.bundle_only,
            })
        })
        .collect();
    if fault == Some(Fault::TruncatedPagination) && q.page == page_count && page_count > 1 {
        page.clear();
    }
    Json(json!({ "page": q.page, "page_count": page_count, "total": total, "items": page })).into_response()
}

async fn item(State(m): State<MockRetailer>, Path((store, sku)): Path<(String, String)>) -> Response {
    if m.take_flake(&store) {
        return server_error();
    }
    let Some(s) = m.market.stores.get(&store) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some((idx, i)) = s.items.iter().enumerate().find(|(_, i)| i.sku == sku) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let p = classify(&Listing {
        regular: i.regular,
        sale: i.sale,
        offer: i.offer.clone(),
        bundle_only: i.bundle_only,
    });
    let mut shown = match p.kind {
        PriceKind::Direct => p.cents,
        _ => i.regular,
    };
    if m.fault(&store) == Some(Fault::PriceDrift) && idx % 8 == 0 {
        shown = shown.map(|c| c + 50);
    }
    Json(json!({ "sku": i.sku, "price": price(shown) })).into_response()
}
