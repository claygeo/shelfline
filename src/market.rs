//! A deterministic, entirely fictional grocery market.
//!
//! Chains, stores, products and prices are generated from a seed. Nothing
//! here describes a real retailer.

use crate::money::Cents;
use crate::pricing::Offer;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

pub const CATEGORIES: &[(&str, &str)] = &[
    ("pantry", "Pantry"),
    ("produce", "Produce"),
    ("dairy", "Dairy"),
    ("bakery", "Bakery"),
    ("frozen", "Frozen"),
];

const CHAINS: &[&str] = &[
    "Northgate Market",
    "Pell & Daughters",
    "Fieldstone Grocers",
    "Corner Basket",
];

const NOUNS: &[(&str, &[&str])] = &[
    (
        "pantry",
        &[
            "Rolled Oats",
            "Basmati Rice",
            "Penne",
            "Black Beans",
            "Olive Oil",
            "Peanut Butter",
            "Honey",
            "Lentils",
        ],
    ),
    (
        "produce",
        &[
            "Gala Apples",
            "Bananas",
            "Baby Spinach",
            "Avocados",
            "Carrots",
            "Red Onions",
            "Lemons",
            "Blueberries",
        ],
    ),
    (
        "dairy",
        &[
            "Whole Milk",
            "Greek Yogurt",
            "Cheddar",
            "Butter",
            "Oat Milk",
            "Cottage Cheese",
            "Eggs",
            "Cream",
        ],
    ),
    (
        "bakery",
        &[
            "Sourdough",
            "Bagels",
            "Croissants",
            "Rye Loaf",
            "Pita",
            "Muffins",
            "Tortillas",
            "Baguette",
        ],
    ),
    (
        "frozen",
        &[
            "Peas",
            "Pizza",
            "Dumplings",
            "Berries Mix",
            "Waffles",
            "Ice Cream",
            "Fish Fillets",
            "Edamame",
        ],
    ),
];

const SIZES: &[&str] = &["8 oz", "12 oz", "16 oz", "1 lb", "2 lb", "32 oz", "6 ct", "12 ct"];

#[derive(Debug, Clone)]
pub struct Item {
    pub sku: String,
    pub category: &'static str,
    pub name: String,
    pub size: &'static str,
    pub regular: Option<Cents>,
    pub sale: Option<Cents>,
    pub offer: Option<Offer>,
    pub bundle_only: bool,
    /// What the item's own product page shows for one unit. Set here, from
    /// the generator's ground truth, independently of the pipeline's rules.
    pub page_price: Option<Cents>,
}

#[derive(Debug, Clone)]
pub struct Store {
    pub id: String,
    pub chain: &'static str,
    pub items: Vec<Item>,
}

#[derive(Debug, Clone)]
pub struct Market {
    pub stores: BTreeMap<String, Store>,
}

impl Market {
    /// `chains` x `stores_per_chain` stores, each with roughly 20 to 70 items
    /// per category. Same seed, same market.
    pub fn generate(seed: u64, chains: usize, stores_per_chain: usize) -> Market {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut stores = BTreeMap::new();
        for c in 0..chains {
            let chain = CHAINS[c % CHAINS.len()];
            // A chain shares one catalog; stores vary price and assortment.
            let catalog = chain_catalog(&mut rng, c);
            for s in 0..stores_per_chain {
                let id = format!("{}-{:02}", chain_code(chain), s + 1);
                let mut items = Vec::new();
                for base in &catalog {
                    if rng.random_bool(0.9) {
                        items.push(store_item(&mut rng, base));
                    }
                }
                stores.insert(id.clone(), Store { id, chain, items });
            }
        }
        Market { stores }
    }

    pub fn item_count(&self) -> usize {
        self.stores.values().map(|s| s.items.len()).sum()
    }
}

fn chain_code(chain: &str) -> String {
    chain
        .split_whitespace()
        .filter_map(|w| w.chars().next())
        .filter(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_lowercase()
}

struct BaseItem {
    sku: String,
    category: &'static str,
    name: String,
    size: &'static str,
    base: Cents,
}

fn chain_catalog(rng: &mut ChaCha8Rng, chain_idx: usize) -> Vec<BaseItem> {
    let mut out = Vec::new();
    for (cat, nouns) in NOUNS {
        let n = rng.random_range(22..=78);
        for i in 0..n {
            let noun = nouns[i % nouns.len()];
            let size = SIZES[rng.random_range(0..SIZES.len())];
            let brand = ["House", "Meadow", "Blue Hen", "Old Mill", "Sunday", "Larch"][rng.random_range(0..6)];
            out.push(BaseItem {
                sku: format!("{}{}-{:04}", &cat[..2], chain_idx, i),
                category: cat,
                name: format!("{brand} {noun}"),
                size,
                base: rng.random_range(99..=1899),
            });
        }
    }
    out
}

fn store_item(rng: &mut ChaCha8Rng, b: &BaseItem) -> Item {
    // Prices that end in common retail cents, including the ones floats get wrong.
    let endings = [99, 49, 35, 15, 70, 29, 0];
    let regular = (b.base / 100).max(1) * 100 + endings[rng.random_range(0..endings.len())];
    let roll: f64 = rng.random();
    let (regular, sale, offer, bundle_only) = if roll < 0.62 {
        (Some(regular), None, None, false)
    } else if roll < 0.80 {
        let percent = [10, 15, 20, 25, 30][rng.random_range(0..5)];
        let num = regular * (100 - percent);
        // Platforms round both ways; the classifier must accept either.
        let sale = if rng.random_bool(0.5) {
            num / 100
        } else {
            (num + 50) / 100
        };
        (Some(regular), Some(sale), Some(Offer::PercentOff { percent }), false)
    } else if roll < 0.90 {
        let cents = [50, 100, 150, 200][rng.random_range(0..4)].min(regular - 1);
        (
            Some(regular),
            Some(regular - cents),
            Some(Offer::AmountOff { cents }),
            false,
        )
    } else if roll < 0.95 {
        // A sale quote with no offer behind it.
        (Some(regular), Some(regular * 7 / 10), None, false)
    } else if roll < 0.98 {
        (Some(regular * 3), None, None, true)
    } else {
        (Some(0), Some(regular), None, false)
    };
    // Ground truth for one unit: the sale if there is one, else the regular
    // price. Bundle-only items have no single-unit page price.
    let page_price = if bundle_only { None } else { sale.or(regular) };
    Item {
        page_price,
        sku: b.sku.clone(),
        category: b.category,
        name: b.name.clone(),
        size: b.size,
        regular,
        sale,
        offer,
        bundle_only,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_same_market() {
        let a = Market::generate(7, 2, 3);
        let b = Market::generate(7, 2, 3);
        assert_eq!(a.stores.len(), 6);
        assert_eq!(a.item_count(), b.item_count());
        let (ka, sa) = a.stores.iter().next().unwrap();
        let sb = &b.stores[ka];
        assert_eq!(sa.items[0].regular, sb.items[0].regular);
    }
}
