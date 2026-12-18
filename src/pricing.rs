//! One place decides what a listed price means.
//!
//! A retailer listing carries a regular price, maybe a sale quote, maybe an
//! offer that is supposed to explain the sale. Reports need one number per
//! item a shopper actually pays, and an honest label when there isn't one.

use crate::money::Cents;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceKind {
    /// What a shopper pays for one unit: an explained sale, or the regular price.
    Direct,
    /// Only sold as part of a bundle, so no single-unit price exists.
    Conditional,
    /// Regular price is missing or zero; nothing to compare against.
    ReferenceOnly,
    /// A sale quote that no offer explains. Published, but never as `Direct`.
    Unresolved,
}

impl PriceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            PriceKind::Direct => "direct",
            PriceKind::Conditional => "conditional",
            PriceKind::ReferenceOnly => "reference_only",
            PriceKind::Unresolved => "unresolved",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Offer {
    PercentOff { percent: i64 },
    AmountOff { cents: Cents },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    pub regular: Option<Cents>,
    pub sale: Option<Cents>,
    pub offer: Option<Offer>,
    pub bundle_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Priced {
    pub kind: PriceKind,
    /// The single-unit price for `Direct`; the quote as seen otherwise.
    pub cents: Option<Cents>,
}

/// Every price the offer could legitimately produce. Platforms disagree on
/// rounding, so a percent offer may land on the floored or the half-up cent.
fn offer_outcomes(regular: Cents, offer: &Offer) -> Vec<Cents> {
    match *offer {
        Offer::PercentOff { percent } => {
            let num = regular * (100 - percent);
            let floor = num / 100;
            let half_up = (num + 50) / 100;
            if floor == half_up {
                vec![floor]
            } else {
                vec![floor, half_up]
            }
        }
        Offer::AmountOff { cents } => vec![(regular - cents).max(0)],
    }
}

pub fn classify(l: &Listing) -> Priced {
    if l.bundle_only {
        return Priced {
            kind: PriceKind::Conditional,
            cents: l.sale.or(l.regular),
        };
    }
    let regular = match l.regular {
        Some(r) if r > 0 => r,
        _ => {
            return Priced {
                kind: PriceKind::ReferenceOnly,
                cents: l.sale,
            }
        }
    };
    match (l.sale, &l.offer) {
        // No sale quote: the shopper pays the regular price.
        (None, _) => Priced {
            kind: PriceKind::Direct,
            cents: Some(regular),
        },
        // A "sale" equal to regular is not a sale.
        (Some(s), _) if s == regular => Priced {
            kind: PriceKind::Direct,
            cents: Some(regular),
        },
        // A sale the offer arithmetic reproduces is a real, direct price.
        (Some(s), Some(o)) if offer_outcomes(regular, o).contains(&s) => Priced {
            kind: PriceKind::Direct,
            cents: Some(s),
        },
        // Anything else is a number we can show but must not vouch for.
        (Some(s), _) => Priced {
            kind: PriceKind::Unresolved,
            cents: Some(s),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn l(regular: Option<Cents>, sale: Option<Cents>, offer: Option<Offer>) -> Listing {
        Listing {
            regular,
            sale,
            offer,
            bundle_only: false,
        }
    }

    #[test]
    fn plain_regular_price_is_direct() {
        assert_eq!(
            classify(&l(Some(499), None, None)),
            Priced {
                kind: PriceKind::Direct,
                cents: Some(499)
            }
        );
    }

    #[test]
    fn explained_sale_is_direct_under_either_rounding() {
        // 20% off 3.33 = 2.664: floor 2.66, half-up 2.66
        let o = Some(Offer::PercentOff { percent: 20 });
        assert_eq!(classify(&l(Some(333), Some(266), o.clone())).kind, PriceKind::Direct);
        // 15% off 4.99 = 4.2415: floor 4.24, half-up 4.24; 15% off 3.30 = 2.805: 2.80 or 2.81
        let o = Some(Offer::PercentOff { percent: 15 });
        assert_eq!(classify(&l(Some(330), Some(280), o.clone())).kind, PriceKind::Direct);
        assert_eq!(classify(&l(Some(330), Some(281), o.clone())).kind, PriceKind::Direct);
        assert_eq!(classify(&l(Some(330), Some(279), o)).kind, PriceKind::Unresolved);
    }

    #[test]
    fn unexplained_sale_is_unresolved_not_direct() {
        assert_eq!(classify(&l(Some(999), Some(500), None)).kind, PriceKind::Unresolved);
        let wrong = Some(Offer::AmountOff { cents: 100 });
        assert_eq!(classify(&l(Some(999), Some(500), wrong)).kind, PriceKind::Unresolved);
    }

    #[test]
    fn zero_or_missing_regular_is_reference_only() {
        assert_eq!(classify(&l(Some(0), Some(300), None)).kind, PriceKind::ReferenceOnly);
        assert_eq!(classify(&l(None, None, None)).kind, PriceKind::ReferenceOnly);
    }

    #[test]
    fn bundle_only_is_conditional() {
        let mut x = l(Some(1200), None, None);
        x.bundle_only = true;
        assert_eq!(classify(&x).kind, PriceKind::Conditional);
    }
}
