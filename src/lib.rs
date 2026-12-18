//! shelfline: a competitor price-collection engine that fails closed.
//!
//! - [`money`]: integer cents parsed from the source's decimal text, never floats.
//! - [`pricing`]: one function decides what a listed price means.
//! - [`collect`]: walk a store's catalog and prove it complete, or refuse it.
//! - [`db`]: Postgres job queue with leases, immutable runs, atomic head flip.
//! - [`worker`]: claim, collect, publish or reject or retry.
//! - [`audit`]: re-read a sample from a second source, report a Wilson interval.
//! - [`market`], [`mock`]: a fictional grocery market behind a mock API with faults.

pub mod audit;
pub mod collect;
pub mod db;
pub mod market;
pub mod mock;
pub mod money;
pub mod pricing;
pub mod worker;
