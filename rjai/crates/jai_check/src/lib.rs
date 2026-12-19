//! Demand-driven semantic checking. Workers read admitted facts and return
//! immutable products or exact demands; the coordinator owns publication.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

/// Maximum number of primary errors, shared by local recovery and publication.
pub const PRIMARY_ERROR_LIMIT: usize = 16;

pub mod body;
pub mod checked_body;
pub mod context;
pub mod facets;
mod flow;
pub mod header;
pub mod rules;
pub mod scope;

pub use body::{BodyInput, BodyKind, ExpectedType, LocalAdmission, modify_signature};
pub use checked_body::*;
pub use context::*;
pub use facets::*;
pub use header::*;
pub use scope::*;

#[cfg(test)]
#[test]
fn published_products_and_exclusive_drafts_are_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CheckedBody>();
    assert_send_sync::<BodyDraft>();
    assert_send_sync::<Scope>();
    assert_send_sync::<ContextRegistry>();
    assert_send_sync::<Header>();
    assert_send_sync::<AggregateShape>();
}
