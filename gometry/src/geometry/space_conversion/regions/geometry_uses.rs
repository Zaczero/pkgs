//! Same-preparation execution of authentic leaves from the source-use lender.
//!
//! The representative was already observed by the caller. Only Cartesian
//! construction consumers commission the other leaves; native Point keeps its
//! ordinary single-execution path.

use std::ops::ControlFlow;

use super::coordinates::RegionPosition;
use super::sampling::SourceSiteSampler;
use crate::error::{Error, Result};

/// Reuse the first representative and observe every remaining directed use once.
///
/// The source owns use identity and order. Callback failures retain their exact
/// generic type; enumeration failures remain source errors. No partial result
/// escapes either failure, including held-operation replacement feedback.
pub(super) fn collect<P: RegionPosition, E: From<Error>>(
    sampler: &(impl SourceSiteSampler + ?Sized),
    mut representative: P,
    mut observe: impl FnMut(&dyn SourceSiteSampler) -> Result<P, E>,
) -> Result<P, E> {
    if !P::RETAINS_GEOMETRY_USES {
        return Ok(representative);
    }
    let mut first = true;
    let (source, failure) = super::sampling::geometry_use_outcome(sampler, |leaf| {
        if first {
            first = false;
            return ControlFlow::Continue(());
        }
        match observe(leaf) {
            Ok(point) => representative.retain_geometry_use(point),
            Err(error) => return ControlFlow::Break(error),
        }
        ControlFlow::Continue(())
    });
    if let Some(error) = failure {
        return Err(error);
    }
    source?;
    debug_assert!(
        !first,
        "every source sampler lends its representative first"
    );
    Ok(representative)
}
