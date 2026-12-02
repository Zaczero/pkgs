//! Recipient-scoped generation charges for one shared source image.
//!
//! Geometry is sampled once, but each original row pays for its own serialized
//! occurrences. The ordinary account remains one `ExpansionBudget`; pooled
//! consumers supply span-to-recipient costs without changing the mapper.

use super::paths::CurvePaths;
use super::{Recipients, RegionSource, RegionWalks, publication};
use crate::error::Result;
use crate::geometry::ExpansionBudget;
use crate::geometry::ordinates::RequestRowInput;

/// Cumulative original-row accounts behind the current source correspondence.
///
/// `span` belongs to the current source view, while `copies` is its ordinary
/// serialized multiplicity. A pooled implementation uses that span's actual
/// recipient rows and their separate multiplicities, rather than a group-wide
/// allowance. Source replacement rebuilds the correspondence, not the accounts;
/// live image resumption retains both. Proof-only guards incur no sample charge.
pub(in crate::geometry::space_conversion) trait RegionAccounts {
    /// Bind recipient costs to a fresh or replaced source before target sampling.
    ///
    /// Derive sparse costs and initial walk ranges from these actual post-sewing
    /// layouts. Preserve cumulative row accounts. Resuming a live image does not
    /// invoke this transition or rebuild its correspondence.
    fn prepare_source<C: RegionSource>(
        &mut self,
        complex: &C,
        recipients: Option<&Recipients>,
        paths: Option<&CurvePaths>,
    ) -> Result<()>;

    /// Number of further shared samples affordable on this span.
    ///
    /// Only its incident recipients constrain this value. Exhaustion on another
    /// span must not prevent this span from retaining its positional incumbent.
    fn remaining_samples(&self, span: usize, copies: usize) -> usize;

    /// Check one additional sample without spending any recipient's account.
    fn check_sample(&self, span: usize, copies: usize) -> Result<()>;

    /// Charge one retained generated sample to its actual recipient occurrences.
    ///
    /// Charges survive later admission failure, image rollback and policy retry.
    fn add_sample(&mut self, span: usize, copies: usize) -> Result<()>;

    /// Charge initial publication with each recipient's own eligible input credits.
    ///
    /// The supplied walks and ports address this same source image. A pooled
    /// implementation selects actual row/member walks and causes; copying union
    /// counts or borrowing a neighboring original's endpoint credit is invalid.
    /// Already charged generated ports must not be charged again.
    fn charge_initial<C: RegionSource>(
        &mut self,
        complex: &C,
        live: &[u32],
        requests: &[RequestRowInput],
        physical: &[usize],
        walks: &RegionWalks,
    ) -> Result<()>;
}

impl RegionAccounts for ExpansionBudget {
    fn prepare_source<C: RegionSource>(
        &mut self,
        _complex: &C,
        _recipients: Option<&Recipients>,
        _paths: Option<&CurvePaths>,
    ) -> Result<()> {
        Ok(())
    }

    fn remaining_samples(&self, _span: usize, copies: usize) -> usize {
        let remaining = self.remaining();
        remaining.checked_div(copies).unwrap_or(remaining)
    }

    fn check_sample(&self, _span: usize, copies: usize) -> Result<()> {
        self.check_additional(copies).map(|_| ())
    }

    fn add_sample(&mut self, _span: usize, copies: usize) -> Result<()> {
        self.add(copies).map(|_| ())
    }

    fn charge_initial<C: RegionSource>(
        &mut self,
        complex: &C,
        live: &[u32],
        requests: &[RequestRowInput],
        physical: &[usize],
        walks: &RegionWalks,
    ) -> Result<()> {
        publication::InitialPublication::new(complex, live, requests, physical).charge(
            walks.into(),
            None,
            self,
        )
    }
}
