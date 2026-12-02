//! Current Chart uses in an admitted interface's original directed clock.
//!
//! Source-selected native spans and nodes, not window rectangles, determine
//! where each peer participates. Original host and field bindings are unchanged.

use super::super::super::source_location::{OriginalNativeDomain, SurvivingNativeUse};
use super::super::contacts::ContactEvent;
use super::super::shared::{CarrierInterval, RetainedSharedInterval};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::regions::source_location::SurvivingNativeSpan;

type Range = [ExactRational; 2];

/// Complete current subdivision, or a debt that cannot prove exclusion.
pub(in crate::geometry::space_conversion::regions::coverage) enum CurrentChartInterface {
    Complete(CurrentChartUses),
    Unresolved,
}

pub(in crate::geometry::space_conversion::regions::coverage) struct CurrentChartUses {
    /// Each original binding retains its own selected ranges, in binding order.
    uses: [Vec<Vec<Range>>; 2],
    /// Elementary open intervals shared by both groups; points are stations only.
    pub(in crate::geometry::space_conversion::regions::coverage) shared: Vec<Range>,
}

impl CurrentChartInterface {
    pub(super) fn collect(
        interval: &RetainedSharedInterval,
        domains: [&OriginalNativeDomain<'_>; 2],
    ) -> Result<Self> {
        let originals = interval.originals();
        if originals.carriers.is_empty()
            || originals.foreign_native.is_empty()
            || domains.iter().any(|domain| !domain.is_complete())
        {
            return Ok(Self::Unresolved);
        }
        let mut uses = [Vec::new(), Vec::new()];
        for ((bindings, domain), output) in [&originals.carriers, &originals.foreign_native]
            .into_iter()
            .zip(domains)
            .zip(&mut uses)
        {
            for binding in bindings {
                let Some(ranges) = selected_ranges(binding, domain)? else {
                    return Ok(Self::Unresolved);
                };
                output.push(ranges);
            }
        }
        let mut cuts = uses
            .iter()
            .flatten()
            .flatten()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        try_sort_by(&mut cuts, ExactRational::try_cmp)?;
        cuts.dedup();
        let mut current = CurrentChartUses {
            uses,
            shared: Vec::new(),
        };
        for [a, b] in cuts.array_windows::<2>() {
            if current.common_at(&a.try_midpoint(b)?)? {
                current.shared.push([a.clone(), b.clone()]);
            }
        }
        Ok(Self::Complete(current))
    }
}

fn selected_ranges(
    binding: &CarrierInterval,
    domain: &OriginalNativeDomain<'_>,
) -> Result<Option<Vec<Range>>> {
    let [start, end] = &binding.parameters;
    let width = end.try_subtract(start)?;
    if width.is_zero() {
        return Ok(None);
    }
    let fraction = |parameter: &ExactRational| parameter.try_subtract(start)?.try_quotient(&width);
    let mut ranges = Vec::new();
    for usage in domain.uses(binding.span) {
        let [a, b] = match usage {
            SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => interval.directed(),
            SurvivingNativeUse::Point { parameter, .. } => [parameter, parameter],
            // This Chart law has no rational affine clock for a spherical receipt.
            SurvivingNativeUse::SphericalPoint { .. } => return Ok(None),
        };
        let [mut a, mut b] = [fraction(a)?, fraction(b)?];
        if a.try_cmp(&b)?.is_gt() {
            std::mem::swap(&mut a, &mut b);
        }
        if a.try_cmp(&ExactRational::zero())?.is_lt() {
            a = ExactRational::zero();
        }
        if b.try_cmp(&ExactRational::one())?.is_gt() {
            b = ExactRational::one();
        }
        if !a.try_cmp(&b)?.is_gt() {
            ranges.push([a, b]);
        }
    }
    Ok(Some(ranges))
}

fn contains(ranges: &[Range], fraction: &ExactRational) -> Result<bool> {
    for [a, b] in ranges {
        if !fraction.try_cmp(a)?.is_lt() && !fraction.try_cmp(b)?.is_gt() {
            return Ok(true);
        }
    }
    Ok(false)
}

impl CurrentChartUses {
    pub(super) fn common_at(&self, fraction: &ExactRational) -> Result<bool> {
        Ok(contains_flat(&self.uses[0], fraction)? && contains_flat(&self.uses[1], fraction)?)
    }

    /// Boundary stations include pairs meeting only at a singleton. Do not turn
    /// these into zero-length shared drawing segments.
    pub(super) fn station_seeds(&self) -> Result<Vec<ExactRational>> {
        let mut stations = Vec::new();
        for fraction in self.uses.iter().flatten().flatten().flatten() {
            if self.common_at(fraction)? {
                stations.push(fraction.clone());
            }
        }
        Ok(stations)
    }

    /// Evaluate the retained law at `fraction` using only participants at
    /// `witness`. For a closed segment choose a strict interior witness so
    /// contacts incident only at an endpoint do not become its contributors.
    pub(in crate::geometry::space_conversion::regions::coverage) fn sample(
        &self,
        original: &RetainedSharedInterval,
        fraction: &ExactRational,
        witness: &ExactRational,
    ) -> Result<ContactEvent> {
        let mut event = original.sample(fraction)?;
        let [carrier, foreign] = &self.uses;
        event.carrier = filter_uses(event.carrier, carrier, witness)?;
        for point in &mut event.foreign {
            point.originals = filter_uses(std::mem::take(&mut point.originals), foreign, witness)?;
            // The retained Chart-native uses are the geometry addresses. Its
            // Root bindings still belong to the original field/host owners.
            point.roots.clear();
        }
        Ok(event)
    }
}

fn filter_uses<T>(uses: Vec<T>, ranges: &[Vec<Range>], witness: &ExactRational) -> Result<Vec<T>> {
    uses.into_iter()
        .zip(ranges)
        .filter_map(|(value, ranges)| match contains(ranges, witness) {
            Ok(true) => Some(Ok(value)),
            Ok(false) => None,
            Err(error) => Some(Err(error)),
        })
        .collect()
}

fn contains_flat(uses: &[Vec<Range>], fraction: &ExactRational) -> Result<bool> {
    for ranges in uses {
        if contains(ranges, fraction)? {
            return Ok(true);
        }
    }
    Ok(false)
}
