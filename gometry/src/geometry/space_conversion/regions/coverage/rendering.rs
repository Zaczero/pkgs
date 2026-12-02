//! Fresh whole-interface geometry admission on the actual rendering operations.
//!
//! Retained original relationships do not carry a target coordinate assignment.
//! Complete affine composition can admit straight original intervals directly;
//! other operations remain obligations for the source/native-working controller.

use super::super::source_location::OriginalGeometryLocation;
use super::input::{CapturedCoverage, CoverageGroup};
use super::interface_cuts::{CurrentChartInterface, InterfaceSamples};
use super::projection::OriginalPointLocations;
use crate::error::Result;
use crate::geometry::{ExactRational, OriginalSource};

type Position = [ExactRational; 2];
type ImageBox = (Position, Position);

mod construction;
pub(super) mod drawing;
pub(super) mod hosts;
pub(super) use construction::{RenderConstructionAssignment, RenderConstructionEvent, RenderPort};

/// Rendering geometry of the complete original interfaces in one directory.
///
/// This concerns only commutation of the actual geometry. Source-domain,
/// positioning, occupancy and per-original fields remain independently admitted.
pub(super) enum InterfaceGeometry {
    /// Every shared interval has fresh complete affine equality on all uses.
    CommonAffine,
    /// These source-only relationships need the native-working branch.
    ///
    /// Unavailable lineage and unequal exact images are not invalid coverage.
    NeedsConstruction(Vec<RenderRelationship>),
}

/// An immutable original relationship in this coverage's retained directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::geometry::space_conversion) enum RenderRelationship {
    Contact { pair: usize, event: usize },
    SharedInterval(usize),
}

/// Check all straight original uses on this invocation's SAME prepared maps.
///
/// The callback lends exact complete-box images, including degenerate boxes,
/// from the existing coordinate-sampling owner. No endpoint native executions,
/// old comparison coordinates or implicit geometric inverse are used.
pub(super) fn common_affine_interfaces(
    originals: &CapturedCoverage,
    samples: &InterfaceSamples<'_>,
    mut exact_image: impl FnMut(usize, &Position, &Position) -> Result<Option<ImageBox>>,
    mut observed: impl FnMut(usize, &OriginalGeometryLocation, &Position) -> Result<bool>,
) -> Result<InterfaceGeometry> {
    let interfaces = samples.directory();
    let mut unresolved = Vec::new();
    for (pair, event, groups, contact) in interfaces.contact_events() {
        let [carrier, foreign] = originals.pair_groups(groups);
        let mut expected = None;
        let mut common = true;
        let mut uses = [false, false];
        for sample in &contact.carrier {
            uses[0] = true;
            let address = OriginalGeometryLocation::NativeSpan {
                span: sample.span,
                parameter: sample.parameter.clone(),
            };
            common &= common_point(
                groups[0],
                carrier,
                &address,
                &mut expected,
                &mut exact_image,
                &mut observed,
            )?;
        }
        for address in contact
            .foreign
            .iter()
            .flat_map(OriginalPointLocations::original_locations)
        {
            uses[1] = true;
            common &= common_point(
                groups[1],
                foreign,
                &address,
                &mut expected,
                &mut exact_image,
                &mut observed,
            )?;
        }
        if !common || !uses.into_iter().all(|use_| use_) {
            unresolved.push(RenderRelationship::Contact { pair, event });
        }
    }
    for (index, (groups, shared)) in interfaces.shared_intervals().enumerate() {
        // These variants admitted complete straight original geometry. A
        // Mercator parallel's original chart model is a different composition
        // problem; its prior comparison cannot qualify a later render map.
        if !shared.has_straight_original_clocks() {
            unresolved.push(RenderRelationship::SharedInterval(index));
            continue;
        }
        let [carrier, foreign] = originals.pair_groups(groups);
        if [carrier, foreign].iter().any(|group| {
            !matches!(
                &group.source,
                OriginalSource::Planar(_) | OriginalSource::Chart(_)
            )
        }) {
            unresolved.push(RenderRelationship::SharedInterval(index));
            continue;
        }
        if let Some(current) = samples.chart(index) {
            let CurrentChartInterface::Complete(current) = current else {
                unresolved.push(RenderRelationship::SharedInterval(index));
                continue;
            };
            let mut complete = true;
            for [first, last] in &current.shared {
                let interior = first.try_midpoint(last)?;
                let a = current.sample(shared, first, &interior)?;
                let b = current.sample(shared, last, &interior)?;
                let mut expected = None;
                for (side, source, group) in [
                    (super::relation::PairSide::Carrier, carrier, groups[0]),
                    (super::relation::PairSide::Foreign, foreign, groups[1]),
                ] {
                    for (a, b) in a.original_locations(side).zip(b.original_locations(side)) {
                        complete &= common_segment(
                            group,
                            &[source.geometry_at(&a)?, source.geometry_at(&b)?],
                            &mut expected,
                            &mut exact_image,
                        )?;
                    }
                }
                complete &= expected.is_some();
            }
            for fraction in samples.shared_fractions(index) {
                let station = current.sample(shared, fraction, fraction)?;
                let mut expected = None;
                for (side, source, group) in [
                    (super::relation::PairSide::Carrier, carrier, groups[0]),
                    (super::relation::PairSide::Foreign, foreign, groups[1]),
                ] {
                    for address in station.original_locations(side) {
                        complete &= common_point(
                            group,
                            source,
                            &address,
                            &mut expected,
                            &mut exact_image,
                            &mut observed,
                        )?;
                    }
                }
                complete &= expected.is_some();
            }
            if !complete {
                unresolved.push(RenderRelationship::SharedInterval(index));
            }
            continue;
        }
        let first = shared.sample(&ExactRational::zero())?;
        let last = shared.sample(&ExactRational::one())?;
        let mut expected = None;
        let mut complete = true;
        // Straight clocks sample the same retained bindings in the same order
        // at either endpoint. Pair occurrences, not coordinates or authorities.
        for pair in first.carrier.into_iter().zip(last.carrier) {
            let [first, last] = <[_; 2]>::from(pair).map(|sample| {
                carrier.geometry_at(&OriginalGeometryLocation::NativeSpan {
                    span: sample.span,
                    parameter: sample.parameter,
                })
            });
            complete &=
                common_segment(groups[0], &[first?, last?], &mut expected, &mut exact_image)?;
        }
        for (first, last) in first.foreign.into_iter().zip(last.foreign) {
            for pair in first.originals.iter().zip(&last.originals) {
                let [first, last] =
                    <[_; 2]>::from(pair).map(|address| foreign.geometry_at(address));
                complete &=
                    common_segment(groups[1], &[first?, last?], &mut expected, &mut exact_image)?;
            }
            for pair in first.roots.into_iter().zip(last.roots) {
                let [first, last] = <[_; 2]>::from(pair).map(|sample| {
                    foreign.geometry_at(&OriginalGeometryLocation::Root {
                        root: sample.root,
                        parameter: sample.parameter,
                    })
                });
                complete &=
                    common_segment(groups[1], &[first?, last?], &mut expected, &mut exact_image)?;
            }
        }
        // The whole-segment affine relation does not replace the independently
        // observed ports of the CURRENT source view. Check every chosen station,
        // including cuts introduced in only one peer before synchronization.
        for fraction in samples.shared_fractions(index) {
            let station = shared.sample(fraction)?;
            let mut expected = None;
            for sample in station.carrier {
                let address = OriginalGeometryLocation::NativeSpan {
                    span: sample.span,
                    parameter: sample.parameter,
                };
                complete &= common_point(
                    groups[0],
                    carrier,
                    &address,
                    &mut expected,
                    &mut exact_image,
                    &mut observed,
                )?;
            }
            for address in station
                .foreign
                .iter()
                .flat_map(OriginalPointLocations::original_locations)
            {
                complete &= common_point(
                    groups[1],
                    foreign,
                    &address,
                    &mut expected,
                    &mut exact_image,
                    &mut observed,
                )?;
            }
        }
        if !complete || expected.is_none() {
            unresolved.push(RenderRelationship::SharedInterval(index));
        }
    }
    Ok(if unresolved.is_empty() {
        InterfaceGeometry::CommonAffine
    } else {
        InterfaceGeometry::NeedsConstruction(unresolved)
    })
}

/// One exact affine point observation, without coordinate execution or fields.
fn image_point(
    group: usize,
    point: &Position,
    exact_image: &mut impl FnMut(usize, &Position, &Position) -> Result<Option<ImageBox>>,
) -> Result<Option<Position>> {
    Ok(exact_image(group, point, point)?.map(|(lower, upper)| {
        debug_assert_eq!(lower, upper, "an exact affine point box has one image");
        lower
    }))
}

fn common_point(
    group: usize,
    source: &CoverageGroup,
    address: &OriginalGeometryLocation,
    expected: &mut Option<Position>,
    exact_image: &mut impl FnMut(usize, &Position, &Position) -> Result<Option<ImageBox>>,
    observed: &mut impl FnMut(usize, &OriginalGeometryLocation, &Position) -> Result<bool>,
) -> Result<bool> {
    let point = source.geometry_at(address)?;
    let Some(mapped) = image_point(group, &point, exact_image)? else {
        return Ok(false);
    };
    if !observed(group, address, &mapped)? {
        return Ok(false);
    }
    if let Some(expected) = expected {
        Ok(*expected == mapped)
    } else {
        *expected = Some(mapped);
        Ok(true)
    }
}

/// Complete affine images of equal directed endpoints represent equal segments.
fn common_segment(
    group: usize,
    points: &[Position; 2],
    expected: &mut Option<[Position; 2]>,
    exact_image: &mut impl FnMut(usize, &Position, &Position) -> Result<Option<ImageBox>>,
) -> Result<bool> {
    let [mut lower, mut upper] = points.clone();
    for (lower, upper) in lower.iter_mut().zip(&mut upper) {
        if lower.try_cmp(upper)?.is_gt() {
            std::mem::swap(lower, upper);
        }
    }
    if exact_image(group, &lower, &upper)?.is_none() {
        return Ok(false);
    }
    let [first, last] = points
        .each_ref()
        .map(|point| image_point(group, point, exact_image));
    let (Some(first), Some(last)) = (first?, last?) else {
        return Ok(false);
    };
    let mapped = [first, last];
    if let Some(expected) = expected {
        Ok(*expected == mapped)
    } else {
        *expected = Some(mapped);
        Ok(true)
    }
}
