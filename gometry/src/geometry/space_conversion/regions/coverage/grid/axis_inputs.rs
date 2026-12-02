//! Current input-bank relations for retained original axes and their contacts.
//!
//! Native ancestry nominates actual original carriers. The source-owned producer
//! checks their complete current samplers and node closure; root clocks are never
//! relabelled as native fractions.

use super::super::super::source_view::OriginalNativeInterval;
use super::super::contacts::ContactEvent;
use super::super::relation::PairSide;
use super::{
    OriginalGeometryLocation, OriginalNativeDomain, PreparedGeometryReadback, PreparedTileRegion,
    TileGroup,
};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::space_conversion::regions::RegionSource as _;
use crate::geometry::space_conversion::regions::source_location::{
    SurvivingNativeSpan, SurvivingNativeUse,
};
use crate::geometry::space_conversion::regions::source_view::SourceCircle;

/// A source-issued station on the unchanged materialized current sampler.
pub(super) struct CurrentStation {
    pub(super) span: usize,
    pub(super) sampling: super::super::super::SpanSampling,
    pub(super) carrier: Option<super::super::super::sampling::GeometryCarrierKey>,
    pub(super) parameter: super::super::super::source_location::SourceSampleParameter,
}

/// Check the same current source on an actual native carrier or whole-root chain.
pub(super) fn current_inputs(
    source: &TileGroup<'_, '_, '_>,
    domain: &OriginalNativeDomain<'_>,
    interval: [&OriginalGeometryLocation; 2],
) -> Result<bool> {
    let Some(spans) = native_carriers(domain, interval)? else {
        return Ok(false);
    };
    for span in spans {
        if !native_inputs(source, domain, span)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Actual current node identities checked by incident qualified native circles.
///
/// The caller compares these with ALL ports of the source-owned contact event.
/// An empty/excluded carrier cannot stand in for a different surviving branch.
pub(super) fn current_contact_nodes(
    source: &TileGroup<'_, '_, '_>,
    domain: &OriginalNativeDomain<'_>,
    address: &OriginalGeometryLocation,
) -> Result<Vec<u32>> {
    let Some(spans) = native_carriers(domain, [address, address])? else {
        return Ok(Vec::new());
    };
    let mut nodes = Vec::new();
    for span in spans {
        if native_inputs(source, domain, span)? {
            nodes.extend(domain.uses(span).iter().filter_map(|use_| match use_ {
                SurvivingNativeUse::Point { current_node, .. }
                | SurvivingNativeUse::SphericalPoint { current_node, .. } => Some(*current_node),
                SurvivingNativeUse::Span(_) => None,
            }));
        }
    }
    nodes.sort_unstable();
    nodes.dedup();
    Ok(nodes)
}

/// Check original point correspondence against all actual current port inputs.
///
/// The current source resolves every NativeSpan and Root address to its actual
/// represented ports; coordinate equality alone never nominates a port. This
/// qualifies only point input spelling, not curves, fields, rotations or hosts.
/// A side proven geometrically excluded has no current port obligation here.
/// An empty active-side result is valid only after every supplied original
/// address reports complete exclusion from this same current image.
pub(super) fn literal_contact_ports(
    sources: [&TileGroup<'_, '_, '_>; 2],
    readbacks: [&PreparedGeometryReadback<'_>; 2],
    domains: [&OriginalNativeDomain<'_>; 2],
    contact: &ContactEvent,
    geometry: [bool; 2],
) -> Result<Option<[Vec<usize>; 2]>> {
    let Some(first) = contact.original_locations(PairSide::Carrier).next() else {
        return Ok(None);
    };
    let expected = PairSide::Carrier
        .copied(&sources)
        .group
        .geometry_at(&first)?;
    let mut ports = [Vec::new(), Vec::new()];
    for pair_side in PairSide::ALL {
        if !pair_side.copied(&geometry) {
            continue;
        }
        let Some((point, current)) = literal_original_ports(
            pair_side.copied(&sources),
            pair_side.copied(&readbacks),
            pair_side.copied(&domains),
            contact.original_locations(pair_side),
        )?
        else {
            return Ok(None);
        };
        if point != expected {
            return Ok(None);
        }
        *pair_side.select_mut(&mut ports) = current;
    }
    Ok(Some(ports))
}

/// Check a contact's current inputs in ONE original's own coordinate frame.
///
/// This does not compare peers or grant a rendering relationship. A caller with
/// a complete cross-frame curve/map law can consume these actual ports without
/// requiring a refined source station to become a native topology node.
pub(super) fn literal_original_ports(
    source: &TileGroup<'_, '_, '_>,
    readback: &PreparedGeometryReadback<'_>,
    domain: &OriginalNativeDomain<'_>,
    addresses: impl Iterator<Item = OriginalGeometryLocation>,
) -> Result<Option<([ExactRational; 2], Vec<usize>)>> {
    if !domain.is_complete() || !readback.is_current_domain(domain) {
        return Ok(None);
    }
    let mut expected = None;
    let mut ports = Vec::new();
    for address in addresses {
        let point = source.group.geometry_at(&address)?;
        if expected.as_ref().is_some_and(|expected| *expected != point) {
            return Ok(None);
        }
        let mut literal = true;
        let observations = readback.visit_original_observations(&address, |_, _, sampler| {
            literal &= literal_sampler(sampler, &point)?;
            Ok(())
        })?;
        if matches!(
            observations.correspondence,
            super::super::super::source_location::OriginalSampleProjection::Unresolved
        ) || !literal
        {
            return Ok(None);
        }
        ports.extend(observations.ports.into_iter().map(|(port, _)| port));
        expected = Some(point);
    }
    ports.sort_unstable();
    ports.dedup();
    Ok(expected.map(|point| (point, ports)))
}

/// Resolve an angular port through its physical row into the actual native node.
///
/// A refined sampler port need not be a native node. Absence retains its source
/// correspondence duty; physical row indices are never cast to native node IDs.
pub(super) fn current_node(source: &TileGroup<'_, '_, '_>, port: usize) -> Option<u32> {
    // Each stage has a different concrete source type, but owns the same
    // physical-row-to-live-node relation. Expand that lookup in its typed arm.
    macro_rules! node {
        ($plan:ident) => {
            $plan
                .assignment
                .image
                .live
                .get($plan.assignment.image.field_row(port))
                .copied()
        };
    }
    match &source.stage {
        PreparedTileRegion::Chart(plan) => node!(plan),
        PreparedTileRegion::ChartCut(plan) => node!(plan),
        PreparedTileRegion::ChartWindow(plan) => node!(plan),
        PreparedTileRegion::Planar(plan) => node!(plan),
        PreparedTileRegion::PlanarView(plan) => node!(plan),
        PreparedTileRegion::PlanarWindow(plan) => node!(plan),
        PreparedTileRegion::PlanarQuotient(plan) => node!(plan),
        PreparedTileRegion::Spherical(plan) => node!(plan),
        PreparedTileRegion::SphericalAtlas(plan) => node!(plan),
        PreparedTileRegion::SphericalWindow(plan) => node!(plan),
    }
}

/// Qualify every actual literal input of one surviving Cartesian/Chart span.
///
/// The same native-domain loan supplies occurrences and directed original limits.
/// Complete affine input laws must agree with those limits, including every sewn
/// peer and singleton. Endpoint equality alone never admits a curved input law.
pub(super) fn literal_current(
    source: &TileGroup<'_, '_, '_>,
    domain: &OriginalNativeDomain<'_>,
    original_span: usize,
    station: &mut Option<CurrentStation>,
) -> Result<Option<Vec<u32>>> {
    use crate::geometry::OriginalSource;
    if !matches!(
        source.group.source,
        OriginalSource::Planar(_) | OriginalSource::Chart(_)
    ) {
        return Ok(None);
    }
    if !domain.is_complete() {
        return Ok(None);
    }
    macro_rules! check {
        ($plan:ident) => {{
            let mut nodes = Vec::new();
            for use_ in domain.uses(original_span) {
                match use_ {
                    SurvivingNativeUse::Span(SurvivingNativeSpan { current_span, .. }) => {
                        let Some(image) = $plan.assignment.image.span(*current_span) else {
                            return Ok(None);
                        };
                        for pair in $plan.assignment.image.geometry_pairs(image) {
                            let limits = [&pair[0].parameter, &pair[1].parameter];
                            let Some(uses) =
                                super::super::super::source_location::original_interval_uses(
                                    &$plan.assignment.complex,
                                    &source.group.source,
                                    *current_span,
                                    image.sampling,
                                    limits,
                                )?
                            else {
                                return Ok(None);
                            };
                            let mut matched = false;
                            for use_ in uses {
                                let [
                                    OriginalGeometryLocation::NativeSpan {
                                        span: a,
                                        parameter: first,
                                    },
                                    OriginalGeometryLocation::NativeSpan {
                                        span: b,
                                        parameter: last,
                                    },
                                ] = use_
                                else {
                                    continue;
                                };
                                if a != original_span || b != original_span {
                                    continue;
                                }
                                matched = true;
                                let expected = [
                                    source.group.sample_geometry(original_span, &first)?,
                                    source.group.sample_geometry(original_span, &last)?,
                                ];
                                if !planar_span(
                                    &$plan.assignment.complex,
                                    *current_span,
                                    image.sampling,
                                    limits,
                                    &expected,
                                    matches!(source.group.source, OriginalSource::Chart(_)),
                                    station,
                                )? {
                                    if station.as_ref().is_some_and(|split| {
                                        image
                                            .samples
                                            .iter()
                                            .any(|sample| sample.parameter == split.parameter)
                                    }) {
                                        *station = None;
                                    }
                                    return Ok(None);
                                }
                            }
                            if !matched {
                                return Ok(None);
                            }
                        }
                    },
                    SurvivingNativeUse::Point {
                        current_node,
                        parameter,
                        ..
                    } => {
                        let expected = source.group.sample_geometry(original_span, parameter)?;
                        if !literal_sampler(
                            &$plan.assignment.complex.site_sampler(*current_node),
                            &expected,
                        )? {
                            return Ok(None);
                        }
                        nodes.push(*current_node);
                    },
                    SurvivingNativeUse::SphericalPoint { .. } => {
                        // A rounded sampler replay cannot certify an
                        // algebraic source station in this rational route.
                        return Ok(None);
                    },
                }
            }
            Ok(Some(nodes))
        }};
    }
    match &source.stage {
        PreparedTileRegion::Planar(plan) => check!(plan),
        PreparedTileRegion::PlanarView(plan) => check!(plan),
        PreparedTileRegion::PlanarWindow(plan) => check!(plan),
        PreparedTileRegion::PlanarQuotient(plan) => check!(plan),
        PreparedTileRegion::Chart(plan) => check!(plan),
        PreparedTileRegion::ChartCut(plan) => check!(plan),
        PreparedTileRegion::ChartWindow(plan) => check!(plan),
        PreparedTileRegion::SphericalWindow(_)
        | PreparedTileRegion::Spherical(_)
        | PreparedTileRegion::SphericalAtlas(_) => Ok(None),
    }
}

/// Compare complete per-use affine coefficients, not a sampled chord.
fn planar_span(
    source: &impl super::super::super::RegionSource,
    span: usize,
    sampling: super::super::super::SpanSampling,
    limits: [&super::super::super::source_location::SourceSampleParameter; 2],
    expected: &[[ExactRational; 2]; 2],
    chart: bool,
    station: &mut Option<CurrentStation>,
) -> Result<bool> {
    use std::ops::ControlFlow;

    use super::super::super::sampling::SourceSiteSampler as _;
    use super::super::super::source_placement::grid::SourceGridInterval;
    let mut any = false;
    let mut failure = None;
    let complete =
        source.visit_grid_input_intervals(span, sampling, limits, &mut |carrier, law| {
            let segment = match law {
                SourceGridInterval::Straight(segment) => segment,
                SourceGridInterval::Split(parameter) => {
                    *station = Some(CurrentStation {
                        span,
                        sampling,
                        carrier,
                        parameter,
                    });
                    return ControlFlow::Break(());
                },
                SourceGridInterval::Unresolved => return ControlFlow::Break(()),
            };
            if chart {
                // Original Chart native sampling is a scalar working
                // representation; compare in that same representation rather
                // than requiring an unrounded affine intermediate to equal it.
                for (point, expected) in segment.points().iter().zip(expected) {
                    for (coordinate, expected) in point.iter().zip(expected) {
                        match coordinate.round() {
                            Ok(value) if ExactRational::from_f64(value) == *expected => {},
                            Ok(_) => return ControlFlow::Break(()),
                            Err(error) => {
                                failure = Some(error);
                                return ControlFlow::Break(());
                            },
                        }
                    }
                }
            } else if segment.points() != expected {
                return ControlFlow::Break(());
            }
            for (endpoint, expected) in segment.endpoints().iter().zip(expected) {
                if endpoint.positioning().is_one_sided() {
                    return ControlFlow::Break(());
                }
                match endpoint.sample_exact_xy() {
                    Ok(actual) if actual == *expected => {},
                    Ok(_) => return ControlFlow::Break(()),
                    Err(error) => {
                        failure = Some(error);
                        return ControlFlow::Break(());
                    },
                }
            }
            any = true;
            ControlFlow::Continue(())
        })?;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(complete.is_continue() && any)
}

/// Singleton closure retains every actual input and its positioning obligation.
fn literal_sampler(
    sampler: &(impl super::super::super::sampling::SourceSiteSampler + ?Sized),
    expected: &[ExactRational; 2],
) -> Result<bool> {
    use std::ops::ControlFlow;

    let mut any = false;
    let completed = super::super::super::sampling::try_visit_geometry_uses(sampler, |leaf| {
        if leaf.positioning().is_one_sided() || leaf.sample_exact_xy()? != *expected {
            return Ok(ControlFlow::Break(()));
        }
        any = true;
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(completed.is_continue() && any)
}

/// Native geometry-clock counterparts, without converting an angular station.
fn native_carriers(
    domain: &OriginalNativeDomain<'_>,
    interval: [&OriginalGeometryLocation; 2],
) -> Result<Option<Vec<usize>>> {
    // These checks need the whole current carrier's input law, not a common
    // sampler clock. A literal wall and a ray fraction can name the same span.
    if let [Some(a), Some(b)] = interval.map(OriginalGeometryLocation::native_span) {
        return Ok((a == b).then(|| vec![a]));
    }
    match interval {
        [
            OriginalGeometryLocation::Root { root: a, .. },
            OriginalGeometryLocation::Root { root: b, .. },
        ] if a == b => {
            let Some(roots) = domain.spherical_roots()? else {
                return Ok(None);
            };
            // A point address may lie anywhere on this root. Qualify its WHOLE
            // geometric carrier instead of converting the point's angular clock.
            let whole = [ExactRational::zero(), ExactRational::one()].map(|parameter| {
                OriginalGeometryLocation::Root {
                    root: *a,
                    parameter,
                }
            });
            let Some((chain, _)) = roots.whole_root(whole.each_ref()) else {
                return Ok(None);
            };
            // This asks for an input-bank law on each WHOLE carrier. Directed
            // station and rotation correspondence remain with the mixed checker.
            Ok((!chain.is_empty())
                .then(|| chain.iter().map(OriginalNativeInterval::span).collect()))
        },
        _ => Ok(None),
    }
}

/// Use an original contributor's declared circle, qualified on all current inputs.
fn native_inputs(
    source: &TileGroup<'_, '_, '_>,
    domain: &OriginalNativeDomain<'_>,
    span: usize,
) -> Result<bool> {
    for root in source.group.native_span_roots(span)? {
        let Some(circle) = SourceCircle::for_root(source.group.source.catalog(), root)? else {
            continue;
        };
        // The retained original supplies the whole circle, not a rounded image
        // or two sampled endpoints. Every current contributor still owes its law.
        if source.stage.current_circle_inputs(domain, span, &circle)? {
            return Ok(true);
        }
    }
    Ok(false)
}
