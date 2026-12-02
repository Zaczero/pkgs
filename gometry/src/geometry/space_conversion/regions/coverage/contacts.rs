//! Original-source observations behind proposed cross-group contacts.
//!
//! Candidate sites nominate named original intervals. This phase projects only
//! on those carrier spans and evaluates foreign samplers through the held map.
//! Its ports enter the complete native drawing together; neither a chord fraction
//! nor an isolated observation establishes a shared contact or field preference.

use super::input::CoverageGroup;
use super::joint::{IntervalOrigin, JointDrawing, JointPosition, JointProbe};
use super::position::{ProjectionImage, ProjectionPosition};
use super::projection::{
    self, ComparisonChord, ComparisonSite, OriginalPointLocations, SourceLocationAttempt,
};
use super::relation::PairSide;
use crate::crs::{GeodesicMetric, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::topology::MappedSampleRequest;
use crate::geometry::{ExactRational, Point, SourceArcContext, SourceCurve};

/// A generated geometric location on one immutable original carrier span.
#[derive(Clone)]
pub(super) struct CarrierPoint {
    pub(super) span: usize,
    pub(super) parameter: ExactRational,
}

/// All original contributors to one candidate physical contact.
#[derive(Clone)]
pub(super) struct ContactEvent {
    pub(super) carrier: Vec<CarrierPoint>,
    /// Verbatim original geometry recipes for a carrier-led shared station.
    pub(super) carrier_originals: Vec<super::super::source_location::OriginalGeometryLocation>,
    pub(super) foreign: Vec<OriginalPointLocations>,
}

impl ContactEvent {
    /// Immutable geometry intent on one original side, preserving selected recipes.
    pub(super) fn original_locations(
        &self,
        side: PairSide,
    ) -> impl Iterator<Item = super::super::source_location::OriginalGeometryLocation> + '_ {
        self.carrier
            .iter()
            .filter(move |_| matches!(side, PairSide::Carrier))
            .map(
                |sample| super::super::source_location::OriginalGeometryLocation::NativeSpan {
                    span: sample.span,
                    parameter: sample.parameter.clone(),
                },
            )
            .chain(
                self.carrier_originals
                    .iter()
                    .filter(move |_| matches!(side, PairSide::Carrier))
                    .cloned(),
            )
            .chain(
                self.foreign
                    .iter()
                    .filter(move |_| matches!(side, PairSide::Foreign))
                    .flat_map(OriginalPointLocations::original_locations),
            )
    }
}

/// Source observations awaiting one complete native common-site decision.
///
/// These values belong to this prepared image and held operation. Refining or
/// replacing the image discards the entire observation set.
pub(super) struct ContactObservations<Hint = Point> {
    pub(super) events: Vec<ContactEvent>,
    pub(super) probes: Vec<JointProbe>,
    pub(super) refinement: Vec<MappedSampleRequest<Hint>>,
    /// Existing original intents awaiting source materialization without a fan.
    pub(super) original_intents: Vec<OriginalPointLocations>,
}

/// Return every nominated contact to its named original source intervals.
///
/// Structural atlas guards have no original contributor here. Native original
/// interfaces retain their own row sides, including internal recipient borders.
/// All numerical foreign locations remain unqualified for original fields.
#[expect(
    clippy::indexing_slicing,
    reason = "foreign chord ordinals come from this image's immutable joint-input bindings"
)]
pub(super) fn observe<Position: ProjectionPosition>(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    prepared: &ProjectionImage<'_, '_, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
    chords: &[ComparisonChord],
    current_sites: &[ComparisonSite],
    drawing: &JointDrawing,
) -> Result<ContactObservations<Position::Hint>> {
    use crate::geometry::{OriginalSource, TopologyDomain};

    let chart_identity = coordinates.is_coordinate_identity()
        && matches!(
            (coordinates.source_domain(), coordinates.target_domain()),
            (TopologyDomain::Chart(source), TopologyDomain::Chart(target)) if source == target
        )
        && matches!(carrier.source, OriginalSource::Chart(_))
        && matches!(foreign.source, OriginalSource::Chart(_));
    let mut output = ContactObservations {
        events: Vec::new(),
        probes: Vec::new(),
        refinement: Vec::new(),
        original_intents: Vec::new(),
    };
    let mut chart_records = None;
    for site in drawing.sites()? {
        let event = output.events.len();
        let mut locations = ContactEvent {
            carrier: Vec::new(),
            carrier_originals: Vec::new(),
            foreign: Vec::new(),
        };
        let mut probes = Vec::with_capacity(site.uses.len());
        for use_ in &site.uses {
            let IntervalOrigin::Carrier { span, parameters } = &use_.binding.origin else {
                continue;
            };
            if carrier.geometry.interface(*span).is_none() {
                continue;
            }
            // Native noding names the already sampled end of this input. An
            // inverse projection of its displayed position can move that end
            // into the interval, even when the original station is exact.
            let (location, point) = carrier_location_with_endpoints(
                carrier,
                *span,
                parameters,
                &site.position,
                use_.endpoints,
            )?;
            probes.push(JointProbe::exact(
                event,
                probes.len(),
                PairSide::Carrier,
                point,
            ));
            locations.carrier.push(location);
        }
        if locations.carrier.is_empty() {
            continue;
        }
        let mut needs_refinement = false;
        let mut attached_original = false;
        let mut endpoint_node = None;
        let mut endpoint_complete = chart_identity;
        for use_ in &site.uses {
            if let IntervalOrigin::ForeignSite { site } = use_.binding.origin {
                endpoint_complete = false;
                let input = &current_sites[site];
                if !input.originals.is_empty() {
                    probes.push(JointProbe::from_site(event, probes.len(), site, input));
                    locations.foreign.push(OriginalPointLocations {
                        roots: Vec::new(),
                        originals: input.originals.clone(),
                    });
                }
                // Partial point correspondence stays on PairProposal.sites.
                // Found original intent participates but cannot certify the pair.
                continue;
            }
            let IntervalOrigin::Foreign { chord } = use_.binding.origin else {
                continue;
            };
            let sampler = &chords[chord];
            if !sampler.has_original_geometry() {
                continue;
            }
            let near = if let JointPosition::Planar(point) = &site.position {
                point.clone()
            } else {
                let proxy = SourceCurve::<GeodesicMetric>::new(
                    sampler
                        .native_points()
                        .expect("native angular chords have finite coordinate ports"),
                    SourceArcContext::new(coordinates.target_domain(), None),
                )?;
                on_position(&site.position, |point| {
                    let observed = Point::new_raw_xy(point[0].round()?, point[1].round()?);
                    let station = proxy.projection_parameter(observed)?;
                    let foot = proxy.sample_xy(station)?;
                    Ok(Located {
                        value: (*point).clone(),
                        point: [
                            ExactRational::from_f64(foot.x),
                            ExactRational::from_f64(foot.y),
                        ],
                    })
                })?
                .value
            };
            match projection::locate(prepared, coordinates, sampler, &near)? {
                SourceLocationAttempt::Located(sample) => {
                    let mut original =
                        projection::original_locations(&prepared.region, sampler, &sample)?;
                    // These are recipes already bound to this actual current
                    // port or node. A shared through-site must not discard an
                    // explicitly selected original merely because its source
                    // fraction lies in the interior.
                    attached_original |= !original.originals.is_empty();
                    if let crate::geometry::OriginalSource::Chart(source) = &foreign.source {
                        use super::super::RegionSource as _;
                        let mut retained = Vec::new();
                        for address in original.originals {
                            let keep = if let super::super::source_location::OriginalGeometryLocation::NativeSpan { span, .. } = &address {
                                let dart = u32::try_from(*span).expect("admitted original span").wrapping_mul(2);
                                !source.source_ranges(dart)?.is_empty()
                            } else {
                                true
                            };
                            if keep {
                                retained.push(address);
                            }
                        }
                        original.originals = retained;
                    }
                    if let Some(native) = projection::original_chart_sample_locations(
                        &prepared.region,
                        &foreign.source,
                        sampler,
                        &sample,
                    )? {
                        original.originals.extend(native);
                        super::super::source_location::order_original_addresses(
                            &mut original.originals,
                        )?;
                    }
                    if original.roots.is_empty() && original.originals.is_empty() {
                        endpoint_complete = false;
                        continue;
                    }
                    if endpoint_complete {
                        let side = match use_.endpoints {
                            [true, false] => Some(0),
                            [false, true] => Some(1),
                            _ => None,
                        };
                        let node = if let Some(side) = side
                            && sample.source_recipe() == &sampler.parameters[side]
                        {
                            projection::original_chart_endpoint_node(
                                &prepared.region,
                                &foreign.source,
                                sampler,
                                side,
                            )?
                        } else {
                            None
                        };
                        if let Some(node) = node {
                            if endpoint_node.is_some_and(|previous| previous != node) {
                                endpoint_complete = false;
                            }
                            endpoint_node = Some(node);
                        } else {
                            endpoint_complete = false;
                        }
                    }
                    probes.push(JointProbe::from_location(
                        event,
                        probes.len(),
                        chord,
                        sample,
                    ));
                    locations.foreign.push(original);
                },
                SourceLocationAttempt::Refine(near) => {
                    output.refinement.push(MappedSampleRequest::Curve {
                        edge: chord,
                        near: Position::feedback_hint(&sampler.rational_points(), &near)?,
                    });
                    needs_refinement = true;
                },
            }
        }
        if needs_refinement || locations.foreign.is_empty() {
            if attached_original {
                output.original_intents.extend(
                    locations
                        .foreign
                        .into_iter()
                        .filter(|point| !point.originals.is_empty()),
                );
            }
            continue;
        }
        // A through-site introduced only by the two samplers along a common
        // interface is a shared station, not an original contact fan. Keep a
        // real original endpoint or an independent departure: either can carry
        // a stored T-node or a genuine crossing obligation.
        let interior_station = locations
            .carrier
            .iter()
            .all(|point| !point.parameter.is_zero() && !point.parameter.is_one())
            && locations.foreign.iter().all(|point| {
                let mut originals = point.original_locations().peekable();
                originals.peek().is_some()
                    && originals.all(|address| match address {
                        super::super::source_location::OriginalGeometryLocation::NativeSpan {
                            parameter,
                            ..
                        }
                        | super::super::source_location::OriginalGeometryLocation::Root {
                            parameter,
                            ..
                        } => !parameter.is_zero() && !parameter.is_one(),
                        super::super::source_location::OriginalGeometryLocation::CoordinateCircleWall {
                            ..
                        } => true,
                    })
            });
        let generated_node = if endpoint_complete && !interior_station {
            if chart_records.is_none() {
                chart_records = Some(
                    carrier
                        .chart_original_records()?
                        .zip(foreign.chart_original_records()?),
                );
            }
            if let Some((carrier_records, foreign_records)) =
                chart_records.as_ref().and_then(Option::as_ref)
            {
                chart_generated_through_node(
                    carrier,
                    foreign,
                    carrier_records,
                    foreign_records,
                    &site.position,
                    &locations,
                    endpoint_node,
                )?
            } else {
                false
            }
        } else {
            false
        };
        if (interior_station || generated_node)
            && !site
                .uses
                .iter()
                .any(|use_| matches!(use_.binding.origin, IntervalOrigin::ForeignSite { .. }))
            && drawing.shared_through_site(site.node, carrier, foreign, prepared, chords)?
        {
            if attached_original || generated_node {
                output.original_intents.extend(
                    locations
                        .foreign
                        .into_iter()
                        .filter(|point| !point.originals.is_empty()),
                );
            }
            continue;
        }
        output.events.push(locations);
        output.probes.extend(probes);
    }
    Ok(output)
}

/// Establish a generated original Chart node on both sides of an identity map.
///
/// Native-span endpoint labels alone do not confer original record identity.
/// Every carrier location must name the same actual original node, the foreign
/// node comes from the complete current Source endpoint loan, neither node is
/// stored, and their unchanged source coordinates must occur at this joint
/// site. This establishes point ancestry only, not a shared curve or fields.
fn chart_generated_through_node(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    carrier_records: &std::collections::BTreeSet<u32>,
    foreign_records: &std::collections::BTreeSet<u32>,
    position: &JointPosition,
    contact: &ContactEvent,
    foreign_node: Option<u32>,
) -> Result<bool> {
    use super::super::RegionSource as _;
    use crate::geometry::OriginalSource;

    let (
        OriginalSource::Chart(carrier_chart),
        OriginalSource::Chart(foreign_chart),
        Some(foreign_node),
    ) = (&carrier.source, &foreign.source, foreign_node)
    else {
        return Ok(false);
    };
    if foreign.chart_stored_node(foreign_records, foreign_node)? != Some(false) {
        return Ok(false);
    }
    let mut carrier_node = None;
    for point in &contact.carrier {
        let Some(node) = carrier.chart_endpoint_node(point.span, &point.parameter) else {
            return Ok(false);
        };
        if carrier.chart_stored_node(carrier_records, node)? != Some(false)
            || carrier_node.is_some_and(|previous| previous != node)
        {
            return Ok(false);
        }
        carrier_node = Some(node);
    }
    let Some(carrier_node) = carrier_node else {
        return Ok(false);
    };
    let point = carrier_chart.source_exact_site(carrier_node)?;
    if foreign_chart.source_exact_site(foreign_node)? != point {
        return Ok(false);
    }
    let JointPosition::Chart(ports) = position else {
        return Ok(false);
    };
    Ok(ports
        .iter()
        .any(|port| port.x == point[0] && port.y == point[1]))
}

/// Prefer this input's native sampled endpoint without granting stored-record credit.
pub(super) fn carrier_location_with_endpoints(
    carrier: &CoverageGroup,
    span: usize,
    parameters: &[ExactRational; 2],
    position: &JointPosition,
    endpoints: [bool; 2],
) -> Result<(CarrierPoint, [ExactRational; 2])> {
    let sampled = match endpoints {
        [true, false] => Some(&parameters[0]),
        [false, true] => Some(&parameters[1]),
        [true, true] if parameters[0] == parameters[1] => Some(&parameters[0]),
        _ => None,
    };
    if let Some(parameter) = sampled {
        Ok((
            CarrierPoint {
                span,
                parameter: parameter.clone(),
            },
            carrier.sample_geometry(span, parameter)?,
        ))
    } else {
        carrier_location(carrier, span, parameters, position)
    }
}

/// Locate only the prescribed original carrier interval, preserving chart banks.
pub(super) fn carrier_location(
    carrier: &CoverageGroup,
    span: usize,
    parameters: &[ExactRational; 2],
    position: &JointPosition,
) -> Result<(CarrierPoint, [ExactRational; 2])> {
    let located = on_position(position, |point| {
        let (location, point) = carrier_point(carrier, span, parameters, point)?;
        Ok(Located {
            value: location.parameter,
            point,
        })
    })?;
    Ok((
        CarrierPoint {
            span,
            parameter: located.value,
        },
        located.point,
    ))
}

/// Project one native-coordinate point only on the prescribed original interval.
pub(super) fn carrier_point(
    carrier: &CoverageGroup,
    span: usize,
    parameters: &[ExactRational; 2],
    point: &[ExactRational; 2],
) -> Result<(CarrierPoint, [ExactRational; 2])> {
    let parameter = carrier.project_geometry(span, point)?;
    let [low, high] = parameters;
    let parameter = if parameter.try_cmp(low)?.is_lt() {
        low.clone()
    } else if parameter.try_cmp(high)?.is_gt() {
        high.clone()
    } else {
        parameter
    };
    let point = carrier.sample_geometry(span, &parameter)?;
    Ok((CarrierPoint { span, parameter }, point))
}

/// A source-native projection and its geometric foot, before binary64 narrowing.
struct Located<T> {
    value: T,
    point: [ExactRational; 2],
}

/// Choose a chart bank against the named curve, retaining all exact point data.
///
/// Chart aliases differ by period or pole gauge. Latitude residual selects the
/// incident source gauge first; longitude residual breaks equal-latitude ties.
/// This is chart spelling selection, not a physical-distance metric or a search
/// among unrelated originals. Cartesian and spherical sites have one spelling.
fn on_position<T>(
    position: &JointPosition,
    mut locate: impl FnMut(&[ExactRational; 2]) -> Result<Located<T>>,
) -> Result<Located<T>> {
    match position {
        JointPosition::Planar(point) => locate(point),
        JointPosition::Spherical { point } => locate(&[
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ]),
        JointPosition::Chart(ports) => {
            let mut best: Option<(Located<T>, [ExactRational; 2])> = None;
            for port in ports {
                let point = [port.x.clone(), port.y.clone()];
                let candidate = locate(&point)?;
                let residual = [
                    absolute_difference(&point[1], &candidate.point[1])?,
                    absolute_difference(&point[0], &candidate.point[0])?,
                ];
                let replace = match &best {
                    None => true,
                    Some((_, old)) => {
                        let y = residual[0].try_cmp(&old[0])?;
                        y.is_lt() || (y.is_eq() && residual[1].try_cmp(&old[1])?.is_lt())
                    },
                };
                if replace {
                    best = Some((candidate, residual));
                }
            }
            Ok(best
                .expect("a physical chart site retains at least one port")
                .0)
        },
    }
}

fn absolute_difference(a: &ExactRational, b: &ExactRational) -> Result<ExactRational> {
    let difference = a.try_subtract(b)?;
    if difference.try_cmp(&ExactRational::zero())?.is_lt() {
        ExactRational::zero().try_subtract(&difference)
    } else {
        Ok(difference)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::ExpansionBudget;
    use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::RequestedImage;
    use crate::geometry::space_conversion::regions::coverage::input::{
        CapturedCoverage, CoverageBatch,
    };
    use crate::geometry::space_conversion::regions::coverage::joint::{
        JointBuild, JointProbeOutcome,
    };
    use crate::geometry::space_conversion::regions::coverage::projection::ComparisonProjection;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};

    fn rows(wkt: &str) -> ArrayRows {
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(wkt).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_through_node_requires_complete_unstored_original_nodes_at_the_site() {
        use super::super::super::RegionSource as _;
        use crate::geometry::OriginalSource;
        use crate::geometry::graph::CellTopology as _;
        use crate::geometry::topology::ExactChartPoint;

        let crs = crs_arc_static("OGC:CRS84");
        let carrier_space = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
        let foreign_space = Space::new(
            Frame::new(Some(crs), Some(2020.0)).unwrap(),
            GeometryModel::Chart,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 0,2 2,0 0))").with_directed_regions(),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 2,0 2,0 0))").with_directed_regions(),
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let carrier_records = carrier.chart_original_records().unwrap().unwrap();
        let foreign_records = foreign.chart_original_records().unwrap().unwrap();
        let at = |group: &CoverageGroup, xy: [f64; 2]| {
            let OriginalSource::Chart(source) = &group.source else {
                unreachable!();
            };
            let xy = xy.map(ExactRational::from_f64);
            let mut node = None;
            let mut points = Vec::new();
            for interface in &group.geometry.interfaces {
                for (end, native) in source.span_nodes(interface.span).into_iter().enumerate() {
                    if source.source_exact_site(native).unwrap() == xy {
                        assert!(node.is_none_or(|previous| previous == native));
                        node = Some(native);
                        points.push(CarrierPoint {
                            span: interface.span,
                            parameter: if end == 0 {
                                ExactRational::zero()
                            } else {
                                ExactRational::one()
                            },
                        });
                    }
                }
            }
            (
                node.expect("the fixture has this original native node"),
                points,
            )
        };
        let (carrier_mid, carrier_points) = at(carrier, [1.0, 1.0]);
        let (foreign_mid, _) = at(foreign, [1.0, 1.0]);
        let (_, stored_points) = at(carrier, [0.0, 0.0]);
        let (foreign_stored, _) = at(foreign, [0.0, 0.0]);
        assert!(!carrier_records.contains(&carrier_mid));
        assert!(!foreign_records.contains(&foreign_mid));
        assert!(foreign_records.contains(&foreign_stored));
        let position = JointPosition::Chart(vec![ExactChartPoint::from_rationals(
            ExactRational::one(),
            ExactRational::one(),
        )]);
        let contact = ContactEvent {
            carrier: carrier_points,
            carrier_originals: Vec::new(),
            foreign: Vec::new(),
        };
        assert!(
            chart_generated_through_node(
                carrier,
                foreign,
                &carrier_records,
                &foreign_records,
                &position,
                &contact,
                Some(foreign_mid),
            )
            .unwrap()
        );
        for node in [None, Some(foreign_stored)] {
            assert!(
                !chart_generated_through_node(
                    carrier,
                    foreign,
                    &carrier_records,
                    &foreign_records,
                    &position,
                    &contact,
                    node,
                )
                .unwrap()
            );
        }
        let stored = ContactEvent {
            carrier: stored_points,
            carrier_originals: Vec::new(),
            foreign: Vec::new(),
        };
        assert!(
            !chart_generated_through_node(
                carrier,
                foreign,
                &carrier_records,
                &foreign_records,
                &position,
                &stored,
                Some(foreign_mid),
            )
            .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_crossing_keeps_exact_foreign_geometry_through_common_site_and_grid_affine() {
        use crate::geometry::{ExactDyadic, TileGrid};

        let origin = 1e15;
        let crs = crs_arc_static("EPSG:3857");
        let carrier_space = Space::planar(Frame::Crs(crs.clone()));
        // Clearing an epoch requests no temporal motion. These remain distinct
        // complete original Spaces while their actual XY operation is identity.
        let foreign_space = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({origin} 0,{} 0,{} -0.5,{origin} -0.5,{origin} 0))",
                        origin + 1.0,
                        origin + 1.0,
                    )),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({origin} -2,{} 1,{} -2,{origin} -2))",
                        origin + 1.0,
                        origin + 1.0,
                    )),
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        assert_eq!(captured.groups.len(), 2);
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        let x = ExactRational::from_f64(origin).try_add(&fraction).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    assert!(coordinates.is_coordinate_identity());
                    let intervals = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("finite Cartesian crossing needs no angular subdivision");
                    };
                    assert!(
                        !drawing
                            .foreign_feedback::<Point>(carrier, foreign, &prepared, &intervals)?
                            .is_empty(),
                        "an actual interior crossing still nominates its source interval"
                    );
                    let ContactObservations {
                        events,
                        probes,
                        refinement,
                        ..
                    } = observe(
                        carrier,
                        foreign,
                        &prepared,
                        coordinates,
                        &intervals,
                        &[],
                        &drawing,
                    )?;
                    assert!(refinement.is_empty());
                    let event = events
                        .iter()
                        .position(|event| {
                            event.carrier.iter().any(|location| {
                                let point = carrier
                                    .sample_geometry(location.span, &location.parameter)
                                    .unwrap();
                                point[0].try_cmp(&x).unwrap().is_eq() && point[1].is_zero()
                            })
                        })
                        .expect(
                            "the sloping foreign edge meets the original horizontal carrier at 2/3",
                        );
                    let root = events[event]
                        .foreign
                        .iter()
                        .flat_map(|point| &point.roots)
                        .find(|location| {
                            let Some(RootSourceData::PlanarEdge([a, b])) =
                                foreign.source.catalog().source_root(location.root)
                            else {
                                return false;
                            };
                            let same = crate::geometry::same_topological_coordinate;
                            same(a.x, origin)
                                && same(a.y, -2.0)
                                && same(b.x, origin + 1.0)
                                && same(b.y, 1.0)
                        })
                        .expect("the contact retains the actual original sloping root");
                    assert!(root.parameter.try_cmp(&fraction)?.is_eq());
                    let JointBuild::Drawing(rebuilt) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        probes,
                    )?
                    else {
                        panic!("exact Cartesian contact ports need no angular subdivision");
                    };
                    let site = rebuilt
                        .probe_outcomes()
                        .into_iter()
                        .find_map(|outcome| match outcome {
                            JointProbeOutcome::Common {
                                event: candidate,
                                site,
                            } if candidate == event => Some(site),
                            JointProbeOutcome::Common { .. }
                            | JointProbeOutcome::Distinct { .. }
                            | JointProbeOutcome::NeedsConstruction { .. } => None,
                        })
                        .expect("all original incident ports must share one actual native site");
                    let JointPosition::Planar([x, y]) = rebuilt.position(site)? else {
                        panic!("the common Cartesian event retains exact geometry");
                    };
                    let grid = TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256)?;
                    let [local, _] = grid.position_exact(&x, &y)?;
                    let expected =
                        ExactRational::new(ExactDyadic::from_i64(512), ExactDyadic::from_i64(3))?;
                    assert!(local.try_cmp(&expected)?.is_eq());
                    assert_eq!(local.round()?.round_ties_even(), 171.0);
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn unattainable_scalar_contacts_cannot_use_brackets_as_common_points() {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let x = operation
            .with_request(|coordinates| {
                coordinates
                    .map_sample_xy(Point::new_raw_xy(1.0, 0.0))
                    .map(|point| point.x)
            })
            .unwrap();
        // Four consecutive target ordinates near latitude 66° resolve more
        // levels than the native source-latitude spelling. At least one contact
        // therefore lies between attainable scalar observations.
        let y = 10_000_000.0_f64;
        let levels = [
            y,
            y.next_up(),
            y.next_up().next_up(),
            y.next_up().next_up().next_up(),
        ];
        let strips = levels
            .array_windows::<2>()
            .map(|&[low, high]| {
                crate::io::parse_wkt(&format!(
                    "POLYGON(({} {low},{} {low},{} {high},{} {high},{} {low}))",
                    x - 1.0,
                    x + 1.0,
                    x + 1.0,
                    x - 1.0,
                    x - 1.0,
                ))
                .unwrap()
            })
            .collect();
        let carrier_rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(strips)),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: carrier_rows,
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0,2 0,1 80,1 0))").with_directed_regions(),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection.with_image(&RequestedImage::Whole, &mut work, |prepared, coordinates, _| {
            let intervals = projection::chords(&prepared, coordinates)?;
            let JointBuild::Drawing(drawing) =
                JointDrawing::from_projection(&super::super::joint::CarrierCuts::new(carrier), &intervals, &[], Vec::new())?
            else {
                panic!("finite Cartesian contacts need no angular subdivision");
            };
            let ContactObservations { events, probes, refinement, .. } =
                observe(carrier, foreign, &prepared, coordinates, &intervals, &[], &drawing)?;
            assert!(refinement.is_empty());
            let mut observations = std::collections::BTreeMap::<_, Vec<_>>::new();
            for (event, point) in probes.iter().filter_map(JointProbe::selected_observation) {
                observations.entry(event).or_default().push(point);
            }
            let mut scalar_misses = 0;
            let mut missed_events = std::collections::BTreeSet::new();
            let mut contacts = Vec::new();
            for (event, contact) in events.iter().enumerate() {
                for original in &contact.carrier {
                    let point = carrier.sample_geometry(original.span, &original.parameter)?;
                    let y = point[1].round()?;
                    if !levels.contains(&y) {
                        continue;
                    }
                    contact.foreign.iter().flat_map(|point| &point.roots).find(|location| {
                        matches!(
                            foreign.source.catalog().source_root(location.root),
                            Some(RootSourceData::ChartEdge { points, .. })
                                if points.iter().all(|point| crate::geometry::same_topological_coordinate(point.x, 1.0))
                        )
                    }).expect("the contact retains the original meridian root");
                    let missed = observations[&event].iter().any(|observed| observed[1] != point[1]);
                    scalar_misses += usize::from(missed);
                    if missed {
                        missed_events.insert(event);
                    }
                    contacts.push(event);
                }
            }
            contacts.sort_unstable();
            contacts.dedup();
            assert_eq!(contacts.len(), levels.len());
            assert!(scalar_misses > 0, "the fixture must exercise a non-attainable scalar contact");
            let JointBuild::Drawing(rebuilt) =
                JointDrawing::from_projection(&super::super::joint::CarrierCuts::new(carrier), &intervals, &[], probes)?
            else {
                panic!("bounded meridian neighborhoods are short Cartesian intervals");
            };
            let outcomes = rebuilt.probe_outcomes();
            for event in contacts {
                if missed_events.contains(&event) {
                    assert!(outcomes.iter().any(|outcome| {
                        matches!(outcome,
                            JointProbeOutcome::NeedsConstruction { event: candidate }
                            | JointProbeOutcome::Distinct { event: candidate }
                            if *candidate == event)
                    }), "a non-attainable selected observation cannot use a crossing bracket as a common point");
                }
            }
            Ok(())
        }).unwrap();
    }

    #[rstest::rstest]
    #[case::cartesian(GeometryModel::Planar, GeometryModel::Chart)]
    #[case::chart(GeometryModel::Chart, GeometryModel::Planar)]
    #[case::spherical(GeometryModel::Spherical, GeometryModel::Chart)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn original_contact_observations_reenter_one_native_drawing(
        #[case] carrier_model: GeometryModel,
        #[case] foreign_model: GeometryModel,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let carrier_space = Space::new(frame.clone(), carrier_model).unwrap();
        let foreign_space = Space::new(frame, foreign_model).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: {
                        let rows = rows("POLYGON((0 0,1 0,1 1,0 1,0 0))");
                        if carrier_model == GeometryModel::Planar {
                            rows
                        } else {
                            rows.with_directed_regions()
                        }
                    },
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: {
                        let rows = rows("POLYGON((1 0,2 0,2 1,1 1,1 0))");
                        if foreign_model == GeometryModel::Planar {
                            rows
                        } else {
                            rows.with_directed_regions()
                        }
                    },
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        assert_eq!(captured.groups.len(), 2);
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    let intervals = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("short meridians need no source subdivision");
                    };
                    let ContactObservations {
                        events,
                        probes,
                        refinement,
                        ..
                    } = observe(
                        carrier,
                        foreign,
                        &prepared,
                        coordinates,
                        &intervals,
                        &[],
                        &drawing,
                    )?;
                    assert!(refinement.is_empty());
                    assert!(
                        events.len() >= 2,
                        "both original shared-border endpoints must be observed"
                    );
                    for event in &events {
                        assert!(!event.carrier.is_empty());
                        assert!(!event.foreign.is_empty());
                        for point in &event.foreign {
                            assert!(!point.roots.is_empty());
                            for location in &point.roots {
                                assert!((0.0..=1.0).contains(&location.parameter.round()?));
                                let points = match foreign
                                    .source
                                    .catalog()
                                    .source_root(location.root)
                                    .unwrap()
                                {
                                    RootSourceData::PlanarEdge(points)
                                    | RootSourceData::ChartEdge { points, .. }
                                    | RootSourceData::SphericalEdge { points, .. } => points,
                                    RootSourceData::Point(_) => {
                                        panic!("polygon interfaces retain edge roots")
                                    },
                                };
                                assert!(points.iter().all(|point| (1.0..=2.0).contains(&point.x)));
                            }
                        }
                    }
                    let JointBuild::Drawing(rebuilt) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        probes,
                    )?
                    else {
                        panic!("constant source observations do not create long arcs");
                    };
                    let outcomes = rebuilt.probe_outcomes();
                    assert_eq!(outcomes.len(), events.len());
                    assert!(
                        outcomes
                            .iter()
                            .all(|outcome| matches!(outcome, JointProbeOutcome::Common { .. })),
                        "original contact ports: {:#?}",
                        rebuilt.probe_image_report()?
                    );
                    Ok(())
                },
            )
            .unwrap();
    }
}
