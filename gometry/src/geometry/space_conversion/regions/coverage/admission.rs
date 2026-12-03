//! Joint operation lifetime for original-global directed pair admission.
//!
//! Every direct comparison targets an immutable original group, independently of
//! the eventual render Space. Both directions remain distinct obligations. Pair
//! results and consumer state are provisional until the complete held set passes
//! its final reader guards; only cumulative work survives an attempt retry.

use std::ops::ControlFlow;

use super::comparison::PairProposal;
use super::input::CapturedCoverage;
use super::interface_cuts::OriginalInterfaceDirectory;
use super::interfaces::OriginalPairRelations;
use super::position::ProjectionPosition;
use super::projection::ComparisonProjection;
use crate::crs::{SpaceCoordinateRequest, SpaceCoordinateTransform};
use crate::error::{ResourceError, Result};
use crate::geometry::space_conversion::cartesian::WorldPosition;
use crate::geometry::topology::MappedSampleRequest;
use crate::geometry::{ExpansionBudget, GeometryErrorKind, OriginalSource, Point, TopologyDomain};

pub(super) mod bounded;

/// One actual direction between two immutable original groups.
///
/// The carrier's native model selects its representation. There is no scalar
/// intermediate for Cartesian comparison and no tile frame for world geometry.
pub(super) enum DirectedComparison<'source> {
    Cartesian(ComparisonProjection<'source, WorldPosition>),
    Native(ComparisonProjection<'source, Point>),
}

/// Full overlap under the actual unchanged geographic point interpretation.
///
/// Curve models may differ, but an open native face cannot avoid a Full native
/// point domain. This does not transport Full through a projection, infer a target
/// background, or turn a finite successful observation into a global map proof.
fn identity_background_overlap(
    coordinates: &SpaceCoordinateTransform,
    carrier: &super::input::CoverageGroup,
    foreign: &super::input::CoverageGroup,
) -> bool {
    if !coordinates.is_coordinate_identity() {
        return false;
    }
    let same_points = match (coordinates.source_domain(), coordinates.target_domain()) {
        (
            TopologyDomain::Chart(source) | TopologyDomain::Spherical(source),
            TopologyDomain::Chart(target) | TopologyDomain::Spherical(target),
        ) => source == target,
        _ => false,
    };
    same_points
        && ((carrier.geometry.has_full_row() && foreign.geometry.has_area())
            || (foreign.geometry.has_full_row() && carrier.geometry.has_area()))
}

/// A stored endpoint of an occupied original boundary strictly inside its peer.
///
/// With coordinate identity the endpoint's adjacent occupied sector then
/// overlaps the peer's open occupied face. Neither represented chords nor
/// an unselected original record can establish this witness.
fn identity_interior_overlap(
    carrier: &super::input::CoverageGroup,
    foreign: &super::input::CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<bool> {
    use crate::geometry::Loc;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};

    let ((TopologyDomain::Chart(source_frame), TopologyDomain::Spherical(target_frame))
    | (TopologyDomain::Spherical(source_frame), TopologyDomain::Chart(target_frame))) =
        (coordinates.source_domain(), coordinates.target_domain())
    else {
        return Ok(false);
    };
    if !coordinates.is_coordinate_identity() || source_frame != target_frame {
        return Ok(false);
    }
    let chart_query = match &carrier.source {
        OriginalSource::Chart(chart) => Some(chart.area_query()?),
        OriginalSource::Spherical(_) => None,
        OriginalSource::Planar(_) => unreachable!("the carrier is geographic"),
    };
    for interface in &foreign.geometry.interfaces {
        let nodes = match &foreign.source {
            OriginalSource::Chart(chart) => chart.span_nodes(interface.span),
            OriginalSource::Spherical(sphere) => sphere.span_nodes(interface.span),
            OriginalSource::Planar(_) => unreachable!("the foreign source is geographic"),
        };
        for root in foreign.native_span_roots(interface.span)? {
            let Some((frame, points, images)) =
                (match (&foreign.source, foreign.source.catalog().source_root(root)) {
                    (
                        OriginalSource::Chart(chart),
                        Some(RootSourceData::ChartEdge {
                            frame,
                            points,
                            longitude,
                        }),
                    ) if longitude.is_none_or(|branch| branch.periods() == 0) => chart
                        .conversion_original_images(root)
                        .map(|images| (*frame, points, images)),
                    (
                        OriginalSource::Spherical(sphere),
                        Some(RootSourceData::SphericalEdge { frame, points }),
                    ) => sphere
                        .original_images(root)
                        .map(|images| (*frame, points, images)),
                    _ => None,
                })
            else {
                continue;
            };
            let bounds = crate::geometry::Bounds::new_raw(
                points[0].x.min(points[1].x),
                points[0].y.min(points[1].y),
                points[0].x.max(points[1].x),
                points[0].y.max(points[1].y),
            );
            if frame != source_frame || !source_frame.bounds_certify_ordinary_support(bounds) {
                continue;
            }
            for (node, point) in images.into_iter().zip(points) {
                if !nodes.contains(&node) {
                    continue;
                }
                let point = Point::new_raw_xy(point.x, point.y);
                let interior = match &carrier.source {
                    OriginalSource::Spherical(sphere) => sphere.area_interior(point)?,
                    OriginalSource::Chart(_) => {
                        chart_query
                            .as_ref()
                            .expect("one original Chart query")
                            .area_location(point)?
                            == Loc::Interior
                    },
                    OriginalSource::Planar(_) => unreachable!("the carrier is geographic"),
                };
                if interior {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// A stored endpoint inside another whole selected original meridian.
///
/// This independently detects an unmatched original node before a mixed
/// comparison has successfully nominated any shared interval. The index
/// supplies candidates only; both original roots and native endpoint-node
/// identities establish the actual meridian overlap.
fn identity_original_meridian_mismatch(
    foreign: &super::input::CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
    neighborhoods: super::neighborhoods::NeighborhoodIndex<'_>,
) -> Result<bool> {
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
    use crate::geometry::{Bounds, ExactRational};

    let carrier = neighborhoods.carrier();
    let (
        TopologyDomain::Chart(source_frame),
        TopologyDomain::Spherical(target_frame),
        OriginalSource::Spherical(spherical),
        OriginalSource::Chart(chart),
    ) = (
        coordinates.source_domain(),
        coordinates.target_domain(),
        &carrier.source,
        &foreign.source,
    )
    else {
        return Ok(false);
    };
    if !coordinates.is_coordinate_identity() || source_frame != target_frame {
        return Ok(false);
    }
    for interface in &foreign.geometry.interfaces {
        let mut chart_nodes = chart.span_nodes(interface.span);
        chart_nodes.sort_unstable();
        for root in foreign.native_span_roots(interface.span)? {
            let Some(mut images) = chart.conversion_original_images(root) else {
                continue;
            };
            images.sort_unstable();
            if images != chart_nodes {
                continue;
            }
            let Some(RootSourceData::ChartEdge {
                frame,
                points: chart_points,
                longitude,
            }) = foreign.source.catalog().source_root(root)
            else {
                continue;
            };
            if *frame != source_frame || longitude.is_some_and(|branch| branch.periods() != 0) {
                continue;
            }
            let x = ExactRational::from_f64(chart_points[0].x);
            if ExactRational::from_f64(chart_points[1].x) != x {
                continue;
            }
            let lower = chart_points[0].y.min(chart_points[1].y);
            let upper = chart_points[0].y.max(chart_points[1].y);
            let bounds = Bounds::new_raw(chart_points[0].x, lower, chart_points[0].x, upper);
            if lower >= upper || !source_frame.bounds_certify_ordinary_support(bounds) {
                continue;
            }
            let mismatch = neighborhoods.any_candidate(bounds, |span| {
                let mut sphere_nodes = spherical.span_nodes(span);
                sphere_nodes.sort_unstable();
                for sphere_root in carrier.native_span_roots(span)? {
                    let Some(mut sphere_images) = spherical.original_images(sphere_root) else {
                        continue;
                    };
                    sphere_images.sort_unstable();
                    if sphere_images != sphere_nodes {
                        continue;
                    }
                    let Some(RootSourceData::SphericalEdge {
                        frame,
                        points: sphere_points,
                    }) = carrier.source.catalog().source_root(sphere_root)
                    else {
                        continue;
                    };
                    if *frame != target_frame
                        || sphere_points.iter().any(|point| {
                            ExactRational::from_f64(point.x) != x
                                || point.y.abs() >= target_frame.pole()
                        })
                    {
                        continue;
                    }
                    let sphere_lower = sphere_points[0].y.min(sphere_points[1].y);
                    let sphere_upper = sphere_points[0].y.max(sphere_points[1].y);
                    if sphere_lower >= sphere_upper {
                        continue;
                    }
                    let chart_inside = chart_points
                        .iter()
                        .any(|point| point.y > sphere_lower && point.y < sphere_upper);
                    let sphere_inside = sphere_points
                        .iter()
                        .any(|point| point.y > lower && point.y < upper);
                    if chart_inside || sphere_inside {
                        return Ok(true);
                    }
                }
                Ok(false)
            })?;
            if mismatch == Some(true) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

impl<'source> DirectedComparison<'source> {
    /// Select the position representation owned by the original carrier.
    pub(super) fn for_carrier(
        foreign: &'source super::input::CoverageGroup,
        carrier: &super::input::CoverageGroup,
        runtime: &std::sync::Arc<crate::crs::RuntimeState>,
    ) -> Result<Self> {
        match &carrier.source {
            OriginalSource::Planar(_) => Ok(Self::Cartesian(ComparisonProjection::new_cartesian(
                foreign,
                &carrier.space,
                runtime,
            )?)),
            OriginalSource::Chart(_) | OriginalSource::Spherical(_) => Ok(Self::Native(
                ComparisonProjection::new(foreign, &carrier.space, runtime)?,
            )),
        }
    }

    const fn coordinates(&self) -> &SpaceCoordinateTransform {
        match self {
            Self::Cartesian(projection) => projection.coordinates(),
            Self::Native(projection) => projection.coordinates(),
        }
    }
}

/// Independent direct operations prepared from one captured original/runtime set.
///
/// Preparation does not execute rendering maps, declare disjointness, or accept
/// a coverage. In particular, a successful forward comparison does not discharge
/// its reverse direction or prove that every branch was represented.
pub(super) struct OriginalCoverageComparisons<'source> {
    originals: &'source std::sync::Arc<CapturedCoverage>,
    pairs: Vec<([usize; 2], DirectedComparison<'source>)>,
}

/// Both actual ordered original requests in this same whole-set transaction.
///
/// Original-law qualification may borrow either numerical profile. Neither
/// request is reconstructed by reversing a label or another executor's result.
pub(super) struct OriginalPairRequests<'map, 'request> {
    /// Foreign-original coordinates into the original carrier.
    pub(super) direct: &'map SpaceCoordinateRequest<'request>,
    /// The actual opposite original operation.
    pub(super) reverse: &'map SpaceCoordinateRequest<'request>,
}

/// Provisional accepted result or source correction in the current proposal.
pub(super) type PairInspection<Output, Hint> = ControlFlow<Output, Vec<MappedSampleRequest<Hint>>>;

/// Source/native admission inside the current jointly held pair attempt.
///
/// `Continue` names correction in this proposal's transient chord namespace.
/// `Break` returns an owned result, which remains provisional until *every*
/// operation's outer guard has completed. An implementation retaining a coverage
/// relationship must independently establish complete source correspondence;
/// represented support or a fixed set of station matches is insufficient.
pub(super) trait OriginalPairConsumer {
    /// Owned provisional result of one directed original pair.
    type Output;

    /// Admit a complete relation directly from the unchanged original source laws.
    ///
    /// This runs on the actual jointly held direct request before a comparison
    /// image is sampled. Direct coordinate observations remain on this same held
    /// request; no sampled approximation or eventual render plan supplies the law.
    fn inspect_original(
        &mut self,
        _groups: [usize; 2],
        _carrier: &super::input::CoverageGroup,
        _foreign: &super::input::CoverageGroup,
        _requests: OriginalPairRequests<'_, '_>,
        _work: &mut ExpansionBudget,
    ) -> Result<Option<Self::Output>> {
        Ok(None)
    }

    /// Inspect the current proposal or request source correction before retry.
    fn inspect<Position: ProjectionPosition>(
        &mut self,
        groups: [usize; 2],
        proposal: PairProposal<'_, '_, '_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
        work: &mut ExpansionBudget,
    ) -> Result<PairInspection<Self::Output, Position::Hint>>;
}

/// Complete affine and ordinary-sheet disjoint branches; other work stays pending.
struct ExactOriginalPairs;

impl OriginalPairConsumer for ExactOriginalPairs {
    type Output = Option<([usize; 2], OriginalPairRelations)>;

    fn inspect_original(
        &mut self,
        groups: [usize; 2],
        carrier: &super::input::CoverageGroup,
        foreign: &super::input::CoverageGroup,
        requests: OriginalPairRequests<'_, '_>,
        _work: &mut ExpansionBudget,
    ) -> Result<Option<Self::Output>> {
        // An original Chart endpoint inside the spherical region disproves coverage
        // in either direction, before either projected drawing is constructed.
        if groups[0] < groups[1]
            && (identity_interior_overlap(carrier, foreign, requests.direct)?
                || identity_interior_overlap(foreign, carrier, requests.reverse)?)
        {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "MVTSource",
            }
            .into());
        }
        let coordinates = requests.direct;
        let relations = match super::meridian::retain(carrier, foreign, coordinates)? {
            Some(relations) => Some(relations),
            None => match super::meridian::retain_projected(
                carrier,
                foreign,
                requests.direct,
                requests.reverse,
            )? {
                Some(relations) => Some(relations),
                None => match bounded::retain(carrier, foreign, coordinates)? {
                    Some(relations) => Some(relations),
                    None => super::meridian::retain_periodic_chart(
                        carrier,
                        foreign,
                        requests.direct,
                        requests.reverse,
                    )?,
                },
            },
        };
        Ok(relations.map(|relations| Some((groups, relations))))
    }

    fn inspect<Position: ProjectionPosition>(
        &mut self,
        groups: [usize; 2],
        proposal: PairProposal<'_, '_, '_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
        _work: &mut ExpansionBudget,
    ) -> Result<PairInspection<Self::Output, Position::Hint>> {
        if let super::comparison::PairNative::Observed { shared, .. } = &proposal.native {
            for interval in *shared {
                if super::shared::meridian_noding_mismatch(
                    interval,
                    proposal.carrier,
                    proposal.foreign,
                    coordinates,
                )? {
                    return Err(GeometryErrorKind::InvalidCoverage {
                        operation: "MVTSource",
                    }
                    .into());
                }
            }
        }
        let relations = match proposal.retain_exact_relations()? {
            Some(relations) => Some(relations),
            None => match proposal.retain_chart_relations(coordinates)? {
                Some(relations) => Some(relations),
                None => proposal.retain_disjoint_identity_geographic(coordinates)?,
            },
        };
        let Some(mut relations) = relations else {
            let index = match &proposal.native {
                super::comparison::PairNative::Observed {
                    neighborhood_index: Some(index),
                    ..
                } => Some(*index),
                super::comparison::PairNative::NeedsProjection
                | super::comparison::PairNative::NeedsConstruction
                | super::comparison::PairNative::Refine
                | super::comparison::PairNative::Observed {
                    neighborhood_index: None,
                    ..
                } => None,
            };
            let mut fresh = super::neighborhoods::CarrierNeighborhoods::new(proposal.carrier);
            let witness = if let Some(index) = index {
                identity_original_meridian_mismatch(proposal.foreign, coordinates, index)?
            } else if coordinates.is_coordinate_identity()
                && matches!(proposal.carrier.source, OriginalSource::Spherical(_))
                && matches!(proposal.foreign.source, OriginalSource::Chart(_))
            {
                let index = fresh.prepare()?;
                identity_original_meridian_mismatch(proposal.foreign, coordinates, index)?
            } else {
                false
            };
            if witness {
                return Err(GeometryErrorKind::InvalidCoverage {
                    operation: "MVTSource",
                }
                .into());
            }
            // Complete source-image boxes can nominate work that the current
            // chord drawing has not attempted. Return those requests to the
            // same held foreign source, and never replay a stationary request.
            if proposal
                .consumer_progress
                .is_none_or(|progress| progress.geometry_changed())
                && let super::comparison::PairNative::Observed {
                    neighborhoods,
                    neighborhood_index,
                    ..
                } = &proposal.native
            {
                let mut feedback = neighborhoods.refinement.clone();
                if let Some(index) = neighborhood_index
                    && index.is_complete()
                {
                    for query in &neighborhoods.unknown {
                        // An unavailable parent image is still an actual
                        // source interval. Its own children may admit useful
                        // narrower interaction work without inventing a chord.
                        let children =
                            index.split(query, proposal.source, coordinates, proposal.chords)?;
                        feedback.extend(children.refinement);
                    }
                }
                if !feedback.is_empty() {
                    return Ok(ControlFlow::Continue(feedback));
                }
            }
            return Ok(ControlFlow::Break(None));
        };
        if !proposal.complete_original_hosts(coordinates, &mut relations)? {
            return Ok(ControlFlow::Break(None));
        }
        Ok(ControlFlow::Break(Some((groups, relations))))
    }
}

impl<'source> OriginalCoverageComparisons<'source> {
    /// Prepare both actual directions of every distinct complete-Space group.
    ///
    /// Same-group raw validity and stored-node matching are established during
    /// capture. Empty original support has no interaction; every other pair is
    /// retained independently of target-render envelopes.
    pub(super) fn new(originals: &'source std::sync::Arc<CapturedCoverage>) -> Result<Self> {
        let active = originals
            .groups
            .iter()
            .enumerate()
            .filter(|(_, group)| !group.geometry.is_empty())
            .collect::<Vec<_>>();
        let count = active.len();
        let pairs_count = count
            .checked_mul(count.saturating_sub(1))
            .ok_or(ResourceError::SizeOverflow)?;
        let mut pairs = Vec::with_capacity(pairs_count);
        for &(carrier_index, carrier) in &active {
            for &(foreign_index, foreign) in &active {
                if carrier_index == foreign_index {
                    continue;
                }
                let projection =
                    DirectedComparison::for_carrier(foreign, carrier, &originals.runtime)?;
                if identity_background_overlap(projection.coordinates(), carrier, foreign) {
                    return Err(GeometryErrorKind::InvalidCoverage {
                        operation: "MVTSource",
                    }
                    .into());
                }
                pairs.push(([carrier_index, foreign_index], projection));
            }
        }
        Ok(Self { originals, pairs })
    }

    /// Admit proven original-global relations after checking every direction.
    ///
    /// None preserves the source/native-working controller obligation; it is
    /// neither a coverage rejection nor an admitted empty interface directory.
    /// A known invalid pair still rejects even when another pair was unresolved.
    /// No result from the first direction is persisted before its peer completes.
    #[cfg(test)]
    pub(super) fn exact_relations(
        &self,
        work: &mut ExpansionBudget,
    ) -> Result<Option<super::RetainedCoverageSource>> {
        self.exact_relations_observed(work).result
    }

    /// Original relationships and all actual invocation diagnostic handles.
    pub(super) fn exact_relations_observed(
        &self,
        work: &mut ExpansionBudget,
    ) -> super::CoverageRun<Option<super::RetainedCoverageSource>> {
        let run = self.with_pairs_observed(work, || ExactOriginalPairs);
        super::CoverageRun {
            result: run.result.and_then(|pairs| {
                let Some(pairs) = pairs.into_iter().collect::<Option<Vec<_>>>() else {
                    return Ok(None);
                };
                let interfaces = OriginalInterfaceDirectory::new(self.originals, pairs)?;
                Ok(Some(super::RetainedCoverageSource {
                    originals: std::sync::Arc::clone(self.originals),
                    interfaces,
                }))
            }),
            executions: run.executions,
        }
    }

    /// Complete pair consumers inside one held whole-set readmission scope.
    ///
    /// `begin` creates fresh consumer state on each policy attempt. Results,
    /// source stages and consumer-local decisions from a discarded attempt cannot
    /// survive beside new pair images. The supplied work account is deliberately
    /// outside that transaction and retains incurred charges.
    ///
    /// The callback must keep external effects unpublished. Its result may
    /// contain immutable original intent, never borrowed images or reader facts.
    #[cfg(test)]
    pub(super) fn with_pairs<Consumer: OriginalPairConsumer>(
        &self,
        work: &mut ExpansionBudget,
        begin: impl FnMut() -> Consumer,
    ) -> Result<Vec<Consumer::Output>> {
        self.with_pairs_observed(work, begin).result
    }

    /// Hold every direct comparison through completion and return its real handles.
    fn with_pairs_observed<Consumer: OriginalPairConsumer>(
        &self,
        work: &mut ExpansionBudget,
        mut begin: impl FnMut() -> Consumer,
    ) -> super::CoverageRun<Vec<Consumer::Output>> {
        let directions = self
            .pairs
            .iter()
            .enumerate()
            .map(|(index, (groups, _))| (*groups, index))
            .collect::<std::collections::BTreeMap<_, _>>();
        let operations = self
            .pairs
            .iter()
            .map(|(_, projection)| projection.coordinates().for_invocation())
            .collect::<Vec<_>>();
        let owners = operations.iter().collect::<Vec<_>>();
        let executions = operations
            .iter()
            .filter_map(SpaceCoordinateTransform::execution)
            .collect();
        let result = SpaceCoordinateTransform::with_requests(&owners, |requests| {
            let mut consumer = begin();
            let mut results = Vec::with_capacity(self.pairs.len());
            for ((groups, projection), coordinates) in self.pairs.iter().zip(requests) {
                let [carrier_group, foreign_group] = *groups;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "pair directions retain the groups from this captured invocation"
                )]
                let [carrier, foreign] = groups.map(|group| &self.originals.groups[group]);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "both directions were captured together and the directory issues indices in these held requests"
                )]
                let reverse = &requests[directions[&[foreign_group, carrier_group]]];
                if let Some(result) = consumer.inspect_original(
                    *groups,
                    carrier,
                    foreign,
                    OriginalPairRequests {
                        direct: coordinates,
                        reverse,
                    },
                    work,
                )? {
                    results.push(result);
                    continue;
                }
                let result = match projection {
                    DirectedComparison::Cartesian(projection) => projection.with_held_pair(
                        carrier,
                        coordinates,
                        work,
                        |proposal, coordinates, work| {
                            consumer.inspect(*groups, proposal, coordinates, work)
                        },
                    )?,
                    DirectedComparison::Native(projection) => projection.with_held_pair(
                        carrier,
                        coordinates,
                        work,
                        |proposal, coordinates, work| {
                            consumer.inspect(*groups, proposal, coordinates, work)
                        },
                    )?,
                };
                results.push(result);
            }
            Ok(results)
        });
        super::CoverageRun { result, executions }
    }
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use std::sync::Arc;

    use super::super::super::intervals::SourceIntervalQuery;
    use super::super::neighborhoods::NeighborhoodIndex;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::regions::coverage::input::CoverageBatch;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout, ValidityMask};
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::util::geographic_bounds_to_shape;
    use crate::geometry::{Polygon, Shape};

    struct ExactPairs;

    fn batch(space: Space, shape: &str) -> CoverageBatch {
        shape_batch(space, crate::io::parse_wkt(shape).unwrap())
    }

    fn shape_batch(space: Space, shape: Shape) -> CoverageBatch {
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            ValidityMask::from_sparse(1, &[]),
            StorageLayout::LogicalRows,
        )
        .unwrap();
        // The raw WKT fixtures use directed geographic rings. Explicit
        // selected sides and Full already carried by a shape stay authoritative.
        let rows = if matches!(space.model(), GeometryModel::Planar) {
            rows
        } else {
            rows.with_directed_regions()
        };
        CoverageBatch { rows, space }
    }

    impl OriginalPairConsumer for ExactPairs {
        type Output = ([usize; 2], [f64; 2]);

        fn inspect_original(
            &mut self,
            _groups: [usize; 2],
            _carrier: &super::super::input::CoverageGroup,
            _foreign: &super::super::input::CoverageGroup,
            requests: OriginalPairRequests<'_, '_>,
            _work: &mut ExpansionBudget,
        ) -> Result<Option<Self::Output>> {
            let source = Point::new_raw_xy(12.0, 8.0);
            let direct = requests.direct.map_sample_xy(source)?;
            let reverse = requests.reverse.map_sample_xy(direct)?;
            assert_eq!([reverse.x, reverse.y], [source.x, source.y]);
            Ok(None)
        }

        fn inspect<Position: ProjectionPosition>(
            &mut self,
            groups: [usize; 2],
            proposal: PairProposal<'_, '_, '_, '_, Position>,
            coordinates: &SpaceCoordinateRequest<'_>,
            work: &mut ExpansionBudget,
        ) -> Result<PairInspection<Self::Output, Position::Hint>> {
            let point = coordinates.map_sample_xy(Point::new_raw_xy(12.0, 8.0))?;
            match ExactOriginalPairs.inspect(groups, proposal, coordinates, work)? {
                ControlFlow::Break(Some((_, relations))) => {
                    assert!(relations.shared.is_empty());
                    assert!(relations.contacts.is_empty());
                },
                ControlFlow::Break(None) => {},
                ControlFlow::Continue(_) => {
                    panic!("this consumer returns the current pair decision");
                },
            }
            Ok(ControlFlow::Break((groups, [point.x, point.y])))
        }
    }

    /// Exercise the production consumer while preserving the actual proposal.
    #[derive(Default)]
    struct UnknownChildConsumer {
        visits: usize,
        observed: usize,
        unknown: usize,
        children: usize,
        child_states: Vec<String>,
    }

    impl OriginalPairConsumer for UnknownChildConsumer {
        type Output = (bool, [usize; 4], Vec<String>);

        fn inspect_original(
            &mut self,
            groups: [usize; 2],
            _carrier: &super::super::input::CoverageGroup,
            _foreign: &super::super::input::CoverageGroup,
            _requests: OriginalPairRequests<'_, '_>,
            _work: &mut ExpansionBudget,
        ) -> Result<Option<Self::Output>> {
            Ok((groups != [0, 1]).then_some((false, [0; 4], Vec::new())))
        }

        fn inspect<Position: ProjectionPosition>(
            &mut self,
            groups: [usize; 2],
            proposal: PairProposal<'_, '_, '_, '_, Position>,
            coordinates: &SpaceCoordinateRequest<'_>,
            work: &mut ExpansionBudget,
        ) -> Result<PairInspection<Self::Output, Position::Hint>> {
            self.visits = self.visits.wrapping_add(1);
            let mut useful_child = None;
            if let super::super::comparison::PairNative::Observed {
                neighborhoods,
                neighborhood_index: Some(index),
                ..
            } = &proposal.native
                && index.is_complete()
                && proposal
                    .consumer_progress
                    .is_none_or(|progress| progress.geometry_changed())
            {
                self.observed = self.observed.wrapping_add(1);
                self.unknown = self.unknown.wrapping_add(neighborhoods.unknown.len());
                for query in &neighborhoods.unknown {
                    let edge = query.mapped_chord();
                    let already_scheduled = neighborhoods.refinement.iter().any(|request| {
                        matches!(request, MappedSampleRequest::Curve { edge: known, .. } if *known == edge)
                    });
                    let children =
                        index.split(query, proposal.source, coordinates, proposal.chords)?;
                    let halves = query.bisect()?;
                    let source = match &proposal.source.region {
                        super::super::super::PreparedRegion::Planar(_) => "Planar",
                        super::super::super::PreparedRegion::PlanarView(_) => "PlanarView",
                        super::super::super::PreparedRegion::PlanarWindow(_) => "PlanarWindow",
                        super::super::super::PreparedRegion::PlanarQuotient(_) => "PlanarQuotient",
                        super::super::super::PreparedRegion::Chart(_) => "Chart",
                        super::super::super::PreparedRegion::ChartCut(_) => "ChartCut",
                        super::super::super::PreparedRegion::ChartWindow(_) => "ChartWindow",
                        super::super::super::PreparedRegion::Spherical(_) => "Spherical",
                        super::super::super::PreparedRegion::SphericalAtlas(_) => "SphericalAtlas",
                        super::super::super::PreparedRegion::SphericalWindow(_) => {
                            "SphericalWindow"
                        },
                        super::super::super::PreparedRegion::Sites(_) => "Sites",
                    };
                    let chord = &proposal.chords[edge];
                    let sampler = match chord.sampling {
                        super::super::super::SpanSampling::Native => "Native".to_owned(),
                        super::super::super::SpanSampling::Guard => "Guard".to_owned(),
                        super::super::super::SpanSampling::Original(root) => {
                            format!("Original({root:?})")
                        },
                    };
                    self.child_states.push(format!(
                        "edge={edge} source={source} span={} sampler={sampler} limits={:?} already_scheduled={already_scheduled} parent={:?} children={:?} retained_unknown={} candidates={} feedback={}",
                        chord.span,
                        query.directed_parameters().map(|parameter| parameter.round()).into_iter().collect::<Result<Vec<_>>>()?,
                        query.source_coordinate_cover()?,
                        halves
                            .iter()
                            .map(SourceIntervalQuery::source_coordinate_cover)
                            .collect::<Result<Vec<_>>>()?,
                        children.unknown.len(),
                        children.possible.len(),
                        children.refinement.len(),
                    ));
                    if already_scheduled {
                        continue;
                    }
                    self.children = self.children.wrapping_add(children.refinement.len());
                    if children.refinement.iter().any(|request| {
                        matches!(request, MappedSampleRequest::Curve { edge: child, .. } if *child == edge)
                    }) {
                        useful_child = Some(edge);
                        break;
                    }
                }
            }
            let decision = ExactOriginalPairs.inspect(groups, proposal, coordinates, work)?;
            if let Some(edge) = useful_child {
                assert!(
                    matches!(&decision, ControlFlow::Continue(requests) if requests.iter().any(
                        |request| matches!(request, MappedSampleRequest::Curve { edge: actual, .. } if *actual == edge)
                    )),
                    "the actual consumer must return its unknown parent's useful child requests"
                );
                return Ok(ControlFlow::Break((
                    true,
                    [self.visits, self.observed, self.unknown, self.children],
                    std::mem::take(&mut self.child_states),
                )));
            }
            Ok(match decision {
                ControlFlow::Continue(requests) => ControlFlow::Continue(requests),
                ControlFlow::Break(_) => ControlFlow::Break((
                    false,
                    [self.visits, self.observed, self.unknown, self.children],
                    std::mem::take(&mut self.child_states),
                )),
            })
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn unavailable_parent_query_routes_useful_children_through_original_consumer() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let planar = Space::planar(frame);
        let originals = CapturedCoverage::capture(
            vec![
                // Both finite children of the half-turn interval meet this
                // boundary's box; a separated carrier would prove absence
                // instead of exercising feedback from a useful child.
                batch(chart.clone(), "POLYGON((-10 0,10 0,-10 50,-10 0))"),
                batch(planar, "POLYGON((-90 40,90 40,90 41,-90 41,-90 40))"),
            ],
            chart,
        )
        .unwrap();
        let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
        let results = comparisons
            .with_pairs(
                &mut ExpansionBudget::for_input("coverage", "unknown source child"),
                UnknownChildConsumer::default,
            )
            .unwrap();
        assert!(
            results[0].0,
            "the actual half-turn parent must yield useful child work; \
             [visits, observed proposals, unavailable parents, child requests] = {:?}; children: {:?}",
            results[0].1, results[0].2
        );
        assert!(!results[1].0);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute joint native coordinate operations"
    )]
    fn every_original_pair_uses_both_direct_maps_inside_one_joint_loan() {
        let units = [
            "+proj=eqc +R=6378137 +units=m +type=crs",
            "+proj=eqc +R=6378137 +to_meter=2 +type=crs",
            "+proj=eqc +R=6378137 +to_meter=4 +type=crs",
        ];
        let spaces = units.map(|crs| Space::planar(Frame::Crs(crs_arc_static(crs))));
        let shapes = [
            "POLYGON((0 0,1 0,1 1,0 1,0 0))",
            "POLYGON((2 0,3 0,3 1,2 1,2 0))",
            "POLYGON((4 0,5 0,5 1,4 1,4 0))",
        ];
        let batches = spaces
            .iter()
            .zip(shapes)
            .map(|(space, shape)| batch(space.clone(), shape))
            .collect();
        let originals = CapturedCoverage::capture(batches, spaces[0].clone()).unwrap();
        let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let pairs = comparisons.with_pairs(&mut work, || ExactPairs).unwrap();
        assert_eq!(
            pairs,
            [
                ([0, 1], [24.0, 16.0]),
                ([0, 2], [48.0, 32.0]),
                ([1, 0], [6.0, 4.0]),
                ([1, 2], [24.0, 16.0]),
                ([2, 0], [3.0, 2.0]),
                ([2, 1], [6.0, 4.0]),
            ],
            "each result targets its original carrier units, never the render Space"
        );
    }

    #[rstest::rstest]
    #[case::south_first(false)]
    #[case::north_first(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn original_full_turn_chart_bands_keep_their_shared_equator(#[case] reverse: bool) {
        use super::super::shared::RetainedSharedInterval;
        use crate::geometry::ExactRational;
        use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
        use crate::geometry::segments::ordering::try_sort_by;

        let crs = crs_arc_static("OGC:CRS84");
        let frame = Frame::Crs(crs.clone());
        let epoch = Frame::new(Some(crs), Some(2020.0)).unwrap();
        let mut batches = vec![
            batch(
                Space::new(frame.clone(), GeometryModel::Chart).unwrap(),
                "POLYGON((0 -30,90 -30,180 -30,270 -30,360 -30,\
                 360 0,270 0,180 0,90 0,0 0,0 -30))",
            ),
            batch(
                Space::new(epoch, GeometryModel::Chart).unwrap(),
                "POLYGON((0 0,90 0,180 0,270 0,360 0,\
                 360 30,270 30,180 30,90 30,0 30,0 0))",
            ),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, Space::planar(frame)).unwrap();
        assert_eq!(
            originals.groups.len(),
            2,
            "the two original Spaces must remain independent"
        );
        let retained = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut ExpansionBudget::for_input(
                "coverage",
                "full-turn original bands",
            ))
            .unwrap()
            .expect("valid adjacent original bands must admit before any tile is selected");

        let mut directions = std::collections::BTreeMap::new();
        for (groups, interval) in retained.interfaces.shared_intervals() {
            let RetainedSharedInterval::ChartEquator(axis) = interval else {
                panic!("only the original equator can be common");
            };
            assert_eq!(axis.foreign_native.len(), 1);
            let [root] = interval.originals().foreign.as_slice() else {
                panic!("one genuine original equator edge owns each common interval");
            };
            let Some(RootSourceData::ChartEdge { points, .. }) = originals.groups[groups[1]]
                .source
                .catalog()
                .source_root(root.root)
            else {
                panic!("the retained root belongs to the original Chart");
            };
            assert!(points.iter().all(|point| point.y == 0.0));
            let mut interval = root.parameters.clone();
            if interval[0].try_cmp(&interval[1]).unwrap().is_gt() {
                interval.reverse();
            }
            directions
                .entry(groups)
                .or_insert_with(std::collections::BTreeMap::new)
                .entry(root.root)
                .or_insert_with(Vec::new)
                .push(interval);
        }
        assert_eq!(
            directions.len(),
            2,
            "both held directions retain original ancestry"
        );
        for mut roots in directions.into_values() {
            assert_eq!(roots.len(), 4, "the original four edges form a full turn");
            for ranges in roots.values_mut() {
                try_sort_by(ranges, |a, b| a[0].try_cmp(&b[0])).unwrap();
                let mut end = ExactRational::zero();
                for [first, last] in ranges {
                    assert_eq!(
                        *first, end,
                        "no gap or duplicate interval on an original edge"
                    );
                    end = last.clone();
                }
                assert_eq!(end, ExactRational::one());
            }
        }
    }

    #[rstest::rstest]
    #[case::east_north("east", "north", false)]
    #[case::east_north_reversed("east", "north", true)]
    #[case::west("west", "north", false)]
    #[case::west_reversed("west", "north", true)]
    #[case::south("east", "south", false)]
    #[case::south_reversed("east", "south", true)]
    #[case::west_south("west", "south", false)]
    #[case::west_south_reversed("west", "south", true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_diagonal_original_pair_reaches_the_complete_interface_directory(
        #[case] longitude: &str,
        #[case] latitude: &str,
        #[case] reverse: bool,
    ) {
        use crate::crs::frame::Crs;

        let crs: Crs = format!(
            "GEOGCRS[\"Declared axes\",DATUM[\"World Geodetic System 1984\",\
             ELLIPSOID[\"WGS 84\",6378137,298.257223563],ID[\"EPSG\",6326]],\
             PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],\
             CS[ellipsoidal,2],AXIS[\"longitude\",{longitude},ORDER[1],\
             ANGLEUNIT[\"degree\",0.017453292519943295]],\
             AXIS[\"latitude\",{latitude},ORDER[2],\
             ANGLEUNIT[\"degree\",0.017453292519943295]]]"
        )
        .into();
        let frame = Frame::Crs(crs.clone());
        let epoch = Frame::new(Some(crs), Some(2020.0)).unwrap();
        // These two triangles partition the small native-coordinate square.
        // SurfaceSide is physical: reverse it when the declared axes reverse
        // native handedness, rather than accidentally selecting both complements.
        let side = if (longitude == "east") == (latitude == "north") {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        let triangle = |text: &str| {
            let Shape::Polygon(polygon) = crate::io::parse_wkt(text).unwrap() else {
                unreachable!("the fixture is a polygon")
            };
            Shape::Polygon(polygon.with_surface_sides(vec![side]).unwrap())
        };
        let mut batches = vec![
            shape_batch(
                Space::new(frame.clone(), GeometryModel::Chart).unwrap(),
                triangle("POLYGON((0 0,2 0,2 2,0 0))"),
            ),
            shape_batch(
                Space::new(epoch, GeometryModel::Chart).unwrap(),
                triangle("POLYGON((0 0,2 2,0 2,0 0))"),
            ),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, Space::planar(frame)).unwrap();
        for (group, interior) in originals.groups.iter().zip(if reverse {
            [(0.5, 1.5), (1.5, 0.5)]
        } else {
            [(1.5, 0.5), (0.5, 1.5)]
        }) {
            let OriginalSource::Chart(source) = &group.source else {
                unreachable!("the original fixture is Chart")
            };
            let query = source.area_query().unwrap();
            assert!(
                query
                    .unoccupied_face_at(Point::new_raw_xy(interior.0, interior.1))
                    .unwrap()
                    .is_none(),
                "the intended native triangle is selected"
            );
            assert!(
                query
                    .unoccupied_face_at(Point::new_raw_xy(10.0, 10.0))
                    .unwrap()
                    .is_some(),
                "the fixture does not select its complement"
            );
        }
        let retained = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut ExpansionBudget::for_input(
                "coverage",
                "Chart diagonal",
            ))
            .unwrap()
            .expect("both original pair directions must be admitted");
        assert!(retained.interfaces.shared_intervals().count() >= 2);
        let same_point = |a: [f64; 2], b: [f64; 2]| {
            a.into_iter()
                .zip(b)
                .all(|(a, b)| crate::geometry::same_topological_coordinate(a, b))
        };
        let mut endpoints = [[0_usize; 2]; 2];
        for (pair, groups, contact, rotation) in retained.interfaces.contact_rotations() {
            let first = &contact.carrier[0];
            let point = originals.groups[groups[0]]
                .sample_geometry(first.span, &first.parameter)
                .unwrap();
            let point = point.map(|coordinate| coordinate.round().unwrap());
            assert!(contact.carrier.iter().all(|sample| {
                let sampled = originals.groups[groups[0]]
                    .sample_geometry(sample.span, &sample.parameter)
                    .unwrap()
                    .map(|coordinate| coordinate.round().unwrap());
                same_point(sampled, point)
            }));
            let end = same_point(point, [2.0, 2.0]);
            if end || same_point(point, [0.0, 0.0]) {
                let count = &mut endpoints[pair][usize::from(end)];
                *count = count.wrapping_add(1);
                assert_eq!(
                    rotation.slots.len(),
                    3,
                    "each authored corner has three physical departures"
                );
            } else {
                super::super::interfaces::assert_chart_through_fan(
                    groups.map(|group| &originals.groups[group]),
                    contact,
                    rotation,
                    [[2.0, 2.0]; 2],
                );
            }
        }
        assert_eq!(
            endpoints,
            [[1, 1], [1, 1]],
            "both directions retain both authored endpoint fans"
        );
        assert!(
            retained
                .interfaces
                .contact_rotations()
                .all(|(_, _, _, rotation)| rotation.native_reversed == [false, false])
        );
    }

    #[rstest::rstest]
    #[case::unmatched(false, false)]
    #[case::unmatched_reversed(false, true)]
    #[case::matched(true, false)]
    #[case::matched_reversed(true, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_original_pair_distinguishes_stored_t_nodes_from_shared_stations(
        #[case] matched: bool,
        #[case] reverse: bool,
    ) {
        let crs = crs_arc_static("OGC:CRS84");
        let frame = Frame::Crs(crs.clone());
        let epoch = Frame::new(Some(crs), Some(2020.0)).unwrap();
        let left = if matched {
            "POLYGON((0 0,2 0,2 0.5,2 1,0 1,0 0))"
        } else {
            "POLYGON((0 0,2 0,2 1,0 1,0 0))"
        };
        let mut batches = vec![
            batch(
                Space::new(frame.clone(), GeometryModel::Chart).unwrap(),
                left,
            ),
            batch(
                Space::new(epoch, GeometryModel::Chart).unwrap(),
                "POLYGON((2 0,3 0,3 1,2 1,2 0.5,2 0))",
            ),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, Space::planar(frame)).unwrap();
        let result = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut ExpansionBudget::for_input(
                "coverage",
                "stored Chart T-node",
            ));
        if matched {
            let retained = result.unwrap().expect("matching original records admit");
            assert!(retained.interfaces.shared_intervals().count() > 0);
        } else {
            let Err(error) = result else {
                panic!("an unmatched original stored T-node must reject")
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute joint native coordinate operations"
    )]
    fn original_overlap_rejects_independently_of_the_render_projection() {
        let metres = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6378137 +units=m +type=crs",
        )));
        let doubled = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6378137 +to_meter=2 +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +R=6378137 +lon_0=180 +lat_0=0 +type=crs",
        )));
        let originals = CapturedCoverage::capture(
            vec![
                batch(metres, "POLYGON((0 0,2 0,2 2,0 2,0 0))"),
                batch(doubled, "POLYGON((.5 0,1.5 0,1.5 1,.5 1,.5 0))"),
            ],
            target,
        )
        .unwrap();
        let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let Err(error) = comparisons.exact_relations(&mut work) else {
            panic!("the physical original regions overlap on (1,2) by (0,2)");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::InvalidCoverage { .. }
            )
        ));
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn nonlinear_original_overlap_rejects_before_the_target_horizon(#[case] model: GeometryModel) {
        for reversed in [false, true] {
            let chart = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
            let metres = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
            let target = Space::planar(Frame::Crs(crs_arc_static(
                "+proj=gnom +R=6378137 +lon_0=180 +lat_0=0 +type=crs",
            )));
            let mut batches = vec![
                batch(chart, "POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))"),
                batch(
                    metres,
                    "POLYGON((1000 1000,2000 1000,2000 2000,1000 2000,1000 1000))",
                ),
            ];
            if reversed {
                batches.reverse();
            }
            let originals = CapturedCoverage::capture(batches, target).unwrap();
            let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
            let mut work = ExpansionBudget::for_input("coverage", "original comparison");
            let Err(error) = comparisons.exact_relations(&mut work) else {
                panic!("the small Mercator box lies strictly inside the geographic square");
            };
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
                ),
                "model={model:?}, reversed={reversed}: {error}"
            );
        }
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn nonlinear_original_separation_retains_hosts_before_the_target_horizon(
        #[case] model: GeometryModel,
    ) {
        for reversed in [false, true] {
            let chart = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
            let metres = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
            let target = Space::planar(Frame::Crs(crs_arc_static(
                "+proj=gnom +R=6378137 +lon_0=180 +lat_0=0 +type=crs",
            )));
            let mut batches = vec![
                batch(chart, "POLYGON((-2 0,-1 0,-1 1,-2 1,-2 0))"),
                batch(
                    metres,
                    "POLYGON((1000 1000,2000 1000,2000 2000,1000 2000,1000 1000))",
                ),
            ];
            if reversed {
                batches.reverse();
            }
            let originals = CapturedCoverage::capture(batches, target).unwrap();
            let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
            let mut work = ExpansionBudget::for_input("coverage", "original comparison");
            let pairs = comparisons
                .with_pairs(&mut work, || ExactOriginalPairs)
                .unwrap();
            assert_eq!(pairs.len(), 2);
            for pair in pairs {
                let (groups, relation) = pair.expect("both complete direct relations are retained");
                assert!(relation.contacts.is_empty());
                assert!(relation.shared.is_empty());
                assert!(relation.rotations.is_empty());
                assert_eq!(
                    relation.hosts.len(),
                    originals.groups[groups[1]].geometry.interfaces.len(),
                    "each original physical interface has both connected side hosts"
                );
            }
            assert!(comparisons.exact_relations(&mut work).unwrap().is_some());
        }
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn nonlinear_original_host_keeps_the_actual_connected_hole(#[case] model: GeometryModel) {
        use super::super::interfaces::OriginalHostFaces;

        let chart = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
        let metres = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![
                batch(
                    chart.clone(),
                    "POLYGON((-2 -2,2 -2,2 2,-2 2,-2 -2),\
                     (-1 -1,-1 -.5,-.5 -.5,-.5 -1,-1 -1),\
                     (.001 .001,.001 .03,.03 .03,.03 .001,.001 .001))",
                ),
                batch(
                    metres,
                    "POLYGON((1000 1000,2000 1000,2000 2000,1000 2000,1000 1000))",
                ),
            ],
            chart,
        )
        .unwrap();
        let carrier = &originals.groups[0];
        let foreign = &originals.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &originals.runtime).unwrap();
        let relation =
            SpaceCoordinateTransform::with_requests(&[projection.coordinates()], |coordinates| {
                let [coordinates] = coordinates else {
                    unreachable!("one direct comparison operation");
                };
                bounded::retain(carrier, foreign, coordinates)
            })
            .unwrap()
            .expect("the complete Mercator box lies inside the second geographic hole");
        let connected = |point| {
            let face = match &carrier.source {
                OriginalSource::Chart(source) => {
                    source.area_query().unwrap().unoccupied_face_at(point)
                },
                OriginalSource::Spherical(source) => source.unoccupied_face_at(point),
                OriginalSource::Planar(_) => unreachable!("the carrier is geographic"),
            };
            carrier.geometry.face(face.unwrap().unwrap())
        };
        let expected = connected(Point::new_raw_xy(0.012, 0.012));
        assert_ne!(expected, connected(Point::new_raw_xy(-0.75, -0.75)));
        assert_ne!(expected, connected(Point::new_raw_xy(-3.0, -3.0)));
        assert!(!relation.hosts.is_empty());
        for germ in relation.hosts {
            let OriginalHostFaces::Sides(faces) = germ.faces else {
                panic!("a complete native interface retains its two directed sides");
            };
            assert_eq!(faces, [expected; 2]);
        }
        let mut work = ExpansionBudget::for_input("coverage", "original hole admission");
        assert!(
            OriginalCoverageComparisons::new(&originals)
                .unwrap()
                .exact_relations(&mut work)
                .unwrap()
                .is_some(),
            "both original directions must admit the hole"
        );
    }

    #[rstest::rstest]
    #[case::aliased_bank(
        "POLYGON((358 0,359 0,359 1,358 1,358 0))",
        "POLYGON((-168000 1000,-166000 1000,-166000 2000,-168000 2000,-168000 1000))"
    )]
    #[case::great_circle_bulge(
        "POLYGON((-60 30,60 30,60 40,-60 40,-60 30))",
        "POLYGON((-1000 7361000,1000 7361000,1000 7363000,-1000 7363000,-1000 7361000))"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn spherical_confinement_does_not_infer_disjointness_from_endpoint_boxes(
        #[case] angular: &'static str,
        #[case] projected: &'static str,
    ) {
        // Both projected squares are inside the spherical source: near
        // (-1.5, .01) after the longitude turn, or (0, 55) between the
        // northward-bowing minor arcs whose stored endpoint latitudes are 30/40.
        let sphere = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let metres = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![batch(sphere, angular), batch(metres.clone(), projected)],
            metres,
        )
        .unwrap();
        let carrier = &originals.groups[1];
        let foreign = &originals.groups[0];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &originals.runtime).unwrap();
        let result =
            SpaceCoordinateTransform::with_requests(&[projection.coordinates()], |coordinates| {
                let [coordinates] = coordinates else {
                    unreachable!("one direct comparison operation");
                };
                bounded::retain(carrier, foreign, coordinates)
            });
        match result {
            Ok(None) => {},
            Err(error) => assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            )),
            Ok(Some(_)) => panic!(
                "an aliased input bank or the northward great-circle bulge cannot be discarded"
            ),
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_restriction_retains_excluded_original_exterior_hosts() {
        use super::super::interfaces::OriginalHostFaces;

        let crs = crs_arc_static("EPSG:3857");
        let first = Space::planar(Frame::Crs(crs.clone()));
        let second = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
        let originals = CapturedCoverage::capture(
            vec![
                batch(first.clone(), "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                batch(second, "POLYGON Z ((10 0 7,11 0 8,11 1 9,10 1 10,10 0 7))"),
            ],
            first,
        )
        .unwrap();
        let projection = ComparisonProjection::new_cartesian(
            &originals.groups[1],
            &originals.groups[0].space,
            &originals.runtime,
        )
        .unwrap();
        let mut probe = ExpansionBudget::for_input("coverage", "restricted source");
        let excluded = projection
            .with_pair(&originals.groups[0], &mut probe, |proposal, _, _| {
                Ok(ControlFlow::Break(
                    proposal.chords.is_empty() && proposal.source.source_has_no_area(),
                ))
            })
            .unwrap();
        assert!(
            excluded,
            "the actual bounded comparison must exclude the distant foreign component"
        );
        let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let directory = comparisons
            .exact_relations(&mut work)
            .unwrap()
            .expect("the source identity proves both excluded components' exterior hosts");
        let germs = directory.interfaces.host_germs().collect::<Vec<_>>();
        assert!(
            germs.iter().any(|(groups, _)| *groups == [0, 1])
                && germs.iter().any(|(groups, _)| *groups == [1, 0]),
            "both omitted original components retain a directed carrier host"
        );
        assert!(germs.iter().all(|(_, germ)| {
            matches!(&germ.faces, OriginalHostFaces::Sides([left, right]) if left == right)
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_restriction_keeps_outside_portions_of_a_shared_boundary_endpoint() {
        use super::super::super::source_location::OriginalGeometryLocation;
        use super::super::interfaces::OriginalHostFaces;
        use crate::geometry::ExactRational;

        let crs = crs_arc_static("EPSG:3857");
        let first = Space::planar(Frame::Crs(crs.clone()));
        let second = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
        let originals = CapturedCoverage::capture(
            vec![
                batch(first.clone(), "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                batch(second, "POLYGON((1 0,2 0,2 1,1 1,1 0))"),
            ],
            first,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let directory = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work)
            .unwrap()
            .expect("matched shared vertices and exterior source portions are complete");
        let foreign = &originals.groups[1];
        let mut found = false;
        for (groups, germ) in directory.interfaces.host_germs() {
            if groups != [0, 1]
                || !matches!(&germ.faces, OriginalHostFaces::Sides([left, right]) if left == right)
            {
                continue;
            }
            let [
                OriginalGeometryLocation::NativeSpan {
                    span: first,
                    parameter: start,
                },
                OriginalGeometryLocation::NativeSpan {
                    span: last,
                    parameter: end,
                },
            ] = &germ.foreign
            else {
                continue;
            };
            if first != last {
                continue;
            }
            let a = foreign.sample_geometry(*first, start).unwrap();
            let b = foreign.sample_geometry(*first, end).unwrap();
            if a[1].is_zero()
                && b[1].is_zero()
                && (a[0] == ExactRational::from_f64(2.0) || b[0] == ExactRational::from_f64(2.0))
            {
                found = true;
                break;
            }
        }
        assert!(
            found,
            "the original lower edge beyond the shared endpoint keeps its exterior host"
        );
    }

    #[rstest::rstest]
    #[case::fixed_affine(
        "+proj=eqc +R=6378137 +units=ft +type=crs",
        "+proj=eqc +R=6378137 +units=m +type=crs",
        true
    )]
    #[case::nonlinear("OGC:CRS84", "EPSG:3857", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn excluded_nonidentity_hosts_follow_the_actual_held_map(
        #[case] source_crs: &'static str,
        #[case] target_crs: &'static str,
        #[case] fixed_affine: bool,
    ) {
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let source = Space::planar(Frame::Crs(crs_arc_static(source_crs)));
        let originals = CapturedCoverage::capture(
            vec![
                batch(target.clone(), "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                batch(source, "POLYGON((10 0,11 0,11 1,10 1,10 0))"),
            ],
            target,
        )
        .unwrap();
        let projection = ComparisonProjection::new_cartesian(
            &originals.groups[1],
            &originals.groups[0].space,
            &originals.runtime,
        )
        .unwrap();
        let mut probe = ExpansionBudget::for_input("coverage", "restricted source");
        let excluded = projection
            .with_pair(
                &originals.groups[0],
                &mut probe,
                |proposal, coordinates, _| {
                    assert!(!coordinates.is_coordinate_identity());
                    let bounds = crate::geometry::Bounds::new_raw(10.0, 0.0, 11.0, 1.0);
                    assert_eq!(
                        coordinates.fixed_affine_coordinates(bounds)?.is_some(),
                        fixed_affine,
                        "the fixture must exercise the actual held map's capability"
                    );
                    if fixed_affine {
                        assert!(coordinates.coordinate_box_regularity(bounds)?.is_some());
                    }
                    Ok(ControlFlow::Break(
                        proposal.chords.is_empty() && proposal.source.source_has_no_area(),
                    ))
                },
            )
            .unwrap();
        assert!(
            excluded,
            "the current work view excludes the foreign source"
        );
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let result = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work)
            .unwrap();
        let directory = result.expect("the held regular map establishes both exterior hosts");
        for groups in [[0, 1], [1, 0]] {
            let mut spans = std::collections::BTreeSet::new();
            for (_, host) in directory
                .interfaces
                .host_germs()
                .filter(|(actual, _)| *actual == groups)
            {
                assert!(matches!(
                    &host.faces,
                    super::super::interfaces::OriginalHostFaces::Sides([left, right])
                        if *left == originals.groups[groups[0]].geometry.face(0) && left == right
                ));
                if let [
                    super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                        span: first,
                        ..
                    },
                    super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                        span: last,
                        ..
                    },
                ] = &host.foreign
                    && first == last
                {
                    spans.insert(*first);
                }
            }
            for interface in &originals.groups[groups[1]].geometry.interfaces {
                assert!(
                    spans.contains(&interface.span),
                    "every original foreign boundary keeps its connected exterior host"
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::chart_disjoint(
        GeometryModel::Chart,
        GeometryModel::Planar,
        "POLYGON((2 0,3 0,3 1,2 1,2 0))",
        false
    )]
    #[case::chart_contained(
        GeometryModel::Chart,
        GeometryModel::Planar,
        "POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25 0.75,0.25 0.25))",
        true
    )]
    #[case::chart_z(
        GeometryModel::Chart,
        GeometryModel::Planar,
        "POLYGON Z ((2 0 7,3 0 7,3 1 7,2 1 7,2 0 7))",
        false
    )]
    #[case::spherical_disjoint(
        GeometryModel::Spherical,
        GeometryModel::Planar,
        "POLYGON((2 0,3 0,3 1,2 1,2 0))",
        false
    )]
    #[case::spherical_contained(
        GeometryModel::Spherical,
        GeometryModel::Planar,
        "POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25 0.75,0.25 0.25))",
        true
    )]
    #[case::spherical_z(
        GeometryModel::Spherical,
        GeometryModel::Planar,
        "POLYGON Z ((2 0 7,3 0 7,3 1 7,2 1 7,2 0 7))",
        false
    )]
    #[case::spherical_chart_disjoint(
        GeometryModel::Spherical,
        GeometryModel::Chart,
        "POLYGON((2 0,3 0,3 1,2 1,2 0))",
        false
    )]
    #[case::spherical_chart_contained(
        GeometryModel::Spherical,
        GeometryModel::Chart,
        "POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25 0.75,0.25 0.25))",
        true
    )]
    #[case::chart_spherical_disjoint(
        GeometryModel::Chart,
        GeometryModel::Spherical,
        "POLYGON((2 0,3 0,3 1,2 1,2 0))",
        false
    )]
    #[case::chart_spherical_contained(
        GeometryModel::Chart,
        GeometryModel::Spherical,
        "POLYGON((0.25 0.25,0.75 0.25,0.75 0.75,0.25 0.75,0.25 0.25))",
        true
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn ordinary_geographic_identity_checks_original_support_before_any_tile(
        #[case] model: GeometryModel,
        #[case] foreign_model: GeometryModel,
        #[case] foreign: &str,
        #[case] overlap: bool,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let geographic = Space::new(frame.clone(), model).unwrap();
        let foreign_space = Space::new(frame, foreign_model).unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![
                batch(geographic, "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                batch(foreign_space, foreign),
            ],
            target,
        )
        .unwrap();
        if overlap
            && matches!(
                (model, foreign_model),
                (GeometryModel::Spherical, GeometryModel::Chart)
                    | (GeometryModel::Chart, GeometryModel::Spherical)
            )
        {
            // This containment has an original witness before a held projection
            // is built. The held-only disjoint helper cannot observe that proof.
            let mut work = ExpansionBudget::for_input("coverage", "original comparison");
            let Err(error) = OriginalCoverageComparisons::new(&originals)
                .unwrap()
                .exact_relations(&mut work)
            else {
                panic!("the contained geographic region must reject before tile selection");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
            return;
        }
        let carrier = &originals.groups[0];
        let projection =
            ComparisonProjection::new(&originals.groups[1], &carrier.space, &originals.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let mut diagnostic = String::new();
        let result = projection.with_pair(carrier, &mut work, |proposal, coordinates, _| {
            diagnostic = match &proposal.native {
                super::super::comparison::PairNative::NeedsProjection => "source projection".into(),
                super::super::comparison::PairNative::NeedsConstruction => {
                    "source construction".into()
                },
                super::super::comparison::PairNative::Refine => "stalled refinement".into(),
                super::super::comparison::PairNative::Observed {
                    represented_support,
                    contacts,
                    shared,
                    neighborhoods,
                    neighborhood_index,
                    carrier_refinement,
                    foreign_refinement,
                    ..
                } => format!(
                    "identity={} native_position={} chords={} contacts={} shared={} \
                     index_complete={} unknown={} possible={} unknown_sites={} \
                     carrier_refinement={} foreign_refinement={} support_admitted={}",
                    coordinates.is_coordinate_identity(),
                    proposal.source.source_has_native_positioning(),
                    proposal.chords.len(),
                    contacts.len(),
                    shared.len(),
                    neighborhood_index.is_some_and(NeighborhoodIndex::is_complete),
                    neighborhoods.unknown.len(),
                    neighborhoods.possible.len(),
                    neighborhoods.unknown_sites.len(),
                    carrier_refinement.len(),
                    foreign_refinement.len(),
                    matches!(
                        represented_support,
                        super::super::relation::PairSupportAttempt::Admitted(_)
                    ),
                ),
            };
            Ok(ControlFlow::Break(
                proposal.retain_disjoint_identity_geographic(coordinates)?,
            ))
        });
        if overlap {
            let Err(error) = result else {
                panic!("contained original area overlaps without boundary contact; {diagnostic}");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        } else {
            let relations = result.unwrap().unwrap_or_else(|| {
                panic!("complete disjoint original intervals must admit; {diagnostic}")
            });
            assert!(relations.contacts.is_empty());
            assert!(relations.shared.is_empty());
            assert!(
                !relations.hosts.is_empty(),
                "disjoint foreign components retain their actual carrier-face hosts"
            );
        }
    }

    #[rstest::rstest]
    #[case::overlap("POLYGON((125 15,135 15,135 25,125 25,125 15))", true, false, false)]
    #[case::overlap_reversed("POLYGON((125 15,135 15,135 25,125 25,125 15))", true, true, false)]
    #[case::disjoint("POLYGON((140 15,145 15,145 20,140 20,140 15))", false, false, false)]
    #[case::shared_boundary("POLYGON((130 10,140 10,140 20,130 20,130 10))", false, false, false)]
    #[case::inside_hole("POLYGON((124 14,126 14,126 16,124 16,124 14))", false, false, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical or CRS queries")]
    fn original_spherical_interior_witness_is_independent_of_the_tile(
        #[case] foreign_wkt: &str,
        #[case] overlap: bool,
        #[case] reverse: bool,
        #[case] hole: bool,
    ) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame, GeometryModel::Chart).unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +datum=WGS84 +lat_0=0 +lon_0=0 +units=m +type=crs".into(),
        ));
        let carrier_wkt = if hole {
            // The second ring excludes its right side, well inside the shell.
            "POLYGON((120 10,130 10,130 20,120 20,120 10),\
                     (122 12,122 18,128 18,128 12,122 12))"
        } else {
            "POLYGON((120 10,130 10,130 20,120 20,120 10))"
        };
        let mut batches = vec![
            batch(spherical.clone(), carrier_wkt),
            batch(chart.clone(), foreign_wkt),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, target).unwrap();
        let carrier_index = usize::from(reverse);
        let foreign_index = usize::from(!reverse);
        originals.groups[carrier_index]
            .render
            .coordinates
            .with_request(|request| {
                assert!(
                    request
                        .map_sample_xy(Point::new_raw_xy(125.0, 15.0))
                        .is_err(),
                    "the actual target does not admit this off-view original point"
                );
                Ok(())
            })
            .unwrap();
        let carrier = &originals.groups[carrier_index];
        let foreign = &originals.groups[foreign_index];
        let operation =
            SpaceCoordinateTransform::new(&chart, spherical, TransformOptions::default()).unwrap();
        let witnessed = operation
            .with_request(|coordinates| identity_interior_overlap(carrier, foreign, coordinates))
            .unwrap();
        assert_eq!(witnessed, overlap);
        if overlap {
            let mut work = ExpansionBudget::for_input("coverage", "original comparison");
            let Err(error) = OriginalCoverageComparisons::new(&originals)
                .unwrap()
                .exact_relations(&mut work)
            else {
                panic!("off-view original overlap must not become an admitted or empty pair");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        }
    }

    #[rstest::rstest]
    #[case::matched(
        "POLYGON((0 0,1 0,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        false,
        false
    )]
    #[case::matched_original_midpoints(
        "POLYGON((0 0,1 0,1 15,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        false,
        false
    )]
    #[case::matched_original_midpoints_reversed(
        "POLYGON((0 0,1 0,1 15,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        false,
        true
    )]
    #[case::matched_reversed(
        "POLYGON((0 0,1 0,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        false,
        true
    )]
    #[case::extra_chart_midpoint(
        "POLYGON((0 0,1 0,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        true,
        false
    )]
    #[case::extra_chart_midpoint_reversed(
        "POLYGON((0 0,1 0,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        true,
        true
    )]
    #[case::extra_spherical_midpoint(
        "POLYGON((0 0,1 0,1 15,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        true,
        false
    )]
    #[case::extra_spherical_midpoint_reversed(
        "POLYGON((0 0,1 0,1 15,1 30,0 30,0 0))",
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        true,
        true
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical or CRS queries")]
    fn original_meridian_noding_is_checked_without_a_mixed_candidate(
        #[case] carrier_wkt: &str,
        #[case] foreign_wkt: &str,
        #[case] mismatch: bool,
        #[case] reverse: bool,
    ) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame, GeometryModel::Chart).unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let mut batches = vec![
            batch(spherical.clone(), carrier_wkt),
            batch(chart.clone(), foreign_wkt),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, target).unwrap();
        let carrier = &originals.groups[usize::from(reverse)];
        let foreign = &originals.groups[usize::from(!reverse)];
        let operation =
            SpaceCoordinateTransform::new(&chart, spherical, TransformOptions::default()).unwrap();
        let mut neighborhoods = super::super::neighborhoods::CarrierNeighborhoods::new(carrier);
        let index = neighborhoods.prepare().unwrap();
        let witnessed = operation
            .with_request(|coordinates| {
                identity_original_meridian_mismatch(foreign, coordinates, index)
            })
            .unwrap();
        assert_eq!(witnessed, mismatch);

        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let result = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work);
        if mismatch {
            let Err(error) = result else {
                panic!("an extra original shared-meridian vertex must reject coverage");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        } else {
            assert!(
                result.unwrap().is_some(),
                "matched original endpoints must issue the complete retained relation"
            );
        }
    }

    #[rstest::rstest]
    #[case::two_local_meridians("((5 0,6 0,6 30,5 30,5 0))", false, true)]
    #[case::one_multipolygon_per_group("((5 0,6 0,6 30,5 30,5 0))", true, true)]
    #[case::overlapping_second_slab("((4.75 5,6 5,6 25,4.75 25,4.75 5))", false, false)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native original/CRS source queries"
    )]
    fn original_meridians_in_disconnected_banks(
        #[case] east: &str,
        #[case] aggregate: bool,
        #[case] qualifies: bool,
    ) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let sphere = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let mut inputs = Vec::new();
        for (space, parts) in [
            (sphere, [
                "((0 0,1 0,1 30,0 30,0 0))",
                "((4 0,5 0,5 30,4 30,4 0))",
            ]),
            (chart, ["((1 0,2 0,2 30,1 30,1 0))", east]),
        ] {
            if aggregate {
                inputs.push(batch(space, &format!("MULTIPOLYGON({})", parts.join(","))));
            } else {
                inputs.extend(parts.map(|part| batch(space.clone(), &format!("POLYGON{part}"))));
            }
        }
        let captured = CapturedCoverage::capture(inputs, Space::planar(frame)).unwrap();
        for [carrier, foreign] in [[0, 1], [1, 0]].map(|ids| captured.pair_groups(ids)) {
            let operation = SpaceCoordinateTransform::new(
                &foreign.space,
                carrier.space.clone(),
                TransformOptions::default(),
            )
            .unwrap();
            let result = operation
                .with_request(|request| super::super::meridian::retain(carrier, foreign, request))
                .unwrap();
            if qualifies {
                let result = result.expect("both isolated banks have exact shared meridians");
                assert_eq!(result.shared.len(), 2);
                assert_eq!(result.contacts.len(), 4);
                assert_eq!(result.hosts.len(), foreign.geometry.interfaces.len());
                let mut contacts = result
                    .rotations
                    .iter()
                    .map(|rotation| rotation.contact)
                    .collect::<Vec<_>>();
                contacts.sort_unstable();
                assert_eq!(contacts, [0, 1, 2, 3]);
            } else {
                assert!(
                    result.is_none(),
                    "one local longitude overlap defeats the certificate"
                );
            }
        }
        if !qualifies {
            let mut work = ExpansionBudget::for_input("coverage", "original comparison");
            let error = OriginalCoverageComparisons::new(&captured)
                .unwrap()
                .exact_relations(&mut work)
                .err()
                .expect("second slab overlaps");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn original_meridians_connected_shell_and_hole_do_not_nominate_slabs() {
        use crate::geometry::graph::ArealLayout;

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let captured = CapturedCoverage::capture(
            vec![batch(
                chart,
                "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))",
            )],
            Space::planar(frame),
        )
        .unwrap();
        let geometry = &captured.groups[0].geometry;
        let ArealLayout::Boundaries(walks) = &geometry.rows[0].areal else {
            panic!("a bounded shell with one hole must retain its two boundary walks");
        };
        assert_eq!(walks.len(), 2);
        assert!(!geometry.has_multiple_areal_components());
    }

    #[rstest::rstest]
    #[case::plane_first(false)]
    #[case::chart_first(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native original comparisons")]
    fn projected_original_bank_is_bound_to_the_actual_forward_image(#[case] reverse: bool) {
        let chart = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let plane = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        // EPSG:3857 uses WGS84's 6378137-metre sphere. This copy is numerically
        // far from the forward image but its ACTUAL inverse lies inside 0..1°.
        let turn = std::f64::consts::TAU * 6_378_137.0;
        let mut batches = vec![
            batch(
                plane.clone(),
                &format!(
                    "POLYGON(({} 1000,{} 1000,{} 2000,{} 2000,{} 1000))",
                    turn + 1000.0,
                    turn + 2000.0,
                    turn + 2000.0,
                    turn + 1000.0,
                    turn + 1000.0,
                ),
            ),
            batch(chart, "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
        ];
        if reverse {
            batches.reverse();
        }
        let captured = CapturedCoverage::capture(batches, plane).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original common bank");
        let result = OriginalCoverageComparisons::new(&captured)
            .unwrap()
            .exact_relations(&mut work);
        let error = result.err().expect(
            "a different projected copy cannot turn actual original overlap into separation",
        );
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
        ));
    }

    #[derive(Clone, Copy)]
    enum ProjectedOriginalCase {
        PlaneRecord,
        ChartRecord,
        MatchingRecords,
        PositiveGap,
        ChartComplement,
    }

    #[rstest::rstest]
    #[case::meridian_plane_record(false, false, ProjectedOriginalCase::PlaneRecord)]
    #[case::meridian_plane_record_reversed(true, false, ProjectedOriginalCase::PlaneRecord)]
    #[case::meridian_chart_record(false, false, ProjectedOriginalCase::ChartRecord)]
    #[case::meridian_chart_record_reversed(true, false, ProjectedOriginalCase::ChartRecord)]
    #[case::meridian_matching_records(false, false, ProjectedOriginalCase::MatchingRecords)]
    #[case::meridian_matching_records_reversed(true, false, ProjectedOriginalCase::MatchingRecords)]
    #[case::meridian_positive_gap(false, false, ProjectedOriginalCase::PositiveGap)]
    #[case::meridian_positive_gap_reversed(true, false, ProjectedOriginalCase::PositiveGap)]
    #[case::meridian_complement(false, false, ProjectedOriginalCase::ChartComplement)]
    #[case::meridian_complement_reversed(true, false, ProjectedOriginalCase::ChartComplement)]
    #[case::parallel_plane_record(false, true, ProjectedOriginalCase::PlaneRecord)]
    #[case::parallel_plane_record_reversed(true, true, ProjectedOriginalCase::PlaneRecord)]
    #[case::parallel_chart_record(false, true, ProjectedOriginalCase::ChartRecord)]
    #[case::parallel_chart_record_reversed(true, true, ProjectedOriginalCase::ChartRecord)]
    #[case::parallel_matching_records(false, true, ProjectedOriginalCase::MatchingRecords)]
    #[case::parallel_matching_records_reversed(true, true, ProjectedOriginalCase::MatchingRecords)]
    #[case::parallel_positive_gap(false, true, ProjectedOriginalCase::PositiveGap)]
    #[case::parallel_positive_gap_reversed(true, true, ProjectedOriginalCase::PositiveGap)]
    #[case::parallel_complement(false, true, ProjectedOriginalCase::ChartComplement)]
    #[case::parallel_complement_reversed(true, true, ProjectedOriginalCase::ChartComplement)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native original comparisons")]
    fn projected_axes_match_genuine_original_records_in_each_clock(
        #[case] reverse: bool,
        #[case] horizontal: bool,
        #[case] original_case: ProjectedOriginalCase,
    ) {
        use crate::crs::SpaceCoordinateTransform;
        let plane_midpoint = matches!(
            original_case,
            ProjectedOriginalCase::PlaneRecord | ProjectedOriginalCase::MatchingRecords
        );
        let chart_midpoint = matches!(
            original_case,
            ProjectedOriginalCase::ChartRecord | ProjectedOriginalCase::MatchingRecords
        );
        let gap = matches!(original_case, ProjectedOriginalCase::PositiveGap);
        let complement = matches!(original_case, ProjectedOriginalCase::ChartComplement);
        let chart = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let plane = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform =
            SpaceCoordinateTransform::new(&chart, plane.clone(), TransformOptions::default())
                .unwrap();
        let (corner, midpoint, seam) = transform
            .with_request(|request| {
                Ok((
                    request.map_sample_xy(Point::new_raw_xy(1.0, 60.0))?,
                    request.map_sample_xy(if horizontal {
                        Point::new_raw_xy(0.5, 30.0)
                    } else {
                        Point::new_raw_xy(0.0, 30.0)
                    })?,
                    request.map_sample_xy(Point::new_raw_xy(0.0, 30.0))?,
                ))
            })
            .unwrap();
        let extra_plane = if plane_midpoint && horizontal {
            format!("{} {},", midpoint.x, midpoint.y)
        } else if plane_midpoint {
            format!("0 {},", midpoint.y)
        } else {
            String::new()
        };
        let west = if horizontal {
            if gap { "30.0000001" } else { "30" }
        } else if gap {
            "0.0000001"
        } else {
            "0"
        };
        let extra_chart = if chart_midpoint && horizontal {
            "0.5 30,".to_owned()
        } else if chart_midpoint {
            format!("{west} 30,")
        } else {
            String::new()
        };
        let plane_shape = if horizontal {
            format!(
                "POLYGON((0 {},{} {},{} {},{extra_plane}0 {},0 {}))",
                -corner.y, corner.x, -corner.y, corner.x, seam.y, seam.y, -corner.y,
            )
        } else {
            format!(
                "POLYGON(({} 0,0 0,{extra_plane}0 {},{} {},{} 0))",
                -corner.x, corner.y, -corner.x, corner.y, -corner.x,
            )
        };
        let chart_shape = if horizontal {
            format!("POLYGON((0 {west},{extra_chart}1 {west},1 60,0 60,0 {west}))")
        } else {
            format!("POLYGON(({west} 0,1 0,1 60,{west} 60,{extra_chart}{west} 0))")
        };
        let chart_shape = if complement {
            let Shape::Polygon(polygon) = crate::io::parse_wkt(&chart_shape).unwrap() else {
                unreachable!("the fixture declares a Chart polygon");
            };
            Shape::Polygon(
                polygon
                    .with_surface_sides(vec![SurfaceSide::Right])
                    .unwrap(),
            )
        } else {
            crate::io::parse_wkt(&chart_shape).unwrap()
        };
        let mut batches = vec![
            batch(plane.clone(), &plane_shape),
            shape_batch(chart, chart_shape),
        ];
        if reverse {
            batches.reverse();
        }
        let originals = CapturedCoverage::capture(batches, plane).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original projected records");
        let result = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work);
        if !complement && plane_midpoint == chart_midpoint {
            let retained = result
                .unwrap()
                .expect("matching records or strict gaps retain the originals");
            assert_eq!(
                retained.interfaces.shared_intervals().count(),
                if gap { 0 } else { 4 }
            );
            if gap {
                assert_eq!(
                    retained.interfaces.contact_events().count(),
                    0,
                    "a positive original separation grants no common node before the coarse grid"
                );
            }
        } else {
            let error = result
                .err()
                .expect("an unmatched original record or selected opposite face rejects coverage");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. }),
            ));
        }
    }

    #[rstest::rstest]
    #[case::ordinary("POLYGON((1 0,2 0,2 30,1 30,1 0))", false, Some(1))]
    #[case::near_distinct_axis(
        "POLYGON((1.0000001 0,2 0,2 30,1.0000001 30,1.0000001 0))",
        false,
        Some(0)
    )]
    #[case::near_departure("POLYGON((1 0,2 0,2 30,1.0000001 30.000001,1 30,1 0))", false, Some(1))]
    #[case::selected_complement("POLYGON((1 0,2 0,2 30,1 30,1 0))", true, None)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native original source queries")]
    fn original_meridian_law_keeps_close_departures_and_selected_side_distinct(
        #[case] foreign_wkt: &str,
        #[case] complement: bool,
        #[case] shared: Option<usize>,
    ) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        use crate::geometry::types::SurfaceSide;

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let Shape::Polygon(mut polygon) =
            crate::io::parse_wkt("POLYGON((0 0,1 0,1 30,0 30,0 0))").unwrap()
        else {
            unreachable!()
        };
        if complement {
            polygon = polygon
                .with_surface_sides(vec![SurfaceSide::Right])
                .unwrap();
        }
        let captured = CapturedCoverage::capture(
            vec![
                shape_batch(spherical.clone(), Shape::Polygon(polygon)),
                batch(chart.clone(), foreign_wkt),
            ],
            Space::planar(frame),
        )
        .unwrap();
        let operation =
            SpaceCoordinateTransform::new(&chart, spherical, TransformOptions::default()).unwrap();
        let relations = operation
            .with_request(|request| {
                super::super::meridian::retain(&captured.groups[0], &captured.groups[1], request)
            })
            .unwrap();
        assert_eq!(relations.is_some(), shared.is_some());
        if let Some(relations) = relations {
            assert_eq!(relations.shared.len(), shared.unwrap());
            assert_eq!(
                relations.hosts.len(),
                captured.groups[1].geometry.interfaces.len()
            );
            if shared == Some(0) {
                assert!(relations.contacts.is_empty());
                assert!(relations.rotations.is_empty());
            } else {
                assert_eq!(relations.rotations.len(), 2);
            }
            for rotation in relations.rotations {
                assert_eq!(rotation.slots.len(), 3);
                assert_eq!(rotation.slots.iter().map(Vec::len).sum::<usize>(), 4);
            }
        }
        if shared == Some(0) {
            let mut work = ExpansionBudget::for_input("coverage", "strict original separation");
            let retained = OriginalCoverageComparisons::new(&captured)
                .unwrap()
                .exact_relations(&mut work)
                .unwrap()
                .expect("a positive original gap must admit both directed relationships");
            assert_eq!(retained.interfaces.shared_intervals().count(), 0);
            assert_eq!(retained.interfaces.contact_events().count(), 0);
            assert_eq!(
                retained.interfaces.host_germs().count(),
                captured
                    .groups
                    .iter()
                    .map(|group| group.geometry.interfaces.len())
                    .sum::<usize>(),
            );
        }
        if complement {
            let mut work = ExpansionBudget::for_input("coverage", "original complement");
            let error = OriginalCoverageComparisons::new(&captured)
                .unwrap()
                .exact_relations(&mut work)
                .err()
                .expect("a selected complement overlaps the other original's area");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ));
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native original/CRS source queries"
    )]
    fn strict_original_separation_retains_native_hosts_in_a_west_positive_frame() {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        use crate::geometry::{Bounds, TopologyDomain};

        let frame = Frame::Crs(
            concat!(
                "GEOGCRS[\"West-positive axes\",DATUM[\"World Geodetic System 1984\",",
                "ELLIPSOID[\"WGS 84\",6378137,298.257223563]],",
                "PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],",
                "CS[ellipsoidal,2],AXIS[\"longitude\",west,ORDER[1],",
                "ANGLEUNIT[\"degree\",0.017453292519943295]],",
                "AXIS[\"latitude\",north,ORDER[2],",
                "ANGLEUNIT[\"degree\",0.017453292519943295]]]",
            )
            .into(),
        );
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let operation =
            SpaceCoordinateTransform::new(&chart, spherical.clone(), TransformOptions::default())
                .unwrap();
        let TopologyDomain::Chart(geographic) = operation.source_domain() else {
            panic!("the actual source CRS must retain its geographic coordinate frame");
        };
        assert!(!geographic.orientation().longitude_east());
        let lower_longitude =
            geographic_bounds_to_shape(Bounds::new_raw(0.0, 0.0, 1.0, 30.0), geographic).unwrap();
        let upper_longitude =
            geographic_bounds_to_shape(Bounds::new_raw(2.0, 0.0, 3.0, 30.0), geographic).unwrap();
        let originals = CapturedCoverage::capture(
            vec![
                shape_batch(spherical, lower_longitude),
                shape_batch(chart, upper_longitude),
            ],
            Space::planar(frame),
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "reflected strict separation");
        let retained = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work)
            .unwrap()
            .expect("strict source-law separation does not borrow an east/north fan order");
        assert_eq!(retained.interfaces.contact_events().count(), 0);
        assert_eq!(retained.interfaces.shared_intervals().count(), 0);
        assert_eq!(
            retained.interfaces.host_germs().count(),
            originals
                .groups
                .iter()
                .map(|group| group.geometry.interfaces.len())
                .sum::<usize>(),
        );
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn disjoint_planar_and_geographic_originals_retain_both_directed_hosts(
        #[case] model: GeometryModel,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let geographic = Space::new(frame.clone(), model).unwrap();
        let planar = Space::planar(frame);
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![
                batch(geographic, "POLYGON Z ((0 0 1,1 0 2,1 1 3,0 1 4,0 0 1))"),
                batch(planar, "POLYGON Z ((10 0 5,11 0 6,11 1 7,10 1 8,10 0 5))"),
            ],
            target,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let directory = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work)
            .unwrap()
            .expect("both actual identity directions establish their original disjoint hosts");
        assert_eq!(directory.interfaces.shared_intervals().count(), 0);
        let hosts = directory
            .interfaces
            .host_germs()
            .map(|(groups, _)| groups)
            .collect::<Vec<_>>();
        assert!(
            hosts.contains(&[0, 1]) && hosts.contains(&[1, 0]),
            "the whole geographic view and restricted Planar view keep their original hosts"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn disjoint_chart_and_spherical_originals_retain_both_directed_hosts() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let spherical = Space::new(frame, GeometryModel::Spherical).unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![
                batch(chart, "POLYGON Z ((0 0 1,1 0 2,1 1 3,0 1 4,0 0 1))"),
                batch(
                    spherical,
                    "POLYGON Z ((10 0 5,11 0 6,11 1 7,10 1 8,10 0 5))",
                ),
            ],
            target,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let directory = OriginalCoverageComparisons::new(&originals)
            .unwrap()
            .exact_relations(&mut work)
            .unwrap()
            .expect("both identity directions establish complete disjoint original hosts");
        assert_eq!(directory.interfaces.shared_intervals().count(), 0);
        let hosts = directory
            .interfaces
            .host_germs()
            .map(|(groups, _)| groups)
            .collect::<Vec<_>>();
        assert!(hosts.contains(&[0, 1]) && hosts.contains(&[1, 0]));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot prepare native Space coordinate plans")]
    fn empty_original_groups_need_no_cross_model_projection() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let spherical = Space::new(frame, GeometryModel::Spherical).unwrap();
        let originals = CapturedCoverage::capture(
            vec![
                batch(chart.clone(), "POLYGON EMPTY"),
                batch(spherical, "MULTIPOLYGON EMPTY"),
            ],
            chart,
        )
        .unwrap();
        let comparisons = OriginalCoverageComparisons::new(&originals).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original comparison");
        let relations = comparisons
            .exact_relations(&mut work)
            .unwrap()
            .expect("complete original Empty support has no pair admission obligation");
        assert_eq!(relations.interfaces.contact_events().count(), 0);
        assert_eq!(relations.interfaces.shared_intervals().count(), 0);
        assert_eq!(originals.features.len(), 2);
    }

    #[rstest::rstest]
    #[case::full_full(GeometryModel::Chart, true)]
    #[case::chart_full(GeometryModel::Chart, false)]
    #[case::spherical_full(GeometryModel::Spherical, false)]
    #[cfg_attr(miri, ignore = "Miri cannot prepare native Space coordinate plans")]
    fn identity_point_frames_reject_full_overlap_across_original_models(
        #[case] full_model: GeometryModel,
        #[case] foreign_full: bool,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let full = Space::new(frame.clone(), full_model).unwrap();
        let peer_model = match full_model {
            GeometryModel::Chart => GeometryModel::Spherical,
            GeometryModel::Spherical => GeometryModel::Chart,
            GeometryModel::Planar => unreachable!("Full is a native geographic background"),
        };
        let peer = Space::new(frame, peer_model).unwrap();
        let peer_shape = if foreign_full {
            Shape::Polygon(Polygon::full())
        } else {
            crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap()
        };
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +ellps=WGS84 +lon_0=180 +lat_0=0 +type=crs",
        )));
        let originals = CapturedCoverage::capture(
            vec![
                shape_batch(full, Shape::Polygon(Polygon::full())),
                shape_batch(peer, peer_shape),
            ],
            target,
        )
        .unwrap();
        assert!(originals.groups[0].geometry.has_full_row());
        assert!(!originals.groups[0].geometry.is_empty());
        let Err(error) = OriginalCoverageComparisons::new(&originals) else {
            panic!("the unchanged original point domain is occupied by Full and another open face");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
        ));
    }
}
