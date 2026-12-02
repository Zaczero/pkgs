//! Source-image nominations missed by the current comparison chords.
//!
//! Complete finite-success enclosures query ORIGINAL carrier boundaries through
//! the existing bulk R-tree. Intersection requests source refinement; it proves
//! neither a contact nor overlap. Unavailable frames/covers remain named unknown
//! intervals, never disjoint results or native working-accuracy permissions.

use rstar::{AABB, RTreeObject};

use super::super::intervals::SourceIntervalQuery;
use super::input::CoverageGroup;
use super::position::{ProjectionImage, ProjectionPosition};
use super::projection::{ComparisonChord, ComparisonSite, NativeInputGeometry};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::topology::{MappedSampleRequest, RetainedSphericalSource};
use crate::geometry::{BulkRTree, ExactRational, OriginalSource, Point};

/// Attempt-local source feedback in the SAME proposal's chord namespace.
pub(super) struct IntervalNeighborhoods<'proposal, Position: ProjectionPosition = Point> {
    /// Possible interactions needing source checks, not certified contacts.
    pub(super) refinement: Vec<MappedSampleRequest<Position::Hint>>,
    /// Source intervals whose possible interactions cannot be bounded here.
    pub(super) unknown: Vec<SourceIntervalQuery<'proposal, Position>>,
    /// Complete-image possible interactions, retaining their source restrictions.
    ///
    /// These query loans can descend without inserting a target vertex. End the
    /// loans before applying owned feedback to the proposal which issued them.
    pub(super) possible: Vec<SourceIntervalQuery<'proposal, Position>>,
    /// Current genuine point inputs whose interaction is not completely bounded.
    /// These are site ordinals, never fabricated mapped-chord IDs.
    pub(super) unknown_sites: Vec<usize>,
}

impl<Position: ProjectionPosition> Default for IntervalNeighborhoods<'_, Position> {
    fn default() -> Self {
        Self {
            refinement: Vec::new(),
            unknown: Vec::new(),
            possible: Vec::new(),
            unknown_sites: Vec::new(),
        }
    }
}

/// A complete ORIGINAL carrier box used only for candidate selection.
struct CarrierBox {
    /// Span in the same immutable original carrier.
    span: usize,
    /// Outward range in the immutable original's native Cartesian coordinates.
    bounds: AABB<[f64; 2]>,
}

/// Original-boundary preparation owned by one pair operation, across retries.
///
/// Only observed non-affine inputs demand this index. Source correction and
/// request readmission change the foreign proposal, not the original carrier.
pub(super) struct CarrierNeighborhoods<'source> {
    source: &'source CoverageGroup,
    index: CarrierIndex,
}

/// Read-only operation preparation available to source-subinterval descent.
///
/// The view contains no foreign proposal or current-operation evidence. A
/// missing coordinate index retains unknown queries rather than proving absence.
#[derive(Clone, Copy)]
pub(super) struct NeighborhoodIndex<'index> {
    carrier: &'index CoverageGroup,
    tree: Option<&'index BulkRTree<CarrierBox>>,
}

impl<'index> NeighborhoodIndex<'index> {
    /// Immutable original whose selected boundary this index represents.
    pub(super) const fn carrier(self) -> &'index CoverageGroup {
        self.carrier
    }

    /// Whether this preparation indexes every relevant original carrier span.
    pub(super) const fn is_complete(self) -> bool {
        self.tree.is_some()
    }

    /// Whether a closed source rectangle misses all selected original boundaries.
    ///
    /// A missing index supplies no separation. Spherical boxes can overcover
    /// their rays, so a hit only nominates the native interval for refinement.
    pub(super) fn excludes_box(self, bounds: crate::geometry::Bounds) -> Result<Option<bool>> {
        let Some(tree) = self.tree else {
            return Ok(None);
        };
        let bounds = AABB::from_bounds([bounds.minx(), bounds.miny()], [
            bounds.maxx(),
            bounds.maxy(),
        ]);
        for candidate in tree.locate_in_envelope_intersecting(bounds) {
            let OriginalSource::Spherical(source) = &self.carrier.source else {
                return Ok(Some(false));
            };
            if !spherical_span_excludes_box(source.as_ref(), candidate, &bounds)? {
                return Ok(Some(false));
            }
        }
        Ok(Some(true))
    }

    #[cfg(test)]
    pub(super) fn excludes_point(self, [x, y]: [f64; 2]) -> Result<Option<bool>> {
        self.excludes_box(crate::geometry::Bounds::new_raw(x, y, x, y))
    }

    /// Visit original spans whose complete boxes meet a source rectangle.
    ///
    /// `bounds` is an admitted finite, ordered source-coordinate rectangle.
    /// None means the original boundary index is unavailable. Box overlap
    /// nominates a source check and does not itself establish contact.
    pub(super) fn any_candidate(
        self,
        bounds: crate::geometry::Bounds,
        mut check: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Option<bool>> {
        let Some(tree) = self.tree else {
            return Ok(None);
        };
        let bounds = AABB::from_bounds([bounds.minx(), bounds.miny()], [
            bounds.maxx(),
            bounds.maxy(),
        ]);
        for candidate in tree.locate_in_envelope_intersecting(bounds) {
            if check(candidate.span)? {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }

    /// Requery complete source children without changing mapped geometry.
    ///
    /// Children retain source event recipes, sampler family and current chord
    /// namespace. Coarse or unknown children are not a working-resolution limit.
    pub(super) fn split<'proposal, Position: ProjectionPosition>(
        self,
        query: &SourceIntervalQuery<'proposal, Position>,
        image: &ProjectionImage<'_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
        chords: &[ComparisonChord],
    ) -> Result<IntervalNeighborhoods<'proposal, Position>> {
        nominate_intervals(
            self.tree,
            query.bisect()?.map(Ok),
            image,
            coordinates,
            chords,
        )
    }
}

/// Refine only intersecting native-ray covers, never inferred chord geometry.
///
/// Each child cover is supplied by the same original source and includes its
/// actual native sampler inputs. A missing or stationary cover stays undecided.
fn spherical_span_excludes_box(
    source: &RetainedSphericalSource,
    candidate: &CarrierBox,
    query: &AABB<[f64; 2]>,
) -> Result<bool> {
    use rstar::Envelope as _;

    use super::super::source_location::SourceSampleParameter;
    use super::super::{RegionSource as _, SpanSampling};
    use crate::geometry::graph::CellTopology as _;

    for node in source.span_nodes(candidate.span) {
        let site = source.source_site(node)?;
        if query.contains_point(&[site.x, site.y]) {
            return Ok(false);
        }
    }
    let dart = u32::try_from(candidate.span)
        .expect("admitted native span")
        .wrapping_mul(2);
    let mut pending = vec![(0.0_f64, 1.0_f64, candidate.bounds)];
    // This is an optional sufficient proof: spend at most one binary64
    // parameter mantissa of splits per candidate, not a full contact search.
    // An unresolved box returns to the held source consumer unchanged.
    for _ in 0..f64::MANTISSA_DIGITS {
        let Some((first, last, parent)) = pending.pop() else {
            return Ok(true);
        };
        let middle = first.midpoint(last);
        if !(first < middle && middle < last) {
            return Ok(false);
        }
        for (start, end) in [(first, middle), (middle, last)] {
            let limits = [start, end]
                .map(|value| SourceSampleParameter::numerical(ExactRational::from_f64(value)));
            let Some(child) = source.source_interval_coordinate_cover(
                dart,
                SpanSampling::Native,
                limits.each_ref(),
            )?
            else {
                return Ok(false);
            };
            let child =
                AABB::from_bounds([child.minx(), child.miny()], [child.maxx(), child.maxy()]);
            if !query.intersects(&child) {
                continue;
            }
            if child == parent || query.contains_envelope(&child) {
                return Ok(false);
            }
            pending.push((start, end, child));
        }
    }
    Ok(pending.is_empty())
}

/// Preparation state, including native frames without a Cartesian box index.
enum CarrierIndex {
    Unprepared,
    Coordinate(BulkRTree<CarrierBox>),
    Unavailable,
}

impl<'source> CarrierNeighborhoods<'source> {
    /// Bind immutable original geometry without preparing an unused index.
    pub(super) const fn new(source: &'source CoverageGroup) -> Self {
        Self {
            source,
            index: CarrierIndex::Unprepared,
        }
    }

    /// Borrow the original's index, preparing it at most once on actual demand.
    fn index(&mut self) -> Result<Option<&BulkRTree<CarrierBox>>> {
        if matches!(self.index, CarrierIndex::Unprepared) {
            self.index = carrier_index(self.source)?
                .map_or(CarrierIndex::Unavailable, CarrierIndex::Coordinate);
        }
        match &self.index {
            CarrierIndex::Coordinate(index) => Ok(Some(index)),
            CarrierIndex::Unavailable => Ok(None),
            CarrierIndex::Unprepared => unreachable!("preparation completed or returned its error"),
        }
    }

    /// Prepare and lend this original-boundary candidate index.
    pub(super) fn prepare(&mut self) -> Result<NeighborhoodIndex<'_>> {
        let carrier = self.source;
        Ok(NeighborhoodIndex {
            carrier,
            tree: self.index()?,
        })
    }

    /// Nominate interactions without treating a coarse chord as a bound.
    pub(super) fn nominate<'proposal, Position: ProjectionPosition>(
        &mut self,
        proposal: &'proposal ProjectionImage<'_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
        chords: &[ComparisonChord],
        sites: &[ComparisonSite],
    ) -> Result<IntervalNeighborhoods<'proposal, Position>> {
        let unknown_sites = sites
            .iter()
            .enumerate()
            .filter_map(|(site, input)| {
                (!input.complete()
                    || !matches!(
                        input.geometry,
                        NativeInputGeometry::Exact(_) | NativeInputGeometry::Conditioned { .. }
                    ))
                .then_some(site)
            })
            .collect();
        if chords.iter().all(|chord| !needs_neighborhood(chord)) {
            return Ok(IntervalNeighborhoods {
                unknown_sites,
                ..IntervalNeighborhoods::default()
            });
        }
        let queries = proposal.source_interval_queries().filter(|query| {
            query.as_ref().map_or(true, |query| {
                #[expect(clippy::indexing_slicing, reason = "proposal interval queries identify chords in their own admitted comparison bank")]
                let chord = &chords[query.mapped_chord()];
                needs_neighborhood(chord)
            })
        });
        let mut neighborhoods =
            nominate_intervals(self.index()?, queries, proposal, coordinates, chords)?;
        neighborhoods.unknown_sites = unknown_sites;
        Ok(neighborhoods)
    }

    /// Lend already-demanded preparation through this pair's admission consumer.
    ///
    /// Exact inputs may never demand an index. Other frames explicitly lend an
    /// unavailable index so source descent can keep its named unknown intervals.
    pub(super) const fn prepared(&self) -> Option<NeighborhoodIndex<'_>> {
        match &self.index {
            CarrierIndex::Unprepared => None,
            CarrierIndex::Coordinate(tree) => Some(NeighborhoodIndex {
                carrier: self.source,
                tree: Some(tree),
            }),
            CarrierIndex::Unavailable => Some(NeighborhoodIndex {
                carrier: self.source,
                tree: None,
            }),
        }
    }
}

impl RTreeObject for CarrierBox {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.bounds
    }
}

/// Query current source intervals against operation-owned original preparation.
fn nominate_intervals<'proposal, Position: ProjectionPosition>(
    index: Option<&BulkRTree<CarrierBox>>,
    queries: impl IntoIterator<Item = Result<SourceIntervalQuery<'proposal, Position>>>,
    image: &ProjectionImage<'_, '_, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
    chords: &[ComparisonChord],
) -> Result<IntervalNeighborhoods<'proposal, Position>> {
    let mut output = IntervalNeighborhoods::default();
    for query in queries {
        let query = query?;
        let edge = query.mapped_chord();
        let Some(index) = index else {
            output.unknown.push(query);
            continue;
        };
        let Some(bounds) = image.interval_box(&query, coordinates)? else {
            output.unknown.push(query);
            continue;
        };
        let lower = [bounds.minx(), bounds.miny()];
        let upper = [bounds.maxx(), bounds.maxy()];
        let bounds = AABB::from_bounds(lower, upper);
        let before = output.refinement.len();
        for candidate in index.locate_in_envelope_intersecting(bounds) {
            let first = candidate.bounds.lower();
            let last = candidate.bounds.upper();
            // A local hint in the intersection, not a fabricated original point.
            // It seeds the existing named foreign sampler's correction.
            let [lower_x, lower_y] = lower;
            let [upper_x, upper_y] = upper;
            let [first_x, first_y] = first;
            let [last_x, last_y] = last;
            let point = [
                lower_x.max(first_x).midpoint(upper_x.min(last_x)),
                lower_y.max(first_y).midpoint(upper_y.min(last_y)),
            ];
            #[expect(
                clippy::indexing_slicing,
                reason = "the proposal query supplied this original chord ID"
            )]
            let chord = &chords[edge];
            output.refinement.push(MappedSampleRequest::Curve {
                edge,
                near: Position::feedback_hint(
                    &chord.rational_points(),
                    &point.map(ExactRational::from_f64),
                )?,
            });
        }
        if output.refinement.len() != before {
            output.possible.push(query);
        }
    }
    Ok(output)
}

/// Complete Cartesian ancestry already supplies the noder's actual carrier.
const fn needs_neighborhood(chord: &ComparisonChord) -> bool {
    // Source-free guards remain in the native drawing and its face proof, but
    // they do not own an original curve whose unseen image could intersect an
    // original carrier. Querying their artificial seam or pole bounds as
    // original intervals would keep otherwise complete source work unknown.
    chord.has_original_geometry()
        && matches!(
            chord.geometry,
            NativeInputGeometry::Observed(_) | NativeInputGeometry::RationalObserved(_)
        )
}

/// Index complete Cartesian and ordinary geographic carrier boundaries.
///
/// A Chart interval is indexed only when its entire endpoint box is in one
/// nonpolar source sheet. Seam, pole and wider intervals retain unknown status;
/// Spherical arcs use the source owner's complete native-ray cover.
fn carrier_index(carrier: &CoverageGroup) -> Result<Option<BulkRTree<CarrierBox>>> {
    use super::super::source_location::SourceSampleParameter;
    use super::super::{RegionSource as _, SpanSampling};

    if carrier.geometry.has_full_row() {
        // A boundaryless Full is not evidence that its selected support is empty.
        return Ok(None);
    }
    let chart = match &carrier.source {
        OriginalSource::Planar(_) => None,
        OriginalSource::Chart(source) => Some(source.frame()),
        OriginalSource::Spherical(source) => {
            let crate::geometry::TopologyDomain::Spherical(frame) =
                carrier.render.coordinates.source_domain()
            else {
                unreachable!("the captured source and its rendering plan share one Space");
            };
            let limits = [
                SourceSampleParameter::numerical(ExactRational::zero()),
                SourceSampleParameter::numerical(ExactRational::one()),
            ];
            let mut boxes = Vec::with_capacity(carrier.geometry.interfaces.len());
            for interface in &carrier.geometry.interfaces {
                let dart = u32::try_from(interface.span)
                    .expect("admitted native span")
                    .wrapping_mul(2);
                let Some(bounds) =
                    source.source_interval_coordinate_cover(dart, SpanSampling::Native, [
                        &limits[0], &limits[1],
                    ])?
                else {
                    return Ok(None);
                };
                if !frame.bounds_certify_ordinary_support(bounds) {
                    return Ok(None);
                }
                boxes.push(CarrierBox {
                    span: interface.span,
                    bounds: AABB::from_bounds([bounds.minx(), bounds.miny()], [
                        bounds.maxx(),
                        bounds.maxy(),
                    ]),
                });
            }
            return Ok(Some(BulkRTree::bulk_load_with_params(boxes)));
        },
    };
    let mut boxes = Vec::with_capacity(carrier.geometry.interfaces.len());
    for interface in &carrier.geometry.interfaces {
        let a = carrier.sample_geometry(interface.span, &ExactRational::zero())?;
        let b = carrier.sample_geometry(interface.span, &ExactRational::one())?;
        let bounds = |a: &ExactRational, b: &ExactRational| -> Result<(f64, f64)> {
            let (al, au) = a.outward_bounds()?;
            let (bl, bu) = b.outward_bounds()?;
            Ok((al.min(bl), au.max(bu)))
        };
        let [ax, ay] = &a;
        let [bx, by] = &b;
        let (lo_x, hi_x) = bounds(ax, bx)?;
        let (lo_y, hi_y) = bounds(ay, by)?;
        let mut lower = [lo_x, lo_y];
        let mut upper = [hi_x, hi_y];
        if chart.is_some() {
            // Native chart ports are emitted floating representatives of exact
            // source sites. Use the same outward allowance as SourceEnvelope.
            lower = lower.map(|value| value.next_down().next_down());
            upper = upper.map(|value| value.next_up().next_up());
        }
        if lower
            .into_iter()
            .chain(upper)
            .any(|value| !value.is_finite())
        {
            return Ok(None);
        }
        if let Some(frame) = chart
            && !frame.bounds_certify_ordinary_support(crate::geometry::Bounds::new_raw(
                lower[0], lower[1], upper[0], upper[1],
            ))
        {
            return Ok(None);
        }
        boxes.push(CarrierBox {
            span: interface.span,
            bounds: AABB::from_bounds(lower, upper),
        });
    }
    Ok(Some(BulkRTree::bulk_load_with_params(boxes)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::input::{CapturedCoverage, CoverageBatch};
    use super::super::joint::{CarrierCuts, JointBuild, JointDrawing};
    use super::super::projection::{self, ComparisonProjection};
    use super::super::relation::PairSupportAttempt;
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::ExpansionBudget;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::RequestedImage;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};

    fn rows(text: &str) -> ArrayRows {
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(text).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn chart_carrier_index_keeps_ordinary_contacts_and_declines_seam_aliases() {
        let space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let capture = |shape| {
            CapturedCoverage::capture(
                vec![CoverageBatch {
                    rows: rows(shape).with_directed_regions(),
                    space: space.clone(),
                }],
                space.clone(),
            )
            .unwrap()
        };
        let ordinary = capture("POLYGON((0 0,1 0,1 1,0 1,0 0))");
        let index = carrier_index(&ordinary.groups[0])
            .unwrap()
            .expect("an ordinary chart has complete straight carrier boxes");
        assert!(
            index
                .locate_in_envelope_intersecting(AABB::from_bounds([0.25, -0.1], [0.75, 0.1]))
                .next()
                .is_some(),
            "the genuine bottom edge must remain a candidate"
        );
        assert!(
            index
                .locate_in_envelope_intersecting(AABB::from_bounds([2.0, 2.0], [3.0, 3.0]))
                .next()
                .is_none()
        );
        let seam = capture("POLYGON((179 0,-179 0,-179 1,179 1,179 0))");
        assert!(
            carrier_index(&seam.groups[0]).unwrap().is_none(),
            "an unsplit source-sheet index cannot refute a seam alias"
        );
        let full = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![
                        crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
                    ])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        assert!(
            carrier_index(&full.groups[0]).unwrap().is_none(),
            "a boundaryless Full retains its background obligation"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn spherical_carrier_index_covers_the_native_arc_beyond_its_endpoints() {
        let space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows("POLYGON((0 0,30 0,30 30,0 30,0 0))").with_directed_regions(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let span = carrier
            .geometry
            .interfaces
            .iter()
            .find(|interface| {
                [ExactRational::zero(), ExactRational::one()]
                    .iter()
                    .all(|parameter| {
                        carrier.sample_geometry(interface.span, parameter).unwrap()[1]
                            == ExactRational::from_f64(30.0)
                    })
            })
            .expect("the original has a native arc joining both 30-degree vertices")
            .span;
        let midpoint = carrier
            .sample_geometry(span, &ExactRational::from_f64(0.5))
            .unwrap()
            .map(|coordinate| coordinate.round().unwrap());
        assert!(
            midpoint[1] > 30.0,
            "the great-circle arc rises above both endpoints"
        );
        let index = carrier_index(carrier)
            .unwrap()
            .expect("the arc lies wholly on the ordinary geographic sheet");
        let query = AABB::from_point(midpoint);
        assert!(
            index
                .locate_in_envelope_intersecting(query)
                .next()
                .is_some(),
            "the complete source cover must retain the actual curved midpoint"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn spherical_boundary_candidates_can_be_refined_without_losing_boundary_points() {
        let space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows("POLYGON((120 10,130 10,130 20,120 20,120 10))").with_directed_regions(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let mut neighborhoods = CarrierNeighborhoods::new(&captured.groups[0]);
        let index = neighborhoods.prepare().unwrap();
        let tree = index
            .tree
            .expect("the source has an ordinary boundary index");
        assert!(
            tree.locate_in_envelope_intersecting(AABB::from_point([125.0, 15.0]))
                .next()
                .is_some(),
            "the fixture must require source-interval refinement"
        );
        assert_eq!(index.excludes_point([125.0, 15.0]).unwrap(), Some(true));
        assert_eq!(index.excludes_point([130.0, 10.0]).unwrap(), Some(false));
    }

    #[rstest::rstest]
    #[case::disjoint("POLYGON((2 0,3 0,3 1,2 1,2 0))", false)]
    #[case::overlapping("POLYGON((0.5 0,1.5 0,1.5 1,0.5 1,0.5 0))", true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_chart_neighborhoods_use_the_actual_bounded_source(
        #[case] foreign_wkt: &str,
        #[case] candidate: bool,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let planar = Space::planar(frame);
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))").with_directed_regions(),
                    space: chart.clone(),
                },
                CoverageBatch {
                    rows: rows(foreign_wkt),
                    space: planar,
                },
            ],
            chart,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "source-image neighborhoods");
        let mut neighborhoods = CarrierNeighborhoods::new(carrier);
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    assert!(coordinates.is_coordinate_identity());
                    let chords = projection::chords(&prepared.region, coordinates)?;
                    assert!(!chords.is_empty());
                    let result = neighborhoods.nominate(&prepared, coordinates, &chords, &[])?;
                    assert!(
                        chords.iter().any(needs_neighborhood),
                        "the original planar boundary must still be queried"
                    );
                    for query in &result.unknown {
                        assert!(
                            chords
                                .get(query.mapped_chord())
                                .expect("query names a chord from this proposal")
                                .has_original_geometry(),
                            "source-free drawing spans cannot create original unknowns"
                        );
                    }
                    for request in &result.refinement {
                        if let MappedSampleRequest::Curve { edge, .. } = request {
                            assert!(
                                chords
                                    .get(*edge)
                                    .expect("feedback names a chord from this proposal")
                                    .has_original_geometry(),
                                "source-free drawing spans cannot request original refinement"
                            );
                        }
                    }
                    assert!(
                        result.unknown.is_empty(),
                        "each actual planar source interval has an ordinary Chart image"
                    );
                    assert_eq!(!result.possible.is_empty(), candidate);
                    assert_eq!(!result.refinement.is_empty(), candidate);
                    Ok(())
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::planar_disjoint(GeometryModel::Planar, "POLYGON((2 0,3 0,3 1,2 1,2 0))", false)]
    #[case::planar_overlapping(
        GeometryModel::Planar,
        "POLYGON((0.5 0,1.5 0,1.5 1,0.5 1,0.5 0))",
        true
    )]
    #[case::chart_disjoint(GeometryModel::Chart, "POLYGON((2 0,3 0,3 1,2 1,2 0))", false)]
    #[case::chart_overlapping(
        GeometryModel::Chart,
        "POLYGON((0.5 0,1.5 0,1.5 1,0.5 1,0.5 0))",
        true
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_spherical_neighborhoods_query_the_actual_source_intervals(
        #[case] model: GeometryModel,
        #[case] foreign_wkt: &str,
        #[case] candidate: bool,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let foreign = Space::new(frame, model).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))").with_directed_regions(),
                    space: spherical.clone(),
                },
                CoverageBatch {
                    rows: if matches!(model, GeometryModel::Planar) {
                        rows(foreign_wkt)
                    } else {
                        rows(foreign_wkt).with_directed_regions()
                    },
                    space: foreign,
                },
            ],
            spherical,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "source-image neighborhoods");
        let mut neighborhoods = CarrierNeighborhoods::new(carrier);
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    assert!(coordinates.is_coordinate_identity());
                    let chords = projection::chords(&prepared.region, coordinates)?;
                    assert!(!chords.is_empty());
                    let result = neighborhoods.nominate(&prepared, coordinates, &chords, &[])?;
                    assert!(result.unknown.is_empty());
                    assert_eq!(!result.possible.is_empty(), candidate);
                    assert_eq!(!result.refinement.is_empty(), candidate);
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn complete_images_nominate_a_resolvable_overlap_hidden_below_positional_tolerance() {
        use crate::geometry::space_conversion::SpaceShapeTransform;

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        // The initial producer inserts the half station. Target the first live chord.
        let [a, middle, b] = operation
            .with_request(|coordinates| {
                Ok([
                    coordinates.map_sample_xy(Point::new_raw_xy(0.0, 60.0))?,
                    coordinates.map_sample_xy(Point::new_raw_xy(0.000_012_5, 60.000_012_5))?,
                    coordinates.map_sample_xy(Point::new_raw_xy(0.000_025, 60.000_025))?,
                ])
            })
            .unwrap();
        let chord_y = a.y.midpoint(b.y);
        let gap = chord_y - middle.y;
        assert!(gap > 100.0 * (middle.y.next_up() - middle.y));
        assert!(
            gap < 0.001,
            "the ordinary positional goal must not settle topology"
        );
        let y = middle.y.midpoint(chord_y);
        let half_y = gap / 8.0;
        let slope = (b.y - a.y) / (b.x - a.x);
        let half_x = gap / (16.0 * (1.0 + slope.abs()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({} {},{} {},{} {},{} {},{} {}))",
                        middle.x - half_x,
                        y - half_y,
                        middle.x + half_x,
                        y - half_y,
                        middle.x + half_x,
                        y + half_y,
                        middle.x - half_x,
                        y + half_y,
                        middle.x - half_x,
                        y - half_y,
                    )),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0 60,0.00005 60.00005,0 60.00005,0 60))")
                        .with_directed_regions(),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let mut projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        projection.operation = SpaceShapeTransform::new_at(
            &captured.groups[1].space,
            carrier.space.clone(),
            TransformOptions::default(),
            Some(0.1),
            true,
            Arc::clone(&captured.runtime),
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "source-image neighborhoods");
        let mut carrier_neighborhoods = CarrierNeighborhoods::new(carrier);
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, work| {
                    let chords = projection::chords(&prepared, coordinates)?;
                    let cuts = CarrierCuts::new(carrier);
                    let JointBuild::Drawing(drawing) =
                        JointDrawing::from_projection(&cuts, &chords, &[], Vec::new())?
                    else {
                        panic!("the original Cartesian comparison needs no angular subdivision");
                    };
                    let PairSupportAttempt::Admitted(before) = drawing.support(&[])? else {
                        panic!("the coarse represented support remains well formed");
                    };
                    assert!(
                        !before.has_overlap(),
                        "the actual fixture must hide overlap from its chords"
                    );
                    let neighborhoods =
                        carrier_neighborhoods.nominate(&prepared, coordinates, &chords, &[])?;
                    assert!(!neighborhoods.refinement.is_empty());
                    assert!(neighborhoods.unknown.is_empty());
                    let query = neighborhoods
                        .possible
                        .first()
                        .expect("complete source nominations retain their exact interval loan");
                    let edge = query.mapped_chord();
                    let parameters = query.directed_parameters();
                    let mut children = carrier_neighborhoods
                        .prepared()
                        .expect("the observed interval demanded original-boundary preparation")
                        .split(query, &prepared, coordinates, &chords)?;
                    assert!(!children.possible.is_empty());
                    assert!(children.unknown.is_empty());
                    for child in &children.possible {
                        assert_eq!(
                            child.mapped_chord(),
                            edge,
                            "source descent does not invent a target chord",
                        );
                        assert_ne!(child.directed_parameters(), parameters);
                    }
                    assert_eq!(
                        projection::chords(&prepared, coordinates)?.len(),
                        chords.len()
                    );
                    let feedback = std::mem::take(&mut children.refinement);
                    drop((children, drawing, chords, before, neighborhoods));
                    let correction = projection.correct(prepared, feedback, work)?;
                    assert!(correction.progress.geometry_changed());
                    let chords = projection::chords(&correction.prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) =
                        JointDrawing::from_projection(&cuts, &chords, &[], Vec::new())?
                    else {
                        panic!("source correction stays in the same Cartesian native owner");
                    };
                    let PairSupportAttempt::Admitted(after) = drawing.support(&[])? else {
                        panic!(
                            "the refined actual source intervals retain coherent selected sides"
                        );
                    };
                    assert!(
                        after.has_overlap(),
                        "source refinement must reveal the positive face"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }
}
