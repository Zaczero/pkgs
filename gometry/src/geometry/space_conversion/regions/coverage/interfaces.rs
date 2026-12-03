//! Original coverage boundaries and recipient walks on one native construction.
//!
//! Face labels retain internal interfaces that an occupied-union view dissolves.
//! Every recipient walk and interface uses the original node/dart namespace;
//! coordinates, original roots and endpoint identities remain with that owner.

use super::super::RegionSource as _;
use super::contacts::ContactEvent;
use super::input::CoverageGroup;
use super::shared::RetainedSharedInterval;
use crate::error::Result;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::{
    ArealLayout, CellTopology, SelectedLayout, coarsened_faces, forward_dart, partition_layouts,
    try_forward_dart,
};
use crate::geometry::ordinates::RootId;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::{ExactRational, OriginalSource, Point};

/// One original span separating different recipient rows or exterior.
///
/// `span * 2` follows the owner's native forward orientation, which need not
/// be physical east/north orientation in a reflected geographic frame.
#[derive(Clone, Copy)]
pub(super) struct OriginalInterface {
    /// Span in the immutable original construction, not a comparison chord.
    pub(super) span: usize,
}

/// Derived traversal indexes over an already valid original coverage group.
///
/// The shared graph is traversed once for all recipients. Missing and Empty
/// rows retain empty layouts; Full retains its background without artificial
/// boundaries. These indexes own neither geometry nor source records.
pub(super) struct OriginalGroupGeometry {
    /// Canonical original interfaces, including borders between occupied rows.
    pub(super) interfaces: Vec<OriginalInterface>,
    /// Recipient walks in native input-row order, including empty slots.
    pub(super) rows: Vec<SelectedLayout>,
    /// Connected coverage faces in the unchanged native-original namespace.
    faces: Vec<OriginalCoverageFace>,
}

/// One connected original face after removing non-row-changing interfaces.
///
/// This native representative is scoped to its immutable original group. It is
/// not an occupancy label: separate holes with equal row states remain distinct.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct OriginalCoverageFace(u32);

/// Owned source relationships for one admitted ordered carrier/foreign pair.
///
/// The containing coverage binds both namespaces to its immutable original
/// groups. Carrier span directions and original row sides stay at those native
/// owners; no target drawing, coordinate table, request or receipt survives here.
pub(super) struct OriginalPairRelations {
    /// Contacts in original carrier spans and immutable foreign root parameters.
    pub(super) contacts: Vec<ContactEvent>,
    /// Qualified original intervals, excluding unresolved station candidates.
    pub(super) shared: Vec<RetainedSharedInterval>,
    /// Qualified directed original germs and their connected carrier face hosts.
    /// This is not a completeness claim for an omitted source-view complement.
    pub(super) hosts: Vec<OriginalHostGerm>,
    /// Sparse source-qualified joint rotations, independent of render coordinates.
    pub(super) rotations: Vec<OriginalContactRotation>,
}

/// A native physical departure in one ordered pair's original namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct OriginalDeparture {
    pub(super) side: super::relation::PairSide,
    pub(super) dart: u32,
}

/// Original cyclic order at an axis-anchored common contact.
///
/// Several original darts share a slot only through an admitted directed shared
/// carrier. Their physical identities and independent contributors remain intact.
pub(super) struct OriginalContactRotation {
    pub(super) contact: usize,
    /// Each original native fan's reversal into this relationship's common basis.
    ///
    /// Chart topology follows its declared coordinate axes; spherical topology
    /// follows physical left. A later map composes its own native-side transport.
    pub(super) native_reversed: [bool; 2],
    pub(super) slots: Vec<Vec<OriginalDeparture>>,
}

/// A directed original geometric interval with immutable carrier-side identity.
///
/// Source parameters grant neither field nor stored-endpoint credit. Another
/// rendering must recover the same original germ and its actual face hosts.
pub(super) struct OriginalHostGerm {
    /// Directed endpoints of the SAME immutable native-span or root authority.
    pub(super) foreign: [super::super::source_location::OriginalGeometryLocation; 2],
    pub(super) faces: OriginalHostFaces,
}

/// Directed open sides, or every incident/host face of a genuine point germ.
#[derive(Clone)]
pub(super) enum OriginalHostFaces {
    /// Left/right in the directed foreign native basis, after source-basis transport.
    Sides([OriginalCoverageFace; 2]),
    Point(Vec<OriginalCoverageFace>),
}

impl OriginalGroupGeometry {
    /// Connected original face containing this native-original open face.
    #[expect(
        clippy::indexing_slicing,
        reason = "coarsening records one face per original native face"
    )]
    pub(super) fn face(&self, original_face: u32) -> OriginalCoverageFace {
        self.faces[original_face as usize]
    }

    /// A genuine original background when every native face coarsens together.
    ///
    /// Boundaryless Full/Empty can supply this identity; it is never an invented
    /// exterior for a view whose native-original ancestry is unavailable.
    pub(super) fn uniform_face(&self) -> Option<OriginalCoverageFace> {
        let first = *self.faces.first()?;
        self.faces
            .iter()
            .all(|&face| face == first)
            .then_some(first)
    }

    /// At least one original row owns an open native face.
    pub(super) fn has_area(&self) -> bool {
        self.rows
            .iter()
            .any(|layout| !matches!(layout.areal, ArealLayout::Empty))
    }

    /// Shells and holes of one selected component share their native face root.
    /// Roots are issued across the entire labelled partition, not per recipient.
    pub(super) fn has_multiple_areal_components(&self) -> bool {
        let mut walks = self.rows.iter().flat_map(|row| match &row.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        });
        walks
            .next()
            .is_some_and(|(first, _)| walks.any(|(other, _)| other != first))
    }

    /// An original row owns the complete native background without a boundary.
    ///
    /// This is sufficient for Full union support; a union of bounded row pieces
    /// can also cover the whole domain without satisfying this narrower query.
    pub(super) fn has_full_row(&self) -> bool {
        self.rows
            .iter()
            .any(|layout| matches!(layout.areal, ArealLayout::Full))
    }

    /// Whether every original row has empty closed support in its native model.
    ///
    /// Full remains nonempty without a boundary. Retained raw records alone do
    /// not create occupied support or require a cross-group geometry execution.
    pub(super) fn is_empty(&self) -> bool {
        self.rows.iter().all(|layout| {
            matches!(layout.areal, ArealLayout::Empty)
                && layout.lines.is_empty()
                && layout.points.is_empty()
        })
    }

    /// Original row-changing interface at this native span, excluding guards.
    #[expect(
        clippy::indexing_slicing,
        reason = "the search returns an offset in the same sorted interface bank"
    )]
    pub(super) fn interface(&self, span: usize) -> Option<&OriginalInterface> {
        self.interfaces
            .binary_search_by_key(&span, |interface| interface.span)
            .ok()
            .map(|index| &self.interfaces[index])
    }

    /// Derive indexes after original intrinsic and coverage validity admission.
    pub(super) fn build(source: &OriginalSource) -> Self {
        match source {
            OriginalSource::Planar(complex) => {
                Self::from_cells(complex.as_ref(), source.row_support())
            },
            OriginalSource::Chart(complex) => {
                Self::from_cells(complex.as_ref(), source.row_support())
            },
            OriginalSource::Spherical(complex) => {
                Self::from_cells(complex.as_ref(), source.row_support())
            },
        }
    }

    fn from_cells(topology: &impl CellTopology, support: &RowSupport) -> Self {
        debug_assert!(
            support
                .faces
                .iter()
                .all(|&root| support.sets.count(root) <= 1),
            "original coverage admission establishes unique open-face ownership"
        );
        let owners = support
            .faces
            .iter()
            .map(|&root| support.sets.first(root))
            .collect::<Vec<_>>();
        let mut interfaces = Vec::new();
        let retained = (0..topology.span_count()).map(|span| {
            #[expect(
                clippy::indexing_slicing,
                reason = "row support has one owner slot per native face of this original topology"
            )]
            let [left, right] = topology.span_faces(span).map(|face| owners[face as usize]);
            let separating = left != right;
            if separating {
                interfaces.push(OriginalInterface { span });
            }
            separating
        });
        let faces = coarsened_faces(topology, retained)
            .into_iter()
            .map(|face| OriginalCoverageFace(u32::try_from(face).expect("admitted original face")))
            .collect();
        let rows = partition_layouts(topology, &owners, support.sets.row_count());
        Self {
            interfaces,
            rows,
            faces,
        }
    }
}

impl CoverageGroup {
    /// Whether a selected original span has residual support outside all faces.
    pub(super) fn has_residual_span(&self, span: usize) -> bool {
        let support = self.source.row_support();
        if !support.any_span(span) {
            return false;
        }
        !self
            .native_span_faces(span)
            .into_iter()
            .any(|face| support.any_face(face))
    }

    /// Original stored Chart nodes on changing interfaces, or incomplete ancestry.
    ///
    /// Generated native split nodes do not become original records. The node
    /// IDs belong to this group's unchanged Chart construction.
    pub(super) fn chart_original_records(&self) -> Result<Option<std::collections::BTreeSet<u32>>> {
        let OriginalSource::Chart(source) = &self.source else {
            return Ok(None);
        };
        let mut records = std::collections::BTreeSet::new();
        for interface in &self.geometry.interfaces {
            let dart = u32::try_from(interface.span)
                .expect("admitted span")
                .wrapping_mul(2);
            let ranges = source.source_ranges(dart)?;
            if ranges.is_empty() {
                return Ok(None);
            }
            for (root, _) in ranges {
                let Some(images) = source.conversion_original_images(root) else {
                    return Ok(None);
                };
                records.extend(images);
            }
        }
        Ok(Some(records))
    }

    /// An original Chart native endpoint, independently of stored-record status.
    pub(super) fn chart_endpoint_node(
        &self,
        span: usize,
        parameter: &ExactRational,
    ) -> Option<u32> {
        let OriginalSource::Chart(source) = &self.source else {
            return None;
        };
        let first = parameter.is_zero();
        if !first && !parameter.is_one() {
            return None;
        }
        let [start, end] = source.span_nodes(span);
        Some(if first { start } else { end })
    }

    /// Whether an original Chart node has an authored input record.
    ///
    /// The interface census covers changing boundaries. The node's actual
    /// Source requests also retain independent point or other incident records;
    /// an unavailable original image leaves stored identity unresolved.
    pub(super) fn chart_stored_node(
        &self,
        records: &std::collections::BTreeSet<u32>,
        node: u32,
    ) -> Result<Option<bool>> {
        let OriginalSource::Chart(source) = &self.source else {
            return Ok(None);
        };
        if records.contains(&node) {
            return Ok(Some(true));
        }
        let Some(row) = source
            .request_nodes(&[node], crate::geometry::CoordinateAxes::XY)?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        for request in row.requests {
            let Some(images) = source.conversion_original_images(request.root()) else {
                return Ok(None);
            };
            if images.contains(&node) {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }

    /// A native endpoint is stored only if an original input record owns it.
    pub(super) fn chart_stored_point(
        &self,
        records: &std::collections::BTreeSet<u32>,
        span: usize,
        parameter: &ExactRational,
    ) -> Result<Option<bool>> {
        self.chart_endpoint_node(span, parameter)
            .map_or(Ok(Some(false)), |node| {
                self.chart_stored_node(records, node)
            })
    }

    /// Connected original faces on the native forward span's left and right.
    ///
    /// This reads the immutable original graph, not a derived view's face IDs.
    pub(super) fn original_span_faces(&self, span: usize) -> [OriginalCoverageFace; 2] {
        self.native_span_faces(span)
            .map(|face| self.geometry.face(face))
    }

    fn native_span_faces(&self, span: usize) -> [u32; 2] {
        let dart = forward_dart(span);
        match &self.source {
            OriginalSource::Planar(source) => [source.left_face(dart), source.left_face(dart ^ 1)],
            OriginalSource::Chart(source) => [source.left_face(dart), source.left_face(dart ^ 1)],
            OriginalSource::Spherical(source) => {
                [source.left_face(dart), source.left_face(dart ^ 1)]
            },
        }
    }

    /// Original roots incident to this immutable native span.
    ///
    /// These original-only bindings index interface sampling. Current source
    /// views and their sewn correspondence remain at their separate owner.
    pub(super) fn native_span_roots(&self, span: usize) -> Result<Vec<RootId>> {
        let dart = try_forward_dart(span)?;
        let ranges = match &self.source {
            OriginalSource::Planar(source) => source.source_ranges(dart)?,
            OriginalSource::Chart(source) => source.source_ranges(dart)?,
            OriginalSource::Spherical(source) => source.source_ranges(dart)?,
        };
        let mut roots = ranges.into_iter().map(|(root, _)| root).collect::<Vec<_>>();
        roots.sort_unstable();
        roots.dedup();
        Ok(roots)
    }

    /// Evaluate original geometry in its declared native or Root clock.
    ///
    /// This borrows the original model's evaluator without changing source
    /// observations, endpoint provenance or independently eligible fields.
    pub(super) fn geometry_at(
        &self,
        address: &super::super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        match &self.source {
            OriginalSource::Planar(source) => source.original_geometry(address),
            OriginalSource::Chart(source) => source.original_geometry(address),
            OriginalSource::Spherical(source) => source.original_geometry(address),
        }
    }

    /// Locate a geometric point only on the named original native span.
    ///
    /// Cartesian projection retains exact geometry before any absolute-coordinate
    /// narrowing. Angular projection uses that original owner's native curve.
    /// A generated result, including zero or one, is not literal endpoint credit
    /// or a qualified inverse field parameter.
    pub(super) fn project_geometry(
        &self,
        span: usize,
        point: &[ExactRational; 2],
    ) -> Result<ExactRational> {
        match &self.source {
            OriginalSource::Planar(complex) => {
                let [a, b] = complex.span_nodes(span);
                project_rational_segment(&[complex.exact_node(a)?, complex.exact_node(b)?], point)
            },
            OriginalSource::Chart(complex) => {
                let dart = forward_dart(span);
                let point = Point::new_raw_xy(point[0].round()?, point[1].round()?);
                Ok(ExactRational::from_f64(
                    complex.project_native(dart, point)?,
                ))
            },
            OriginalSource::Spherical(complex) => {
                let dart = forward_dart(span);
                let point = Point::new_raw_xy(point[0].round()?, point[1].round()?);
                Ok(ExactRational::from_f64(
                    complex.project_native(dart, point)?,
                ))
            },
        }
    }

    /// Sample original native geometry independently of field-root projections.
    ///
    /// `parameter` is a fraction in `[0,1]` along the canonical forward span.
    /// Cartesian events and interpolation stay rational until the actual
    /// comparison/tile affine. Angular results encode their native sampler's
    /// working coordinates and retain its continuous chart spelling.
    pub(super) fn sample_geometry(
        &self,
        span: usize,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        match &self.source {
            OriginalSource::Planar(complex) => {
                let [start, end] = complex.span_nodes(span);
                interpolate_rational_segment(
                    &[complex.exact_node(start)?, complex.exact_node(end)?],
                    parameter,
                )
            },
            OriginalSource::Chart(complex) => {
                let dart = forward_dart(span);
                let point = complex.sample_native(dart, parameter.round()?)?;
                Ok([
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ])
            },
            OriginalSource::Spherical(complex) => {
                let dart = forward_dart(span);
                let point = complex.sample_native(dart, parameter.round()?)?;
                Ok([
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ])
            },
        }
    }
}

/// Check a generated Chart fan's open original diagonal and independent uses.
#[cfg(test)]
pub(super) fn assert_chart_through_fan(
    groups: [&CoverageGroup; 2],
    contact: &ContactEvent,
    rotation: &OriginalContactRotation,
    ends: [[f64; 2]; 2],
) {
    use super::super::source_location::OriginalGeometryLocation;
    use super::relation::PairSide;
    use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};

    for (side, (group, end)) in groups.into_iter().zip(ends).enumerate() {
        let OriginalSource::Chart(source) = &group.source else {
            panic!("the through-fan control requires actual Chart originals");
        };
        let records = group.chart_original_records().unwrap().unwrap();
        let segment = [
            [ExactRational::zero(), ExactRational::zero()],
            end.map(ExactRational::from_f64),
        ];
        let assert_root = |root| {
            let Some(RootSourceData::ChartEdge { points, .. }) =
                group.source.catalog().source_root(root)
            else {
                panic!("the native departure must retain its authored Chart edge");
            };
            let points = points.map(|point| [point.x, point.y]);
            assert!(points == [[0.0, 0.0], end] || points == [end, [0.0, 0.0]]);
        };
        let assert_span = |span| {
            let dart = u32::try_from(span).unwrap().wrapping_mul(2);
            let roots = source.source_ranges(dart).unwrap();
            assert!(
                !roots.is_empty(),
                "a computational guard is not an original shared carrier"
            );
            for (root, _) in roots {
                assert_root(root);
            }
        };
        let pair_side = if side == 0 {
            PairSide::Carrier
        } else {
            PairSide::Foreign
        };
        let mut any = false;
        for address in contact.original_locations(pair_side) {
            any = true;
            let point = group.geometry_at(&address).unwrap();
            let fraction = project_rational_segment(&segment, &point).unwrap();
            assert!(fraction.try_cmp(&ExactRational::zero()).unwrap().is_gt());
            assert!(fraction.try_cmp(&ExactRational::one()).unwrap().is_lt());
            assert_eq!(
                interpolate_rational_segment(&segment, &fraction).unwrap(),
                point
            );
            match address {
                OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                    panic!("a Chart through-station has no spherical address")
                },
                OriginalGeometryLocation::NativeSpan { span, parameter } => {
                    assert_eq!(
                        group
                            .chart_stored_point(&records, span, &parameter)
                            .unwrap(),
                        Some(false),
                        "a generated station acquires no original endpoint record",
                    );
                    assert_span(span);
                },
                OriginalGeometryLocation::Root { root, parameter } => {
                    assert!(parameter.try_cmp(&ExactRational::zero()).unwrap().is_gt());
                    assert!(parameter.try_cmp(&ExactRational::one()).unwrap().is_lt());
                    assert_root(root);
                },
            }
        }
        assert!(
            any,
            "both independent originals retain their through-station use"
        );
        assert_eq!(rotation.slots.len(), 2);
        for slot in &rotation.slots {
            assert_eq!(slot.len(), 2);
            let departures = slot
                .iter()
                .filter(|departure| departure.side == pair_side)
                .collect::<Vec<_>>();
            assert_eq!(
                departures.len(),
                1,
                "each physical sector retains both originals"
            );
            assert_span((departures[0].dart / 2) as usize);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::TopologyDomain;
    use crate::geometry::generated_budget::ExpansionBudget;

    #[test]
    fn connected_original_faces_keep_distinct_holes_and_remove_cancelled_walls() {
        // The external hole has raw source curves but contributes no fill.
        // Coarsening must remove that wall without joining the two real holes.
        let shape = crate::io::parse_wkt(
            "POLYGON((0 0,10 0,10 10,0 10,0 0),\
             (1 1,3 1,3 3,1 3,1 1),\
             (6 1,8 1,8 3,6 3,6 1),\
             (12 1,14 1,14 3,12 3,12 1))",
        )
        .unwrap();
        let source = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::for_input("coverage", "source construction"),
        )
        .unwrap();
        let geometry = OriginalGroupGeometry::build(&source);
        let OriginalSource::Planar(cells) = &source else {
            panic!("the supplied construction is Cartesian");
        };
        let support = source.row_support();
        let empty_faces = |[left, bottom, right, top]: [f64; 4]| {
            let mut found = Vec::new();
            for span in 0..cells.span_count() {
                let points = cells.span_nodes(span).map(|node| {
                    cells
                        .exact_node(node)
                        .unwrap()
                        .map(|value| value.round().unwrap())
                });
                let on_boundary = |[x, y]: [f64; 2]| {
                    let eq = crate::geometry::same_topological_coordinate;
                    (eq(x, left) || eq(x, right)) && y >= bottom && y <= top
                        || (eq(y, bottom) || eq(y, top)) && x >= left && x <= right
                };
                if !points.into_iter().all(on_boundary) {
                    continue;
                }
                let dart = u32::try_from(span).unwrap().wrapping_mul(2);
                for face in [cells.left_face(dart), cells.left_face(dart ^ 1)] {
                    if !support.any_face(face) {
                        let face = geometry.face(face);
                        if !found.contains(&face) {
                            found.push(face);
                        }
                    }
                }
            }
            assert_eq!(found.len(), 1, "one connected empty face at this ring");
            found[0]
        };
        let outside = empty_faces([0.0, 0.0, 10.0, 10.0]);
        let first_hole = empty_faces([1.0, 1.0, 3.0, 3.0]);
        let second_hole = empty_faces([6.0, 1.0, 8.0, 3.0]);
        let cancelled_hole = empty_faces([12.0, 1.0, 14.0, 3.0]);
        assert_ne!(first_hole, second_hole);
        assert_ne!(first_hole, outside);
        assert_ne!(second_hole, outside);
        assert_eq!(cancelled_hole, outside);
    }
}
