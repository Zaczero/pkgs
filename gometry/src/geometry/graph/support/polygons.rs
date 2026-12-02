//! Original polygon-member support alongside unchanged feature-row membership.
//!
//! A distinct member arena is built during native ring composition only when a
//! feature row is not already one polygon's exact closed support. Its IDs never
//! enter the operand-row arena or change overlay arity.

use std::borrow::Cow;

use super::{CellSupport, RowSet, RowSetBuilder, RowSupport, include_cell_row};
use crate::error::Result;
use crate::geometry::CoordinateAxes;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, SelectedLayout, restricted_row_layouts,
    selected_row_layouts,
};
use crate::geometry::sources::SourceCatalog;

/// Both projections produced by one native source-support composition.
pub(in crate::geometry) struct OriginalSupport {
    /// Operand membership, retaining the original feature-row count and IDs.
    pub(in crate::geometry) rows: RowSupport,
    /// Original-member support on the same cells, before feature union.
    pub(in crate::geometry) polygons: PolygonSupport,
}

impl OriginalSupport {
    /// Retain feature arity and an optional distinct original-member arena.
    pub(in crate::geometry) fn new(rows: RowSupport, polygons: Option<RowSupport>) -> Self {
        Self {
            rows,
            polygons: PolygonSupport(polygons.map(Box::new)),
        }
    }
}

/// Closed original-member membership without exposing it as operand rows.
///
/// `None` reuses feature support only after source metadata establishes one
/// polygon per participating row without independent point/line support there.
pub(in crate::geometry) struct PolygonSupport(Option<Box<RowSupport>>);

impl PolygonSupport {
    /// Borrow the member arena and its original catalog-to-feature relation.
    pub(in crate::geometry) const fn membership<'a>(
        &'a self,
        rows: &'a RowSupport,
        catalog: &'a SourceCatalog,
    ) -> PolygonMembership<'a> {
        PolygonMembership {
            polygons: self,
            rows,
            catalog,
        }
    }

    /// Select an owner-issued original polygon in this same native cell namespace.
    ///
    /// `row` is that polygon's original catalog row. Missing and Empty feature
    /// slots are not reindexed to polygon IDs.
    pub(in crate::geometry) fn selection(
        &self,
        rows: &RowSupport,
        polygon: usize,
        row: usize,
    ) -> CellSelection {
        self.support(rows, polygon, row).selection()
    }

    /// Lend closed original-member membership from its actual retained arena.
    pub(in crate::geometry) fn support<'a>(
        &'a self,
        rows: &'a RowSupport,
        polygon: usize,
        row: usize,
    ) -> CellSupport<'a> {
        self.0.as_deref().map_or_else(
            || rows.scope(Some(row)),
            |members| members.scope(Some(polygon)),
        )
    }

    /// Derive all areal member walks through the shared native row traversal.
    ///
    /// Overlapping and disjoint members share connectivity and boundary work.
    /// Closed lower-dimensional support remains available through `selection`.
    pub(in crate::geometry) fn areal_layouts(
        &self,
        topology: &impl CellTopology,
        rows: &RowSupport,
        polygon_rows: impl ExactSizeIterator<Item = usize>,
    ) -> Vec<SelectedLayout> {
        if polygon_rows.len() == 0 {
            return Vec::new();
        }
        let support = self.0.as_deref().unwrap_or(rows);
        self.project_layouts(selected_row_layouts(topology, support), polygon_rows)
    }

    /// Restore original member IDs and omit lower-dimensional layout products.
    fn project_layouts(
        &self,
        mut layouts: Vec<SelectedLayout>,
        polygon_rows: impl Iterator<Item = usize>,
    ) -> Vec<SelectedLayout> {
        for layout in &mut layouts {
            layout.lines.clear();
            layout.points.clear();
        }
        if self.0.is_some() {
            return layouts;
        }
        polygon_rows
            .map(|row| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "feature alias rows name the layouts produced from that same arena"
                )]
                let layout = &mut layouts[row];
                std::mem::replace(layout, SelectedLayout {
                    areal: ArealLayout::Empty,
                    lines: Vec::new(),
                    points: Vec::new(),
                })
            })
            .collect()
    }
}

/// Original-member projection, borrowing its native arena and catalog together.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct PolygonMembership<'a> {
    /// Prepared projection and its feature-row alias relation.
    polygons: &'a PolygonSupport,
    /// Original feature membership used when no separate member arena is needed.
    rows: &'a RowSupport,
    /// The same construction's original polygon IDs and feature rows.
    catalog: &'a SourceCatalog,
}

/// A relatively open cell whose original polygon membership is requested.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum PolygonCell {
    /// One selected open face.
    Face(u32),
    /// One selected residual span.
    Span(usize),
}

impl<'source> PolygonMembership<'source> {
    fn arena(self) -> &'source RowSupport {
        self.polygons.0.as_deref().unwrap_or(self.rows)
    }

    /// Visit only actual original polygon contributors of the supplied cell roots.
    fn axes_for_uses(
        self,
        owners: impl Iterator<Item = usize>,
        first_row_only: bool,
    ) -> CoordinateAxes {
        owners.fold(CoordinateAxes::XY, |axes, owner| {
            let polygon = if self.polygons.0.is_some() {
                self.catalog.polygons.get(owner)
            } else {
                self.catalog
                    .polygons
                    .binary_search_by_key(&owner, |polygon| polygon.row)
                    .ok()
                    .and_then(|index| self.catalog.polygons.get(index))
            };
            match polygon {
                Some(polygon) if !first_row_only || polygon.row == 0 => axes.union(polygon.axes),
                _ => axes,
            }
        })
    }

    /// Original polygon fields whose closed support contains this native site.
    pub(in crate::geometry) fn node_axes(
        self,
        node: usize,
        first_row_only: bool,
    ) -> CoordinateAxes {
        let arena = self.arena();
        let cell = arena.node_rows(node);
        let owners = arena
            .sets
            .rows(cell.interior)
            .chain(arena.sets.rows(cell.boundary));
        self.axes_for_uses(owners, first_row_only)
    }

    /// Original polygon fields occupying an open face or a closed span.
    pub(in crate::geometry) fn cell_axes(
        self,
        cell: PolygonCell,
        first_row_only: bool,
    ) -> CoordinateAxes {
        let arena = self.arena();
        match cell {
            PolygonCell::Face(face) => self.axes_for_uses(
                arena.sets.rows(arena.face_root(face as usize)),
                first_row_only,
            ),
            PolygonCell::Span(span) => {
                let cell = arena.span_rows(span);
                let owners = arena
                    .sets
                    .rows(cell.interior)
                    .chain(arena.sets.rows(cell.boundary));
                self.axes_for_uses(owners, first_row_only)
            },
        }
    }

    /// Select the closed union of original polygons on these same native cells.
    ///
    /// Genuine collapsed polygon support survives; independent point and line
    /// inputs do not contribute. A feature-row alias is filtered through the
    /// original catalog, preserving empty slots and unrelated primitive rows.
    /// This stages one union mask, never a cell table for each original member.
    pub(in crate::geometry) fn union_selection(self) -> CellSelection {
        let arena = self.arena();
        let occupied = |root| {
            let count = arena.sets.count(root);
            if self.catalog.polygons.is_empty() || count == 0 {
                return false;
            }
            if self.polygons.0.is_some() || count == arena.sets.row_count() {
                return true;
            }
            arena.sets.rows(root).any(|row| {
                self.catalog
                    .polygons
                    .binary_search_by_key(&row, |polygon| polygon.row)
                    .is_ok()
            })
        };
        CellSelection {
            faces: arena.faces.iter().map(|&root| occupied(root)).collect(),
            spans: arena
                .spans
                .iter()
                .map(|cell| occupied(cell.interior) || occupied(cell.boundary))
                .collect(),
            nodes: arena
                .nodes
                .iter()
                .map(|cell| occupied(cell.interior) || occupied(cell.boundary))
                .collect(),
        }
    }

    /// Transfer only areal membership through an existing face-parent column.
    ///
    /// Computational openings and subdivisions retain this exact ancestry.
    /// Closed residual membership remains a separate scoped selection query.
    pub(in crate::geometry) fn areal_layouts_from_faces(
        self,
        topology: &impl CellTopology,
        faces: &[Option<u32>],
    ) -> Vec<SelectedLayout> {
        if self.catalog.polygons.is_empty() {
            return Vec::new();
        }
        self.polygons.project_layouts(
            restricted_row_layouts(
                topology,
                self.arena(),
                faces,
                &vec![None; topology.span_count()],
                |_| None,
            ),
            self.catalog.polygons.iter().map(|polygon| polygon.row),
        )
    }
}

/// Original-member face membership in a native or derived source namespace.
///
/// Existing source face-parent columns compose the ancestry. Coordinates,
/// samplers, cell incidence and operation evidence are not reconstructed here.
pub(in crate::geometry) struct PolygonFaces<'source> {
    /// Native membership and original IDs, independent of derived face numbering.
    membership: PolygonMembership<'source>,
    /// Current face IDs resolve to this same native membership owner.
    ancestry: FaceAncestry<'source>,
}

/// Whether face IDs still belong directly to the original native owner.
enum FaceAncestry<'source> {
    /// Face IDs already index the native membership columns.
    Native,
    /// Current faces name native ancestors; absent entries select no source area.
    Derived(Cow<'source, [Option<u32>]>),
}

impl<'source> PolygonMembership<'source> {
    /// Lend native face membership without constructing an identity index.
    pub(in crate::geometry) const fn faces(self) -> PolygonFaces<'source> {
        PolygonFaces {
            membership: self,
            ancestry: FaceAncestry::Native,
        }
    }
}

impl<'source> PolygonFaces<'source> {
    /// Whether this original member occupies its entire native source domain.
    ///
    /// Finite openings and restrictions do not change that original obligation.
    /// No native boundary plus selected native face zero distinguishes Full from
    /// Empty without scanning every cell or relying on stored-ring emptiness.
    pub(in crate::geometry) fn native_full(&self, polygon: usize) -> bool {
        let row = if self.membership.polygons.0.is_some() {
            polygon
        } else {
            self.membership.catalog.polygon_row(polygon)
        };
        let arena = self.membership.arena();
        arena.boundary_spans(row).is_empty() && arena.face(row, 0)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "derived faces index their admitted ancestry column"
    )]
    fn native_face(&self, face: u32) -> Option<u32> {
        match &self.ancestry {
            FaceAncestry::Native => Some(face),
            FaceAncestry::Derived(parents) => parents[face as usize],
        }
    }

    fn face_count(&self) -> usize {
        match &self.ancestry {
            FaceAncestry::Native => self.membership.arena().faces.len(),
            FaceAncestry::Derived(parents) => parents.len(),
        }
    }

    /// Transfer membership through this view's actual source face ancestry.
    pub(in crate::geometry) fn project(
        self,
        parents: impl Into<Cow<'source, [Option<u32>]>>,
    ) -> Self {
        let parents = parents.into();
        let ancestry = if matches!(&self.ancestry, FaceAncestry::Native) {
            FaceAncestry::Derived(parents)
        } else {
            FaceAncestry::Derived(Cow::Owned(
                parents
                    .iter()
                    .map(|parent| parent.and_then(|face| self.native_face(face)))
                    .collect(),
            ))
        };
        Self {
            membership: self.membership,
            ancestry,
        }
    }

    /// Assemble finite bank pieces over their shared original membership arena.
    ///
    /// Offsets are the existing bank owner's face offsets; each piece exterior
    /// remains outside its finite source restriction.
    pub(in crate::geometry) fn assemble(
        self,
        face_count: usize,
        pieces: impl IntoIterator<Item = (usize, Self)>,
    ) -> Self {
        let mut parents = vec![None; face_count];
        for (offset, piece) in pieces {
            debug_assert!(std::ptr::eq(
                self.membership.arena(),
                piece.membership.arena()
            ));
            debug_assert!(piece.native_face(0).is_none());
            let count = piece.face_count();
            if count <= 1 {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "bank offsets reserve the entire span of each piece's faces, except exterior zero"
            )]
            let targets = &mut parents[offset.wrapping_add(1)..offset.wrapping_add(count)];
            for (face, target) in (1..count).zip(targets) {
                *target = piece.native_face(u32::try_from(face).expect("admitted bank face"));
            }
        }
        Self {
            membership: self.membership,
            ancestry: FaceAncestry::Derived(Cow::Owned(parents)),
        }
    }

    /// Derive every original-member areal layout on these same source cells.
    pub(in crate::geometry) fn layouts(&self, topology: &impl CellTopology) -> Vec<SelectedLayout> {
        debug_assert_eq!(self.face_count(), topology.face_count());
        match &self.ancestry {
            FaceAncestry::Native => self.membership.polygons.areal_layouts(
                topology,
                self.membership.rows,
                self.membership
                    .catalog
                    .polygons
                    .iter()
                    .map(|polygon| polygon.row),
            ),
            FaceAncestry::Derived(parents) => {
                self.membership.areal_layouts_from_faces(topology, parents)
            },
        }
    }
}

/// Sparse member roots fed by native ring and closed-residual composition.
pub(in crate::geometry) struct PolygonSupportBuilder {
    sets: RowSetBuilder,
    root: RowSet,
    faces: Vec<RowSet>,
    residual: Vec<RowSet>,
    loose: Vec<RowSet>,
}

impl PolygonSupportBuilder {
    /// Start from the native producer's already-composed initial winding state.
    pub(in crate::geometry) fn new(
        topology: &impl CellTopology,
        polygons: usize,
        occupied: impl Fn(usize) -> bool,
    ) -> Result<Self> {
        let mut sets = RowSetBuilder::new(polygons)?;
        let root = sets.initial_rows(occupied);
        Ok(Self {
            sets,
            root,
            faces: vec![RowSet::EMPTY; topology.face_count()],
            residual: vec![RowSet::EMPTY; topology.span_count()],
            loose: vec![RowSet::EMPTY; topology.node_count()],
        })
    }

    /// Record one Euler-order face after the native producer updates its members.
    pub(in crate::geometry) fn face(
        &mut self,
        face: u32,
        changed: &[usize],
        occupied: impl Fn(usize) -> bool,
    ) {
        self.root = self.sets.set_rows(self.root, changed, occupied);
        #[expect(
            clippy::indexing_slicing,
            reason = "the Euler traversal names a face of the polygon arena's owning topology"
        )]
        let slot = &mut self.faces[face as usize];
        *slot = self.root;
    }

    /// Retain a collapsed shell's residual outside its OWN holes and area.
    pub(in crate::geometry) fn residual_span(&mut self, polygon: usize, span: usize) {
        include_cell_row(&mut self.sets, &mut self.residual, span, polygon);
    }

    /// Retain a collapsed shell site outside that original member's own holes.
    pub(in crate::geometry) fn residual_node(&mut self, polygon: usize, node: u32) {
        include_cell_row(&mut self.sets, &mut self.loose, node as usize, polygon);
    }

    /// Close member support with the existing graph owner, without line staging.
    pub(in crate::geometry) fn finish(self, topology: &impl CellTopology) -> RowSupport {
        RowSupport::from_parts(
            topology,
            self.sets,
            self.faces,
            std::iter::repeat_n(RowSet::EMPTY, topology.span_count()),
            self.residual,
            self.loose,
            std::iter::empty(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::graph::selected_layout;
    use crate::geometry::overlay::{ExactSourceInventory, FrozenPlanarComplex};
    use crate::geometry::topology::{SelectedChartComplex, SelectedSphericalComplex};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{ExpansionBudget, Polygon, Shape};

    fn composed_source(surface: bool) -> Shape {
        let source = crate::io::parse_wkt(concat!(
            "GEOMETRYCOLLECTION(",
            "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 8,8 8,8 2,2 2)),",
            "POLYGON((3 3,4 3,4 4,3 4,3 3)),",
            "POLYGON((20 0,22 0,24 0,20 0)),",
            "POLYGON((30 0,34 0,34 4,30 4,30 0),(30 0,30 4,34 4,34 0,30 0)),",
            "POINT(50 0),LINESTRING(60 0,62 0))"
        ))
        .unwrap();
        if !surface {
            return source;
        }
        let Shape::GeometryCollection(parts) = source else {
            unreachable!()
        };
        Shape::geometry_collection(
            parts
                .iter()
                .map(|shape| match shape {
                    Shape::Polygon(polygon) => Shape::Polygon(Polygon::surface(
                        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
                        polygon
                            .holes()
                            .cloned()
                            .map(|ring| SurfaceRing::new(ring, SurfaceSide::Left))
                            .collect(),
                    )),
                    other @ (Shape::Point(_)
                    | Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => other.clone(),
                    Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
                })
                .collect(),
        )
        .unwrap()
    }

    fn assert_composed_members(selections: &[CellSelection; 4], layouts: &[SelectedLayout]) {
        let [annulus, island, collapsed, cancelled] = selections;
        assert!(annulus.faces.iter().any(|&selected| selected));
        assert!(island.faces.iter().any(|&selected| selected));
        assert!(
            annulus
                .faces
                .iter()
                .zip(&island.faces)
                .all(|(&a, &b)| !(a && b)),
            "the island occupies its own area inside the other original's hole"
        );
        assert!(collapsed.faces.iter().all(|&selected| !selected));
        assert!(
            collapsed.spans.iter().any(|&selected| selected),
            "a collapsed original retains its own closed residual"
        );
        assert!(
            cancelled
                .faces
                .iter()
                .chain(&cancelled.spans)
                .chain(&cancelled.nodes)
                .all(|&selected| !selected),
            "equal shell and hole cancel only this original"
        );
        assert_eq!(layouts.len(), 4);
        assert!(
            layouts[..2]
                .iter()
                .all(|layout| matches!(layout.areal, ArealLayout::Boundaries(_)))
        );
        assert!(
            layouts[2..]
                .iter()
                .all(|layout| matches!(layout.areal, ArealLayout::Empty))
        );
        assert!(
            layouts
                .iter()
                .all(|layout| layout.lines.is_empty() && layout.points.is_empty()),
            "areal layouts do not import collapsed or independent primitive support"
        );
    }

    fn assert_polygon_union(
        membership: PolygonMembership<'_>,
        topology: &impl CellTopology,
        feature: &CellSelection,
    ) {
        let polygons = membership.union_selection();
        assert_eq!(polygons.faces, feature.faces);
        assert!(
            feature
                .spans
                .iter()
                .zip(&polygons.spans)
                .any(|(&feature, &polygon)| feature && !polygon),
            "the independent line is not polygon support"
        );
        assert!(
            feature
                .nodes
                .iter()
                .zip(&polygons.nodes)
                .any(|(&feature, &polygon)| feature && !polygon),
            "independent primitive sites are not polygon support"
        );
        let layout = selected_layout(topology, &polygons);
        assert!(matches!(layout.areal, ArealLayout::Boundaries(_)));
        assert_eq!(layout.lines.len(), 1, "the collapsed shell survives");
        assert!(
            layout.points.is_empty(),
            "the independent point is excluded"
        );
    }

    #[test]
    fn frozen_cartesian_members_keep_holes_residuals_and_feature_arity() {
        let inventory = ExactSourceInventory::from_shapes(&[composed_source(false)]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "original members");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        assert_eq!(source.sources().row_count, 1);
        assert!(
            source
                .sources()
                .polygons
                .iter()
                .all(|polygon| polygon.row == 0)
        );
        assert_composed_members(
            &std::array::from_fn(|polygon| source.conversion_polygon_selection(polygon)),
            &source.conversion_polygon_areal_layouts(),
        );
        assert_polygon_union(
            source.conversion_polygon_support(),
            &source,
            &source.conversion_selection(),
        );
    }

    #[test]
    fn chart_members_keep_holes_residuals_and_feature_arity() {
        let source =
            SelectedChartComplex::build_original(&composed_source(false), GeographicFrame::crs84())
                .unwrap();
        assert_eq!(source.conversion_sources().row_count, 1);
        assert_composed_members(
            &std::array::from_fn(|polygon| source.conversion_polygon_selection(polygon).unwrap()),
            &source.conversion_polygon_areal_layouts().unwrap(),
        );
        assert_polygon_union(
            source.conversion_polygon_support().unwrap(),
            &source,
            &source.conversion_scope_support(None).unwrap().selection(),
        );
    }

    #[test]
    fn polygon_union_filters_aliased_feature_rows_without_reindexing() {
        let shapes = [
            "POINT EMPTY",
            "LINESTRING(60 0,62 0)",
            "POLYGON((0 0,4 0,4 4,0 4,0 0))",
            "POLYGON((20 0,22 0,24 0,20 0))",
            "POINT(50 0)",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let inventory = ExactSourceInventory::from_shapes(&shapes).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "polygon union");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        let membership = source.conversion_polygon_support();
        assert!(
            membership.polygons.0.is_none(),
            "exercise feature-row aliases"
        );
        assert_eq!(source.sources().polygons[0].row, 2);
        assert_eq!(source.sources().polygons[1].row, 3);
        assert_polygon_union(membership, &source, &source.conversion_selection());
    }

    #[test]
    fn polygon_union_without_original_polygons_excludes_all_primitive_rows() {
        let shapes = ["POINT EMPTY", "LINESTRING(20 0,22 0)", "POINT(30 0)"]
            .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let inventory = ExactSourceInventory::from_shapes(&shapes).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "empty polygon union");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        let union = source.conversion_polygon_support().union_selection();
        assert!(
            union
                .faces
                .iter()
                .chain(&union.spans)
                .chain(&union.nodes)
                .all(|&selected| !selected)
        );
        assert!(
            source
                .conversion_selection()
                .nodes
                .iter()
                .any(|&selected| selected)
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn spherical_members_keep_holes_residuals_and_feature_arity() {
        let source = SelectedSphericalComplex::build_original(
            &composed_source(true),
            GeographicFrame::crs84(),
        )
        .unwrap();
        assert_eq!(source.sources().row_count, 1);
        assert_composed_members(
            &std::array::from_fn(|polygon| source.conversion_polygon_selection(polygon).unwrap()),
            &source.conversion_polygon_areal_layouts().unwrap(),
        );
        assert_polygon_union(
            source.conversion_polygon_support().unwrap(),
            &source,
            &source.selected_cells(),
        );
    }

    #[test]
    fn one_polygon_does_not_borrow_independent_point_or_line_support() {
        for extra in ["POINT(20 0)", "LINESTRING(20 0,22 0)"] {
            let shape = crate::io::parse_wkt(&format!(
                "GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),{extra})"
            ))
            .unwrap();
            let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
            let mut budget = ExpansionBudget::new("to_space", "independent primitive");
            let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
            let polygon = source.conversion_polygon_selection(0);
            let feature = source.conversion_selection();
            assert!(polygon.faces.iter().any(|&selected| selected));
            assert!(
                feature
                    .nodes
                    .iter()
                    .zip(&polygon.nodes)
                    .any(|(&feature, &polygon)| feature && !polygon),
                "{extra} belongs to the feature, not its polygon"
            );
        }
    }

    #[test]
    fn feature_alias_keeps_empty_slots_before_the_original_polygon() {
        let shapes = [
            crate::io::parse_wkt("POINT EMPTY").unwrap(),
            crate::io::parse_wkt("POLYGON((0 0,4 0,4 4,0 4,0 0))").unwrap(),
        ];
        let inventory = ExactSourceInventory::from_shapes(&shapes).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "empty feature slot");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        assert_eq!(source.sources().row_count, 2);
        assert_eq!(source.sources().polygons[0].row, 1);
        assert!(
            source
                .conversion_polygon_selection(0)
                .faces
                .into_iter()
                .any(|selected| selected)
        );
        assert!(matches!(
            source.conversion_polygon_areal_layouts()[0].areal,
            ArealLayout::Boundaries(_)
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn spherical_full_member_does_not_make_its_finite_sibling_full() {
        let Shape::GeometryCollection(parts) = composed_source(true) else {
            unreachable!()
        };
        let shape =
            Shape::geometry_collection(vec![Shape::Polygon(Polygon::full()), parts[0].clone()])
                .unwrap();
        let source =
            SelectedSphericalComplex::build_original(&shape, GeographicFrame::crs84()).unwrap();
        assert!(
            source
                .conversion_polygon_selection(0)
                .unwrap()
                .faces
                .into_iter()
                .all(|selected| selected)
        );
        let finite = source.conversion_polygon_selection(1).unwrap();
        assert!(finite.faces.iter().any(|&selected| selected));
        assert!(finite.faces.iter().any(|&selected| !selected));
        let layouts = source.conversion_polygon_areal_layouts().unwrap();
        assert!(matches!(layouts[0].areal, ArealLayout::Full));
        assert!(matches!(layouts[1].areal, ArealLayout::Boundaries(_)));
        let union = source
            .conversion_polygon_support()
            .unwrap()
            .union_selection();
        assert!(
            union
                .faces
                .iter()
                .chain(&union.spans)
                .chain(&union.nodes)
                .all(|&selected| selected)
        );
        let faces = source.conversion_polygon_support().unwrap().faces();
        assert!(faces.native_full(0));
        assert!(!faces.native_full(1));
    }

    #[test]
    fn chart_full_member_does_not_make_its_finite_sibling_full() {
        let Shape::GeometryCollection(parts) = composed_source(false) else {
            unreachable!()
        };
        let shape =
            Shape::geometry_collection(vec![Shape::Polygon(Polygon::full()), parts[0].clone()])
                .unwrap();
        let source =
            SelectedChartComplex::build_original(&shape, GeographicFrame::crs84()).unwrap();
        assert!(
            source
                .conversion_polygon_selection(0)
                .unwrap()
                .faces
                .into_iter()
                .all(|selected| selected)
        );
        let finite = source.conversion_polygon_selection(1).unwrap();
        assert!(finite.faces.iter().any(|&selected| selected));
        assert!(finite.faces.iter().any(|&selected| !selected));
        let layouts = source.conversion_polygon_areal_layouts().unwrap();
        assert!(matches!(layouts[0].areal, ArealLayout::Full));
        assert!(matches!(layouts[1].areal, ArealLayout::Boundaries(_)));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_row_builder_keeps_union_without_requesting_member_projection() {
        let Shape::GeometryCollection(parts) = composed_source(true) else {
            unreachable!()
        };
        let source = SelectedSphericalComplex::build_rows(
            &[parts[0].clone(), Shape::Polygon(Polygon::full())],
            GeographicFrame::crs84(),
        )
        .unwrap();
        assert_eq!(source.sources().row_count, 2);
        assert!(matches!(source.selected_layout().areal, ArealLayout::Full));
        assert!(source.conversion_scope_support(None).is_some());
        assert!(source.conversion_polygon_selection(0).is_none());
        assert!(source.conversion_polygon_areal_layouts().is_none());
    }
}
