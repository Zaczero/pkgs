use super::*;
use crate::geometry::ordinates::{OriginalValueId, OriginalValueSite};
use crate::geometry::sources;
use crate::geometry::storage::areal::PolygonRegionRow;

impl ExactSourceInventory {
    /// Stage each operand as a set, visiting repeated shared collection owners once.
    pub(in crate::geometry) fn from_shapes<S: Borrow<Shape>>(shapes: &[S]) -> Result<Self> {
        Self::from_rows(
            shapes
                .iter()
                .map(|shape| storage::ShapeRow::Shape(shape.borrow())),
        )
    }

    pub(in crate::geometry) fn from_rows<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
    ) -> Result<Self> {
        Self::from_staged(StagedExactSources::from_rows(rows, false)?)
    }

    /// Stage union support without retaining Z/M records or occurrence weights.
    pub(in crate::geometry) fn from_shapes_xy<S: Borrow<Shape>>(shapes: &[S]) -> Result<Self> {
        Self::from_rows_xy(
            shapes
                .iter()
                .map(|shape| storage::ShapeRow::Shape(shape.borrow())),
        )
    }

    /// Stage row support for consumers that observe only XY.
    pub(in crate::geometry) fn from_rows_xy<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
    ) -> Result<Self> {
        Self::from_staged(StagedExactSources::from_rows(rows, true)?)
    }

    /// Preserve every source occurrence for consumers whose result observes
    /// multiplicity, such as DE-9IM line-boundary facts and polygonize diagnostics.
    pub(in crate::geometry) fn from_shapes_with_occurrences<S: Borrow<Shape>>(
        shapes: &[S],
    ) -> Result<Self> {
        Self::from_rows_with_occurrences(
            shapes
                .iter()
                .map(|shape| storage::ShapeRow::Shape(shape.borrow())),
        )
    }

    pub(in crate::geometry) fn from_rows_with_occurrences<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
    ) -> Result<Self> {
        Self::stage_rows(rows)
    }

    pub(super) fn stage_rows<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
    ) -> Result<Self> {
        Self::from_staged(StagedExactSources::from_rows_with_occurrences(rows, false)?)
    }

    /// Build only the sources that can select occupied two-dimensional faces.
    ///
    /// Point and line sources can subdivide an areal boundary, but cannot alter
    /// its selected faces. Their extra boundary crosses telescope exactly
    /// across the homogeneous subdivisions, so they do not belong in this
    /// area-only partition.
    pub(super) fn from_occupied_area_shape(shape: &Shape) -> Result<(Option<Self>, Vec<&Shape>)> {
        let mut staged = StagedExactSources::with_xy_only(1, true);
        let mut curves = Vec::new();
        let mut owners = SharedShapeOwners::for_collections();
        staged.append_occupied_area_shape(shape, &mut owners, &mut curves)?;
        if curves.len() > 1 {
            let mut seen = crate::collections::HashSet::with_hasher(
                crate::collections::collection_hash_state()?.clone(),
            );
            curves.retain(|parcel| seen.insert(*parcel));
        }
        let straight = if staged.polygon_operands.is_empty() {
            None
        } else {
            Some(Self::from_staged(staged)?)
        };
        Ok((straight, curves))
    }

    /// Stage polygonal inputs as one operand for their union, or `None` when
    /// an input is not polygonal. Union selects a cell any operand occupies,
    /// and a polygonal operand is the union of its polygons, so the selection
    /// is unchanged while each per-operand cell fact keeps one entry instead
    /// of one per input. Line inputs keep their own operands: line boundary
    /// counts are per operand.
    pub(in crate::geometry) fn from_polygonal_union(shapes: &[&Shape]) -> Result<Option<Self>> {
        if !shapes
            .iter()
            .all(|shape| matches!(shape, Shape::Polygon(_) | Shape::MultiPolygon(_)))
        {
            return Ok(None);
        }
        let mut staged = StagedExactSources::new(1);
        let mut owners = SharedShapeOwners::for_collections();
        for shape in shapes {
            staged.append_shape(shape, 0, &mut owners)?;
        }
        Self::from_staged(staged).map(Some)
    }

    pub(super) fn from_staged(staged: StagedExactSources) -> Result<Self> {
        let (unique, provenance) =
            dedup_undirected_segments_sourced(staged.segments.iter().copied())?;
        Ok(Self {
            source_segments: staged.segments,
            unique,
            provenance,
            source_operands: staged.source_operands,
            source_rings: staged.source_rings,
            ring_kinds: staged.ring_kinds,
            ring_polygons: staged.ring_polygons,
            ring_holes: staged.ring_holes,
            polygon_operands: staged.polygon_operands,
            polygon_ring_ranges: staged.polygon_ring_ranges,
            source_catalog: staged.source_catalog,
            source_metric_states: staged.source_metric_states,
            isolated_sources: staged.isolated_sources,
            polygon_rings: staged.polygon_rings,
            isolated: staged.isolated,
            isolated_operands: staged.isolated_operands,
            line_boundaries: staged.line_boundaries,
        })
    }

    pub(super) fn isolated_point_occurrences<'a>(
        &'a self,
        partition: &'a ExactPartition<'_>,
    ) -> impl Iterator<Item = (NodeId, Point, u32)> + 'a {
        debug_assert_eq!(self.isolated.len(), self.isolated_operands.len());
        debug_assert_eq!(self.isolated.len(), self.isolated_sources.len());
        debug_assert_eq!(self.isolated.len(), partition.point_nodes.len());
        partition
            .point_nodes
            .iter()
            .copied()
            .zip(self.isolated_sources.iter().copied())
            .zip(self.isolated_operands.iter().copied())
            .map(|((node, source), operand)| {
                let point = self
                    .source_catalog
                    .original_vertex_point(OriginalValueId {
                        record: source.record,
                        site: OriginalValueSite::Vertex(source.vertex),
                    })
                    .expect("isolated source record belongs to the catalog");
                (node, point, operand)
            })
    }

    pub(in crate::geometry) fn from_polygon_operands<P: AsRef<Polygon>, Q: AsRef<Polygon>>(
        left: &[P],
        right: &[Q],
    ) -> Result<Self> {
        let mut staged = StagedExactSources::new(2);
        for polygon in left {
            staged.append_polygon(polygon.as_ref(), 0, &ExactDyadic::one())?;
        }
        for polygon in right {
            staged.append_polygon(polygon.as_ref(), 1, &ExactDyadic::one())?;
        }
        Self::from_staged(staged)
    }

    fn polygon_rectangle_sources<P: AsRef<Polygon>>(
        polygons: &[P],
        rectangle: &Polygon,
        rectangle_first: bool,
    ) -> Result<StagedExactSources> {
        let mut staged = StagedExactSources::new(2);
        if rectangle_first {
            staged.append_polygon(rectangle, 1, &ExactDyadic::one())?;
        }
        for polygon in polygons {
            staged.append_polygon(polygon.as_ref(), 0, &ExactDyadic::one())?;
        }
        if !rectangle_first {
            staged.append_polygon(rectangle, 1, &ExactDyadic::one())?;
        }
        Ok(staged)
    }

    /// Preserve the complete original source inventory and its record order.
    pub(super) fn from_polygon_rectangle<P: AsRef<Polygon>>(
        polygons: &[P],
        rectangle: &Polygon,
        rectangle_first: bool,
    ) -> Result<Self> {
        Self::from_staged(Self::polygon_rectangle_sources(
            polygons,
            rectangle,
            rectangle_first,
        )?)
    }

    pub(super) fn from_polygon_rect_clip<P: AsRef<Polygon>>(
        polygons: &[P],
        rectangle: &Polygon,
        bounds: Bounds,
        rectangle_first: bool,
    ) -> Result<Option<(Self, Vec<SegmentClipInterval>)>> {
        let staged = Self::polygon_rectangle_sources(polygons, rectangle, rectangle_first)?;
        let mut active_segments = Vec::new();
        let mut active_sources = Vec::new();
        for (source, (&segment, &operand)) in staged
            .segments
            .iter()
            .zip(&staged.source_operands)
            .enumerate()
        {
            if operand == 0 {
                let interior = |point: XY| {
                    point.x > bounds.minx()
                        && point.x < bounds.maxx()
                        && point.y > bounds.miny()
                        && point.y < bounds.maxy()
                };
                let contact = if interior(segment.start) || interior(segment.end) {
                    RectContact::Open
                } else {
                    segment_vs_rect(segment, bounds)
                };
                if contact == RectContact::Closed {
                    // Contact-only cells use the full partition's point/edge owner.
                    return Ok(None);
                }
                if contact == RectContact::None {
                    continue;
                }
            }
            let source = u32::try_from(source).map_err(|_| ResourceError::SizeOverflow)?;
            active_segments.push(segment);
            active_sources.push(source);
        }
        let (unique, local_provenance) =
            dedup_undirected_segments_sourced(active_segments.iter().copied())?;
        let provenance = local_provenance.try_remap_sources(|active| {
            active_sources.get(active as usize).copied().ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "rectangle-local provenance lost its full source ordinal".into(),
                )
                .into()
            })
        })?;

        let mut intervals = Vec::with_capacity(unique.len());
        for &segment in &unique {
            intervals.push(clip_segment_rect_interval(segment, bounds)?.ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "a rectangle-contact segment has no closed clip interval".into(),
                )
            })?);
        }

        Ok(Some((
            Self {
                source_segments: staged.segments,
                unique,
                provenance,
                source_operands: staged.source_operands,
                source_rings: staged.source_rings,
                ring_kinds: staged.ring_kinds,
                ring_polygons: staged.ring_polygons,
                ring_holes: staged.ring_holes,
                polygon_operands: staged.polygon_operands,
                polygon_ring_ranges: staged.polygon_ring_ranges,
                source_catalog: staged.source_catalog,
                source_metric_states: staged.source_metric_states,
                isolated_sources: staged.isolated_sources,
                polygon_rings: staged.polygon_rings,
                isolated: staged.isolated,
                isolated_operands: staged.isolated_operands,
                line_boundaries: staged.line_boundaries,
            },
            intervals,
        )))
    }

    pub(in crate::geometry) fn from_segments(segments: &[Segment]) -> Result<Self> {
        let mut staged = StagedExactSources::new(1);
        staged.reserve_segments(segments.len());
        for &segment in segments {
            staged.push_segment(segment, 0, None);
        }
        Self::from_staged(staged)
    }

    #[cfg(test)]
    pub(in crate::geometry) fn from_raw_loops(loops: &[(Vec<f64>, Vec<f64>)]) -> Result<Self> {
        let mut staged = StagedExactSources::new(1);
        for (xs, ys) in loops {
            let ring_id =
                u32::try_from(staged.ring_kinds.len()).map_err(|_| ResourceError::SizeOverflow)?;
            // Raw winding callers pass open coordinate columns for a cyclic
            // loop; the final-to-first edge is part of that source contract.
            // This ingress is not the open-line inventory used by overlay.
            let closed = xs.len() >= 3;
            let coordinate_pairs = || xs.iter().copied().zip(ys.iter().copied());
            let mut endpoints = coordinate_pairs();
            let first = endpoints.next().map(|(x, y)| XY::new(x, y));
            let last = endpoints.next_back().map(|(x, y)| XY::new(x, y));
            let repeated_closure = closed
                && first
                    .zip(last)
                    .is_some_and(|(first, last)| same_point(first, last));
            let count = xs.len().saturating_sub(usize::from(repeated_closure));
            staged.ring_kinds.push(RingKind::Winding);
            staged.reserve_segments(count);
            let points = || coordinate_pairs().take(count).map(|(x, y)| XY::new(x, y));
            if let Some(first) = points().next() {
                for (start, end) in points().zip(points().skip(1).chain(std::iter::once(first))) {
                    staged.push_segment(Segment { start, end }, 0, closed.then_some(ring_id));
                }
            }
        }
        Self::from_staged(staged)
    }

    /// The original segment at an occurrence issued by this inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "original occurrences use the issuing inventory's segment order"
    )]
    pub(super) fn source_segment_at(&self, occurrence: usize) -> &Segment {
        &self.source_segments[occurrence]
    }

    /// Original ring of this occurrence, absent for linework.
    #[expect(
        clippy::indexing_slicing,
        reason = "each original segment has one aligned ring entry"
    )]
    pub(super) fn source_ring_at(&self, occurrence: usize) -> Option<u32> {
        self.source_rings[occurrence]
    }

    /// Original exterior and interior rings belonging to this polygon member.
    #[expect(
        clippy::indexing_slicing,
        reason = "polygon member IDs are issued by this inventory"
    )]
    pub(super) fn polygon_rings_at(&self, polygon: usize) -> &Range<usize> {
        &self.polygon_ring_ranges[polygon]
    }

    /// Operand hosting this original polygon member.
    #[expect(
        clippy::indexing_slicing,
        reason = "polygon member IDs are issued by this inventory"
    )]
    pub(super) fn polygon_operand_at(&self, polygon: usize) -> u32 {
        self.polygon_operands[polygon]
    }

    pub(in crate::geometry) fn source_segments(&self) -> &[Segment] {
        &self.source_segments
    }

    pub(in crate::geometry) fn source_operands(&self) -> &[u32] {
        &self.source_operands
    }
}

impl StagedExactSources {
    pub(super) fn new(operand_count: usize) -> Self {
        Self::with_xy_only(operand_count, false)
    }

    pub(super) fn with_xy_only(operand_count: usize, xy_only: bool) -> Self {
        let mut polygon_rings = Vec::with_capacity(operand_count);
        polygon_rings.resize_with(operand_count, Vec::new);
        Self {
            segments: Vec::new(),
            source_catalog: sources::SourceCatalog::empty(
                crate::geometry::TopologyDomain::Cartesian,
                operand_count,
            ),
            source_metric_states: None,
            isolated_sources: Vec::new(),
            xy_only,
            source_operands: Vec::new(),
            source_rings: Vec::new(),
            ring_kinds: Vec::new(),
            ring_polygons: Vec::new(),
            ring_holes: Vec::new(),
            polygon_operands: Vec::new(),
            polygon_ring_ranges: Vec::new(),
            polygon_rings,
            isolated: Vec::new(),
            isolated_operands: Vec::new(),
            line_boundaries: Vec::new(),
            relation_components: None,
        }
    }

    pub(super) fn from_rows<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
        xy_only: bool,
    ) -> Result<Self> {
        Self::stage_rows(
            rows,
            xy_only,
            |_| {},
            |staged, row, operand| {
                let mut owners = SharedShapeOwners::for_collections();
                staged.append_row(row, operand, &mut owners)
            },
        )
    }

    /// Stage every source occurrence. XY-only consumers can skip retaining
    /// Z/M endpoint columns while keeping the same source walk and XY data.
    pub(in crate::geometry) fn from_rows_with_occurrences<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
        xy_only: bool,
    ) -> Result<Self> {
        Self::stage_rows(rows, xy_only, |_| {}, Self::append_occurrence_row)
    }

    /// Relation staging keeps each component boundary without partition
    /// deduplication, including closed lines with no endpoint occurrences.
    pub(in crate::geometry) fn from_rows_for_relation<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
    ) -> Result<Self> {
        Self::stage_rows(
            rows,
            true,
            |staged| staged.relation_components = Some(Box::default()),
            Self::append_occurrence_row,
        )
    }

    pub(super) fn append_occurrence_row(
        staged: &mut Self,
        row: storage::ShapeRow<'_>,
        operand: u32,
    ) -> Result<()> {
        match row {
            storage::ShapeRow::Shape(shape) => {
                staged.append_shape_with_occurrences(shape, operand, &ExactDyadic::one())
            },
            storage::ShapeRow::Handle(plan) => {
                staged.append_shape_with_occurrences(plan.shape(), operand, &ExactDyadic::one())
            },
            row @ (storage::ShapeRow::Point(_) | storage::ShapeRow::Packed(_)) => {
                staged.append_row(row, operand, &mut SharedShapeOwners::for_collections())
            },
        }
    }

    pub(super) fn stage_rows<'a>(
        rows: impl ExactSizeIterator<Item = storage::ShapeRow<'a>>,
        xy_only: bool,
        initialize: impl FnOnce(&mut Self),
        mut append: impl FnMut(&mut Self, storage::ShapeRow<'a>, u32) -> Result<()>,
    ) -> Result<Self> {
        let mut staged = Self::with_xy_only(rows.len(), xy_only);
        initialize(&mut staged);
        for (operand, row) in rows.enumerate() {
            let operand = u32::try_from(operand).map_err(|_| ResourceError::SizeOverflow)?;
            append(&mut staged, row, operand)?;
        }
        Ok(staged)
    }

    pub(in crate::geometry) fn segments(&self) -> &[Segment] {
        &self.segments
    }

    #[cfg(test)]
    pub(in crate::geometry) fn source_operands(&self) -> &[u32] {
        &self.source_operands
    }

    #[cfg(test)]
    pub(in crate::geometry) fn source_rings(&self) -> &[Option<u32>] {
        &self.source_rings
    }

    pub(in crate::geometry) fn ring_kinds(&self) -> &[RingKind] {
        &self.ring_kinds
    }

    #[cfg(test)]
    pub(in crate::geometry) fn ring_polygons(&self) -> &[u32] {
        &self.ring_polygons
    }

    #[cfg(test)]
    pub(in crate::geometry) fn ring_holes(&self) -> &[bool] {
        &self.ring_holes
    }

    #[cfg(test)]
    pub(in crate::geometry) fn polygon_operands(&self) -> &[u32] {
        &self.polygon_operands
    }

    #[cfg(test)]
    pub(in crate::geometry) fn polygon_ring_ranges(&self) -> &[Range<usize>] {
        &self.polygon_ring_ranges
    }

    #[cfg(test)]
    pub(in crate::geometry) fn polygon_rings(&self) -> &[Vec<Range<usize>>] {
        &self.polygon_rings
    }

    pub(in crate::geometry) fn isolated(&self) -> &[XY] {
        &self.isolated
    }

    #[cfg(test)]
    pub(in crate::geometry) fn isolated_operands(&self) -> &[u32] {
        &self.isolated_operands
    }

    #[cfg(test)]
    pub(in crate::geometry) fn line_boundaries(&self) -> &[(u32, PointKey)] {
        &self.line_boundaries
    }

    pub(in crate::geometry) fn relation_components(&self) -> Option<&[StagedSourceComponent]> {
        self.relation_components
            .as_deref()
            .map(|layout| layout.components.as_slice())
    }

    pub(in crate::geometry) fn relation_source_order(&self) -> Option<&[StagedRelationItem]> {
        self.relation_components
            .as_deref()
            .map(|layout| layout.source_order.as_slice())
    }

    pub(super) fn append_row(
        &mut self,
        row: storage::ShapeRow<'_>,
        operand: u32,
        owners: &mut SharedShapeOwners,
    ) -> Result<()> {
        use crate::geometry::storage::{PackedRow, ShapeRow};
        match row {
            ShapeRow::Handle(plan) => self.append_shape(plan.shape(), operand, owners),
            ShapeRow::Shape(shape) => self.append_shape(shape, operand, owners),
            ShapeRow::Point(point) => {
                self.append_isolated_point(point, operand, &ExactDyadic::one());
                Ok(())
            },
            ShapeRow::Packed(PackedRow::Points {
                coords, physical, ..
            }) => {
                self.append_isolated_point(coords.point_at(physical), operand, &ExactDyadic::one());
                Ok(())
            },
            ShapeRow::Packed(row @ PackedRow::Lines { coords, .. }) => {
                let coords = coords.view(crate::geometry::CoordWindow::from_range(
                    row.vertex_window().expect("line row has a vertex window"),
                    coords.len(),
                ));
                self.append_line_coords(&coords, operand, &ExactDyadic::one())
            },
            ShapeRow::Packed(row @ PackedRow::Polygons { coords, region, .. }) => {
                let rings = row.polygon_rings().expect("polygon row has a ring window");
                if rings.is_empty() {
                    if matches!(region, PolygonRegionRow::Full) {
                        self.append_polygon_rings(
                            std::iter::empty(),
                            operand,
                            &ExactDyadic::one(),
                        )?;
                    }
                    return Ok(());
                }
                self.append_polygon_rings(
                    rings.map(|ring| {
                        coords.view(crate::geometry::CoordWindow::from_range(
                            row.polygon_ring_window(ring)
                                .expect("admitted polygon ring"),
                            coords.len(),
                        ))
                    }),
                    operand,
                    &ExactDyadic::one(),
                )
            },
        }
    }

    pub(super) fn append_shape(
        &mut self,
        shape: &Shape,
        operand: u32,
        owners: &mut SharedShapeOwners,
    ) -> Result<()> {
        if !self.xy_only && matches!(shape, Shape::GeometryCollection(_)) && shape.axes().has_z() {
            return crate::geometry::for_each_weighted_leaf(shape, |leaf, weight| {
                self.append_shape_with_occurrences(leaf, operand, weight)
            });
        }
        self.append_set_shape(shape, operand, owners)
    }

    fn append_set_shape(
        &mut self,
        shape: &Shape,
        operand: u32,
        owners: &mut SharedShapeOwners,
    ) -> Result<()> {
        if let Shape::GeometryCollection(collection) = shape {
            if owners.first_collection(collection.as_slice(), collection.members_are_shared()) {
                for member in collection {
                    self.append_set_shape(member, operand, owners)?;
                }
            }
            return Ok(());
        }
        self.append_shape_with_occurrences(shape, operand, &ExactDyadic::one())
    }

    pub(super) fn append_shape_with_occurrences(
        &mut self,
        shape: &Shape,
        operand: u32,
        weight: &ExactDyadic,
    ) -> Result<()> {
        if let Shape::MultiPoint(points) = shape {
            for point in points {
                self.append_isolated_point(point, operand, weight);
            }
            return Ok(());
        }
        shape.try_for_each_component(&mut |component| {
            self.append_component(component, operand, weight)
        })
    }

    pub(super) fn append_component(
        &mut self,
        component: crate::geometry::Component<'_>,
        operand: u32,
        weight: &ExactDyadic,
    ) -> Result<()> {
        match component {
            crate::geometry::Component::Point(point) => {
                self.append_isolated_point(point, operand, weight);
                Ok(())
            },
            crate::geometry::Component::LineString(line) => {
                self.append_line_coords(line.as_coords(), operand, weight)
            },
            crate::geometry::Component::Polygon(polygon) => {
                self.append_polygon(polygon, operand, weight)
            },
        }
    }

    fn append_occupied_area_shape<'a>(
        &mut self,
        shape: &'a Shape,
        owners: &mut SharedShapeOwners,
        curves: &mut Vec<&'a Shape>,
    ) -> Result<()> {
        use crate::geometry::{ExtendedShape, circular_arc};
        match shape {
            Shape::Point(..)
            | Shape::MultiPoint(..)
            | Shape::LineString(..)
            | Shape::MultiLineString(..)
            | Shape::Empty(..) => {},
            Shape::Polygon(polygon) => self.append_polygon(polygon, 0, &ExactDyadic::one())?,
            Shape::MultiPolygon(polygons) => {
                for polygon in polygons {
                    self.append_polygon(polygon, 0, &ExactDyadic::one())?;
                }
            },
            Shape::GeometryCollection(collection) => {
                if owners.first_collection(collection.as_slice(), collection.members_are_shared()) {
                    for member in collection {
                        self.append_occupied_area_shape(member, owners, curves)?;
                    }
                }
            },
            Shape::Extended(extended) => match extended.as_ref() {
                ExtendedShape::CircularString(_)
                | ExtendedShape::CompoundCurve(_)
                | ExtendedShape::MultiCurve(_) => {},
                ExtendedShape::Triangle(coords) => self.append_polygon_rings(
                    std::iter::once(coords.clone()),
                    0,
                    &ExactDyadic::one(),
                )?,
                ExtendedShape::CurvePolygon(rings) => {
                    if shape.circular_arc_kind().is_some() {
                        curves.push(shape);
                    } else {
                        let rings = rings
                            .as_slice()
                            .iter()
                            .map(circular_arc::straight_ring_columns)
                            .collect::<Result<Vec<_>>>()?;
                        self.append_polygon_rings(rings.into_iter(), 0, &ExactDyadic::one())?;
                    }
                },
                ExtendedShape::MultiSurface(members)
                | ExtendedShape::PolyhedralSurface(members)
                | ExtendedShape::Tin(members) => {
                    for member in members.as_slice() {
                        self.append_occupied_area_shape(member, owners, curves)?;
                    }
                },
            },
        }
        Ok(())
    }

    /// One point with no segment to carry it; the catalog owns its coordinates.
    pub(super) fn append_isolated_point(
        &mut self,
        point: Point,
        operand: u32,
        weight: &ExactDyadic,
    ) {
        let record = self.source_catalog.append_point_record(
            point,
            operand as usize,
            (!self.xy_only && (point.z().is_some() || point.m().is_some())).then_some(weight),
        );
        let origin = OriginalSourceVertex { record, vertex: 0 };
        self.append_isolated_vertex(point, operand, origin);
    }

    fn append_isolated_vertex(&mut self, point: Point, operand: u32, origin: OriginalSourceVertex) {
        let index = self.isolated.len();
        self.isolated.push(point.xy());
        self.isolated_sources.push(origin);
        self.isolated_operands.push(operand);
        if let Some(components) = self.relation_components.as_deref_mut() {
            components
                .source_order
                .push(StagedRelationItem::Isolated(index));
        }
    }

    pub(super) fn append_line_coords(
        &mut self,
        line: &crate::geometry::CoordSeq,
        operand: u32,
        weight: &ExactDyadic,
    ) -> Result<()> {
        self.retain_source_ordinates(line);
        self.reserve_segments(line.coord_count().saturating_sub(1));
        let segment_start = self.segments.len();
        let attributed = !self.xy_only && (line.z_column().is_some() || line.m_column().is_some());
        let record = self.source_catalog.append_path(
            line,
            sources::SourcePathKind::Line {
                row: operand as usize,
                endpoint_odd: weight.is_odd_integer(),
            },
            attributed.then_some(weight),
        )?;
        let path = record;
        let mut first = None;
        let mut last = None;
        for [start, end] in line.segment_pairs() {
            let (start_xy, end_xy) = (start.xy(), end.xy());
            if !same_point(start_xy, end_xy) {
                first.get_or_insert(start_xy);
                last = Some(end_xy);
            }
            self.push_segment(
                Segment {
                    start: start_xy,
                    end: end_xy,
                },
                operand,
                None,
            );
        }
        if let Some(components) = self.relation_components.as_deref_mut() {
            let component = components.components.len();
            let has_nonzero_segment = first.is_some();
            components.components.push(StagedSourceComponent {
                operand,
                segments: segment_start..self.segments.len(),
                ring: None,
                ring_kind: None,
                has_nonzero_segment,
            });
            if has_nonzero_segment {
                components
                    .source_order
                    .push(StagedRelationItem::Component(component));
            }
        }
        if first.is_none() {
            self.isolated.reserve(line.coord_count());
            self.isolated_sources.reserve(line.coord_count());
            self.isolated_operands.reserve(line.coord_count());
            for (vertex, point) in line.iter_coords().enumerate() {
                self.append_isolated_vertex(point, operand, OriginalSourceVertex {
                    record: path,
                    vertex,
                });
            }
            return Ok(());
        }
        if let (Some(first), Some(last)) = (first, last)
            && !same_point(first, last)
        {
            self.line_boundaries.reserve(2);
            self.line_boundaries.push((operand, PointKey::new(first)));
            self.line_boundaries.push((operand, PointKey::new(last)));
        }
        Ok(())
    }

    pub(super) fn append_polygon(
        &mut self,
        polygon: &Polygon,
        operand: u32,
        weight: &ExactDyadic,
    ) -> Result<()> {
        self.append_polygon_rings(
            polygon.rings().map(|ring| ring.coords().clone()),
            operand,
            weight,
        )
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "operand IDs are admitted by the source inventory's operand count"
    )]
    pub(super) fn append_polygon_rings(
        &mut self,
        rings: impl ExactSizeIterator<Item = crate::geometry::CoordSeq>,
        operand: u32,
        weight: &ExactDyadic,
    ) -> Result<()> {
        let first_ring = self.ring_kinds.len();
        let polygon_id =
            u32::try_from(self.polygon_operands.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.polygon_operands.push(operand);
        let catalog_polygon = self.source_catalog.polygons.len();
        let catalog_path_start = self.source_catalog.paths.len();
        let mut axes = crate::geometry::CoordinateAxes::XY;
        for (ring_index, ring) in rings.enumerate() {
            axes = axes.union(ring.axes());
            let ring_id =
                u32::try_from(self.ring_kinds.len()).map_err(|_| ResourceError::SizeOverflow)?;
            let kind = if crate::geometry::ring_is_collinear(&ring) {
                RingKind::Collapsed
            } else {
                RingKind::Winding
            };
            let segment_start = self.segments.len();
            self.ring_polygons.push(polygon_id);
            self.ring_holes.push(ring_index > 0);
            self.ring_kinds.push(kind);
            let count = ring.coord_count().saturating_sub(1);
            self.retain_source_ordinates(&ring);
            let attributed =
                !self.xy_only && (ring.z_column().is_some() || ring.m_column().is_some());
            self.source_catalog.append_path(
                &ring,
                sources::SourcePathKind::Ring {
                    polygon: catalog_polygon,
                    hole: ring_index != 0,
                    interior: None,
                },
                attributed.then_some(weight),
            )?;
            let layout = OriginalSourcePathKind::Ring {
                first_source: segment_start,
                vertices: count,
            };
            self.reserve_segments(count);
            let first = ring.nth_coord(0);
            for (offset, [start, end]) in ring.segment_pairs().enumerate() {
                let [start, end] = layout.edge_points(
                    segment_start.wrapping_add(offset),
                    [start, end],
                    (offset.wrapping_add(1) == count).then_some(first),
                );
                let segment = Segment {
                    start: start.xy(),
                    end: end.xy(),
                };
                self.push_segment(segment, operand, Some(ring_id));
            }
            if let Some(components) = self.relation_components.as_deref_mut() {
                let component = components.components.len();
                let has_nonzero_segment = kind == RingKind::Winding
                    || ring
                        .iter_coords()
                        .any(|point| !same_point(first.xy(), point.xy()));
                components.components.push(StagedSourceComponent {
                    operand,
                    segments: segment_start..self.segments.len(),
                    ring: Some(ring_id),
                    ring_kind: Some(kind),
                    has_nonzero_segment,
                });
                components
                    .source_order
                    .push(StagedRelationItem::Component(component));
            }
        }
        self.source_catalog
            .polygons
            .push(sources::SourcePolygon::new(
                operand as usize,
                catalog_path_start..self.source_catalog.paths.len(),
                axes,
            ));
        let ring_range = first_ring..self.ring_kinds.len();
        self.polygon_rings[operand as usize].push(ring_range.clone());
        self.polygon_ring_ranges.push(ring_range);
        Ok(())
    }

    pub(super) fn reserve_segments(&mut self, count: usize) {
        self.segments.reserve(count);
        if let Some(states) = &mut self.source_metric_states {
            states.reserve(count);
        }
        self.source_operands.reserve(count);
        self.source_rings.reserve(count);
    }

    pub(super) fn retain_source_ordinates(
        &mut self,
        coordinates: &(impl crate::geometry::Coordinates + ?Sized),
    ) {
        if !self.xy_only
            && self.source_metric_states.is_none()
            && (coordinates.z_column().is_some() || coordinates.m_column().is_some())
        {
            let mut states = Vec::with_capacity(self.segments.len());
            states.resize_with(self.segments.len(), || {
                std::cell::Cell::new(RootMetricState::default())
            });
            self.source_metric_states = Some(states);
        }
    }

    pub(super) fn push_segment(&mut self, segment: Segment, operand: u32, ring: Option<u32>) {
        if let Some(states) = &mut self.source_metric_states {
            states.push(std::cell::Cell::new(RootMetricState::default()));
        }
        self.segments.push(segment);
        self.source_operands.push(operand);
        self.source_rings.push(ring);
    }
}
