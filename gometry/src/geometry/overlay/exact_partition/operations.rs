use super::{
    Bounds, ChartMetric, CoordSeq, CoordinateAxes, ExactPartition, ExactSourceInventory,
    ExpansionBudget, GeometryErrorKind, GeometryKind, KeptNodes, LineSeq,
    OverlayPolygonPartWithSources, Point, Polygon, PolygonizeFull, ResourceError, Result, Shape,
    SourceArcContext, bucket_axes, embedding, with_axes, xy_sequence_for_nodes,
};
use crate::geometry::graph::forward_dart;
use crate::geometry::sources::SourcePathKind;

pub(in crate::geometry) fn clip_non_areal_rectangle(
    subject: &Shape,
    bounds: Bounds,
    strict: bool,
) -> Result<Shape> {
    let ring = crate::geometry::Ring::try_from_closed(CoordSeq::try_from_xy(&[
        crate::geometry::XY::new(bounds.minx(), bounds.miny()),
        crate::geometry::XY::new(bounds.maxx(), bounds.miny()),
        crate::geometry::XY::new(bounds.maxx(), bounds.maxy()),
        crate::geometry::XY::new(bounds.minx(), bounds.maxy()),
        crate::geometry::XY::new(bounds.minx(), bounds.miny()),
    ])?)?;
    let rectangle = Shape::Polygon(Polygon::new(ring, Vec::new()));
    let inventory = ExactSourceInventory::from_shapes(&[subject, &rectangle])?;
    let mut budget = ExpansionBudget::new("intersection", "encoded source partition");
    let partition = inventory.partition(&mut budget)?;
    let result = inventory.overlay_shape::<crate::crs::GeodesicMetric>(
        &partition,
        crate::geometry::OverlayOp::Intersection,
        subject.axes(),
        strict,
        &SourceArcContext::cartesian(),
        &mut budget,
    )?;
    if result.is_empty() {
        Ok(super::super::nary::empty_shape_for_dimension_with_axes(
            subject.topological_dimension(),
            subject.axes(),
        ))
    } else {
        result.normalize()
    }
}

pub(in crate::geometry) fn clip_polygonal_rectangle<P: AsRef<Polygon>>(
    polygons: &[P],
    rectangle: &Polygon,
    bounds: Bounds,
    axes: CoordinateAxes,
    strict: bool,
    rectangle_first: bool,
) -> Result<Option<Shape>> {
    if polygons.is_empty() {
        return Ok(Some(Shape::typed_empty(GeometryKind::Polygon, axes)));
    }
    // Any hole (or polygon part) whose bounding box is strictly disjoint from
    // the clipping rectangle has exact winding number zero everywhere inside
    // `bounds` and cannot contribute vertices or ordinates to the intersection.
    let ring_disjoint_from_clip = |ring: &crate::geometry::Ring| {
        let coords = ring.coords();
        let (xs, ys) = (coords.xs(), coords.ys());
        let (Some(&first_x), Some(&first_y)) = (xs.first(), ys.first()) else {
            return true;
        };
        let (mut minx, mut maxx) = (first_x, first_x);
        let (mut miny, mut maxy) = (first_y, first_y);
        for &x in xs {
            minx = minx.min(x);
            maxx = maxx.max(x);
        }
        for &y in ys {
            miny = miny.min(y);
            maxy = maxy.max(y);
        }
        maxx < bounds.minx() || minx > bounds.maxx() || maxy < bounds.miny() || miny > bounds.maxy()
    };
    let mut needs_filter = false;
    'scan: for polygon in polygons {
        let polygon = polygon.as_ref();
        if polygon.shell().is_some_and(ring_disjoint_from_clip) {
            needs_filter = true;
            break 'scan;
        }
        for hole in polygon.holes() {
            if ring_disjoint_from_clip(hole) {
                needs_filter = true;
                break 'scan;
            }
        }
    }
    let filtered: Vec<Polygon>;
    let inventory = if needs_filter {
        filtered = polygons
            .iter()
            .filter_map(|polygon| {
                let polygon = polygon.as_ref();
                if polygon.is_full() {
                    return Some(polygon.clone());
                }
                let shell = polygon.shell()?;
                if ring_disjoint_from_clip(shell) {
                    return None;
                }
                let kept_holes: Vec<_> = polygon
                    .holes()
                    .filter(|hole| !ring_disjoint_from_clip(hole))
                    .cloned()
                    .collect();
                Some(Polygon::new(shell.clone(), kept_holes))
            })
            .collect();
        if filtered.is_empty() {
            return Ok(Some(Shape::typed_empty(GeometryKind::Polygon, axes)));
        }
        ExactSourceInventory::from_polygon_rectangle(&filtered, rectangle, rectangle_first)?
    } else {
        ExactSourceInventory::from_polygon_rectangle(polygons, rectangle, rectangle_first)?
    };
    let mut budget = ExpansionBudget::new("intersection", "encoded source partition");
    let partition = inventory.partition(&mut budget)?;
    let result = inventory.overlay_shape::<crate::crs::GeodesicMetric>(
        &partition,
        crate::geometry::OverlayOp::Intersection,
        axes,
        strict,
        &crate::geometry::SourceArcContext::cartesian(),
        &mut budget,
    )?;
    Ok(Some(if result.is_empty() {
        Shape::typed_empty(GeometryKind::Polygon, axes)
    } else {
        result.normalize()?
    }))
}

pub(in crate::geometry) fn clip_polygonal_rectangle_exact_paths(
    polygons: &[Polygon],
    rectangle: &Polygon,
    bounds: Bounds,
) -> Result<Vec<Vec<Vec<[crate::geometry::ExactRational; 2]>>>> {
    if polygons.is_empty() {
        return Ok(Vec::new());
    }
    let (inventory, intervals) =
        match ExactSourceInventory::from_polygon_rect_clip(polygons, rectangle, bounds, false)? {
            Some((inventory, intervals)) => (inventory, Some(intervals)),
            None => (
                ExactSourceInventory::from_polygon_operands(
                    polygons,
                    std::slice::from_ref(rectangle),
                )?,
                None,
            ),
        };
    let mut budget = ExpansionBudget::new("intersection", "rectangle-local exact partition");
    let mut partition = if let Some(intervals) = &intervals {
        inventory.partition_in_window(intervals, bounds, &mut budget)?
    } else {
        inventory.partition(&mut budget)?
    };
    partition.kept_nodes = KeptNodes::All;
    let (topology, edges) = partition.local_topology()?;
    let global = partition.global_faces(&topology, &edges)?;
    if intervals.is_some() {
        partition.winding_seed =
            inventory.rectangle_winding_seed(&partition, &topology, &edges, &global, bounds)?;
    }
    let cells = inventory.select_cells(
        &partition,
        &topology,
        &edges,
        &global,
        crate::geometry::OverlayOp::Intersection,
        false,
    )?;
    let plan = cells.emission_plan(&partition, &topology, &edges, &global)?;
    let emission = plan.emission(&topology, &edges);
    let parts = plan.build_node_parts(&partition, &topology, &emission)?;
    let mut output = Vec::with_capacity(parts.polygons.len());
    for polygon in parts.polygons {
        let mut rings = Vec::with_capacity(polygon.len());
        for ring in polygon {
            let mut points = Vec::with_capacity(ring.len());
            for node in ring {
                let exact = partition.points.exact(node.0)?;
                let [x, y, w] = exact.as_ref();
                let denominator = crate::geometry::ExactRational::from_dyadic(w.clone());
                points.push([
                    crate::geometry::ExactRational::from_dyadic(x.clone())
                        .try_quotient(&denominator)?,
                    crate::geometry::ExactRational::from_dyadic(y.clone())
                        .try_quotient(&denominator)?,
                ]);
            }
            rings.push(points);
        }
        output.push(rings);
    }
    Ok(output)
}

impl ExactSourceInventory {
    pub(in crate::geometry) fn node_shape<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        declared_axes: crate::geometry::CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        if partition.spans.is_empty() {
            return Ok(Shape::multi_line_string(declared_axes, Vec::new()));
        }
        let (embedding, items) = {
            let drawing = super::retained::RetainedDrawing::build(partition, "node", budget)?;
            let items = drawing
                .atomic_lines()
                .map(|(_, nodes)| nodes)
                .collect::<Vec<_>>();
            (
                embedding::Embedding::from_retained(partition, drawing),
                items,
            )
        };
        if !declared_axes.has_z() && !declared_axes.has_m() {
            let coordinates = embedding.coordinates();
            let mut lines = Vec::with_capacity(items.len());
            for item in items {
                lines.push(LineSeq::from_proven(xy_sequence_for_nodes(
                    &item,
                    coordinates,
                )?));
            }
            return Ok(Shape::multi_line_string(
                crate::geometry::CoordinateAxes::XY,
                lines,
            ));
        }
        let by_node = self.resolve_node_points(
            partition,
            &embedding,
            items.iter().flatten().copied(),
            declared_axes,
            context,
            None,
        )?;
        let axes = bucket_axes(
            items.iter().flatten().copied(),
            &by_node,
            declared_axes,
            strict,
            "node",
        )?;
        let coordinates = by_node.coordinates();
        let mut lines = Vec::with_capacity(items.len());
        for item in items {
            let points = vec![
                with_axes(
                    by_node.point(item[0], embedding::Embedding::xy_at(coordinates, item[0])),
                    axes,
                ),
                with_axes(
                    by_node.point(item[1], embedding::Embedding::xy_at(coordinates, item[1])),
                    axes,
                ),
            ];
            lines.push(LineSeq::from_proven(CoordSeq::try_from_points(&points)?));
        }
        Ok(Shape::multi_line_string(axes, lines))
    }

    pub(in crate::geometry) fn polygonize_full<M: ChartMetric>(
        &self,
        partition: &mut ExactPartition<'_>,
        declared_axes: CoordinateAxes,
        row_axes: &[CoordinateAxes],
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
    ) -> Result<PolygonizeFull> {
        if row_axes.len() != self.operand_count() {
            return Err(GeometryErrorKind::Invalid(
                "polygonize diagnostic axes do not match source rows".into(),
            )
            .into());
        }
        partition.kept_nodes = KeptNodes::All;
        let drawing =
            super::retained::RetainedDrawing::build(partition, "polygonize_full", budget)?;
        let diagnostics = drawing.polygonize_diagnostics(self, partition);
        let groups = drawing.polygon_groups()?;
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let polygons = self.polygon_shapes_from_node_groups(
            partition,
            &embedding,
            groups,
            declared_axes,
            strict,
            "polygonize_full",
            context,
            None,
        )?;
        let cuts = self.diagnostic_shapes_for_rows(
            partition,
            &embedding,
            diagnostics.cuts,
            row_axes,
            strict,
            context,
        )?;
        let dangles = self.diagnostic_shapes_for_rows(
            partition,
            &embedding,
            diagnostics.dangles,
            row_axes,
            strict,
            context,
        )?;
        let invalid_rings = self.diagnostic_shapes_for_rows(
            partition,
            &embedding,
            diagnostics.invalid_rings,
            row_axes,
            strict,
            context,
        )?;
        Ok(PolygonizeFull {
            polygons,
            cuts,
            dangles,
            invalid_rings,
        })
    }

    /// Publish the Boundary-location cells of one polygonal operand. Occupied
    /// area cycles remain closed linework; only uncovered residual boundary
    /// nodes become points. Lower-dimensional spans are never emitted.
    pub(in crate::geometry) fn occupied_boundary_shape<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        declared_axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        use crate::geometry::graph::{CellSelection, CellTopology as _, selected_layout};

        debug_assert_eq!(self.operand_count(), 1);
        let drawing = super::retained::RetainedDrawing::build(partition, "boundary", budget)?;
        let rows = drawing.row_support(self, partition, false, &mut crate::work::Unmetered)?;
        let cells = &drawing.cells;
        let has_area = (0..cells.face_count())
            .any(|face| rows.face(0, u32::try_from(face).expect("admitted face")));
        let has_curve_support = (0..cells.span_count()).any(|span| {
            let dart = forward_dart(span);
            rows.span(0, span) != crate::geometry::Loc::Exterior
                && !rows.face(0, cells.left_face(dart))
                && !rows.face(0, cells.left_face(dart ^ 1))
        });
        let has_point_support = (0..cells.node_count())
            .any(|node| rows.node(0, node) != crate::geometry::Loc::Exterior);
        let mut parts = drawing.node_parts(selected_layout(cells, &CellSelection {
            faces: (0..cells.face_count())
                .map(|face| rows.face(0, u32::try_from(face).expect("admitted face")))
                .collect(),
            spans: vec![false; cells.span_count()],
            nodes: vec![false; cells.node_count()],
        }))?;
        let mut covered_by_area_walk = vec![false; cells.node_count()];
        for polygon in parts.polygons.drain(..) {
            for ring in polygon {
                for node in &ring {
                    let site = cells.graph.node_image(node.0);
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "this mask indexes the issued native area-walk site"
                    )]
                    let covered = &mut covered_by_area_walk[site as usize];
                    *covered = true;
                }
                parts.lines.push(ring);
            }
        }
        let uncovered = covered_by_area_walk
            .into_iter()
            .zip(&cells.graph.representatives);
        for (node, (covered, &representative)) in uncovered.enumerate() {
            if !covered && rows.node(0, node) == crate::geometry::Loc::Boundary {
                parts.points.push(super::NodeId(representative));
            }
        }
        drop(rows);
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let by_node = self.resolve_node_points(
            partition,
            &embedding,
            parts.nodes(),
            declared_axes,
            context,
            None,
        )?;
        self.boundary_node_parts_to_shape_resolved(
            parts,
            &by_node,
            declared_axes,
            has_area,
            has_curve_support,
            has_point_support,
        )
    }

    pub(super) const fn operand_count(&self) -> usize {
        self.polygon_rings.len()
    }

    /// Select and serialize all relatively open cells for one Cartesian
    /// operation. The exact partition is the only incidence owner; this
    /// method never reconstructs a graph from rounded coordinates.
    #[cfg(test)]
    pub(in crate::geometry) fn overlay_parts(
        &self,
        partition: &ExactPartition<'_>,
        operation: crate::geometry::OverlayOp,
    ) -> Result<(Vec<Point>, Vec<CoordSeq>, Vec<Polygon>)> {
        self.overlay_parts_with_fill(
            partition,
            operation,
            operation.name(),
            &mut ExpansionBudget::for_input(operation.name(), "test publication"),
        )
    }

    pub(in crate::geometry) fn overlay_shape<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        operation: crate::geometry::OverlayOp,
        declared_axes: crate::geometry::CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        self.select_overlay_shape(
            partition,
            operation,
            declared_axes,
            strict,
            context,
            budget,
            None,
        )
    }

    /// Select one already prepared partition. A joint grid supplies the exact
    /// original requests for its certified drawn sites; ordinary embedding owns
    /// its existing projected source fields.
    pub(super) fn select_overlay_shape<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        operation: crate::geometry::OverlayOp,
        declared_axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
        routed: Option<super::joint_grid::RoutedSelection>,
    ) -> Result<Shape> {
        use crate::geometry::graph::support::PolygonCell;
        use crate::geometry::graph::{
            ArealLayout, CellSelection, selected_layout, selected_layout_with_components,
        };
        let (drawing, rows, polygon_support, grid_fields) = if let Some(view) = routed {
            let polygons =
                (declared_axes.has_z() || declared_axes.has_m()).then_some(view.support.polygons);
            (view.drawing, view.support.rows, polygons, Some(view.fields))
        } else {
            let drawing =
                super::retained::RetainedDrawing::build(partition, operation.name(), budget)?;
            let (rows, polygons) = if declared_axes.has_z() || declared_axes.has_m() {
                let support = drawing.original_support(
                    self,
                    partition,
                    false,
                    &mut crate::work::Unmetered,
                )?;
                (support.rows, Some(support.polygons))
            } else {
                (
                    drawing.row_support(self, partition, false, &mut crate::work::Unmetered)?,
                    None,
                )
            };
            (drawing, rows, polygons, None)
        };
        if polygon_support.is_none() {
            let parts = drawing.node_parts(selected_layout(
                &drawing.cells,
                &CellSelection::overlay(&rows, operation),
            ))?;
            drop(rows);
            let embedding = embedding::Embedding::from_retained(partition, drawing);
            let by_node = self.resolve_node_points(
                partition,
                &embedding,
                parts.nodes(),
                declared_axes,
                context,
                None,
            )?;
            return self.node_parts_to_shape_resolved(
                parts,
                &embedding,
                &by_node,
                declared_axes,
                strict,
                operation.name(),
                None,
            );
        }
        let selection = CellSelection::overlay(&rows, operation);
        let selected_faces = selection.faces.clone();
        let (layout, roots) = selected_layout_with_components(&drawing.cells, &selection);
        let components = polygon_support.as_ref().map(|polygons| {
            let membership = polygons.membership(&rows, &self.source_catalog);
            let first_only = operation == crate::geometry::OverlayOp::Difference;
            let mut face_axes = vec![CoordinateAxes::XY; roots.len()];
            for (face, (&root, &selected)) in roots.iter().zip(&selected_faces).enumerate() {
                if selected {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each component root is issued as an original face ordinal"
                    )]
                    let axes = &mut face_axes[root];
                    *axes = axes.union(membership.cell_axes(
                        PolygonCell::Face(u32::try_from(face).expect("admitted face")),
                        first_only,
                    ));
                }
            }
            let mut polygon_ids = match &layout.areal {
                ArealLayout::Boundaries(walks) => walks
                    .iter()
                    .map(|(component, _)| *component)
                    .collect::<Vec<_>>(),
                ArealLayout::Empty | ArealLayout::Full => Vec::new(),
            };
            polygon_ids.sort_unstable();
            polygon_ids.dedup();
            let polygon_axes = polygon_ids
                .into_iter()
                .map(|id| {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "layout component keys are roots in the same face census"
                    )]
                    let axes = face_axes[id];
                    axes.intersection(declared_axes)
                })
                .collect();
            let line_axes = layout
                .lines
                .iter()
                .map(|walk| {
                    walk.darts()
                        .iter()
                        .fold(CoordinateAxes::XY, |mut axes, &dart| {
                            let span = (dart / 2) as usize;
                            axes = axes
                                .union(membership.cell_axes(PolygonCell::Span(span), first_only));
                            for retained in drawing.cells.span_inputs(span) {
                                for &(source, _) in partition.owners(retained.input) {
                                    if first_only && self.source_operand(source as usize) != 0 {
                                        continue;
                                    }
                                    if let Some((_, path)) =
                                        self.source_catalog.original_edge_path(source as usize)
                                        && matches!(path.kind, SourcePathKind::Line { .. })
                                    {
                                        axes = axes.union(path.coordinates.axes());
                                    }
                                }
                            }
                            axes
                        })
                        .intersection(declared_axes)
                })
                .collect();
            let point_axes = layout
                .points
                .iter()
                .map(|&site| {
                    membership
                        .node_axes(site as usize, first_only)
                        .intersection(declared_axes)
                })
                .collect();
            let mut point_nodes = if layout.points.is_empty() {
                Vec::new()
            } else {
                vec![None; partition.node_count()]
            };
            for &site in &layout.points {
                let node = drawing.cells.graph.representative(site);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "point representatives address the same original partition roster"
                )]
                let point = &mut point_nodes[node as usize];
                *point = Some(CoordinateAxes::XY);
            }
            super::ordinates::ComponentRequests {
                points: point_axes,
                lines: line_axes,
                polygons: polygon_axes,
                point_nodes,
                first_row_only: first_only,
            }
        });
        let parts = drawing.node_parts(layout)?;
        drop(rows);
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let by_node = if let Some(fields) = grid_fields {
            self.resolve_certified_grid_fields(
                &embedding,
                parts.nodes(),
                declared_axes,
                context,
                components,
                &fields,
            )?
        } else {
            self.resolve_node_points_for_components(
                partition,
                &embedding,
                parts.nodes(),
                declared_axes,
                context,
                None,
                components,
            )?
        };
        self.node_parts_to_shape_resolved(
            parts,
            &embedding,
            &by_node,
            declared_axes,
            strict,
            operation.name(),
            None,
        )
    }

    pub(in crate::geometry) fn overlay_polygon_parts_in_frame(
        &self,
        operation: crate::geometry::OverlayOp,
        frame: crate::geographic::GeographicFrame,
    ) -> Result<Vec<OverlayPolygonPartWithSources>> {
        let mut budget = ExpansionBudget::new(operation.name(), "exact partition");
        let mut partition = self.partition(&mut budget)?;
        partition.set_geographic_frame(frame);
        self.overlay_polygon_parts_from_partition(&partition, operation, &mut budget)
    }

    fn overlay_polygon_parts_from_partition(
        &self,
        partition: &ExactPartition<'_>,
        operation: crate::geometry::OverlayOp,
        budget: &mut ExpansionBudget,
    ) -> Result<Vec<OverlayPolygonPartWithSources>> {
        use crate::geometry::graph::{CellSelection, selected_layout};
        let drawing = super::retained::RetainedDrawing::build(partition, operation.name(), budget)?;
        let rows = drawing.row_support(self, partition, false, &mut crate::work::Unmetered)?;
        let parts = drawing.node_parts(selected_layout(
            &drawing.cells,
            &CellSelection::overlay(&rows, operation),
        ))?;
        drop(rows);
        for range in &self.polygon_ring_ranges {
            for ring in range.clone() {
                let local_index = ring.checked_sub(range.start).ok_or_else(|| {
                    GeometryErrorKind::Invalid("polygon ring range starts after its ring".into())
                })?;
                u32::try_from(local_index).map_err(|_| ResourceError::SizeOverflow)?;
                if ring >= self.ring_count() {
                    return Err(GeometryErrorKind::Invalid(
                        "polygon source ring ordinal is unknown".into(),
                    )
                    .into());
                }
            }
        }
        let mut ring_next_edge = vec![0_u32; self.ring_count()];
        for (source, maybe_ring) in self.source_rings.iter().copied().enumerate() {
            let ring = maybe_ring.ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "polygon edge provenance contains a non-ring source".into(),
                )
            })? as usize;
            let edge = *ring_next_edge.get(ring).ok_or_else(|| {
                GeometryErrorKind::Invalid("polygon source ring is unknown".into())
            })?;
            let next = edge.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            *ring_next_edge.get_mut(ring).ok_or_else(|| {
                GeometryErrorKind::Invalid("polygon source ring is unknown".into())
            })? = next;
            self.source_operands.get(source).ok_or_else(|| {
                GeometryErrorKind::Invalid("polygon source operand is unknown".into())
            })?;
        }
        drawing.polygon_parts_with_sources(partition, parts, &self.source_segments)
    }

    pub(super) fn overlay_parts_with_fill(
        &self,
        partition: &ExactPartition<'_>,
        operation: crate::geometry::OverlayOp,
        embedding_operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<(Vec<Point>, Vec<CoordSeq>, Vec<Polygon>)> {
        use crate::geometry::graph::{CellSelection, selected_layout};
        let drawing =
            super::retained::RetainedDrawing::build(partition, embedding_operation, budget)?;
        let rows = drawing.row_support(self, partition, false, &mut crate::work::Unmetered)?;
        let parts = drawing.node_parts(selected_layout(
            &drawing.cells,
            &CellSelection::overlay(&rows, operation),
        ))?;
        let coordinates = &partition.points.rounded;
        let points = parts
            .points
            .into_iter()
            .map(|node| {
                let point = embedding::Embedding::xy_at(coordinates, node);
                Point::new_raw_xy(point.x, point.y)
            })
            .collect();
        let lines = parts
            .lines
            .into_iter()
            .map(|nodes| xy_sequence_for_nodes(&nodes, coordinates))
            .collect::<Result<Vec<_>>>()?;
        let polygons = super::polygons_from_xy_nodes(parts.polygons, coordinates)?;
        Ok((points, lines, polygons))
    }
}

#[cfg(test)]
mod exact_tile_clip_tests {
    use super::*;

    #[test]
    fn polygon_clipping_retains_exact_fractional_intersection() {
        let Shape::Polygon(subject) =
            crate::io::parse_wkt("POLYGON ((-1 0,2 1,2 3,-1 0))").unwrap()
        else {
            panic!("expected a polygon");
        };
        let Shape::Polygon(rectangle) =
            crate::io::parse_wkt("POLYGON ((0 -1,1 -1,1 4,0 4,0 -1))").unwrap()
        else {
            panic!("expected a rectangle");
        };
        let paths = clip_polygonal_rectangle_exact_paths(
            &[subject],
            &rectangle,
            Bounds::new_raw(0.0, -1.0, 1.0, 4.0),
        )
        .unwrap();
        let zero = crate::geometry::ExactRational::from_f64(0.0);
        let one_third = crate::geometry::ExactRational::from_f64(1.0)
            .try_quotient(&crate::geometry::ExactRational::from_f64(3.0))
            .unwrap();
        assert!(paths.iter().flatten().flatten().any(|[x, y]| {
            x.try_cmp(&zero).unwrap().is_eq() && y.try_cmp(&one_third).unwrap().is_eq()
        }));
    }
}
