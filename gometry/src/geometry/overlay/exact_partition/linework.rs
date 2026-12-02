use super::{
    ChartMetric, CoordinateAxes, ExactPartition, ExactSourceInventory, GeometryErrorKind,
    KeptNodes, LineSeq, NodeId, Ordering, PointKey, Polygon, RepairMethod, ResourceError, Result,
    Ring, Shape, SourceArcContext, bucket_axes, embedding,
};

impl ExactSourceInventory {
    pub(in crate::geometry) fn repair_polygons<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        method: RepairMethod,
        declared_axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut crate::geometry::ExpansionBudget,
    ) -> Result<Vec<Shape>> {
        use crate::geometry::graph::{CellSelection, selected_layout};
        let drawing = super::retained::RetainedDrawing::build(partition, "repair", budget)?;
        let odd = matches!(method, RepairMethod::Linework);
        let rows = drawing.row_support(self, partition, odd, &mut crate::work::Unmetered)?;
        let parts = drawing.node_parts(selected_layout(
            &drawing.cells,
            &CellSelection::overlay(&rows, crate::geometry::OverlayOp::Union),
        ))?;
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        self.polygon_shapes_from_node_groups(
            partition,
            &embedding,
            parts.polygons,
            declared_axes,
            strict,
            "repair",
            context,
            None,
        )
    }

    pub(in crate::geometry) fn linework_polygons<M: ChartMetric>(
        &self,
        partition: &mut ExactPartition<'_>,
        build_area: bool,
        operation: &'static str,
        declared_axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut crate::geometry::ExpansionBudget,
    ) -> Result<Vec<Shape>> {
        partition.kept_nodes = KeptNodes::All;
        let drawing = super::retained::RetainedDrawing::build(partition, operation, budget)?;
        let groups = if build_area {
            drawing.build_area_groups()?
        } else {
            drawing.polygon_groups()?
        };
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        self.polygon_shapes_from_node_groups(
            partition,
            &embedding,
            groups,
            declared_axes,
            strict,
            operation,
            context,
            None,
        )
    }

    pub(super) fn polygon_shapes_from_node_groups<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &embedding::Embedding<'_>,
        groups: Vec<Vec<Vec<NodeId>>>,
        declared_axes: CoordinateAxes,
        strict: bool,
        operation: &'static str,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
    ) -> Result<Vec<Shape>> {
        let by_node = self.resolve_node_points(
            partition,
            embedding,
            groups
                .iter()
                .flat_map(|polygon| polygon.iter().flatten().copied()),
            declared_axes,
            context,
            source_scope,
        )?;
        let mut output = Vec::with_capacity(groups.len());
        for polygon in groups {
            let axes = bucket_axes(
                polygon.iter().flatten().copied(),
                &by_node,
                declared_axes,
                strict,
                operation,
            )?;
            let mut rings = Vec::with_capacity(polygon.len());
            for mut nodes in polygon {
                if let Some(&first) = nodes.first()
                    && nodes.last() != Some(&first)
                {
                    nodes.push(first);
                }
                rings.push(Ring::try_from_closed(
                    self.coordinates_from_nodes(&nodes, &by_node, axes)?,
                )?);
            }
            let mut rings = rings.into_iter();
            let shell = rings.next().expect("polygon node group has a shell");
            let mut holes = Vec::with_capacity(rings.size_hint().0);
            holes.extend(rings);
            output.push(Shape::Polygon(Polygon::new(shell, holes)));
        }
        Ok(output)
    }

    pub(super) fn diagnostic_shapes_for_rows<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &embedding::Embedding<'_>,
        rows: Vec<Vec<(usize, bool)>>,
        row_axes: &[CoordinateAxes],
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Vec<Shape>>> {
        let mut output = Vec::with_capacity(rows.len());
        for (row, spans) in rows.into_iter().enumerate() {
            let declared_axes = *row_axes.get(row).ok_or_else(|| {
                GeometryErrorKind::Invalid("polygonize diagnostic row has no source axes".into())
            })?;
            let mut lines = Vec::with_capacity(spans.len());
            for (span_index, closed) in spans {
                use crate::geometry::graph::CellTopology as _;
                let cells = &embedding
                    .retained
                    .as_ref()
                    .expect("polygonize diagnostics use native incidence")
                    .cells;
                let [start, end] = cells
                    .span_nodes(span_index)
                    .map(|site| NodeId(cells.graph.representative(site)));
                lines.push(if closed {
                    vec![start, end, start]
                } else {
                    vec![start, end]
                });
            }
            let source_scope = Some(u32::try_from(row).map_err(|_| ResourceError::SizeOverflow)?);
            let by_node = self.resolve_node_points(
                partition,
                embedding,
                lines.iter().flatten().copied(),
                declared_axes,
                context,
                source_scope,
            )?;
            let mut diagnostics = Vec::with_capacity(lines.len());
            for line_nodes in lines {
                let axes = bucket_axes(
                    line_nodes.iter().copied(),
                    &by_node,
                    declared_axes,
                    strict,
                    "polygonize_full",
                )?;
                diagnostics.push(Shape::LineString(LineSeq::from_proven(
                    self.coordinates_from_nodes(&line_nodes, &by_node, axes)?,
                )));
            }
            diagnostics.sort_unstable_by(compare_diagnostic_lines);
            output.push(diagnostics);
        }
        Ok(output)
    }
}

pub(super) fn compare_diagnostic_lines(left: &Shape, right: &Shape) -> Ordering {
    let key = |shape: &Shape| {
        let Shape::LineString(line) = shape else {
            unreachable!("polygonize diagnostics are line strings")
        };
        (
            PointKey::new(line.first().expect("diagnostic line has a start")),
            PointKey::new(line.point_at(1)),
        )
    };
    key(left).cmp(&key(right))
}
