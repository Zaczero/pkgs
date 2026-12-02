use std::sync::Arc;

use super::{
    AreaLocationStrategy, ExactMetricNode, ExactMetricSpan, ExactMetricSupport, ExactPartition,
    ExactSourceInventory, NodeId, Result, parameter_along,
};

#[derive(Clone, Copy)]
enum MetricSpans {
    All,
    WithAreaBoundary,
    Features,
}

impl ExactSourceInventory {
    /// Original logical sites incident to EVERY contributor of a retained span.
    /// Only those sites are exempt from feature separation: any nonincident
    /// original root makes the span eligible. Intersecting endpoint pairs
    /// retains at most two sites, independent of contributor count.
    pub(in crate::geometry) fn feature_endpoint_exemptions(
        &self,
        partition: &ExactPartition<'_>,
        span: usize,
    ) -> [Option<crate::geometry::PointKey>; 2] {
        let mut sources = partition.owners(span).iter().map(|&(source, _)| {
            let (_, path) = self
                .source_catalog
                .original_edge_path(source as usize)
                .expect("retained span contributor is an original edge");
            path.edge_points(source as usize)
                .map(crate::geometry::PointKey::new)
        });
        let mut common = sources
            .next()
            .expect("retained span has an original contributor")
            .map(Some);
        for endpoints in sources {
            for site in &mut common {
                if site.is_some_and(|site| !endpoints.contains(&site)) {
                    *site = None;
                }
            }
        }
        common.sort_unstable();
        if common[0] == common[1] {
            common[0] = None;
        }
        common
    }

    /// At least one original contributor to this retained span is nonincident
    /// to the original site. Endpoints introduced by noding are irrelevant.
    pub(in crate::geometry) fn feature_edge_eligible(
        &self,
        partition: &ExactPartition<'_>,
        span: usize,
        site: crate::geometry::Point,
    ) -> bool {
        partition.owners(span).iter().any(|&(source, _)| {
            self.source_catalog
                .original_edge_path(source as usize)
                .is_some_and(|(_, path)| {
                    !path
                        .edge_points(source as usize)
                        .into_iter()
                        .any(|end| crate::geometry::same_point(site, end))
                })
        })
    }

    /// Publish fields at the retained exact source position, independently of
    /// feature selection and dimensional absorption.
    pub(in crate::geometry) fn resolve_feature_position(
        &self,
        coordinates: [crate::geometry::ExactRational; 2],
        point: crate::geometry::Point,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<crate::geometry::Point> {
        self.source_catalog
            .resolve_literal_position(coordinates, point, axes, true)
    }

    /// Original logical vertex sites in the selected closed input, before
    /// dimensional absorption. Selection and original-record fields are both
    /// borrowed from this partition; constructed nodes never become sites.
    pub(in crate::geometry) fn original_feature_sites(
        &self,
        partition: &ExactPartition<'_>,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<Vec<crate::geometry::Point>> {
        let (topology, edges) = partition.local_topology()?;
        let global = partition.global_faces(&topology, &edges)?;
        let cells = self.select_cells(
            partition,
            &topology,
            &edges,
            &global,
            crate::geometry::OverlayOp::Union,
            false,
        )?;
        let mut original = std::collections::BTreeMap::new();
        debug_assert_eq!(partition.points.recipes.len(), cells.nodes.len());
        for (index, ((recipe, &point), &selected)) in partition
            .points
            .recipes
            .iter()
            .zip(&partition.points.rounded)
            .zip(&cells.nodes)
            .enumerate()
        {
            if matches!(recipe, super::NodeRecipe::Stored) && selected {
                original.insert(crate::geometry::PointKey::new(point), NodeId(index as u32));
            }
        }
        // Explicit points and collapsed-path aliases carry their actual input
        // node even when it coincides with an already constructed crossing.
        for (node, point, _) in self.isolated_point_occurrences(partition) {
            #[expect(
                clippy::indexing_slicing,
                reason = "isolated occurrences retain node IDs from this partition, over which selection was built"
            )]
            let selected = cells.nodes[node.0 as usize];
            if selected {
                original.insert(crate::geometry::PointKey::new(point), node);
            }
        }
        let mut scratch = super::ordinates::SourceRecordScratch::new(self, partition, axes);
        let context = crate::geometry::SourceArcContext::cartesian();
        let mut sites = Vec::new();
        for point in self.source_catalog.original_vertices() {
            let Some(node) = original.remove(&crate::geometry::PointKey::new(point)) else {
                continue;
            };
            let (z, m) = self.resolve_source_arrangement_ordinates(
                partition,
                node,
                axes,
                &context,
                None,
                &mut scratch,
            )?;
            sites.push(crate::geometry::Point::new_raw_axes(point.x, point.y, z, m));
        }
        Ok(sites)
    }

    /// Exact closed support for scalar metrics, before coordinate publication.
    ///
    /// Face walks carry filled membership; selected spans retain their original
    /// carriers and exact parameter windows.
    pub(in crate::geometry) fn metric_support(
        &self,
        partition: &ExactPartition<'_>,
        area_location: AreaLocationStrategy,
    ) -> Result<ExactMetricSupport> {
        self.metric_support_impl(partition, MetricSpans::All, area_location)
    }

    /// Exact closed support plus the areal boundary incidence needed by
    /// directed filled-set metrics. Boundary flags follow global-face
    /// adjacency without constructing an emission plan.
    pub(in crate::geometry) fn metric_support_with_boundary(
        &self,
        partition: &ExactPartition<'_>,
        area_location: AreaLocationStrategy,
    ) -> Result<ExactMetricSupport> {
        self.metric_support_impl(partition, MetricSpans::WithAreaBoundary, area_location)
    }

    /// Retained original edge spans for feature clearance: the occupied area
    /// boundary and selected residual linework, not absorbed interior edges.
    pub(in crate::geometry) fn metric_feature_support(
        &self,
        partition: &ExactPartition<'_>,
    ) -> Result<ExactMetricSupport> {
        self.metric_support_impl(
            partition,
            MetricSpans::Features,
            AreaLocationStrategy::BoundedScan,
        )
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "node, span, walk, and dart IDs address the checked partition topology; boundary flags remain parallel to partition spans"
    )]
    fn metric_support_impl(
        &self,
        partition: &ExactPartition<'_>,
        span_selection: MetricSpans,
        area_location: AreaLocationStrategy,
    ) -> Result<ExactMetricSupport> {
        let (topology, edges) = partition.local_topology()?;
        let global = partition.global_faces(&topology, &edges)?;
        let cells = self.select_cells(
            partition,
            &topology,
            &edges,
            &global,
            crate::geometry::OverlayOp::Union,
            false,
        )?;
        let exact_points = partition.freeze_location_points()?;
        let has_selected_area = cells.faces.iter().any(|&selected| selected);
        let area_location_cells = match (has_selected_area, area_location) {
            (false, _) | (true, AreaLocationStrategy::BoundedScan) => None,
            (true, AreaLocationStrategy::PersistentSlabs) => Some(self.area_location_cells(
                partition,
                &topology,
                &edges,
                &global,
                &cells.faces,
                Arc::clone(&exact_points),
            )?),
        };
        let with_boundary = matches!(span_selection, MetricSpans::WithAreaBoundary);
        let features = matches!(span_selection, MetricSpans::Features);
        let selected_feature_spans = (features && has_selected_area)
            .then(|| cells.selected_feature_spans(&topology, &edges, &global));
        let selected_spans = selected_feature_spans.as_ref().unwrap_or(&cells.spans);
        let has_selected_area = with_boundary && has_selected_area;
        let selected_boundary_spans = with_boundary.then(|| {
            if has_selected_area {
                cells.selected_boundary_spans(&topology, &edges, &global)
            } else {
                cells.spans.clone()
            }
        });
        let mut spans = Vec::new();
        let mut boundary_spans = with_boundary.then(Vec::new);
        spans.reserve(selected_spans.iter().filter(|&&value| value).count());
        if let Some(boundary_spans) = boundary_spans.as_mut() {
            boundary_spans.reserve(cells.spans.iter().filter(|&&value| value).count());
        }
        let mut covered = (!features).then(|| vec![false; partition.node_count()]);
        for (index, (span, &selected)) in partition.spans.iter().zip(selected_spans).enumerate() {
            if !selected {
                continue;
            }
            let source = partition.unique[span.unique as usize];
            let start_parameter = parameter_along(source, &exact_points[span.start.0 as usize])?;
            let end_parameter = parameter_along(source, &exact_points[span.end.0 as usize])?;
            if let Some(covered) = &mut covered {
                covered[span.start.0 as usize] = true;
                covered[span.end.0 as usize] = true;
            }
            spans.push(ExactMetricSpan {
                native_span: index as u32,
                start: ExactMetricNode {
                    points: Arc::clone(&exact_points),
                    node: span.start.0,
                },
                end: ExactMetricNode {
                    points: Arc::clone(&exact_points),
                    node: span.end.0,
                },
                start_parameter,
                end_parameter,
                source: partition.unique[span.unique as usize],
            });
            if let Some(boundary_spans) = boundary_spans.as_mut() {
                boundary_spans.push(
                    selected_boundary_spans
                        .as_ref()
                        .expect("boundary incidence was requested")[index],
                );
            }
        }
        let Some(covered) = covered else {
            return Ok(ExactMetricSupport {
                exact_points,
                spans,
                points: Vec::new(),
                faces: Vec::new(),
                area_location_cells: None,
                boundary_spans: None,
                boundary_points: None,
            });
        };
        let mut points = Vec::new();
        let mut boundary_points = with_boundary.then(Vec::new);
        points.reserve(cells.nodes.iter().filter(|&&value| value).count());
        for (index, (&selected, &is_covered)) in cells.nodes.iter().zip(&covered).enumerate() {
            if selected && !is_covered {
                points.push(ExactMetricNode {
                    points: Arc::clone(&exact_points),
                    node: index as u32,
                });
                if let Some(boundary_points) = boundary_points.as_mut() {
                    boundary_points.push(!has_selected_area);
                }
            }
        }
        let mut faces = Vec::with_capacity(global.count as usize);
        faces.resize_with(global.count as usize, Vec::new);
        for (walk, &[start, end]) in topology.face_starts.array_windows::<2>().enumerate() {
            let face = global.walk_faces[walk] as usize;
            if face == 0 || !cells.faces[face] {
                continue;
            }
            let (start, end) = (start as usize, end as usize);
            let mut cycle = Vec::with_capacity(end.saturating_sub(start));
            for &slot in &topology.face_slots[start..end] {
                let node = NodeId(topology.owners[slot as usize]);
                cycle.push(ExactMetricNode {
                    points: Arc::clone(&exact_points),
                    node: node.0,
                });
            }
            faces[face].push(cycle);
        }
        faces.retain(|cycles| !cycles.is_empty());
        Ok(ExactMetricSupport {
            exact_points,
            spans,
            points,
            faces,
            area_location_cells,
            boundary_spans,
            boundary_points,
        })
    }
}
