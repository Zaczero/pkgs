//! Original metric sections selected by the existing canonical Q drawing.
//!
//! Selected face boundaries, residual curves and points come from the same row
//! support as publication. Native endpoint projection supplies a practical
//! original-curve parameter, not an exact inverse or new source record.

use super::SelectedChartComplex;
use crate::error::Result;
use crate::geographic::RetainedChartDisplacement;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellWalk, SelectedLayout, selected_layout,
};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::topology::q::location::row_locations;
use crate::geometry::topology::q::{QNodeId, QPortId, SourceRowId};
use crate::geometry::{ExactRational, Loc, OverlayOp, Point};
use crate::work::Unmetered;

/// An allowed section of an original retained Chart edge.
///
/// Parameters are projections of actual selected native ports, clamped to the
/// contributor's original eligibility interval. They remain numerically
/// unqualified; the physical measurement includes its construction allowance.
pub(crate) struct SelectedChartMetricSection {
    /// Original source-edge identity in this one canonical complex.
    pub(crate) root: u32,
    /// Same-drawing native span, before metric interval merging.
    pub(crate) span: u32,
    pub(crate) source: [Point; 2],
    pub(crate) longitude: RetainedChartDisplacement,
    pub(crate) parameters: [ExactRational; 2],
    /// Exact selected native port coordinates before binary64 publication.
    pub(crate) native_endpoints: [[ExactRational; 2]; 2],
    /// Nodes that are actual original endpoint images, not projected inverses.
    pub(crate) nodes: [Option<u32>; 2],
}

impl SelectedChartComplex {
    /// Original vertex images belonging to closed selected support, including
    /// interior sites removed by dimensional absorption. Native cuts do not
    /// contribute sites, and source-field resolution keeps its ordinary scope.
    pub(in crate::geometry) fn original_feature_sites(
        &self,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Vec<Point>> {
        self.resolve_sites(&self.original_feature_nodes(), axes, context)
    }

    /// Original-site contact with a retained nonincident original edge.
    /// Same-drawing source endpoint images survive conditioning and noding.
    pub(in crate::geometry) fn original_feature_contact(
        &self,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Option<Point>> {
        let original = self.original_feature_nodes();
        let layout = self.metric_layout();
        let boundaries = match &layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        };
        for dart in boundaries
            .iter()
            .flat_map(|(_, walk)| walk.darts())
            .chain(layout.lines.iter().flat_map(CellWalk::darts))
        {
            use crate::geometry::graph::CellTopology as _;
            for node in self.drawing.span_nodes((*dart / 2) as usize) {
                if original.binary_search(&node).is_err() {
                    continue;
                }
                if self
                    .drawing
                    .span_bindings(&self.topology, *dart)
                    .any(|binding| {
                        let ends = self
                            .drawing
                            .source_edge_nodes(binding.owner().source_edge)
                            .map(|node| node.0);
                        !ends.contains(&node)
                    })
                {
                    let point = self
                        .resolve_sites(&[node], axes, context)?
                        .into_iter()
                        .next()
                        .expect("one original site resolves one point");
                    return Ok(Some(point));
                }
            }
        }
        Ok(None)
    }

    fn original_feature_nodes(&self) -> Vec<u32> {
        let mut nodes = self
            .drawing
            .cells
            .source_edge_ports
            .iter()
            .flat_map(|ports| ports.iter())
            .chain(self.drawing.cells.source_point_ports.iter())
            .map(|&port| self.drawing.cells.port(port).node.0)
            .filter(|&node| self.rows.any_node(node as usize))
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();
        nodes
    }

    /// Whether occupied area selects every canonical global face.
    pub(crate) fn has_full_area(&self) -> bool {
        use crate::geometry::graph::CellTopology as _;
        (0..self.drawing.face_count()).all(|face| self.rows.any_face(face as u32))
    }

    /// Original curve sections on the selected boundary and residual support.
    ///
    /// Pure computational cuts and cancelled sources have no metric section.
    /// This borrows the existing drawing and never reruns source construction.
    pub(crate) fn metric_sections(&self) -> Result<Vec<SelectedChartMetricSection>> {
        let layout = self.metric_layout();
        let mut output = Vec::new();
        let mut visit = |dart: u32| -> Result<()> {
            for binding in self.drawing.span_bindings(&self.topology, dart) {
                let edge = binding.owner().source_edge;
                let root = RootId::from_index(edge.0);
                let Some(RootSourceData::ChartEdge {
                    points: source,
                    longitude: Some(longitude),
                    ..
                }) = self.topology.source_root(root)
                else {
                    continue;
                };
                let allowed = binding.source_interval(&mut Unmetered)?;
                let origin = [
                    ExactRational::from_f64(longitude.endpoints()[0].get()),
                    ExactRational::from_f64(source[0].y),
                ];
                let end_x = ExactRational::from_f64(longitude.endpoints()[1].get()).try_add(
                    &ExactRational::from_f64(self.frame().longitude().period()).try_product(
                        &ExactRational::from_dyadic(crate::geometry::ExactDyadic::from_i64(
                            longitude.periods(),
                        )),
                    )?,
                )?;
                let delta = [
                    end_x.try_subtract(&origin[0])?,
                    ExactRational::from_f64(source[1].y).try_subtract(&origin[1])?,
                ];
                let squared = delta[0]
                    .try_product(&delta[0])?
                    .try_add(&delta[1].try_product(&delta[1])?)?;
                if squared.is_zero() {
                    continue;
                }
                let middle = allowed
                    .start
                    .try_add(&allowed.end)?
                    .try_quotient(&ExactRational::from_f64(2.0))?;
                let reference = origin[0].try_add(&delta[0].try_product(&middle)?)?;
                let ports = binding.atom_ports();
                let mut nodes = ports.map(|port| self.drawing.cells.port(port).node.0);
                let [first, last] = ports.map(|port| -> Result<_> {
                    let point = &self.drawing.port(port).point;
                    let difference = point.x.try_subtract(&reference)?;
                    let (residual, _) = split_rational_native_site_with_work(
                        &difference,
                        self.frame().longitude().period(),
                        self.frame().longitude().half_period(),
                        &mut Unmetered,
                    )?;
                    let lifted_x = reference.try_add(&residual)?;
                    let numerator = delta[0]
                        .try_product(&lifted_x.try_subtract(&origin[0])?)?
                        .try_add(&delta[1].try_product(&point.y.try_subtract(&origin[1])?)?)?;
                    let parameter = numerator.try_quotient(&squared)?;
                    let parameter = if parameter.try_cmp(&allowed.start)?.is_lt() {
                        allowed.start.clone()
                    } else if parameter.try_cmp(&allowed.end)?.is_gt() {
                        allowed.end.clone()
                    } else {
                        parameter
                    };
                    Ok((parameter, [point.x.clone(), point.y.clone()]))
                });
                let (first_parameter, first_endpoint) = first?;
                let (last_parameter, last_endpoint) = last?;
                let mut parameters = [first_parameter, last_parameter];
                let mut native_endpoints = [first_endpoint, last_endpoint];
                if parameters[0].try_cmp(&parameters[1])?.is_gt() {
                    parameters.swap(0, 1);
                    native_endpoints.swap(0, 1);
                    nodes.swap(0, 1);
                }
                let [start_image, end_image] =
                    self.drawing.source_edge_nodes(edge).map(|node| node.0);
                let endpoint = |node: u32, parameter: &mut ExactRational| {
                    if start_image == end_image {
                        None
                    } else if node == start_image {
                        *parameter = ExactRational::zero();
                        Some(node)
                    } else if node == end_image {
                        *parameter = ExactRational::one();
                        Some(node)
                    } else {
                        None
                    }
                };
                let [from, to] = nodes;
                let [first, last] = &mut parameters;
                let nodes = [endpoint(from, first), endpoint(to, last)];
                output.push(SelectedChartMetricSection {
                    root: edge.0,
                    span: dart / 2,
                    source,
                    longitude,
                    parameters,
                    native_endpoints,
                    nodes,
                });
            }
            Ok(())
        };
        if let ArealLayout::Boundaries(walks) = &layout.areal {
            for (_, walk) in walks {
                for &dart in walk.darts() {
                    visit(dart)?;
                }
            }
        }
        for walk in &layout.lines {
            for &dart in walk.darts() {
                visit(dart)?;
            }
        }
        Ok(output)
    }

    /// Resolve an original-curve metric witness through this drawing's actual
    /// contributors. Numerical inverses remain unqualified; a retained endpoint
    /// uses its native node's ordinary endpoint-precedence resolver.
    pub(in crate::geometry) fn resolve_feature_witness(
        &self,
        span: u32,
        node: Option<u32>,
        point: Point,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_>,
    ) -> Result<Point> {
        use crate::geometry::ordinates::{
            RequestRowInput, RootRequest, SourceParameterUncertainty, resolve_request_rows,
        };
        if axes == crate::geometry::CoordinateAxes::XY {
            return Ok(point.to_xy());
        }
        if let Some(node) = node {
            let resolved = self.resolve_sites(&[node], axes, context)?;
            let [value] = resolved.as_slice() else {
                unreachable!("the one selected site receives one resolved point");
            };
            return Ok(value.with_xy_raw(point.x, point.y));
        }
        let mut roots: std::collections::BTreeMap<usize, (RootId, ExactRational, ExactRational)> =
            std::collections::BTreeMap::new();
        for binding in self
            .drawing
            .span_bindings(&self.topology, span.wrapping_mul(2))
        {
            let root = RootId::from_index(binding.owner().source_edge.0);
            let Some(RootSourceData::ChartEdge {
                points,
                longitude: Some(longitude),
                ..
            }) = self.topology.source_root(root)
            else {
                continue;
            };
            let interval = binding.source_interval(&mut Unmetered)?;
            let edge = crate::crs::ChartEdge::from_retained(
                points[0],
                points[1],
                self.frame(),
                longitude,
            )?;
            let projected = ExactRational::from_f64(edge.projection_parameter(point)?);
            let parameter = if projected.try_cmp(&interval.start)?.is_lt() {
                interval.start
            } else if projected.try_cmp(&interval.end)?.is_gt() {
                interval.end
            } else {
                projected.clone()
            };
            let difference = parameter.try_subtract(&projected)?;
            let separation = difference.try_product(&difference)?;
            let replace = match roots.get(&root.index()) {
                None => true,
                Some((_, previous, distance)) => {
                    let order = separation.try_cmp(distance)?;
                    order.is_lt() || order.is_eq() && parameter.try_cmp(previous)?.is_lt()
                },
            };
            if replace {
                roots.insert(root.index(), (root, parameter, separation));
            }
        }
        let requests = roots
            .into_values()
            .map(|(root, parameter, _)| {
                RootRequest::projected_with_work(
                    root,
                    parameter,
                    SourceParameterUncertainty::Unqualified,
                    &mut Unmetered,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let values = resolve_request_rows(
            &[RequestRowInput { axes, requests }],
            &self.topology,
            context.metric_access(),
            &mut Unmetered,
        )?;
        let [value] = values.as_slice() else {
            unreachable!("one request row produces one resolved record");
        };
        Ok(Point::new_raw_axes(
            point.x,
            point.y,
            crate::geometry::ZOrdinate(value.z_value()),
            crate::geometry::MOrdinate(value.m_value()),
        ))
    }

    /// Selected isolated native points, after dimensional absorption.
    pub(crate) fn metric_points(&self) -> Vec<(Point, [ExactRational; 2])> {
        self.metric_layout()
            .points
            .into_iter()
            .map(|node| {
                let port = self.drawing.cells.first_node_port(QNodeId(node));
                let exact = &self.drawing.port(port).point;
                (self.node(node), [exact.x.clone(), exact.y.clone()])
            })
            .collect()
    }

    /// Whether this selected source contains any area, line or point support.
    pub(crate) fn has_selected_support(&self) -> bool {
        let layout = self.metric_layout();
        !matches!(layout.areal, ArealLayout::Empty)
            || !layout.lines.is_empty()
            || !layout.points.is_empty()
    }

    /// Resolve one covered native site when the selected support has no area.
    ///
    /// The node is chosen from the same complete selected cells as metric
    /// traversal, and original fields use the selected source scope. A rounded
    /// constructed node is eligible only if its published coordinate is covered.
    pub(crate) fn lower_dimensional_site<M: crate::geometry::ChartMetric>(
        &self,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Option<Point>> {
        let layout = self.metric_layout();
        if !matches!(layout.areal, ArealLayout::Empty) {
            return Ok(None);
        }
        // The native drawing deliberately identifies rounded sites with its
        // publication nodes. A returned center is a new point on the original
        // geometry, so use the exact source locator, not that drawing lookup.
        let covers = |point| -> Result<bool> {
            Ok(self.topology.locate_point(point)?.geometry != Loc::Exterior)
        };
        let nodes = self
            .original_feature_nodes()
            .into_iter()
            .chain(layout.points.iter().copied());
        for node in nodes {
            let point = self.node(node);
            if covers(point)? {
                return self.resolve_covered_site(point, axes, context).map(Some);
            }
        }
        // The original Q owns the eligible intervals and singleton sites.
        let topology = &self.topology;
        let row = row_locations(topology, SourceRowId(0))?;
        for node in &topology.q.nodes {
            if row.node(node.id)? == Loc::Exterior {
                continue;
            }
            let point = &topology.q.first_node_bank(node.id).point;
            let position = [point.x.clone(), point.y.clone()];
            for [[x, y], _] in canonical_span_parts(self.frame(), &[position.clone(), position])? {
                let (lo_x, hi_x) = x.outward_bounds()?;
                let (lo_y, hi_y) = y.outward_bounds()?;
                let is_pole = node.pole.is_some();
                if lo_y.to_bits() == hi_y.to_bits() && (is_pole || lo_x.to_bits() == hi_x.to_bits())
                {
                    let site = Point::new_raw_xy(if is_pole { 0.0 } else { lo_x }, lo_y);
                    if covers(site)? {
                        return self.resolve_covered_site(site, axes, context).map(Some);
                    }
                }
            }
        }
        for (index, span) in topology.q.spans.iter().enumerate() {
            if !row
                .span(index)?
                .is_some_and(|location| location != Loc::Exterior)
            {
                continue;
            }
            let endpoints = span.ports.map(|port| {
                let point = &topology.q.port(port).point;
                [point.x.clone(), point.y.clone()]
            });
            for part in canonical_span_parts(self.frame(), &endpoints)? {
                let cheap = represented_span_site(&part)?;
                if let Some(point) = cheap
                    && covers(point)?
                {
                    return self.resolve_covered_site(point, axes, context).map(Some);
                }
                if let Some(point) = super::span_site::span_site(part)? {
                    if !covers(point)? {
                        return Err(crate::geometry::GeometryErrorKind::message(
                            "exact Chart span site did not resolve to selected source support",
                        ));
                    }
                    return self.resolve_covered_site(point, axes, context).map(Some);
                }
            }
        }
        Ok(None)
    }

    /// Resolve each original root at the actual published coordinate.
    /// Cancelled occupancy does not erase a contributor's source fields.
    fn resolve_covered_site<M: crate::geometry::ChartMetric>(
        &self,
        point: Point,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        use crate::geometry::ordinates::{RequestRowInput, RootRequest, resolve_request_rows};

        if axes == crate::geometry::CoordinateAxes::XY {
            return Ok(point);
        }
        let topology = &self.topology;
        let period = ExactRational::from_f64(self.frame().longitude().period());
        let query_x = ExactRational::from_f64(point.x);
        let query_y = ExactRational::from_f64(point.y);
        let lifts = [
            query_x.try_subtract(&period)?,
            query_x.clone(),
            query_x.try_add(&period)?,
        ];
        let at_pole = point.y.abs().to_bits() == self.frame().pole().abs().to_bits();
        let matches_port = |port: QPortId| -> Result<bool> {
            let port = &topology.q.port(port).point;
            if !port.y.try_cmp(&query_y)?.is_eq() {
                return Ok(false);
            }
            if at_pole {
                return Ok(true);
            }
            for x in &lifts {
                if port.x.try_cmp(x)?.is_eq() {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        let mut requests = Vec::new();
        for (edge, ports) in topology
            .sources
            .edges
            .iter()
            .zip(&topology.q.source_edge_ports)
        {
            for (port, parameter) in ports
                .iter()
                .copied()
                .zip([ExactRational::zero(), ExactRational::one()])
            {
                if matches_port(port)? {
                    requests.push(RootRequest::new_with_work(
                        RootId::from_index(edge.id.0),
                        parameter,
                        &mut Unmetered,
                    )?);
                }
            }
        }
        for (index, &port) in topology.q.source_point_ports.iter().enumerate() {
            if matches_port(port)? {
                let root = u32::try_from(topology.sources.edges.len().wrapping_add(index))
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                requests.push(RootRequest::new_with_work(
                    RootId::from_index(root),
                    ExactRational::zero(),
                    &mut Unmetered,
                )?);
            }
        }
        for span in &topology.q.spans {
            let [start, end] = span.ports.map(|port| {
                let point = &topology.q.port(port).point;
                [point.x.clone(), point.y.clone()]
            });
            for x in &lifts {
                let Some(local) =
                    parameter_on_native_segment(&[x.clone(), query_y.clone()], &start, &end)?
                else {
                    continue;
                };
                for owner in &span.owners {
                    let range = &owner.source_range;
                    let parameter = if owner.reversed {
                        range.end.try_subtract(
                            &range.end.try_subtract(&range.start)?.try_product(&local)?,
                        )?
                    } else {
                        range
                            .start
                            .try_add(&range.end.try_subtract(&range.start)?.try_product(&local)?)?
                    };
                    requests.push(RootRequest::new_with_work(
                        RootId::from_index(owner.source_edge.0),
                        parameter,
                        &mut Unmetered,
                    )?);
                }
                break;
            }
        }
        if requests.is_empty() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "selected Chart site has no incident original source",
            ));
        }
        let rows = [RequestRowInput { axes, requests }];
        let mut values = resolve_request_rows(
            &rows,
            &self.topology,
            context.metric_access(),
            &mut Unmetered,
        )?;
        let value = values.pop().expect("one point has one ordinate result");
        Ok(Point::new_raw_axes(
            point.x,
            point.y,
            crate::geometry::ZOrdinate(value.z_value()),
            crate::geometry::MOrdinate(value.m_value()),
        ))
    }

    fn metric_layout(&self) -> SelectedLayout {
        selected_layout(
            &self.drawing,
            &CellSelection::overlay(&self.rows, OverlayOp::Union),
        )
    }
}

/// Shift exact Q fragments into the smallest-magnitude longitude sheet.
/// Clip at either seam before changing the lift, retaining closed endpoints.
fn canonical_span_parts(
    frame: crate::geographic::GeographicFrame,
    endpoints: &[[ExactRational; 2]; 2],
) -> Result<Vec<[[ExactRational; 2]; 2]>> {
    let [mut start, mut end] = endpoints.clone();
    if start[0].try_cmp(&end[0])?.is_gt() {
        std::mem::swap(&mut start, &mut end);
    }
    let [x0, y0] = &start;
    let [x1, y1] = &end;
    let half = ExactRational::from_f64(frame.longitude().half_period());
    let low = ExactRational::zero().try_subtract(&half)?;
    let period = ExactRational::from_f64(frame.longitude().period());
    let mut parts = Vec::new();
    for shift in [low.try_subtract(&half)?, ExactRational::zero(), period] {
        let a = x0.try_subtract(&shift)?;
        let b = x1.try_subtract(&shift)?;
        if a.try_cmp(&half)?.is_gt() || b.try_cmp(&low)?.is_lt() {
            continue;
        }
        let shifted_start = if a.try_cmp(&low)?.is_lt() {
            let t = low.try_subtract(&a)?.try_quotient(&b.try_subtract(&a)?)?;
            [
                low.clone(),
                y0.try_add(&y1.try_subtract(y0)?.try_product(&t)?)?,
            ]
        } else {
            [a.clone(), y0.clone()]
        };
        let shifted_end = if b.try_cmp(&half)?.is_gt() {
            let t = half.try_subtract(&a)?.try_quotient(&b.try_subtract(&a)?)?;
            [
                half.clone(),
                y0.try_add(&y1.try_subtract(y0)?.try_product(&t)?)?,
            ]
        } else {
            [b, y1.clone()]
        };
        parts.push([shifted_start, shifted_end]);
    }
    Ok(parts)
}

/// Try interior and inward endpoint spellings along the exact selected span.
/// Rounding both coordinates independently does not preserve incidence.
fn represented_span_site(endpoints: &[[ExactRational; 2]; 2]) -> Result<Option<Point>> {
    let [[x0, y0], [x1, y1]] = endpoints;
    let dx = x1.try_subtract(x0)?;
    let dy = y1.try_subtract(y0)?;
    for (swap, start, end, base, delta, cross_delta) in
        [(false, x0, x1, y0, &dx, &dy), (true, y0, y1, x0, &dy, &dx)]
    {
        if delta.is_zero() {
            continue;
        }
        let (low, high) = if start.try_cmp(end)?.is_le() {
            (start, end)
        } else {
            (end, start)
        };
        let ceil = low.round()?;
        let floor = high.round()?;
        let ceil = if ExactRational::from_f64(ceil).try_cmp(low)?.is_lt() {
            ceil.next_up()
        } else {
            ceil
        };
        let floor = if ExactRational::from_f64(floor).try_cmp(high)?.is_gt() {
            floor.next_down()
        } else {
            floor
        };
        for coordinate in [low.try_midpoint(high)?.round()?, ceil, floor] {
            if !(ceil..=floor).contains(&coordinate) {
                continue;
            }
            let parameter = ExactRational::from_f64(coordinate)
                .try_subtract(start)?
                .try_quotient(delta)?;
            let cross = base.try_add(&cross_delta.try_product(&parameter)?)?;
            let rounded = cross.round()?;
            if cross.try_cmp(&ExactRational::from_f64(rounded))?.is_eq() {
                let (x, y) = if swap {
                    (rounded, coordinate)
                } else {
                    (coordinate, rounded)
                };
                return Ok(Some(Point::new_raw_xy(x, y)));
            }
        }
    }
    Ok(None)
}

/// Identify an exact point on an exact native segment and retain its parameter.
fn parameter_on_native_segment(
    point: &[ExactRational; 2],
    start: &[ExactRational; 2],
    end: &[ExactRational; 2],
) -> Result<Option<ExactRational>> {
    let delta = [
        end[0].try_subtract(&start[0])?,
        end[1].try_subtract(&start[1])?,
    ];
    let offset = [
        point[0].try_subtract(&start[0])?,
        point[1].try_subtract(&start[1])?,
    ];
    let parameter = if !delta[0].is_zero() {
        offset[0].try_quotient(&delta[0])?
    } else if !delta[1].is_zero() {
        offset[1].try_quotient(&delta[1])?
    } else {
        return Ok(None);
    };
    if parameter.try_cmp(&ExactRational::zero())?.is_lt()
        || parameter.try_cmp(&ExactRational::one())?.is_gt()
        || !delta[0]
            .try_product(&parameter)?
            .try_cmp(&offset[0])?
            .is_eq()
        || !delta[1]
            .try_product(&parameter)?
            .try_cmp(&offset[1])?
            .is_eq()
    {
        return Ok(None);
    }
    Ok(Some(parameter))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_membership_accepts_pole_ulp_and_longitude_alias() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("LINESTRING (0 89, 0 90)").unwrap();
        let complex = SelectedChartComplex::build(&shape, frame).unwrap();
        let location = |latitude| {
            complex
                .topology
                .locate_point(Point::new_raw_xy(123.0, latitude))
                .unwrap()
                .geometry
        };
        assert_eq!(location(90.0_f64.next_up()), Loc::Boundary);
        assert_eq!(location(90.0_f64.next_down()), Loc::Exterior);
    }
}
