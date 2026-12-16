use super::{
    Bounds, De9im, Dimension, ExactChartPoint, ExactGeographicPointLocation, ExactGeographicQ,
    ExactGeographicRectangleLocation, ExactGeographicTopology, ExactRational, GeographicFrame,
    GeometryErrorKind, GlobalFaceId, GlobalFaceRowLocations, Loc, Point, QNodeId, QRowLocations,
    ResourceError, Result, Shape, SourceRowId, ValidationIssue, validity,
};
use crate::geometry::numerics::product::ExactSign;

impl QRowLocations<'_> {
    pub(in crate::geometry::topology) fn face(&self, face: GlobalFaceId) -> Loc {
        location_in_global_face(self.support, face, self.row).geometry
    }

    pub(in crate::geometry::topology) fn span(&self, span_index: usize) -> Result<Option<Loc>> {
        let span = self.topology.q.spans.get(span_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q row location has an unknown span".into())
        })?;
        if span.nodes[0] == span.nodes[1] {
            return Ok(None);
        }
        Ok(Some(
            locate_q_span(&self.topology.q, self.support, span_index, self.row).geometry,
        ))
    }

    pub(in crate::geometry::topology) fn node(&self, node: QNodeId) -> Result<Loc> {
        Ok(locate_q_node(&self.topology.q, self.support, node, self.row)?.geometry)
    }
}

impl ExactGeographicTopology {
    /// Append the longitude sectors selected immediately below native north.
    /// The caller has located both poles on the boundary of this single row.
    pub(crate) fn include_north_sectors(
        &self,
        intervals: &mut Vec<crate::geographic::CircularInterval>,
    ) -> Result<()> {
        use crate::geographic::{ChartPole, CircularInterval};
        let frame = self.sources.frame;
        let q = &self.q;
        let row = row_locations(self, SourceRowId(0))?;
        let node = q
            .nodes
            .iter()
            .find(|node| node.pole == Some(ChartPole::North))
            .ok_or_else(|| GeometryErrorKind::message("boundary pole has no quotient node"))?;
        let fan = q.node_fan(node.id.0 as usize);
        let longitude = |dart| {
            let port = q.port(q.dart(dart).from_port);
            let x = super::ring_roles::round_canonical_longitude_with_work(
                frame,
                &port.point.x,
                &mut crate::work::Unmetered,
            )?;
            frame
                .longitude()
                .canonicalize(x)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))
        };
        // North departures are ordered by increasing native longitude, then
        // tangent. The sector up to the next departure lies on this one's left.
        for (&dart, &next) in fan.iter().zip(fan.iter().cycle().skip(1)) {
            if row.face(q.sewn_left_face(dart)) == Loc::Interior {
                let start = longitude(dart)?;
                let end = longitude(next)?;
                // With a single meridian, only the last-to-first sector
                // traverses the circle. Other tangent gaps have zero width.
                intervals.push(if start == end && fan.first() == Some(&next) {
                    CircularInterval::Full
                } else {
                    CircularInterval::from_endpoints(start, end)
                });
            }
        }
        Ok(())
    }

    /// Lend a row only when its original source regions were admitted.
    pub(super) fn known_row_locations(
        &self,
        row: SourceRowId,
    ) -> Result<Option<QRowLocations<'_>>> {
        if row.0 as usize >= self.sources.row_count {
            return Err(GeometryErrorKind::message(
                "Q row location references an unknown source row",
            ));
        }
        Ok(self.q.support.row_is_known(row).then(|| QRowLocations {
            topology: self,
            support: self.q.support.known_locations(),
            row,
        }))
    }

    pub(crate) fn validity_issue(&self, shape: &Shape) -> Result<Option<ValidationIssue>> {
        validity::issue(self, shape)
    }

    /// Diagnose each original row without rebuilding its source incidence.
    ///
    /// `rows` must be this inventory's original shapes, in source-row order;
    /// they supply row-local diagnostic paths, never geometry or membership.
    pub(in crate::geometry::topology) fn row_validity_issues<S: std::borrow::Borrow<Shape>>(
        &self,
        rows: &[S],
    ) -> Result<Vec<Option<ValidationIssue>>> {
        validity::row_issues(self, rows)
    }

    pub(crate) fn self_intersection_points(&self, shape: &Shape) -> Result<Vec<Point>> {
        validity::self_intersection_points(self, shape)
    }

    pub(crate) fn relate_pair(&self) -> Result<De9im> {
        exact_pair_relation(self)
    }

    pub(crate) fn locate_point(&self, point: Point) -> Result<ExactGeographicPointLocation> {
        if self.sources.row_count != 1 {
            return Err(GeometryErrorKind::Invalid(
                "an exact geographic point query requires one source row".into(),
            )
            .into());
        }
        let frame = self.sources.frame;
        frame
            .longitude()
            .canonicalize(point.x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        let latitude = crate::geographic::Latitude::try_new(frame, point.y)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        let point = Point::new_raw_xy(point.x, latitude.get());
        let point = super::super::exact::source_chart_point(frame, point);
        self.q.locate_point(self, &point, SourceRowId(0))
    }

    pub(crate) fn classify_rectangle(
        &self,
        bounds: Bounds,
    ) -> Result<Option<ExactGeographicRectangleLocation>> {
        if self.sources.row_count != 1 {
            return Err(GeometryErrorKind::Invalid(
                "an exact geographic rectangle query requires one source row".into(),
            )
            .into());
        }
        self.q.classify_rectangle(self, bounds, SourceRowId(0))
    }
}

pub(in crate::geometry::topology::q) fn lift_query_point(
    frame: GeographicFrame,
    cut: &ExactRational,
    source_point: &ExactChartPoint,
) -> Result<ExactChartPoint> {
    let period = ExactRational::from_f64(frame.longitude().period());
    let cut_east = cut.try_add(&period)?;
    let mut point = source_point.clone();
    if point.x.try_cmp(cut)?.is_lt() {
        point.x = point.x.try_add(&period)?;
    } else if point.x.try_cmp(&cut_east)?.is_gt() {
        point.x = point.x.try_subtract(&period)?;
    }
    if point.x.try_cmp(cut)?.is_lt() || point.x.try_cmp(&cut_east)?.is_gt() {
        return Err(GeometryErrorKind::Invalid(
            "exact geographic query point is outside the Q chart".into(),
        )
        .into());
    }
    Ok(point)
}

pub(in crate::geometry::topology::q) fn q_face_has_row(
    support: &GlobalFaceRowLocations,
    face: GlobalFaceId,
    row: SourceRowId,
) -> bool {
    support.face_rows.contains(face, row)
}

pub(in crate::geometry::topology::q) const fn area_location(any: bool, all: bool) -> Loc {
    if !any {
        Loc::Exterior
    } else if all {
        Loc::Interior
    } else {
        Loc::Boundary
    }
}

pub(in crate::geometry::topology::q) struct CurveSupport {
    pub(in crate::geometry::topology::q) has_curve: bool,
    pub(in crate::geometry::topology::q) line_boundary: bool,
    pub(in crate::geometry::topology::q) collapsed_degree: bool,
}

pub(in crate::geometry::topology::q) struct PointSupport {
    pub(in crate::geometry::topology::q) area: Loc,
    pub(in crate::geometry::topology::q) curve: CurveSupport,
    pub(in crate::geometry::topology::q) point: bool,
}

pub(in crate::geometry::topology::q) fn point_location_from_support(
    support: &PointSupport,
) -> ExactGeographicPointLocation {
    let geometry = if support.area != Loc::Exterior {
        support.area
    } else if support.curve.has_curve {
        if support.curve.line_boundary ^ support.curve.collapsed_degree {
            Loc::Boundary
        } else {
            Loc::Interior
        }
    } else if support.point {
        Loc::Interior
    } else {
        Loc::Exterior
    };
    ExactGeographicPointLocation {
        geometry,
        area: support.area,
    }
}

pub(in crate::geometry::topology::q) const fn location_in_area_face(
    inside: bool,
) -> ExactGeographicPointLocation {
    let location = if inside { Loc::Interior } else { Loc::Exterior };
    ExactGeographicPointLocation {
        geometry: location,
        area: location,
    }
}

pub(in crate::geometry::topology::q) fn location_in_global_face(
    support: &GlobalFaceRowLocations,
    face: GlobalFaceId,
    row: SourceRowId,
) -> ExactGeographicPointLocation {
    location_in_area_face(q_face_has_row(support, face, row))
}

pub(in crate::geometry::topology::q) fn locate_q_node(
    q: &ExactGeographicQ,
    support: &GlobalFaceRowLocations,
    node: QNodeId,
    row: SourceRowId,
) -> Result<ExactGeographicPointLocation> {
    let node_index = node.0 as usize;
    let fan = q
        .node_fans()
        .get_row(node_index)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q node has no outgoing fan".into()))?;
    let (area_any, area_all, curve, collapsed_degree) = if fan.is_empty() {
        let face = q
            .source_node_faces
            .get(node_index)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("an isolated Q node has no host face".into())
            })?;
        let inside = q_face_has_row(support, face, row);
        (inside, inside, false, false)
    } else {
        let (mut area_any, mut area_all) = (false, true);
        let (mut curve, mut collapsed_degree) = (false, false);
        for &dart_id in fan {
            let local = *q.dart_faces.get(dart_id.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q node fan has an unknown dart face".into())
            })?;
            let global = *q
                .global_face_of_local
                .get(local.0 as usize)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q node dart face has no global identity".into())
                })?;
            let inside = q_face_has_row(support, global, row);
            area_any |= inside;
            area_all &= inside;

            let dart = q.darts.get(dart_id.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q node fan has an unknown dart".into())
            })?;
            let span_index = dart.span.0 as usize;
            let span = q.spans.get(span_index).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q node fan has an unknown span".into())
            })?;
            if span.nodes[0] == span.nodes[1] {
                continue;
            }
            let line = q.span_line_rows.contains(span_index, row);
            let collapsed = support.span_collapsed_rows.contains(span_index, row);
            curve |= line || collapsed;
            collapsed_degree ^= collapsed && !line;
        }
        (area_any, area_all, curve, collapsed_degree)
    };
    let line_boundary = q.node_line_boundary_rows.contains(node_index, row);
    let point = support.node_point_rows.contains(node_index, row);
    Ok(point_location_from_support(&PointSupport {
        area: area_location(area_any, area_all),
        curve: CurveSupport {
            has_curve: curve,
            line_boundary,
            collapsed_degree,
        },
        point,
    }))
}

pub(in crate::geometry::topology::q) fn locate_q_span(
    q: &ExactGeographicQ,
    support: &GlobalFaceRowLocations,
    span_index: usize,
    row: SourceRowId,
) -> ExactGeographicPointLocation {
    let Some([left, right]) = q.span_global_faces.get(span_index).copied().flatten() else {
        let curve = q.span_line_rows.contains(span_index, row)
            || support.span_collapsed_rows.contains(span_index, row);
        let location = if curve { Loc::Interior } else { Loc::Exterior };
        return ExactGeographicPointLocation {
            geometry: location,
            area: Loc::Exterior,
        };
    };
    let left_area = q_face_has_row(support, left, row);
    let right_area = q_face_has_row(support, right, row);
    let line = q.span_line_rows.contains(span_index, row);
    let collapsed = support.span_collapsed_rows.contains(span_index, row);
    point_location_from_support(&PointSupport {
        area: area_location(left_area || right_area, left_area && right_area),
        curve: CurveSupport {
            has_curve: line || collapsed,
            line_boundary: false,
            collapsed_degree: false,
        },
        point: false,
    })
}

pub(in crate::geometry::topology) fn row_locations(
    topology: &ExactGeographicTopology,
    row: SourceRowId,
) -> Result<QRowLocations<'_>> {
    if row.0 as usize >= topology.sources.row_count {
        return Err(GeometryErrorKind::Invalid(
            "Q row location references an unknown source row".into(),
        )
        .into());
    }
    Ok(QRowLocations {
        topology,
        support: topology.q.support()?,
        row,
    })
}

/// Test the row transition on a ray displaced infinitesimally toward increasing
/// chart latitude. The query starts in the cut interval above its latitude.
pub(in crate::geometry::topology::q) fn span_crosses_north_ray(
    q: &ExactGeographicQ,
    support: &GlobalFaceRowLocations,
    span_index: usize,
    point: &ExactChartPoint,
    row: SourceRowId,
) -> Result<bool> {
    let Some([left, right]) = q.span_global_faces.get(span_index).copied().flatten() else {
        return Ok(false);
    };
    if q_face_has_row(support, left, row) == q_face_has_row(support, right, row) {
        return Ok(false);
    }
    let span = q
        .spans
        .get(span_index)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q ray references an unknown span".into()))?;
    let start = q
        .ports
        .get(span.ports[0].0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q ray has no start port".into()))?;
    let end = q
        .ports
        .get(span.ports[1].0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q ray has no end port".into()))?;
    let order = start.point.y.try_cmp(&end.point.y)?;
    if order.is_eq() {
        return Ok(false);
    }
    // The north-side germ gives vertices a half-open crossing rule; only the
    // parity of row occupancy changes, so crossings need no global ordering.
    let (low, high) = if order.is_lt() {
        (&start.point, &end.point)
    } else {
        (&end.point, &start.point)
    };
    if point.y.try_cmp(&low.y)?.is_lt() || !point.y.try_cmp(&high.y)?.is_lt() {
        return Ok(false);
    }
    let delta_y = high.y.try_subtract(&low.y)?;
    let slope = high.x.try_subtract(&low.x)?.try_quotient(&delta_y)?;
    let hit_x = low
        .x
        .try_add(&point.y.try_subtract(&low.y)?.try_product(&slope)?)?;
    let cut_order = hit_x.try_cmp(&q.cut)?;
    // At a cut event the infinitesimal displacement puts the hit inside
    // this ray only when its chart longitude increases with latitude.
    let after_cut = cut_order.is_gt() || (cut_order.is_eq() && slope.sign() == ExactSign::Positive);
    Ok(after_cut && hit_x.try_cmp(&point.x)?.is_lt())
}

pub(in crate::geometry::topology::q) fn exact_pair_relation(
    topology: &ExactGeographicTopology,
) -> Result<De9im> {
    if topology.sources.row_count != 2 {
        return Err(GeometryErrorKind::Invalid(
            "an exact geographic DE-9IM relation requires two source rows".into(),
        )
        .into());
    }
    let q = &topology.q;
    let left = row_locations(topology, SourceRowId(0))?;
    let right = row_locations(topology, SourceRowId(1))?;
    // Unlike the plane, the geographic surface can be entirely occupied.
    // Face witnesses, not a planar default, establish exterior intersection.
    let mut matrix = De9im([b'F'; 9]);

    for face in 0..q.global_face_count {
        let face = GlobalFaceId(u32::try_from(face).map_err(|_| ResourceError::SizeOverflow)?);
        matrix.set_at_least(left.face(face), right.face(face), Dimension::Surface);
    }

    for span_index in 0..q.spans.len() {
        let (Some(left_location), Some(right_location)) =
            (left.span(span_index)?, right.span(span_index)?)
        else {
            continue;
        };
        if left_location != Loc::Exterior || right_location != Loc::Exterior {
            matrix.set_at_least(left_location, right_location, Dimension::Curve);
        }
    }

    for node in &q.nodes {
        let left_location = left.node(node.id)?;
        let right_location = right.node(node.id)?;
        if left_location != Loc::Exterior || right_location != Loc::Exterior {
            matrix.set_at_least(left_location, right_location, Dimension::Point);
        }
    }
    Ok(matrix)
}
