//! Planar label placement, source interior tests and carrier proposals.

use super::*;

/// Supporting half-planes bound every contained disk. The cyclic normal
/// cross-products cancel its center; a three-plane solve only nominates a
/// center, whose actual clearance is measured by the cell field.
pub(super) fn label_carrier_enclosure(
    linework: &PreparedLinework,
    probe: Point,
    tolerance: f64,
) -> Option<(f64, Point)> {
    let mut segments = Vec::new();
    linework.for_each_segment(|segment| segments.push(segment));
    let mut planes = Vec::new();
    let mut scale = 0.0_f64;
    for &segment in &segments {
        let dx = segment.end.x - segment.start.x;
        let dy = segment.end.y - segment.start.y;
        let length = dx.hypot(dy);
        if length == 0.0 || !length.is_finite() {
            continue;
        }
        let side = orientation(segment.start, segment.end, probe);
        if side == Orientation::Collinear {
            continue;
        }
        if segments.iter().any(|other| {
            [other.start, other.end].into_iter().any(|point| {
                let other_side = orientation(segment.start, segment.end, point);
                other_side != side && other_side != Orientation::Collinear
            })
        }) {
            continue;
        }
        let sign = if side == Orientation::CounterClockwise {
            1.0
        } else {
            -1.0
        };
        let nx = -dy / length * sign;
        let ny = dx / length * sign;
        let x = probe.x - segment.start.x;
        let y = probe.y - segment.start.y;
        scale = scale.max(x.abs()).max(y.abs()).max(length);
        planes.push((nx, ny, nx * x + ny * y));
    }
    // Retain the cell bound when arithmetic uncertainty is material.
    let error = scale * (128.0 * f64::EPSILON);
    if !error.is_finite() || error >= tolerance / 4.0 {
        return None;
    }
    let mut best = None;
    let cross = |a: (f64, f64, f64), b: (f64, f64, f64)| a.0 * b.1 - a.1 * b.0;
    for (i, &a) in planes.iter().enumerate() {
        for (j, &b) in planes.iter().enumerate().skip(i.wrapping_add(1)) {
            for &c in planes.iter().skip(j.wrapping_add(1)) {
                let mut weights = [cross(b, c), cross(c, a), cross(a, b)];
                if weights.iter().all(|&w| w <= 0.0) {
                    for w in &mut weights {
                        *w = -*w;
                    }
                }
                if weights.iter().any(|&w| w < 0.0) {
                    continue;
                }
                let sum = weights.iter().sum::<f64>();
                if sum <= f64::EPSILON.sqrt() {
                    continue;
                }
                let radius = (weights[0] * a.2 + weights[1] * b.2 + weights[2] * c.2) / sum;
                let padding = error / sum;
                if !radius.is_finite() || padding >= tolerance / 4.0 {
                    continue;
                }
                let upper = (radius + padding).next_up();
                if best.as_ref().is_some_and(|&(bound, _)| upper >= bound) {
                    continue;
                }
                let mut nominee = None;
                let mut determinant = 0.0;
                for (left, right) in [(a, b), (a, c), (b, c)] {
                    let det = cross(left, right);
                    if det.abs() > determinant {
                        determinant = det.abs();
                        let ar = radius - left.2;
                        let br = radius - right.2;
                        nominee = Some(Point::new_raw_xy(
                            probe.x + (ar * right.1 - left.1 * br) / det,
                            probe.y + (left.0 * br - ar * right.0) / det,
                        ));
                    }
                }
                if let Some(point) = nominee
                    && point.x.is_finite()
                    && point.y.is_finite()
                {
                    best = Some((upper, point));
                }
            }
        }
    }
    best
}

pub(super) fn framed_metric_segment_distance(
    frame: AxisFrame,
    point: Point,
    segment: Segment,
) -> f64 {
    let ux = (point.x - segment.start.x) / frame.scale_x();
    let uy = (point.y - segment.start.y) / frame.scale_y();
    let vx = (segment.end.x - segment.start.x) / frame.scale_x();
    let vy = (segment.end.y - segment.start.y) / frame.scale_y();
    let magnitude = vx.abs().max(vy.abs());
    let fraction = if magnitude == 0.0 {
        0.0
    } else {
        let nx = vx / magnitude;
        let ny = vy / magnitude;
        let dot = if nx == 0.0 {
            0.0
        } else {
            (ux / magnitude) * nx
        } + if ny == 0.0 {
            0.0
        } else {
            (uy / magnitude) * ny
        };
        (dot / (nx * nx + ny * ny)).clamp(0.0, 1.0)
    };
    let x = segment.start.x + (segment.end.x - segment.start.x) * fraction;
    let y = segment.start.y + (segment.end.y - segment.start.y) * fraction;
    ((point.x - x) / frame.scale_x()).hypot((point.y - y) / frame.scale_y())
}

pub(super) fn has_interior(shape: &Shape) -> bool {
    let ring_spans_area = |ring: &Ring| {
        let mut points = ring.coords().iter_coords();
        let Some(first) = points.next() else {
            return false;
        };
        let mut points = points.skip_while(|point| point.xy() == first.xy());
        let Some(second) = points.next() else {
            return false;
        };
        points.any(|point| orientation(first, second, point) != Orientation::Collinear)
    };
    match shape {
        Shape::Polygon(polygon) => polygon.rings().any(ring_spans_area),
        Shape::MultiPolygon(polygons) => polygons
            .iter()
            .flat_map(Polygon::rings)
            .any(ring_spans_area),
        Shape::GeometryCollection(geometries) => geometries.iter().any(has_interior),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => false,
    }
}

pub(super) fn representative_point(shape: &Shape, bounds: Bounds) -> Result<Point> {
    Ok(match shape.point_on_surface()? {
        Shape::Point(point) => point,
        Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => degenerate_polygon_center(bounds),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}
