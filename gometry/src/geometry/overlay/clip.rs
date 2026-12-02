use crate::error::Result;
use crate::geometry::overlay::{clip_non_areal_rectangle, clip_polygonal_rectangle};
use crate::geometry::{Bounds, CoordinateAxes, Polygon, Shape, Strictness};

pub(crate) fn intersect_rectangle(
    subject: &Shape,
    rectangle: &Polygon,
    bounds: Bounds,
    rectangle_first: bool,
    strictness: Strictness,
) -> Result<Option<Shape>> {
    let strict = strictness.is_strict();
    if let Shape::LineString(line) = subject
        && line.as_coords().axes() == CoordinateAxes::XY
        && let Some(result) = clip_monotone_xy(line, bounds)?
    {
        return Ok(Some(result));
    }
    if subject.topological_dimension() == crate::geometry::Dimension::Curve {
        return clip_non_areal_rectangle(subject, bounds, strict).map(Some);
    }
    match subject {
        Shape::Polygon(polygon) => clip_polygonal_rectangle(
            std::slice::from_ref(polygon),
            rectangle,
            bounds,
            polygon.axes(),
            strict,
            rectangle_first,
        ),
        Shape::MultiPolygon(polygons) => clip_polygonal_rectangle(
            polygons.as_slice(),
            rectangle,
            bounds,
            polygons.axes(),
            strict,
            rectangle_first,
        ),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => Ok(None),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", extended.kind()),
        ),
    }
}

/// A line strictly monotone in both ordinates can enter and leave a box only
/// once. Preserve the original interior stations and compute only the two cut
/// endpoints. Contacts and rounded stations without strict order use the graph.
fn clip_monotone_xy(line: &crate::geometry::LineSeq, bounds: Bounds) -> Result<Option<Shape>> {
    use crate::geometry::segments::clip::clip_segment_rect_interval;
    use crate::geometry::{CoordSeq, LineSeq, Segment, XY};
    let coords = line.as_coords();
    let xs = coords.xs();
    let ys = coords.ys();
    let order = |column: &[f64]| column.first()?.partial_cmp(column.last()?);
    let (Some(x_order), Some(y_order)) = (order(xs), order(ys)) else {
        return Ok(None);
    };
    if x_order.is_eq() || y_order.is_eq() {
        return Ok(None);
    }
    let ordered = |a: XY, b: XY| {
        a.x.partial_cmp(&b.x) == Some(x_order) && a.y.partial_cmp(&b.y) == Some(y_order)
    };
    let (mut out_x, mut out_y) = (Vec::new(), Vec::new());
    for (x, y) in xs.array_windows::<2>().zip(ys.array_windows::<2>()) {
        let start = XY::new(x[0], y[0]);
        let end = XY::new(x[1], y[1]);
        if !ordered(start, end) {
            return Ok(None);
        }
        if x[0].max(x[1]) < bounds.minx()
            || x[0].min(x[1]) > bounds.maxx()
            || y[0].max(y[1]) < bounds.miny()
            || y[0].min(y[1]) > bounds.maxy()
        {
            continue;
        }
        let Some(span) = clip_segment_rect_interval(Segment { start, end }, bounds)? else {
            continue;
        };
        // A constructed crossing must publish on a single side, not round
        // into a corner or back onto an original endpoint.
        for cut in [&span.start, &span.end] {
            let p = cut.point;
            if cut.exact.is_some()
                && (!(ordered(start, p) && ordered(p, end))
                    || !((p.x > bounds.minx() && p.x < bounds.maxx())
                        || (p.y > bounds.miny() && p.y < bounds.maxy())))
            {
                return Ok(None);
            }
        }
        if !ordered(span.start.point, span.end.point) {
            return Ok(None);
        }
        if let (Some(&last_x), Some(&last_y)) = (out_x.last(), out_y.last()) {
            if !crate::geometry::same_point(XY::new(last_x, last_y), span.start.point) {
                return Ok(None);
            }
        } else {
            out_x.push(span.start.point.x);
            out_y.push(span.start.point.y);
        }
        out_x.push(span.end.point.x);
        out_y.push(span.end.point.y);
    }
    if out_x.is_empty() {
        return Ok(None);
    }
    let image = Shape::LineString(LineSeq::try_new(CoordSeq::try_from_vecs(
        out_x, out_y, None, None,
    )?)?);
    Ok(Some(image.normalize()?))
}

/// Collapse a polygonal decomposition to its narrowest shape: `POLYGON EMPTY`
/// for none, the bare polygon for one, a multipolygon otherwise.
pub(crate) fn polygon_parts_to_shape(parts: Vec<Polygon>) -> Shape {
    Shape::narrow_polygons(CoordinateAxes::XY, parts)
}
