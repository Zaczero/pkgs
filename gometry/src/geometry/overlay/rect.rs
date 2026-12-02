use crate::geometry::{Bounds, CoordSeq, CoordinateAxes, Point, Polygon, Ring, Shape};

pub(crate) fn rect_polygon(rect: Bounds) -> crate::error::Result<Polygon> {
    let mut shell = Vec::with_capacity(5);
    for point in [
        Point::new_raw_xy(rect.minx(), rect.miny()),
        Point::new_raw_xy(rect.maxx(), rect.miny()),
        Point::new_raw_xy(rect.maxx(), rect.maxy()),
        Point::new_raw_xy(rect.minx(), rect.maxy()),
        Point::new_raw_xy(rect.minx(), rect.miny()),
    ] {
        shell.push(point);
    }
    Ok(Polygon::new(
        Ring::try_from_closed(CoordSeq::try_from_points(&shell)?)?,
        Vec::new(),
    ))
}

#[expect(
    clippy::float_cmp,
    reason = "rectangle recognition compares exact stored corners; approximate rings are not box operands"
)]
pub(crate) fn rectangle_bounds(shape: &Shape) -> Option<Bounds> {
    let Shape::Polygon(polygon) = shape else {
        return None;
    };
    if polygon.holes().next().is_some() || polygon.axes() != CoordinateAxes::XY {
        return None;
    }
    let ring = polygon.shell()?.coords();
    if ring.len() != 5 {
        return None;
    }
    let (Some(&[x0, x1, x2, x3, x4]), Some(&[y0, y1, y2, y3, y4])) =
        (ring.xs().first_chunk::<5>(), ring.ys().first_chunk::<5>())
    else {
        return None;
    };
    (x0.to_bits() == x4.to_bits()
        && y0.to_bits() == y4.to_bits()
        && y0 == y1
        && x1 == x2
        && y2 == y3
        && x3 == x0
        && x0 <= x1
        && y0 <= y3)
        .then_some(Bounds::new_raw(x0, y0, x1, y2))
}
