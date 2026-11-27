use super::*;
use crate::geometry::cartesian_polygon_point_location;

/// The exact relation of two certified rectangles is the product of their
/// one-dimensional endpoint/open-interval partitions.
pub(super) fn rectangle_relation(
    operands: &[Operand<'_>; 2],
    bounds: &[Option<Bounds>; 2],
) -> Option<De9im> {
    let [Some(left_bounds), Some(right_bounds)] = *bounds else {
        return None;
    };
    if !is_rectangle_matrix_operand(operands[0].row, left_bounds)
        || !is_rectangle_matrix_operand(operands[1].row, right_bounds)
    {
        return None;
    }

    let x = AxisPartition::new(
        left_bounds.minx(),
        left_bounds.maxx(),
        right_bounds.minx(),
        right_bounds.maxx(),
    );
    let y = AxisPartition::new(
        left_bounds.miny(),
        left_bounds.maxy(),
        right_bounds.miny(),
        right_bounds.maxy(),
    );
    let mut matrix = De9im::empty_disjoint();
    for x_index in 0..x.cell_count() {
        let x_cell = x.cell(x_index);
        let left_x = x_cell.location(left_bounds.minx(), left_bounds.maxx());
        let right_x = x_cell.location(right_bounds.minx(), right_bounds.maxx());
        for y_index in 0..y.cell_count() {
            let y_cell = y.cell(y_index);
            let left_y = y_cell.location(left_bounds.miny(), left_bounds.maxy());
            let right_y = y_cell.location(right_bounds.miny(), right_bounds.maxy());
            matrix.set_at_least(
                rectangle_location(left_x, left_y),
                rectangle_location(right_x, right_y),
                match x_cell.dimension().wrapping_add(y_cell.dimension()) {
                    0 => Dimension::Point,
                    1 => Dimension::Curve,
                    2 => Dimension::Surface,
                    _ => unreachable!("a planar cell has dimension at most two"),
                },
            );
        }
    }
    Some(matrix)
}

pub(super) fn is_rectangle_matrix_operand(
    row: ShapeRow<'_>,
    bounds: crate::geometry::Bounds,
) -> bool {
    let Some(mut rings) = row.polygon_rings() else {
        return false;
    };
    let Some(shell) = rings.next() else {
        return false;
    };
    // This certificate targets canonical box rows; collinear subdivisions and
    // richer polygon structures stay on the general contact evaluator.
    shell.coord_count() == 5
        && rings.next().is_none()
        && crate::geometry::is_axis_aligned_rectangle_row(row, bounds)
}

#[derive(Clone, Copy)]
pub(super) struct AxisPartition {
    pub(super) cuts: [f64; 4],
    pub(super) len: usize,
}

#[derive(Clone, Copy)]
pub(super) struct AxisCell {
    pub(super) start: Option<f64>,
    pub(super) end: Option<f64>,
    pub(super) point: bool,
}

impl AxisPartition {
    #[expect(
        clippy::indexing_slicing,
        reason = "the partition owns exactly four rectangle endpoints, so every unique cut fits its fixed array"
    )]
    #[expect(
        clippy::float_cmp,
        reason = "exact equality identifies shared represented rectangle endpoints without merging nearby cuts"
    )]
    pub(super) fn new(left_min: f64, left_max: f64, right_min: f64, right_max: f64) -> Self {
        let mut endpoints = [left_min, left_max, right_min, right_max];
        endpoints.sort_unstable_by(f64::total_cmp);
        let mut cuts = [endpoints[0]; 4];
        let mut len: usize = 1;
        for endpoint in endpoints.into_iter().skip(1) {
            if cuts[len.wrapping_sub(1)] != endpoint {
                cuts[len] = endpoint;
                len = len.wrapping_add(1);
            }
        }
        Self { cuts, len }
    }

    pub(super) const fn cell_count(self) -> usize {
        self.len.wrapping_mul(2).wrapping_add(1)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the cell ordinal is admitted by cell_count and every endpoint is in the fixed four-cut array"
    )]
    pub(super) fn cell(self, ordinal: usize) -> AxisCell {
        if ordinal % 2 == 1 {
            let point = self.cuts[ordinal / 2];
            AxisCell {
                start: Some(point),
                end: None,
                point: true,
            }
        } else {
            let interval = ordinal / 2;
            AxisCell {
                start: interval.checked_sub(1).map(|index| self.cuts[index]),
                end: (interval < self.len).then(|| self.cuts[interval]),
                point: false,
            }
        }
    }
}

impl AxisCell {
    pub(super) fn dimension(self) -> u8 {
        u8::from(!self.point)
    }

    #[expect(
        clippy::float_cmp,
        reason = "exact endpoint equality distinguishes the rectangle boundary from its interior"
    )]
    pub(super) fn location(self, min: f64, max: f64) -> Loc {
        if self.point {
            let point = self.start.expect("point cell has one coordinate");
            if point < min || point > max {
                Loc::Exterior
            } else if point == min || point == max {
                Loc::Boundary
            } else {
                Loc::Interior
            }
        } else if self.start.is_some_and(|start| start >= min)
            && self.end.is_some_and(|end| end <= max)
        {
            Loc::Interior
        } else {
            Loc::Exterior
        }
    }
}

pub(super) fn rectangle_location(x: Loc, y: Loc) -> Loc {
    if x == Loc::Exterior || y == Loc::Exterior {
        Loc::Exterior
    } else if x == Loc::Boundary || y == Loc::Boundary {
        Loc::Boundary
    } else {
        Loc::Interior
    }
}

/// Exact test for whether closed segment `(a, b)` intersects closed axis-aligned
/// rectangle `rect`. Once the segment AABB overlaps `rect` and neither endpoint
/// lies in `rect`, the signed line functional attains its extrema over `rect`
/// at two opposite diagonal corners selected by `(b.x >= a.x) ^ (b.y >= a.y)`,
/// reducing the exact test from 4 to 2 Shewchuk `orient2d` calls.
fn segment_intersects_rect(a: XY, b: XY, rect: Bounds) -> bool {
    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::tessellation::exact::orient2d;

    if rect.contains_point(a) || rect.contains_point(b) {
        return true;
    }
    let (seg_minx, seg_maxx) = if a.x <= b.x { (a.x, b.x) } else { (b.x, a.x) };
    let (seg_miny, seg_maxy) = if a.y <= b.y { (a.y, b.y) } else { (b.y, a.y) };
    if seg_maxx < rect.minx()
        || seg_minx > rect.maxx()
        || seg_maxy < rect.miny()
        || seg_miny > rect.maxy()
    {
        return false;
    }
    let (c0, c1) = if (b.x >= a.x) ^ (b.y >= a.y) {
        (
            XY::new(rect.minx(), rect.miny()),
            XY::new(rect.maxx(), rect.maxy()),
        )
    } else {
        (
            XY::new(rect.minx(), rect.maxy()),
            XY::new(rect.maxx(), rect.miny()),
        )
    };
    let first = orient2d(a, b, c0);
    if first == ExactSign::Zero {
        return true;
    }
    orient2d(a, b, c1) != first
}

fn xy_slice_intersects_rect(xs: &[f64], ys: &[f64], rect: Bounds) -> bool {
    let Some((&x0, x_tail)) = xs.split_first() else {
        return false;
    };
    let Some((&y0, y_tail)) = ys.split_first() else {
        return false;
    };
    let mut prev = XY::new(x0, y0);
    if rect.contains_point(prev) {
        return true;
    }
    for (&x, &y) in std::iter::zip(x_tail, y_tail) {
        let next = XY::new(x, y);
        if segment_intersects_rect(prev, next, rect) {
            return true;
        }
        prev = next;
    }
    false
}

fn coords_intersect_rect(coords: &impl crate::geometry::Coordinates, rect: Bounds) -> bool {
    if let Some((xs, ys)) = coords.xy_columns() {
        return xy_slice_intersects_rect(xs, ys, rect);
    }
    let count = coords.coord_count();
    if count == 0 {
        return false;
    }
    let mut prev = coords.nth_coord(0).xy();
    if rect.contains_point(prev) {
        return true;
    }
    for index in 1..count {
        let next = coords.nth_coord(index).xy();
        if segment_intersects_rect(prev, next, rect) {
            return true;
        }
        prev = next;
    }
    false
}

enum RingRectHit {
    None,
    Vertex { point: XY, index: usize },
    Crossing,
}

fn xy_slice_ring_rect_hit(xs: &[f64], ys: &[f64], rect: Bounds) -> RingRectHit {
    let Some((&x0, x_tail)) = xs.split_first() else {
        return RingRectHit::None;
    };
    let Some((&y0, y_tail)) = ys.split_first() else {
        return RingRectHit::None;
    };
    let mut prev = XY::new(x0, y0);
    if rect.contains_point(prev) {
        return RingRectHit::Vertex {
            point: prev,
            index: 0,
        };
    }
    for (offset, (&x, &y)) in std::iter::zip(x_tail, y_tail).enumerate() {
        let next = XY::new(x, y);
        if rect.contains_point(next) {
            return RingRectHit::Vertex {
                point: next,
                index: offset.wrapping_add(1),
            };
        }
        if segment_intersects_rect(prev, next, rect) {
            return RingRectHit::Crossing;
        }
        prev = next;
    }
    RingRectHit::None
}

fn ring_rect_hit(coords: &impl crate::geometry::Coordinates, rect: Bounds) -> RingRectHit {
    if let Some((xs, ys)) = coords.xy_columns() {
        return xy_slice_ring_rect_hit(xs, ys, rect);
    }
    let count = coords.coord_count();
    if count == 0 {
        return RingRectHit::None;
    }
    let mut prev = coords.nth_coord(0).xy();
    if rect.contains_point(prev) {
        return RingRectHit::Vertex {
            point: prev,
            index: 0,
        };
    }
    for index in 1..count {
        let next = coords.nth_coord(index).xy();
        if rect.contains_point(next) {
            return RingRectHit::Vertex { point: next, index };
        }
        if segment_intersects_rect(prev, next, rect) {
            return RingRectHit::Crossing;
        }
        prev = next;
    }
    RingRectHit::None
}

/// Whether closed segment `(a, b)`'s axis-aligned bounding box contains `p`.
#[inline]
fn segment_aabb_contains(a: XY, b: XY, p: XY) -> bool {
    let (minx, maxx) = if a.x <= b.x { (a.x, b.x) } else { (b.x, a.x) };
    let (miny, maxy) = if a.y <= b.y { (a.y, b.y) } else { (b.y, a.y) };
    p.x >= minx && p.x <= maxx && p.y >= miny && p.y <= maxy
}

/// Whether `point` lies strictly outside `ring`'s axis-aligned bounding box
/// (so `ring` cannot touch or enclose `point` or any sufficiently small ball
/// around `point`).
fn ring_bounds_strictly_exclude(ring: &impl crate::geometry::Coordinates, point: XY) -> bool {
    if let Some((xs, ys)) = ring.xy_columns() {
        if xs.is_empty() {
            return true;
        }
        let [minx, miny, maxx, maxy] = crate::geometry::xy_bounds_columns(xs, ys);
        return point.x < minx || point.x > maxx || point.y < miny || point.y > maxy;
    }
    let count = ring.coord_count();
    if count == 0 {
        return true;
    }
    let first = ring.nth_coord(0).xy();
    let mut minx = first.x;
    let mut maxx = first.x;
    let mut miny = first.y;
    let mut maxy = first.y;
    for index in 1..count {
        let p = ring.nth_coord(index).xy();
        if p.x < minx {
            minx = p.x;
        }
        if p.x > maxx {
            maxx = p.x;
        }
        if p.y < miny {
            miny = p.y;
        }
        if p.y > maxy {
            maxy = p.y;
        }
    }
    point.x < minx || point.x > maxx || point.y < miny || point.y > maxy
}

/// Certify that vertex `index` of a closed shell ring has occupied areal
/// support in any sufficiently small ball `B(v, eps)` around `v`:
/// 1. The two incident edges `(prev, v)` and `(v, next)` meet at a strict angle
///    (`orient2d(prev, v, next) != 0`), so `v` is not a collinear fold or 1D
///    retraced spike.
/// 2. No other (non-incident) segment of `shell` has an AABB containing `v`, so
///    within `B(v, eps)` the only shell boundary segments are the two rays from
///    `v`, whose winding parity differs by 1 across the corner — guaranteeing
///    at least one occupied wedge in `B(v, eps)`.
///
/// Callers with holes must also verify that every hole's AABB strictly excludes
/// `v` so no hole can touch or surround `B(v, eps)`.
fn shell_vertex_is_isolated_corner(
    shell: &impl crate::geometry::Coordinates,
    index: usize,
) -> bool {
    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::tessellation::exact::orient2d;

    if let Some((xs, ys)) = shell.xy_columns() {
        let count = xs.len().min(ys.len());
        if count < 4 {
            return false;
        }
        let n = count.wrapping_sub(1);
        let vertex_index = if index >= n { 0 } else { index };
        let prev_index = if vertex_index == 0 {
            n.wrapping_sub(1)
        } else {
            vertex_index.wrapping_sub(1)
        };
        let next_index = if vertex_index.wrapping_add(1) == n {
            0
        } else {
            vertex_index.wrapping_add(1)
        };
        let xy = |i: usize| {
            XY::new(
                *xs.get(i).expect("ring x index in bounds"),
                *ys.get(i).expect("ring y index in bounds"),
            )
        };
        let prev = xy(prev_index);
        let curr = xy(vertex_index);
        let next = xy(next_index);
        if orient2d(prev, curr, next) == ExactSign::Zero {
            return false;
        }
        let mut a = xy(0);
        for (edge_index, (&bx, &by)) in std::iter::zip(
            xs.get(1..count).expect("ring x tail"),
            ys.get(1..count).expect("ring y tail"),
        )
        .enumerate()
        {
            let b = XY::new(bx, by);
            if edge_index != prev_index
                && edge_index != vertex_index
                && segment_aabb_contains(a, b, curr)
            {
                return false;
            }
            a = b;
        }
        return true;
    }
    let count = shell.coord_count();
    if count < 4 {
        return false;
    }
    let n = count.wrapping_sub(1);
    let vertex_index = if index >= n { 0 } else { index };
    let prev_index = if vertex_index == 0 {
        n.wrapping_sub(1)
    } else {
        vertex_index.wrapping_sub(1)
    };
    let next_index = if vertex_index.wrapping_add(1) == n {
        0
    } else {
        vertex_index.wrapping_add(1)
    };
    let prev = shell.nth_coord(prev_index).xy();
    let curr = shell.nth_coord(vertex_index).xy();
    let next = shell.nth_coord(next_index).xy();
    if orient2d(prev, curr, next) == ExactSign::Zero {
        return false;
    }
    let mut a = shell.nth_coord(0).xy();
    for edge_index in 0..n {
        let b = shell.nth_coord(edge_index.wrapping_add(1)).xy();
        if edge_index != prev_index
            && edge_index != vertex_index
            && segment_aabb_contains(a, b, curr)
        {
            return false;
        }
        a = b;
    }
    true
}

fn polygon_row_intersects_rect(rect: Bounds, row: ShapeRow<'_>) -> Option<bool> {
    let mut rings = row.polygon_rings()?;
    let shell = rings.next()?;
    let shell_hit = ring_rect_hit(&shell, rect);
    let mut first_hole = rings.next();

    let mut any_ring_hits = !matches!(shell_hit, RingRectHit::None);
    let mut vertex_in_rect = match shell_hit {
        RingRectHit::Vertex { point, index } => {
            if point.x > rect.minx()
                && point.x < rect.maxx()
                && point.y > rect.miny()
                && point.y < rect.maxy()
                && shell_vertex_is_isolated_corner(&shell, index)
            {
                let clear_of_holes = first_hole.as_ref().is_none_or(|hole0| {
                    ring_bounds_strictly_exclude(hole0, point)
                        && row
                            .polygon_rings()
                            .expect("polygon row has rings")
                            .skip(2)
                            .all(|hole| ring_bounds_strictly_exclude(&hole, point))
                });
                if clear_of_holes {
                    return Some(true);
                }
            }
            Some(point)
        },
        RingRectHit::None | RingRectHit::Crossing => None,
    };

    if let Some(v) = vertex_in_rect
        && let Ok(probe) = Point::new(v.x, v.y)
        && cartesian_row_point_location(row, probe, false) != Loc::Exterior
    {
        return Some(true);
    }

    if vertex_in_rect.is_none() {
        for hole in first_hole.take().into_iter().chain(rings) {
            match ring_rect_hit(&hole, rect) {
                RingRectHit::None => {},
                RingRectHit::Crossing => {
                    any_ring_hits = true;
                },
                RingRectHit::Vertex { point, .. } => {
                    any_ring_hits = true;
                    vertex_in_rect = Some(point);
                    break;
                },
            }
        }
        if let Some(v) = vertex_in_rect
            && let Ok(probe) = Point::new(v.x, v.y)
            && cartesian_row_point_location(row, probe, false) != Loc::Exterior
        {
            return Some(true);
        }
    }

    let corners = [
        (rect.minx(), rect.miny()),
        (rect.maxx(), rect.miny()),
        (rect.maxx(), rect.maxy()),
        (rect.minx(), rect.maxy()),
    ];
    let first_probe = Point::new(corners[0].0, corners[0].1).ok()?;
    let first_loc = cartesian_row_point_location(row, first_probe, false);
    if !any_ring_hits {
        // No ring boundary meets the closed rectangle, so the entire
        // rectangle lies in one connected component of R^2 \ (U rings).
        return Some(first_loc != Loc::Exterior);
    }
    if first_loc != Loc::Exterior {
        return Some(true);
    }
    for &(cx, cy) in &corners[1..] {
        if let Ok(probe) = Point::new(cx, cy)
            && cartesian_row_point_location(row, probe, false) != Loc::Exterior
        {
            return Some(true);
        }
    }
    None
}

fn polygon_part_intersects_rect(rect: Bounds, polygon: &crate::geometry::Polygon) -> Option<bool> {
    if let Some(bounds) = polygon.bounds()
        && !bounds.intersects(rect)
    {
        return Some(false);
    }
    let shell_hit = ring_rect_hit(&polygon.shell, rect);
    let mut any_ring_hits = !matches!(shell_hit, RingRectHit::None);
    let mut vertex_in_rect = match shell_hit {
        RingRectHit::Vertex { point, index } => {
            if point.x > rect.minx()
                && point.x < rect.maxx()
                && point.y > rect.miny()
                && point.y < rect.maxy()
                && shell_vertex_is_isolated_corner(&polygon.shell, index)
                && polygon
                    .holes
                    .iter()
                    .all(|hole| ring_bounds_strictly_exclude(hole, point))
            {
                return Some(true);
            }
            Some(point)
        },
        RingRectHit::None | RingRectHit::Crossing => None,
    };

    let probe_polygon = |point: XY| -> Option<bool> {
        let probe = Point::new(point.x, point.y).ok()?;
        Some(cartesian_polygon_point_location(polygon, probe) != Loc::Exterior)
    };

    if let Some(v) = vertex_in_rect
        && probe_polygon(v) == Some(true)
    {
        return Some(true);
    }
    if vertex_in_rect.is_none() {
        for hole in polygon.holes.iter() {
            match ring_rect_hit(hole, rect) {
                RingRectHit::None => {},
                RingRectHit::Crossing => {
                    any_ring_hits = true;
                },
                RingRectHit::Vertex { point, .. } => {
                    any_ring_hits = true;
                    vertex_in_rect = Some(point);
                    break;
                },
            }
        }
        if let Some(v) = vertex_in_rect
            && probe_polygon(v) == Some(true)
        {
            return Some(true);
        }
    }

    let corners = [
        XY::new(rect.minx(), rect.miny()),
        XY::new(rect.maxx(), rect.miny()),
        XY::new(rect.maxx(), rect.maxy()),
        XY::new(rect.minx(), rect.maxy()),
    ];
    let first_occupied = probe_polygon(corners[0])?;
    if !any_ring_hits {
        return Some(first_occupied);
    }
    if first_occupied {
        return Some(true);
    }
    for &corner in &corners[1..] {
        if probe_polygon(corner) == Some(true) {
            return Some(true);
        }
    }
    None
}

fn rectangle_intersects_shape(
    rect: Bounds,
    shape: &Shape,
    owners: &mut Option<crate::geometry::SharedShapeOwners>,
) -> Option<bool> {
    match shape {
        Shape::Empty(..) => Some(false),
        Shape::Point(point) => Some(rect.contains_point(point.xy())),
        Shape::MultiPoint(points) => Some(
            std::iter::zip(points.xs(), points.ys())
                .any(|(&x, &y)| rect.contains_point(XY::new(x, y))),
        ),
        Shape::LineString(line) => Some(coords_intersect_rect(line, rect)),
        Shape::MultiLineString(lines) => {
            Some(lines.iter().any(|line| coords_intersect_rect(line, rect)))
        },
        Shape::Polygon(_) => polygon_row_intersects_rect(rect, ShapeRow::Shape(shape)),
        Shape::MultiPolygon(polygons) => {
            let mut any_unknown = false;
            for polygon in polygons.iter() {
                match polygon_part_intersects_rect(rect, polygon) {
                    Some(true) => return Some(true),
                    Some(false) => {},
                    None => any_unknown = true,
                }
            }
            (!any_unknown).then_some(false)
        },
        Shape::GeometryCollection(parts) => {
            let state =
                owners.get_or_insert_with(crate::geometry::SharedShapeOwners::for_collections);
            if !state.first_collection(parts.as_slice(), parts.members_are_shared()) {
                return Some(false);
            }
            let mut any_unknown = false;
            for part in parts {
                match rectangle_intersects_shape(rect, part, owners) {
                    Some(true) => return Some(true),
                    Some(false) => {},
                    None => any_unknown = true,
                }
            }
            (!any_unknown).then_some(false)
        },
    }
}

/// Exact Cartesian `intersects` fast path when one operand is a certified filled
/// axis-aligned rectangle `rect` and the other is `row` (whose bounds already
/// overlap `rect`). Returns `None` for cases that require the general DE-9IM
/// evaluator (for example, a narrow polygon or cancelled spur piercing across
/// `rect` with no vertex inside and all four corners outside).
pub(crate) fn rectangle_intersects_row(rect: Bounds, row: ShapeRow<'_>) -> Option<bool> {
    if let Some(point) = row.point() {
        return Some(rect.contains_point(point.xy()));
    }
    if let Some(line) = row.line_coords() {
        return Some(coords_intersect_rect(&line, rect));
    }
    if row.polygon_rings().is_some() {
        return polygon_row_intersects_rect(rect, row);
    }
    let shape = match row {
        ShapeRow::Shape(shape) => shape,
        ShapeRow::Handle(plan) => plan.shape(),
        ShapeRow::Point(_) | ShapeRow::Packed(_) => return None,
    };
    let mut owners = None;
    rectangle_intersects_shape(rect, shape, &mut owners)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::parse_wkt;

    #[test]
    fn rectangle_intersects_row_handles_multipart_and_collections() {
        let rect = Bounds::new(0.0, 0.0, 2.0, 2.0).unwrap();
        let mp_hit = parse_wkt("MULTIPOINT ((5 5), (1 1))").unwrap();
        let mp_miss = parse_wkt("MULTIPOINT ((5 5), (-1 -1))").unwrap();
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mp_hit)),
            Some(true)
        );
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mp_miss)),
            Some(false)
        );

        let mls_hit = parse_wkt("MULTILINESTRING ((5 5, 6 6), (-1 1, 3 1))").unwrap();
        let mls_miss = parse_wkt("MULTILINESTRING ((5 5, 6 6), (-2 -2, -1 -2))").unwrap();
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mls_hit)),
            Some(true)
        );
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mls_miss)),
            Some(false)
        );

        let mpoly_hit =
            parse_wkt("MULTIPOLYGON (((5 5, 6 5, 6 6, 5 6, 5 5)), ((1 1, 3 1, 3 3, 1 3, 1 1)))")
                .unwrap();
        let mpoly_miss = parse_wkt(
            "MULTIPOLYGON (((5 5, 6 5, 6 6, 5 6, 5 5)), ((-3 -3, -1 -3, -1 -1, -3 -1, -3 -3)))",
        )
        .unwrap();
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mpoly_hit)),
            Some(true)
        );
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&mpoly_miss)),
            Some(false)
        );

        let gc_hit = Shape::geometry_collection(vec![mp_miss.clone(), mls_hit]).unwrap();
        let gc_miss = Shape::geometry_collection(vec![mp_miss, mpoly_miss]).unwrap();
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&gc_hit)),
            Some(true)
        );
        assert_eq!(
            rectangle_intersects_row(rect, ShapeRow::Shape(&gc_miss)),
            Some(false)
        );
    }

    #[test]
    fn rectangle_intersects_row_preserves_cancelled_spur_semantics() {
        let rect = Bounds::new(0.5, 0.5, 1.5, 1.5).unwrap();
        // A polygon with a 1D retraced spur reaching strictly inside `rect` at (1, 1):
        // the spur cancels out of occupied areal support, so `intersects` must be false.
        let spur_poly =
            parse_wkt("POLYGON ((0 0, 2 0, 2 0.2, 1 1, 2 0.2, 2 0.4, 0 0.4, 0 0))").unwrap();
        let rect_shape =
            parse_wkt("POLYGON ((0.5 0.5, 1.5 0.5, 1.5 1.5, 0.5 1.5, 0.5 0.5))").unwrap();
        let expected = rect_shape.intersects(&spur_poly).unwrap();
        assert!(!expected);
        if let Some(fast) = rectangle_intersects_row(rect, ShapeRow::Shape(&spur_poly)) {
            assert_eq!(fast, expected);
        }
    }
}
