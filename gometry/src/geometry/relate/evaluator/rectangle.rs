use super::*;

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
/// rectangle `rect`. Uses exact Shewchuk `orient2d` on the four corners once the
/// segment's bounding box overlaps `rect`.
fn segment_intersects_rect(a: XY, b: XY, rect: Bounds) -> bool {
    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::tessellation::exact::orient2d;

    if rect.contains_point(a) || rect.contains_point(b) {
        return true;
    }
    let seg_minx = a.x.min(b.x);
    let seg_maxx = a.x.max(b.x);
    let seg_miny = a.y.min(b.y);
    let seg_maxy = a.y.max(b.y);
    if seg_maxx < rect.minx()
        || seg_minx > rect.maxx()
        || seg_maxy < rect.miny()
        || seg_miny > rect.maxy()
    {
        return false;
    }
    let corners = [
        XY::new(rect.minx(), rect.miny()),
        XY::new(rect.maxx(), rect.miny()),
        XY::new(rect.maxx(), rect.maxy()),
        XY::new(rect.minx(), rect.maxy()),
    ];
    let first = orient2d(a, b, corners[0]);
    if first == ExactSign::Zero {
        return true;
    }
    for &corner in &corners[1..] {
        let sign = orient2d(a, b, corner);
        if sign != first {
            return true;
        }
    }
    false
}

fn coords_intersect_rect(coords: &impl crate::geometry::Coordinates, rect: Bounds) -> bool {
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

fn ring_rect_hit(coords: &impl crate::geometry::Coordinates, rect: Bounds) -> (bool, Option<XY>) {
    let count = coords.coord_count();
    if count == 0 {
        return (false, None);
    }
    let mut prev = coords.nth_coord(0).xy();
    if rect.contains_point(prev) {
        return (true, Some(prev));
    }
    let mut any_hit = false;
    for index in 1..count {
        let next = coords.nth_coord(index).xy();
        if rect.contains_point(next) {
            return (true, Some(next));
        }
        if !any_hit && segment_intersects_rect(prev, next, rect) {
            any_hit = true;
        }
        prev = next;
    }
    (any_hit, None)
}

/// Exact Cartesian `intersects` fast path when one operand is a certified filled
/// axis-aligned rectangle `rect` and the other is `row` (whose bounds already
/// overlap `rect`). Returns `None` for cases that require the general DE-9IM
/// evaluator (for example, a narrow polygon or cancelled spur piercing across
/// `rect` with no vertex inside and all four corners outside).
pub(crate) fn rectangle_intersects_row(rect: Bounds, row: ShapeRow<'_>) -> Option<bool> {
    if let Some(line) = row.line_coords() {
        return Some(coords_intersect_rect(&line, rect));
    }
    if let Some(mut rings) = row.polygon_rings() {
        let shell = rings.next()?;
        let (mut any_ring_hits, mut vertex_in_rect) = ring_rect_hit(&shell, rect);
        if vertex_in_rect.is_none() {
            for hole in rings {
                let (hit, v) = ring_rect_hit(&hole, rect);
                any_ring_hits |= hit;
                if v.is_some() {
                    vertex_in_rect = v;
                    break;
                }
            }
        }
        if let Some(v) = vertex_in_rect
            && let Ok(probe) = Point::new(v.x, v.y)
            && cartesian_row_point_location(row, probe, false) != Loc::Exterior
        {
            return Some(true);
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
        return None;
    }
    None
}
