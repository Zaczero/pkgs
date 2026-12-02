//! Geographic predicate preflight over borrowed packed coordinates.

use std::ops::Range;

use super::{LineColumns, PackedColumns, PointColumns, PolygonColumns, XyColumns};
use crate::geographic::GeographicFrame;
use crate::geometry::storage::RowSelectionRef;
use crate::geometry::storage::validity::ValidityMask;
use crate::geometry::{CoordSeq, CsrOffsetWindow};

struct OrdinaryBounds {
    longitude: f64,
    half_period: f64,
    pole: f64,
}

impl OrdinaryBounds {
    const fn new(frame: GeographicFrame) -> Self {
        Self {
            longitude: frame.longitude().ordinary_longitude_bound(),
            half_period: frame.longitude().half_period(),
            pole: frame.pole(),
        }
    }

    fn coordinate(&self, x: f64, y: f64) -> bool {
        x.abs() < self.longitude && y.abs() <= self.pole
    }

    fn xy(&self, xs: &[f64], ys: &[f64]) -> bool {
        xs.iter().zip(ys).all(|(&x, &y)| self.coordinate(x, y))
    }

    fn chain(&self, xs: &[f64], ys: &[f64]) -> bool {
        let ordinary = |x: f64, y: f64| x.abs() < self.longitude && y.abs() < self.pole;
        let (Some((&first_x, remaining_xs)), Some((&first_y, remaining_ys))) =
            (xs.split_first(), ys.split_first())
        else {
            return xs.is_empty() && ys.is_empty();
        };
        if !ordinary(first_x, first_y) {
            return false;
        }
        let mut previous_x = first_x;
        for (&x, &y) in remaining_xs.iter().zip(remaining_ys) {
            if !ordinary(x, y) || (x - previous_x).abs() > self.half_period {
                return false;
            }
            previous_x = x;
        }
        true
    }

    fn chains<Level: Copy>(&self, coords: &CoordSeq, window: CsrOffsetWindow<'_, Level>) -> bool {
        if window.row_count() == 0 {
            return true;
        }
        let Some(XyColumns { mut xs, mut ys }) = xy_window(coords, window.values()) else {
            return false;
        };
        // Admission makes the row lengths telescope to the borrowed coordinate span.
        for len in window.row_lengths() {
            let (run_xs, rest_xs) = xs.split_at(len);
            let (run_ys, rest_ys) = ys.split_at(len);
            if !self.chain(run_xs, run_ys) {
                return false;
            }
            xs = rest_xs;
            ys = rest_ys;
        }
        true
    }

    fn line_columns(&self, columns: &LineColumns<'_>) -> bool {
        if let Some(rows) = dense_window(
            columns.selection(),
            columns.offsets.len().saturating_sub(1),
            columns.missing,
        ) {
            return columns
                .offsets
                .window(rows)
                .is_ok_and(|window| self.chains(columns.coords, window));
        }
        (0..columns.rows()).all(|logical| {
            columns.is_missing(logical)
                || xy_window(columns.coords, columns.row_window(logical))
                    .is_some_and(|xy| self.chain(xy.xs, xy.ys))
        })
    }

    fn polygon_columns(&self, columns: &PolygonColumns<'_>) -> bool {
        let chains = |rings| {
            columns
                .ring_offsets
                .window(rings)
                .is_ok_and(|window| self.chains(columns.coords, window))
        };
        if let Some(rows) = dense_window(
            columns.row_map,
            columns.polygon_offsets.len().saturating_sub(1),
            columns.missing,
        ) {
            return columns
                .polygon_offsets
                .window(rows)
                .is_ok_and(|window| chains(window.values()));
        }
        (0..columns.rows())
            .all(|logical| columns.is_missing(logical) || chains(columns.polygon_rings(logical)))
    }

    fn point_columns(&self, columns: &PointColumns<'_>) -> bool {
        if let Some(xy) = columns.contiguous_xy() {
            return self.xy(xy.xs, xy.ys);
        }
        for (_, physical) in columns.rows().cursor() {
            let Some(physical) = physical else {
                continue;
            };
            let (x, y) = columns.physical_xy_at(physical);
            if !self.coordinate(x, y) {
                return false;
            }
        }
        true
    }
}

impl PackedColumns<'_> {
    /// Certify frame-aware topology preflight directly from packed XY columns.
    ///
    /// Success proves that every coordinate is admitted and every line or ring
    /// edge has zero chart transit. A failed certificate leaves diagnostics and
    /// seam-fact computation to the ordered shape-row path.
    pub(crate) fn ordinary_geographic_predicates(&self, frame: GeographicFrame) -> bool {
        let bounds = OrdinaryBounds::new(frame);
        match self {
            Self::Points(columns) => bounds.point_columns(columns),
            Self::Lines(columns) => bounds.line_columns(columns),
            Self::Polygons(columns) => bounds.polygon_columns(columns),
        }
    }

    pub(crate) fn faithful_geographic_predicates(&self, frame: GeographicFrame) -> bool {
        if self.ordinary_geographic_predicates(frame) {
            return true;
        }
        match self {
            Self::Points(_) => false,
            Self::Lines(columns) => (0..columns.rows()).all(|row| {
                if columns.is_missing(row) {
                    return true;
                }
                xy_window(columns.coords, columns.row_window(row)).is_some_and(|xy| {
                    crate::geometry::faithful_geographic_chain(xy.xs, xy.ys, frame)
                })
            }),
            Self::Polygons(columns) => (0..columns.rows()).all(|row| {
                if columns.is_missing(row) {
                    return true;
                }
                let rings = columns.polygon_rings(row);
                if rings.is_empty() {
                    return true;
                }
                if rings.len() != 1 {
                    return false;
                }
                columns.ring_offsets.window(rings).is_ok_and(|window| {
                    xy_window(columns.coords, window.values()).is_some_and(|xy| {
                        crate::geometry::faithful_geographic_chain(xy.xs, xy.ys, frame)
                    })
                })
            }),
        }
    }
}

fn dense_window(
    selection: RowSelectionRef<'_>,
    physical_rows: usize,
    missing: Option<&ValidityMask>,
) -> Option<Range<usize>> {
    if missing.is_some() {
        return None;
    }
    let range = match selection {
        RowSelectionRef::Identity => 0..physical_rows,
        RowSelectionRef::Window { start, len } => start..start.checked_add(len)?,
        RowSelectionRef::Gather(_) => return None,
    };
    (range.end <= physical_rows).then_some(range)
}

/// Bind a value range to the actual coordinate owner once before walking runs.
fn xy_window(coords: &CoordSeq, vertices: Range<usize>) -> Option<XyColumns<'_>> {
    Some(XyColumns {
        xs: coords.xs().get(vertices.clone())?,
        ys: coords.ys().get(vertices)?,
    })
}
