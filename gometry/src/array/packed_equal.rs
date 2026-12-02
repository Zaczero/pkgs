//! Packed ordinate equality with shared scalar and vector tolerance semantics.

use std::simd::cmp::SimdPartialEq as _;

use pyo3::Python;

use crate::array::{PyGeometryArray, PyResult};
use crate::geometry::storage::packed_columns::{
    LineColumns, PackedColumns, PointColumns, PolygonColumns, XyColumns,
};
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, column_window};
use crate::geometry::{
    REDUCE_LANES, ReduceSimd, coord_within_simd, pair_select_mask, same_topological_coordinate,
    topology_coordinate_bits_simd,
};

/// `equals_exact` over two resolved packed line column sets.
fn packed_lines_equal_exact_columns_impl<const Z: bool, const M: bool>(
    left: &LineColumns<'_>,
    right: &LineColumns<'_>,
    tolerance: f64,
) -> Vec<bool> {
    use crate::geometry::columns_within;
    let left_coords = left.coords();
    let right_coords = right.coords();
    let rows = left.rows();
    if rows != right.rows()
        || (Z && left_coords.zs().is_some() != right_coords.zs().is_some())
        || (M && left_coords.ms().is_some() != right_coords.ms().is_some())
    {
        return vec![false; rows];
    }
    let left_xs = left_coords.xs();
    let left_ys = left_coords.ys();
    let right_xs = right_coords.xs();
    let right_ys = right_coords.ys();
    let zs = if Z {
        left_coords.zs().zip(right_coords.zs())
    } else {
        None
    };
    let ms = if M {
        left_coords.ms().zip(right_coords.ms())
    } else {
        None
    };
    (0..rows)
        .map(|row| {
            if left.is_missing(row) || right.is_missing(row) {
                return false;
            }
            let lw = left.row_window(row);
            let rw = right.row_window(row);
            lw.len() == rw.len()
                && columns_within(
                    column_window(left_xs, &lw),
                    column_window(right_xs, &rw),
                    tolerance,
                )
                && columns_within(
                    column_window(left_ys, &lw),
                    column_window(right_ys, &rw),
                    tolerance,
                )
                && zs.is_none_or(|(l, r)| {
                    columns_within(column_window(l, &lw), column_window(r, &rw), tolerance)
                })
                && ms.is_none_or(|(l, r)| {
                    columns_within(column_window(l, &lw), column_window(r, &rw), tolerance)
                })
        })
        .collect()
}

/// `equals_exact` over two resolved packed polygon column sets.
fn packed_polygons_equal_exact_columns_impl<const Z: bool, const M: bool>(
    left: &PolygonColumns<'_>,
    right: &PolygonColumns<'_>,
    tolerance: f64,
) -> Vec<bool> {
    use crate::geometry::columns_within;
    let left_coords = left.coords();
    let right_coords = right.coords();
    let rows = left.rows();
    if rows != right.rows()
        || (Z && left_coords.zs().is_some() != right_coords.zs().is_some())
        || (M && left_coords.ms().is_some() != right_coords.ms().is_some())
    {
        return vec![false; rows];
    }
    let left_xs = left_coords.xs();
    let left_ys = left_coords.ys();
    let right_xs = right_coords.xs();
    let right_ys = right_coords.ys();
    let zs = if Z {
        left_coords.zs().zip(right_coords.zs())
    } else {
        None
    };
    let ms = if M {
        left_coords.ms().zip(right_coords.ms())
    } else {
        None
    };
    (0..rows)
        .map(|row| {
            if left.is_missing(row) || right.is_missing(row) {
                return false;
            }
            let left_row = left.packed_row(row);
            let right_row = right.packed_row(row);
            if left_row.polygon_region() != right_row.polygon_region() {
                return false;
            }
            let left_rings = left_row
                .polygon_rings()
                .expect("packed polygon row has a ring range");
            let right_rings = right_row
                .polygon_rings()
                .expect("packed polygon row has a ring range");
            if left_rings.len() != right_rings.len()
                || left_rings.clone().zip(right_rings).any(|(left, right)| {
                    left_row
                        .polygon_ring_window(left)
                        .expect("ring lies in its admitted polygon row")
                        .len()
                        != right_row
                            .polygon_ring_window(right)
                            .expect("ring lies in its admitted polygon row")
                            .len()
                })
            {
                return false;
            }
            if left_rings.is_empty() {
                return true;
            }
            let lw = left_row
                .vertex_window()
                .expect("present polygon row has a vertex window");
            let rw = right_row
                .vertex_window()
                .expect("present polygon row has a vertex window");
            columns_within(
                column_window(left_xs, &lw),
                column_window(right_xs, &rw),
                tolerance,
            ) && columns_within(
                column_window(left_ys, &lw),
                column_window(right_ys, &rw),
                tolerance,
            ) && zs.is_none_or(|(l, r)| {
                columns_within(column_window(l, &lw), column_window(r, &rw), tolerance)
            }) && ms.is_none_or(|(l, r)| {
                columns_within(column_window(l, &lw), column_window(r, &rw), tolerance)
            })
        })
        .collect()
}

/// `equals_exact` over two resolved packed point column sets.
#[expect(
    clippy::indexing_slicing,
    reason = "PointColumns cursors yield admitted physical rows; retain direct scalar coordinate-lane reads"
)]
fn packed_points_equal_exact_columns_impl<const Z: bool, const M: bool>(
    left: &PointColumns<'_>,
    right: &PointColumns<'_>,
    tolerance: f64,
) -> Vec<bool> {
    let left_coords = left.coords();
    let right_coords = right.coords();
    let rows = left.len();
    if rows != right.len()
        || (Z && left_coords.zs().is_some() != right_coords.zs().is_some())
        || (M && left_coords.ms().is_some() != right_coords.ms().is_some())
    {
        return vec![false; rows];
    }
    if let (Some(left_xy), Some(right_xy)) = (left.contiguous_xy(), right.contiguous_xy()) {
        return packed_points_equal_contiguous::<Z, M>(left, right, &left_xy, &right_xy, tolerance);
    }
    let XyColumns {
        xs: left_xs,
        ys: left_ys,
    } = left.physical_xy();
    let XyColumns {
        xs: right_xs,
        ys: right_ys,
    } = right.physical_xy();
    let zs = if Z {
        left_coords.zs().zip(right_coords.zs())
    } else {
        None
    };
    let ms = if M {
        left_coords.ms().zip(right_coords.ms())
    } else {
        None
    };
    // Both cursors cover the same admitted logical length, including missing rows.
    left.rows()
        .cursor()
        .zip(right.rows().cursor())
        .map(|((_, left_physical), (_, right_physical))| {
            let (Some(l), Some(r)) = (left_physical, right_physical) else {
                return false;
            };
            let mut equal = ordinate_equal(left_xs[l], right_xs[r], tolerance)
                && ordinate_equal(left_ys[l], right_ys[r], tolerance);
            // Preflight rejected asymmetric axes; no pair means ignored or absent on both.
            equal &= zs.is_none_or(|(a, b)| ordinate_equal(a[l], b[r], tolerance));
            equal &= ms.is_none_or(|(a, b)| ordinate_equal(a[l], b[r], tolerance));
            equal
        })
        .collect()
}

fn packed_points_equal_contiguous<const Z: bool, const M: bool>(
    left: &PointColumns<'_>,
    right: &PointColumns<'_>,
    left_xy: &XyColumns<'_>,
    right_xy: &XyColumns<'_>,
    tolerance: f64,
) -> Vec<bool> {
    let XyColumns {
        xs: left_xs,
        ys: left_ys,
    } = left_xy;
    let XyColumns {
        xs: right_xs,
        ys: right_ys,
    } = right_xy;
    let rows = left_xs.len();
    let mut out = vec![false; rows];
    if tolerance == 0.0 && !Z && !M {
        pair_select_mask(
            left_xs,
            left_ys,
            right_xs,
            right_ys,
            &mut out,
            |lxi, lyi, rxi, ryi| {
                same_topological_coordinate(lxi, rxi) && same_topological_coordinate(lyi, ryi)
            },
            |lx, ly, rx, ry| {
                topology_coordinate_bits_simd(lx).simd_eq(topology_coordinate_bits_simd(rx))
                    & topology_coordinate_bits_simd(ly).simd_eq(topology_coordinate_bits_simd(ry))
            },
        );
        return out;
    }
    let tolerances = ReduceSimd::splat(tolerance);
    pair_select_mask(
        left_xs,
        left_ys,
        right_xs,
        right_ys,
        &mut out,
        |lxi, lyi, rxi, ryi| {
            ordinate_equal(lxi, rxi, tolerance) && ordinate_equal(lyi, ryi, tolerance)
        },
        |lx, ly, rx, ry| {
            let x_within = coord_within_simd(lx, rx, tolerances);
            let y_within = coord_within_simd(ly, ry, tolerances);
            x_within & y_within
        },
    );
    if (Z && left.coords().zs().is_some()) || (M && left.coords().ms().is_some()) {
        // XY already has a borrowed window. Only resolve owned coordinate
        // views if there are additional ordinates to compare.
        let left_coords = left.contiguous_coords().expect("contiguous point columns");
        let right_coords = right.contiguous_coords().expect("contiguous point columns");
        if Z {
            apply_optional_ordinate_equal(&mut out, left_coords.zs(), right_coords.zs(), tolerance);
        }
        if M {
            apply_optional_ordinate_equal(&mut out, left_coords.ms(), right_coords.ms(), tolerance);
        }
    }
    out
}

fn ordinate_equal(left: f64, right: f64, tolerance: f64) -> bool {
    (left - right).abs() <= tolerance || same_topological_coordinate(left, right)
}

fn apply_optional_ordinate_equal(
    out: &mut [bool],
    left: Option<&[f64]>,
    right: Option<&[f64]>,
    tolerance: f64,
) {
    match (left, right) {
        (Some(left), Some(right)) => {
            let (slots, tail) = out.as_chunks_mut::<REDUCE_LANES>();
            let (left, left_tail) = left.as_chunks::<REDUCE_LANES>();
            let (right, right_tail) = right.as_chunks::<REDUCE_LANES>();
            let tolerance_lanes = ReduceSimd::splat(tolerance);
            for ((slots, left), right) in slots.iter_mut().zip(left).zip(right) {
                let active = std::simd::Mask::<i64, REDUCE_LANES>::from_array(*slots);
                if active.any() {
                    let equal = coord_within_simd(
                        ReduceSimd::from_array(*left),
                        ReduceSimd::from_array(*right),
                        tolerance_lanes,
                    );
                    *slots = (active & equal).to_array();
                }
            }
            for (slot, (&l, &r)) in tail.iter_mut().zip(std::iter::zip(left_tail, right_tail)) {
                if *slot {
                    *slot = ordinate_equal(l, r, tolerance);
                }
            }
        },
        (None, None) => {},
        _ => out.fill(false),
    }
}

/// Packed line/polygon/point `equals_exact` through the detached column layer.
pub(crate) fn pair_packed_equals_exact(
    py: Python<'_>,
    left: &PyGeometryArray,
    right: &PyGeometryArray,
    tolerance: f64,
    include_z: bool,
    include_m: bool,
) -> PyResult<Option<Vec<bool>>> {
    crate::geometry::dispatch_axes!((include_z, include_m), HAS_Z, HAS_M, {
        pair_packed_equals_exact_impl::<HAS_Z, HAS_M>(py, left, right, tolerance)
    })
}

fn pair_packed_equals_exact_impl<const Z: bool, const M: bool>(
    py: Python<'_>,
    left: &PyGeometryArray,
    right: &PyGeometryArray,
    tolerance: f64,
) -> PyResult<Option<Vec<bool>>> {
    let both_points = matches!(
        (left.storage(), right.storage()),
        (
            GeometryArrayStorage::Packed(PackedStorage::Points { .. }),
            GeometryArrayStorage::Packed(PackedStorage::Points { .. })
        )
    );
    let both_lines = matches!(
        (left.storage(), right.storage()),
        (
            GeometryArrayStorage::Packed(PackedStorage::Lines { .. }),
            GeometryArrayStorage::Packed(PackedStorage::Lines { .. })
        )
    );
    let both_polys = matches!(
        (left.storage(), right.storage()),
        (
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. }),
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. })
        )
    );
    if !both_points && !both_lines && !both_polys {
        return Ok(None);
    }
    PyGeometryArray::pair_packed_columns_detached(py, left, right, move |left, right| {
        Ok(match (left, right) {
            (PackedColumns::Points(left), PackedColumns::Points(right)) => {
                packed_points_equal_exact_columns_impl::<Z, M>(&left, &right, tolerance)
            },
            (PackedColumns::Lines(left), PackedColumns::Lines(right)) => {
                packed_lines_equal_exact_columns_impl::<Z, M>(&left, &right, tolerance)
            },
            (PackedColumns::Polygons(left), PackedColumns::Polygons(right)) => {
                packed_polygons_equal_exact_columns_impl::<Z, M>(&left, &right, tolerance)
            },
            _ => unreachable!("storage kinds matched above"),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::apply_optional_ordinate_equal;

    #[test]
    fn optional_ordinates_preserve_masks_tolerance_and_nonfinite_identity() {
        let nan = f64::from_bits(0x7FF8_0000_0000_0001);
        let other_nan = f64::from_bits(0x7FF8_0000_0000_0002);
        let cases = [
            (0.0, -0.0, true),
            (1.0, 1.25, true),
            (1.0, 1.5, false),
            (nan, nan, true),
            (nan, other_nan, false),
            (f64::INFINITY, f64::INFINITY, true),
            (f64::INFINITY, f64::NEG_INFINITY, false),
            (f64::MAX, -f64::MAX, false),
        ];
        for len in [0, 1, 7, 8, 9, 15, 16, 17, 33] {
            // Rotate the known answers so each exceptional pair also reaches
            // a vector position and the scalar suffix.
            for offset in 0..cases.len() {
                let rows: Vec<_> = cases.iter().cycle().skip(offset).take(len).collect();
                let left: Vec<_> = rows.iter().map(|row| row.0).collect();
                let right: Vec<_> = rows.iter().map(|row| row.1).collect();
                for mask in [
                    vec![true; len],
                    vec![false; len],
                    (0..len).map(|row| row % 2 == 0).collect(),
                ] {
                    let expected: Vec<_> = mask
                        .iter()
                        .zip(&rows)
                        .map(|(&active, row)| active && row.2)
                        .collect();
                    let mut actual = mask;
                    apply_optional_ordinate_equal(&mut actual, Some(&left), Some(&right), 0.25);
                    assert_eq!(actual, expected, "len={len}, offset={offset}");
                }
            }
        }
    }

    #[test]
    fn absent_optional_ordinates_preserve_or_clear_existing_results() {
        let mut slots = [true, false, true];
        apply_optional_ordinate_equal(&mut slots, None, None, 0.0);
        assert_eq!(slots, [true, false, true]);
        apply_optional_ordinate_equal(&mut slots, Some(&[1.0, 2.0, 3.0]), None, 0.0);
        assert_eq!(slots, [false; 3]);
        slots = [true, false, true];
        apply_optional_ordinate_equal(&mut slots, None, Some(&[1.0, 2.0, 3.0]), 0.0);
        assert_eq!(slots, [false; 3]);
    }
}
