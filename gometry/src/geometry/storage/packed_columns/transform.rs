//! Vertex-only coordinate transport for selected packed rows.
//!
//! Coordinate and CSR outputs retain logical row order, missingness and gathers.
//! Callers own Space admission; coordinate failures are mapped back to source rows.

use super::map::transform_selected_coords;
use super::{
    CsrOffsetBuilder, PackedColumnOutput, PackedColumns, PointRows, TransformFailure, batch_err,
    csr_value_window, row_err, storage,
};
use crate::error::{BatchError, BatchResult};
use crate::geometry::storage::areal::{PolygonRegionRow, PolygonRegionsBuilder};

fn packed_transform_failure(failure: TransformFailure, row: Option<usize>) -> BatchError {
    match (failure.coordinate, row) {
        (Some(_), Some(row)) => row_err(row, failure.error),
        _ => batch_err(failure.error),
    }
}

fn point_row_for_coordinate(rows: PointRows<'_>, coordinate: usize) -> Option<usize> {
    rows.cursor()
        .filter_map(|(logical, physical)| physical.map(|_| logical))
        .nth(coordinate)
}

fn offset_row_for_coordinate(offsets: &[i32], coordinate: usize) -> Option<usize> {
    offsets
        .partition_point(|&end| end as usize <= coordinate)
        .checked_sub(1)
        .filter(|&row| row < offsets.len().saturating_sub(1))
}

fn polygon_row_for_coordinate(
    ring_offsets: &[i32],
    polygon_offsets: &[i32],
    coordinate: usize,
) -> Option<usize> {
    let ring = offset_row_for_coordinate(ring_offsets, coordinate)?;
    offset_row_for_coordinate(polygon_offsets, ring)
}

/// Transport selected stored records without adding computed-edge vertices.
///
/// Coordinate, CSR and selected polygon-region columns retain their one-for-one
/// correspondence. Missing rows contribute no coordinates, duplicate gathers
/// remain separate rows, and failures identify logical input rows. The caller
/// owns target-model and selected-region admission after coordinate execution.
/// Its callback retains the actual execution request through column transport.
pub(crate) fn map_selected_vertices(
    columns: PackedColumns<'_>,
    execute: impl Fn(
        &mut [f64],
        &mut [f64],
        crate::ZtLanes<'_>,
    ) -> std::result::Result<(), TransformFailure>,
    source_sheet: crate::crs::SourceCoordinateSheet,
) -> BatchResult<PackedColumnOutput> {
    match columns {
        PackedColumns::Points(points) => {
            let rows = points.rows();
            let count = rows.present_count();
            storage::admit_packed_coord_count(count).map_err(batch_err)?;
            let coords = transform_selected_coords(
                &execute,
                source_sheet,
                points.coords(),
                points.rows().cursor().filter_map(|(_, physical)| physical),
                count,
            )
            .map_err(|failure| {
                let row = failure
                    .coordinate
                    .and_then(|coordinate| point_row_for_coordinate(rows, coordinate));
                packed_transform_failure(failure, row)
            })?;
            Ok(PackedColumnOutput::Points(coords))
        },
        PackedColumns::Lines(lines) => {
            let coordinate_count = lines.materialized_present_vertices(2).map_err(batch_err)?;
            let mut offsets = CsrOffsetBuilder::with_capacity(lines.rows());
            let mut output_coordinate_count = 0_usize;
            for logical in 0..lines.rows() {
                if !lines.is_missing(logical) {
                    let len = lines.row_window(logical).len();
                    if len >= 2 {
                        output_coordinate_count = output_coordinate_count.wrapping_add(len);
                    }
                }
                offsets
                    .push_end(output_coordinate_count, i32::MAX as usize)
                    .map_err(batch_err)?;
            }
            debug_assert_eq!(output_coordinate_count, coordinate_count);
            let indices = (0..lines.rows()).flat_map(|logical| {
                if lines.is_missing(logical) || lines.row_window(logical).len() < 2 {
                    0..0
                } else {
                    lines.row_window(logical)
                }
            });
            let selected_offsets = offsets.finish(coordinate_count).map_err(batch_err)?;
            let coords = transform_selected_coords(
                &execute,
                source_sheet,
                lines.coords(),
                indices,
                coordinate_count,
            )
            .map_err(|failure| {
                let row = failure.coordinate.and_then(|coordinate| {
                    offset_row_for_coordinate(selected_offsets.as_slice(), coordinate)
                });
                packed_transform_failure(failure, row)
            })?;
            Ok(PackedColumnOutput::Lines {
                coords,
                offsets: selected_offsets,
            })
        },
        PackedColumns::Polygons(polygons) => {
            let (coordinate_count, ring_count) =
                polygons.materialized_present_sizes().map_err(batch_err)?;
            let mut rings = CsrOffsetBuilder::with_capacity(ring_count);
            let mut polygon_offsets = CsrOffsetBuilder::with_capacity(polygons.rows());
            let mut regions = PolygonRegionsBuilder::new(polygons.rows(), ring_count);
            let mut output_ring_count = 0_usize;
            let mut output_coordinate_count = 0_usize;
            for logical in 0..polygons.rows() {
                if polygons.is_missing(logical) {
                    regions.push(PolygonRegionRow::Empty, logical);
                } else {
                    let row_rings = polygons.polygon_rings(logical);
                    regions.push(
                        polygons
                            .regions
                            .row(polygons.row_map.physical(logical), row_rings.clone()),
                        logical,
                    );
                    if !row_rings.is_empty() {
                        let source = polygons.ring_offsets();
                        let source_coordinates = csr_value_window(source, row_rings.clone());
                        let output_start = output_coordinate_count;
                        let mut output_row_end = 0_usize;
                        for ring in row_rings.clone() {
                            output_row_end = output_row_end.wrapping_add(
                                csr_value_window(source, ring..ring.wrapping_add(1)).len(),
                            );
                            rings
                                .push_end(
                                    output_start.wrapping_add(output_row_end),
                                    i32::MAX as usize,
                                )
                                .map_err(batch_err)?;
                        }
                        output_coordinate_count =
                            output_coordinate_count.wrapping_add(source_coordinates.len());
                    }
                    output_ring_count = output_ring_count.wrapping_add(row_rings.len());
                }
                polygon_offsets
                    .push_end(output_ring_count, i32::MAX as usize)
                    .map_err(batch_err)?;
            }
            debug_assert_eq!(output_coordinate_count, coordinate_count);
            debug_assert_eq!(output_ring_count, ring_count);
            let selected_ring_offsets = rings.finish(coordinate_count).map_err(batch_err)?;
            let selected_polygon_offsets = polygon_offsets.finish(ring_count).map_err(batch_err)?;
            let indices = (0..polygons.rows())
                .filter(|&logical| !polygons.is_missing(logical))
                .flat_map(|logical| polygons.polygon_rings(logical))
                .flat_map(|ring| {
                    let source = polygons.ring_offsets();
                    csr_value_window(source, ring..ring.wrapping_add(1))
                });
            let coords = transform_selected_coords(
                &execute,
                source_sheet,
                polygons.coords(),
                indices,
                coordinate_count,
            )
            .map_err(|failure| {
                let row = failure.coordinate.and_then(|coordinate| {
                    polygon_row_for_coordinate(
                        selected_ring_offsets.as_slice(),
                        selected_polygon_offsets.as_slice(),
                        coordinate,
                    )
                });
                packed_transform_failure(failure, row)
            })?;
            let ring_offsets = selected_ring_offsets.cast_level();
            let polygon_offsets = selected_polygon_offsets.cast_level();
            let regions = regions
                .finish(coords.axes(), &ring_offsets, &polygon_offsets)
                .map_err(batch_err)?;
            Ok(PackedColumnOutput::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                regions,
            })
        },
    }
}
