//! `ListArray` bulk constructors: CSR ingestion from index/kernel row
//! outputs (usize ids cast zero-copy to i64) plus the ragged-row
//! collectors for geometry and cell fan-outs.

use pyo3::Python;

use crate::CsrBuilder;
use crate::error::{ResourceError, Result};
use crate::geometry::publication::FinishedGeometry;
use crate::geometry::storage::ValidityMask;
use crate::geometry::{GeometryErrorKind, TopologyDomain};
use crate::py::list_array::{
    Arc, GridKind, ListArray, ListArrayValues, PyCellArray, PyGeometryArray, PyResult, Shape,
    SharedSlice,
};

pub(super) fn validate_csr_offsets(offsets: &[i64], values_len: usize) -> Result<usize> {
    let values_len = i64::try_from(values_len)
        .map_err(|_| GeometryErrorKind::message("CSR values length does not fit in int64"))?;
    if offsets.first() != Some(&0) || offsets.last() != Some(&values_len) || !offsets.is_sorted() {
        return Err(GeometryErrorKind::message("invalid CSR offsets"));
    }
    Ok(offsets.len().wrapping_sub(1))
}

impl ListArray {
    pub(crate) fn from_finished(finished: FinishedGeometry) -> Result<Self> {
        let (groups, frame) = finished.into_groups()?;
        let row_count = groups.offsets.len().checked_sub(1).ok_or_else(|| {
            crate::geometry::GeometryErrorKind::Invalid(
                "finished ListArray storage has no terminal offset".into(),
            )
        })?;
        let values = PyGeometryArray::from_admitted_rows(
            groups.values,
            frame,
            crate::array::ComputedCaches::fresh(),
        );
        Ok(Self {
            values: ListArrayValues::Geometry(Arc::new(values)),
            offsets: SharedSlice::from_vec(groups.offsets),
            rows: 0..row_count,
            missing: groups.missing,
        })
    }

    pub(super) fn from_int64_values_csr(ids: Vec<i64>, offsets: Vec<i64>) -> Result<Self> {
        let row_count = validate_csr_offsets(&offsets, ids.len())?;
        Ok(Self {
            values: ListArrayValues::Int64(SharedSlice::from_vec(ids)),
            offsets: SharedSlice::from_vec(offsets),
            rows: 0..row_count,
            missing: None,
        })
    }

    /// Adopt an already-built int64 CSR batch — the zero-copy hand-off from
    /// kernels that stream matches directly.
    pub fn from_int64_csr(ids: Vec<usize>, offsets: Vec<i64>) -> Result<Self> {
        Self::from_int64_values_csr(Self::cast_usize_vec(ids)?, offsets)
    }

    /// Adopt a CSR batch produced directly by a crate-owned [`CsrBuilder`]
    /// whose offsets are guaranteed monotonic, zero-origin, and matched to
    /// `ids.len()`.
    pub(crate) fn from_int64_csr_trusted(ids: Vec<usize>, offsets: Vec<i64>) -> Result<Self> {
        debug_assert!(validate_csr_offsets(&offsets, ids.len()).is_ok());
        let row_count = offsets.len().wrapping_sub(1);
        Ok(Self {
            values: ListArrayValues::Int64(SharedSlice::from_vec(Self::cast_usize_vec(ids)?)),
            offsets: SharedSlice::from_vec(offsets),
            rows: 0..row_count,
            missing: None,
        })
    }

    // Row ids are bounded by `isize::MAX` (the Vec length bound), so they
    // always fit in i64; the in-place cast reuses that allocation on 64-bit
    // targets. The fallback arm only fires on an allocation-layout mismatch.
    fn cast_usize_vec(values: Vec<usize>) -> Result<Vec<i64>> {
        crate::collections::try_cast_vec_in_place(values).or_else(|values| {
            values
                .into_iter()
                .map(|value| {
                    i64::try_from(value).map_err(|_| {
                        ResourceError::SizeOverflowContext("index does not fit in int64").into()
                    })
                })
                .collect::<Result<Vec<_>>>()
        })
    }

    pub(super) fn from_geometry_csr(values: PyGeometryArray, offsets: Vec<i64>) -> Result<Self> {
        let row_count = validate_csr_offsets(&offsets, values.len())?;
        Ok(Self {
            values: ListArrayValues::Geometry(Arc::new(values)),
            offsets: SharedSlice::from_vec(offsets),
            rows: 0..row_count,
            missing: None,
        })
    }

    /// Adopt a packed line column whose rows are already grouped by input
    /// provenance: `group_offsets` counts LineString rows in `coords`/`line_offsets`.
    pub(crate) fn from_packed_line_groups(
        frame: crate::Frame,
        coords: crate::geometry::CoordSeq,
        line_offsets: crate::geometry::CsrOffsetColumn,
        group_offsets: Vec<i64>,
        missing: Option<ValidityMask>,
    ) -> Result<Self> {
        let values = PyGeometryArray::packed_lines(coords, line_offsets, frame)?;
        Ok(Self::from_geometry_csr(values, group_offsets)?.with_row_missing(missing))
    }

    /// Adopt a checked geometry CSR builder after its detached row walk.
    pub(crate) fn from_geometry_builder(
        frame: crate::Frame,
        builder: CsrBuilder<Shape>,
        missing: Option<ValidityMask>,
    ) -> Result<Self> {
        let (shapes, offsets) = builder.finish();
        let values = PyGeometryArray::from_shapes(shapes, frame)?;
        Ok(Self::from_geometry_csr(values, offsets)?.with_row_missing(missing))
    }

    pub(crate) fn polygonize_full_parts(
        full: crate::geometry::PolygonizeFull,
        frame: &crate::Frame,
        missing: Option<&ValidityMask>,
    ) -> Result<(PyGeometryArray, Self, Self, Self)> {
        fn diagnostic_csr(
            rows: Vec<Vec<Shape>>,
        ) -> crate::error::Result<(Vec<Shape>, Vec<i64>, usize)> {
            let mut builder = CsrBuilder::with_capacity(0, rows.len());
            for row in rows {
                builder.push_row(row)?;
            }
            let row_count = builder.row_count();
            let (shapes, offsets) = builder.finish();
            Ok((shapes, offsets, row_count))
        }

        let crate::geometry::PolygonizeFull {
            polygons,
            cuts,
            dangles,
            invalid_rings,
        } = full;
        let cuts = diagnostic_csr(cuts)?;
        let dangles = diagnostic_csr(dangles)?;
        let invalid_rings = diagnostic_csr(invalid_rings)?;
        let adopt = |(shapes, offsets, row_count): (Vec<Shape>, Vec<i64>, usize)| -> Result<Self> {
            Ok(Self {
                values: ListArrayValues::Geometry(Arc::new(PyGeometryArray::from_shapes(
                    shapes,
                    frame.clone(),
                )?)),
                offsets: SharedSlice::from_vec(offsets),
                rows: 0..row_count,
                missing: None,
            }
            .with_row_missing(missing.cloned()))
        };
        Ok((
            PyGeometryArray::from_shapes(polygons, frame.clone())?,
            adopt(cuts)?,
            adopt(dangles)?,
            adopt(invalid_rings)?,
        ))
    }

    /// Adopt a point CSR builder and one ring-end stream, materializing the
    /// packed triangle geometry column only after all row output completes.
    pub(crate) fn from_point_builder(
        frame: crate::Frame,
        builder: CsrBuilder<crate::Point>,
        ring_ends: &[usize],
        missing: Option<ValidityMask>,
    ) -> Result<Self> {
        let (vertices, offsets) = builder.finish();
        let values = if vertices.is_empty() {
            PyGeometryArray::from_shapes(Vec::new(), frame)?
        } else {
            PyGeometryArray::packed_triangles_with_ring_ends(&vertices, ring_ends, frame)?
        };
        Ok(Self::from_geometry_csr(values, offsets)?.with_row_missing(missing))
    }

    /// Element-wise self-intersection rows as one flat geometry column.
    pub fn from_self_intersection_rows(py: Python<'_>, array: &PyGeometryArray) -> PyResult<Self> {
        let domain = crate::geometry::topology_domain(&array.frame)?;
        Ok(py.detach(|| {
            let builder = self_intersection_csr(array, domain)?;
            Self::from_geometry_builder(array.frame.clone(), builder, array.missing().cloned())
        })?)
    }

    pub(super) fn from_cell_csr(values: PyCellArray, offsets: Vec<i64>) -> Result<Self> {
        let row_count = validate_csr_offsets(&offsets, values.len())?;
        Ok(Self {
            values: ListArrayValues::Cells(Arc::new(values)),
            offsets: SharedSlice::from_vec(offsets),
            rows: 0..row_count,
            missing: None,
        })
    }

    pub(crate) fn from_cell_flat(
        kind: GridKind,
        ids: Vec<u64>,
        offsets: Vec<i64>,
        missing: Option<ValidityMask>,
    ) -> Result<Self> {
        let values = PyCellArray::from_ids(kind, ids);
        Ok(Self::from_cell_csr(values, offsets)?.with_row_missing(missing))
    }
}

fn self_intersection_csr(
    array: &PyGeometryArray,
    domain: TopologyDomain,
) -> Result<CsrBuilder<Shape>> {
    let mut builder = CsrBuilder::<Shape>::with_capacity(0, array.len());
    let mut rows = array.row_operation();
    for row in rows.rows_with_missing(|| ()) {
        match row {
            crate::array::ArrayRow::Missing { .. } => builder.push_row(std::iter::empty())?,
            crate::array::ArrayRow::Present(row) => {
                let data = rows.prepared(row)?;
                builder.push_row(
                    crate::geometry::self_intersections_data_in_frame(&data, domain)?
                        .into_iter()
                        .map(Shape::Point),
                )?;
            },
        }
    }
    Ok(builder)
}

#[cfg(test)]
mod self_intersection_csr_tests {
    use pyo3::prelude::*;

    use super::{ListArray, ListArrayValues, self_intersection_csr};
    use crate::array::PyGeometryArray;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::Shape;
    use crate::geometry::storage::ValidityMask;
    use crate::io::parse_wkt;

    #[test]
    fn polygonize_assembly_preserves_empty_diagnostic_rows() {
        let full = crate::geometry::PolygonizeFull {
            polygons: Vec::new(),
            cuts: vec![Vec::new(), vec![line("LINESTRING (2 3, 4 5)")], Vec::new()],
            dangles: vec![Vec::new(), Vec::new(), Vec::new()],
            invalid_rings: vec![Vec::new(), Vec::new(), Vec::new()],
        };
        let (polygons, cuts, dangles, invalid) =
            ListArray::polygonize_full_parts(full, &Frame::None, None).unwrap();
        assert_eq!(polygons.len(), 0);
        assert_eq!(cuts.offsets.as_slice(), &[0, 0, 1, 1]);
        assert_eq!(dangles.offsets.as_slice(), &[0, 0, 0, 0]);
        assert_eq!(invalid.offsets.as_slice(), &[0, 0, 0, 0]);
    }

    fn line(wkt: &str) -> Shape {
        parse_wkt(wkt).expect("test WKT")
    }

    fn domain(array: &PyGeometryArray) -> crate::geometry::TopologyDomain {
        crate::geometry::topology_domain(&array.frame).expect("topology domain")
    }

    #[test]
    fn crossing_line_keeps_the_intersection_point() {
        let array = PyGeometryArray::from_shapes(
            vec![line("LINESTRING (0 0, 2 0, 1 1, 1 -1)")],
            Frame::None,
        )
        .unwrap();
        let (shapes, offsets) = self_intersection_csr(&array, domain(&array))
            .expect("CSR walk")
            .finish();
        assert_eq!(offsets, [0, 1]);
        let Shape::Point(point) = shapes[0] else {
            panic!("intersection is a point");
        };
        assert_eq!((point.x, point.y), (1.0, 0.0));
    }

    #[test]
    fn missing_and_empty_rows_keep_empty_offsets() {
        let array = PyGeometryArray::from_shapes(
            vec![
                line("LINESTRING (0 0, 2 0, 1 1, 1 -1)"),
                line("LINESTRING (0 0, 1 0)"),
                line("LINESTRING EMPTY"),
            ],
            Frame::None,
        )
        .unwrap()
        .with_missing_mask(ValidityMask::from_vec(3, vec![false, true, false]))
        .unwrap();
        let (shapes, offsets) = self_intersection_csr(&array, domain(&array))
            .expect("CSR walk")
            .finish();
        assert_eq!(offsets, [0, 1, 1, 1]);
        assert_eq!(shapes.len(), 1);
        let Shape::Point(point) = shapes[0] else {
            panic!("intersection is a point");
        };
        assert_eq!((point.x, point.y), (1.0, 0.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn groups_reuse_the_input_frame() {
        crate::test_support::initialize_python();
        let frame = Frame::new(Some(crs_arc_static("EPSG:4326")), None).expect("frame");
        let array =
            PyGeometryArray::from_shapes(vec![line("LINESTRING (0 0, 1 0)")], frame.clone())
                .unwrap();
        let groups = Python::attach(|py| ListArray::from_self_intersection_rows(py, &array))
            .expect("groups");
        let ListArrayValues::Geometry(values) = &groups.values else {
            panic!("geometry groups");
        };
        assert_eq!(values.frame, frame);
        assert_eq!(groups.offsets.as_slice(), &[0, 0]);
    }
}
