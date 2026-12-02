use super::*;

#[pyo3::pymethods]
impl PyCellArray {
    /// Cell areas in square meters on the WGS 84 ellipsoid.
    ///
    /// Uses the same model-aware cell boundaries as ``polygon``.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     One ``float64`` area (m²) per cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arr = gm.CellArray([gm.Tile(x=0, y=0, zoom=0)])
    /// >>> float(arr.area[0]) > 1e14
    /// True
    #[getter]
    pub(crate) fn area(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let cells = self.clone();
        let values = py.detach(move || -> crate::error::BatchResult<Vec<f64>> {
            dispatch_cell_grid!(&cells, G, {
                let metric = cell_ops::CellAreaMetric::new::<G>()
                    .map_err(crate::error::BatchError::Batch)?;
                let mut values = Vec::with_capacity(cells.len());
                for row in 0..cells.len() {
                    values.push(if cells.is_row_missing(row) {
                        f64::NAN
                    } else {
                        metric
                            .area(G::from_validated_id(cells.id_at(row)))
                            .map_err(|error| crate::error::BatchError::Row { row, error })?
                    });
                }
                Ok(values)
            })
        })?;
        float64_array(py, values)
    }

    /// Center points of every cell in the grid's complete WGS84 Space.
    ///
    /// Computes each center from its cell id and allocates a packed point
    /// coordinate column.
    ///
    /// Returns
    /// -------
    /// GeometryArray
    ///     Dense cells yield one longitude/latitude ``Point`` per row.
    ///     Missing rows in a nullable ``CellArray`` remain ``None``.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arr = gm.CellArray([gm.Tile(x=0, y=0, zoom=1)])
    /// >>> arr.center.to_wkt()[0]
    /// 'POINT (-90 42.5255643899033)'
    #[getter]
    pub(crate) fn center(&self, py: Python<'_>) -> PyResult<crate::PyGeometryArray> {
        use crate::grid::cell::GridCell as _;
        let cells = self.clone();
        py.detach(move || {
            let (missing, present_count) = cells.missing_mask_and_present_count();
            dispatch_cell_grid!(&cells, G, {
                let mut xs = Vec::with_capacity(present_count);
                let mut ys = Vec::with_capacity(present_count);
                for cell in cells.logical_cells::<G>() {
                    let point = cell.center_point();
                    xs.push(point.x);
                    ys.push(point.y);
                }
                let coords = CoordSeq::try_from_vecs(xs, ys, None, None)?;
                let result = crate::PyGeometryArray::packed_points(coords, G::geometry_space()?)?;
                match missing {
                    None => Ok(result),
                    Some(mask) => crate::PyGeometryArray::scatter_present_rows(&result, mask),
                }
            })
        })
        .map_err(PyErr::from)
    }

    /// Filled WGS84 polygon of every cell, as a geometry array.
    ///
    /// Returns
    /// -------
    /// GeometryArray
    ///     Dense cells yield one polygon per row. Missing rows in a nullable
    ///     ``CellArray`` remain ``None``.
    #[getter]
    pub(crate) fn polygon(&self, py: Python<'_>) -> PyResult<crate::PyGeometryArray> {
        let cells = self.clone();
        py.detach(move || -> crate::error::Result<crate::PyGeometryArray> {
            let (missing, present_count) = cells.missing_mask_and_present_count();
            dispatch_cell_grid!(&cells, G, {
                let shapes = cells.try_map_logical_cells::<G, _, crate::error::Error>(
                    Vec::with_capacity(present_count),
                    GridCell::boundary_shape,
                )?;
                let result = crate::PyGeometryArray::from_shapes(shapes, G::geometry_space()?)?;
                match missing {
                    None => Ok(result),
                    Some(mask) => crate::PyGeometryArray::scatter_present_rows(&result, mask),
                }
            })
        })
        .map_err(PyErr::from)
    }

    /// Dissolve this cell set into one WGS 84 outline in the grid's boundary
    /// model. Missing rows are skipped; this is a set operation over present
    /// cells. H3/S2 retain spherical arcs across ±180°. Chart-grid output keeps
    /// both seam sides without treating its cut edge as a cell boundary.
    ///
    /// Returns
    /// -------
    /// Polygon or MultiPolygon
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> gm.CellArray([cell]).to_polygon().geometry_type
    /// 'Polygon'
    fn to_polygon(&self, py: Python<'_>) -> PyResult<crate::Typed> {
        let cells = self.clone();
        py.detach(move || match cells.kind() {
            GridKind::H3Cell => {
                let cells = cells.map_logical_cells::<h3o::CellIndex, _>(|cell| cell);
                super::h3::h3_dissolve(cells)
            },
            GridKind::S2Cell => {
                let cells = cells.map_logical_cells::<CellId, _>(|cell| cell);
                super::s2::s2_dissolve(&cells)
            },
            GridKind::Tile => {
                let cells = cells.map_logical_cells::<Tile, _>(|cell| cell);
                rect_cells_to_polygon(cells)
            },
            GridKind::GeohashCell => {
                let cells = cells.map_logical_cells::<Geohash, _>(|cell| cell);
                rect_cells_to_polygon(cells)
            },
        })
        .map_err(PyErr::from)
    }
}
