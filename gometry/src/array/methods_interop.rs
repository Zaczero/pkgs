//! Explicit optional-framework boundaries for `GeometryArray`.

use crate::array::{
    Bound, GeometryError, Py, PyAny, PyAnyMethods as _, PyDict, PyDictMethods as _,
    PyGeometryArray, PyResult, Python, pymethods,
};
use crate::error::BatchError;
use crate::geometry::storage::GeometryArrayStorage;
use crate::geometry::{CoordinateAxes, GeometryErrorKind, Shape, SharedShapeOwners};
use crate::py::arrow;

/// GEOS derives multipart axes from members. Zero members differs from
/// members that are all empty: the latter still carry their declared axes.
fn check_geopandas_shape(
    shape: &Shape,
    row: usize,
    owners: &mut SharedShapeOwners,
) -> PyResult<()> {
    if let Shape::GeometryCollection(parts) = shape {
        if owners.first_collection(parts.as_slice(), parts.members_are_shared()) {
            for part in parts {
                check_geopandas_shape(part, row, owners)?;
            }
        }
    } else if let Some(kind) = shape.extended_kind() {
        return Err(BatchError::from((
            row,
            GeometryErrorKind::curve_or_surface("to_geopandas", kind),
        ))
        .into());
    } else if let Shape::Empty(kind, axes) = shape
        && *axes != CoordinateAxes::XY
        && shape.part_count() == 0
    {
        return Err(GeometryError::new_err(format!(
            "to_geopandas: GEOS cannot preserve {} axes on an empty {} at array row {row}; use to_wkb() instead",
            axes.as_str(),
            kind.geometry_type()
        )));
    }
    Ok(())
}

#[pymethods]
impl PyGeometryArray {
    /// Build a pandas Series backed by gometry's concrete extension dtype.
    ///
    /// Parameters
    /// ----------
    /// index : sequence or pandas.Index, optional
    ///     One label per row, assigned in order. A pandas Index retains its
    ///     dtype and names. Other sequences preserve labels without inferring
    ///     a common numeric type.
    /// name : hashable, optional
    ///     Series name.
    ///
    /// Returns
    /// -------
    /// object
    ///     A pandas Series sharing this geometry array.
    ///
    /// Raises
    /// ------
    /// ModuleNotFoundError
    ///     If pandas is not installed.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> type(gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326))]).to_pandas()).__name__
    /// 'Series'
    #[pyo3(signature = (*, index = None, name = None), text_signature = "($self, *, index=None, name=None)")]
    pub fn to_pandas(
        &self,
        py: Python<'_>,
        index: Option<&Bound<'_, PyAny>>,
        name: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let module = py.import("gometry._pandas")?;
        let kwargs = PyDict::new(py);
        match index {
            Some(value) => kwargs.set_item("index", value)?,
            None => kwargs.set_item("index", py.None())?,
        }
        match name {
            Some(value) => kwargs.set_item("name", value)?,
            None => kwargs.set_item("name", py.None())?,
        }
        Ok(module
            .getattr(pyo3::intern!(py, "to_pandas"))?
            .call((self.clone(),), Some(&kwargs))?
            .unbind())
    }

    /// Encode this array as a Polars binary (E)WKB Series.
    ///
    /// Encodable EPSG and wire-alias identifiers are embedded; other CRSs,
    /// coordinate epochs and curve models require explicit restoration.
    ///
    /// Parameters
    /// ----------
    /// name : str, default "geometry"
    ///     Output Series name.
    /// srids : mapping[int, CRS-like], optional
    ///     Validate an emitted nonzero SRID in this destination namespace.
    ///     A missing identifier or incompatible CRS raises.
    ///
    /// Returns
    /// -------
    /// object
    ///     A Polars Series containing WKB or EWKB values.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If a selected region has no WKB representation.
    /// CRSError
    ///     If ``srids`` does not resolve the emitted SRID or cannot be checked
    ///     against a CRS-free array.
    /// CRSMismatchError
    ///     If the mapped destination CRS differs from the array CRS.
    /// TypeError
    ///     If ``srids`` is not a mapping from integer identifiers to CRS values.
    /// ModuleNotFoundError
    ///     If Polars is not installed.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> type(gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326))]).to_polars()).__name__
    /// 'Series'
    #[pyo3(signature = (*, name = "geometry", srids = None))]
    pub fn to_polars(
        &self,
        py: Python<'_>,
        name: &str,
        srids: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let module = py.import("gometry._polars")?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("name", name)?;
        kwargs.set_item("srids", srids)?;
        Ok(module
            .getattr(pyo3::intern!(py, "to_polars"))?
            .call((self.clone(),), Some(&kwargs))?
            .unbind())
    }

    /// Select the array's directly encodable wire identifier, if any.
    fn _wire_srid(&self) -> Option<u32> {
        crate::io::automatic_srid_code(self.crs_str())
    }

    /// Convert this array to a GeoPandas GeoSeries through vectorized WKB.
    ///
    /// Parameters
    /// ----------
    /// index : sequence or pandas.Index, optional
    ///     One label per row in array order. Defaults to a RangeIndex.
    ///     Use ``index=frame.index`` when assigning back to the same rows.
    /// name : hashable, optional
    ///     Name of the GeoSeries.
    ///
    /// Returns
    /// -------
    /// object
    ///     A planar GeoPandas GeoSeries carrying this array's CRS.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If this array does not have Planar Space; GeoPandas cannot retain
    ///     gometry's spherical or chart curves and selected global regions.
    ///     Also raised if Shapely cannot retain the declared coordinate axes.
    /// ModuleNotFoundError
    ///     If GeoPandas is not installed.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> type(gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326))]).to_geopandas()).__name__
    /// 'GeoSeries'
    #[pyo3(signature = (*, index = None, name = None), text_signature = "($self, *, index=None, name=None)")]
    pub fn to_geopandas(
        &self,
        py: Python<'_>,
        index: Option<&Bound<'_, PyAny>>,
        name: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        // Packed storage contains only points, lines and polygons.
        if matches!(self.storage(), GeometryArrayStorage::Mixed(_)) {
            let mut owners = SharedShapeOwners::for_collections();
            for row in self.row_operation().present_rows() {
                row.row().try_with_shape(|shape| {
                    check_geopandas_shape(shape, row.logical(), &mut owners)
                })?;
            }
        }
        let module = py.import("gometry._geopandas")?;
        Ok(module
            .getattr(pyo3::intern!(py, "_to_geoseries"))?
            .call1((self.clone(), index, name))?
            .unbind())
    }

    /// Write this array to a GeoParquet file, optionally as a feature table.
    ///
    /// Parameters
    /// ----------
    /// path : str, path-like, or binary stream
    ///     Output Parquet path or caller-owned binary writable stream. Text
    ///     streams are not supported; the writer leaves streams open.
    /// attributes : pyarrow.Table or mapping, optional
    ///     Per-row attribute columns written beside the geometry column
    ///     (lengths must match).
    /// geometry : str or None, optional
    ///     Output column name (default ``'geometry'``). Choose a different
    ///     name if an attribute already uses it.
    /// encoding : str, default "wkb"
    ///     ``'wkb'`` (portable default) and ``'geoarrow'`` (separated coordinates
    ///     for homogeneous arrays) write GeoParquet 1.1 with a bbox covering.
    ///     ``'geometry'`` writes native Parquet GEOMETRY with GeoParquet 2.0
    ///     metadata, including M ordinates. Geographic conversion may canonicalize
    ///     longitude aliases, split parts and add rounded vertices or pole closures.
    ///     All modes use finite planar drawings, not geodesic curves or a promise
    ///     of identical source-point incidence.
    /// kwargs : mapping, optional
    ///     Additional options forwarded to ``pyarrow.parquet.write_table``.
    ///     The writer rejects ``store_schema=False`` because it drops metadata
    ///     and ``flavor='spark'`` if it would rename fields referenced by metadata.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the encoding is unknown, attributes clash with the geometry column
    ///     or mismatch the row count, or a GeoParquet 1.1 encoding carries M.
    ///     Use ``encoding='geometry'`` to preserve M, or explicitly remove it
    ///     with ``with_coordinates(m=None)``.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> import tempfile, os
    /// >>> path = tempfile.mktemp(suffix='.parquet')
    /// >>> gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326))]).to_geoparquet(path)
    /// >>> os.path.getsize(path) > 0
    /// True
    #[pyo3(signature = (path, *, attributes = None, geometry = None, encoding = "wkb", **kwargs))]
    pub fn to_geoparquet(
        slf: &Bound<'_, Self>,
        path: &Bound<'_, PyAny>,
        attributes: Option<&Bound<'_, PyAny>>,
        geometry: Option<&str>,
        encoding: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        arrow::to_geoparquet(slf.as_any(), path, attributes, geometry, encoding, kwargs)
    }
}
