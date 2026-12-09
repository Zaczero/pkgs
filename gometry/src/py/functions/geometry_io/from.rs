//! WKT and WKB import with shared scalar and bulk frame admission.
//!
//! Wire SRIDs establish CRS metadata before publication; explicit `Space` or
//! model inputs reinterpret coordinates through the same admission path for
//! scalar values and nullable arrays.

use arrow_array::{BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;

use crate::geometry::space::{
    GeometryModel, SmallerRegionAdmission, WireConvention, admit_postgis_geography_shape,
};
use crate::geometry::{GeometryKind, Shape};
use crate::py::arrow_c::AdmittedArrowSchema;
use crate::py::arrow_c::table::ArrowStream;
use crate::py::arrow_c::values::{OwnedArrowArray, snapshot_arrow_array_data_from_callable};
use crate::py::functions::bulk_rows::{
    SridBulkImport, StreamedSridRow, batch_bulk_srid, stream_bulk_srid,
};
use crate::py::numpy::reject_fixed_width_binary_array;
use crate::py::space::{PySpace, parse_model};
use crate::py::support;
use crate::py::wire_crs::{
    InputNamespace, SridFrameAdmission, parse_srid_namespace, parse_wire_convention,
    rebase_ewkt_parse_error, resolve_wire_crs, resolve_wire_srid_with_convention, split_ewkt_srid,
};
use crate::{
    GeometryError, OwnedBytes, PyGeometry, PyGeometryArray, Space, Typed, coordinate_epoch_option,
    copy_wkb_payload, exact_backed_bytes, guard_epoch_frame, io, parse_crs,
};

/// Validated framing hints from the Python import boundary, before per-row SRIDs.
pub(crate) struct WireImportContext {
    /// Explicit or convention-qualified fallback CRS when a row has no override.
    pub(crate) crs: Option<crate::Crs>,
    /// Coordinate epoch supplied by the caller or its complete Space.
    pub(crate) epoch: Option<f64>,
    /// Model interpreting the decoded coordinates and selected region sides.
    pub(crate) model: GeometryModel,
    /// Extra meaning supplied by the wire convention, independent of metadata.
    pub(crate) convention: Option<WireConvention>,
}

pub(crate) fn import_context(
    crs: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    convention: Option<&str>,
) -> PyResult<WireImportContext> {
    let convention = parse_wire_convention(convention)?;
    if let Some(space) = space {
        if crs.is_some() || epoch.is_some() || model.is_some() {
            return Err(PyTypeError::new_err(
                "space cannot be combined with non-None crs, epoch, or model arguments",
            ));
        }
        match convention {
            Some(WireConvention::Left | WireConvention::Smaller)
                if space.value.model() == GeometryModel::Planar =>
            {
                return Err(GeometryError::new_err(
                    "convention='left' and 'smaller' require Chart or Spherical Space",
                ));
            },
            Some(WireConvention::PostgisGeography)
                if space.value.model() != GeometryModel::Spherical =>
            {
                return Err(GeometryError::new_err(
                    "convention='postgis_geography' requires Spherical Space",
                ));
            },
            _ => {},
        }
        if convention == Some(WireConvention::PostgisGeography)
            && !crate::crs::is_degree_geography_payload_crs(
                space.value.crs_str().expect("Spherical Space has a CRS"),
            )?
        {
            return Err(GeometryError::new_err(
                "convention='postgis_geography' requires an effective degree-based payload CRS",
            ));
        }
        return Ok(WireImportContext {
            crs: space.value.frame().crs_owned(),
            epoch: space.value.frame().epoch(),
            model: space.value.model(),
            convention,
        });
    }
    let crs = parse_crs(crs)?;
    let epoch = coordinate_epoch_option("epoch", epoch)?;
    let model = match convention {
        Some(WireConvention::PostgisGeography) => {
            if model.is_some_and(|model| model != "spherical") {
                return Err(GeometryError::new_err(
                    "convention='postgis_geography' conflicts with a non-Spherical model",
                ));
            }
            GeometryModel::Spherical
        },
        Some(WireConvention::Left | WireConvention::Smaller) => {
            let Some(model) = model else {
                return Err(PyTypeError::new_err(
                    "convention='left' and 'smaller' require model= or a complete geographic space",
                ));
            };
            let model = parse_model(model)?;
            if model == GeometryModel::Planar {
                return Err(GeometryError::new_err(
                    "convention='left' and 'smaller' require Chart or Spherical Space",
                ));
            }
            model
        },
        None => parse_model(model.unwrap_or("planar"))?,
    };
    let crs = if convention == Some(WireConvention::PostgisGeography) {
        crs.as_deref()
            .map(crate::crs::postgis_geography_payload_crs)
            .transpose()?
    } else {
        crs
    };
    if model != GeometryModel::Planar
        && let Some(crs) = &crs
    {
        Space::new(crate::Frame::new(Some(crs.clone()), epoch)?, model)?;
    }
    Ok(WireImportContext {
        crs,
        epoch,
        model,
        convention,
    })
}

fn apply_model_to_array(array: PyGeometryArray, model: GeometryModel) -> PyResult<PyGeometryArray> {
    if array.frame.model() == model {
        return Ok(array);
    }
    let target = Space::new(array.frame.frame().clone(), model)?;
    Ok(array.retag_frame(target))
}

fn select_smaller_shape(shape: &Shape, target: &Space) -> crate::error::Result<Shape> {
    let mut scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(target, &mut scratch)?;
    let frame = match domain {
        crate::geometry::TopologyDomain::Chart(frame)
        | crate::geometry::TopologyDomain::Spherical(frame) => frame,
        crate::geometry::TopologyDomain::Cartesian => {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the smaller ring convention requires a geographic model",
            ));
        },
    };
    let metric = metric.geographic_chart_metric()?.ok_or_else(|| {
        crate::geometry::GeometryErrorKind::message(
            "the smaller ring convention requires a geographic CRS metric",
        )
    })?;
    SmallerRegionAdmission::new(target.model(), frame, metric).admit(shape)
}

fn postgis_geography_frame(
    target: &Space,
) -> crate::error::Result<crate::geographic::GeographicFrame> {
    let crs = target
        .crs_str()
        .expect("PostGIS geography Space has an effective CRS");
    Ok(crate::crs::info(crs)?
        .geographic_frame()
        .expect("PostGIS geography import was admitted with a geographic CRS"))
}

/// Assign coordinate-source interpretation without admitting computational use.
///
/// Directed input can retain inspectable invalid coordinates, as raw constructors
/// do. Explicit smaller/PostGIS conventions establish their own region semantics.
fn apply_wire_convention_to_scalar(
    geometry: PyGeometry,
    model: GeometryModel,
    convention: Option<WireConvention>,
) -> PyResult<PyGeometry> {
    if model == GeometryModel::Planar {
        return Ok(geometry);
    }
    if let Some(kind) = geometry.shape.extended_kind() {
        return Err(crate::geometry::GeometryErrorKind::planar_only(kind).into());
    }
    let target = Space::new(geometry.frame.frame().clone(), model)?;
    match convention {
        Some(WireConvention::Smaller) => {
            let shape = select_smaller_shape(geometry.shape.shape(), &target)?;
            Ok(PyGeometry::with_frame(shape, target))
        },
        Some(WireConvention::PostgisGeography) => {
            let shape = admit_postgis_geography_shape(
                geometry.shape.shape(),
                postgis_geography_frame(&target)?,
            )?;
            Ok(PyGeometry::with_frame(shape, target))
        },
        Some(WireConvention::Left) | None => Ok(geometry.retag_frame(target)),
    }
}

pub(crate) fn apply_wire_convention_to_array(
    py: Python<'_>,
    array: PyGeometryArray,
    model: GeometryModel,
    convention: Option<WireConvention>,
) -> PyResult<PyGeometryArray> {
    if model != GeometryModel::Planar
        && let Some(kind) = array.extended_kind()
    {
        return Err(crate::geometry::GeometryErrorKind::planar_only(kind).into());
    }
    if !matches!(
        convention,
        Some(WireConvention::Smaller | WireConvention::PostgisGeography)
    ) {
        return apply_model_to_array(array, model);
    }
    let target = Space::new(array.frame.frame().clone(), model)?;
    // PostGIS selects the side of polygon rings. Packed point and line columns have
    // no such rings: retain their coordinates and null mask under the admitted Space.
    if convention == Some(WireConvention::PostgisGeography)
        && matches!(
            array.storage().uniform_kind(),
            Some(GeometryKind::Point | GeometryKind::LineString)
        )
    {
        return Ok(array.retag_frame(target));
    }
    let source = array;
    let target_for_mapping = target.clone();
    let mapped =
        py.detach(
            move || match convention.expect("the non-left convention was admitted above") {
                WireConvention::Smaller => {
                    let mut scratch = crate::dispatch::MetricScratch::default();
                    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
                        .resolve_topology_ctx(&target_for_mapping, &mut scratch)?;
                    let frame = match domain {
                        crate::geometry::TopologyDomain::Chart(frame)
                        | crate::geometry::TopologyDomain::Spherical(frame) => frame,
                        crate::geometry::TopologyDomain::Cartesian => {
                            return Err(crate::geometry::GeometryErrorKind::message(
                                "the smaller ring convention requires a geographic model",
                            )
                            .into());
                        },
                    };
                    let metric = metric.geographic_chart_metric()?.ok_or_else(|| {
                        crate::geometry::GeometryErrorKind::message(
                            "the smaller ring convention requires a geographic CRS metric",
                        )
                    })?;
                    let mut admission = SmallerRegionAdmission::new(model, frame, metric);
                    source.map_shapes_native_indexed(|shape, _| admission.admit(shape))
                },
                WireConvention::PostgisGeography => {
                    let frame = postgis_geography_frame(&target_for_mapping)?;
                    source.map_shapes_native_indexed(|shape, _| {
                        admit_postgis_geography_shape(shape, frame)
                    })
                },
                WireConvention::Left => unreachable!("left uses coordinate-source admission above"),
            },
        )?;
    Ok(mapped.retag_frame(target))
}

/// Parse a geometry (or array) from Well-Known Text.
///
/// Also accepts EWKT; an embedded ``SRID=...;`` prefix becomes the
/// geometry's CRS. ``SRID=0`` is PostGIS unknown/unspecified and yields a
/// CRS-free geometry. Nonzero codes resolve through the canonical EPSG
/// namespace unless ``srids`` supplies a source-local mapping.
///
/// Parameters
/// ----------
/// data : str, iterable of str, or dataframe/Arrow column
///     A single WKT/EWKT string, an iterable of rows, or a pandas/Polars
///     Series or PyArrow Array/ChunkedArray. Missing column values become
///     missing rows.
///
/// crs : CRS-like, optional
///     CRS for SRID-less input. An embedded SRID that *contradicts* an
///     explicit ``crs`` raises rather than silently winning.
///
/// srids : mapping[int, CRS-like], optional
///     Resolve embedded nonzero SRIDs in a source-local namespace instead of
///     the default EPSG namespace. Missing identifiers fail rather than
///     falling back to EPSG. Under ``postgis_geography``, values describe the
///     catalog CRS whose effective payload axes are derived as degrees.
///
/// epoch : numeric scalar or 0-D numeric array, optional
///     Coordinate epoch (decimal year) to attach as frame metadata.
///
/// model : {"planar", "chart", "spherical"}, optional
///     Curve model for the imported coordinates. Omission uses Planar unless
///     ``convention="postgis_geography"`` selects Spherical.
///     Explicit Chart or Spherical interpretation without a source convention
///     assigns directed-left polygon interiors.
///
/// space : Space, optional
///     Complete interpretation for the imported coordinates. It cannot be
///     combined with separate non-None ``crs``, ``epoch``, or ``model`` values.
///
/// convention : {"left", "smaller", "postgis_geography"}, optional
///     Interpret coordinate-only polygon rings using directed-left selection,
///     the smaller valid region, or PostGIS geography's polygon-owned exterior
///     reference. ``left`` and ``smaller`` require an explicit geographic
///     ``model`` or ``space``. PostGIS geography supplies Spherical Space and
///     degree-based payload axes; it does not transform coordinate values.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     A ``GeometryArray`` when ``data`` is an iterable, else a ``Geometry``.
///
/// Raises
/// ------
/// ParseError
///     If the WKT is malformed.
/// CRSMismatchError
///     If an embedded SRID conflicts with ``crs``.
/// CRSError
///     If a nonzero SRID is unresolved, ``epoch`` is set without ``crs``, or
///     PostGIS geography cannot derive an effective payload CRS.
/// TypeError
///     If ``srids`` is not a mapping from integer identifiers to CRS values,
///     ``left``/``smaller`` is requested without ``model`` or complete ``space``,
///     or the input is a fixed-width NumPy ``S`` or ``V`` array.
/// GeometryError
///     If ``epoch`` is not a finite decimal year,
///     ``model`` or ``convention`` is unsupported, the convention conflicts
///     with the selected Space, or it cannot establish a representable region.
/// InvalidGeometryError
///     If ``convention="smaller"`` requires scoring an invalid ring region.
///
/// See Also
/// --------
/// Geometry.to_wkt : Serialize a geometry to WKT.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.from_wkt('POINT (1 2)').geometry_type
/// 'Point'
/// >>> gm.from_wkt('SRID=4326;POINT (1 2)').crs
/// CRS("EPSG:4326")
#[pyfunction]
#[pyo3(signature = (data, *, crs = None, srids = None, epoch = None, model = None, space = None, convention = None))]
pub(crate) fn from_wkt(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    crs: Option<&Bound<'_, PyAny>>,
    srids: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    convention: Option<&str>,
) -> PyResult<Py<PyAny>> {
    let WireImportContext {
        crs: fallback,
        epoch: parsed_epoch,
        model,
        convention,
    } = import_context(crs, epoch, model, space, convention)?;
    let namespace = parse_srid_namespace(srids)?;
    let column = support::normalize_format_column(data)?;
    let data = column.as_ref().map_or(data, |column| column.as_any());
    let parse = |text: &str| -> PyResult<PyGeometry> {
        let (body, srid) = split_ewkt_srid(text)?;
        let embedded = resolve_wire_srid_with_convention(srid, namespace.as_ref(), convention)?;
        let crs = resolve_wire_crs(embedded, fallback.as_ref(), "EWKT SRID")?;
        guard_epoch_frame(parsed_epoch, crs.as_ref())?;
        let geometry = PyGeometry::new_with_crs_epoch(
            io::parse_wkt(body).map_err(|error| rebase_ewkt_parse_error(error, text, body))?,
            crs,
            parsed_epoch,
        )?;
        apply_wire_convention_to_scalar(geometry, model, convention)
    };
    if let Ok(text) = data.cast::<pyo3::types::PyString>() {
        let text: PyBackedStr = text.extract()?;
        let geometry = py.detach(move || parse(&text))?;
        return Ok(Typed(geometry).into_pyobject(py)?.unbind());
    }
    let error = || PyTypeError::new_err("expected WKT string or iterable of WKT strings");
    let iter = crate::py_iter_or_error(data, error)?;
    let import = SridBulkImport {
        fallback,
        namespace,
        convention,
        epoch: parsed_epoch,
        context: "WKT import",
        source: "EWKT SRID",
    };
    if crate::is_concrete_batch(data)? {
        let array = batch_bulk_srid(
            py,
            data,
            iter,
            move |item, _row| {
                if item.is_none() {
                    return Ok(None);
                }
                item.cast::<pyo3::types::PyString>()
                    .map_err(|_| error())?
                    .extract::<PyBackedStr>()
                    .map(Some)
            },
            import,
            |text| text.map(|text| parse_wkt_stream_row(&text)).transpose(),
        )?;
        let array = apply_wire_convention_to_array(py, array, model, convention)?;
        return Ok(array.into_pyobject(py)?.unbind().into());
    }
    let array = stream_bulk_srid(
        py,
        data,
        iter,
        import,
        move |item, _row| {
            item.cast::<pyo3::types::PyString>()
                .map_err(|_| error())?
                .extract::<PyBackedStr>()
        },
        |text| parse_wkt_stream_row(&text),
    )?;
    let array = apply_wire_convention_to_array(py, array, model, convention)?;
    Ok(array.into_pyobject(py)?.unbind().into())
}

/// Parse a geometry (or array) from Well-Known Binary.
///
/// Also accepts EWKB; an embedded SRID becomes the geometry's CRS.
/// ``SRID=0`` / EWKB SRID 0 is PostGIS unknown → CRS-free. Nonzero codes
/// resolve through the canonical EPSG namespace unless ``srids`` supplies a
/// source-local mapping.
///
/// Parameters
/// ----------
/// data : bytes, byte buffer, iterable of buffers, or dataframe/Arrow column
///     A WKB/EWKB byte buffer, an iterable of byte buffers, or a pandas/Polars
///     Series or PyArrow Array/ChunkedArray of WKB values. A one-byte integer
///     ndarray is one scalar byte buffer; other ndarrays are row columns.
///     Missing column values become missing rows.
///
/// crs : CRS-like, optional
///     CRS for SRID-less input. An embedded SRID that *contradicts* an
///     explicit ``crs`` raises rather than silently winning.
///
/// srids : mapping[int, CRS-like], optional
///     Resolve embedded nonzero SRIDs in a source-local namespace instead of
///     the default EPSG namespace. Missing identifiers fail rather than
///     falling back to EPSG. Under ``postgis_geography``, values describe the
///     catalog CRS whose effective payload axes are derived as degrees.
///
/// epoch : numeric scalar or 0-D numeric array, optional
///     Coordinate epoch (decimal year) to attach as frame metadata.
///
/// model : {"planar", "chart", "spherical"}, optional
///     Curve model for the imported coordinates. Omission uses Planar unless
///     ``convention="postgis_geography"`` selects Spherical.
///     Explicit Chart or Spherical interpretation without a source convention
///     assigns directed-left polygon interiors.
///
/// space : Space, optional
///     Complete interpretation for the imported coordinates. It cannot be
///     combined with separate non-None ``crs``, ``epoch``, or ``model`` values.
///
/// convention : {"left", "smaller", "postgis_geography"}, optional
///     Interpret coordinate-only polygon rings using directed-left selection,
///     the smaller valid region, or PostGIS geography's polygon-owned exterior
///     reference. ``left`` and ``smaller`` require an explicit geographic
///     ``model`` or ``space``. PostGIS geography supplies Spherical Space and
///     degree-based payload axes; it does not transform coordinate values.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     A ``GeometryArray`` when ``data`` is an iterable, else a ``Geometry``.
///
/// Raises
/// ------
/// ParseError
///     If the WKB is malformed.
/// CRSMismatchError
///     If an embedded SRID conflicts with ``crs``.
/// CRSError
///     If a nonzero SRID is unresolved, ``epoch`` is set without ``crs``, or
///     PostGIS geography cannot derive an effective payload CRS.
/// TypeError
///     If ``srids`` is not a mapping from integer identifiers to CRS values, or
///     ``left``/``smaller`` is requested without ``model`` or complete ``space``.
/// GeometryError
///     If ``epoch`` is not a finite decimal year,
///     ``model`` or ``convention`` is unsupported, the convention conflicts
///     with the selected Space, or it cannot establish a representable region.
/// InvalidGeometryError
///     If ``convention="smaller"`` requires scoring an invalid ring region.
///
/// Notes
/// -----
/// The (E)WKB format does not carry a coordinate epoch and one does not
/// survive a WKB round-trip; ``epoch=`` attaches it as frame metadata (as
/// with ``GeometryArray``), and Arrow interchange preserves it on export.
/// Build NumPy batches from the original bytes with ``dtype=object`` or use a
/// list. The fixed-width ``S`` dtype strips trailing NUL bytes on row access;
/// fixed-width ``V`` may include padding instead of preserving payload lengths.
///
/// See Also
/// --------
/// Geometry.to_wkb : Serialize a geometry to WKB.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> hex = '0101000000000000000000f03f0000000000000040'
/// >>> gm.from_wkb(bytes.fromhex(hex)).to_wkt()
/// 'POINT (1 2)'
#[pyfunction]
#[pyo3(signature = (data, *, crs = None, srids = None, epoch = None, model = None, space = None, convention = None))]
pub(crate) fn from_wkb(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    crs: Option<&Bound<'_, PyAny>>,
    srids: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    convention: Option<&str>,
) -> PyResult<Py<PyAny>> {
    let context = import_context(crs, epoch, model, space, convention)?;
    let namespace = parse_srid_namespace(srids)?;
    let collect_namespace_srids = namespace.is_some();
    reject_fixed_width_binary_array(data, "use dtype=object or a list of the original WKB bytes")?;
    if let Ok(owned) = data.cast::<OwnedArrowArray>() {
        let column = owned.clone().unbind();
        let array = py
            .detach(|| decode_binary_wkb(column.get().plain_wkb_storage()?, &context, namespace))?;
        let array = apply_wire_convention_to_array(py, array, context.model, context.convention)?;
        return Ok(array.into_pyobject(py)?.unbind().into());
    }
    if !crate::is_one_byte_buffer(data)? {
        if let Some(export_array) = data.getattr_opt(pyo3::intern!(py, "__arrow_c_array__"))? {
            let (schema, storage) = snapshot_arrow_array_data_from_callable(py, &export_array)?;
            validate_plain_wkb_schema(&schema, storage.data_type())?;
            let storage = DetachedArrayData(storage);
            let model = context.model;
            let convention = context.convention;
            let array = py.detach(move || {
                let storage = storage;
                decode_binary_wkb(storage.as_data(), &context, namespace)
            })?;
            let array =
                apply_wire_convention_to_array(py, array, model, convention)?;
            return Ok(array.into_pyobject(py)?.unbind().into());
        }
        if let Some(export_stream) = data.getattr_opt(pyo3::intern!(py, "__arrow_c_stream__"))? {
            let array =
                decode_binary_wkb_stream(py, &export_stream, &context, namespace)?;
            let array =
                apply_wire_convention_to_array(py, array, context.model, context.convention)?;
            return Ok(array.into_pyobject(py)?.unbind().into());
        }
    }
    let WireImportContext {
        crs: fallback,
        epoch: parsed_epoch,
        model,
        convention,
    } = context;
    let column = support::normalize_format_column(data)?;
    let data = column.as_ref().map_or(data, |column| column.as_any());
    let attach = |parsed: io::WkbGeometry| -> PyResult<PyGeometry> {
        let mut admission = SridFrameAdmission::with_convention(
            fallback.clone(),
            None,
            namespace.clone(),
            convention,
        );
        admission.admit_parsed_srids(
            parsed.srid,
            parsed.namespace_srids.as_deref(),
            0,
            "WKB import",
            "EWKB SRID",
        )?;
        let resolved = admission.finish()?;
        guard_epoch_frame(parsed_epoch, resolved.as_ref())?;
        let geometry = PyGeometry::new_with_crs_epoch(parsed.shape, resolved, parsed_epoch)?;
        apply_wire_convention_to_scalar(geometry, model, convention)
    };
    if crate::is_one_byte_buffer(data)? {
        let bytes = if let Some(bytes) = exact_backed_bytes(data) {
            OwnedBytes::Backed(bytes)
        } else {
            OwnedBytes::Copied(copy_wkb_payload(data)?)
        };
        let geometry = py.detach(move || {
            let parsed = if collect_namespace_srids {
                io::parse_wkb_with_namespace(bytes.as_slice())?
            } else {
                io::parse_wkb(bytes.as_slice())?
            };
            attach(parsed)
        })?;
        return Ok(Typed(geometry).into_pyobject(py)?.unbind());
    }
    let values = crate::py_iter_or_error(data, || {
        PyTypeError::new_err("expected WKB bytes or iterable of WKB bytes")
    })?;
    let iter = values.clone();
    let import = SridBulkImport {
        fallback,
        namespace,
        convention,
        epoch: parsed_epoch,
        context: "WKB import",
        source: "EWKB SRID",
    };
    if crate::is_concrete_batch(data)? {
        let array = batch_bulk_srid(
            py,
            data,
            iter,
            move |item, _row| {
                if item.is_none() {
                    return Ok(None);
                }
                exact_backed_bytes(item).map_or_else(
                    || copy_wkb_payload(item).map(|bytes| Some(OwnedBytes::Copied(bytes))),
                    |bytes| Ok(Some(OwnedBytes::Backed(bytes))),
                )
            },
            import,
            |data| {
                data.map(|data| {
                    (if collect_namespace_srids {
                        io::parse_wkb_with_namespace(data.as_slice())
                    } else {
                        io::parse_wkb(data.as_slice())
                    })
                    .map(|parsed| StreamedSridRow {
                        shape: parsed.shape,
                        srid: parsed.srid,
                        namespace_srids: parsed.namespace_srids,
                    })
                })
                .transpose()
            },
        )?;
        let array = apply_wire_convention_to_array(py, array, model, convention)?;
        return Ok(array.into_pyobject(py)?.unbind().into());
    }
    let array = stream_bulk_srid(
        py,
        data,
        values,
        import,
        move |data, _row| {
            exact_backed_bytes(data).map_or_else(
                || copy_wkb_payload(data).map(OwnedBytes::Copied),
                |bytes| Ok(OwnedBytes::Backed(bytes)),
            )
        },
        move |data| {
            let parsed = if collect_namespace_srids {
                io::parse_wkb_with_namespace(data.as_slice())?
            } else {
                io::parse_wkb(data.as_slice())?
            };
            Ok(StreamedSridRow {
                shape: parsed.shape,
                srid: parsed.srid,
                namespace_srids: parsed.namespace_srids,
            })
        },
    )?;
    let array = apply_wire_convention_to_array(py, array, model, convention)?;
    Ok(array.into_pyobject(py)?.unbind().into())
}

/// Consume owned binary buffers on the detached path; attach only for a newly used local SRID.
struct DetachedArrayData(ArrayData);

impl DetachedArrayData {
    const fn as_data(&self) -> &ArrayData {
        &self.0
    }
}

// SAFETY: `ArrayData` is `Send + Sync` (checked below) and owns pure Arrow
// buffers with no Python object references.
unsafe impl pyo3::marker::Ungil for DetachedArrayData {}

const _: fn() = || {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ArrayData>();
};

fn validate_plain_wkb_schema(
    schema: &AdmittedArrowSchema,
    data_type: &DataType,
) -> PyResult<()> {
    if schema.extension_name()?.is_some() {
        return Err(PyTypeError::new_err(
            "from_wkb expects a plain binary column; use from_arrow for GeoArrow extension metadata",
        ));
    }
    if !matches!(
        data_type,
        DataType::Binary
            | DataType::BinaryView
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    ) {
        return Err(PyTypeError::new_err("expected a binary WKB column"));
    }
    Ok(())
}

struct WkbArrowDecoder {
    local: bool,
    frame: SridFrameAdmission,
    storage: crate::array::StreamingShapes,
    row_offset: usize,
}

impl WkbArrowDecoder {
    fn new(context: &WireImportContext, namespace: Option<InputNamespace>, capacity: usize) -> Self {
        let local = namespace.is_some();
        let frame = SridFrameAdmission::with_convention(
            context.crs.clone(),
            None,
            namespace,
            context.convention,
        );
        Self {
            local,
            frame,
            storage: crate::array::StreamingShapes::with_capacity(0, capacity),
            row_offset: 0,
        }
    }

    fn push_rows<'a>(&mut self, rows: impl ExactSizeIterator<Item = Option<&'a [u8]>>) -> PyResult<()> {
        for data in rows {
            let row_index = self.row_offset;
            self.row_offset = self.row_offset.wrapping_add(1);
            let Some(bytes) = data else {
                self.storage.try_push_missing()?;
                continue;
            };
            let mut admit = || -> PyResult<()> {
                let parsed = if self.local {
                    io::parse_wkb_with_namespace(bytes)?
                } else {
                    io::parse_wkb(bytes)?
                };
                self.frame.admit_parsed_srids(
                    parsed.srid,
                    parsed.namespace_srids.as_deref(),
                    row_index,
                    "WKB import",
                    "EWKB SRID",
                )?;
                Ok(self.storage.try_push(parsed.shape)?)
            };
            admit().map_err(|err| crate::note_array_row(err, row_index))?;
        }
        Ok(())
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "every other Arrow type is equally not a WKB column"
    )]
    fn push_batch(&mut self, native: &ArrayData) -> PyResult<()> {
        match native.data_type() {
            DataType::Binary => self.push_rows(BinaryArray::from(native.clone()).iter()),
            DataType::BinaryView => self.push_rows(BinaryViewArray::from(native.clone()).iter()),
            DataType::LargeBinary => self.push_rows(LargeBinaryArray::from(native.clone()).iter()),
            DataType::FixedSizeBinary(_) => {
                self.push_rows(FixedSizeBinaryArray::from(native.clone()).iter())
            },
            _ => Err(PyTypeError::new_err("expected a binary WKB column")),
        }
    }

    fn finish(self, context: &WireImportContext) -> PyResult<PyGeometryArray> {
        let crs = self.frame.finish()?;
        guard_epoch_frame(context.epoch, crs.as_ref())?;
        Ok(self.storage.finish(Space::new_planar(crs, context.epoch)?)?)
    }
}

fn decode_binary_wkb_stream(
    py: Python<'_>,
    export_stream: &Bound<'_, PyAny>,
    context: &WireImportContext,
    namespace: Option<InputNamespace>,
) -> PyResult<PyGeometryArray> {
    let mut stream = ArrowStream::open_from_callable(py, export_stream)?;
    validate_plain_wkb_schema(stream.schema(), stream.data_type())?;
    let mut decoder = WkbArrowDecoder::new(context, namespace, 0);
    let mut batch_index = 0_usize;
    loop {
        crate::check_python_signals(py, batch_index)?;
        let Some(batch) = stream.next(py)? else {
            break;
        };
        let batch = DetachedArrayData(batch);
        py.detach(|| {
            let batch = &batch;
            decoder.push_batch(batch.as_data())
        })?;
        batch_index = batch_index.wrapping_add(1);
    }
    decoder.finish(context)
}

/// Decode a plain Arrow binary column of WKB values, in any of Arrow's four binary layouts.
fn decode_binary_wkb(
    native: &ArrayData,
    context: &WireImportContext,
    namespace: Option<InputNamespace>,
) -> PyResult<PyGeometryArray> {
    let mut decoder = WkbArrowDecoder::new(context, namespace, native.len());
    decoder.push_batch(native)?;
    decoder.finish(context)
}

fn parse_wkt_stream_row(text: &PyBackedStr) -> crate::error::Result<StreamedSridRow> {
    let source = text.as_ref();
    let (body, srid) = split_ewkt_srid(source)?;
    Ok(StreamedSridRow {
        shape: io::parse_wkt(body).map_err(|error| rebase_ewkt_parse_error(error, source, body))?,
        srid,
        namespace_srids: None,
    })
}
