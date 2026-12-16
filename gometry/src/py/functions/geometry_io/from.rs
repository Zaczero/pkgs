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

use crate::array::StreamingShapes;
use crate::geometry::Shape;
use crate::geometry::space::{
    DirectedRegionAdmission, GeometryModel, WireConvention, admit_postgis_geography_shape,
};
use crate::py::arrow_c::AdmittedArrowSchema;
use crate::py::arrow_c::table::ArrowStream;
use crate::py::arrow_c::values::{OwnedArrowArray, snapshot_arrow_array_data_from_callable};
use crate::py::functions::bulk_rows::consume_owned_rows;
use crate::py::numpy::reject_fixed_width_binary_array;
use crate::py::space::{PySpace, parse_model};
use crate::py::support;
use crate::py::wire_crs::{
    InputNamespace, SridFrameAdmission, parse_srid_namespace, parse_wire_convention, parse_wkt_row,
};
use crate::{
    GeometryError, PyGeometry, PyGeometryArray, Space, Typed, coordinate_epoch_option, io,
    parse_crs, wkb_payload,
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
    Ok(WireImportContext {
        crs,
        epoch,
        model,
        convention,
    })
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

/// WKT and WKB declare a frame but no polygon sides. The selection is fixed
/// for the entire input; individual records own their coordinates.
enum WireRegions {
    Directed,
    Smaller(Box<crate::dispatch::MetricScratch>),
    Postgis(Option<crate::geographic::GeographicFrame>),
}

impl WireRegions {
    fn admit(&mut self, space: &Space, shape: &mut Shape) -> crate::error::Result<()> {
        space.check_coordinate_kind(shape)?;
        if !matches!(
            shape,
            Shape::Polygon(_) | Shape::MultiPolygon(_) | Shape::GeometryCollection(_)
        ) {
            return Ok(());
        }
        match self {
            Self::Directed => {
                if let Some(directed) = DirectedRegionAdmission::default().admit(shape) {
                    *shape = directed;
                }
            },
            Self::Smaller(scratch) => {
                *shape = scratch.smaller_regions(space)?.admit(shape)?;
            },
            Self::Postgis(frame) => {
                let selected = match frame {
                    Some(frame) => *frame,
                    None => *frame.insert(postgis_geography_frame(space)?),
                };
                *shape = admit_postgis_geography_shape(shape, selected)?;
            },
        }
        Ok(())
    }
}

/// Resolve the Space on the first present row (or on exhaustion). A later
/// record cannot supply a missing frame or change an earlier decision.
pub(crate) struct WireReader {
    srids: SridFrameAdmission,
    space: Option<Space>,
    model: GeometryModel,
    epoch: Option<f64>,
    regions: WireRegions,
    context: &'static str,
    source: &'static str,
}

impl WireReader {
    fn new(
        hints: WireImportContext,
        space: Option<&PySpace>,
        namespace: Option<InputNamespace>,
        context: &'static str,
        source: &'static str,
    ) -> PyResult<Self> {
        let srids = match space {
            Some(complete) => {
                SridFrameAdmission::with_complete_space(&complete.value, None, namespace)
            },
            None => SridFrameAdmission::new(hints.crs, None, namespace),
        }
        .with_convention(hints.convention);
        Self::from_frame(
            srids,
            space.map(|s| s.value.clone()),
            hints.model,
            hints.epoch,
            hints.convention,
            context,
            source,
        )
    }

    pub(crate) fn from_frame(
        srids: SridFrameAdmission,
        space: Option<Space>,
        model: GeometryModel,
        epoch: Option<f64>,
        convention: Option<WireConvention>,
        context: &'static str,
        source: &'static str,
    ) -> PyResult<Self> {
        let regions = match convention {
            None | Some(WireConvention::Left) => WireRegions::Directed,
            Some(WireConvention::Smaller) => WireRegions::Smaller(Box::default()),
            Some(WireConvention::PostgisGeography) => WireRegions::Postgis(None),
        };
        let mut reader = Self {
            srids,
            space,
            model,
            epoch,
            regions,
            context,
            source,
        };
        if reader.srids.current_crs().is_some() {
            reader.resolve()?;
        }
        Ok(reader)
    }

    pub(crate) const fn model(&self) -> GeometryModel {
        self.model
    }

    pub(crate) const fn resolved_space(&self) -> Option<&Space> {
        self.space.as_ref()
    }

    fn resolve(&mut self) -> crate::error::Result<(&Space, &mut WireRegions)> {
        let space = match &mut self.space {
            Some(space) => space,
            slot @ None => slot.insert(Space::new(
                crate::Frame::new(self.srids.current_crs().cloned(), self.epoch)?,
                self.model,
            )?),
        };
        Ok((space, &mut self.regions))
    }

    /// Commit only when publishing a batch. Acquisition of an empty chunk of
    /// an eager column must not rule out an SRID in a later chunk.
    pub(crate) fn commit(&mut self) -> crate::error::Result<Space> {
        self.srids.commit();
        Ok(self.resolve()?.0.clone())
    }

    pub(crate) fn namespace_owner(&self) -> Option<&Py<PyAny>> {
        self.srids.namespace_owner()
    }

    pub(crate) fn decode_wkb(&mut self, bytes: &[u8], row: usize) -> PyResult<Shape> {
        let mut parsed = self.srids.parse_wkb(bytes)?;
        self.admit(&mut parsed, row)?;
        Ok(parsed.shape)
    }

    /// Check every present record in source order. The decoded shape stays
    /// in its slot unless geographic rings need a new side assignment.
    fn admit(&mut self, parsed: &mut io::WireGeometry, row: usize) -> PyResult<()> {
        // A resolved unreferenced Space is Planar and already admits plain
        // coordinates. The first inferred row and nested IDs still go through
        // frame admission, as does a plain row after an inferred EWKB label.
        if parsed.srid.is_none()
            && parsed.namespace_srids.is_none()
            && self.space.as_ref().is_some_and(Space::is_unreferenced)
        {
            return Ok(());
        }
        self.srids.admit_parsed_srids(
            parsed.srid,
            parsed.namespace_srids.as_deref(),
            row,
            self.context,
            self.source,
        )?;
        let (space, regions) = self.resolve()?;
        if space.model() != GeometryModel::Planar {
            regions.admit(space, &mut parsed.shape)?;
        }
        Ok(())
    }

    fn scalar(mut self, mut parsed: io::WireGeometry) -> PyResult<PyGeometry> {
        self.admit(&mut parsed, 0)?;
        Ok(PyGeometry::with_frame(
            parsed.shape,
            self.space.expect("present wire record"),
        ))
    }

    fn finish(mut self, rows: StreamingShapes) -> PyResult<PyGeometryArray> {
        Ok(rows.finish(self.commit()?)?)
    }

    fn read_rows<'py, T: pyo3::marker::Ungil>(
        self,
        data: &Bound<'py, PyAny>,
        expected: &'static str,
        own: impl Fn(&Bound<'py, PyAny>) -> PyResult<T>,
        parse: impl Fn(&SridFrameAdmission, &T) -> crate::error::Result<io::WireGeometry>
        + pyo3::marker::Ungil,
    ) -> PyResult<PyGeometryArray> {
        let iter = crate::py_iter_or_error(data, || PyTypeError::new_err(expected))?;
        let capacity = crate::optional_len(data)?.unwrap_or_default();
        let (reader, rows) = consume_owned_rows(
            data.py(),
            iter,
            crate::is_concrete_batch(data)?.then_some(capacity),
            |item| {
                if item.is_none() {
                    Ok(None)
                } else {
                    own(item).map(Some)
                }
            },
            (self, StreamingShapes::with_capacity(0, capacity)),
            move |(reader, rows), row, owned| {
                match owned {
                    Some(owned) => {
                        let mut parsed = parse(&reader.srids, owned)?;
                        reader.admit(&mut parsed, row)?;
                        rows.try_push(parsed.shape)?;
                    },
                    None => rows.try_push_missing()?,
                }
                Ok(())
            },
        )?;
        data.py().detach(move || reader.finish(rows))
    }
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
///     Assert a complete interpretation, including the absence of a CRS:
///     ``space=Space()`` rejects a nonzero SRID. Do not combine with separate
///     non-None ``crs``, ``epoch``, or ``model`` values.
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
    let reader = WireReader::new(
        import_context(crs, epoch, model, space, convention)?,
        space,
        parse_srid_namespace(srids)?,
        "WKT import",
        "EWKT SRID",
    )?;
    let column = support::normalize_column(data, support::ColumnReader::Rows)?;
    let data = column.as_ref().map_or(data, |column| column.as_any());
    if let Ok(text) = data.cast::<pyo3::types::PyString>() {
        let text: PyBackedStr = text.extract()?;
        let geometry = py.detach(|| reader.scalar(parse_wkt_row(&text)?))?;
        return Ok(Typed(geometry).into_pyobject(py)?.unbind());
    }
    let expected = "expected WKT string or iterable of WKT strings";
    let array = reader.read_rows(
        data,
        expected,
        |item| {
            item.cast::<pyo3::types::PyString>()
                .map_err(|_| PyTypeError::new_err(expected))?
                .extract::<PyBackedStr>()
        },
        |_, text| parse_wkt_row(text),
    )?;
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
///     Assert a complete interpretation, including the absence of a CRS:
///     ``space=Space()`` rejects a nonzero SRID. Do not combine with separate
///     non-None ``crs``, ``epoch``, or ``model`` values.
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
    let reader = WireReader::new(context, space, namespace, "WKB import", "EWKB SRID")?;
    reject_fixed_width_binary_array(data, "use dtype=object or a list of the original WKB bytes")?;
    if let Ok(owned) = data.cast::<OwnedArrowArray>() {
        let column = owned.clone().unbind();
        let array =
            py.detach(move || decode_binary_wkb(column.get().plain_wkb_storage()?, reader))?;
        return Ok(array.into_pyobject(py)?.unbind().into());
    }
    let column = support::normalize_column(data, support::ColumnReader::Wkb)?;
    let data = column.as_ref().unwrap_or(data);
    if let Some(bytes) = crate::capture_bytes(data)?.bytes() {
        let geometry = py.detach(|| {
            let parsed = reader.srids.parse_wkb(bytes.as_slice())?;
            reader.scalar(parsed)
        })?;
        return Ok(Typed(geometry).into_pyobject(py)?.unbind());
    }
    let array = if let Some(export_array) =
        data.getattr_opt(pyo3::intern!(py, "__arrow_c_array__"))?
    {
        let (schema, storage) = snapshot_arrow_array_data_from_callable(py, &export_array)?;
        validate_plain_wkb_schema(&schema, storage.data_type())?;
        let storage = DetachedArrayData(storage);
        py.detach(move || decode_binary_wkb(storage.as_data(), reader))?
    } else if let Some(export_stream) = data.getattr_opt(pyo3::intern!(py, "__arrow_c_stream__"))? {
        decode_binary_wkb_stream(py, &export_stream, reader)?
    } else {
        reader.read_rows(
            data,
            "expected WKB bytes or iterable of WKB bytes",
            wkb_payload,
            |srids, data| srids.parse_wkb(data.as_slice()),
        )?
    };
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

fn validate_plain_wkb_schema(schema: &AdmittedArrowSchema, data_type: &DataType) -> PyResult<()> {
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
    reader: WireReader,
    storage: StreamingShapes,
    row_offset: usize,
}

impl WkbArrowDecoder {
    fn new(reader: WireReader, capacity: usize) -> Self {
        Self {
            reader,
            storage: StreamingShapes::with_capacity(0, capacity),
            row_offset: 0,
        }
    }

    fn push_rows<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = Option<&'a [u8]>>,
    ) -> PyResult<()> {
        for data in rows {
            let row_index = self.row_offset;
            self.row_offset = self.row_offset.wrapping_add(1);
            let Some(bytes) = data else {
                self.storage.try_push_missing()?;
                continue;
            };
            let mut admit = || -> PyResult<()> {
                Ok(self
                    .storage
                    .try_push(self.reader.decode_wkb(bytes, row_index)?)?)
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

    fn finish(self) -> PyResult<PyGeometryArray> {
        self.reader.finish(self.storage)
    }
}

fn decode_binary_wkb_stream(
    py: Python<'_>,
    export_stream: &Bound<'_, PyAny>,
    reader: WireReader,
) -> PyResult<PyGeometryArray> {
    let mut stream = ArrowStream::open_from_callable(py, export_stream)?;
    validate_plain_wkb_schema(stream.schema(), stream.data_type())?;
    let mut decoder = WkbArrowDecoder::new(reader, 0);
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
    decoder.finish()
}

/// Decode a plain Arrow binary column of WKB values, in any of Arrow's four binary layouts.
fn decode_binary_wkb(native: &ArrayData, reader: WireReader) -> PyResult<PyGeometryArray> {
    let mut decoder = WkbArrowDecoder::new(reader, native.len());
    decoder.push_batch(native)?;
    decoder.finish()
}
