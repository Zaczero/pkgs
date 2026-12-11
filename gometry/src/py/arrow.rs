//! Arrow interchange: attached protocol/metadata handling and the native
//! owned batch decoder entry point.

use std::num::NonZeroU32;
use std::sync::Arc;

use pyo3::exceptions::{PyModuleNotFoundError, PyOverflowError, PyTypeError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyAny, PyModule, PyTuple};

use crate::crs::frame::epochs_equal;
use crate::geometry::space::{GeometryModel, Space, WireConvention};
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage};
use crate::geometry::{CoordSeqBuilder, CoordinateAxes, CsrOffsetBuilder, storage};
use crate::py::arrow_c::{
    NativeArrowBatch, NativeArrowClassification, NativeArrowImportError, NativeDecodedBatch,
    NativeDecodedStorage,
};
use crate::py::functions::{apply_wire_convention_to_array, import_context};
use crate::py::geoarrow::GeometryEncoding;
use crate::py::space::PySpace;
use crate::py::wire_crs::{InputNamespace, SridFrameAdmission};
use crate::py::{arrow_c, errors, wire_crs};
use crate::{PyGeometryArray, crs_arc};

#[derive(Clone)]
pub(crate) enum ArrowSourceContext {
    Hints {
        crs: Option<crate::Crs>,
        epoch: Option<f64>,
        model: Option<GeometryModel>,
        interior: Option<WireConvention>,
    },
    Complete {
        space: Space,
        interior: Option<WireConvention>,
    },
}

impl ArrowSourceContext {
    pub(crate) fn from_python(
        crs: Option<&Bound<'_, PyAny>>,
        epoch: Option<&Bound<'_, PyAny>>,
        model: Option<&str>,
        space: Option<&PySpace>,
        interior: Option<&str>,
    ) -> PyResult<Self> {
        let explicit_model = model.is_some();
        let context = import_context(crs, epoch, model, space, None)?;
        let interior = match interior {
            None => None,
            Some("left") => Some(WireConvention::Left),
            Some("smaller") => Some(WireConvention::Smaller),
            Some(_) => {
                return Err(errors::GeometryError::new_err(
                    "interior must be 'left' or 'smaller'",
                ));
            },
        };
        Ok(space.map_or_else(
            || Self::Hints {
                crs: context.crs,
                epoch: context.epoch,
                model: explicit_model.then_some(context.model),
                interior,
            },
            |space| Self::Complete {
                space: space.value.clone(),
                interior,
            },
        ))
    }

    fn crs(&self) -> Option<crate::Crs> {
        match self {
            Self::Hints { crs, .. } => crs.clone(),
            Self::Complete { space, .. } => space.frame().crs_owned(),
        }
    }

    const fn epoch(&self) -> Option<f64> {
        match self {
            Self::Hints { epoch, .. } => *epoch,
            Self::Complete { space, .. } => space.epoch(),
        }
    }

    const fn model(&self) -> Option<GeometryModel> {
        match self {
            Self::Hints { model, .. } => *model,
            Self::Complete { space, .. } => Some(space.model()),
        }
    }
}

crate::tokens::token_enum! {
    /// Arrow export encoding.
    pub enum ArrowEncoding("encoding", param = "encoding") {
        Auto = "auto",
        Wkb = "wkb",
    }
}
crate::tokens::token_from_pyobject!(ArrowEncoding);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WkbOffsetWidth {
    Int32,
    Int64,
    View,
}

pub(crate) fn pyarrow_module(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static PYARROW: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    PYARROW
        .get_or_try_init(py, || {
            py.import("pyarrow")
                .map(Bound::unbind)
                .map_err(|error| map_pyarrow_import_error(py, error))
        })
        .map(|module| module.bind(py))
}

fn map_pyarrow_import_error(py: Python<'_>, error: PyErr) -> PyErr {
    let missing_pyarrow = error.is_instance_of::<PyModuleNotFoundError>(py)
        && error
            .value(py)
            .getattr("name")
            .ok()
            .and_then(|name| name.extract::<Option<String>>().ok().flatten())
            .as_deref()
            == Some("pyarrow");
    if missing_pyarrow {
        PyModuleNotFoundError::new_err(
            "Arrow interop requires pyarrow; install gometry with pyarrow available",
        )
    } else {
        error
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PyArrowInputKind {
    Container,
    Reader,
}

/// A genuine PyArrow object necessarily keeps its top-level module loaded.
/// Looking there avoids importing an optional dependency merely to inspect a
/// foreign Arrow-C provider.
fn loaded_pyarrow_module(py: Python<'_>) -> PyResult<Option<Bound<'_, PyModule>>> {
    PyModule::get_loaded(py, pyo3::intern!(py, "pyarrow"))
}

fn pyarrow_input_kind(
    pa: &Bound<'_, PyModule>,
    value: &Bound<'_, PyAny>,
) -> PyResult<Option<PyArrowInputKind>> {
    let reader = pa.getattr("RecordBatchReader")?;
    if value.is_instance(&reader)? {
        return Ok(Some(PyArrowInputKind::Reader));
    }
    for class_name in ["Array", "ChunkedArray", "Table", "RecordBatch"] {
        let class = pa.getattr(class_name)?;
        if value.is_instance(&class)? {
            return Ok(Some(PyArrowInputKind::Container));
        }
    }
    Ok(None)
}

pub(crate) fn gometry_arrow_module(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static GOMETRY_ARROW: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    GOMETRY_ARROW
        .get_or_try_init(py, || py.import("gometry._arrow").map(Bound::unbind))
        .map(|module| module.bind(py))
}

pub(crate) fn reject_requested_schema(
    requested_schema: Option<&Bound<'_, PyAny>>,
    default_schema: &arrow_c::SchemaNode,
) -> PyResult<bool> {
    if let Some(requested_schema) = requested_schema
        && !requested_schema.is_none()
    {
        return default_schema
            .matches_requested_schema(requested_schema)?
            .ok_or_else(|| {
                PyTypeError::new_err("requested_schema does not match the default Arrow schema")
            });
    }
    Ok(false)
}

pub(crate) fn reconcile_arrow_epoch(
    embedded: Option<f64>,
    explicit: Option<f64>,
) -> PyResult<Option<f64>> {
    match (embedded, explicit) {
        (Some(embedded), Some(explicit)) if !epochs_equal(embedded, explicit) => {
            Err(errors::epoch_mismatch_error(
                "GeoArrow epoch metadata conflicts with epoch=",
                Some(explicit),
                Some(embedded),
                None,
            ))
        },
        (Some(embedded), None) => Ok(Some(embedded)),
        (_, Some(explicit)) => Ok(Some(explicit)),
        (None, None) => Ok(None),
    }
}

/// Accumulate producer-independent Arrow payloads and row metadata. Raw Arrow
/// shells and buffers are never stored here. Homogeneous primitive batches
/// remain packed until the final canonical array is published; unsupported or
/// structurally non-packable batches use the explicit mixed lane.
pub(crate) struct NativeArrowAccumulator {
    classification: Arc<NativeArrowClassification>,
    namespace: Option<InputNamespace>,
    storage: Vec<NativeDecodedStorage>,
    srids: Vec<Option<NonZeroU32>>,
    namespace_srids: Vec<Option<crate::io::WkbNamespaceSrids>>,
    missing: Vec<usize>,
    length: usize,
}

impl NativeArrowAccumulator {
    pub(crate) fn new<C: Into<Arc<NativeArrowClassification>>>(
        classification: C,
        namespace: Option<InputNamespace>,
    ) -> Self {
        Self {
            classification: classification.into(),
            namespace,
            storage: Vec::new(),
            srids: Vec::new(),
            namespace_srids: Vec::new(),
            missing: Vec::new(),
            length: 0,
        }
    }

    pub(crate) fn push_decoded(
        &mut self,
        decoded: NativeDecodedBatch,
    ) -> Result<(), NativeArrowImportError> {
        let payload_len = decoded.storage.len();
        if (!decoded.srids.is_empty() && payload_len != decoded.srids.len())
            || (!decoded.namespace_srids.is_empty() && payload_len != decoded.namespace_srids.len())
            || payload_len.checked_add(decoded.missing.len()) != Some(decoded.length)
        {
            return Err(NativeArrowImportError::geoarrow(
                "native Arrow decoder returned inconsistent row counts",
            ));
        }
        if decoded.length == 0 {
            // Admission and decoding above still validate every batch,
            // including offset-bearing empties. A genuinely zero-row batch
            // carries no row metadata; drop it before retaining an empty part.
            // Check the decoded length rather than storage length so a
            // non-empty all-missing batch still retains its row metadata.
            return Ok(());
        }
        let row_base = self.length;
        let new_length = row_base.checked_add(decoded.length).ok_or(
            crate::error::ResourceError::SizeOverflowContext("Arrow row count overflows"),
        )?;
        let NativeDecodedBatch {
            storage,
            mut srids,
            mut namespace_srids,
            missing,
            length: decoded_length,
        } = decoded;
        for &local in &missing {
            if local >= decoded_length {
                return Err(NativeArrowImportError::geoarrow(
                    "native Arrow decoder returned an out-of-range missing row",
                ));
            }
        }
        self.storage.reserve(1);
        self.srids.reserve(srids.len());
        self.namespace_srids.reserve(namespace_srids.len());
        self.missing.reserve(missing.len());
        // `new_length` checked the row-base addition, and every local row was
        // checked above, so wrapping addition here is exact.
        for local in missing {
            self.missing.push(row_base.wrapping_add(local));
        }
        self.storage.push(storage);
        self.srids.append(&mut srids);
        self.namespace_srids.append(&mut namespace_srids);
        self.length = new_length;
        Ok(())
    }

    pub(crate) fn finish(
        self,
        py: Python<'_>,
        context: ArrowSourceContext,
    ) -> PyResult<PyGeometryArray> {
        let Self {
            classification,
            namespace,
            storage,
            srids,
            namespace_srids,
            missing: missing_rows,
            length,
            ..
        } = self;
        let encoding = classification.encoding;
        let metadata_crs = classification.crs.as_deref();
        let metadata_epoch = classification.epoch;
        let model = classification.model;
        let model_declared = classification.model_declared;
        let (explicit_crs, explicit_epoch, explicit_model, complete_space, interior) = match context
        {
            ArrowSourceContext::Hints {
                crs,
                epoch,
                model,
                interior,
            } => (crs, epoch, model, None, interior),
            ArrowSourceContext::Complete { space, interior } => (
                space.frame().crs_owned(),
                space.epoch(),
                Some(space.model()),
                Some(space),
                interior,
            ),
        };
        let crs = py.detach(|| -> PyResult<_> {
            // Check metadata compatibility before row-level EWKB SRIDs.
            wire_crs::guard_embedded_crs_conflict(
                metadata_crs,
                explicit_crs.as_ref().map(crate::Crs::as_str),
                "GeoArrow CRS",
            )?;
            let mut frame =
                SridFrameAdmission::new(explicit_crs, metadata_crs.map(crs_arc), namespace);
            let has_srids = encoding == GeometryEncoding::Wkb;
            let mut missing = missing_rows.iter().copied().peekable();
            let mut srids = srids.into_iter();
            let collect_namespace_srids = !namespace_srids.is_empty();
            let mut namespace_srids = namespace_srids.into_iter();
            for row in 0..length {
                if missing.peek() == Some(&row) {
                    missing.next();
                    continue;
                }
                let srid = if has_srids {
                    srids.next().ok_or_else(|| {
                        errors::ParseError::new_err(
                            "native Arrow decoder returned inconsistent row counts",
                        )
                    })?
                } else {
                    None
                };
                let namespace_ids = if collect_namespace_srids {
                    Some(namespace_srids.next().ok_or_else(|| {
                        errors::ParseError::new_err(
                            "native Arrow decoder returned inconsistent row counts",
                        )
                    })?)
                } else {
                    None
                };
                frame.admit_parsed_srids(
                    srid,
                    namespace_ids.as_ref().and_then(Option::as_deref),
                    row,
                    "Arrow import",
                    "EWKB SRID",
                )?;
            }
            if missing.peek().is_some()
                || (has_srids && srids.next().is_some())
                || (collect_namespace_srids && namespace_srids.next().is_some())
            {
                return Err(errors::ParseError::new_err(
                    "native Arrow decoder returned inconsistent row counts",
                ));
            }
            frame.finish()
        })?;
        let epoch = reconcile_arrow_epoch(metadata_epoch, explicit_epoch)?;
        let output = py.detach(|| -> crate::error::Result<_> {
            if model_declared && explicit_model.is_some_and(|explicit| explicit != model) {
                let explicit =
                    explicit_model.expect("model declaration conflict requires a model hint");
                return Err(crate::geometry::GeometryErrorKind::ModelMismatch {
                    operation: "Arrow import".into(),
                    left: explicit.name(),
                    right: model.name(),
                }
                .into());
            }
            let source_frame = crate::Frame::new(crs, epoch)?;
            let frame = match complete_space.as_ref() {
                Some(space) => Space::for_import(source_frame, Some(space), "Arrow import")?,
                None => Space::new(source_frame, explicit_model.unwrap_or(model))?,
            };
            let storage =
                interchange::admit_storage(combine_native_storage(storage)?, &frame, interior)?;
            let missing = storage::ValidityMask::from_sparse(length, &missing_rows);
            PyGeometryArray::from_result_storage(
                Arc::new(storage),
                frame,
                missing,
                crate::array::StorageLayout::PresentOnly,
                crate::array::ComputedCaches::fresh(),
            )
        })?;
        if let Some(interior) = interior {
            let model = output.frame.model();
            if model == GeometryModel::Planar {
                return Err(errors::GeometryError::new_err(
                    "interior='left' and 'smaller' require Chart or Spherical Space",
                ));
            }
            apply_wire_convention_to_array(py, output, model, Some(interior))
        } else {
            Ok(output)
        }
    }
}

/// Convert native Arrow-import failures while attached to the Python boundary.
pub(crate) fn arrow_import_error(error: NativeArrowImportError) -> PyErr {
    match error {
        NativeArrowImportError::GeoArrow(message) => geoarrow_parse_error(message),
        NativeArrowImportError::Core(error) => error.into(),
        NativeArrowImportError::Type(message) => PyTypeError::new_err(message),
        NativeArrowImportError::Overflow(message) => PyOverflowError::new_err(message),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NativePackedFamily {
    Points(CoordinateAxes),
    Lines(CoordinateAxes),
    Polygons(CoordinateAxes),
}

fn native_packed_family(storage: &NativeDecodedStorage) -> Option<NativePackedFamily> {
    let NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(storage)) = storage else {
        return None;
    };
    Some(match storage {
        PackedStorage::Points { coords, row_map } if row_map.is_identity() => {
            NativePackedFamily::Points(coords.axes())
        },
        PackedStorage::Lines {
            coords, row_map, ..
        } if row_map.is_identity() => NativePackedFamily::Lines(coords.axes()),
        PackedStorage::Polygons {
            coords, row_map, ..
        } if row_map.is_identity() => NativePackedFamily::Polygons(coords.axes()),
        PackedStorage::Points { .. }
        | PackedStorage::Lines { .. }
        | PackedStorage::Polygons { .. } => return None,
    })
}

/// Join direct packed batches once, after stream/chunk admission has finished.
/// A kind/axes mismatch or the packed i32 domain is a structural fallback to
/// mixed shape storage; allocation and size errors remain native errors.
fn combine_native_storage(
    parts: Vec<NativeDecodedStorage>,
) -> crate::error::Result<GeometryArrayStorage> {
    let Some(first) = parts.first() else {
        return Ok(GeometryArrayStorage::Mixed(Vec::new()));
    };
    if parts.len() == 1 {
        return match parts.into_iter().next().expect("one part exists") {
            NativeDecodedStorage::Packed(storage) => Ok(storage),
            NativeDecodedStorage::Mixed(shapes) => Ok(GeometryArrayStorage::Mixed(shapes)),
        };
    }
    let family = native_packed_family(first);
    let all_same_packed = family.is_some()
        && parts
            .iter()
            .all(|part| native_packed_family(part) == family);
    if all_same_packed && let Some(storage) = combine_packed_parts(&parts)? {
        return Ok(storage);
    }
    // The packed i32 domain is a structural limit. Re-open the parts as mixed
    // rows below; no allocation failure is hidden by this branch.

    let total = parts.iter().try_fold(0_usize, |total, part| {
        total
            .checked_add(part.len())
            .ok_or(crate::error::ResourceError::SizeOverflow)
    })?;
    let mut shapes = Vec::with_capacity(total);
    for part in parts {
        let mut part = part.into_shapes()?;
        shapes.append(&mut part);
    }
    Ok(GeometryArrayStorage::Mixed(shapes))
}

fn combine_packed_parts(
    parts: &[NativeDecodedStorage],
) -> crate::error::Result<Option<GeometryArrayStorage>> {
    let family = native_packed_family(parts.first().expect("non-empty parts"))
        .expect("packed parts have one family");
    let mut total_rows = 0_usize;
    let mut total_vertices = 0_usize;
    let mut total_rings = 0_usize;
    for part in parts {
        let NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(storage)) = part else {
            unreachable!("packed parts have one family")
        };
        match storage {
            PackedStorage::Points { coords, .. } => {
                total_rows = total_rows
                    .checked_add(coords.len())
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                total_vertices = total_rows;
            },
            PackedStorage::Lines {
                coords, offsets, ..
            } => {
                total_rows = total_rows
                    .checked_add(offsets.len().saturating_sub(1))
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                total_vertices = total_vertices
                    .checked_add(coords.len())
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
            },
            PackedStorage::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                ..
            } => {
                total_rows = total_rows
                    .checked_add(polygon_offsets.len().saturating_sub(1))
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                total_rings = total_rings
                    .checked_add(ring_offsets.len().saturating_sub(1))
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                total_vertices = total_vertices
                    .checked_add(coords.len())
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
            },
        }
    }
    if total_vertices > i32::MAX as usize || total_rings > i32::MAX as usize {
        return Ok(None);
    }

    match family {
        NativePackedFamily::Points(axes) => {
            let mut builder = CoordSeqBuilder::with_capacity(axes, total_vertices);
            for part in parts {
                let NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(
                    PackedStorage::Points { coords, .. },
                )) = part
                else {
                    unreachable!("packed parts have one point family")
                };
                builder.extend_window(coords, 0..coords.len());
            }
            let coords = Arc::new(builder.finish()?);
            Ok(Some(GeometryArrayStorage::Packed(PackedStorage::Points {
                coords,
                row_map: storage::RowSelection::Identity,
            })))
        },
        NativePackedFamily::Lines(axes) => {
            let mut builder = CoordSeqBuilder::with_capacity(axes, total_vertices);
            let mut offsets = CsrOffsetBuilder::with_capacity(total_rows);
            for part in parts {
                let NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(
                    PackedStorage::Lines {
                        coords: source,
                        offsets: source_offsets,
                        ..
                    },
                )) = part
                else {
                    unreachable!("packed parts have one line family")
                };
                for &[start, end] in source_offsets.as_slice().array_windows::<2>() {
                    let window = start as usize..end as usize;
                    builder.extend_window(source, window);
                    offsets.push_end(builder.len(), i32::MAX as usize)?;
                }
            }
            let coords = builder.finish()?;
            let coord_len = coords.len();
            Ok(Some(GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords: Arc::new(coords),
                offsets: offsets.finish(coord_len)?,
                row_map: storage::RowSelection::Identity,
            })))
        },
        NativePackedFamily::Polygons(axes) => {
            let mut builder = CoordSeqBuilder::with_capacity(axes, total_vertices);
            let mut ring_offsets = CsrOffsetBuilder::with_capacity(total_rings);
            let mut polygon_offsets = CsrOffsetBuilder::with_capacity(total_rows);
            let mut regions = storage::areal::PolygonRegionsBuilder::new(total_rows, total_rings);
            let mut rings = 0_usize;
            for part in parts {
                let NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(
                    PackedStorage::Polygons {
                        coords: source,
                        ring_offsets: source_ring_offsets,
                        polygon_offsets: source_polygon_offsets,
                        regions: source_regions,
                        ..
                    },
                )) = part
                else {
                    unreachable!("packed parts have one polygon family")
                };
                let source_window = source_polygon_offsets
                    .window(0..source_polygon_offsets.len().saturating_sub(1))?;
                if !regions.accepts_window(source_regions, source_window) {
                    return Ok(None);
                }
                regions.extend_window(source_regions, source_window, polygon_offsets.row_count());
                let mut source_rings = source_ring_offsets.as_slice().array_windows::<2>();
                for &[ring_start, ring_end] in
                    source_polygon_offsets.as_slice().array_windows::<2>()
                {
                    let ring_count = (ring_end as usize).wrapping_sub(ring_start as usize);
                    for _ in 0..ring_count {
                        let &[start, end] = source_rings
                            .next()
                            .expect("admitted polygon offsets cover every ring");
                        let window = start as usize..end as usize;
                        builder.extend_window(source, window);
                        ring_offsets.push_end(builder.len(), i32::MAX as usize)?;
                        rings = rings.wrapping_add(1);
                    }
                    polygon_offsets.push_end(rings, i32::MAX as usize)?;
                }
            }
            let coords = builder.finish()?;
            let coord_len = coords.len();
            let ring_offsets = ring_offsets.finish(coord_len)?.cast_level();
            let polygon_offsets = polygon_offsets.finish(rings)?.cast_level();
            let regions = regions.finish(coords.axes(), &ring_offsets, &polygon_offsets)?;
            Ok(Some(GeometryArrayStorage::Packed(
                PackedStorage::Polygons {
                    coords: Arc::new(coords),
                    ring_offsets,
                    polygon_offsets,
                    regions,
                    row_map: storage::RowSelection::Identity,
                },
            )))
        },
    }
}

/// A selected value and the classification admitted from its actual field or
/// (for a standalone array) its type, before consuming any Arrow-C export.
struct ArrowGeometryInput {
    value: Py<PyAny>,
    classification: NativeArrowClassification,
}

fn arrow_geometry_input(value: &Bound<'_, PyAny>) -> PyResult<ArrowGeometryInput> {
    let input = |value: Bound<'_, PyAny>, field: Option<&Bound<'_, PyAny>>| {
        let classification = metadata::arrow_classification_for_value(&value, field)?;
        Ok(ArrowGeometryInput {
            value: value.unbind(),
            classification,
        })
    };
    if value
        .getattr_opt(pyo3::intern!(value.py(), "type"))?
        .is_some()
        || value
            .getattr_opt(pyo3::intern!(value.py(), "chunks"))?
            .is_some()
    {
        return input(value.clone(), None);
    }
    let names = value
        .getattr_opt(pyo3::intern!(value.py(), "column_names"))?
        .ok_or_else(|| {
            PyTypeError::new_err(
                "expected a GeoArrow-encoded Arrow array, ChunkedArray, Table, or RecordBatch",
            )
        })?;
    let names = crate::collect_py_strings(&names, "Arrow column names")?;
    if names.is_empty() {
        return Err(PyTypeError::new_err(
            "Arrow table or record batch has no columns",
        ));
    }
    let schema = value.getattr_opt(pyo3::intern!(value.py(), "schema"))?;
    let column_input = |index: usize| {
        let column = value.call_method1(pyo3::intern!(value.py(), "column"), (index,))?;
        let field = schema
            .as_ref()
            .map(|schema| schema.call_method1(pyo3::intern!(schema.py(), "field"), (index,)))
            .transpose()?;
        input(column, field.as_ref())
    };
    let mut geometry_name_index = None;
    for (index, name) in names.iter().enumerate() {
        if name == "geometry" && geometry_name_index.replace(index).is_some() {
            return Err(PyTypeError::new_err(
                "Arrow table or record batch has multiple columns named 'geometry'; select one column explicitly",
            ));
        }
    }
    if let Some(index) = geometry_name_index {
        return column_input(index);
    }
    let mut geometry_column = None;
    for index in 0..names.len() {
        if let Some(input) = probe_geometry(column_input(index), value.py())?
            && geometry_column.replace(input).is_some()
        {
            return Err(PyTypeError::new_err(
                "Arrow table or record batch has multiple geometry-like columns; use table['geometry'] or select one column explicitly",
            ));
        }
    }
    geometry_column.ok_or_else(|| {
        PyTypeError::new_err(
            "expected an Arrow geometry array, chunked array, or table/record batch with a 'geometry' column or exactly one geometry-like column",
        )
    })
}

/// Table autodetection treats an ordinary unsupported column as a negative
/// classification, but malformed metadata remains visible.
pub(super) fn probe_geometry<T>(result: PyResult<T>, py: Python<'_>) -> PyResult<Option<T>> {
    match result {
        Ok(classification) => Ok(Some(classification)),
        Err(error) if error.is_instance_of::<PyTypeError>(py) => Ok(None),
        Err(error) => Err(error),
    }
}

/// An admitted geometry field, reusable across chunks of that field.
#[pyclass(
    name = "_ArrowGeometryDecoder",
    module = "gometry._lib",
    frozen,
    immutable_type
)]
pub(crate) struct ArrowGeometryDecoder(Arc<NativeArrowClassification>);

impl ArrowGeometryDecoder {
    pub(crate) fn new(classification: NativeArrowClassification) -> Self {
        Self(Arc::new(classification))
    }
}

#[pymethods]
impl ArrowGeometryDecoder {
    #[pyo3(signature = (data, *, crs = None, srids = None, epoch = None, model = None, space = None, interior = None))]
    fn decode(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        crs: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        epoch: Option<&Bound<'_, PyAny>>,
        model: Option<&str>,
        space: Option<&PySpace>,
        interior: Option<&str>,
    ) -> PyResult<PyGeometryArray> {
        let namespace = wire_crs::parse_srid_namespace(srids)?;
        let context = ArrowSourceContext::from_python(crs, epoch, model, space, interior)?;
        decode_selected(py, data, Arc::clone(&self.0), context, namespace)
    }
}

#[pyfunction(name = "_classify_arrow_field")]
#[pyo3(signature = (field, *, required = false))]
fn classify_arrow_field(
    field: &Bound<'_, PyAny>,
    required: bool,
) -> PyResult<Option<ArrowGeometryDecoder>> {
    let result = metadata::arrow_classification_for_value(field, Some(field));
    let classification = if required {
        Some(result?)
    } else {
        probe_geometry(result, field.py())?
    };
    Ok(classification.map(ArrowGeometryDecoder::new))
}

fn classified_arrow_batch(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    classification: &NativeArrowClassification,
) -> PyResult<NativeArrowBatch> {
    let capsules = value.call_method1(pyo3::intern!(py, "__arrow_c_array__"), (py.None(),))?;
    let tuple = capsules.cast::<PyTuple>()?;
    if tuple.len() != 2 {
        return Err(PyTypeError::new_err(
            "__arrow_c_array__ must return (schema_capsule, array_capsule)",
        ));
    }
    let schema = tuple.get_item(0)?;
    let array = tuple.get_item(1)?;
    let batch = arrow_c::native_arrow_batch_from_capsules_with_classification(
        &schema,
        &array,
        classification,
    )?;
    drop(capsules);
    Ok(batch)
}

fn decode_selected<C: Into<Arc<NativeArrowClassification>>>(
    py: Python<'_>,
    selected: &Bound<'_, PyAny>,
    classification: C,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<PyGeometryArray> {
    let collect_namespace_srids = namespace.is_some();
    let mut accumulator = NativeArrowAccumulator::new(classification, namespace);

    let chunks = if selected.cast_exact::<PyTuple>().is_ok() {
        Some(selected.clone())
    } else {
        selected.getattr_opt(pyo3::intern!(py, "chunks"))?
    };
    if let Some(chunks) = chunks {
        for (index, chunk) in chunks.try_iter()?.enumerate() {
            let chunk = chunk?;
            crate::check_python_signals(py, index)?;
            let batch = classified_arrow_batch(py, &chunk, &accumulator.classification)?;
            py.detach(|| accumulator.push_decoded(batch.decode(collect_namespace_srids)?))
                .map_err(arrow_import_error)?;
        }
    } else {
        let batch = classified_arrow_batch(py, selected, &accumulator.classification)?;
        py.detach(|| accumulator.push_decoded(batch.decode(collect_namespace_srids)?))
            .map_err(arrow_import_error)?;
    }
    accumulator.finish(py, context)
}

fn geometries_from_pyarrow(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<Py<PyAny>> {
    let input = arrow_geometry_input(value)?;
    Ok(decode_selected(
        py,
        input.value.bind(py),
        input.classification,
        context,
        namespace,
    )?
    .into_pyobject(py)?
    .into_any()
    .unbind())
}

#[pyfunction]
#[pyo3(
    name = "_from_geoparquet_arrow",
    signature = (data, layout, *, crs = None, epoch = None, model = "planar")
)]
fn py_from_geoparquet_arrow(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    layout: &Bound<'_, PyAny>,
    crs: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: &str,
) -> PyResult<Py<PyAny>> {
    let layout = layout.cast::<metadata::GeoParquetPhysicalLayout>()?.get();
    let context = ArrowSourceContext::from_python(crs, epoch, Some(model), None, None)?;
    let embedded_crs = context.crs().map(|value| value.as_str().to_owned());
    let embedded_epoch = context.epoch();
    let model = context.model().expect("GeoParquet supplies a model");
    if model == GeometryModel::Chart {
        return Err(PyTypeError::new_err(
            "GeoParquet model must be 'planar' or 'spherical'",
        ));
    }
    let classification = layout.classification(embedded_crs, embedded_epoch, model);
    let array = decode_selected(py, data, classification, context, None)?;
    // GeoParquet restricts the geometry kinds even when metadata leaves the
    // type inventory unknown. That restriction does not apply to ordinary Arrow WKB.
    py.detach(|| array.reject_curves("GeoParquet"))?;
    Ok(array.into_pyobject(py)?.into_any().unbind())
}

/// Publish one typed geometry column and retain its rows for file metadata.
#[pyfunction]
#[pyo3(
    name = "_geoparquet_publication",
    signature = (array, *, encoding = ArrowEncoding::Auto),
    text_signature = "(array, *, encoding='auto')"
)]
fn py_geoparquet_publication(
    py: Python<'_>,
    array: &Bound<'_, PyGeometryArray>,
    encoding: ArrowEncoding,
) -> PyResult<(Py<PyAny>, PyGeometryArray)> {
    export::geoparquet_publication(py, &array.borrow(), encoding)
}

pub(crate) use metadata::{
    decode_extension_name, geoarrow_parse_error, parse_geoarrow_extension_metadata,
    parse_geoarrow_extension_metadata_with_model_declaration,
};

mod axes;
mod export;
pub(crate) mod interchange;
mod metadata;

pub(crate) use axes::accumulate_geometry_axes;
pub(crate) use export::{array_to_arrow, shapes_to_arrow, shapes_to_wkb_arrow};

/// Build geometries from an Arrow array, table, record batch, reader, or
/// Arrow-C provider.
///
/// Geographic literal edges are subdivided as needed for the periodic native
/// chart, with rounded new coordinates and affine wire Z/M interpolation.
/// Longitude aliases may be canonicalized. Original ordinate occurrences are
/// retained; exact external point incidence is not a round-trip guarantee.
/// Raw WKT/WKB readers retain literal coordinates without this adaptation.
///
/// Parameters
/// ----------
/// data : object
///     A foreign PyArrow ``Array``, ``ChunkedArray``, ``Table``,
///     ``RecordBatch``, or ``RecordBatchReader``, or an object implementing
///     ``__arrow_c_array__`` or ``__arrow_c_stream__``. The input must use a
///     supported GeoArrow encoding, including GeoArrow WKB. Pass the provider
///     object itself; the capsule tuple returned by manually calling
///     ``__arrow_c_array__`` is not a supported input.
///
/// crs : str, int, or CRS-like object, optional
///     CRS to attach when the input has no embedded CRS. If embedded metadata
///     is present, it must be operationally compatible with this value and the
///     explicit value is retained as the result's CRS. Passing ``None`` does
///     not strip compatible embedded metadata.
///
/// srids : mapping[int, CRS-like], optional
///     Resolve nonzero SRIDs in GeoArrow WKB storage through this source-local
///     namespace. Supplying it disables EPSG fallback; missing identifiers fail.
///
/// epoch : numeric scalar or 0-D numeric array, optional
///     Coordinate epoch (decimal year) to attach as frame metadata. A supplied
///     epoch must be finite and have a compatible embedded or explicit CRS; an
///     embedded epoch is preserved when this argument is omitted.
///
/// model : {"planar", "chart", "spherical"}, optional
///     Edge model for plain WKB storage without GeoArrow edge metadata.
///     GeoArrow extensions declare Planar edges when ``edges`` is omitted.
///
/// space : Space, optional
///     Complete interpretation to assert or apply. Cannot be combined with
///     non-None ``crs``, ``epoch``, or ``model`` values.
///
/// interior : {"left", "smaller"}, optional
///     Select the directed left-side or smaller region for geographic rings.
///     Omission uses directed left-side admission.
///
/// Returns
/// -------
/// GeometryArray[Geometry | None]
///     Decoded geometry rows. Arrow null slots become missing ``None`` rows;
///     typed empty geometries remain typed empty values. Empty input produces
///     an empty array, retaining compatible CRS and epoch metadata when
///     available.
///
/// Raises
/// ------
/// CRSError
///     If ``crs`` or an embedded EWKB SRID cannot be resolved, an SRID is
///     missing from ``srids``, or ``epoch`` is supplied without a CRS or with a
///     static CRS.
/// CRSMismatchError
///     If explicit CRS or epoch metadata conflicts with embedded metadata, or
///     EWKB row SRIDs disagree.
/// GeometryError
///     If ``epoch`` is not finite, an explicit model conflicts with declared
///     Arrow edge metadata, or admitted geometry data violates a geometry
///     invariant, or the complete ``space`` conflicts with source frame or
///     model metadata. Zero is not a valid ``srids`` key; an ``interior``
///     selection must be ``"left"`` or ``"smaller"`` and requires Chart or
///     Spherical geometry.
/// ParseError
///     If GeoArrow metadata, offsets, validity buffers, coordinate buffers, or
///     WKB data are malformed, or a selected table geometry child is absent
///     or out of range.
/// TypeError
///     If ``data`` is not a supported Arrow object or provider, its schema or
///     encoding cannot be classified, it has no geometry column, a C array
///     length or offset is negative, its ``null_count`` is below -1 (``-1``
///     means unknown) or a known count exceeds the logical length, or its
///     format-specific buffer/child layout conflicts with the schema, or
///     ``srids`` is not a mapping from integer identifiers to CRS values.
/// OSError
///     If an Arrow C stream schema or batch callback returns a nonzero status
///     other than ``ENOMEM``; the callback status is exposed as ``errno``.
/// MemoryError
///     If an Arrow C stream callback returns ``ENOMEM``.
/// OverflowError
///     If a nonnegative Arrow buffer byte span or accumulated row count
///     overflows platform pointer width.
///
/// See Also
/// --------
/// GeometryArray.to_arrow : Export an array as a GeoArrow array.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> source = gm.points([1.0], [2.0])
/// >>> restored = gm.from_arrow(source.to_arrow())
/// >>> restored.to_wkt()
/// ['POINT (1 2)']
#[pyfunction(name = "_geometry_from_arrow")]
#[pyo3(signature = (data, *, crs = None, srids = None, epoch = None, model = None, space = None, interior = None))]
fn geometry_from_arrow(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    crs: Option<&Bound<'_, PyAny>>,
    srids: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    interior: Option<&str>,
) -> PyResult<Py<PyAny>> {
    if crate::exact_geometry(data).is_some() || crate::exact_geometry_array(data).is_some() {
        return Err(PyTypeError::new_err(
            "from_arrow expects foreign Arrow data; a Geometry or GeometryArray is already decoded",
        ));
    }
    let namespace = wire_crs::parse_srid_namespace(srids)?;
    let context = ArrowSourceContext::from_python(crs, epoch, model, space, interior)?;
    if let Some(pa) = loaded_pyarrow_module(py)? {
        match pyarrow_input_kind(&pa, data)? {
            Some(PyArrowInputKind::Container) => {
                return geometries_from_pyarrow(py, data, context, namespace);
            },
            Some(PyArrowInputKind::Reader) => {
                // Reader consumption and table construction are attached; the
                // selected table column still enters the same C-export decoder.
                let table = data.call_method0(pyo3::intern!(data.py(), "read_all"))?;
                return geometries_from_pyarrow(py, &table, context, namespace);
            },
            None => {},
        }
    }
    if let Some(output) = arrow_c::geometries_from_arrow_c(py, data, context, namespace)? {
        return Ok(output);
    }
    Err(PyTypeError::new_err(
        "expected a GeoArrow-encoded Arrow array, ChunkedArray, Table, RecordBatch, RecordBatchReader, or Arrow C provider",
    ))
}

/// Decode owned Arrow chunks under one schema classification and one source
/// admission, so row metadata such as EWKB SRIDs resolves across the complete
/// eager column.
#[pyfunction(name = "_from_arrow_chunks")]
#[pyo3(signature = (chunks, *, crs = None, srids = None, epoch = None, model = None, space = None, interior = None))]
fn from_arrow_chunks(
    py: Python<'_>,
    chunks: &Bound<'_, PyTuple>,
    crs: Option<&Bound<'_, PyAny>>,
    srids: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    interior: Option<&str>,
) -> PyResult<Py<PyAny>> {
    if chunks.is_empty() {
        return Err(PyTypeError::new_err("Arrow geometry column has no chunks"));
    }
    let first_chunk = chunks.get_item(0)?;
    let first_capsules =
        first_chunk.call_method1(pyo3::intern!(py, "__arrow_c_array__"), (py.None(),))?;
    let first_capsules = first_capsules.cast::<PyTuple>()?;
    if first_capsules.len() != 2 {
        return Err(PyTypeError::new_err(
            "__arrow_c_array__ must return (schema_capsule, array_capsule)",
        ));
    }
    let (first_batch, classification) = arrow_c::native_arrow_batch_from_capsules(
        &first_capsules.get_item(0)?,
        &first_capsules.get_item(1)?,
    )?;
    let namespace = wire_crs::parse_srid_namespace(srids)?;
    let context = ArrowSourceContext::from_python(crs, epoch, model, space, interior)?;
    let collect_namespace_srids = namespace.is_some();
    let mut accumulator = NativeArrowAccumulator::new(classification, namespace);
    py.detach(|| accumulator.push_decoded(first_batch.decode(collect_namespace_srids)?))
        .map_err(arrow_import_error)?;
    for index in 1..chunks.len() {
        crate::check_python_signals(py, index)?;
        let chunk = chunks.get_item(index)?;
        let capsules = chunk.call_method1(pyo3::intern!(py, "__arrow_c_array__"), (py.None(),))?;
        let capsules = capsules.cast::<PyTuple>()?;
        if capsules.len() != 2 {
            return Err(PyTypeError::new_err(
                "__arrow_c_array__ must return (schema_capsule, array_capsule)",
            ));
        }
        let (batch, classification) = arrow_c::native_arrow_batch_from_capsules(
            &capsules.get_item(0)?,
            &capsules.get_item(1)?,
        )?;
        if &classification != accumulator.classification.as_ref() {
            return Err(PyTypeError::new_err(
                "Arrow geometry chunks have conflicting schemas or metadata",
            ));
        }
        py.detach(|| accumulator.push_decoded(batch.decode(collect_namespace_srids)?))
            .map_err(arrow_import_error)?;
    }
    Ok(accumulator
        .finish(py, context)?
        .into_pyobject(py)?
        .into_any()
        .unbind())
}

/// Register the Arrow interchange free functions on the module.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(
        m;
        geometry_from_arrow,
        from_arrow_chunks,
        classify_arrow_field,
        py_from_geoparquet_arrow,
        py_geoparquet_publication,
        metadata::py_parse_geoarrow_extension_metadata,
        metadata::py_parse_geoparquet_column_frame,
        metadata::py_admit_geoparquet_geometry_storage,
    );
    m.add_class::<ArrowGeometryDecoder>()?;
    m.add_class::<metadata::GeoParquetColumnFrame>()?;
    m.add_class::<metadata::GeoParquetPhysicalLayout>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::{PyImportError, PyModuleNotFoundError, PyRuntimeError};
    use pyo3::ffi::c_str;
    use pyo3::prelude::*;
    use pyo3::types::PyDict;

    use super::{
        NativeArrowAccumulator, NativeDecodedBatch, NativeDecodedStorage, WkbOffsetWidth,
        pyarrow_module,
    };
    use crate::geometry::space::GeometryModel;
    use crate::py::arrow_c::NativeArrowClassification;
    use crate::py::geoarrow::GeometryEncoding;

    #[test]
    fn empty_decoded_batch_is_not_retained() {
        let decoded = NativeDecodedBatch {
            length: 0,
            storage: NativeDecodedStorage::Mixed(Vec::new()),
            srids: Vec::new(),
            namespace_srids: Vec::new(),
            missing: Vec::new(),
        };
        let mut accumulator = NativeArrowAccumulator::new(
            NativeArrowClassification {
                encoding: GeometryEncoding::Point,
                wkb_offset_width: WkbOffsetWidth::Int32,
                crs: None,
                epoch: None,
                model: GeometryModel::Planar,
                model_declared: false,
            },
            None,
        );
        let ((), allocations) = crate::test_support::allocation_count(|| {
            accumulator
                .push_decoded(decoded)
                .expect("empty decoded batch should be accepted");
        });
        assert_eq!(allocations, 0);
        assert!(accumulator.storage.is_empty());
        assert_eq!(accumulator.storage.capacity(), 0);
        assert_eq!(accumulator.length, 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn pyarrow_import_reclassifies_only_missing_root_module() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"import sys
class FailureFinder:
    mode = 'missing'
    def find_spec(self, fullname, path=None, target=None):
        if fullname != 'pyarrow': return None
        if self.mode == 'missing':
            raise ModuleNotFoundError("No module named 'pyarrow'", name='pyarrow')
        if self.mode == 'broken':
            raise RuntimeError('broken pyarrow initialization')
        if self.mode == 'abi':
            raise ImportError('pyarrow ABI mismatch')
        raise ModuleNotFoundError("No module named 'numpy'", name='numpy')
finder = FailureFinder()
sys.modules.pop('pyarrow', None)
sys.meta_path.insert(0, finder)"#
                ),
                Some(&locals),
                None,
            )?;

            let Err(missing) = pyarrow_module(py) else {
                panic!("missing pyarrow should fail");
            };
            assert!(missing.is_instance_of::<PyModuleNotFoundError>(py));
            assert!(missing.value(py).to_string().contains("install gometry"));

            let finder = locals
                .get_item("finder")?
                .expect("finder is defined")
                .unbind();
            finder.bind(py).setattr("mode", "broken")?;
            let Err(broken) = pyarrow_module(py) else {
                panic!("broken pyarrow should fail");
            };
            assert!(broken.is_instance_of::<PyRuntimeError>(py));
            assert!(
                broken
                    .value(py)
                    .to_string()
                    .contains("broken pyarrow initialization")
            );

            finder.bind(py).setattr("mode", "abi")?;
            let Err(abi) = pyarrow_module(py) else {
                panic!("ABI failure should fail");
            };
            assert!(abi.is_instance_of::<PyImportError>(py));
            assert!(abi.value(py).to_string().contains("pyarrow ABI mismatch"));

            finder.bind(py).setattr("mode", "nested")?;
            let Err(nested) = pyarrow_module(py) else {
                panic!("nested dependency failure should fail");
            };
            assert!(nested.is_instance_of::<PyModuleNotFoundError>(py));
            assert!(
                nested
                    .value(py)
                    .to_string()
                    .contains("No module named 'numpy'")
            );

            py.run(
                c_str!("sys.meta_path.remove(finder)\nsys.modules.pop('pyarrow', None)"),
                Some(&locals),
                None,
            )?;
            Ok(())
        })
        .expect("Python import-failure probe should complete");
    }
}
