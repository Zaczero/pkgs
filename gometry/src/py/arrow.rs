//! Arrow interchange: attached protocol/metadata handling and the native
//! owned batch decoder entry point.

use std::sync::Arc;

use pyo3::exceptions::{PyModuleNotFoundError, PyOverflowError, PyRuntimeError, PyTypeError};
use pyo3::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyAny, PyDict, PyModule, PyTuple};

use crate::array::{ArrayRows, ComputedCaches, StorageLayout};
use crate::crs::frame::epochs_equal;
use crate::geometry::space::{GeometryModel, RegionInput, Space, WireConvention};
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage};
use crate::geometry::{CoordSeqBuilder, CoordinateAxes, CsrOffsetBuilder, storage};
use crate::py::arrow_c::{
    NativeArrowBatch, NativeArrowClassification, NativeArrowImportError, NativeDecodedBatch,
    NativeDecodedStorage,
};
use crate::py::functions::{WireReader, import_context};
use crate::py::geoarrow::GeometryEncoding;
use crate::py::space::{PySpace, parse_interior};
use crate::py::support::loaded_modules;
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
        let interior = parse_interior(interior)?;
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
    Ok(loaded_modules(py)?
        .get_item(pyo3::intern!(py, "pyarrow"))?
        .filter(|module| !module.is_none())
        .map(Bound::cast_into)
        .transpose()?)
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

/// WKB carries row-local identifiers and source rings. Native GeoArrow
/// columns declare their frame up front and retain packed region storage.
enum ArrowAdmission {
    Wkb(WireReader),
    Native { space: Space, smaller: bool },
}

/// Accumulate producer-independent Arrow payloads and row metadata. Raw Arrow
/// shells and buffers are never stored here. Homogeneous primitive batches
/// remain packed until the final canonical array is published; unsupported or
/// structurally non-packable batches use the explicit mixed lane.
pub(crate) struct NativeArrowAccumulator {
    classification: Arc<NativeArrowClassification>,
    admission: ArrowAdmission,
    storage: Vec<NativeDecodedStorage>,
    missing: Vec<usize>,
    length: usize,
}

impl NativeArrowAccumulator {
    pub(crate) fn new<C: Into<Arc<NativeArrowClassification>>>(
        classification: C,
        context: ArrowSourceContext,
        namespace: Option<InputNamespace>,
    ) -> PyResult<Self> {
        let classification = classification.into();
        let storage = classification.crs.as_deref().map(crs_arc);
        let explicit = context.crs();
        wire_crs::guard_embedded_crs_conflict(
            classification.crs.as_deref(),
            explicit.as_deref(),
            "GeoArrow CRS",
        )?;
        let epoch = reconcile_arrow_epoch(classification.epoch, context.epoch())?;
        let (model, interior) = match &context {
            ArrowSourceContext::Hints {
                model, interior, ..
            } => (model.unwrap_or(classification.model), *interior),
            ArrowSourceContext::Complete { space, interior } => (space.model(), *interior),
        };
        if classification.model_declared && model != classification.model {
            return Err(crate::error::Error::from(
                crate::geometry::GeometryErrorKind::ModelMismatch {
                    operation: "Arrow import".into(),
                    left: model.name(),
                    right: classification.model.name(),
                },
            )
            .into());
        }
        if interior.is_some() && model == GeometryModel::Planar {
            return Err(errors::GeometryError::new_err(
                "interior='left' and 'smaller' require Chart or Spherical Space",
            ));
        }
        let complete = match context {
            ArrowSourceContext::Complete { space, .. } => {
                let source =
                    crate::Frame::new(explicit.clone().or_else(|| storage.clone()), epoch)?;
                Some(Space::for_import(source, Some(&space), "Arrow import")?)
            },
            ArrowSourceContext::Hints { .. } => None,
        };
        let admission = if classification.encoding == GeometryEncoding::Wkb {
            let srids = match &complete {
                Some(space) => SridFrameAdmission::with_complete_space(space, storage, namespace),
                None => SridFrameAdmission::new(explicit, storage, namespace),
            };
            ArrowAdmission::Wkb(WireReader::from_frame(
                srids,
                complete,
                model,
                epoch,
                interior,
                "Arrow import",
                "EWKB SRID",
            )?)
        } else {
            let space = match complete {
                Some(space) => space,
                None => Space::new(crate::Frame::new(explicit.or(storage), epoch)?, model)?,
            };
            ArrowAdmission::Native {
                space,
                smaller: interior == Some(WireConvention::Smaller),
            }
        };
        Ok(Self {
            classification,
            admission,
            storage: Vec::new(),
            missing: Vec::new(),
            length: 0,
        })
    }

    /// Optional per-batch declarations may confirm but never supply a new
    /// stream frame. Use them to check the physical array of this batch only.
    fn check_field(&self, field: &Bound<'_, PyAny>) -> PyResult<NativeArrowClassification> {
        let incoming = batch_declaration(&self.classification, field)?;
        let (model, selected) = match &self.admission {
            ArrowAdmission::Wkb(reader) => (reader.model(), reader.resolved_space()),
            ArrowAdmission::Native { space, .. } => (space.model(), Some(space)),
        };
        if incoming.model_declared && incoming.model != model {
            return Err(geoarrow_parse_error(
                "record batch changed the geometry edge model",
            ));
        }
        let Some(space) = selected else {
            if incoming.crs.is_some() || incoming.epoch.is_some() {
                return Err(geoarrow_parse_error(
                    "record batch introduced a late reference frame",
                ));
            }
            return Ok(incoming);
        };
        let source = crate::Frame::new(
            incoming
                .crs
                .as_deref()
                .map(crs_arc)
                .or_else(|| space.crs_owned()),
            incoming.epoch,
        )?;
        Space::for_import(source, Some(space), "Arrow batch")?;
        Ok(incoming)
    }

    pub(crate) fn push(&mut self, py: Python<'_>, batch: NativeArrowBatch) -> PyResult<()> {
        py.detach(|| {
            let decoded = batch.decode(|local, bytes| -> PyResult<_> {
                let row = self
                    .length
                    .checked_add(local)
                    .ok_or_else(|| PyOverflowError::new_err("Arrow row count overflows"))?;
                let ArrowAdmission::Wkb(reader) = &mut self.admission else {
                    return Err(geoarrow_parse_error(
                        "unexpected WKB in native Arrow column",
                    ));
                };
                reader
                    .decode_wkb(bytes, row)
                    .map_err(|error| crate::note_array_row(error, row))
            })?;
            self.push_decoded(decoded).map_err(PyErr::from)
        })
    }

    fn push_column(
        &mut self,
        py: Python<'_>,
        selected: &Bound<'_, PyAny>,
        field: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let incoming = field.map(|field| self.check_field(field)).transpose()?;
        let mut push = |chunk: &Bound<'_, PyAny>| {
            let classification = incoming.as_ref().unwrap_or(&self.classification);
            let batch = classified_arrow_batch(py, chunk, classification)?;
            self.push(py, batch)
        };
        let chunks = if selected.cast_exact::<PyTuple>().is_ok() {
            Some(selected.clone())
        } else {
            selected.getattr_opt(pyo3::intern!(py, "chunks"))?
        };
        if let Some(chunks) = chunks {
            for (index, chunk) in chunks.try_iter()?.enumerate() {
                crate::check_python_signals(py, index)?;
                push(&chunk?)?;
            }
        } else {
            push(selected)?;
        }
        Ok(())
    }

    fn push_decoded(&mut self, decoded: NativeDecodedBatch) -> Result<(), NativeArrowImportError> {
        let payload_len = decoded.storage.len();
        if payload_len.checked_add(decoded.missing.len()) != Some(decoded.length) {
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
        self.missing.reserve(missing.len());
        // `new_length` checked the row-base addition, and every local row was
        // checked above, so wrapping addition here is exact.
        for local in missing {
            self.missing.push(row_base.wrapping_add(local));
        }
        self.storage.push(storage);
        self.length = new_length;
        Ok(())
    }

    /// Hand off completed row storage but keep the field's admission for the
    /// next snapshot. An eager table drains once; a reader drains per batch.
    fn publish(&mut self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        let (space, native, smaller) = match &mut self.admission {
            ArrowAdmission::Wkb(reader) => (reader.commit()?, false, false),
            ArrowAdmission::Native { space, smaller } => (space.clone(), true, *smaller),
        };
        let storage = std::mem::take(&mut self.storage);
        let missing = std::mem::take(&mut self.missing);
        let length = std::mem::take(&mut self.length);
        py.detach(move || -> PyResult<_> {
            let mut rows = ArrayRows::admit(
                Arc::new(combine_native_storage(storage)?),
                storage::ValidityMask::from_sparse(length, &missing),
                StorageLayout::PresentOnly,
            )?;
            if native && !smaller && space.model() != GeometryModel::Planar {
                rows = rows.with_directed_regions();
            }
            let output = PyGeometryArray::from_admitted_rows(rows, space, ComputedCaches::fresh());
            if smaller {
                return Ok(output.with_smaller_regions(output.frame.clone(), RegionInput::Wire)?);
            }
            Ok(output)
        })
    }

    pub(crate) fn finish(mut self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        self.publish(py)
    }
}

/// Convert native Arrow-import failures at the Python boundary.
impl From<NativeArrowImportError> for PyErr {
    fn from(error: NativeArrowImportError) -> Self {
        match error {
            NativeArrowImportError::GeoArrow(message) => geoarrow_parse_error(message),
            NativeArrowImportError::Core(error) => error.into(),
            NativeArrowImportError::Type(message) => PyTypeError::new_err(message),
            NativeArrowImportError::Overflow(message) => PyOverflowError::new_err(message),
        }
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

fn batch_declaration(
    expected: &NativeArrowClassification,
    field: &Bound<'_, PyAny>,
) -> PyResult<NativeArrowClassification> {
    let incoming = metadata::arrow_classification_for_value(field, Some(field))?;
    if incoming.encoding != expected.encoding
        || incoming.wkb_offset_width != expected.wkb_offset_width
    {
        return Err(geoarrow_parse_error(
            "record batch geometry encoding conflicts with the reader schema",
        ));
    }
    Ok(incoming)
}

#[pymethods]
impl ArrowGeometryDecoder {
    /// A PyArrow reader may leave part of the declaration to the first batch.
    /// Reconcile both sources before applying any caller hints or reading rows.
    fn reconcile(&self, field: &Bound<'_, PyAny>) -> PyResult<Self> {
        let mut incoming = batch_declaration(&self.0, field)?;
        wire_crs::guard_embedded_crs_conflict(
            incoming.crs.as_deref(),
            self.0.crs.as_deref(),
            "Arrow batch CRS",
        )?;
        if self.0.crs.is_some() {
            incoming.crs.clone_from(&self.0.crs);
        }
        incoming.epoch = reconcile_arrow_epoch(incoming.epoch, self.0.epoch)?;
        if self.0.model_declared {
            if incoming.model_declared && self.0.model != incoming.model {
                return Err(geoarrow_parse_error(
                    "record batch edge model conflicts with the reader schema",
                ));
            }
            incoming.model = self.0.model;
            incoming.model_declared = true;
        }
        Ok(Self::new(incoming))
    }

    #[pyo3(signature = (*, crs = None, srids = None, epoch = None, model = None, space = None, interior = None))]
    fn stream(
        &self,
        crs: Option<&Bound<'_, PyAny>>,
        srids: Option<&Bound<'_, PyAny>>,
        epoch: Option<&Bound<'_, PyAny>>,
        model: Option<&str>,
        space: Option<&PySpace>,
        interior: Option<&str>,
    ) -> PyResult<ArrowGeometryStream> {
        let namespace = wire_crs::parse_srid_namespace(srids)?;
        let context = ArrowSourceContext::from_python(crs, epoch, model, space, interior)?;
        Ok(ArrowGeometryStream(Some(NativeArrowAccumulator::new(
            Arc::clone(&self.0),
            context,
            namespace,
        )?)))
    }
}

/// One field of one reader. A failed operation closes this field; it cannot
/// publish an incomplete prefix or reuse a partially admitted identifier.
#[pyclass(name = "_ArrowGeometryStream", module = "gometry._lib", immutable_type)]
struct ArrowGeometryStream(Option<NativeArrowAccumulator>);

impl ArrowGeometryStream {
    fn apply<T>(
        &mut self,
        operation: impl FnOnce(&mut NativeArrowAccumulator) -> PyResult<T>,
    ) -> PyResult<T> {
        let mut field = self
            .0
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Arrow geometry stream is closed"))?;
        let result = operation(&mut field)?;
        self.0 = Some(field);
        Ok(result)
    }
}

#[pymethods]
impl ArrowGeometryStream {
    #[pyo3(signature = (data, field=None))]
    fn push(
        &mut self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        field: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        self.apply(|column| column.push_column(py, data, field))
    }

    fn finish(&mut self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        self.apply(|column| column.publish(py))
    }

    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires this name for cyclic-GC traversal"
    )]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(column) = &self.0
            && let ArrowAdmission::Wkb(reader) = &column.admission
            && let Some(namespace) = reader.namespace_owner()
        {
            visit.call(namespace)?;
        }
        Ok(())
    }

    fn __clear__(slf: &Bound<'_, Self>) {
        let column = slf.borrow_mut().0.take();
        drop(column);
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
    let mut accumulator = NativeArrowAccumulator::new(classification, context, namespace)?;

    accumulator.push_column(py, selected, None)?;
    accumulator.finish(py)
}

pub(crate) fn geometries_from_pyarrow(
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

pub(crate) fn to_geoparquet(
    values: &Bound<'_, PyAny>,
    path: &Bound<'_, PyAny>,
    attributes: Option<&Bound<'_, PyAny>>,
    geometry: Option<&str>,
    encoding: &str,
    kwargs: Option<&Bound<'_, PyDict>>,
) -> PyResult<()> {
    let py = values.py();
    let forwarded = match kwargs {
        Some(existing) => existing.copy()?,
        None => PyDict::new(py),
    };
    forwarded.set_item("attributes", attributes)?;
    forwarded.set_item("geometry", geometry)?;
    forwarded.set_item("encoding", encoding)?;
    py.import("gometry._geoparquet")?
        .getattr(pyo3::intern!(py, "to_geoparquet"))?
        .call((values, path), Some(&forwarded))?;
    Ok(())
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
/// A plain binary WKB column uses the same coordinates and model as
/// ``from_wkb``. GeoArrow declarations, including planar edges by default,
/// must agree with the requested interpretation.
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
    let mut accumulator = NativeArrowAccumulator::new(classification, context, namespace)?;
    accumulator.push(py, first_batch)?;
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
        accumulator.push(py, batch)?;
    }
    Ok(accumulator
        .finish(py)?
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
    m.add_class::<ArrowGeometryStream>()?;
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
            super::ArrowSourceContext::Hints {
                crs: None,
                epoch: None,
                model: None,
                interior: None,
            },
            None,
        )
        .expect("valid point metadata");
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
