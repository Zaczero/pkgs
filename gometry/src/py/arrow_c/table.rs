//! Snapshot Arrow C arrays and streams into shared native columns.

use std::sync::{Arc, Mutex};

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_buffer::NullBuffer;
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::DataType;
use pyo3::exceptions::{PyIndexError, PyRuntimeError, PyTypeError};
use pyo3::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::sync::MutexExt as _;
use pyo3::types::{PyString, PyTuple};

use super::admitted::{
    AdmittedArrowSchema, AdmittedDictionary, ArrowReleaseGuard, MovedArrowShell,
};
use super::column::{
    OwnedArrowColumn, validate_feature_schema, validate_id_type, validate_id_values,
};
use super::dictionary::Dictionaries;
use super::import::{empty_schema, stream_callback_error};
use super::schema::OwnedArrowSchema;
use super::values::{arrow_error, export_schema, snapshot_arrow_array_data_from_callable};
use super::{ArrowArray, ArrowArrayStream, ArrowSchema, NativeArrowClassification, empty_array};
use crate::py::arrow::{ArrowSourceContext, NativeArrowAccumulator};
use crate::py::errors::GeometryError;
use crate::py::space::PySpace;
use crate::py::wire_crs::parse_srid_namespace;

const _: () = {
    assert!(size_of::<ArrowArrayStream>() == size_of::<FFI_ArrowArrayStream>());
    assert!(align_of::<ArrowArrayStream>() == align_of::<FFI_ArrowArrayStream>());
};

pub(crate) struct ArrowStream {
    stream: FFI_ArrowArrayStream,
    schema: Arc<AdmittedArrowSchema>,
    data_type: DataType,
}

impl ArrowStream {
    fn open(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let export_stream = value.getattr(pyo3::intern!(py, "__arrow_c_stream__"))?;
        Self::open_from_callable(py, &export_stream)
    }

    pub(crate) fn open_from_callable(
        py: Python<'_>,
        export_stream: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        let capsule = export_stream.call1((py.None(),))?;
        let mut moved = super::admitted::take_arrow_capsule::<ArrowArrayStream>(&capsule)?;
        // SAFETY: Arrow's FFI type has the same C layout and takes the live
        // shell out of `moved`, leaving `moved`'s release slot NULL on drop.
        let mut stream = unsafe { FFI_ArrowArrayStream::from_raw(moved.as_mut_ptr().cast()) };
        let raw = std::ptr::from_mut(&mut stream).cast::<ArrowArrayStream>();
        // SAFETY: `stream` remains live while its schema callback executes.
        unsafe {
            let get_schema = (*raw)
                .get_schema
                .ok_or_else(|| PyTypeError::new_err("Arrow stream has no schema callback"))?;
            if (*raw).get_next.is_none() {
                return Err(PyTypeError::new_err("Arrow stream has no next callback"));
            }
            let mut output = empty_schema();
            let status = get_schema(raw, &raw mut output);
            let guard = ArrowReleaseGuard::from_raw(&raw mut output)?;
            if status != 0 {
                return Err(stream_callback_error(
                    py,
                    raw,
                    status,
                    "Arrow stream failed to export its schema",
                ));
            }
            let shell = MovedArrowShell::take(guard.as_ptr())?;
            let (schema, data_type) = capture_schema(&shell)?;
            drop(shell);
            drop(guard);
            Ok(Self {
                stream,
                schema,
                data_type,
            })
        }
    }

    pub(crate) fn schema(&self) -> &AdmittedArrowSchema {
        &self.schema
    }

    pub(crate) const fn data_type(&self) -> &DataType {
        &self.data_type
    }

    pub(crate) fn next(&mut self, py: Python<'_>) -> PyResult<Option<ArrayData>> {
        self.with_next_batch(py, |stream, shell| {
            // SAFETY: this stream's schema describes the live, quiescent array;
            // the moved shell owns its release through the complete snapshot.
            Ok(unsafe {
                super::snapshot_admission::snapshot_array(shell.as_ptr(), &stream.data_type)
            }?)
        })
    }

    /// Snapshot one callback output with its own stream's schema. The shell
    /// stays local so neither its ownership nor a borrow can reach decode or
    /// a subsequent producer call. A live zero-length batch is not EOF.
    pub(super) fn with_next_batch<T>(
        &mut self,
        py: Python<'_>,
        capture: impl FnOnce(&Self, &MovedArrowShell<ArrowArray>) -> PyResult<T>,
    ) -> PyResult<Option<T>> {
        let raw = std::ptr::from_mut(&mut self.stream).cast::<ArrowArrayStream>();
        // SAFETY: the stream is live and this exclusive borrow serializes calls.
        let shell = unsafe {
            let get_next = (*raw)
                .get_next
                .expect("stream callback admitted at construction");
            let mut output = empty_array();
            let status = get_next(raw, &raw mut output);
            let guard = ArrowReleaseGuard::from_raw(&raw mut output)?;
            if status != 0 {
                return Err(stream_callback_error(
                    py,
                    raw,
                    status,
                    "Arrow stream failed to export its next batch",
                ));
            }
            if output.release.is_none() {
                return Ok(None);
            }
            // The producer initialized this output; transfer its release slot
            // to the moved owner, leaving the stack guard inert.
            MovedArrowShell::take(guard.as_ptr())?
        };
        capture(self, &shell).map(Some)
    }
}

/// A stream of record batches. Bare geometry columns are decoded directly
/// by the native accumulator and never enter this iterator.
#[pyclass(name = "_ArrowStreamReader", module = "gometry._lib", immutable_type)]
struct OwnedArrowStreamReader {
    stream: Mutex<StreamState>,
    source: Option<Py<PyAny>>,
}

enum StreamState {
    Ready(ArrowStream),
    Busy,
    Closed,
}

impl OwnedArrowStreamReader {
    fn from_table_stream(stream: ArrowStream, source: &Bound<'_, PyAny>) -> Self {
        Self {
            stream: Mutex::new(StreamState::Ready(stream)),
            source: Some(source.clone().unbind()),
        }
    }
}

#[pymethods]
impl OwnedArrowStreamReader {
    #[getter]
    fn schema(&self, py: Python<'_>) -> PyResult<OwnedArrowSchema> {
        let guard = self
            .stream
            .lock_py_attached(py)
            .map_err(|_| PyRuntimeError::new_err("Arrow stream lock is poisoned"))?;
        let StreamState::Ready(stream) = &*guard else {
            return Err(PyRuntimeError::new_err("Arrow stream is not ready"));
        };
        let schema = Arc::clone(&stream.schema);
        drop(guard);
        Ok(OwnedArrowSchema { schema })
    }

    const fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<OwnedArrowTable>>> {
        let mut guard = self
            .stream
            .lock_py_attached(py)
            .map_err(|_| PyRuntimeError::new_err("Arrow stream lock is poisoned"))?;
        let mut stream = match std::mem::replace(&mut *guard, StreamState::Busy) {
            StreamState::Ready(stream) => stream,
            StreamState::Busy => {
                *guard = StreamState::Busy;
                return Err(PyRuntimeError::new_err(
                    "Arrow stream is already being consumed",
                ));
            },
            StreamState::Closed => {
                *guard = StreamState::Closed;
                return Ok(None);
            },
        };
        drop(guard);
        let result = stream.next(py).and_then(|data| match data {
            Some(data) => owned_table(py, Arc::clone(&stream.schema), data).map(Some),
            None => Ok(None),
        });
        let mut guard = self
            .stream
            .lock_py_attached(py)
            .map_err(|_| PyRuntimeError::new_err("Arrow stream lock is poisoned"))?;
        match result {
            Ok(Some(result)) => {
                *guard = StreamState::Ready(stream);
                Ok(Some(result))
            },
            other => {
                *guard = StreamState::Closed;
                drop(guard);
                drop(stream);
                other
            },
        }
    }

    fn close(slf: &Bound<'_, Self>) -> PyResult<()> {
        let (source, stream) = {
            let mut borrowed = slf.try_borrow_mut()?;
            let stream = borrowed
                .stream
                .get_mut()
                .map_err(|_| PyRuntimeError::new_err("Arrow stream lock is poisoned"))?;
            let stream = std::mem::replace(stream, StreamState::Closed);
            (borrowed.source.take(), stream)
        };
        drop(stream);
        drop(source);
        Ok(())
    }

    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires this name for cyclic-GC traversal"
    )]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.source)
    }

    fn __clear__(slf: &Bound<'_, Self>) {
        let (source, stream) = {
            let mut borrowed = slf.borrow_mut();
            let stream = borrowed
                .stream
                .get_mut()
                .unwrap_or_else(|error| error.into_inner());
            let stream = std::mem::replace(stream, StreamState::Closed);
            (borrowed.source.take(), stream)
        };
        drop(stream);
        drop(source);
    }
}

#[pyclass(name = "_ArrowTable", module = "gometry._lib", frozen, immutable_type)]
struct OwnedArrowTable {
    schema: Arc<AdmittedArrowSchema>,
    columns: Vec<OwnedArrowColumn>,
    len: usize,
}

#[pymethods]
impl OwnedArrowTable {
    const fn __len__(&self) -> usize {
        self.len
    }

    #[getter]
    fn schema(&self, py: Python<'_>) -> PyResult<Py<OwnedArrowSchema>> {
        Py::new(py, OwnedArrowSchema {
            schema: Arc::clone(&self.schema),
        })
    }

    fn column(&self, py: Python<'_>, index: usize) -> PyResult<Py<OwnedArrowColumn>> {
        let column = self
            .columns
            .get(index)
            .ok_or_else(|| PyIndexError::new_err("Arrow column index out of range"))?;
        Py::new(py, column.clone())
    }
}

fn capture_schema(
    shell: &MovedArrowShell<ArrowSchema>,
) -> PyResult<(Arc<AdmittedArrowSchema>, DataType)> {
    // SAFETY: the moved shell keeps the complete producer schema live.
    let schema = unsafe { AdmittedArrowSchema::capture_values(shell) }?;
    let data_type =
        DataType::try_from(&export_schema(&schema, false)?).map_err(|error| arrow_error(&error))?;
    Ok((Arc::new(schema), data_type))
}

fn table_child(child: ArrayData, parent: Option<&NullBuffer>) -> PyResult<ArrayData> {
    let Some(nulls) = parent.filter(|nulls| nulls.null_count() != 0) else {
        return Ok(child);
    };
    let mut output = MutableArrayData::try_new(vec![&child], true, child.len())
        .map_err(|error| arrow_error(&error))?;
    let mut cursor = 0_usize;
    for (start, end) in nulls.valid_slices() {
        if start > cursor {
            output
                .try_extend_nulls(start.wrapping_sub(cursor))
                .map_err(|error| arrow_error(&error))?;
        }
        output
            .try_extend(0, start, end)
            .map_err(|error| arrow_error(&error))?;
        cursor = end;
    }
    if cursor < child.len() {
        output
            .try_extend_nulls(child.len().wrapping_sub(cursor))
            .map_err(|error| arrow_error(&error))?;
    }
    output
        .into_builder()
        .build()
        .map_err(|error| arrow_error(&error))
}

// GeoArrow points can also have struct storage, but are one geometry column.
fn is_table(schema: &AdmittedArrowSchema) -> PyResult<bool> {
    let table = schema.format() == "+s" && schema.extension_name()?.is_none();
    if table && schema.children.is_empty() {
        return Err(PyTypeError::new_err(
            "Arrow table has no geometry-like column",
        ));
    }
    Ok(table)
}

/// Split one owned snapshot into columns without revisiting producer memory.
fn owned_table(
    py: Python<'_>,
    schema: Arc<AdmittedArrowSchema>,
    data: ArrayData,
) -> PyResult<Py<OwnedArrowTable>> {
    // snapshot_array has already selected and rebased the complete struct
    // tree. Consume it once, not one full parent slice per column.
    let (_, len, nulls, offset, _, children) = data.into_parts();
    debug_assert_eq!(offset, 0);
    debug_assert_eq!(schema.children.len(), children.len());
    let mut columns = Vec::with_capacity(children.len());
    for (field, child) in schema.children.iter().zip(children) {
        debug_assert_eq!(child.len(), len);
        columns.push(OwnedArrowColumn::from_chunks(
            Arc::new(field.clone()),
            vec![table_child(child, nulls.as_ref())?],
        )?);
    }
    Py::new(py, OwnedArrowTable {
        schema,
        columns,
        len,
    })
}

#[pyfunction(name = "_snapshot_arrow_c")]
#[pyo3(signature = (value, *, table_only = false, crs = None, srids = None, epoch = None, model = None, space = None, interior = None))]
fn snapshot_arrow_c(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    table_only: bool,
    crs: Option<&Bound<'_, PyAny>>,
    srids: Option<&Bound<'_, PyAny>>,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
    interior: Option<&str>,
) -> PyResult<Py<PyAny>> {
    if let Some(export_array) = value.getattr_opt(pyo3::intern!(py, "__arrow_c_array__"))? {
        let capsules = export_array.call1((py.None(),))?;
        let capsules = capsules.cast::<PyTuple>()?;
        if capsules.len() != 2 {
            return Err(PyTypeError::new_err(
                "__arrow_c_array__ must return (schema_capsule, array_capsule)",
            ));
        }
        let schema_capsule = capsules.get_item(0)?;
        let array_capsule = capsules.get_item(1)?;
        let schema_shell = super::admitted::take_arrow_capsule::<ArrowSchema>(&schema_capsule)?;
        let (schema, data_type) = capture_schema(&schema_shell)?;
        drop(schema_shell);
        let table = is_table(&schema)?;
        let array_shell = super::admitted::take_arrow_capsule::<ArrowArray>(&array_capsule)?;
        // SAFETY: the moved shell keeps producer buffers live through snapshot.
        let data =
            unsafe { super::snapshot_admission::snapshot_array(array_shell.as_ptr(), &data_type) }?;
        drop(array_shell);
        if table {
            return Ok(owned_table(py, schema, data)?.into_any());
        }
        return Ok(Py::new(py, OwnedArrowColumn::from_chunks(schema, vec![data])?)?.into_any());
    }
    let Some(export_stream) = value.getattr_opt(pyo3::intern!(py, "__arrow_c_stream__"))? else {
        return Ok(py.None());
    };
    let mut stream = ArrowStream::open_from_callable(py, &export_stream)?;
    if !is_table(&stream.schema)? {
        if table_only {
            return Err(PyTypeError::new_err(
                "geometry and id_column require an Arrow feature table",
            ));
        }
        let classified = super::admitted::classify_admitted_geometry_schema(&stream.schema)?;
        let (classification, _) = NativeArrowClassification::from_schema(classified);
        let layout = classification.layout();
        let namespace = parse_srid_namespace(srids)?;
        let context = ArrowSourceContext::from_python(crs, epoch, model, space, interior)?;
        let mut accumulator = NativeArrowAccumulator::new(classification, context, namespace)?;
        for index in 0_usize.. {
            crate::check_python_signals(py, index)?;
            let Some(batch) = stream.next_geometry(py, layout)? else {
                break;
            };
            accumulator.push(py, batch)?;
        }
        return Ok(accumulator
            .finish(py)?
            .into_pyobject(py)?
            .into_any()
            .unbind());
    }
    // Table consumers must finish processing each batch before the producer
    // is asked for another. Keep the already-open stream and its source alive.
    Ok(Py::new(py, OwnedArrowStreamReader::from_table_stream(stream, value))?.into_any())
}

/// Accumulate one non-geometry field. Dictionary storage lives for exactly
/// one published column, not for the lifetime of a streaming reader.
#[pyclass(name = "_ArrowColumnBuilder", module = "gometry._lib", immutable_type)]
pub(super) struct ArrowColumnBuilder {
    schema: Arc<AdmittedArrowSchema>,
    data_type: DataType,
    path: String,
    ids: bool,
    chunks: Vec<ArrayData>,
    dictionaries: Dictionaries,
}

fn field_schema(field: &Bound<'_, PyAny>) -> PyResult<(Arc<AdmittedArrowSchema>, DataType)> {
    let capsule = field.call_method0(pyo3::intern!(field.py(), "__arrow_c_schema__"))?;
    let shell = super::admitted::take_arrow_capsule::<ArrowSchema>(&capsule)?;
    capture_schema(&shell)
}

impl ArrowColumnBuilder {
    pub(super) fn from_schema(
        schema: Arc<AdmittedArrowSchema>,
        data_type: DataType,
        name: Option<String>,
    ) -> PyResult<Self> {
        // An ID column has no property name. Check its declaration even
        // when there are no batches; check referenced values as they arrive.
        let ids = name.is_none();
        let path = name.map_or_else(|| "ids".to_owned(), |name| format!("columns.{name}"));
        validate_feature_schema(&schema, &path)?;
        if ids {
            validate_id_type(&data_type)?;
        }
        Ok(Self {
            schema,
            data_type,
            path,
            ids,
            chunks: Vec::new(),
            dictionaries: Dictionaries::default(),
        })
    }

    fn check(&self, schema: &AdmittedArrowSchema, ty: &DataType) -> PyResult<()> {
        // Equal Arrow storage does not imply equal extension declarations,
        // especially inside dictionary values. Inspect every incoming schema.
        validate_feature_schema(schema, &self.path)?;
        if ty != &self.data_type {
            return Err(GeometryError::new_err("Arrow chunk types do not match"));
        }
        Ok(())
    }

    fn append(&mut self, data: ArrayData) -> PyResult<()> {
        if self.ids {
            validate_id_values(&self.data_type, (0..data.len()).map(|row| (&data, row)))?;
        }
        // Keep a single empty batch's declared categories, but don't collect
        // empty batches indefinitely or mix their labels with actual rows.
        if data.is_empty() && !self.chunks.is_empty() {
            return Ok(());
        }
        // A single chunk has nothing to share. Start interning only when
        // the second chunk arrives, before accepting another producer call.
        if self.chunks.len() == 1 {
            let first = self.chunks.pop().expect("one Arrow chunk");
            if !first.is_empty() {
                self.push_shared(first)?;
            }
        }
        if self.chunks.is_empty() {
            self.chunks.push(data);
            Ok(())
        } else {
            self.push_shared(data)
        }
    }

    fn push_shared(&mut self, data: ArrayData) -> PyResult<()> {
        self.chunks.push(
            self.dictionaries
                .share(data)
                .map_err(|error| arrow_error(&error))?,
        );
        Ok(())
    }

    // Arrow C cannot carry embedded NULs in child names. Inspect the original
    // PyArrow declaration while available, skipping flat types (even encoded).
    fn check_pyarrow(&self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let mut schema = self.schema.as_ref();
        while let AdmittedDictionary::Captured(dictionary) = &schema.dictionary {
            schema = dictionary;
        }
        if !schema.children.is_empty() {
            value
                .py()
                .import("gometry._feature_values")?
                .call_method1("check_arrow_type", (value, &self.path))?;
        }
        Ok(())
    }

    fn array(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.check_pyarrow(value)?;
        let py = value.py();
        let export = value.getattr(pyo3::intern!(py, "__arrow_c_array__"))?;
        let (schema, data) = snapshot_arrow_array_data_from_callable(py, &export)?;
        self.check(&schema, data.data_type())?;
        self.append(data)
    }
}

#[pymethods]
impl ArrowColumnBuilder {
    #[new]
    fn new(field: &Bound<'_, PyAny>, name: Option<String>) -> PyResult<Self> {
        let (schema, data_type) = field_schema(field)?;
        let builder = Self::from_schema(schema, data_type, name)?;
        builder.check_pyarrow(field)?;
        Ok(builder)
    }

    #[pyo3(signature = (value, field = None))]
    fn push(&mut self, value: &Bound<'_, PyAny>, field: Option<&Bound<'_, PyAny>>) -> PyResult<()> {
        let py = value.py();
        if let Some(field) = field {
            self.check_pyarrow(field)?;
            let (schema, ty) = field_schema(field)?;
            self.check(&schema, &ty)?;
        }
        if let Ok(owned) = value.cast::<OwnedArrowColumn>() {
            let (schema, chunks) = owned.get().batch()?;
            for chunk in chunks {
                self.check(schema, chunk.data_type())?;
                self.append(chunk.clone())?;
            }
        } else if let Some(iter) = value.getattr_opt(pyo3::intern!(py, "iterchunks"))? {
            // A table's field can differ from even a zero-chunk column's type.
            self.check_pyarrow(value)?;
            // A PyArrow ChunkedArray's single C stream schema can hide a
            // declaration in a later chunk. Read the actual constituent arrays.
            for (index, chunk) in iter.call0()?.try_iter()?.enumerate() {
                crate::check_python_signals(py, index)?;
                self.array(&chunk?)?;
            }
        } else {
            self.array(value)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> PyResult<OwnedArrowColumn> {
        self.dictionaries = Dictionaries::default();
        let mut chunks = std::mem::take(&mut self.chunks);
        if chunks.is_empty() {
            chunks.push(ArrayData::new_empty(&self.data_type));
        }
        OwnedArrowColumn::from_chunks(Arc::clone(&self.schema), chunks)
    }
}

/// A named column is one value per row, even when its storage is a struct.
#[pyfunction(name = "_snapshot_arrow_column")]
fn snapshot_arrow_column(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    rows: usize,
    name: Option<&Bound<'_, PyString>>,
) -> PyResult<Option<OwnedArrowColumn>> {
    if let Some(export) = value.getattr_opt(pyo3::intern!(py, "__arrow_c_array__"))? {
        let (schema, data) = snapshot_arrow_array_data_from_callable(py, &export)?;
        let mut column = ArrowColumnBuilder::from_schema(
            schema,
            data.data_type().clone(),
            name.map(|value| value.extract()).transpose()?,
        )?;
        column.check_pyarrow(value)?;
        column.append(data)?;
        return column.finish().map(Some);
    }
    let Some(export) = value.getattr_opt(pyo3::intern!(py, "__arrow_c_stream__"))? else {
        return Ok(None);
    };
    let mut stream = ArrowStream::open_from_callable(py, &export)?;
    let mut column = ArrowColumnBuilder::from_schema(
        Arc::clone(&stream.schema),
        stream.data_type.clone(),
        name.map(|value| value.extract()).transpose()?,
    )?;
    let mut remaining = rows;
    for index in 0_usize.. {
        crate::check_python_signals(py, index)?;
        let Some(chunk) = stream.next(py)? else { break };
        remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| {
            GeometryError::new_err(format!(
                "{} length exceeds geometries length {rows}",
                column.path
            ))
        })?;
        column.append(chunk)?;
    }
    column.finish().map(Some)
}

#[pyfunction(name = "_arrow_stream_reader")]
fn arrow_stream_reader(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
) -> PyResult<Py<OwnedArrowStreamReader>> {
    let stream = ArrowStream::open(py, value)?;
    if !is_table(&stream.schema)? {
        return Err(PyTypeError::new_err(
            "feature batches require an Arrow table stream",
        ));
    }
    Py::new(py, OwnedArrowStreamReader::from_table_stream(stream, value))
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_classes!(module; OwnedArrowTable, OwnedArrowStreamReader, ArrowColumnBuilder);
    pyo3_extra::add_functions!(module; snapshot_arrow_c, snapshot_arrow_column, arrow_stream_reader);
    Ok(())
}
