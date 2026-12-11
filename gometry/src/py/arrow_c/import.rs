use std::ptr;

use libc::ENOMEM;
use pyo3::exceptions::{PyOSError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyString, PyTuple};

use crate::check_python_signals;
use crate::py::arrow::{ArrowSourceContext, NativeArrowAccumulator, arrow_import_error};
use crate::py::arrow_c::{
    ArrowArrayStream, ArrowReleaseGuard, ArrowSchema, MovedArrowShell, NativeArrowClassification,
    admit_and_classify_raw_schema, admitted, empty_array, ffi, native_arrow_batch_from_capsules,
    native_arrow_batch_from_raw_array,
};
use crate::py::errors::ParseError;
use crate::py::wire_crs::InputNamespace;

pub(crate) fn geometries_from_arrow_c(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<Option<Py<PyAny>>> {
    // Pure C export has only its exported schema; do not inspect wrapper
    // objects or globals to invent field/type conflicts.
    if let Some(export_array) =
        value.getattr_opt(pyo3::intern!(py, "__arrow_c_array__"))?
    {
        let capsules = export_array.call1((py.None(),))?;
        let tuple = capsules.cast::<PyTuple>()?;
        if tuple.len() != 2 {
            return Err(PyTypeError::new_err(
                "__arrow_c_array__ must return (schema_capsule, array_capsule)",
            ));
        }
        let schema_capsule = tuple.get_item(0)?;
        let array_capsule = tuple.get_item(1)?;
        return geometries_from_native_capsules_classified(
            py,
            &schema_capsule,
            &array_capsule,
            context,
            namespace,
        )
        .map(Some);
    }
    if let Some(export_stream) =
        value.getattr_opt(pyo3::intern!(py, "__arrow_c_stream__"))?
    {
        let capsule = export_stream.call1((py.None(),))?;
        let stream = admitted::take_arrow_capsule::<ArrowArrayStream>(&capsule)?;
        return import_moved_stream(py, stream, context, namespace);
    }
    Ok(None)
}

pub(crate) fn geometries_from_native_capsules_classified(
    py: Python<'_>,
    schema_capsule: &Bound<'_, PyAny>,
    array_capsule: &Bound<'_, PyAny>,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<Py<PyAny>> {
    let (batch, classification) = native_arrow_batch_from_capsules(schema_capsule, array_capsule)?;
    let collect_namespace_srids = namespace.is_some();
    let mut accumulator = NativeArrowAccumulator::new(classification, namespace);
    py.detach(|| accumulator.push_decoded(batch.decode(collect_namespace_srids)?))
        .map_err(arrow_import_error)?;
    Ok(accumulator
        .finish(py, context)?
        .into_pyobject(py)?
        .into_any()
        .unbind())
}

#[cfg(test)]
pub(crate) fn capsule_pointer<T>(
    capsule: &Bound<'_, PyAny>,
    name: *const std::ffi::c_char,
) -> PyResult<*mut T> {
    if !capsule.is_instance_of::<pyo3::types::PyCapsule>() {
        return Err(PyTypeError::new_err("expected Arrow PyCapsule"));
    }
    // SAFETY: CPython validates the capsule name and returns the stored
    // pointer or sets an exception. We never dereference a null result.
    let ptr = unsafe { ffi::PyCapsule_GetPointer(capsule.as_ptr(), name).cast::<T>() };
    if ptr.is_null() {
        return Err(PyErr::fetch(capsule.py()));
    }
    Ok(ptr)
}

type OwnedMetadataPairs = Vec<(Box<[u8]>, Box<[u8]>)>;

#[derive(Clone, Copy, Debug)]
pub(super) struct NegativeMetadataLength;

impl From<NegativeMetadataLength> for PyErr {
    fn from(_: NegativeMetadataLength) -> Self {
        ParseError::new_err("Arrow C schema metadata has a negative length")
    }
}

/// Copy every Arrow schema metadata key/value pair into owned storage.
///
/// # Safety
///
/// `schema.metadata` is live and quiescent for the full copy; no producer
/// release may run concurrently. Only the owned pairs may escape.
pub(super) unsafe fn schema_metadata_pairs_owned(
    schema: &ArrowSchema,
) -> Result<OwnedMetadataPairs, NegativeMetadataLength> {
    if schema.metadata.is_null() {
        return Ok(Vec::new());
    }
    // SAFETY: Arrow C schema metadata is a contiguous native-endian key/value
    // blob owned by the producer while the schema release callback is live.
    unsafe {
        let mut cursor = schema.metadata.cast::<u8>();
        let pair_count = read_metadata_len(&mut cursor)?;
        let mut pairs = Vec::with_capacity(pair_count);
        for _ in 0..pair_count {
            let key_len = read_metadata_len(&mut cursor)?;
            let key = Box::from(std::slice::from_raw_parts(cursor, key_len));
            cursor = cursor.add(key_len);
            let value_len = read_metadata_len(&mut cursor)?;
            let value = Box::from(std::slice::from_raw_parts(cursor, value_len));
            cursor = cursor.add(value_len);
            pairs.push((key, value));
        }
        Ok(pairs)
    }
}

const unsafe fn read_metadata_i32(cursor: &mut *const u8) -> i32 {
    let mut bytes = [0_u8; 4];
    // SAFETY: the caller guarantees at least four readable bytes at `cursor`.
    unsafe {
        ptr::copy_nonoverlapping(*cursor, bytes.as_mut_ptr(), bytes.len());
        *cursor = cursor.add(bytes.len());
    }
    i32::from_ne_bytes(bytes)
}

unsafe fn read_metadata_len(cursor: &mut *const u8) -> Result<usize, NegativeMetadataLength> {
    // SAFETY: forwarded from `schema_metadata_value`.
    let len = unsafe { read_metadata_i32(cursor) };
    usize::try_from(len).map_err(|_| NegativeMetadataLength)
}

/// Stream import admits and decodes one batch before requesting the next.
/// Only canonical packed payloads (or explicit mixed rows) and row metadata
/// survive across callbacks.
///
/// # Safety
///
/// `stream` must be null or point to a writable, ABI-conforming
/// `ArrowArrayStream` that stays valid for the duration of the call; the
/// import takes ownership of its release callback.
#[cfg(test)]
pub(crate) unsafe fn import_stream(
    py: Python<'_>,
    stream: *mut ArrowArrayStream,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<Option<Py<PyAny>>> {
    if stream.is_null() {
        return Ok(None);
    }
    // Install a stack owner before consuming the stream shell so direct native
    // callers release the stream if ownership transfer returns an error.
    // SAFETY: the caller supplies a live, writable stream (checked non-null).
    let _stream_guard = unsafe { ArrowReleaseGuard::from_raw(stream) }?;
    // Consume the capsule-owned stream shell before inspecting callback
    // pointers. The original capsule remains only as an inert box whose
    // release slot is NULL, so reentrant or repeated imports cannot callback.
    // SAFETY: the same live stream; the guard above yields to the moved owner.
    let stream_owner = unsafe { MovedArrowShell::take(stream) }?;
    import_moved_stream(py, stream_owner, context, namespace)
}

fn import_moved_stream(
    py: Python<'_>,
    mut stream_owner: MovedArrowShell<ArrowArrayStream>,
    context: ArrowSourceContext,
    namespace: Option<InputNamespace>,
) -> PyResult<Option<Py<PyAny>>> {
    let stream = stream_owner.as_mut_ptr();
    // SAFETY: a valid stream provides function pointers while unreleased.
    unsafe {
        let Some(get_schema) = (*stream).get_schema else {
            return Ok(None);
        };
        let Some(get_next) = (*stream).get_next else {
            return Ok(None);
        };
        let mut stream_schema = empty_schema();
        let schema_status = get_schema(stream, &raw mut stream_schema);
        // Install this before inspecting status or attempting schema
        // admission so a returned callback/admission error releases a live
        // output shell exactly once.
        let schema_guard = ArrowReleaseGuard::from_raw(&raw mut stream_schema)?;
        if schema_status != 0 {
            return Err(stream_callback_error(
                py,
                stream,
                schema_status,
                "Arrow C stream failed to export its schema",
            ));
        }
        let (admitted_schema, classified) = admit_and_classify_raw_schema(schema_guard.as_ptr())?;
        let (classification, struct_child) = NativeArrowClassification::from_schema(classified);
        let collect_namespace_srids = namespace.is_some();
        let layout = classification.layout();
        let mut accumulator = NativeArrowAccumulator::new(classification, namespace);
        let mut batch_index: usize = 0;

        loop {
            check_python_signals(py, batch_index)?;
            let mut array = empty_array();
            let next_status = get_next(stream, &raw mut array);
            if next_status != 0 {
                // A producer may have populated an output before reporting
                // failure. Install the non-allocating guard before consulting
                // its diagnostic.
                let _array_guard = ArrowReleaseGuard::from_raw(&raw mut array)?;
                return Err(stream_callback_error(
                    py,
                    stream,
                    next_status,
                    "Arrow C stream failed to export its next array",
                ));
            }
            if array.release.is_none() {
                break;
            }
            // Move and release the producer shell before detaching.  The batch
            // owns independent copies of every selected span.
            let batch = native_arrow_batch_from_raw_array(
                &raw mut array,
                &admitted_schema,
                layout,
                struct_child,
            )?;
            py.detach(|| accumulator.push_decoded(batch.decode(collect_namespace_srids)?))
                .map_err(arrow_import_error)?;
            batch_index = batch_index.wrapping_add(1);
        }
        Ok(Some(
            accumulator
                .finish(py, context)?
                .into_pyobject(py)?
                .into_any()
                .unbind(),
        ))
    }
}

/// Map an Arrow C Stream callback status to Python while retaining the
/// producer's optional diagnostic.
pub(super) unsafe fn stream_callback_error(
    py: Python<'_>,
    stream: *mut ArrowArrayStream,
    status: i32,
    fallback: &str,
) -> PyErr {
    // SAFETY: `MovedArrowShell` keeps the producer stream live and
    // unmodified through this exception construction.
    let detail =
        unsafe { stream.as_mut() }.and_then(|stream| unsafe { stream_last_error_detail(stream) });
    if status == ENOMEM {
        return native_stream_memory_error(py, detail.unwrap_or(fallback));
    }
    let detail = detail.map_or_else(|| fallback.to_owned(), str::to_owned);
    PyErr::from_type(py.get_type::<PyOSError>(), (status, detail))
}

/// Retain the stream producer's ENOMEM diagnostic, or the Python error raised
/// while materializing its message.
fn native_stream_memory_error(py: Python<'_>, detail: &str) -> PyErr {
    let message = match PyString::from_bytes(py, detail.as_bytes()) {
        Ok(message) => message,
        Err(error) => return error,
    };
    // SAFETY: `message` is a live Python string and the public exception type
    // borrows it through the non-stealing setter until `PyErr::fetch` adopts
    // the pending exception.
    unsafe {
        ffi::PyErr_SetObject(ffi::PyExc_MemoryError, message.as_ptr());
    }
    debug_assert!(PyErr::occurred(py));
    PyErr::fetch(py)
}

/// Borrow the provider's last-error string for the duration of the stream
/// guard. The caller must keep the stream live and unmodified while using the
/// returned reference.
unsafe fn stream_last_error_detail(stream: &mut ArrowArrayStream) -> Option<&str> {
    // SAFETY: stream live; get_last_error optional. The exclusive borrow keeps
    // the provider stream unmodified while its returned NUL-terminated text is
    // consumed.
    unsafe {
        let get_last_error = stream.get_last_error?;
        let ptr = get_last_error(std::ptr::from_mut(stream));
        if ptr.is_null() {
            return None;
        }
        let bytes = std::ffi::CStr::from_ptr(ptr).to_bytes();
        if bytes.is_empty() {
            return None;
        }
        std::str::from_utf8(bytes).ok()
    }
}

pub(crate) fn empty_schema() -> ArrowSchema {
    ArrowSchema {
        format: ptr::null(),
        name: ptr::null(),
        metadata: ptr::null(),
        flags: 0,
        n_children: 0,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: None,
        private_data: ptr::null_mut(),
    }
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::PyMemoryError;
    use pyo3::prelude::*;

    use super::native_stream_memory_error;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn stream_memory_error_preserves_provider_detail() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let detail = "Arrow producer ran out of memory: π";
            let error = native_stream_memory_error(py, detail);
            assert!(error.is_instance_of::<PyMemoryError>(py));
            assert_eq!(error.value(py).to_string(), detail);
        });
    }
}
