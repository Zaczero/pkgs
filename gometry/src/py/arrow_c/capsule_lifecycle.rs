//! Publish native Arrow owners as capsules and reclaim their shells after transfer.

use std::ffi::CStr;
use std::ptr;

use crate::py::arrow::ArrowEncoding;
use crate::py::arrow_c::{
    ArrowArray, ArrowArrayStream, ArrowSchema, Bound, ExportedArray, GometryArrowArray,
    GometryArrowSchema, Py, PyAny, PyAnyMethods as _, PyErr, PyGeometry, PyGeometryArray, PyResult,
    PyTuple, Python, SchemaNode, StreamPrivate, c_char, ffi, release_array, release_schema,
    release_stream, stream_get_last_error, stream_get_next, stream_get_schema,
    used_array_capsule_name, used_schema_capsule_name, used_stream_capsule_name,
};
use crate::py::{arrow, arrow_c};

pub(crate) type ArrowReleaseCallback<T> = unsafe extern "C" fn(*mut T);

/// # Safety
/// The capsule name must uniquely select this ABI layout; default must be an
/// inert shell. Both the liveness check and slot accessor must inspect the
/// actual release field without running producer callbacks or Python.
pub(crate) unsafe trait ArrowReleaseSlot: Sized + Default {
    const NAME: &'static CStr;
    fn is_live(&self) -> bool;

    /// Return the address of the Arrow release callback slot.
    ///
    /// # Safety
    ///
    /// `ptr` must be non-null, properly aligned, and point to a live Arrow C
    /// base structure of `Self` whose fields remain accessible for the call.
    unsafe fn release_slot(ptr: *mut Self) -> *mut Option<ArrowReleaseCallback<Self>>;
}

// SAFETY: this repr(C) shell matches its named Arrow ABI; default clears release.
unsafe impl ArrowReleaseSlot for ArrowSchema {
    const NAME: &'static CStr = c"arrow_schema";

    fn is_live(&self) -> bool {
        self.release.is_some()
    }

    unsafe fn release_slot(ptr: *mut Self) -> *mut Option<ArrowReleaseCallback<Self>> {
        // SAFETY: the caller provides a live ArrowSchema pointer.
        unsafe { &raw mut (*ptr).release }
    }
}

// SAFETY: this repr(C) shell matches its named Arrow ABI; default clears release.
unsafe impl ArrowReleaseSlot for ArrowArray {
    const NAME: &'static CStr = c"arrow_array";

    fn is_live(&self) -> bool {
        self.release.is_some()
    }

    unsafe fn release_slot(ptr: *mut Self) -> *mut Option<ArrowReleaseCallback<Self>> {
        // SAFETY: the caller provides a live ArrowArray pointer.
        unsafe { &raw mut (*ptr).release }
    }
}

// SAFETY: this repr(C) shell matches its named Arrow ABI; default clears release.
unsafe impl ArrowReleaseSlot for ArrowArrayStream {
    const NAME: &'static CStr = c"arrow_array_stream";

    fn is_live(&self) -> bool {
        self.release.is_some()
    }

    unsafe fn release_slot(ptr: *mut Self) -> *mut Option<ArrowReleaseCallback<Self>> {
        // SAFETY: the caller provides a live ArrowArrayStream pointer.
        unsafe { &raw mut (*ptr).release }
    }
}

/// Associate each native shell with its capsule names and payload destructor.
trait CapsuleShell: ArrowReleaseSlot {
    const USED_NAME: *const c_char;
    const RELEASE: ArrowReleaseCallback<Self>;
}

impl CapsuleShell for ArrowSchema {
    const USED_NAME: *const c_char = used_schema_capsule_name();
    const RELEASE: ArrowReleaseCallback<Self> = release_schema;
}

impl CapsuleShell for ArrowArray {
    const USED_NAME: *const c_char = used_array_capsule_name();
    const RELEASE: ArrowReleaseCallback<Self> = release_array;
}

impl CapsuleShell for ArrowArrayStream {
    const USED_NAME: *const c_char = used_stream_capsule_name();
    const RELEASE: ArrowReleaseCallback<Self> = release_stream;
}

fn owned_capsule<T: CapsuleShell>(py: Python<'_>, value: Box<T>) -> PyResult<Py<PyAny>> {
    let ptr = Box::into_raw(value);
    // SAFETY: `ptr` is a boxed Arrow C Data Interface shell; the capsule owns
    // the shell on success. Its type selects matching names and destruction.
    let capsule =
        unsafe { ffi::PyCapsule_New(ptr.cast(), T::NAME.as_ptr(), Some(capsule_destructor::<T>)) };
    if capsule.is_null() {
        // SAFETY: PyCapsule_New failed, so ownership never left this function.
        unsafe {
            (T::RELEASE)(ptr);
            drop(Box::from_raw(ptr));
        }
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `PyCapsule_New` returns a new owned reference on success.
    Ok(unsafe { Bound::<PyAny>::from_owned_ptr(py, capsule) }.unbind())
}

/// Release and deallocate the boxed Arrow shell owned by a capsule.
///
/// # Safety
///
/// `capsule` must be a live Python capsule created by `owned_capsule::<T>`.
/// The caller must have sole
/// ownership of that shell, and no borrow of the shell or its released tree
/// may remain live.
unsafe extern "C" fn capsule_destructor<T: CapsuleShell>(capsule: *mut ffi::PyObject) {
    // SAFETY: the shell type selects its exact capsule names; moved capsules may
    // use the `used_*` name but still leave the shell box owned here.
    unsafe {
        let ptr = capsule_destructor_pointer::<T>(capsule);
        if ptr.is_null() {
            return;
        }
        (T::RELEASE)(ptr);
        drop(Box::from_raw(ptr));
    }
}

/// Recover the Arrow shell pointer owned by a named or consumed capsule.
///
/// # Safety
///
/// `capsule` must be null or a live Python object that may safely be passed to
/// the CPython capsule API. A non-null returned pointer remains owned by the
/// capsule and may only be consumed by the capsule's destructor.
unsafe fn capsule_destructor_pointer<T: CapsuleShell>(capsule: *mut ffi::PyObject) -> *mut T {
    // SAFETY: `PyCapsule_IsValid` checks the name without setting an exception.
    // Consumers may rename a moved capsule to `used_arrow_*`; we still own and
    // drop the boxed struct shell, but its release slot should already be NULL.
    unsafe {
        if ffi::PyCapsule_IsValid(capsule, T::NAME.as_ptr()) != 0 {
            return ffi::PyCapsule_GetPointer(capsule, T::NAME.as_ptr()).cast();
        }
        if ffi::PyCapsule_IsValid(capsule, T::USED_NAME) != 0 {
            return ffi::PyCapsule_GetPointer(capsule, T::USED_NAME).cast();
        }
    }
    ptr::null_mut()
}
pub(crate) fn register_loaded_pyarrow_extension_types(py: Python<'_>) -> PyResult<()> {
    arrow::gometry_arrow_module(py)?.call_method0("_register_extension_types_if_available")?;
    Ok(())
}

fn honor_requested_schema(
    py: Python<'_>,
    mut export: ExportedArray,
    omit_extension_metadata: bool,
) -> PyResult<ExportedArray> {
    if omit_extension_metadata {
        let schema_node = export.schema_node.without_extension_metadata();
        export.schema = schema_node
            .materialize_schema()
            .map_err(|error| error.into_py_err(py))?;
        export.schema_node = schema_node;
    }
    Ok(export)
}

pub(crate) fn geometry_to_schema_capsule(
    py: Python<'_>,
    geometry: &PyGeometry,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    let shape = std::sync::Arc::clone(&geometry.shape);
    let frame = geometry.frame.clone();
    let node = py
        .detach(move || {
            let description = arrow_c::describe_shape(shape.shape(), frame)?;
            description.materialize_schema()
        })
        .map_err(|error| error.into_py_err(py))?;
    let schema = node
        .materialize_schema()
        .map_err(|error| error.into_py_err(py))?;
    schema_capsule(py, schema)
}

pub(crate) fn array_to_schema_capsule(
    py: Python<'_>,
    array: &PyGeometryArray,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    // Array frame is authoritative (per-row frames no longer exist).
    let array = array.clone();
    let node = py
        .detach(move || {
            let description = arrow_c::describe_geometry_array(&array, ArrowEncoding::Auto)?;
            description.materialize_schema()
        })
        .map_err(|error| error.into_py_err(py))?;
    let schema = node
        .materialize_schema()
        .map_err(|error| error.into_py_err(py))?;
    schema_capsule(py, schema)
}

pub(crate) fn geometry_to_array_capsules(
    py: Python<'_>,
    geometry: &PyGeometry,
    requested_schema: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    let omit_extension_metadata =
        if let Some(requested_schema) = requested_schema.filter(|schema| !schema.is_none()) {
            let schema = arrow_c::describe_shape(geometry.shape.shape(), geometry.frame.clone())
                .and_then(|description| description.materialize_schema())
                .map_err(|error| error.into_py_err(py))?;
            arrow::reject_requested_schema(Some(requested_schema), &schema)?
        } else {
            false
        };
    let shapes = vec![geometry.shape.shape().clone()];
    let frame = geometry.frame.clone();
    let plan = py
        .detach(move || {
            let plan = arrow_c::plan_shapes(&shapes, frame)?;
            arrow_c::prepare_export_plan(plan)
        })
        .map_err(|error| error.into_py_err(py))?;
    let export = arrow_c::materialize_export_plan(py, plan)?;
    let export = honor_requested_schema(py, export, omit_extension_metadata)?;
    array_capsules(py, export)
}

pub(crate) fn array_to_array_capsules(
    py: Python<'_>,
    array: &PyGeometryArray,
    requested_schema: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    let omit_extension_metadata =
        if let Some(requested_schema) = requested_schema.filter(|schema| !schema.is_none()) {
            let schema = arrow_c::describe_geometry_array(array, ArrowEncoding::Auto)
                .and_then(|description| description.materialize_schema())
                .map_err(|error| error.into_py_err(py))?;
            arrow::reject_requested_schema(Some(requested_schema), &schema)?
        } else {
            false
        };
    // Storage-direct: retain coordinate/CSR Arcs; no per-row PyGeometry.
    let array = array.clone();
    let plan = py
        .detach(move || {
            let plan = arrow_c::plan_geometry_array(&array, ArrowEncoding::Auto)?;
            arrow_c::prepare_export_plan(plan)
        })
        .map_err(|error| error.into_py_err(py))?;
    let export = arrow_c::materialize_export_plan(py, plan)?;
    let export = honor_requested_schema(py, export, omit_extension_metadata)?;
    array_capsules(py, export)
}

pub(crate) fn array_capsules_with_schema(
    py: Python<'_>,
    schema_node: SchemaNode,
    array: GometryArrowArray,
    requested_schema: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    if let Some(requested_schema) = requested_schema.filter(|schema| !schema.is_none()) {
        let _ = arrow::reject_requested_schema(Some(requested_schema), &schema_node)?;
    }
    let schema = schema_node
        .materialize_schema()
        .map_err(|error| error.into_py_err(py))?;
    array_capsules(py, ExportedArray {
        schema,
        schema_node,
        array,
    })
}

pub(crate) fn geometry_to_stream_capsule(
    py: Python<'_>,
    geometry: &PyGeometry,
    requested_schema: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    let omit_extension_metadata =
        if let Some(requested_schema) = requested_schema.filter(|schema| !schema.is_none()) {
            let schema = arrow_c::describe_shape(geometry.shape.shape(), geometry.frame.clone())
                .and_then(|description| description.materialize_schema())
                .map_err(|error| error.into_py_err(py))?;
            arrow::reject_requested_schema(Some(requested_schema), &schema)?
        } else {
            false
        };
    let shapes = vec![geometry.shape.shape().clone()];
    let frame = geometry.frame.clone();
    let plan = py
        .detach(move || {
            let plan = arrow_c::plan_shapes(&shapes, frame)?;
            arrow_c::prepare_export_plan(plan)
        })
        .map_err(|error| error.into_py_err(py))?;
    let export = arrow_c::materialize_export_plan(py, plan)?;
    let export = honor_requested_schema(py, export, omit_extension_metadata)?;
    stream_capsule(py, export)
}

pub(crate) fn array_to_stream_capsule(
    py: Python<'_>,
    array: &PyGeometryArray,
    requested_schema: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    register_loaded_pyarrow_extension_types(py)?;
    let omit_extension_metadata =
        if let Some(requested_schema) = requested_schema.filter(|schema| !schema.is_none()) {
            let schema = arrow_c::describe_geometry_array(array, ArrowEncoding::Auto)
                .and_then(|description| description.materialize_schema())
                .map_err(|error| error.into_py_err(py))?;
            arrow::reject_requested_schema(Some(requested_schema), &schema)?
        } else {
            false
        };
    let array = array.clone();
    let plan = py
        .detach(move || {
            let plan = arrow_c::plan_geometry_array(&array, ArrowEncoding::Auto)?;
            arrow_c::prepare_export_plan(plan)
        })
        .map_err(|error| error.into_py_err(py))?;
    let export = arrow_c::materialize_export_plan(py, plan)?;
    let export = honor_requested_schema(py, export, omit_extension_metadata)?;
    stream_capsule(py, export)
}

pub(crate) fn schema_capsule(py: Python<'_>, schema: GometryArrowSchema) -> PyResult<Py<PyAny>> {
    owned_capsule(py, schema.into_box())
}

pub(crate) fn array_capsules(py: Python<'_>, export: ExportedArray) -> PyResult<Py<PyAny>> {
    let schema = schema_capsule(py, export.schema)?;
    let array = array_capsule(py, export.array)?;
    Ok(PyTuple::new(py, [schema, array])?.unbind().into_any())
}

/// Import one native export into PyArrow after the native plan has completed.
/// Capsule creation and consumption stay attached because both sides invoke
/// Python-owned release callbacks; no native encoding work happens here.
pub(crate) fn pyarrow_array_from_export(
    py: Python<'_>,
    export: ExportedArray,
) -> PyResult<Py<PyAny>> {
    // PyArrow must be loaded before the existing registry hook runs. This is
    // the attached materialization boundary; direct capsule exports remain
    // dependency-free.
    let pyarrow = arrow::pyarrow_module(py)?;
    register_loaded_pyarrow_extension_types(py)?;
    let capsules = array_capsules(py, export)?;
    let tuple = capsules.bind(py).cast::<PyTuple>()?;
    pyarrow
        .getattr(pyo3::intern!(py, "Array"))?
        .call_method1(
            pyo3::intern!(py, "_import_from_c_capsule"),
            (tuple.get_item(0)?, tuple.get_item(1)?),
        )
        .map(Bound::unbind)
}

pub(crate) fn array_capsule(py: Python<'_>, array: GometryArrowArray) -> PyResult<Py<PyAny>> {
    owned_capsule(py, array.into_box())
}

pub(crate) fn stream_from_export(export: ExportedArray) -> ArrowArrayStream {
    let private = Box::new(StreamPrivate {
        schema: export.schema_node,
        array: Some(export.array),
        last_error: c"",
    });
    let mut stream = ArrowArrayStream {
        get_schema: Some(stream_get_schema),
        get_next: Some(stream_get_next),
        get_last_error: Some(stream_get_last_error),
        release: Some(release_stream),
        private_data: std::ptr::null_mut(),
    };
    stream.private_data = Box::into_raw(private).cast();
    stream
}

pub(crate) fn stream_capsule(py: Python<'_>, export: ExportedArray) -> PyResult<Py<PyAny>> {
    let stream = Box::new(stream_from_export(export));
    owned_capsule(py, stream)
}
