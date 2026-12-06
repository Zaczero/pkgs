//! NumPy-native return helpers.
//!
//! Public bulk numeric lanes return fixed-width, read-only `numpy.ndarray`
//! objects. Keep the conversions here so call sites state their domain result
//! shape rather than each spelling out rust-numpy mechanics.

use numpy::ndarray::{Array1, Array2, ArrayView1};
use numpy::{
    Element, IntoPyArray as _, PyArray1, PyArrayDescr, PyArrayDescrMethods as _, PyUntypedArray,
    PyUntypedArrayMethods as _,
};
use pyo3::PyClass;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyString, PyTuple, PyType};

pub(crate) fn numpy_module(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static NUMPY: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    NUMPY
        .get_or_try_init(py, || py.import("numpy").map(Bound::unbind))
        .map(|module| module.bind(py))
}

/// Parse a non-`None` NumPy dtype specification through NumPy's C API
/// (`PyArray_DescrConverter2`) so callers can inspect `kind`, `itemsize`, and
/// byte order without Python attribute lookups or temporary `String`s.
pub(crate) fn parse_numpy_dtype<'py>(
    dtype: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyArrayDescr>> {
    debug_assert!(!dtype.is_none());
    PyArrayDescr::new(dtype.py(), dtype)
}

/// Check whether `value` is a concrete `numpy.ndarray` without importing NumPy.
pub(crate) fn is_numpy_ndarray(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    let py = value.py();
    let value_type = value.get_type();
    if value_type.name()? != "ndarray" {
        return Ok(false);
    }
    let module = value_type.getattr(pyo3::intern!(py, "__module__"))?;
    Ok(module
        .cast::<PyString>()
        .ok()
        .and_then(|name| name.to_str().ok())
        == Some("numpy"))
}

/// Reject fixed-width NumPy carriers at binary input boundaries, before any
/// row extraction loses information. `S` conflates payload NULs with padding;
/// `V` exposes storage width, not the original payload length.
pub(crate) fn reject_fixed_width_binary_array(
    value: &Bound<'_, PyAny>,
    hint: &str,
) -> PyResult<()> {
    if let Ok(array) = value.cast::<PyUntypedArray>()
        && matches!(array.dtype().kind(), b'S' | b'V')
    {
        return Err(pyo3::exceptions::PyTypeError::new_err(format!(
            "fixed-width NumPy S/V arrays are not supported for binary input: S strips trailing NUL bytes and V can include padding; {hint}"
        )));
    }
    Ok(())
}

pub(crate) fn object_array(py: Python<'_>, values: Vec<Py<PyAny>>) -> PyResult<Py<PyAny>> {
    Ok(
        PyArray1::try_from_owned_object_array_readonly(py, Array1::from_vec(values))?
            .into_any()
            .unbind(),
    )
}

/// Normalize an admitted NumPy numeric dtype to native byte order and aligned
/// element storage before creating a typed Rust view. Empty arrays are not
/// sufficient evidence of pointer alignment; callers must handle them before
/// extracting a typed array.
pub(crate) fn require_aligned_numpy<'py, T: Element>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    static REQUIREMENTS: PyOnceLock<Py<PyTuple>> = PyOnceLock::new();
    let py = value.py();
    // A subclass's copy hook may return its original unaligned storage.
    let requirements = REQUIREMENTS
        .get_or_try_init(py, || PyTuple::new(py, ["A", "E"]).map(Bound::unbind))?
        .bind(py);
    let dtype = T::get_dtype(py);
    let kwargs = pyo3::types::PyDict::from_borrowed_items(
        py,
        &[
            pyo3::BoundObject::into_any(pyo3::intern!(py, "dtype").as_borrowed()),
            pyo3::BoundObject::into_any(pyo3::intern!(py, "requirements").as_borrowed()),
        ],
        &[
            pyo3::BoundObject::into_any(dtype.as_borrowed()),
            pyo3::BoundObject::into_any(requirements.as_borrowed()),
        ],
    )?;
    numpy_module(py)?
        .getattr(pyo3::intern!(py, "require"))?
        .call((value,), Some(&kwargs))
}

/// Reject NumPy masked arrays before any buffer or iterator can expose their
/// hidden data values. The type comparison deliberately does not inspect a
/// user-provided `mask` attribute, and ordinary ndarray subclasses remain
/// valid inputs.
pub(crate) fn reject_masked_array(value: &Bound<'_, PyAny>) -> PyResult<()> {
    static MASKED_ARRAY: PyOnceLock<Py<PyType>> = PyOnceLock::new();

    // Fast path: an exact `numpy.ndarray` is never a `MaskedArray` subclass,
    // avoiding both refcount traffic and importing `numpy.ma`.
    if value.cast_exact::<numpy::PyUntypedArray>().is_ok()
        || value.cast::<numpy::PyUntypedArray>().is_err()
    {
        return Ok(());
    }
    let masked_array = MASKED_ARRAY.import(value.py(), "numpy.ma", "MaskedArray")?;
    if value.get_type().is_subclass(masked_array.as_any())? {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "masked NumPy arrays are not supported; fill or disable the mask before passing data to gometry",
        ));
    }
    Ok(())
}

pub(crate) fn float64_array(py: Python<'_>, values: Vec<f64>) -> PyResult<Py<PyAny>> {
    Ok(values.try_into_pyarray_readonly(py)?.into_any().unbind())
}

pub(crate) fn bool_array(py: Python<'_>, values: Vec<bool>) -> PyResult<Py<PyAny>> {
    Ok(values.try_into_pyarray_readonly(py)?.into_any().unbind())
}

pub(crate) fn false_bool_array(py: Python<'_>, len: usize) -> PyResult<Py<PyAny>> {
    Ok(PyArray1::<bool>::try_zeros_readonly(py, len, false)?
        .into_any()
        .unbind())
}

pub(crate) fn int64_array(py: Python<'_>, values: Vec<i64>) -> PyResult<Py<PyAny>> {
    Ok(values.try_into_pyarray_readonly(py)?.into_any().unbind())
}

pub(crate) fn uint64_array(py: Python<'_>, values: Vec<u64>) -> PyResult<Py<PyAny>> {
    Ok(values.try_into_pyarray_readonly(py)?.into_any().unbind())
}

/// Resolve an explicit NumPy dtype. Omission and Python `None` leave the
/// default to the caller, not to NumPy's dtype converter.
pub(crate) fn requested_dtype<'py>(
    py: Python<'py>,
    dtype: Option<&Bound<'py, PyAny>>,
) -> PyResult<Option<Bound<'py, PyArrayDescr>>> {
    dtype
        .filter(|value| !value.is_none())
        .map(|value| PyArrayDescr::new(py, value))
        .transpose()
}

pub(crate) fn astype_readonly(
    array: &Bound<'_, PyAny>,
    dtype: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let cast = array.call_method1(pyo3::intern!(array.py(), "astype"), (dtype,))?;
    cast.call_method1(pyo3::intern!(array.py(), "setflags"), (false,))?;
    Ok(cast.unbind())
}

pub(crate) fn optional_float64_array(
    py: Python<'_>,
    values: impl IntoIterator<Item = Option<f64>>,
) -> PyResult<Py<PyAny>> {
    float64_array(
        py,
        values
            .into_iter()
            .map(|value| value.unwrap_or(f64::NAN))
            .collect(),
    )
}

pub(crate) fn float64_matrix(
    py: Python<'_>,
    values: Vec<f64>,
    rows: usize,
    columns: usize,
) -> PyResult<Py<PyAny>> {
    let array = Array2::from_shape_vec((rows, columns), values)
        .map_err(|_| PyValueError::new_err("matrix values do not match shape"))?
        .try_into_pyarray_readonly(py)?;
    Ok(array.into_any().unbind())
}

pub(crate) fn bounds_array(py: Python<'_>, values: Vec<f64>) -> PyResult<Py<PyAny>> {
    debug_assert_eq!(values.len() % 4, 0);
    let rows = values.len() / 4;
    float64_matrix(py, values, rows, 4)
}

// Production seal lives in a std-only module so compile-fail fixtures can
// `#[path]`-include it (see `py/arrow_c/compile_fail/item_c_mutable_pyclass.rs`).
#[path = "frozen_i64_bound.rs"]
mod frozen_i64_bound;

pub(crate) use frozen_i64_bound::{ImmutableI64Owner, ImmutableSliceOwner, frozen_i64_owner};
use frozen_i64_bound::{
    owner_derived_i64_slice, require_immutable_i64_owner, require_immutable_slice_owner,
};

/// Result of projecting an immutable frozen Python owner into either a
/// zero-copy borrowed slice or an owned fallback payload.
pub(crate) enum FrozenSliceOr<'a, E, O> {
    Borrowed(&'a [E]),
    Owned(O),
}

/// Safe read-only `NumPy` view over immutable backing storage owned by `slf`,
/// with an owned fallback path when the selection is not contiguous.
///
/// Two independent bounds enforce the safety claim:
///
/// 1. **`PyClass<Frozen = True>`** — the language-level PyO3 frozen marker; a
///    mutable `#[pyclass]` cannot satisfy this bound at all.
/// 2. **`ImmutableSliceOwner<E>`** — sealed opt-in for immutable backing.
pub(crate) fn frozen_slice_view_or<T, E, O>(
    slf: &Bound<'_, T>,
    pick: impl for<'a> FnOnce(&'a T) -> PyResult<FrozenSliceOr<'a, E, O>>,
    fallback: impl FnOnce(Python<'_>, O) -> PyResult<Py<PyAny>>,
) -> PyResult<Py<PyAny>>
where
    T: ImmutableSliceOwner<E> + PyClass<Frozen = pyo3::pyclass::boolean_struct::True>,
    E: Element,
{
    let py = slf.py();
    let owner = (*slf).clone().into_any();
    let borrowed = slf.borrow();
    require_immutable_slice_owner::<T, E>(&*borrowed);
    match pick(&*borrowed)? {
        FrozenSliceOr::Borrowed(values) => {
            let view = ArrayView1::from(values);
            // SAFETY: `ImmutableSliceOwner<E>` + frozen `PyClass` prove immutable
            // backing; `pick`'s higher-ranked lifetime ties the slice to `slf`;
            // `owner` pins that same object as the NumPy base.
            let array = unsafe { PyArray1::try_borrow_from_array_readonly(&view, owner)? };
            Ok(array.into_any().unbind())
        },
        FrozenSliceOr::Owned(other) => {
            drop(borrowed);
            fallback(py, other)
        },
    }
}

/// Safe read-only `NumPy` view over immutable Arc i64 storage.
pub(crate) fn frozen_i64_view<T>(
    slf: &Bound<'_, T>,
    pick: impl for<'a> FnOnce(&'a T) -> &'a [i64],
) -> PyResult<Py<PyAny>>
where
    T: ImmutableI64Owner + PyClass<Frozen = pyo3::pyclass::boolean_struct::True>,
{
    frozen_slice_view_or::<T, i64, std::convert::Infallible>(
        slf,
        |owner| {
            // Production seal gate — same trait the compile-fail fixture path-includes.
            require_immutable_i64_owner(owner);
            Ok(FrozenSliceOr::Borrowed(owner_derived_i64_slice(
                owner, pick,
            )))
        },
        |_, never| match never {},
    )
}
