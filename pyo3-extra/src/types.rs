//! Native heap-type initialization, fast exact casts, and module registration.

use pyo3::prelude::*;
use pyo3::{CastError, PyTypeCheck, PyTypeInfo};

/// Downcast a Python object by trying an O(1) exact-type pointer check before
/// falling back to subclass-aware `cast`.
#[inline]
pub fn cast_exact_first<'a, 'py, T>(
    value: &'a Bound<'py, PyAny>,
) -> Result<&'a Bound<'py, T>, CastError<'a, 'py>>
where
    T: PyTypeInfo + PyTypeCheck,
{
    value.cast_exact::<T>().or_else(|_| value.cast::<T>())
}

/// Whether the running interpreter currently enforces the GIL.
///
/// On GIL-enabled builds this is unconditionally `Ok(true)` with no Python
/// call; on free-threaded (`Py_GIL_DISABLED`) builds it queries
/// `sys._is_gil_enabled()` (reflecting dynamic runtime re-enabling of the GIL
/// via `-X gil=1` or legacy extension imports).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    expect(
        clippy::missing_const_for_fn,
        clippy::unnecessary_wraps,
        reason = "free-threaded builds query sys._is_gil_enabled() fallibly at runtime"
    )
)]
pub fn runtime_gil_enabled(py: Python<'_>) -> PyResult<bool> {
    std::cfg_select! {
        Py_GIL_DISABLED => py
            .import("sys")?
            .getattr(pyo3::intern!(py, "_is_gil_enabled"))?
            .call0()?
            .extract(),
        _ => {
            let _ = py;
            Ok(true)
        },
    }
}

/// Snapshot the current Python `contextvars.Context`.
///
/// Uses `PyContext_CopyCurrent` on full CPython builds. Limited API builds
/// (`abi3`/`abi3t`) and other interpreters cache `contextvars.copy_context`.
#[inline]
pub fn copy_current_context(py: Python<'_>) -> PyResult<Py<PyAny>> {
    std::cfg_select! {
        any(Py_LIMITED_API, PyPy, GraalPy, RustPython) => {
            static COPY_CONTEXT: pyo3::sync::PyOnceLock<Py<PyAny>> = pyo3::sync::PyOnceLock::new();
            let func = COPY_CONTEXT.get_or_try_init(py, || {
                py.import("contextvars")?
                    .getattr(pyo3::intern!(py, "copy_context"))
                    .map(Bound::unbind)
            })?;
            func.call0(py)
        },
        _ => {
            // SAFETY: `py` witnesses interpreter attachment; `PyContext_CopyCurrent`
            // returns a new reference to the copied `Context` or null with an exception set.
            let ptr = unsafe { pyo3::ffi::PyContext_CopyCurrent() };
            // SAFETY: `ptr` is an owned reference on success and null on error.
            unsafe { Bound::from_owned_ptr_or_err(py, ptr) }.map(Bound::unbind)
        },
    }
}

/// Register sequence-pattern support before freezing the native type.
#[cfg_attr(
    not(Py_3_14),
    expect(
        clippy::unnecessary_wraps,
        reason = "ABC registration and freezing are fallible on Python 3.14+"
    )
)]
pub fn initialize_sequence<T: pyo3::PyClass>(
    module: &pyo3::Bound<'_, pyo3::types::PyModule>,
) -> pyo3::PyResult<()> {
    const {
        assert!(T::IS_SEQUENCE);
    }
    let ty = module.py().get_type::<T>();
    std::cfg_select! {
        Py_3_14 => {
            pyo3::types::PySequence::register::<T>(module.py())?;
            // SAFETY: PyO3 owns this initialized heap type; its base is immutable.
            if unsafe { pyo3::ffi::PyType_Freeze(ty.as_type_ptr()) } < 0 {
                return Err(pyo3::PyErr::fetch(module.py()));
            }
        },
        Py_GIL_DISABLED => {
            // SAFETY: the type is not yet published. Python <3.14 cannot freeze it
            // after ABC registration, so repair PyO3's missing sequence-pattern flag.
            unsafe {
                (*ty.as_type_ptr()).tp_flags.fetch_or(
                    pyo3::ffi::Py_TPFLAGS_SEQUENCE,
                    core::sync::atomic::Ordering::Relaxed,
                );
            }
        },
        _ => {
            // SAFETY: the type is not yet published. Python <3.14 cannot freeze it
            // after ABC registration, so repair PyO3's missing sequence-pattern flag.
            unsafe {
                (*ty.as_type_ptr()).tp_flags |= pyo3::ffi::Py_TPFLAGS_SEQUENCE;
            }
        },
    }
    Ok(())
}
/// Register a list of `#[pyclass]` types on the module in one statement.
#[macro_export]
macro_rules! add_classes {
    ($m:ident; $($class:ty),+ $(,)?) => {
        $($m.add_class::<$class>()?;)+
    };
}
/// Register a list of `#[pyfunction]`s on the module in one statement.
#[macro_export]
macro_rules! add_functions {
    ($m:ident; $($function:path),+ $(,)?) => {
        $($m.add_function($crate::pyo3::wrap_pyfunction!($function, $m)?)?;)+
    };
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PyInt, PyString};

    use super::{cast_exact_first, copy_current_context, runtime_gil_enabled};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn copy_current_context_returns_context_object() {
        Python::initialize();
        Python::attach(|py| {
            let ctx = copy_current_context(py).unwrap();
            assert_eq!(ctx.bind(py).get_type().name().unwrap(), "Context");
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cast_exact_first_handles_exact_subclass_and_mismatch() {
        Python::initialize();
        Python::attach(|py| {
            let exact = 42_i64.into_pyobject(py).unwrap().into_any();
            assert_eq!(
                cast_exact_first::<PyInt>(&exact)
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                42
            );

            let globals = PyDict::new(py);
            py.run(
                c"class MyInt(int): pass\nval = MyInt(7)",
                Some(&globals),
                None,
            )
            .unwrap();
            let sub = globals.get_item("val").unwrap().unwrap();
            assert_eq!(
                cast_exact_first::<PyInt>(&sub)
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                7
            );

            let text = PyString::new(py, "nope").into_any();
            cast_exact_first::<PyInt>(&text).unwrap_err();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn runtime_gil_enabled_returns_bool() {
        Python::initialize();
        Python::attach(|py| {
            let enabled = runtime_gil_enabled(py).unwrap();
            #[cfg(not(Py_GIL_DISABLED))]
            assert!(enabled);
            #[cfg(Py_GIL_DISABLED)]
            let _ = enabled;
        });
    }
}
