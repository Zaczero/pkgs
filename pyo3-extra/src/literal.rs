//! Reuse of fixed Python string and byte literals.
use std::any::Any;

use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyString};
#[doc(hidden)]
pub fn value<'py, V>(py: Python<'py>, value: V) -> PyResult<Bound<'py, PyAny>>
where
    V: Copy + IntoPyObject<'py> + 'static,
{
    let value_any = &value as &dyn Any;
    value_any.downcast_ref::<&'static str>().map_or_else(
        || value.into_bound_py_any(py),
        |text| Ok(PyString::intern(py, text).clone().into_any()),
    )
}

#[doc(hidden)]
#[inline]
pub fn cached_bytes_slot<'py>(
    py: Python<'py>,
    slot: &'static PyOnceLock<Py<PyBytes>>,
    bytes: &'static [u8],
) -> Bound<'py, PyBytes> {
    slot.get_or_init(py, || PyBytes::new(py, bytes).unbind())
        .bind(py)
        .clone()
}

#[macro_export]
macro_rules! cached_string {
    (
        $py:expr,
        $value:expr,
        [ $($value_text:literal),* $(,)? ]
    ) => {{
        let __py = $py;
        let value = $value;
        match value {
            $($value_text => $crate::pyo3::intern!(__py, $value_text).clone(),)*
            _ => $crate::pyo3::types::PyString::new(__py, value),
        }
    }};
    (
        $py:expr,
        $value:expr,
        {
            $($pattern:pat => $value_text:literal,)*
            ; _ => $fallback:expr $(,)?
        }
    ) => {{
        let __py = $py;
        match $value {
            $($pattern => $crate::pyo3::intern!(__py, $value_text).clone(),)*
            _ => $fallback,
        }
    }};
}
#[macro_export]
macro_rules! cached_bytes {
    (
        $py:expr,
        $value:expr,
        [ $($value_text:literal),* $(,)? ]
    ) => {{
        let __py = $py;
        let value = $value;
        match value {
            $(
                $value_text => {
                    static CACHED: $crate::pyo3::sync::PyOnceLock<
                        $crate::pyo3::Py<$crate::pyo3::types::PyBytes>,
                    > = $crate::pyo3::sync::PyOnceLock::new();
                    #[expect(
                        clippy::string_lit_as_bytes,
                        reason = "a str literal is matched but bytes are cached; the \
                                  suggested byte-literal form cannot be spelled \
                                  generically in a macro"
                    )]
                    $crate::literal::cached_bytes_slot(__py, &CACHED, $value_text.as_bytes())
                },
            )*
            _ => $crate::pyo3::types::PyBytes::new(__py, value.as_bytes()),
        }
    }};
    (
        $py:expr,
        $value:expr,
        {
            $($pattern:pat => $value_text:literal,)*
        }
    ) => {{
        let __py = $py;
        match $value {
            $(
                $pattern => {
                    static CACHED: $crate::pyo3::sync::PyOnceLock<
                        $crate::pyo3::Py<$crate::pyo3::types::PyBytes>,
                    > = $crate::pyo3::sync::PyOnceLock::new();
                    $crate::literal::cached_bytes_slot(__py, &CACHED, $value_text)
                },
            )*
        }
    }};
    (
        $py:expr,
        $value:expr,
        {
            $($pattern:pat => $value_text:literal,)*
            ; _ => $fallback:expr $(,)?
        }
    ) => {{
        let __py = $py;
        match $value {
            $(
                $pattern => {
                    static CACHED: $crate::pyo3::sync::PyOnceLock<
                        $crate::pyo3::Py<$crate::pyo3::types::PyBytes>,
                    > = $crate::pyo3::sync::PyOnceLock::new();
                    $crate::literal::cached_bytes_slot(__py, &CACHED, $value_text)
                },
            )*
            _ => $fallback,
        }
    }};
}
