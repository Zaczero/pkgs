//! Dictionary composition with reusable literal keys.

use std::mem::MaybeUninit;

use pyo3::types::{PyAny, PyDict};
use pyo3::{Borrowed, Bound, PyResult, Python};

enum EntryValue<'py> {
    Borrowed(Borrowed<'py, 'py, PyAny>),
    Owned(Bound<'py, PyAny>),
}

impl<'py> EntryValue<'py> {
    #[inline]
    fn as_borrowed(&self) -> Borrowed<'_, 'py, PyAny> {
        match self {
            Self::Borrowed(value) => *value,
            Self::Owned(value) => value.as_borrowed(),
        }
    }
}

/// Stack-backed accumulator for conditional [`dict!`] expansions.
///
/// Collects live key/value entries on the stack up to the macro's compile-time
/// upper bound `N`, then passes them to [`PyDict::from_borrowed_items`]. PyO3
/// uses a presized bulk constructor on full CPython 3.13+ builds outside
/// Windows and inserts entries individually on other builds.
#[doc(hidden)]
pub struct DictEntryBuf<'py, const N: usize> {
    keys: [MaybeUninit<Borrowed<'py, 'py, PyAny>>; N],
    values: [MaybeUninit<EntryValue<'py>>; N],
    len: usize,
}

impl<'py, const N: usize> DictEntryBuf<'py, N> {
    #[inline]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            keys: [const { MaybeUninit::uninit() }; N],
            values: [const { MaybeUninit::uninit() }; N],
            len: 0,
        }
    }

    #[inline]
    pub fn push_borrowed(
        &mut self,
        key: Borrowed<'py, 'py, PyAny>,
        value: Borrowed<'py, 'py, PyAny>,
    ) {
        let index = self.len;
        debug_assert!(
            index < N,
            "dict entry buffer capacity covers all macro arms"
        );
        if let (Some(key_slot), Some(value_slot)) =
            (self.keys.get_mut(index), self.values.get_mut(index))
        {
            key_slot.write(key);
            value_slot.write(EntryValue::Borrowed(value));
            self.len = index.wrapping_add(1);
        }
    }

    #[inline]
    pub fn push_owned(&mut self, key: Borrowed<'py, 'py, PyAny>, value: Bound<'py, PyAny>) {
        let index = self.len;
        debug_assert!(
            index < N,
            "dict entry buffer capacity covers all macro arms"
        );
        if let (Some(key_slot), Some(value_slot)) =
            (self.keys.get_mut(index), self.values.get_mut(index))
        {
            key_slot.write(key);
            value_slot.write(EntryValue::Owned(value));
            self.len = index.wrapping_add(1);
        }
    }

    #[inline]
    pub fn into_dict(self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let len = self.len;
        let keys_init = self.keys.get(..len).unwrap_or(&[]);
        // SAFETY: `keys[..len]` were initialized by `push_*`.
        let keys = unsafe { keys_init.assume_init_ref() };
        let mut borrowed_values = [const { MaybeUninit::<Borrowed<'_, 'py, PyAny>>::uninit() }; N];
        let values_init = self.values.get(..len).unwrap_or(&[]);
        // SAFETY: `values[..len]` were initialized by `push_*`.
        let values_ref = unsafe { values_init.assume_init_ref() };
        for (dst, src) in borrowed_values.iter_mut().zip(values_ref) {
            dst.write(src.as_borrowed());
        }
        let borrowed_init = borrowed_values.get(..len).unwrap_or(&[]);
        // SAFETY: `borrowed_values[..len]` were initialized in the loop above.
        let values = unsafe { borrowed_init.assume_init_ref() };
        PyDict::from_borrowed_items(py, keys, values)
    }
}

impl<const N: usize> Default for DictEntryBuf<'_, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> Drop for DictEntryBuf<'_, N> {
    fn drop(&mut self) {
        if let Some(initialized) = self.values.get_mut(..self.len) {
            // SAFETY: `values[..self.len]` were initialized by `push_*`.
            unsafe {
                initialized.assume_init_drop();
            }
        }
    }
}

/// Construct a dictionary with cached literal keys and optional fields.
///
/// Dynamic expressions run once. False conditional branches do not evaluate
/// their values. Errors propagate through the caller's `PyResult`. Both
/// unconditional and conditional forms use [`PyDict::from_borrowed_items`],
/// which constructs a presized dictionary in one call on full CPython 3.13+
/// builds outside Windows. Other builds insert entries individually.
#[macro_export]
macro_rules! dict {
    ($py:expr, { $($items:tt)* }) => {{
        let __py = $py;
        $crate::dict!(@bulk __py; [$($items)*]; []; []; []; $($items)*)
    }};
    // Accumulate syntax, not values: encountering a conditional selects the
    // stack-buffered bulk path without evaluating any expression twice.
    // Fresh hygienic bindings avoid numeric tuple indices or caller feature gates.
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];) => {{
        // A match retains expression temporaries and borrowed conversion outputs
        // until the dictionary has acquired references.
        match ($($values,)*) {
            ($($bindings,)*) => $crate::pyo3::types::PyDict::from_borrowed_items(
                $py,
                &[$(
                    $crate::pyo3::BoundObject::into_any(
                        $crate::pyo3::intern!($py, $keys).as_borrowed()
                    ),
                )*],
                &[$(
                    $crate::pyo3::BoundObject::into_any(
                        $crate::pyo3::BoundObject::as_borrowed(&$bindings)
                    ),
                )*],
            )?,
        }
    }};
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];
        $key:literal => true $(, $($rest:tt)*)?) => {
        $crate::dict!(@bulk $py; [$($original)*]; [$($keys,)* $key,];
            [$($values,)* $crate::pyo3::types::PyBool::new($py, true),];
            [$($bindings,)* __value,]; $($($rest)*)?)
    };
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];
        $key:literal => false $(, $($rest:tt)*)?) => {
        $crate::dict!(@bulk $py; [$($original)*]; [$($keys,)* $key,];
            [$($values,)* $crate::pyo3::types::PyBool::new($py, false),];
            [$($bindings,)* __value,]; $($($rest)*)?)
    };
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];
        $key:literal => $value:literal $(, $($rest:tt)*)?) => {
        $crate::dict!(@bulk $py; [$($original)*]; [$($keys,)* $key,];
            [$($values,)* $crate::dict!(@literal $py; $value),];
            [$($bindings,)* __value,]; $($($rest)*)?)
    };
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];
        $key:literal => $value:expr $(, $($rest:tt)*)?) => {
        $crate::dict!(@bulk $py; [$($original)*]; [$($keys,)* $key,];
            [$($values,)* $crate::pyo3::IntoPyObjectExt::into_pyobject_any($value, $py)?,];
            [$($bindings,)* __value,];
            $($($rest)*)?)
    };
    (@bulk $py:ident; [$($original:tt)*]; [$($keys:literal,)*]; [$($values:expr,)*]; [$($bindings:ident,)*];
        if $($rest:tt)*) => {{
        const __DICT_CAP: usize = $crate::dict!(@count $($original)*);
        let mut __buf = $crate::dict::DictEntryBuf::<__DICT_CAP>::new();
        $crate::dict!(@push __buf, $py; $($original)*);
        __buf.into_dict($py)?
    }};
    (@count) => { 0_usize };
    (@count $key:literal => true $(, $($rest:tt)*)?) => {
        1_usize + $crate::dict!(@count $($($rest)*)?)
    };
    (@count $key:literal => false $(, $($rest:tt)*)?) => {
        1_usize + $crate::dict!(@count $($($rest)*)?)
    };
    (@count $key:literal => $value:literal $(, $($rest:tt)*)?) => {
        1_usize + $crate::dict!(@count $($($rest)*)?)
    };
    (@count $key:literal => $value:expr $(, $($rest:tt)*)?) => {
        1_usize + $crate::dict!(@count $($($rest)*)?)
    };
    (@count if let $pattern:pat = $value:expr => { $($body:tt)* } $(, $($rest:tt)*)?) => {
        $crate::dict!(@count $($body)*) + $crate::dict!(@count $($($rest)*)?)
    };
    (@count if $condition:expr => { $($body:tt)* } $(, $($rest:tt)*)?) => {
        $crate::dict!(@count $($body)*) + $crate::dict!(@count $($($rest)*)?)
    };
    (@literal $py:ident; $value:literal) => {{
        static CACHED: $crate::pyo3::sync::PyOnceLock<
            $crate::pyo3::Py<$crate::pyo3::types::PyAny>,
        > = $crate::pyo3::sync::PyOnceLock::new();
        CACHED
            .get_or_try_init($py, || {
                $crate::literal::value($py, $value).map($crate::pyo3::Bound::unbind)
            })?
            .bind($py)
            .as_borrowed()
    }};
    (@push $buf:ident, $py:ident;) => {};
    (@push $buf:ident, $py:ident; $key:literal => true $(, $($rest:tt)*)?) => {{
        $buf.push_borrowed(
            $crate::pyo3::BoundObject::into_any($crate::pyo3::intern!($py, $key).as_borrowed()),
            $crate::pyo3::BoundObject::into_any($crate::pyo3::types::PyBool::new($py, true)),
        );
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
    (@push $buf:ident, $py:ident; $key:literal => false $(, $($rest:tt)*)?) => {{
        $buf.push_borrowed(
            $crate::pyo3::BoundObject::into_any($crate::pyo3::intern!($py, $key).as_borrowed()),
            $crate::pyo3::BoundObject::into_any($crate::pyo3::types::PyBool::new($py, false)),
        );
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
    (@push $buf:ident, $py:ident; $key:literal => $value:literal $(, $($rest:tt)*)?) => {{
        let __value = $crate::dict!(@literal $py; $value);
        $buf.push_borrowed(
            $crate::pyo3::BoundObject::into_any($crate::pyo3::intern!($py, $key).as_borrowed()),
            __value,
        );
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
    (@push $buf:ident, $py:ident; $key:literal => $value:expr $(, $($rest:tt)*)?) => {{
        let __value = $crate::pyo3::IntoPyObjectExt::into_bound_py_any($value, $py)?;
        $buf.push_owned(
            $crate::pyo3::BoundObject::into_any($crate::pyo3::intern!($py, $key).as_borrowed()),
            __value,
        );
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
    (@push $buf:ident, $py:ident; if let $pattern:pat = $value:expr => { $($body:tt)* } $(, $($rest:tt)*)?) => {{
        if let $pattern = $value {
            $crate::dict!(@push $buf, $py; $($body)*);
        }
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
    (@push $buf:ident, $py:ident; if $condition:expr => { $($body:tt)* } $(, $($rest:tt)*)?) => {{
        if $condition {
            $crate::dict!(@push $buf, $py; $($body)*);
        }
        $crate::dict!(@push $buf, $py; $($($rest)*)?);
    }};
}
