//! Defines how Python calls are dispatched, see [`PyCallArgs`].for more information.

use alloc::vec::Vec;

use crate::exceptions::PyValueError;
use crate::ffi_ptr_ext::FfiPtrExt as _;
use crate::types::{PyAnyMethods as _, PyDict, PyString, PyTuple, PyTupleMethods as _};
use crate::{Borrowed, Bound, Py, PyAny, PyResult, ffi};

/// Calls `function` with positional and keyword arguments specified by a tuple of
/// keyword names and a matching slice of values, using vectorcall with stack scratch
/// on supported builds and falling back to a keyword dict otherwise.
#[inline]
pub(crate) fn vectorcall_kw<'py>(
    function: Borrowed<'_, 'py, PyAny>,
    positional: &[Borrowed<'_, 'py, PyAny>],
    kwnames: &Bound<'py, PyTuple>,
    kwvalues: &[Borrowed<'_, 'py, PyAny>],
) -> PyResult<Bound<'py, PyAny>> {
    let py = function.py();
    if kwnames.len() != kwvalues.len() {
        return Err(PyValueError::new_err(
            "kwnames and kwvalues must have identical length",
        ));
    }
    #[cfg(any(Py_3_12, all(Py_3_11, not(Py_LIMITED_API))))]
    {
        let nargs = positional.len();
        let total = 1 + nargs + kwvalues.len();
        let mut stack: [*mut ffi::PyObject; 16] = [core::ptr::null_mut(); 16];
        let mut heap: Vec<*mut ffi::PyObject>;
        let buf: &mut [*mut ffi::PyObject] = if total <= stack.len() {
            &mut stack[..total]
        } else {
            heap = alloc::vec![core::ptr::null_mut(); total];
            &mut heap
        };
        for (dst, src) in buf[1..1 + nargs].iter_mut().zip(positional) {
            *dst = src.as_ptr();
        }
        for (dst, src) in buf[1 + nargs..].iter_mut().zip(kwvalues) {
            *dst = src.as_ptr();
        }
        let kwnames_ptr = if kwvalues.is_empty() {
            core::ptr::null_mut()
        } else {
            kwnames.as_ptr()
        };
        // SAFETY: `buf[0]` is writable scratch for `PY_VECTORCALL_ARGUMENTS_OFFSET`,
        // `buf[1..1+nargs]` are borrowed positional pointers, and `buf[1+nargs..]`
        // match `kwnames`. Every pointer stays alive across the call.
        let result = unsafe {
            ffi::PyObject_Vectorcall(
                function.as_ptr(),
                buf.as_mut_ptr().add(1),
                nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            )
        };
        // SAFETY: `PyObject_Vectorcall` returns an owned reference or null with an error set.
        unsafe { Bound::from_owned_ptr_or_err(py, result) }
    }
    #[cfg(not(any(Py_3_12, all(Py_3_11, not(Py_LIMITED_API)))))]
    {
        let args = PyTuple::new(py, positional.iter().copied())?;
        let kwargs = PyDict::new(py);
        for (name, value) in kwnames.iter_borrowed().zip(kwvalues.iter().copied()) {
            kwargs.set_item(name, value)?;
        }
        function.call(args, Some(&kwargs))
    }
}

/// Calls method `name` on `object` with positional and keyword arguments specified by a
/// tuple of keyword names and a matching slice of values, using `PyObject_VectorcallMethod`
/// on supported builds and falling back to attribute lookup + call otherwise.
#[inline]
pub(crate) fn vectorcall_method_kw<'py>(
    object: Borrowed<'_, 'py, PyAny>,
    name: &Bound<'py, PyString>,
    positional: &[Borrowed<'_, 'py, PyAny>],
    kwnames: &Bound<'py, PyTuple>,
    kwvalues: &[Borrowed<'_, 'py, PyAny>],
) -> PyResult<Bound<'py, PyAny>> {
    let py = object.py();
    if kwnames.len() != kwvalues.len() {
        return Err(PyValueError::new_err(
            "kwnames and kwvalues must have identical length",
        ));
    }
    #[cfg(any(Py_3_12, not(any(Py_LIMITED_API, PyPy))))]
    {
        let nargs = 1 + positional.len();
        let total = nargs + kwvalues.len();
        let mut stack: [*mut ffi::PyObject; 16] = [core::ptr::null_mut(); 16];
        let mut heap: Vec<*mut ffi::PyObject>;
        let buf: &mut [*mut ffi::PyObject] = if total <= stack.len() {
            &mut stack[..total]
        } else {
            heap = alloc::vec![core::ptr::null_mut(); total];
            &mut heap
        };
        buf[0] = object.as_ptr();
        for (dst, src) in buf[1..nargs].iter_mut().zip(positional) {
            *dst = src.as_ptr();
        }
        for (dst, src) in buf[nargs..].iter_mut().zip(kwvalues) {
            *dst = src.as_ptr();
        }
        let kwnames_ptr = if kwvalues.is_empty() {
            core::ptr::null_mut()
        } else {
            kwnames.as_ptr()
        };
        // SAFETY: `buf[0]` is the receiver (writable scratch for `PY_VECTORCALL_ARGUMENTS_OFFSET`),
        // `buf[1..nargs]` are borrowed positional arguments, and `buf[nargs..]` match `kwnames`.
        let result = unsafe {
            ffi::PyObject_VectorcallMethod(
                name.as_ptr(),
                buf.as_mut_ptr(),
                nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            )
        };
        // SAFETY: `PyObject_VectorcallMethod` returns an owned reference or null with an error set.
        unsafe { Bound::from_owned_ptr_or_err(py, result) }
    }
    #[cfg(not(any(Py_3_12, not(any(Py_LIMITED_API, PyPy)))))]
    {
        let method = object.getattr(name)?;
        vectorcall_kw(method.as_borrowed(), positional, kwnames, kwvalues)
    }
}

pub(crate) mod private {
    use super::*;

    pub trait Sealed {}

    impl Sealed for () {}
    impl Sealed for Bound<'_, PyTuple> {}
    impl Sealed for &'_ Bound<'_, PyTuple> {}
    impl Sealed for Py<PyTuple> {}
    impl Sealed for &'_ Py<PyTuple> {}
    impl Sealed for Borrowed<'_, '_, PyTuple> {}
    pub struct Token;
}

/// This trait marks types that can be used as arguments to Python function
/// calls.
///
/// This trait is currently implemented for Rust tuple (up to a size of 12),
/// [`Bound<'py, PyTuple>`] and [`Py<PyTuple>`]. Custom types that are
/// convertible to `PyTuple` via `IntoPyObject` need to do so before passing it
/// to `call`.
///
/// This trait is not intended to used by downstream crates directly. As such it
/// has no publicly available methods and cannot be implemented outside of
/// `pyo3`. The corresponding public API is available through [`call`]
/// ([`call0`], [`call1`] and friends) on [`PyAnyMethods`].
///
/// # What is `PyCallArgs` used for?
/// `PyCallArgs` is used internally in `pyo3` to dispatch the Python calls in
/// the most optimal way for the current build configuration. Certain types,
/// such as Rust tuples, do allow the usage of a faster calling convention of
/// the Python interpreter (if available). More types that may take advantage
/// from this may be added in the future.
///
/// [`call0`]: crate::types::PyAnyMethods::call0
/// [`call1`]: crate::types::PyAnyMethods::call1
/// [`call`]: crate::types::PyAnyMethods::call
/// [`PyAnyMethods`]: crate::types::PyAnyMethods
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot used as a Python `call` argument",
    note = "`PyCallArgs` is implemented for Rust tuples, `Bound<'py, PyTuple>` and `Py<PyTuple>`",
    note = "if your type is convertible to `PyTuple` via `IntoPyObject`, call `<arg>.into_pyobject(py)` manually",
    note = "if you meant to pass the type as a single argument, wrap it in a 1-tuple, `(<arg>,)`"
)]
pub trait PyCallArgs<'py>: Sized + private::Sealed {
    #[doc(hidden)]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>>;

    #[doc(hidden)]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>>;

    #[doc(hidden)]
    fn call_method_positional(
        self,
        object: Borrowed<'_, 'py, PyAny>,
        method_name: Borrowed<'_, 'py, PyString>,
        _: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        object
            .getattr(method_name)
            .and_then(|method| method.call1(self))
    }
}

impl<'py> PyCallArgs<'py> for () {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        _token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        #[cfg(not(any(Py_LIMITED_API, PyPy, GraalPy, RustPython)))]
        // SAFETY: function and kwargs are live, and NULL is allowed for
        // the positional argument array when there are zero positional args.
        unsafe {
            ffi::PyObject_VectorcallDict(function.as_ptr(), core::ptr::null(), 0, kwargs.as_ptr())
                .assume_owned_or_err(function.py())
        }

        #[cfg(any(Py_LIMITED_API, PyPy, GraalPy, RustPython))]
        PyTuple::empty(function.py()).call(function, kwargs, _token)
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        _: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        function.call0()
    }

    #[inline]
    fn call_method_positional(
        self,
        object: Borrowed<'_, 'py, PyAny>,
        method_name: Borrowed<'_, 'py, PyString>,
        _: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        object.call_method0(method_name)
    }
}

impl<'py> PyCallArgs<'py> for Bound<'py, PyTuple> {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.as_borrowed().call(function, kwargs, token)
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.as_borrowed().call_positional(function, token)
    }
}

impl<'py> PyCallArgs<'py> for &'_ Bound<'py, PyTuple> {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.as_borrowed().call(function, kwargs, token)
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.as_borrowed().call_positional(function, token)
    }
}

impl<'py> PyCallArgs<'py> for Py<PyTuple> {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.bind_borrowed(function.py())
            .call(function, kwargs, token)
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.bind_borrowed(function.py())
            .call_positional(function, token)
    }
}

impl<'py> PyCallArgs<'py> for &'_ Py<PyTuple> {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.bind_borrowed(function.py())
            .call(function, kwargs, token)
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        token: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.bind_borrowed(function.py())
            .call_positional(function, token)
    }
}

impl<'py> PyCallArgs<'py> for Borrowed<'_, 'py, PyTuple> {
    #[inline]
    fn call(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        kwargs: Borrowed<'_, 'py, PyDict>,
        _: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        // SAFETY: `function`, `self` and `kwargs` are valid pointers to a
        // callable, a tuple and a dict, and `PyObject_Call` returns a new
        // owned reference on success, or NULL with an exception set on
        // failure.
        unsafe {
            ffi::PyObject_Call(function.as_ptr(), self.as_ptr(), kwargs.as_ptr())
                .assume_owned_or_err(function.py())
        }
    }

    #[inline]
    fn call_positional(
        self,
        function: Borrowed<'_, 'py, PyAny>,
        _: private::Token,
    ) -> PyResult<Bound<'py, PyAny>> {
        // SAFETY: `function` and `self` are valid pointers to a callable and
        // a tuple, NULL is documented as a valid value for kwargs, and
        // `PyObject_Call` returns a new owned reference on success, or NULL
        // with an exception set on failure.
        unsafe {
            ffi::PyObject_Call(function.as_ptr(), self.as_ptr(), core::ptr::null_mut())
                .assume_owned_or_err(function.py())
        }
    }
}

#[cfg(test)]
#[cfg(feature = "macros")]
mod tests {
    use crate::{
        Py, pyfunction,
        types::{PyDict, PyTuple},
    };

    #[pyfunction(signature = (*args, **kwargs), crate = "crate")]
    fn args_kwargs(
        args: Py<PyTuple>,
        kwargs: Option<Py<PyDict>>,
    ) -> (Py<PyTuple>, Option<Py<PyDict>>) {
        (args, kwargs)
    }

    #[test]
    fn test_call_empty_arguments() {
        use crate::{
            Python, intern,
            types::{IntoPyDict, PyAnyMethods},
        };

        Python::attach(|py| {
            let f = py.eval(c"lambda *, value=0: value", None, None).unwrap();
            assert_eq!(f.call1(()).unwrap().extract::<i32>().unwrap(), 0);
            let kwargs = [("value", 7)].into_py_dict(py).unwrap();
            assert_eq!(
                f.call((), Some(&kwargs)).unwrap().extract::<i32>().unwrap(),
                7
            );

            let receiver = py
                .eval(
                    c"type('Receiver', (), {'f': lambda self: 42, 'bound': [].__len__})()",
                    None,
                    None,
                )
                .unwrap();
            assert_eq!(
                receiver
                    .call_method1(intern!(py, "f"), ())
                    .unwrap()
                    .extract::<i32>()
                    .unwrap(),
                42
            );
            assert_eq!(
                receiver
                    .call_method1(intern!(py, "bound"), ())
                    .unwrap()
                    .extract::<i32>()
                    .unwrap(),
                0
            );
        });
    }

    #[test]
    fn test_call() {
        use crate::{
            Py, Python,
            types::{IntoPyDict, PyAnyMethods, PyDict, PyTuple},
            wrap_pyfunction,
        };

        Python::attach(|py| {
            let f = wrap_pyfunction!(args_kwargs, py).unwrap();

            let args = PyTuple::new(py, [1, 2, 3]).unwrap();
            let kwargs = &[("foo", 1), ("bar", 2)].into_py_dict(py).unwrap();

            macro_rules! check_call {
                ($args:expr, $kwargs:expr) => {
                    let (a, k): (Py<PyTuple>, Py<PyDict>) = f
                        .call(args.clone(), Some(kwargs))
                        .unwrap()
                        .extract()
                        .unwrap();
                    assert!(a.is(&args));
                    assert!(k.is(kwargs));
                };
            }

            // Bound<'py, PyTuple>
            check_call!(args.clone(), kwargs);

            // &Bound<'py, PyTuple>
            check_call!(&args, kwargs);

            // Py<PyTuple>
            check_call!(args.clone().unbind(), kwargs);

            // &Py<PyTuple>
            check_call!(&args.as_unbound(), kwargs);

            // Borrowed<'_, '_, PyTuple>
            check_call!(args.as_borrowed(), kwargs);
        })
    }

    #[test]
    fn test_call_positional() {
        use crate::{
            Py, Python,
            types::{PyAnyMethods, PyNone, PyTuple},
            wrap_pyfunction,
        };

        Python::attach(|py| {
            let f = wrap_pyfunction!(args_kwargs, py).unwrap();

            let args = PyTuple::new(py, [1, 2, 3]).unwrap();

            macro_rules! check_call {
                ($args:expr, $kwargs:expr) => {
                    let (a, k): (Py<PyTuple>, Py<PyNone>) =
                        f.call1(args.clone()).unwrap().extract().unwrap();
                    assert!(a.is(&args));
                    assert!(k.is_none(py));
                };
            }

            // Bound<'py, PyTuple>
            check_call!(args.clone(), kwargs);

            // &Bound<'py, PyTuple>
            check_call!(&args, kwargs);

            // Py<PyTuple>
            check_call!(args.clone().unbind(), kwargs);

            // &Py<PyTuple>
            check_call!(args.as_unbound(), kwargs);

            // Borrowed<'_, '_, PyTuple>
            check_call!(args.as_borrowed(), kwargs);
        })
    }
}
