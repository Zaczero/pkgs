// TODO https://github.com/PyO3/pyo3/issues/5487
#![allow(clippy::undocumented_unsafe_blocks)]

//! Contains initialization utilities for `#[pyclass]`.
use crate::ffi_ptr_ext::FfiPtrExt;
use crate::impl_::pyclass::{PyClassBaseType, PyClassImpl};
use crate::impl_::pyclass_init::PyNativeTypeInitializer;
use crate::internal::pyclass_init::PyObjectInit;
use crate::pycell::impl_::PyClassObjectLayout;
use crate::{Bound, PyClass, PyResult, Python, ffi};
use crate::{ffi::PyTypeObject, pycell::impl_::PyClassObjectContents};
use core::marker::PhantomData;

/// Initializer for our `#[pyclass]` system.
///
/// You can use this type to initialize complicatedly nested `#[pyclass]`.
///
/// # Examples
///
/// ```
/// # use pyo3::prelude::*;
/// # use pyo3::py_run;
/// #[pyclass(subclass)]
/// struct BaseClass {
///     #[pyo3(get)]
///     basename: &'static str,
/// }
/// #[pyclass(extends=BaseClass, subclass)]
/// struct SubClass {
///     #[pyo3(get)]
///     subname: &'static str,
/// }
/// #[pyclass(extends=SubClass)]
/// struct SubSubClass {
///     #[pyo3(get)]
///     subsubname: &'static str,
/// }
///
/// #[pymethods]
/// impl SubSubClass {
///     #[new]
///     fn new() -> PyClassInitializer<Self> {
///         PyClassInitializer::from(BaseClass { basename: "base" })
///             .add_subclass(SubClass { subname: "sub" })
///             .add_subclass(SubSubClass {
///                 subsubname: "subsub",
///             })
///     }
/// }
/// Python::attach(|py| {
///     let typeobj = py.get_type::<SubSubClass>();
///     let sub_sub_class = typeobj.call((), None).unwrap();
///     py_run!(
///         py,
///         sub_sub_class,
///         r#"
///  assert sub_sub_class.basename == 'base'
///  assert sub_sub_class.subname == 'sub'
///  assert sub_sub_class.subsubname == 'subsub'"#
///     );
/// });
/// ```
pub struct PyClassInitializer<T: PyClass> {
    init: T,
    super_init: <T::BaseType as PyClassBaseType>::Initializer,
}

impl<T: PyClass> PyClassInitializer<T> {
    /// Constructs a new initializer from value `T` and base class' initializer.
    ///
    /// It is recommended to use `add_subclass` instead of this method for most usage.
    #[track_caller]
    #[inline]
    pub fn new(init: T, super_init: <T::BaseType as PyClassBaseType>::Initializer) -> Self {
        Self { init, super_init }
    }

    /// Constructs a new initializer from an initializer for the base class.
    ///
    /// # Examples
    /// ```
    /// use pyo3::prelude::*;
    ///
    /// #[pyclass(subclass)]
    /// struct BaseClass {
    ///     #[pyo3(get)]
    ///     value: i32,
    /// }
    ///
    /// impl BaseClass {
    ///     fn new(value: i32) -> PyResult<Self> {
    ///         Ok(Self { value })
    ///     }
    /// }
    ///
    /// #[pyclass(extends=BaseClass)]
    /// struct SubClass {}
    ///
    /// #[pymethods]
    /// impl SubClass {
    ///     #[new]
    ///     fn new(value: i32) -> PyResult<PyClassInitializer<Self>> {
    ///         let base_init = PyClassInitializer::from(BaseClass::new(value)?);
    ///         Ok(base_init.add_subclass(SubClass {}))
    ///     }
    /// }
    ///
    /// fn main() -> PyResult<()> {
    ///     Python::attach(|py| {
    ///         let m = PyModule::new(py, "example")?;
    ///         m.add_class::<SubClass>()?;
    ///         m.add_class::<BaseClass>()?;
    ///
    ///         let instance = m.getattr("SubClass")?.call1((92,))?;
    ///
    ///         // `SubClass` does not have a `value` attribute, but `BaseClass` does.
    ///         let n = instance.getattr("value")?.extract::<i32>()?;
    ///         assert_eq!(n, 92);
    ///
    ///         Ok(())
    ///     })
    /// }
    /// ```
    #[track_caller]
    #[inline]
    pub fn add_subclass<S>(self, subclass_value: S) -> PyClassInitializer<S>
    where
        T: PyClassBaseType<Initializer = Self>,
        S: PyClass<BaseType = T>,
    {
        PyClassInitializer::new(subclass_value, self)
    }

    /// Creates a new class object and initializes it.
    pub(crate) fn create_class_object(self, py: Python<'_>) -> PyResult<Bound<'_, T>>
    where
        T: PyClass,
    {
        unsafe { self.create_class_object_of_type::<true>(py, T::type_object_raw(py)) }
    }

    /// Creates a new class object and initializes it given a typeobject `subtype`.
    ///
    /// # Safety
    /// `subtype` must be a valid pointer to the type object of T or a subclass.
    /// When `COMPLETE` is false, the caller must finish the remaining Rust
    /// subclass initializers before publishing the object or restoring GC tracking.
    pub(crate) unsafe fn create_class_object_of_type<const COMPLETE: bool>(
        self,
        py: Python<'_>,
        target_type: *mut crate::ffi::PyTypeObject,
    ) -> PyResult<Bound<'_, T>>
    where
        T: PyClass,
    {
        #[derive(Clone, Copy)]
        enum TrackState {
            AlreadyTracked,
            NeedsTrack,
            CheckIfTracked,
        }

        let (obj, track_state) = if <T::BaseType as PyClassBaseType>::IS_PYANY {
            #[cfg(not(Py_3_13))]
            let use_fast_alloc = !eagerly_created_dict_possible::<T>(py);
            #[cfg(Py_3_13)]
            let use_fast_alloc = true;

            if use_fast_alloc {
                let is_exact_type =
                    !T::IS_BASETYPE || core::ptr::eq(target_type, T::type_object_raw(py));
                if is_exact_type {
                    if T::HAS_FREELIST {
                        if let Some(reused) = T::pop_freelist(py) {
                            // SAFETY: `reused` is an exclusively owned, untracked allocation of exact type `T`.
                            unsafe { ffi::PyObject_Init(reused.as_ptr(), target_type) };
                            (reused.as_ptr(), TrackState::NeedsTrack)
                        } else {
                            (
                                unsafe { alloc_exact_pyany(py, target_type)? },
                                TrackState::AlreadyTracked,
                            )
                        }
                    } else {
                        (
                            unsafe { alloc_exact_pyany(py, target_type)? },
                            TrackState::AlreadyTracked,
                        )
                    }
                } else if unsafe {
                    ffi::PyType_HasFeature(target_type, ffi::Py_TPFLAGS_IS_ABSTRACT)
                } != 0
                {
                    // Abstract Python subclass: delegate to `object_new` for its exact TypeError message.
                    (
                        unsafe { self.super_init.into_new_object(py, target_type)? },
                        TrackState::AlreadyTracked,
                    )
                } else {
                    let tp_alloc = unsafe {
                        crate::internal::get_slot::get_slot(
                            target_type,
                            crate::internal::get_slot::TP_ALLOC,
                        )
                    }
                    .ok_or_else(|| crate::exceptions::PyTypeError::new_err("type without tp_alloc"))?;
                    let obj = unsafe { tp_alloc(target_type, 0) };
                    if obj.is_null() {
                        return Err(crate::PyErr::fetch(py));
                    }
                    (obj, TrackState::AlreadyTracked)
                }
            } else {
                (
                    unsafe { self.super_init.into_new_object(py, target_type)? },
                    TrackState::CheckIfTracked,
                )
            }
        } else {
            (
                unsafe { self.super_init.into_new_object(py, target_type)? },
                TrackState::CheckIfTracked,
            )
        };

        // SAFETY: `obj` is constructed using `T::Layout` but has not been initialized yet
        let contents = unsafe { <T as PyClassImpl>::Layout::contents_uninit(obj) };

        let new_contents = PyClassObjectContents::new(self.init);

        // CPython 3.11 and 3.12 eagerly create the instance dict for types with a nonzero
        // `tp_dictoffset` in `_PyObject_InitializeDict`, storing an owned reference in
        // the `__dict__` slot, which lives inside `contents`. Carry that value over
        // instead of clobbering it below, otherwise it leaks. Python 3.13 returned to
        // creating the instance dict lazily
        //
        // The condition is `not(Py_3_13)` rather than `all(Py_3_11, not(Py_3_13))`
        // because an abi3 build with a lower minimum version can still run on 3.11 and
        // 3.12; on 3.10 and older this is a harmless no-op (the slot is always null
        // there).
        #[cfg(not(Py_3_13))]
        let new_contents = {
            let mut new_contents = new_contents;
            if eagerly_created_dict_possible::<T>(py) {
                // SAFETY: `tp_alloc` zero-initializes the object, so the slot contains either
                // zeroes (a valid empty slot value) or a valid owned pointer stored by the base
                // `tp_new` through the type's `tp_dictoffset`.
                unsafe {
                    let contents_ptr = (*contents).as_mut_ptr();
                    let dict_ptr = &raw const (*contents_ptr).dict;
                    new_contents.dict = core::ptr::read(dict_ptr);
                }
            }
            new_contents
        };

        // SAFETY: `contents` is a non-null pointer to the space allocated for our
        // `PyClassObjectContents` (either statically in Rust or dynamically by Python)
        unsafe { (*contents).write(new_contents) };

        // Reused storage is untracked. Only the outermost initializer can
        // restore tracking after all Rust bases and the complete subtype exist.
        if COMPLETE && T::HAS_FREELIST {
            match track_state {
                TrackState::AlreadyTracked => {}
                TrackState::NeedsTrack => {
                    // SAFETY: `obj` came untracked from `T`'s freelist and is now fully initialized.
                    unsafe { ffi::PyObject_GC_Track(obj.cast()) };
                }
                TrackState::CheckIfTracked => {
                    // SAFETY: the object is initialized; fresh/native allocations may
                    // already be tracked, while cache hits require tracking here.
                    if unsafe { ffi::PyObject_GC_IsTracked(obj) } == 0 {
                        unsafe { ffi::PyObject_GC_Track(obj.cast()) };
                    }
                }
            }
        }

        // SAFETY: T and its Rust bases are initialized. A base initializer only
        // transfers this temporary owner back to the enclosing initializer.
        Ok(unsafe { obj.assume_owned(py).cast_into_unchecked() })
    }
}

/// Allocates a fresh instance of an exact `PyAny`-based `#[pyclass]` directly via
/// `PyType_GenericAlloc` on CPython (or `tp_alloc` on alternative interpreters).
#[inline]
unsafe fn alloc_exact_pyany(
    py: Python<'_>,
    target_type: *mut PyTypeObject,
) -> PyResult<*mut ffi::PyObject> {
    #[cfg(not(any(PyPy, GraalPy, RustPython)))]
    let obj = unsafe { ffi::PyType_GenericAlloc(target_type, 0) };
    #[cfg(any(PyPy, GraalPy, RustPython))]
    let obj = {
        let tp_alloc = unsafe {
            crate::internal::get_slot::get_slot(target_type, crate::internal::get_slot::TP_ALLOC)
        }
        .ok_or_else(|| crate::exceptions::PyTypeError::new_err("type without tp_alloc"))?;
        unsafe { tp_alloc(target_type, 0) }
    };
    if obj.is_null() {
        Err(crate::PyErr::fetch(py))
    } else {
        Ok(obj)
    }
}

/// Whether the running interpreter may have eagerly created an instance dict for `T`
/// during `tp_new` (CPython 3.11 and 3.12 only).
///
/// For native builds the compile-time `not(Py_3_13)` gate at the call site is exact; abi3
/// builds with a minimum version below 3.13 must check the interpreter version at runtime
#[cfg(not(Py_3_13))]
#[inline]
fn eagerly_created_dict_possible<T: PyClassImpl>(py: Python<'_>) -> bool {
    if core::mem::size_of::<T::Dict>() == 0 {
        return false;
    }
    cfg_select! {
        Py_LIMITED_API => {
            use crate::sync::PyOnceLock;
            static IS_PYTHON_3_11_OR_3_12: PyOnceLock<bool> = PyOnceLock::new();
            *IS_PYTHON_3_11_OR_3_12.get_or_init(py, || {
                let version_info = py.version_info();
                matches!((version_info.major, version_info.minor), (3, 11) | (3, 12))
            })
        }
        not(Py_LIMITED_API) => {
            let _ = py;
            cfg!(Py_3_11)
        }
    }
}

impl<T: PyClass> PyObjectInit<T> for PyClassInitializer<T> {
    unsafe fn into_new_object(
        self,
        py: Python<'_>,
        subtype: *mut PyTypeObject,
    ) -> PyResult<*mut ffi::PyObject> {
        // SAFETY: the enclosing initializer finishes the concrete Rust subtype.
        unsafe {
            self.create_class_object_of_type::<false>(py, subtype)
                .map(Bound::into_ptr)
        }
    }
}

impl<T> From<T> for PyClassInitializer<T>
where
    T: PyClass,
    T::BaseType: PyClassBaseType<Initializer = PyNativeTypeInitializer<T::BaseType>>,
{
    #[inline]
    fn from(value: T) -> PyClassInitializer<T> {
        Self::new(value, PyNativeTypeInitializer(PhantomData))
    }
}

impl<S, B> From<(S, B)> for PyClassInitializer<S>
where
    S: PyClass<BaseType = B>,
    B: PyClass + PyClassBaseType<Initializer = PyClassInitializer<B>>,
    B::BaseType: PyClassBaseType<Initializer = PyNativeTypeInitializer<B::BaseType>>,
{
    #[track_caller]
    #[inline]
    fn from(sub_and_base: (S, B)) -> PyClassInitializer<S> {
        let (sub, base) = sub_and_base;
        PyClassInitializer::from(base).add_subclass(sub)
    }
}
