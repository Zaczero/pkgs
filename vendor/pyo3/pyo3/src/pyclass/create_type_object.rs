// TODO https://github.com/PyO3/pyo3/issues/5487
#![allow(clippy::undocumented_unsafe_blocks)]

use crate::internal::get_slot::{TP_CLEAR, get_slot};
use crate::platform::collections::HashMap;
use crate::platform::prelude::*;
#[cfg(not(Py_3_10))]
use crate::types::typeobject::PyTypeMethods;
use crate::{
    Py, PyClass, PyResult, PyTypeInfo, Python, ffi,
    ffi_ptr_ext::FfiPtrExt,
    impl_::{
        pyclass::{
            PyClassBaseType, PyClassImpl, PyClassItemsIter, PyObjectOffset,
            assign_sequence_item_from_mapping, get_sequence_item_from_mapping, tp_dealloc,
        },
        pymethods::{
            Deleter, PyDeleterDef, PyGetterDef, PyMethodDefType, PySetterDef, Setter,
            synthesized_clear, tp_traverse, tp_traverse_type_and_dict, tp_traverse_type_only,
        },
        trampoline::trampoline,
    },
    pycell::impl_::PyClassObjectLayout,
    types::PyType,
};

use core::{
    ffi::CStr,
    ffi::{c_int, c_ulong, c_void},
    ptr::{self, NonNull},
};

use alloc::ffi::CString;

pub(crate) struct PyClassTypeObject {
    pub type_object: Py<PyType>,
    pub is_immutable_type: bool,
    #[expect(
        dead_code,
        reason = "this is just storage that must live as long as the type object"
    )]
    getset_defs: Vec<Box<SetterDeleterCombination>>,
}

pub(crate) fn create_type_object<T>(py: Python<'_>) -> PyResult<PyClassTypeObject>
where
    T: PyClass,
{
    // Written this way to monomorphize the majority of the logic.
    #[expect(clippy::too_many_arguments)]
    unsafe fn inner(
        py: Python<'_>,
        base: *mut ffi::PyTypeObject,
        tp_dealloc: ffi::destructor,
        tp_traverse: ffi::traverseproc,
        synthesized_clear: ffi::inquiry,
        is_mapping: bool,
        is_sequence: bool,
        is_immutable_type: bool,
        doc: &'static CStr,
        dict_offset: Option<PyObjectOffset>,
        weaklist_offset: Option<PyObjectOffset>,
        is_basetype: bool,
        items_iter: PyClassItemsIter,
        name: &'static str,
        module: Option<&'static str>,
        basicsize: ffi::Py_ssize_t,
    ) -> PyResult<PyClassTypeObject> {
        unsafe {
            PyTypeBuilder {
                slots: Vec::new(),
                method_defs: Vec::new(),
                member_defs: Vec::new(),
                getset_builders: HashMap::new(),
                #[cfg(all(not(Py_LIMITED_API), not(Py_3_10)))]
                cleanup: Vec::new(),
                tp_base: base,
                tp_dealloc,
                tp_traverse,
                synthesized_clear,
                is_mapping,
                is_sequence,
                is_immutable_type,
                has_new: false,
                has_init: false,
                tp_vectorcall: None,
                has_getitem: false,
                has_setitem: false,
                has_clear: false,
                dict_offset: None,
                class_flags: ffi::Py_TPFLAGS_DEFAULT | ffi::Py_TPFLAGS_HAVE_GC,
            }
            .type_doc(doc)
            .offsets(dict_offset, weaklist_offset)
            .set_is_basetype(is_basetype)
            .class_items(items_iter)
            .build(py, name, module, basicsize)
        }
    }

    let tp_traverse_fn: ffi::traverseproc =
        if <T::BaseType as PyClassBaseType>::IS_PYANY && !T::HAS_TRAVERSE {
            if core::mem::size_of::<T::Dict>() == 0 {
                tp_traverse_type_only
            } else {
                tp_traverse_type_and_dict::<T>
            }
        } else {
            tp_traverse::<T>
        };

    unsafe {
        inner(
            py,
            T::BaseType::type_object_raw(py),
            tp_dealloc::<T>,
            tp_traverse_fn,
            synthesized_clear::<T>,
            T::IS_MAPPING,
            T::IS_SEQUENCE,
            T::IS_IMMUTABLE_TYPE,
            T::DOC,
            T::dict_offset(),
            T::weaklist_offset(),
            T::IS_BASETYPE,
            T::items_iter(),
            <T as PyClass>::NAME,
            <T as PyClassImpl>::MODULE,
            <T as PyClassImpl>::Layout::BASIC_SIZE,
        )
    }
}

#[cfg(all(not(Py_LIMITED_API), not(Py_3_10)))]
type PyTypeBuilderCleanup = Box<dyn Fn(&PyTypeBuilder, *mut ffi::PyTypeObject)>;

struct PyTypeBuilder {
    slots: Vec<ffi::PyType_Slot>,
    method_defs: Vec<ffi::PyMethodDef>,
    member_defs: Vec<ffi::PyMemberDef>,
    getset_builders: HashMap<&'static CStr, GetSetDefBuilder>,
    /// Used to patch the type objects for the things there's no
    /// PyType_FromSpec API for... there's no reason this should work,
    /// except for that it does and we have tests.
    #[cfg(all(not(Py_LIMITED_API), not(Py_3_10)))]
    cleanup: Vec<PyTypeBuilderCleanup>,
    tp_base: *mut ffi::PyTypeObject,
    tp_dealloc: ffi::destructor,
    tp_traverse: ffi::traverseproc,
    /// `tp_clear` to install when the class defines no `__clear__` of its own
    synthesized_clear: ffi::inquiry,
    is_mapping: bool,
    is_sequence: bool,
    is_immutable_type: bool,
    has_new: bool,
    has_init: bool,
    tp_vectorcall: Option<ffi::vectorcallfunc>,
    has_getitem: bool,
    has_setitem: bool,
    has_clear: bool,
    dict_offset: Option<PyObjectOffset>,
    class_flags: c_ulong,
}

impl PyTypeBuilder {
    /// # Safety
    /// The given pointer must be valid for the given slot
    unsafe fn push_slot(&mut self, slot: c_int, pfunc: *mut c_void) {
        if slot == crate::impl_::pymethods::PY_SKIP_SLOT {
            return;
        }
        if slot == crate::impl_::pymethods::PY_TP_VECTORCALL_SLOT {
            if !pfunc.is_null() {
                // SAFETY: `PY_TP_VECTORCALL_SLOT` always carries a `ffi::vectorcallfunc` pointer.
                self.tp_vectorcall = Some(unsafe { core::mem::transmute(pfunc) });
            }
            return;
        }
        match slot {
            ffi::Py_tp_new => self.has_new = true,
            ffi::Py_tp_init => self.has_init = true,
            ffi::Py_mp_subscript => self.has_getitem = true,
            ffi::Py_mp_ass_subscript => self.has_setitem = true,
            ffi::Py_tp_clear => self.has_clear = true,
            _ => {}
        }

        self.slots.push(ffi::PyType_Slot { slot, pfunc });
    }

    /// # Safety
    /// It is the caller's responsibility that `data` is of the correct type for the given slot.
    unsafe fn push_raw_vec_slot<T>(&mut self, slot: c_int, mut data: Vec<T>) {
        if !data.is_empty() {
            // Python expects a zeroed entry to mark the end of the defs
            unsafe {
                data.push(core::mem::zeroed());
                self.push_slot(slot, Box::into_raw(data.into_boxed_slice()) as *mut c_void);
            }
        }
    }

    fn pymethod_def(&mut self, def: &PyMethodDefType) {
        match def {
            PyMethodDefType::Getter(getter) => self
                .getset_builders
                .entry(getter.name)
                .or_default()
                .add_getter(getter),
            PyMethodDefType::Setter(setter) => self
                .getset_builders
                .entry(setter.name)
                .or_default()
                .add_setter(setter),
            PyMethodDefType::Deleter(deleter) => self
                .getset_builders
                .entry(deleter.name)
                .or_default()
                .add_deleter(deleter),
            PyMethodDefType::Method(def) => self.method_defs.push(def.into_raw()),
            // These class attributes are added after the type gets created by LazyStaticType.
            // If a classattr shadows `__init__` or `__new__`, suppress `tp_vectorcall`.
            PyMethodDefType::ClassAttribute(attr) => {
                if attr.name == c"__init__" || attr.name == c"__new__" {
                    self.has_init = true;
                }
            }
            PyMethodDefType::StructMember(def) => self.member_defs.push(*def),
        }
    }

    fn finalize_methods_and_properties(&mut self) -> Vec<Box<SetterDeleterCombination>> {
        let method_defs: Vec<pyo3_ffi::PyMethodDef> = core::mem::take(&mut self.method_defs);
        // Safety: Py_tp_methods expects a raw vec of PyMethodDef
        unsafe { self.push_raw_vec_slot(ffi::Py_tp_methods, method_defs) };

        let member_defs = core::mem::take(&mut self.member_defs);
        // Safety: Py_tp_members expects a raw vec of PyMemberDef
        unsafe { self.push_raw_vec_slot(ffi::Py_tp_members, member_defs) };

        let mut getset_destructors = Vec::new();

        #[allow(unused_mut, reason = "not modified on PyPy")]
        let mut property_defs: Vec<_> = self
            .getset_builders
            .iter()
            .map(|(name, builder)| {
                let (def, destructor) = builder.as_get_set_def(name);
                if let Some(destructor) = destructor {
                    getset_destructors.push(destructor);
                }
                def
            })
            .collect();

        // PyPy automatically adds __dict__ getter / setter.
        #[cfg(not(PyPy))]
        // Supported on unlimited API for all versions, and on 3.9+ for limited API
        if let Some(dict_offset) = self.dict_offset {
            let get_dict;
            let closure;
            // PyObject_GenericGetDict not in the limited API until Python 3.10.
            #[cfg(any(not(Py_LIMITED_API), Py_3_10))]
            {
                let _ = dict_offset;
                get_dict = ffi::PyObject_GenericGetDict;
                closure = ptr::null_mut();
            }

            // ... so we write a basic implementation ourselves
            #[cfg(not(any(not(Py_LIMITED_API), Py_3_10)))]
            {
                extern "C" fn get_dict_impl(
                    object: *mut ffi::PyObject,
                    closure: *mut c_void,
                ) -> *mut ffi::PyObject {
                    unsafe {
                        trampoline(|_| {
                            let dict_offset = closure as ffi::Py_ssize_t;
                            // we don't support negative dict_offset here; PyO3 doesn't set it negative
                            assert!(dict_offset > 0);
                            let dict_ptr =
                                object.byte_offset(dict_offset).cast::<*mut ffi::PyObject>();
                            if (*dict_ptr).is_null() {
                                core::ptr::write(dict_ptr, ffi::PyDict_New());
                            }
                            Ok(ffi::compat::Py_XNewRef(*dict_ptr))
                        })
                    }
                }

                get_dict = get_dict_impl;
                let PyObjectOffset::Absolute(offset) = dict_offset;
                closure = offset as _;
            }

            property_defs.push(ffi::PyGetSetDef {
                name: c"__dict__".as_ptr(),
                get: Some(get_dict),
                set: Some(ffi::PyObject_GenericSetDict),
                doc: ptr::null(),
                closure,
            });
        }

        // Safety: Py_tp_getset expects a raw vec of PyGetSetDef
        unsafe { self.push_raw_vec_slot(ffi::Py_tp_getset, property_defs) };

        // If mapping methods implemented, define sequence methods get implemented too.
        // CPython does the same for Python `class` statements.

        // Only explicit sequences move mp_length to sq_length below. The slot
        // adapters account for CPython normalizing negative indices in that case.

        // Don't add these methods for "pure" mappings.

        if !self.is_mapping && self.has_getitem {
            // Safety: This is the correct slot type for Py_sq_item
            unsafe {
                self.push_slot(
                    ffi::Py_sq_item,
                    get_sequence_item_from_mapping as *mut c_void,
                )
            }
        }

        if !self.is_mapping && self.has_setitem {
            // Safety: This is the correct slot type for Py_sq_ass_item
            unsafe {
                self.push_slot(
                    ffi::Py_sq_ass_item,
                    assign_sequence_item_from_mapping as *mut c_void,
                )
            }
        }

        getset_destructors
    }

    fn set_is_basetype(mut self, is_basetype: bool) -> Self {
        if is_basetype {
            self.class_flags |= ffi::Py_TPFLAGS_BASETYPE;
        }
        self
    }

    /// # Safety
    /// All slots in the PyClassItemsIter should be correct
    unsafe fn class_items(mut self, iter: PyClassItemsIter) -> Self {
        for items in iter {
            for slot in items.slots {
                unsafe { self.push_slot(slot.slot, slot.pfunc) };
            }
            for method in items.methods {
                self.pymethod_def(method);
            }
        }
        self
    }

    fn type_doc(mut self, type_doc: &'static CStr) -> Self {
        if !type_doc.is_empty() {
            unsafe { self.push_slot(ffi::Py_tp_doc, type_doc.as_ptr() as *mut c_void) }

            #[cfg(all(not(Py_LIMITED_API), not(Py_3_10)))]
            {
                // Until CPython 3.10, tp_doc was treated specially for
                // heap-types, and it removed the text_signature value from it.
                // We go in after the fact and replace tp_doc with something
                // that _does_ include the text_signature value!
                self.cleanup
                    .push(Box::new(move |_self, type_object| unsafe {
                        ffi::PyObject_Free((*type_object).tp_doc as _);

                        let slice = type_doc.to_bytes_with_nul();
                        let data = ffi::PyMem_Malloc(slice.len());
                        data.copy_from(slice.as_ptr() as _, slice.len());
                        (*type_object).tp_doc = data as _;
                    }))
            }
        }
        self
    }

    fn offsets(
        mut self,
        dict_offset: Option<PyObjectOffset>,
        #[allow(unused_variables)] weaklist_offset: Option<PyObjectOffset>,
    ) -> Self {
        self.dict_offset = dict_offset;

        {
            #[inline(always)]
            fn offset_def(name: &'static CStr, offset: PyObjectOffset) -> ffi::PyMemberDef {
                let (offset, flags) = match offset {
                    PyObjectOffset::Absolute(offset) => (offset, ffi::Py_READONLY),
                    #[cfg(Py_3_12)]
                    PyObjectOffset::Relative(offset) => {
                        (offset, ffi::Py_READONLY | ffi::Py_RELATIVE_OFFSET)
                    }
                };
                ffi::PyMemberDef {
                    name: name.as_ptr().cast(),
                    type_code: ffi::Py_T_PYSSIZET,
                    offset,
                    flags,
                    doc: core::ptr::null_mut(),
                }
            }

            // __dict__ support
            if let Some(dict_offset) = dict_offset {
                self.member_defs
                    .push(offset_def(c"__dictoffset__", dict_offset));
            }

            // weakref support
            if let Some(weaklist_offset) = weaklist_offset {
                self.member_defs
                    .push(offset_def(c"__weaklistoffset__", weaklist_offset));
            }
        }

        self
    }

    fn build(
        mut self,
        py: Python<'_>,
        name: &'static str,
        module_name: Option<&'static str>,
        basicsize: ffi::Py_ssize_t,
    ) -> PyResult<PyClassTypeObject> {
        // `c_ulong` and `c_uint` have the same size
        // on some platforms (like windows)
        #![allow(clippy::useless_conversion)]

        let getset_defs = self.finalize_methods_and_properties();

        unsafe { self.push_slot(ffi::Py_tp_base, self.tp_base as *mut c_void) }

        if !self.has_new {
            #[cfg(not(Py_3_10))]
            {
                // Safety: This is the correct slot type for Py_tp_new
                unsafe { self.push_slot(ffi::Py_tp_new, no_constructor_defined as *mut c_void) }
            }
            #[cfg(Py_3_10)]
            {
                self.class_flags |= ffi::Py_TPFLAGS_DISALLOW_INSTANTIATION;
            }
        }

        unsafe { self.push_slot(ffi::Py_tp_dealloc, self.tp_dealloc as *mut c_void) }
        unsafe { self.push_slot(ffi::Py_tp_traverse, self.tp_traverse as *mut c_void) }

        // We may need to install a `tp_clear` if this type didn't define one:
        if !self.has_clear {
            if self.dict_offset.is_some() {
                // (1) if this type is `#[pyclass(dict)]`, to support clearing the dict
                // SAFETY: This is the correct slot type for Py_tp_clear
                unsafe { self.push_slot(ffi::Py_tp_clear, self.synthesized_clear as *mut c_void) }
            } else if let Some(base_clear) =
                // SAFETY: `self.tp_base` is known to be a valid pointer to a PyTypeObject
                unsafe { get_slot(self.tp_base, TP_CLEAR) }
            {
                // (2) if the base has a tp_clear, to support clearing the base's fields.
                //
                // (CPython only inherits the base clear in subclasses if the subclass
                // doesn't define any of `Py_TPFLAGS_HAVE_GC`, `tp_traverse`, or `tp_clear`
                // itself, but `#[pyclass]` types always have GC and `tp_traverse` set
                // so this inheritance doesn't happen automatically.)

                // SAFETY: This is the correct slot type for Py_tp_clear
                unsafe { self.push_slot(ffi::Py_tp_clear, base_clear as *mut c_void) }
            }
        }

        // For sequences, implement sq_length instead of mp_length
        if self.is_sequence {
            for slot in &mut self.slots {
                if slot.slot == ffi::Py_mp_length {
                    slot.slot = ffi::Py_sq_length;
                }
            }
        }

        // Add empty sentinel at the end
        // Safety: python expects this empty slot
        unsafe { self.push_slot(0, ptr::null_mut::<c_void>()) }

        let class_name = py_class_qualified_name(module_name, name)?;
        let flags = ffi::Py_TPFLAGS_DEFAULT | self.class_flags;

        // Install `tp_vectorcall` ONLY for `immutable_type` classes with `#[new]`, no custom
        // `tp_init`, and a base whose `tp_init` is `object_init` (or NULL). Because CPython's
        // `update_one_slot` does not clear `tp_vectorcall` when `__new__`/`__init__` are
        // mutated on a mutable type, immutability is a soundness requirement here.
        #[cfg(any(
            Py_3_15,
            all(
                Py_3_10,
                not(Py_LIMITED_API),
                not(any(PyPy, GraalPy, RustPython))
            )
        ))]
        let vectorcall_to_install =
            if self.is_immutable_type && self.has_new && !self.has_init {
                let base_init = unsafe { get_slot(self.tp_base, crate::internal::get_slot::TP_INIT) };
                let object_init = unsafe {
                    get_slot(
                        &raw mut ffi::PyBaseObject_Type,
                        crate::internal::get_slot::TP_INIT,
                    )
                };
                let base_has_default_init = match (base_init, object_init) {
                    (None, _) => true,
                    (Some(a), Some(b)) => core::ptr::fn_addr_eq(a, b),
                    (Some(_), None) => false,
                };
                if base_has_default_init {
                    self.tp_vectorcall
                } else {
                    None
                }
            } else {
                None
            };

        #[cfg(Py_3_15)]
        let type_object = {
            let mut slots = [ffi::PySlot_END(); 6];
            let mut idx = 0;
            slots[idx] = ffi::PySlot_DATA(ffi::Py_tp_name, class_name.as_ptr() as *mut c_void);
            idx += 1;
            slots[idx] = ffi::PySlot_UINT64(ffi::Py_tp_flags, flags.into());
            idx += 1;
            slots[idx] =
                ffi::PySlot_DATA(ffi::Py_tp_slots, self.slots.as_mut_ptr().cast::<c_void>());
            idx += 1;
            if let Some(vectorcall) = vectorcall_to_install {
                // SAFETY: `vectorcall` is a valid `ffi::vectorcallfunc` for `Py_tp_vectorcall`.
                slots[idx] = unsafe { ffi::PySlot_FUNC(ffi::Py_tp_vectorcall, vectorcall as *mut c_void) };
                idx += 1;
            }
            match basicsize {
                1.. => {
                    slots[idx] = ffi::PySlot_SIZE(ffi::Py_tp_basicsize, basicsize);
                }
                // zero size; don't set the slot at all, the VM will use the parent size
                //
                // This can *ONLY* be hit on the variable-sized case with a rust ZST,
                // as a fully-sized case will always have size at least equal to `PyObject`
                0 => {}
                ..0 => {
                    slots[idx] = ffi::PySlot_SIZE(ffi::Py_tp_extra_basicsize, -basicsize);
                }
            }

            // SAFETY: We've correctly setup the slots array at this point.
            // The FFI call is known to return a new type object or null on error.
            unsafe {
                ffi::PyType_FromSlots(slots.as_mut_ptr())
                    .assume_owned_or_err(py)?
                    .cast_into_unchecked::<PyType>()
            }
        };

        #[cfg(not(Py_3_15))]
        let type_object = {
            let mut spec = ffi::PyType_Spec {
                name: class_name.as_ptr() as _,
                basicsize: basicsize as c_int,
                itemsize: 0,
                flags: flags.try_into().unwrap(),
                slots: self.slots.as_mut_ptr(),
            };

            // SAFETY: We've correctly setup the PyType_Spec at this point.
            // The FFI call is known to return a new type object or null on error.
            let ty = unsafe {
                ffi::PyType_FromSpec(&mut spec)
                    .assume_owned_or_err(py)?
                    .cast_into_unchecked::<PyType>()
            };

            #[cfg(all(
                Py_3_10,
                not(Py_LIMITED_API),
                not(any(PyPy, GraalPy, RustPython))
            ))]
            if let Some(vectorcall) = vectorcall_to_install {
                // SAFETY: `ty` is a freshly created, not-yet-published immutable heap type
                // whose `PyType_Type` metaclass sets `tp_vectorcall_offset = offsetof(PyTypeObject, tp_vectorcall)`.
                unsafe {
                    (*ty.as_ptr().cast::<ffi::PyTypeObject>()).tp_vectorcall = Some(vectorcall);
                }
            }

            ty
        };

        #[cfg(not(Py_3_11))]
        bpo_45315_workaround(py, class_name);

        #[cfg(all(not(Py_LIMITED_API), not(Py_3_10)))]
        for cleanup in core::mem::take(&mut self.cleanup) {
            cleanup(&self, type_object.as_type_ptr());
        }

        Ok(PyClassTypeObject {
            type_object: type_object.unbind(),
            is_immutable_type: self.is_immutable_type,
            getset_defs,
        })
    }
}

fn py_class_qualified_name(module_name: Option<&str>, class_name: &str) -> PyResult<CString> {
    Ok(CString::new(format!(
        "{}.{}",
        module_name.unwrap_or("builtins"),
        class_name
    ))?)
}

/// Workaround for Python issue 45315; no longer necessary in Python 3.11
#[inline]
#[cfg(not(Py_3_11))]
fn bpo_45315_workaround(py: Python<'_>, class_name: CString) {
    #[cfg(Py_LIMITED_API)]
    {
        // Must check version at runtime for abi3 wheels - they could run against a higher version
        // than the build config suggests.
        use crate::sync::PyOnceLock;
        static IS_PYTHON_3_11: PyOnceLock<bool> = PyOnceLock::new();

        if *IS_PYTHON_3_11.get_or_init(py, || py.version_info() >= (3, 11)) {
            // No fix needed - the wheel is running on a sufficiently new interpreter.
            return;
        }
    }
    #[cfg(not(Py_LIMITED_API))]
    {
        // suppress unused variable warning
        let _ = py;
    }

    core::mem::forget(class_name);
}

/// Default new implementation
#[cfg(not(Py_3_10))]
unsafe extern "C" fn no_constructor_defined(
    subtype: *mut ffi::PyTypeObject,
    _args: *mut ffi::PyObject,
    _kwds: *mut ffi::PyObject,
) -> *mut ffi::PyObject {
    unsafe {
        trampoline(|py| {
            let tpobj = PyType::from_borrowed_type_ptr(py, subtype);
            // unlike `fully_qualified_name`, this always include the module
            let module = tpobj
                .module()
                .map_or_else(|_| "<unknown>".into(), |s| s.to_string());
            let qualname = tpobj.qualname();
            let qualname = qualname.map_or_else(|_| "<unknown>".into(), |s| s.to_string());
            Err(crate::exceptions::PyTypeError::new_err(format!(
                "cannot create '{module}.{qualname}' instances"
            )))
        })
    }
}

#[derive(Default)]
struct GetSetDefBuilder {
    doc: Option<&'static CStr>,
    getter: Option<ffi::getter>,
    setter: Option<(ffi::setter, Setter)>,
    deleter: Option<(ffi::setter, Deleter)>,
}

impl GetSetDefBuilder {
    fn add_getter(&mut self, getter: &PyGetterDef) {
        // TODO: be smarter about merging getter and setter docs
        if self.doc.is_none() {
            self.doc = getter.doc;
        }
        // TODO: return an error if getter already defined?
        self.getter = Some(getter.meth)
    }

    fn add_setter(&mut self, setter: &PySetterDef) {
        // TODO: be smarter about merging getter and setter docs
        if self.doc.is_none() {
            self.doc = setter.doc;
        }
        // TODO: return an error if setter already defined?
        self.setter = Some((setter.ffi_setter, setter.meth))
    }

    fn add_deleter(&mut self, deleter: &PyDeleterDef) {
        // TODO: be smarter about merging getter, setter and deleter docs
        if self.doc.is_none() {
            self.doc = deleter.doc;
        }
        // TODO: return an error if deleter already defined?
        self.deleter = Some((deleter.ffi_deleter, deleter.meth))
    }

    fn as_get_set_def(
        &self,
        name: &'static CStr,
    ) -> (ffi::PyGetSetDef, Option<Box<SetterDeleterCombination>>) {
        let get = self.getter;
        let (set, closure, combo): (
            Option<ffi::setter>,
            *mut c_void,
            Option<Box<SetterDeleterCombination>>,
        ) = match (self.setter, self.deleter) {
            (None, None) => {
                debug_assert!(
                    get.is_some(),
                    "GetSetDefBuilder expected to always have getter, setter, or deleter"
                );
                (None, ptr::null_mut(), None)
            }
            (Some((ffi_setter, _)), None) => (Some(ffi_setter), ptr::null_mut(), None),
            (None, Some((ffi_deleter, _))) => (Some(ffi_deleter), ptr::null_mut(), None),
            (Some((_, setter)), Some((_, deleter))) => {
                unsafe extern "C" fn setter_or_deleter(
                    slf: *mut ffi::PyObject,
                    value: *mut ffi::PyObject,
                    closure: *mut c_void,
                ) -> c_int {
                    let slf = unsafe { NonNull::new_unchecked(slf) };
                    let combo: &SetterDeleterCombination = unsafe { &*closure.cast() };
                    unsafe {
                        trampoline(|py| {
                            if let Some(value) = NonNull::new(value) {
                                (combo.setter)(py, slf, value)
                            } else {
                                (combo.deleter)(py, slf)
                            }
                        })
                    }
                }

                let boxed = Box::new(SetterDeleterCombination { setter, deleter });
                let closure = NonNull::<SetterDeleterCombination>::from(boxed.as_ref())
                    .cast()
                    .as_ptr();
                (Some(setter_or_deleter), closure, Some(boxed))
            }
        };

        let def = ffi::PyGetSetDef {
            name: name.as_ptr(),
            doc: self.doc.map_or(ptr::null(), CStr::as_ptr),
            get,
            set,
            closure,
        };
        (def, combo)
    }
}

/// Heap-allocated closure used only when a single property defines both `#[setter]` and `#[deleter]`.
pub(crate) struct SetterDeleterCombination {
    setter: Setter,
    deleter: Deleter,
}
