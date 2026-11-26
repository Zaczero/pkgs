#![cfg(feature = "macros")]

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::IntoPyDict;

#[pyclass]
struct EmptyClassWithNew {}

#[pymethods]
impl EmptyClassWithNew {
    #[new]
    fn new() -> EmptyClassWithNew {
        EmptyClassWithNew {}
    }
}

#[test]
fn empty_class_with_new() {
    Python::attach(|py| {
        let typeobj = py.get_type::<EmptyClassWithNew>();
        assert!(
            typeobj
                .call((), None)
                .unwrap()
                .cast::<EmptyClassWithNew>()
                .is_ok()
        );

        // Calling with arbitrary args or kwargs is not ok
        assert!(typeobj.call(("some", "args"), None).is_err());
        assert!(
            typeobj
                .call((), Some(&[("some", "kwarg")].into_py_dict(py).unwrap()))
                .is_err()
        );
    });
}

#[pyclass]
struct UnitClassWithNew;

#[pymethods]
impl UnitClassWithNew {
    #[new]
    fn new() -> Self {
        Self
    }
}

#[test]
fn unit_class_with_new() {
    Python::attach(|py| {
        let typeobj = py.get_type::<UnitClassWithNew>();
        assert!(
            typeobj
                .call((), None)
                .unwrap()
                .cast::<UnitClassWithNew>()
                .is_ok()
        );
    });
}

#[pyclass]
struct TupleClassWithNew(i32);

#[pymethods]
impl TupleClassWithNew {
    #[new]
    fn new(arg: i32) -> Self {
        Self(arg)
    }
}

#[test]
fn tuple_class_with_new() {
    Python::attach(|py| {
        let typeobj = py.get_type::<TupleClassWithNew>();
        let wrp = typeobj.call((42,), None).unwrap();
        let obj = wrp.cast::<TupleClassWithNew>().unwrap();
        let obj_ref = obj.borrow();
        assert_eq!(obj_ref.0, 42);
    });
}

#[pyclass]
#[derive(Debug)]
struct NewWithOneArg {
    data: i32,
}

#[pymethods]
impl NewWithOneArg {
    #[new]
    fn new(arg: i32) -> NewWithOneArg {
        NewWithOneArg { data: arg }
    }
}

#[test]
fn new_with_one_arg() {
    Python::attach(|py| {
        let typeobj = py.get_type::<NewWithOneArg>();
        let wrp = typeobj.call((42,), None).unwrap();
        let obj = wrp.cast::<NewWithOneArg>().unwrap();
        let obj_ref = obj.borrow();
        assert_eq!(obj_ref.data, 42);
    });
}

#[pyclass]
struct NewWithTwoArgs {
    data1: i32,
    data2: i32,
}

#[pymethods]
impl NewWithTwoArgs {
    #[new]
    fn new(arg1: i32, arg2: i32) -> Self {
        NewWithTwoArgs {
            data1: arg1,
            data2: arg2,
        }
    }
}

#[test]
fn new_with_two_args() {
    Python::attach(|py| {
        let typeobj = py.get_type::<NewWithTwoArgs>();
        let wrp = typeobj
            .call((10, 20), None)
            .map_err(|e| e.display(py))
            .unwrap();
        let obj = wrp.cast::<NewWithTwoArgs>().unwrap();
        let obj_ref = obj.borrow();
        assert_eq!(obj_ref.data1, 10);
        assert_eq!(obj_ref.data2, 20);
    });
}

#[pyclass(subclass)]
struct SuperClass {
    #[pyo3(get)]
    from_rust: bool,
}

#[pymethods]
impl SuperClass {
    #[new]
    fn new() -> Self {
        SuperClass { from_rust: true }
    }
}

/// Checks that `subclass.__new__` works correctly.
/// See https://github.com/PyO3/pyo3/issues/947 for the corresponding bug.
#[test]
fn subclass_new() {
    Python::attach(|py| {
        let super_cls = py.get_type::<SuperClass>();
        let source = pyo3_ffi::c_str!(
            r#"
class Class(SuperClass):
    def __new__(cls):
        return super().__new__(cls)  # This should return an instance of Class

    @property
    def from_rust(self):
        return False
c = Class()
assert c.from_rust is False
"#
        );
        let globals = PyModule::import(py, "__main__").unwrap().dict();
        globals.set_item("SuperClass", super_cls).unwrap();
        py.run(source, Some(&globals), None)
            .map_err(|e| e.display(py))
            .unwrap();
    });
}

#[pyclass]
#[derive(Debug)]
struct NewWithCustomError {}

struct CustomError;

impl From<CustomError> for PyErr {
    fn from(_error: CustomError) -> PyErr {
        PyValueError::new_err("custom error")
    }
}

#[pymethods]
impl NewWithCustomError {
    #[new]
    fn new() -> Result<NewWithCustomError, CustomError> {
        Err(CustomError)
    }
}

#[test]
fn new_with_custom_error() {
    Python::attach(|py| {
        let typeobj = py.get_type::<NewWithCustomError>();
        let err = typeobj.call0().unwrap_err();
        assert_eq!(err.to_string(), "ValueError: custom error");
    });
}

#[pyclass]
struct NewExisting {
    #[pyo3(get)]
    num: usize,
}

#[pymethods]
impl NewExisting {
    #[new]
    fn new(py: pyo3::Python<'_>, val: usize) -> pyo3::Py<NewExisting> {
        static PRE_BUILT: PyOnceLock<[pyo3::Py<NewExisting>; 2]> = PyOnceLock::new();
        let existing = PRE_BUILT.get_or_init(py, || {
            [
                pyo3::Py::new(py, NewExisting { num: 0 }).unwrap(),
                pyo3::Py::new(py, NewExisting { num: 1 }).unwrap(),
            ]
        });

        if val < existing.len() {
            return existing[val].clone_ref(py);
        }

        pyo3::Py::new(py, NewExisting { num: val }).unwrap()
    }
}

#[test]
fn test_new_existing() {
    Python::attach(|py| {
        let typeobj = py.get_type::<NewExisting>();

        let obj1 = typeobj.call1((0,)).unwrap();
        let obj2 = typeobj.call1((0,)).unwrap();
        let obj3 = typeobj.call1((1,)).unwrap();
        let obj4 = typeobj.call1((1,)).unwrap();
        let obj5 = typeobj.call1((2,)).unwrap();
        let obj6 = typeobj.call1((2,)).unwrap();

        assert_eq!(obj1.getattr("num").unwrap().extract::<u32>().unwrap(), 0);
        assert_eq!(obj2.getattr("num").unwrap().extract::<u32>().unwrap(), 0);
        assert_eq!(obj3.getattr("num").unwrap().extract::<u32>().unwrap(), 1);
        assert_eq!(obj4.getattr("num").unwrap().extract::<u32>().unwrap(), 1);
        assert_eq!(obj5.getattr("num").unwrap().extract::<u32>().unwrap(), 2);
        assert_eq!(obj6.getattr("num").unwrap().extract::<u32>().unwrap(), 2);

        assert!(obj1.is(&obj2));
        assert!(obj3.is(&obj4));
        assert!(!obj1.is(&obj3));
        assert!(!obj1.is(&obj5));
        assert!(!obj5.is(&obj6));
    });
}

#[pyclass]
struct NewReturnsPy;

#[pymethods]
impl NewReturnsPy {
    #[new]
    fn new(py: Python<'_>) -> PyResult<Py<NewReturnsPy>> {
        Py::new(py, NewReturnsPy)
    }
}

#[test]
fn test_new_returns_py() {
    Python::attach(|py| {
        let type_ = py.get_type::<NewReturnsPy>();
        let obj = type_.call0().unwrap();
        assert!(obj.is_exact_instance_of::<NewReturnsPy>());
    })
}

#[pyclass]
struct NewReturnsBound;

#[pymethods]
impl NewReturnsBound {
    #[new]
    fn new(py: Python<'_>) -> PyResult<Bound<'_, NewReturnsBound>> {
        Bound::new(py, NewReturnsBound)
    }
}

#[test]
fn test_new_returns_bound() {
    Python::attach(|py| {
        let type_ = py.get_type::<NewReturnsBound>();
        let obj = type_.call0().unwrap();
        assert!(obj.is_exact_instance_of::<NewReturnsBound>());
    })
}

#[pyo3::pyclass]
struct NewClassMethod {
    #[pyo3(get)]
    cls: pyo3::Py<PyAny>,
}

#[pyo3::pymethods]
impl NewClassMethod {
    #[new]
    #[classmethod]
    fn new(cls: &pyo3::Bound<'_, pyo3::types::PyType>) -> Self {
        Self {
            cls: cls.clone().into_any().unbind(),
        }
    }
}

#[test]
fn test_new_class_method() {
    pyo3::Python::attach(|py| {
        let cls = py.get_type::<NewClassMethod>();
        pyo3::py_run!(py, cls, "assert cls().cls is cls");
    });
}

#[cfg(any(Py_3_14, all(Py_3_10, not(Py_LIMITED_API))))]
#[pyclass(frozen, immutable_type, subclass)]
struct ImmutableVectorcallPoint {
    #[pyo3(get)]
    x: f64,
    #[pyo3(get)]
    y: f64,
}

#[cfg(any(Py_3_14, all(Py_3_10, not(Py_LIMITED_API))))]
#[pymethods]
impl ImmutableVectorcallPoint {
    #[new]
    #[pyo3(signature = (x, y = 0.0))]
    fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }
}

#[cfg(any(Py_3_14, all(Py_3_10, not(Py_LIMITED_API))))]
#[pyclass(immutable_type)]
struct ImmutableWithInit {
    #[pyo3(get)]
    val: i32,
}

#[cfg(any(Py_3_14, all(Py_3_10, not(Py_LIMITED_API))))]
#[pymethods]
impl ImmutableWithInit {
    #[new]
    fn new(val: i32) -> Self {
        Self { val }
    }

    fn __init__(&mut self, val: i32) {
        self.val = val * 10;
    }
}

#[cfg(any(Py_3_14, all(Py_3_10, not(Py_LIMITED_API))))]
#[test]
fn test_immutable_type_vectorcall_constructor() {
    Python::attach(|py| {
        let pt_cls = py.get_type::<ImmutableVectorcallPoint>();
        let init_cls = py.get_type::<ImmutableWithInit>();
        let mut_cls = py.get_type::<EmptyClassWithNew>();

        #[cfg(all(
            Py_3_10,
            not(Py_LIMITED_API),
            not(any(PyPy, GraalPy, RustPython))
        ))]
        unsafe {
            // Immutable type without custom __init__ installs tp_vectorcall.
            assert!((*pt_cls.as_type_ptr()).tp_vectorcall.is_some());
            // Immutable type with custom __init__ must NOT bypass tp_init.
            assert!((*init_cls.as_type_ptr()).tp_vectorcall.is_none());
            // Mutable type must NOT install tp_vectorcall because __init__/__new__ can be mutated.
            assert!((*mut_cls.as_type_ptr()).tp_vectorcall.is_none());
        }

        pyo3::py_run!(
            py,
            pt_cls init_cls,
            r#"
p1 = pt_cls(1.5, 2.5)
assert p1.x == 1.5 and p1.y == 2.5
p2 = pt_cls(3.0)
assert p2.x == 3.0 and p2.y == 0.0
p3 = pt_cls(y=4.0, x=2.0)
assert p3.x == 2.0 and p3.y == 4.0
p4 = pt_cls.__new__(pt_cls, 7.0, 8.0)
assert p4.x == 7.0 and p4.y == 8.0

try:
    pt_cls()
    assert False, "expected TypeError"
except TypeError:
    pass

try:
    pt_cls(1.0, 2.0, 3.0)
    assert False, "expected TypeError"
except TypeError:
    pass

# Python subclass defining __init__ must still execute __init__.
class SubPoint(pt_cls):
    def __init__(self, x, y=0.0):
        self.tag = (x, y)

sp = SubPoint(5.0, 6.0)
assert sp.x == 5.0 and sp.y == 6.0 and sp.tag == (5.0, 6.0)

# Immutable type with __init__ runs both __new__ and __init__.
obj = init_cls(4)
assert obj.val == 40
"#
        );
    });
}
