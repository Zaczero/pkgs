use pyo3::exceptions::{PyAttributeError, PyRuntimeError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString};
use pyo3_extra::coro::{CoroStep, step_coroutine};
use pyo3_extra::refcount::enable_deferred_refcount;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn enable_deferred_refcount_is_safe_across_object_types() {
    Python::initialize();
    Python::attach(|py| {
        let dict = PyDict::new(py).into_any();
        let list = PyList::empty(py).into_any();
        let text = PyString::new(py, "long-lived-header").into_any();
        let num = 42_i64.into_pyobject(py).unwrap().into_any();

        let results = [
            enable_deferred_refcount(&dict),
            enable_deferred_refcount(&list),
            enable_deferred_refcount(&text),
            enable_deferred_refcount(&num),
        ];

        #[cfg(not(all(Py_3_14, Py_GIL_DISABLED, not(Py_LIMITED_API))))]
        assert_eq!(results, [false, false, false, false]);

        #[cfg(all(Py_3_14, Py_GIL_DISABLED, not(Py_LIMITED_API)))]
        {
            // On free-threaded CPython 3.14+, heap containers like dict/list support
            // deferred refcounting without raising an error.
            let _ = results;
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn step_coroutine_cover_return_yield_and_error() {
    Python::initialize();
    Python::attach(|py| {
        let globals = PyDict::new(py);
        py.run(
            c"
async def immediate():
    return 99

async def failing():
    raise RuntimeError('boom')

def echo_gen():
    yield 'first'

imm = immediate()
fail = failing()
gen = echo_gen()
",
            Some(&globals),
            None,
        )
        .unwrap();

        let imm = globals.get_item("imm").unwrap().unwrap();
        match step_coroutine(&imm).unwrap() {
            CoroStep::Returned(val) => assert_eq!(val.extract::<i64>().unwrap(), 99),
            CoroStep::Yielded(val) => panic!("expected immediate return, got yielded {val:?}"),
        }

        let fail = globals.get_item("fail").unwrap().unwrap();
        let err = step_coroutine(&fail).unwrap_err();
        assert!(err.is_instance_of::<PyRuntimeError>(py));

        let generator = globals.get_item("gen").unwrap().unwrap();
        match step_coroutine(&generator).unwrap() {
            CoroStep::Yielded(val) => assert_eq!(val.extract::<String>().unwrap(), "first"),
            CoroStep::Returned(val) => panic!("expected yielded value, got return {val:?}"),
        }

        let not_iter = 123_i64.into_pyobject(py).unwrap().into_any();
        let err = step_coroutine(&not_iter).unwrap_err();
        assert!(err.is_instance_of::<PyAttributeError>(py));
    });
}
