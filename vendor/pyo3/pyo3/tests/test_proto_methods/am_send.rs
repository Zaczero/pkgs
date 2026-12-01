use pyo3::{exceptions::PyStopIteration, prelude::*, py_run, types::SendOutput};

#[pyclass]
struct Sender {
    yielded: bool,
    result: Option<Py<PyAny>>,
}

impl Sender {
    fn step(&mut self, value: &Bound<'_, PyAny>) -> SendOutput<Option<usize>, Py<PyAny>> {
        if self.yielded {
            SendOutput::Return(self.result.take().unwrap_or_else(|| value.clone().unbind()))
        } else {
            self.yielded = true;
            SendOutput::Next(None)
        }
    }
}

#[pymethods]
impl Sender {
    #[new]
    fn new(result: Option<Py<PyAny>>) -> Self {
        Self {
            yielded: false,
            result,
        }
    }

    fn __am_send__(&mut self, value: &Bound<'_, PyAny>) -> SendOutput<Option<usize>, Py<PyAny>> {
        self.step(value)
    }

    fn send(&mut self, value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
        match self.step(value) {
            SendOutput::Next(value) => Ok(value),
            SendOutput::Return(result) => Err(PyStopIteration::new_err((result,))),
        }
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(self.send(py.None().bind(py))?.into_pyobject(py)?)
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn throw(&self, exc: Bound<'_, PyAny>) -> PyResult<()> {
        Err(PyErr::from_value(exc))
    }

    fn close(&mut self) {
        self.yielded = true;
        self.result = None;
    }
}

#[test]
#[cfg(not(target_arch = "wasm32"))]
fn python_protocols() {
    Python::attach(|py| {
        let sender = py.get_type::<Sender>();
        py_run!(
            py,
            sender,
            r#"
            import asyncio
            import sys
            if sys.platform == "win32":
                asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

            assert not hasattr(sender, "__am_send__")

            def delegate(it):
                return (yield from it)

            async def drive(sender=sender, asyncio=asyncio, delegate=delegate):
                for value in (None, (), (1, 2), StopIteration("inner")):
                    assert await sender(value) is value
                    assert await asyncio.Task(sender(value)) is value
                    gen = delegate(sender(value))
                    assert next(gen) is None
                    try:
                        next(gen)
                    except StopIteration as exc:
                        assert exc.value is value
                    else:
                        raise AssertionError("expected completion")

            asyncio.run(drive())
            gen = delegate(sender(None))
            assert next(gen) is None
            value = object()
            try:
                gen.send(value)
            except StopIteration as exc:
                assert exc.value is value
            else:
                raise AssertionError("expected completion")
        "#
        );
    });
}

#[cfg(all(Py_3_10, not(any(PyPy, GraalPy, RustPython))))]
mod cpython {
    use super::*;
    use pyo3::{
        exceptions::{PyRuntimeError, PyTypeError, PyValueError},
        ffi,
        types::{IntoPyDict, PyIterator, PyType, iterator::PySendResult},
    };

    fn assert_return(iter: &Bound<'_, PyIterator>, expected: &Bound<'_, PyAny>) {
        match iter.send(expected).unwrap() {
            PySendResult::Return(actual) => assert!(actual.is(expected)),
            actual @ PySendResult::Next(_) => panic!("expected completion, got {actual:?}"),
        }
    }

    #[test]
    fn iterator_send_preserves_identity_and_forwards_value() {
        Python::attach(|py| {
            let values = py
                .eval(c"[None, (), (1, 2), StopIteration('inner')]", None, None)
                .unwrap();
            for value in values.try_iter().unwrap() {
                let value = value.unwrap();
                // The object sent on the second step must not replace the stored return value.
                let it = Bound::new(py, Sender::new(Some(value.clone().unbind()))).unwrap();
                let it = it.cast::<PyIterator>().unwrap();
                match it.send(py.None().bind(py)).unwrap() {
                    PySendResult::Next(yielded) => assert!(yielded.is_none()),
                    actual @ PySendResult::Return(_) => panic!("expected yield, got {actual:?}"),
                }
                match it.send(&py.eval(c"object()", None, None).unwrap()).unwrap() {
                    PySendResult::Return(actual) => assert!(actual.is(&value)),
                    actual @ PySendResult::Next(_) => panic!("expected completion, got {actual:?}"),
                }
            }
            let it = Bound::new(py, Sender::new(None)).unwrap();
            let it = it.cast::<PyIterator>().unwrap();
            assert!(matches!(
                it.send(py.None().bind(py)).unwrap(),
                PySendResult::Next(_)
            ));
            assert_return(it, &py.eval(c"object()", None, None).unwrap());
        });
    }

    #[pyclass]
    struct ErrorSender(Option<PyErr>);

    #[pymethods]
    impl ErrorSender {
        fn __am_send__(&mut self, _value: &Bound<'_, PyAny>) -> PyResult<SendOutput<()>> {
            Err(self.0.take().unwrap())
        }

        fn __next__(&self) -> Option<()> {
            None
        }
    }

    #[test]
    fn stop_iteration_uses_builtin_value_descriptor() {
        Python::attach(|py| {
            let value = py.eval(c"object()", None, None).unwrap();
            let globals = [("value", &value)].into_py_dict(py).unwrap();
            py_run!(
                py,
                *globals,
                r#"
                class SubStop(StopIteration):
                    pass

                class OverrideStop(StopIteration):
                    @property
                    def value(self):
                        raise AssertionError("should not read the override")

                pair = (1, 2)

                deleted = StopIteration(value)
                del deleted.value
                examples = [
                    (StopIteration(), None),
                    (StopIteration(pair), pair),
                    (SubStop(value), value),
                    (OverrideStop(value), value),
                    (deleted, None),
                ]
            "#
            );
            for pair in globals
                .get_item("examples")
                .unwrap()
                .unwrap()
                .try_iter()
                .unwrap()
            {
                let (exc, expected): (Bound<'_, PyAny>, Bound<'_, PyAny>) =
                    pair.unwrap().extract().unwrap();
                let iter = Bound::new(py, ErrorSender(Some(PyErr::from_value(exc)))).unwrap();
                assert_return(iter.cast::<PyIterator>().unwrap(), &expected);
            }

            let expected = (1, 2).into_pyobject(py).unwrap();
            let iter = Bound::new(
                py,
                ErrorSender(Some(PyStopIteration::new_err((expected.clone().unbind(),)))),
            )
            .unwrap();
            assert_return(iter.cast::<PyIterator>().unwrap(), expected.as_any());
            let iter = Bound::new(py, ErrorSender(Some(PyStopIteration::new_err(())))).unwrap();
            assert_return(iter.cast::<PyIterator>().unwrap(), py.None().bind(py));
        });
    }

    #[pyclass]
    struct TypedSender;

    #[pymethods]
    impl TypedSender {
        fn __am_send__(&self, value: usize) -> SendOutput<(), Unconvertible> {
            assert_eq!(value, 42);
            SendOutput::Return(Unconvertible)
        }
    }

    struct Unconvertible;

    impl<'py> IntoPyObject<'py> for Unconvertible {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;

        fn into_pyobject(self, _: Python<'py>) -> PyResult<Self::Output> {
            Err(PyValueError::new_err("conversion failed"))
        }
    }

    fn assert_send_error(iter: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>) {
        // Use a live borrowed pointer as poison; no reference is transferred by setting it here.
        let mut result = value.as_ptr();
        // SAFETY: both objects are live and `result` is a writable pointer to a PyObject pointer.
        let status = unsafe { ffi::PyIter_Send(iter.as_ptr(), value.as_ptr(), &raw mut result) };
        assert_eq!(status, ffi::PySendResult::PYGEN_ERROR);
        assert!(result.is_null());
        assert!(PyErr::occurred(iter.py()));
    }

    fn send_error(iter: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>) -> PyErr {
        assert_send_error(iter, value);
        PyErr::fetch(iter.py())
    }

    #[test]
    fn send_errors_clear_result() {
        Python::attach(|py| {
            let none = py.None();
            let value = none.bind(py);
            let iter = Bound::new(
                py,
                ErrorSender(Some(PyRuntimeError::new_err("send failed"))),
            )
            .unwrap();
            let err = send_error(iter.as_any(), value);
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            assert_eq!(err.value(py).str().unwrap(), "send failed");

            let borrow = iter.borrow_mut();
            let err = send_error(iter.as_any(), value);
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            assert_eq!(err.value(py).str().unwrap(), "Already borrowed");
            drop(borrow);

            let iter = Bound::new(py, TypedSender).unwrap();
            assert!(send_error(iter.as_any(), value).is_instance_of::<PyTypeError>(py));
            let err = send_error(iter.as_any(), 42_usize.into_pyobject(py).unwrap().as_any());
            assert!(err.is_instance_of::<PyValueError>(py));
            assert_eq!(err.value(py).str().unwrap(), "conversion failed");
        });
    }

    #[test]
    fn normalization_failure_clears_result() {
        Python::attach(|py| {
            let globals = pyo3::types::PyDict::new(py);
            py_run!(
                py,
                *globals,
                r#"
                class BrokenStop(StopIteration):
                    def __init__(self):
                        raise ValueError("could not initialize")
            "#
            );
            let cls = globals
                .get_item("BrokenStop")
                .unwrap()
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let iter = Bound::new(py, ErrorSender(Some(PyErr::from_type(cls, ())))).unwrap();
            let err = send_error(iter.as_any(), py.None().bind(py));
            assert!(err.is_instance_of::<PyValueError>(py));
            assert_eq!(err.value(py).str().unwrap(), "could not initialize");
        });
    }

    #[test]
    #[cfg(all(panic = "unwind", wip_feature_std))]
    fn panic_clears_result() {
        #[pyclass]
        struct PanicSender;

        #[pymethods]
        impl PanicSender {
            fn __am_send__(&self, _value: &Bound<'_, PyAny>) -> SendOutput<()> {
                panic!("slot panic");
            }
        }

        Python::attach(|py| {
            let iter = Bound::new(py, PanicSender).unwrap();
            use pyo3::{PyTypeInfo, panic::PanicException};

            let ty = PanicException::type_object(py);
            assert_send_error(iter.as_any(), py.None().bind(py));
            // SAFETY: the thread is attached, `ty` is live, and a Python error is set.
            // Inspect it through the C API so PyErr::take does not resume the panic.
            let matches = unsafe {
                let matches = ffi::PyErr_ExceptionMatches(ty.as_ptr());
                ffi::PyErr_Clear();
                matches
            };
            assert_eq!(matches, 1);
        });
    }
}
