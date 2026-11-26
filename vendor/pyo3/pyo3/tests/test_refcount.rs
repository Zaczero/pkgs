//! Full-API reference-count field, immortal-transition, and free-threaded biased refcount parity with CPython.

#[cfg(all(
    Py_3_14,
    target_pointer_width = "64",
    not(any(Py_LIMITED_API, Py_GIL_DISABLED, PyPy, GraalPy)),
    not(py_sys_config = "Py_REF_DEBUG")
))]
mod gil_314 {
    use pyo3::ffi;
    use pyo3::prelude::*;
    use pyo3::types::PyList;

    #[test]
    fn immortal_refcount_excludes_adjacent_object_flags() {
        Python::initialize();
        Python::attach(|py| {
            let none = py.None();
            let native_count = py
                .import("sys")
                .unwrap()
                .call_method1("getrefcount", (&none,))
                .unwrap()
                .extract::<isize>()
                .unwrap();
            // SAFETY: None is a live immortal object and this thread is attached.
            let count = unsafe { ffi::Py_REFCNT(none.as_ptr()) };
            assert_eq!(count, native_count);
        });
    }

    #[test]
    fn incref_matches_native_immortal_transition_thresholds() {
        Python::initialize();
        Python::attach(|py| {
            let object = PyList::empty(py);
            let pointer = object.as_ptr();
            // CPython refcount.h uses different INCREF/DECREF thresholds: 2^31
            // marks immortality, but increfs continue until 3*2^30.
            for count in [1, 1 << 31, (3 << 30) - 1, 3 << 30, u32::MAX] {
                // SAFETY: retain this valid heap object under the GIL throughout.
                // Only its count field changes; no allocation/callback or owner
                // destruction occurs before restoration, which precedes assertions.
                let (rust_count, native_count) = unsafe {
                    let original = (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt;
                    (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt = count;
                    ffi::Py_INCREF(pointer);
                    let rust_count = (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt;
                    (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt = count;
                    ffi::Py_IncRef(pointer);
                    let native_count = (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt;
                    (*pointer).ob_refcnt.refcnt_and_flags.ob_refcnt = original;
                    (rust_count, native_count)
                };
                assert_eq!(rust_count, native_count, "initial count {count}");
            }
        });
    }
}

#[cfg(all(
    Py_GIL_DISABLED,
    not(any(Py_LIMITED_API, PyPy, GraalPy)),
    not(target_arch = "wasm32")
))]
mod freethreaded {
    use pyo3::ffi;
    use pyo3::prelude::*;
    use pyo3::types::PyList;
    use std::sync::Barrier;

    #[test]
    fn inline_biased_refcount_cross_thread_stress() {
        Python::initialize();
        let (shared_obj, immortal_obj) = Python::attach(|py| {
            let obj = PyList::empty(py).into_any().unbind();
            // Exercise owning-thread fast-path INCREF/DECREF before sharing.
            let clones: Vec<_> = (0..64).map(|_| obj.clone_ref(py)).collect();
            assert_eq!(unsafe { ffi::Py_REFCNT(obj.as_ptr()) }, 65);
            drop(clones);
            assert_eq!(unsafe { ffi::Py_REFCNT(obj.as_ptr()) }, 1);
            (obj, py.None())
        });

        let threads = 4;
        let barrier = Barrier::new(threads);
        std::thread::scope(|s| {
            for _ in 0..threads {
                let obj = Python::attach(|py| shared_obj.clone_ref(py));
                let immortal = Python::attach(|py| immortal_obj.clone_ref(py));
                let barrier = &barrier;
                s.spawn(move || {
                    Python::attach(|py| {
                        barrier.wait();
                        for _ in 0..2_000 {
                            let c1 = obj.clone_ref(py);
                            let c2 = obj.clone_ref(py);
                            let im = immortal.clone_ref(py);
                            drop(im);
                            drop(c1);
                            drop(c2);
                        }
                    });
                });
            }
            // Drop owning thread's reference while worker threads still hold references,
            // forcing `_Py_MergeZeroLocalRefcount` and foreign-thread `_Py_DecRefShared`.
            Python::attach(|py| {
                let _ = py;
                drop(shared_obj);
            });
        });
    }
}
