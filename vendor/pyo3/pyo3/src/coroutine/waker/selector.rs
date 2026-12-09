//! One nonblocking socket pair per selector loop. Moving a notification into the
//! queue transfers responsibility for delivering it, including on reader removal.
//! An eventfd changes the bell, not the queue transition: the Gres comparison
//! found no reduction in notification writes and no clear latency improvement (#370).
use super::*;
use crate::exceptions::{PyAttributeError, PyNotImplementedError, PyOSError};
use alloc::vec::Vec;
use pyo3_macros::pyclass;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::Weak;

/// Belongs to the actual Python loop, even when it moves between threads. The slot
/// owns no file descriptors and needs no global registry or interpreter teardown.
#[pyclass(frozen, crate = "crate")]
struct SelectorRegistration(Mutex<SelectorState>);

enum SelectorState {
    Initializing,
    Ready(Weak<Pump>),
    Unsupported,
}

pub(super) struct Pump {
    writer: UnixStream,
    pending: Mutex<Vec<LoopAndFuture>>,
}
impl Pump {
    pub(super) fn for_loop(lp: &Bound<'_, PyAny>) -> PyResult<Option<Weak<Self>>> {
        let py = lp.py();
        let key = intern!(py, "_pyo3_asyncio_selector");
        if let Some(slot) = lp.getattr_opt(key)? {
            // A different extension build can have its own PyO3 types. Do not
            // overwrite a foreign registration or mistake it for one of ours.
            let Ok(reg) = slot.cast::<SelectorRegistration>() else {
                return Ok(None);
            };
            return Ok(match &*reg.get().0.lock() {
                SelectorState::Ready(weak) => Some(weak.clone()),
                SelectorState::Initializing | SelectorState::Unsupported => None,
            });
        }
        let slot = Bound::new(py, SelectorRegistration(Mutex::new(SelectorState::Initializing)))?;
        if let Err(e) = lp.setattr(key, &slot) {
            if e.is_instance_of::<PyAttributeError>(py) {
                return Ok(None);
            }
            return Err(e);
        }
        let queue = match Self::register(lp) {
            Ok(p) => Some(Arc::downgrade(&p)),
            Err(e)
                if e.is_instance_of::<PyNotImplementedError>(py)
                    || e.is_instance_of::<PyAttributeError>(py)
                    || e.is_instance_of::<PyOSError>(py) =>
            {
                None
            }
            Err(e) => {
                // Remove only our own failed registration so a transient error can retry.
                if lp.getattr_opt(key).ok().flatten().is_some_and(|cur| cur.is(&slot)) {
                    let _ = lp.delattr(key);
                }
                return Err(e);
            }
        };
        *slot.get().0.lock() = match &queue {
            Some(weak) => SelectorState::Ready(weak.clone()),
            None => SelectorState::Unsupported,
        };
        Ok(queue)
    }
    fn register(lp: &Bound<'_, PyAny>) -> PyResult<Arc<Self>> {
        let (reader, writer) = UnixStream::pair()?;
        reader.set_nonblocking(true)?;
        writer.set_nonblocking(true)?;
        let fd = reader.as_raw_fd();
        let pump = Arc::new(Self {
            writer,
            pending: Mutex::new(Vec::new()),
        });
        let q = pump.clone();
        let drain = PyCFunction::new_closure(
            lp.py(),
            Some(c"drain_ready"),
            None,
            move |args, _| -> PyResult<()> {
                let mut buf = [0; 256];
                loop {
                    match (&reader).read(&mut buf) {
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Ok(n) if n == buf.len() => continue,
                        n => {
                            n?;
                            break;
                        }
                    }
                }
                let mut batch = std::mem::take(&mut *q.pending.lock());
                for target in batch.drain(..) {
                    let py = args.py();
                    let f = target.future.bind(py);
                    if let Err(e) = release_waiter(f) {
                        e.write_unraisable(py, Some(f));
                    }
                }
                let mut pending = q.pending.lock();
                if pending.is_empty() && pending.capacity() < batch.capacity() {
                    *pending = batch;
                }
                Ok(())
            },
        )?;
        // add_reader captures its caller's context. A loop-long registration must not
        // retain the credentials or other context variables of the first operation.
        let py = lp.py();
        let context = cfg_select! {
            not(any(Py_LIMITED_API, PyPy, GraalPy, RustPython)) => {{
                use crate::ffi_ptr_ext::FfiPtrExt as _;
                // SAFETY: the thread is attached and PyContext_New returns a new
                // reference to an empty context or NULL on error.
                unsafe { crate::ffi::PyContext_New().assume_owned_or_err(py)? }
            }}
            _ => {{
                static CONTEXT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
                CONTEXT.import(py, "contextvars", "Context")?.call0()?
            }}
        };
        context.call_method1(
            intern!(py, "run"),
            (lp.getattr(intern!(py, "add_reader"))?, fd, drain),
        )?;
        Ok(pump)
    }
    pub(super) fn push(&self, target: LoopAndFuture) {
        let ring = {
            let mut q = self.pending.lock();
            let ring = q.is_empty();
            q.push(target);
            ring
        };
        if ring {
            loop {
                match (&self.writer).write(&[1]) {
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Ok(_) => break,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(_) => {
                        self.notify_portable();
                        break;
                    }
                }
            }
        }
    }
    // A loop may remove or replace a registered reader before delivering its notification.
    fn notify_portable(&self) {
        let batch = std::mem::take(&mut *self.pending.lock());
        for target in batch {
            notify_portable(target);
        }
    }
}
impl Drop for Pump {
    fn drop(&mut self) {
        self.notify_portable();
    }
}
