//! A one-shot wake owns its Python references until delivery, not until the
//! suspended coroutine is polled again: its event loop may already have closed.
use super::*;
use crate::platform::sync::nonpoison::Mutex;
use std::sync::OnceLock;

#[cfg(unix)]
#[path = "selector.rs"]
mod selector;

pub(in crate::coroutine) struct AsyncioWaker(OnceLock<Option<Waiter>>);
struct Waiter {
    target: Mutex<Option<LoopAndFuture>>,
    #[cfg(unix)]
    queue: Option<std::sync::Weak<selector::Pump>>,
}
impl AsyncioWaker {
    pub(in crate::coroutine) fn new() -> Self {
        Self(OnceLock::new())
    }
    pub(in crate::coroutine) fn reset(&mut self) {
        self.0.take();
    }
    pub(in crate::coroutine) fn initialize_future<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        // Called once after a pending poll. A wake before publication just asks
        // Coroutine to yield once and poll again, without attaching to Python.
        if self.0.get().is_some() {
            return Ok(None);
        }
        let target = LoopAndFuture::new(py)?;
        let future = target.future.clone_ref(py).into_bound(py);
        #[cfg(unix)]
        let queue = selector::Pump::for_loop(target.event_loop.bind(py))?;
        let waiter = Waiter {
            target: Mutex::new(Some(target)),
            #[cfg(unix)]
            queue,
        };
        Ok(self.0.set(Some(waiter)).is_ok().then_some(future))
    }
}
impl Wake for AsyncioWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let Some(w) = self.0.get_or_init(|| None) else {
            return;
        };
        let target = w.target.lock().take();
        if let Some(target) = target {
            #[cfg(unix)]
            if let Some(q) = w.queue.as_ref().and_then(std::sync::Weak::upgrade) {
                q.push(target);
                return;
            }
            notify_portable(target);
        }
    }
}
fn notify_portable(target: LoopAndFuture) {
    Python::try_attach(move |py| {
        if let Err(e) = target.set_result(py) {
            e.write_unraisable(py, Some(target.event_loop.bind(py)));
        }
        drop(target); // Release both references before detaching, including on loop shutdown.
    });
}
