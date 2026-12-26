//! Poll an opt-in Unix session's supervisor on its caller until a one-way transfer to Tokio.
//! Both schedulers use the original reactor registration and the same pinned protocol future.
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};

use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::transport::bounded::{CALLER_BYTES, with_allowance};

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

enum Owner {
    Opening,
    Local(Work),
    // The exclusive poll is outside the mutex. A concurrent transfer owns the next poll.
    Polling,
    Worker,
}
struct State {
    owner: Owner,
    caller: Option<Waker>,
    // A wake racing a poll or detachment must reach whichever executor takes over.
    notified: bool,
}
pub(super) struct Driver {
    state: Mutex<State>,
    rt: Handle,
    wake: Waker,
}
struct Signal(Weak<Driver>);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let Some(d) = self.0.upgrade() else { return };
        let mut state = d.state.lock().expect("session scheduler");
        state.notified = true;
        if matches!(state.owner, Owner::Local(_)) {
            if let Some(w) = state.caller.clone() {
                drop(state);
                w.wake();
            } else {
                // No caller is waiting for unsolicited input. The worker finishes the
                // actual idle frame, including any bytes already consumed by its parser.
                d.transfer(state);
            }
        }
    }
}

impl Driver {
    pub(super) fn new(rt: Handle) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            state: Mutex::new(State {
                owner: Owner::Opening,
                caller: None,
                notified: false,
            }),
            rt,
            wake: Waker::from(Arc::new(Signal(Weak::clone(this)))),
        })
    }
    pub(super) fn install(&self, work: impl Future<Output = ()> + Send + 'static) {
        let mut s = self.state.lock().expect("session scheduler");
        if matches!(s.owner, Owner::Opening) {
            s.owner = Owner::Polling;
            drop(s);
            let mut budget = CALLER_BYTES;
            self.poll(Box::pin(work), &mut budget);
        } else {
            drop(s);
            self.rt.spawn(work);
        }
    }
    pub(super) fn promote(&self) {
        self.transfer(self.state.lock().expect("session scheduler"));
    }
    fn transfer(&self, mut s: std::sync::MutexGuard<'_, State>) {
        let old = std::mem::replace(&mut s.owner, Owner::Worker);
        drop(s);
        if let Owner::Local(work) = old {
            self.rt.spawn(work);
        }
    }
    fn poll(&self, mut work: Work, budget: &mut usize) {
        let runtime = self.rt.enter();
        let result = with_allowance(budget, || {
            work.as_mut().poll(&mut Context::from_waker(&self.wake))
        });
        drop(runtime);
        let mut s = self.state.lock().expect("session scheduler");
        if result.is_ready() {
            s.owner = Owner::Worker;
            return;
        }
        if matches!(s.owner, Owner::Worker) || *budget == 0 || (s.notified && s.caller.is_none()) {
            s.owner = Owner::Worker;
            drop(s);
            self.rt.spawn(work);
        } else {
            s.owner = Owner::Local(work);
            if s.notified
                && let Some(w) = s.caller.clone()
            {
                drop(s);
                w.wake();
            }
        }
    }
    /// Take exclusive polling rights *before* publishing a local request. The channel's
    /// enqueue wake need not schedule another Python turn: this caller is about to poll.
    fn claim(&self, w: &Waker, first: bool) -> Option<Work> {
        let mut s = self.state.lock().expect("session scheduler");
        if matches!(s.owner, Owner::Local(_)) && (!first || s.caller.is_none()) {
            let Owner::Local(work) = std::mem::replace(&mut s.owner, Owner::Polling) else {
                unreachable!()
            };
            let previous = s.caller.replace(w.clone());
            s.notified = false;
            drop(s);
            drop(previous);
            Some(work)
        } else {
            self.transfer(s);
            None
        }
    }
    /// Enqueue once. A dropped waiter revokes target dispatch before independent cleanup.
    pub(super) async fn drive<T>(
        &self,
        send: impl FnOnce() -> bool,
        mut reply: oneshot::Receiver<T>,
        interrupted: impl FnOnce(),
    ) -> Option<T> {
        struct Caller<'a, F: FnOnce()> {
            driver: &'a Driver,
            interrupted: Option<F>,
        }
        impl<F: FnOnce()> Drop for Caller<'_, F> {
            fn drop(&mut self) {
                if let Some(f) = self.interrupted.take() {
                    f();
                }
                let mut s = self
                    .driver
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let w = s.caller.take();
                if s.notified {
                    self.driver.transfer(s);
                } else {
                    drop(s);
                }
                drop(w);
            }
        }
        let mut caller = None;
        let mut send = Some(send);
        let mut interrupted = Some(interrupted);
        let mut budget = CALLER_BYTES;
        let value = poll_fn(|cx| {
            let first = send.is_some();
            let work = if first || caller.is_some() {
                self.claim(cx.waker(), first)
            } else {
                None
            };
            if let Some(send) = send.take() {
                if work.is_some() {
                    caller = Some(Caller {
                        driver: self,
                        interrupted: interrupted.take(),
                    });
                }
                if !send() {
                    if let Some(work) = work {
                        self.promote();
                        self.rt.spawn(work);
                    }
                    return Poll::Ready(None);
                }
                // The queued request is covered by the following poll; any simultaneous
                // socket readiness is level-checked by that same poll before it suspends.
                if work.is_some() {
                    self.state.lock().expect("session scheduler").notified = false;
                }
            }
            if let Some(work) = work {
                self.poll(work, &mut budget);
            }
            Pin::new(&mut reply).poll(cx).map(Result::ok)
        })
        .await;
        if let Some(c) = caller.as_mut() {
            c.interrupted = None;
        }
        value
    }
}
