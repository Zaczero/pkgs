//! One session owns registration, asynchronous notification frames and unregistration until the listener closes.
use std::collections::{HashSet, LinkedList};
#[cfg(unix)]
use std::pin::pin;
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
#[cfg(unix)]
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use tokio::sync::{Notify, mpsc, watch};

#[cfg(unix)]
use crate::blocking;
#[cfg(unix)]
use crate::blocking::direct::{DirectWaitError, poll_blocking};
use crate::failure::Failure;
#[cfg(unix)]
use crate::supervisor::direct::{DirectLease, DirectSession, DirectState};
use crate::supervisor::{Next, Response, exchange, request, request_blocking};
use crate::wire::{Wire, packet};

/// A committed notification as delivered by PostgreSQL. The PID identifies the sending backend.
#[derive(PartialEq, Eq, Hash)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct Notification {
    /// Name of the notification channel.
    channel: String,
    /// Text supplied by the sender.
    payload: String,
    /// Process ID of the sending PostgreSQL backend.
    pid: u32,
}
#[pymethods]
impl Notification {
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str, &'static str) {
        ("channel", "payload", "pid")
    }
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(format!(
            "Notification(channel={}, payload={}, pid={})",
            pyo3::types::PyString::new(py, &self.channel).repr()?,
            pyo3::types::PyString::new(py, &self.payload).repr()?,
            self.pid
        ))
    }
    /// Build a notification value without sending it to the database.
    ///
    /// Args:
    ///     channel: Name of the notification channel.
    ///     payload: Text supplied by the sender.
    ///     pid: Process ID of the sending PostgreSQL backend.
    #[new]
    const fn new(channel: String, payload: String, pid: u32) -> Self {
        Self {
            channel,
            payload,
            pid,
        }
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    fn __getnewargs__(&self) -> (&str, &str, u32) {
        (&self.channel, &self.payload, self.pid)
    }
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
        crate::value_protocol::sizeof(slf.as_any(), slf.get().storage())
    }
}
impl Notification {
    const fn storage(&self) -> usize {
        self.channel
            .capacity()
            .wrapping_add(self.payload.capacity())
    }
    const fn charge(&self) -> usize {
        // Each node holds one value and two links. Charge string capacities, not character counts.
        size_of::<(Self, usize, usize)>().wrapping_add(self.storage())
    }
    fn parse(data: &[u8], channels: &HashSet<String>) -> Result<Option<Self>, Failure> {
        let invalid = || Failure::Protocol("malformed PostgreSQL notification");
        let (pid, text) = data.split_first_chunk::<4>().ok_or_else(invalid)?;
        let (channel, payload) = text
            .strip_suffix(&[0])
            .and_then(|v| v.split_once(|&b| b == 0))
            .ok_or_else(invalid)?;
        if channel.is_empty() || payload.contains(&0) {
            return Err(invalid());
        }
        let channel = str::from_utf8(channel).map_err(|_| invalid())?;
        if !channels.contains(channel) {
            return Ok(None);
        }
        Ok(Some(Self {
            channel: channel.to_owned(),
            payload: str::from_utf8(payload).map_err(|_| invalid())?.to_owned(),
            pid: u32::from_be_bytes(*pid),
        }))
    }
}
struct Queue {
    #[expect(
        clippy::linkedlist,
        reason = "charge exactly one node per event; unused ring capacity must not consume the next event’s byte budget"
    )]
    messages: LinkedList<Notification>,
    remaining: usize,
    terminal: Option<Arc<Failure>>,
}
struct Events {
    queue: Mutex<Queue>,
    available: Notify,
}
impl Events {
    fn push(&self, n: Notification) -> Result<(), Failure> {
        let mut q = self
            .queue
            .lock()
            .expect("queue contains only owned native values");
        let Some(left) = q.remaining.checked_sub(n.charge()) else {
            // Publish the gap before releasing this lock; a racing read cannot pop an older message.
            q.terminal = Some(Arc::new(Failure::NotificationOverflow));
            let discarded = std::mem::take(&mut q.messages);
            drop(q);
            drop(discarded);
            return Err(Failure::NotificationOverflow);
        };
        q.remaining = left;
        q.messages.push_back(n);
        drop(q);
        self.available.notify_one();
        Ok(())
    }
    fn end(&self, cause: Failure) {
        let mut q = self.queue.lock().expect("native notification queue");
        q.terminal.get_or_insert_with(|| Arc::new(cause));
        let discarded = std::mem::take(&mut q.messages);
        drop(q);
        self.available.notify_one();
        drop(discarded);
    }
    fn next(&self) -> Result<Option<Notification>, Arc<Failure>> {
        let mut q = self.queue.lock().expect("native notification queue");
        if let Some(e) = &q.terminal {
            return Err(Arc::clone(e));
        }
        Ok(q.messages
            .pop_front()
            .inspect(|n| q.remaining = q.remaining.wrapping_add(n.charge())))
    }
}

enum SubscriptionKind {
    Tokio {
        events: Arc<Events>,
        close: mpsc::Sender<Response<()>>,
    },
    #[cfg(unix)]
    Direct(Box<parking_lot::Mutex<DirectSubscription>>),
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Subscription {
    kind: SubscriptionKind,
}
#[pymethods]
impl Subscription {
    async fn read(&self) -> PyResult<Notification> {
        match &self.kind {
            SubscriptionKind::Tokio { events, .. } => loop {
                if let Some(n) = events.next().map_err(|e| e.python(true, true))? {
                    return Ok(n);
                }
                events.available.notified().await;
            },
            #[cfg(unix)]
            SubscriptionKind::Direct(_) => Err(Failure::Interface(
                "direct notification subscription cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn close(&self) -> PyResult<()> {
        match &self.kind {
            SubscriptionKind::Tokio { events, close } => {
                let result = request(close, std::convert::identity, false).await;
                if result.is_err() {
                    let terminal = events
                        .queue
                        .lock()
                        .expect("native notification queue")
                        .terminal
                        .clone();
                    if let Some(e) = terminal {
                        return Err(e.python(true, true));
                    }
                }
                result
            },
            #[cfg(unix)]
            SubscriptionKind::Direct(_) => Err(Failure::Interface(
                "direct notification subscription cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn read_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Notification> {
        match &self.kind {
            SubscriptionKind::Tokio { events, .. } => {
                let timeout = crate::blocking::timeout_duration(timeout)?;
                let deadline = timeout.and_then(|d| std::time::Instant::now().checked_add(d));
                loop {
                    if let Some(n) = events.next().map_err(|e| e.python(true, true))? {
                        return Ok(n);
                    }
                    let remaining = match deadline {
                        Some(end) => {
                            let now = std::time::Instant::now();
                            if now >= end {
                                return Err(crate::blocking::timeout_error(
                                    py,
                                    "listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None",
                                    true,
                                    false,
                                ));
                            }
                            Some(end.saturating_duration_since(now))
                        },
                        None => None,
                    };
                    match crate::blocking::poll_blocking(py, events.available.notified(), remaining)
                    {
                        Ok(()) => {},
                        Err(crate::blocking::WaitError::TimedOut) => {
                            return Err(crate::blocking::timeout_error(
                                py,
                                "listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None",
                                true,
                                false,
                            ));
                        },
                        Err(crate::blocking::WaitError::Py(err)) => return Err(err),
                    }
                }
            },
            #[cfg(unix)]
            SubscriptionKind::Direct(inner) => inner.lock().read_sync(py, timeout),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn close_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        match &self.kind {
            SubscriptionKind::Tokio { events, close } => {
                let result =
                    request_blocking(py, close, std::convert::identity, false, timeout, "cleanup");
                if result.is_err() {
                    let terminal = events
                        .queue
                        .lock()
                        .expect("native notification queue")
                        .terminal
                        .clone();
                    if let Some(e) = terminal {
                        return Err(e.python(true, true));
                    }
                }
                result
            },
            #[cfg(unix)]
            SubscriptionKind::Direct(inner) => inner.lock().close_sync(py, timeout),
        }
    }
}
/// Pre-existing raw subscriptions are not owned by this scope. Only newly registered names are removed.
pub(crate) struct Registration {
    pub(crate) channels: HashSet<String>,
    pub(crate) start: String,
    pub(crate) finish: Option<String>,
    pub(crate) budget: usize,
}
impl Registration {
    async fn notification(
        &self,
        wire: &mut Wire,
        len: u64,
        events: &Events,
    ) -> Result<(), Failure> {
        if let Some(n) = Notification::parse(&wire.payload(len).await?, &self.channels)? {
            events.push(n)?;
        }
        Ok(())
    }
    async fn command(
        &self,
        wire: &mut Wire,
        sql: &str,
        events: Option<&Events>,
    ) -> Result<(), Failure> {
        let buf = packet(Some(b'Q'), &[sql.as_bytes(), b"\0"])?;
        let expected = if events.is_some() {
            wire.send_target(&buf).await?;
            "LISTEN"
        } else {
            wire.send(&buf).await?;
            "UNLISTEN"
        };
        let mut failure = None;
        let mut registered = false;
        let mut drain = crate::pull::DRAIN;
        loop {
            let (tag, len) = wire.header().await?;
            if events.is_none() && matches!(tag, b'A' | b'N') {
                drain = drain
                    .checked_sub(len.saturating_add(5))
                    .ok_or(Failure::Drain)?;
            }
            match tag {
                b'A' => {
                    if let Some(queue) = events {
                        self.notification(wire, len, queue).await?;
                    } else {
                        wire.skip(len).await?;
                    }
                },
                b'N' => wire.notice(len).await?,
                b'C' if wire.command_tag(len).await? == expected => registered = true,
                b'E' => failure = Some(Failure::server(&wire.payload(len).await?)?),
                b'Z' => {
                    wire.read_status(len).await?;
                    if let Some(e) = failure {
                        return Err(e);
                    }
                    if !registered || wire.in_transaction() {
                        return Err(Failure::Protocol("LISTEN registration did not commit"));
                    }
                    return Ok(());
                },
                _ => return Err(Failure::Protocol("unexpected LISTEN response")),
            }
        }
    }
}
pub(crate) async fn serve(
    wire: &mut Wire,
    registration: Registration,
    reply: Response<Subscription>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    let events = Arc::new(Events {
        queue: Mutex::new(Queue {
            messages: LinkedList::new(),
            remaining: registration.budget,
            terminal: None,
        }),
        available: Notify::new(),
    });
    let (close, mut closing) = mpsc::channel(1);
    let mut registered = false;
    let next = exchange(reply, stop, async {
        registration
            .command(wire, &registration.start, Some(&events))
            .await
            .map_err(|e| (e, true))?;
        registered = true;
        Ok(Subscription {
            kind: SubscriptionKind::Tokio {
                events: Arc::clone(&events),
                close,
            },
        })
    })
    .await;
    if !registered {
        return next;
    }
    loop {
        tokio::select! {biased;
            _ = stop.changed() => break,
            req = closing.recv() => {
                let Some(reply) = req else { break; };
                let mut clean = false;
                let next = exchange(reply, stop, async {
                    if let Some(finish) = &registration.finish {
                        registration.command(wire,finish,None).await.map_err(|e|(e,true))?;
                    }
                    clean = true;
                    Ok(())
                }).await;
                events.end(Failure::Interface("notification stream closed"));
                return if clean {next} else {Next::Retire};
            },
            r = wire.readable() => {
                // After a partial header or body the only safe interruption is physical retirement.
                let message = tokio::select! {biased; _=stop.changed()=>break, r=async {
                    r?;
                    let (tag,len) = wire.raw_header().await?;
                    match tag {
                        b'A' => registration.notification(wire,len,&events).await,
                        b'N' => wire.notice(len).await,
                        b'S' => wire.parameter_status(len).await,
                        b'E' => Err(Failure::server(&wire.payload(len).await?)?),
                        _ => Err(Failure::Protocol("unexpected frame while listening")),
                    }
                }=>r};
                if let Err(e) = message { events.end(e); return Next::Retire; }
            },
        }
    }
    events.end(Failure::Io(std::io::ErrorKind::ConnectionAborted.into()));
    Next::Retire
}

#[cfg(unix)]
struct DirectSubscription {
    lease: Option<DirectLease>,
    registration: Registration,
    events: Events,
}

#[cfg(unix)]
impl DirectSubscription {
    fn terminal_error(&self) -> Option<PyErr> {
        let err = self
            .events
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .terminal
            .clone();
        err.map(|e| e.python(true, true))
    }

    /// Drain all immediately available frames from `wire` into `self.events`.
    fn drain_available(&mut self, py: Python<'_>, deadline: Option<Instant>) -> PyResult<bool> {
        let Some(lease) = &mut self.lease else {
            return Ok(false);
        };
        let retired = Arc::clone(&lease.state().retired);
        let polled = {
            let Some(ds) = lease.session_mut() else {
                return Ok(false);
            };
            let handle = ds.handle.clone_handle();
            let remaining = deadline.map(|end| end.saturating_duration_since(Instant::now()));
            let registration = &self.registration;
            let events = &self.events;
            let fut = pin!(async {
                while ds.session.wire.read_ready().await? {
                    let (tag, len) = ds.session.wire.raw_header().await?;
                    match tag {
                        b'A' => {
                            registration
                                .notification(&mut ds.session.wire, len, events)
                                .await?;
                        },
                        b'N' => ds.session.wire.notice(len).await?,
                        b'S' => ds.session.wire.parameter_status(len).await?,
                        b'E' => return Err(Failure::server(&ds.session.wire.payload(len).await?)?),
                        _ => return Err(Failure::Protocol("unexpected frame while listening")),
                    }
                }
                Ok::<(), Failure>(())
            });
            poll_blocking(py, &handle, &retired, fut, remaining)
        };
        match polled {
            Ok(Ok(())) => Ok(true),
            Ok(Err(err)) => {
                let py_err = err.python(true, true);
                self.events.end(err);
                lease.retire_and_drop();
                self.lease = None;
                Err(py_err)
            },
            Err(DirectWaitError::TimedOut) => {
                // Timed out mid-frame while draining -> cannot resynchronize.
                lease.retire_and_drop();
                self.lease = None;
                Err(blocking::timeout_error(
                    py,
                    "listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None",
                    true,
                    true,
                ))
            },
            Err(DirectWaitError::Py(err)) => {
                lease.retire_and_drop();
                self.lease = None;
                Err(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                self.events
                    .end(Failure::Io(std::io::ErrorKind::ConnectionAborted.into()));
                lease.retire_and_drop();
                self.lease = None;
                Err(Failure::Interface("connection unavailable").python(true, true))
            },
        }
    }

    fn read_sync(&mut self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Notification> {
        let timeout = blocking::timeout_duration(timeout)?;
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            // Drain all immediately available frames first so bursts exceeding `buffer_bytes`
            // surface `NotificationOverflowError` before popping an older queued item.
            if self.lease.is_some() {
                let _ok = self.drain_available(py, deadline)?;
            }
            if let Some(n) = self.events.next().map_err(|e| e.python(true, true))? {
                return Ok(n);
            }
            let remaining = match deadline {
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        return Err(blocking::timeout_error(
                            py,
                            "listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None",
                            true,
                            false,
                        ));
                    }
                    Some(end.saturating_duration_since(now))
                },
                None => None,
            };
            let Some(lease) = &mut self.lease else {
                if let Some(err) = self.terminal_error() {
                    return Err(err);
                }
                return Err(Failure::Interface("connection unavailable").python(true, true));
            };
            let retired = Arc::clone(&lease.state().retired);
            let polled = {
                let Some(ds) = lease.session_mut() else {
                    return Err(Failure::Interface("connection unavailable").python(true, true));
                };
                let handle = ds.handle.clone_handle();
                // `wire.readable()` is cancellation-safe: timeout/SIGINT leaves framing intact.
                let fut = pin!(ds.session.wire.readable());
                poll_blocking(py, &handle, &retired, fut, remaining)
            };
            match polled {
                Ok(Ok(())) => {},
                Ok(Err(err)) => {
                    let py_err = err.python(true, true);
                    self.events.end(err);
                    lease.retire_and_drop();
                    self.lease = None;
                    return Err(py_err);
                },
                Err(DirectWaitError::TimedOut) => {
                    return Err(blocking::timeout_error(
                        py,
                        "listener wait deadline expired; set listen(..., timeout=seconds) or timeout=None",
                        true,
                        false,
                    ));
                },
                Err(DirectWaitError::Py(err)) => return Err(err),
                Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                    self.events
                        .end(Failure::Io(std::io::ErrorKind::ConnectionAborted.into()));
                    lease.retire_and_drop();
                    self.lease = None;
                    return Err(Failure::Interface("connection unavailable").python(true, true));
                },
            }
        }
    }

    fn close_sync(&mut self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let Some(mut lease) = self.lease.take() else {
            if let Some(err) = self.terminal_error() {
                return Err(err);
            }
            return Err(Failure::Interface("connection unavailable").python(false, true));
        };
        if let Some(finish) = &self.registration.finish {
            let retired = Arc::clone(&lease.state().retired);
            let polled = {
                let Some(ds) = lease.session_mut() else {
                    return Err(Failure::Interface("connection unavailable").python(false, true));
                };
                let handle = ds.handle.clone_handle();
                let fut = pin!(
                    self.registration
                        .command(&mut ds.session.wire, finish, None)
                );
                poll_blocking(py, &handle, &retired, fut, timeout)
            };
            match polled {
                Ok(Ok(())) => {
                    lease.return_clean();
                    self.events
                        .end(Failure::Interface("notification stream closed"));
                    Ok(())
                },
                Ok(Err(err)) => {
                    lease.retire_and_drop();
                    self.events
                        .end(Failure::Interface("notification stream closed"));
                    Err(err.python(true, true))
                },
                Err(DirectWaitError::TimedOut) => {
                    lease.spawn_cancel();
                    lease.retire_and_drop();
                    self.events
                        .end(Failure::Interface("notification stream closed"));
                    Err(blocking::timeout_error(
                        py,
                        "cleanup deadline expired",
                        true,
                        true,
                    ))
                },
                Err(DirectWaitError::Py(err)) => {
                    lease.spawn_cancel();
                    lease.retire_and_drop();
                    self.events
                        .end(Failure::Interface("notification stream closed"));
                    Err(err)
                },
                Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                    lease.retire_and_drop();
                    if let Some(err) = self.terminal_error() {
                        return Err(err);
                    }
                    Err(Failure::Interface("connection unavailable").python(true, true))
                },
            }
        } else {
            lease.return_clean();
            self.events
                .end(Failure::Interface("notification stream closed"));
            Ok(())
        }
    }
}

#[cfg(unix)]
pub(crate) fn serve_direct(
    py: Python<'_>,
    state: Arc<DirectState>,
    mut ds: DirectSession,
    interrupted: &AtomicBool,
    registration: Registration,
    timeout: Option<Duration>,
) -> PyResult<Subscription> {
    let events = Events {
        queue: Mutex::new(Queue {
            messages: LinkedList::new(),
            remaining: registration.budget,
            terminal: None,
        }),
        available: Notify::new(),
    };
    let outcome = {
        let handle = ds.handle.clone_handle();
        let fut = pin!(async {
            if let Err(err) = ds.drain_idle().await {
                return Err((err, false));
            }
            registration
                .command(&mut ds.session.wire, &registration.start, Some(&events))
                .await
                .map_err(|e| (e, true))
        });
        poll_blocking(py, &handle, &state.retired, fut, timeout)
    };
    let (lease, ()) = DirectLease::opened(py, state, ds, interrupted, outcome)?;
    Ok(Subscription {
        kind: SubscriptionKind::Direct(Box::new(parking_lot::Mutex::new(DirectSubscription {
            lease: Some(lease),
            registration,
            events,
        }))),
    })
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt as _;

    use super::*;

    #[tokio::test]
    async fn captures_notifications_before_registration_sync_and_reports_gap_first() {
        let (local, mut peer) = tokio::io::duplex(1024);
        let mut wire = Wire::new(Box::new(local), None);
        for (tag, body) in [
            (b'C', b"LISTEN\0".as_slice()),
            (b'A', b"\0\0\0\x11x\0hello\0"),
            (b'Z', b"I"),
        ] {
            peer.write_all(&packet(Some(tag), &[body]).unwrap())
                .await
                .unwrap();
        }
        let registration = Registration {
            channels: HashSet::from([String::from("x")]),
            start: "LISTEN x".into(),
            finish: Some("UNLISTEN x".into()),
            budget: 256,
        };
        let events = Events {
            queue: Mutex::new(Queue {
                messages: LinkedList::new(),
                remaining: registration.budget,
                terminal: None,
            }),
            available: Notify::new(),
        };
        registration
            .command(&mut wire, &registration.start, Some(&events))
            .await
            .unwrap();
        let n = events.next().unwrap().unwrap();
        assert_eq!(
            (n.pid, n.channel.as_str(), n.payload.as_str()),
            (17, "x", "hello")
        );
        events.push(n).unwrap();
        let large = Notification {
            channel: "x".into(),
            payload: "x".repeat(512),
            pid: 1,
        };
        assert!(matches!(
            events.push(large),
            Err(Failure::NotificationOverflow)
        ));
        assert!(
            matches!(events.next(), Err(e) if matches!(e.as_ref(),Failure::NotificationOverflow))
        );
    }
}
