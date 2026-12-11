//! One session owns registration, asynchronous notification frames and unregistration until the listener closes.
use std::collections::{HashSet, LinkedList};
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use tokio::sync::{Notify, mpsc, watch};

use crate::failure::Failure;
use crate::supervisor::{Next, Response, exchange, request};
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
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Subscription {
    events: Arc<Events>,
    close: mpsc::Sender<Response<()>>,
}
#[pymethods]
impl Subscription {
    async fn read(&self) -> PyResult<Notification> {
        loop {
            if let Some(n) = self.events.next().map_err(|e| e.python(true, true))? {
                return Ok(n);
            }
            self.events.available.notified().await;
        }
    }
    async fn close(&self) -> PyResult<()> {
        let result = request(&self.close, std::convert::identity, false).await;
        if result.is_err() {
            let terminal = self
                .events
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
            events: Arc::clone(&events),
            close,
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
