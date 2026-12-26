//! PostgreSQL frontend messages and length-bounded backend frame consumption.
mod notice;
pub(crate) use notice::Notice;
#[cfg(test)]
mod receive_tests;
mod traffic;
use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite,
    AsyncWriteExt as _, BufReader, BufWriter, ReadBuf, ReadHalf,
};

use crate::failure::Failure;
use crate::metrics::{Counters, Event};
use crate::transport::Transport;
use crate::transport::bounded::Bounded;
#[cfg(unix)]
use crate::transport::direct::DirectHandle;

/// Buffered bidirectional stream exposing unread and unwritten buffer lengths without I/O.
pub(crate) struct BufStream<S>(BufReader<BufWriter<S>>);

impl<S: AsyncRead + AsyncWrite> BufStream<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self(BufReader::new(BufWriter::new(inner)))
    }

    #[cfg(test)]
    fn with_capacity(read_capacity: usize, write_capacity: usize, inner: S) -> Self {
        Self(BufReader::with_capacity(
            read_capacity,
            BufWriter::with_capacity(write_capacity, inner),
        ))
    }
}

impl<S: AsyncRead + AsyncWrite> BufStream<S> {
    fn get_mut(&mut self) -> &mut S {
        self.0.get_mut().get_mut()
    }

    #[cfg(unix)]
    fn read_buffer(&self) -> &[u8] {
        self.0.buffer()
    }

    #[cfg(unix)]
    fn write_buffer(&self) -> &[u8] {
        self.0.get_ref().buffer()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for BufStream<S> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncBufRead for BufStream<S> {
    fn poll_fill_buf(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<&[u8]>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_fill_buf(cx)
    }

    fn consume(self: std::pin::Pin<&mut Self>, amt: usize) {
        std::pin::Pin::new(&mut self.get_mut().0).consume(amt);
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for BufStream<S> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

/// Outcome of a single non-blocking write+flush attempt on a direct transport.
#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NonblockingSend {
    /// Entire slice was written and flushed to the underlying transport.
    Sent,
    /// Entire slice is buffered in `BufWriter` (or partially flushed to the socket);
    /// the caller must flush before expecting the reply.
    PendingFlush,
    /// Socket write buffer had pending unwritten data and blocked before accepting this slice.
    WouldBlock,
}

/// One physical connection. Data rows on the command path are consumed without allocating row storage.
pub(crate) struct Wire<S = BufStream<Box<dyn Transport>>> {
    socket: S,
    row_scratch: Vec<u8>,
    pub(crate) max_value_bytes: Option<u32>,
    observation: Option<Arc<Observation>>,
}
/// Last synchronized transaction status, plus the first terminal tag seen while a scope is watching.
/// A terminal command is evidence even if the following ReadyForQuery never arrives.
pub(crate) struct Observation {
    pub(crate) counters: Option<Arc<Counters>>,
    pub(crate) session_statements: crate::statements::SessionStatements,
    notices: notice::Notices,
    status: AtomicU8,
    // What cached type facts may still be trusted; see `TypeState`.
    type_generation: AtomicU64,
    temporary_generation: AtomicU64,
    transaction_epoch: AtomicU64,
    types_changed_in_transaction: AtomicBool,
    // The current transaction ran a data-changing command; cleared at idle ReadyForQuery.
    wrote_in_transaction: AtomicBool,
    statement_generation: AtomicU64,
    // A statement admitted after SET LOCAL or a metadata refresh must not outlive that scope.
    scoped_signatures: AtomicBool,
    // Authorization-sensitive catalog data also expires after the next transaction if a
    // session change was observed while idle. That rule must not deallocate statements.
    scoped_metadata: AtomicBool,
    metadata_epoch: AtomicU64,
    pub(crate) standard_strings: AtomicBool,
    finish: AtomicU8,
    // The waiter can prevent a target write while Parse/Describe or catalog reads are in flight.
    dispatch: AtomicU8,
    // Statements a pool reset cannot keep: SQL-level PREPARE, and explicit prepare() handles
    // still open. Either forces DEALLOCATE ALL; Gres's automatic statements otherwise survive.
    sql_prepared: AtomicBool,
    explicit_statements: AtomicUsize,
    // The worker accepted a pool operation's reset; the lease returns the session without one.
    reset_queued: AtomicBool,
    // Independent of the one-shot handoff receipt: the worker may finish before or after
    // Python consumes the receipt. The pool samples progress only when reporting occupancy.
    pub(crate) reset_running: AtomicBool,
    backend_pid: OnceLock<i32>,
    parameters: RwLock<HashMap<String, String>>,
}
/// When cached type facts can be trusted. Type OIDs keep their meaning across transaction
/// boundaries, `SET`, role and `search_path` changes; only catalog changes alter them.
#[derive(Clone, Copy)]
pub(crate) struct TypeState {
    /// Advances on explicit invalidation and same-session DDL that can change a type.
    pub(crate) generation: u64,
    /// Advances when temporary objects are discarded.
    pub(crate) temporary: u64,
    /// Advances each time a transaction ends and the session returns to idle.
    pub(crate) transaction: u64,
    /// The current transaction changed types or was told they changed; what it learns
    /// from now on may not survive it.
    pub(crate) changed_in_transaction: bool,
}
impl Observation {
    const OPEN: u8 = 0;
    const SENDING: u8 = 1;
    const STOPPED: u8 = 2;
    const REPEATED: u8 = 4;
    pub(crate) fn take_notices(&self) -> Option<(Vec<notice::Notice>, u64)> {
        self.notices.take()
    }
    pub(crate) fn has_observations(&self) -> bool {
        self.counters.is_some() || self.notices.pending()
    }
    pub(crate) fn statement_generation(&self) -> u64 {
        self.statement_generation.load(Ordering::Acquire)
    }
    /// Higher-level conversion plans may contain data read under the old transaction's
    /// privileges. A protocol statement can be retained; PostgreSQL admits each execution,
    /// but it cannot recheck the privileges used to read catalog data now cached by Python.
    pub(crate) fn metadata_generation(&self) -> u64 {
        self.metadata_epoch
            .load(Ordering::Acquire)
            .wrapping_add(self.statement_generation())
    }
    pub(crate) fn begin_batch(&self) {
        self.dispatch.fetch_or(Self::REPEATED, Ordering::AcqRel);
    }
    pub(crate) fn invalidate_statements(&self) {
        self.scoped_signatures.store(true, Ordering::Release);
        self.scoped_metadata.store(true, Ordering::Release);
        self.statement_generation.fetch_add(1, Ordering::Release);
    }
    /// Cached type facts may be stale: explicit invalidation or same-session DDL. Inside a
    /// transaction, facts learned afterwards may describe uncommitted catalog changes or an
    /// older snapshot, so they stay with that transaction.
    pub(crate) fn invalidate_types(&self) {
        if self.in_transaction() {
            self.types_changed_in_transaction
                .store(true, Ordering::Release);
        }
        self.type_generation.fetch_add(1, Ordering::AcqRel);
    }
    /// This session ran DDL that can change a type. A simple-query script reports its tags
    /// before its final status, so the current transaction is marked regardless of status;
    /// the mark clears at the next idle ReadyForQuery.
    fn changed_types(&self) {
        self.types_changed_in_transaction
            .store(true, Ordering::Release);
        self.type_generation.fetch_add(1, Ordering::AcqRel);
    }
    /// Temporary objects are gone (DISCARD TEMP, DISCARD ALL or a pool reset).
    pub(crate) fn discard_temporary_types(&self) {
        self.temporary_generation.fetch_add(1, Ordering::AcqRel);
    }
    /// Whether the current transaction may have written data this session read earlier.
    pub(crate) fn wrote_in_transaction(&self) -> bool {
        self.wrote_in_transaction.load(Ordering::Acquire)
    }
    fn type_state(&self) -> TypeState {
        TypeState {
            generation: self.type_generation.load(Ordering::Acquire),
            temporary: self.temporary_generation.load(Ordering::Acquire),
            transaction: self.transaction_epoch.load(Ordering::Acquire),
            changed_in_transaction: self.types_changed_in_transaction.load(Ordering::Acquire),
        }
    }
    pub(crate) fn begin_operation(&self) {
        self.dispatch.store(Self::OPEN, Ordering::Release);
    }
    pub(crate) fn stop_operation(&self) {
        self.dispatch.fetch_or(Self::STOPPED, Ordering::AcqRel);
    }
    pub(crate) fn possibly_sent(&self) -> bool {
        self.dispatch.load(Ordering::Acquire) & Self::SENDING != 0
    }
    pub(crate) fn opened_explicit_statement(&self) {
        self.explicit_statements.fetch_add(1, Ordering::AcqRel);
    }
    /// A user may already have deallocated it, so the count never underflows.
    pub(crate) fn closed_explicit_statement(&self) {
        let _previous =
            self.explicit_statements
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    Some(n.saturating_sub(1))
                });
    }
    /// True when no statement outside the automatic cache can remain on the backend.
    pub(crate) fn only_automatic_statements(&self) -> bool {
        !self.sql_prepared.load(Ordering::Acquire)
            && self.explicit_statements.load(Ordering::Acquire) == 0
    }
    /// DEALLOCATE ALL released every statement, including the automatic cache.
    pub(crate) fn deallocated_all(&self) {
        self.session_statements.reset();
        self.sql_prepared.store(false, Ordering::Release);
        self.explicit_statements.store(0, Ordering::Release);
    }
    /// Set before the operation's reply, so the lease always sees it when the operation returns.
    pub(crate) fn queue_reset(&self) {
        self.reset_running.store(true, Ordering::Release);
        self.reset_queued.store(true, Ordering::Release);
    }
    pub(crate) fn take_reset_queued(&self) -> bool {
        self.reset_queued.swap(false, Ordering::AcqRel)
    }
    pub(crate) fn new(metered: bool) -> Self {
        Self {
            counters: metered.then(Arc::default),
            session_statements: crate::statements::SessionStatements::default(),
            notices: notice::Notices::new(),
            status: AtomicU8::new(b'I'),
            type_generation: AtomicU64::new(0),
            temporary_generation: AtomicU64::new(0),
            transaction_epoch: AtomicU64::new(0),
            types_changed_in_transaction: AtomicBool::new(false),
            wrote_in_transaction: AtomicBool::new(false),
            statement_generation: AtomicU64::new(0),
            scoped_signatures: AtomicBool::new(false),
            scoped_metadata: AtomicBool::new(false),
            metadata_epoch: AtomicU64::new(0),
            standard_strings: AtomicBool::new(true),
            finish: AtomicU8::new(0),
            dispatch: AtomicU8::new(Self::OPEN),
            sql_prepared: AtomicBool::new(false),
            explicit_statements: AtomicUsize::new(0),
            reset_queued: AtomicBool::new(false),
            reset_running: AtomicBool::new(false),
            backend_pid: OnceLock::new(),
            parameters: RwLock::new(HashMap::new()),
        }
    }
    pub(crate) fn in_transaction(&self) -> bool {
        self.status.load(Ordering::Acquire) != b'I'
    }
    pub(crate) fn transaction_failed(&self) -> bool {
        self.status.load(Ordering::Acquire) == b'E'
    }
    pub(crate) fn begin_observation(&self) {
        self.finish.store(0, Ordering::Release);
    }
    pub(crate) fn finish(&self) -> Option<&'static str> {
        match self.finish.load(Ordering::Acquire) {
            b'C' => Some("committed"),
            b'R' => Some("rolled_back"),
            b'?' => Some("unknown"),
            _ => None,
        }
    }
    pub(crate) fn set_backend_pid(&self, pid: i32) {
        let _stored = self.backend_pid.set(pid);
    }
    pub(crate) fn backend_pid(&self) -> Option<i32> {
        self.backend_pid.get().copied()
    }
    pub(crate) fn parameter_status(&self, name: &str) -> Option<String> {
        self.parameters.read().get(name).cloned()
    }
    pub(crate) fn server_version(&self) -> Option<Vec<u32>> {
        let params = self.parameters.read();
        parse_server_version(params.get("server_version")?)
    }
}

/// Parse leading dot-separated ASCII digit segments from PostgreSQL's `server_version` parameter.
pub(crate) fn parse_server_version(raw: &str) -> Option<Vec<u32>> {
    let mut parts = Vec::new();
    let mut rest = raw;
    loop {
        let digits_len = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            break;
        }
        let (digits, tail) = rest.split_at_checked(digits_len)?;
        parts.push(digits.parse().ok()?);
        let Some(after_dot) = tail.strip_prefix('.') else {
            break;
        };
        rest = after_dot;
    }
    (!parts.is_empty()).then_some(parts)
}

pub(crate) fn packet(tag: Option<u8>, fields: &[&[u8]]) -> Result<Vec<u8>, Failure> {
    let len = fields
        .iter()
        .try_fold(4_i32, |len, field| {
            len.checked_add(i32::try_from(field.len()).ok()?)
        })
        .ok_or(Failure::Input(
            "PostgreSQL message exceeds signed 32-bit length",
        ))?;
    let mut out = Vec::with_capacity((len as usize).saturating_add(usize::from(tag.is_some())));
    out.extend(tag);
    out.extend_from_slice(&len.to_be_bytes());
    for field in fields {
        out.extend_from_slice(field);
    }
    Ok(out)
}

/// Whether a command tag reports DDL that can change what an existing type OID means: its
/// name or schema, I/O functions, attributes, domain chain or extension membership.
/// Creating a table (including a temporary one per request), index, sequence or routine
/// only adds objects, so cached types stay valid. Changes hidden in a function call report
/// the call's own tag and need explicit invalidation.
fn changes_types(tag: &str) -> bool {
    match tag.split(' ').next() {
        Some("ALTER" | "DROP" | "DO" | "CALL") => true,
        Some("CREATE") => !matches!(
            tag,
            "CREATE TABLE"
                | "CREATE INDEX"
                | "CREATE SEQUENCE"
                | "CREATE FUNCTION"
                | "CREATE PROCEDURE"
                | "CREATE TRIGGER"
                | "CREATE POLICY"
                | "CREATE ROLE"
        ),
        _ => false,
    }
}
/// Enforce reported session formats both on opening and on subsequent ParameterStatus messages.
pub(crate) fn check_format(key: &[u8], value: &[u8]) -> Result<(), Failure> {
    match key {
        b"client_encoding" if value != b"UTF8" => {
            Err(Failure::Input("Gres requires UTF8 client_encoding"))
        },
        b"DateStyle" if value.split(|&b| b == b',').next() != Some(b"ISO") => {
            Err(Failure::Input("Gres requires ISO DateStyle"))
        },
        b"IntervalStyle" if value != b"postgres" => {
            Err(Failure::Input("Gres requires postgres IntervalStyle"))
        },
        _ => Ok(()),
    }
}

impl Wire {
    pub(crate) fn new(socket: Box<dyn Transport>, observation: Option<Arc<Observation>>) -> Self {
        let socket = match observation.as_ref().and_then(|obs| obs.counters.as_ref()) {
            Some(counters) => traffic::measure(socket, counters),
            None => socket,
        };
        Self {
            socket: BufStream::new(socket),
            row_scratch: Vec::new(),
            max_value_bytes: None,
            observation,
        }
    }
    /// Keep buffered startup bytes while limiting how much new I/O a caller poll can consume.
    pub(crate) fn bound_caller_io(&mut self) {
        let transport = self.socket.get_mut();
        let old = std::mem::replace(transport, Box::new(tokio::io::empty()));
        *transport = Box::new(Bounded(old));
    }
    /// Detach the underlying socket from Tokio into a non-blocking direct transport in place,
    /// preserving any bytes already buffered in `BufStream` and keeping `Metered` accounting intact.
    #[cfg(unix)]
    pub(crate) fn detach_direct(&mut self) -> io::Result<DirectHandle> {
        let transport = self.socket.get_mut();
        let old = std::mem::replace(transport, Box::new(tokio::io::empty()));
        let (direct, handle) = old.into_direct()?;
        *transport = direct;
        Ok(handle)
    }

    /// Whether `BufStream` already holds unread backend bytes in its read buffer.
    #[cfg(unix)]
    pub(crate) fn has_buffered_input(&self) -> bool {
        !self.socket.read_buffer().is_empty()
    }
    pub(crate) fn in_transaction(&self) -> bool {
        self.observation
            .as_ref()
            .is_some_and(|obs| obs.in_transaction())
    }
    pub(crate) fn session_observation(&self) -> &Arc<Observation> {
        self.observation.as_ref().expect("authenticated session")
    }
    pub(crate) fn statement_generation(&self) -> u64 {
        self.session_observation().statement_generation()
    }
    pub(crate) fn type_state(&self) -> TypeState {
        self.session_observation().type_state()
    }
    /// Decode directly from the socket buffer when the complete row is already present.
    /// The consumer must finish before the bytes are consumed, including on decode failure.
    pub(crate) async fn decode_row<T>(
        &mut self,
        length: u64,
        decode: impl FnOnce(&[u8]) -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        const REUSE_BYTES: u64 = 64 * 1024;
        self.count(Event::Row);
        if length != 0 {
            let n =
                usize::try_from(length).map_err(|_| Failure::Protocol("invalid DataRow length"))?;
            if let Some(row) = self.socket.fill_buf().await?.get(..n) {
                // A complete frame is already resident. Admit its fields in place rather
                // than rebuilding a Vec from separate socket reads for each length/value.
                let result = self
                    .max_value_bytes
                    .map_or(Ok(()), |limit| {
                        crate::rows::Fields(row).check_value_sizes(limit)
                    })
                    .and_then(|()| decode(row));
                self.socket.consume(n);
                return result;
            }
        }
        // The socket only lends contiguous bytes. Reuse staging across fragmented
        // rows in this exchange, but never let a single huge row set its size.
        let reuse = length <= REUSE_BYTES;
        let mut data = if reuse {
            std::mem::take(&mut self.row_scratch)
        } else {
            Vec::new()
        };
        self.read_data_row(length, Some(&mut data)).await?;
        let result = decode(&data);
        if reuse && data.capacity() as u64 <= REUSE_BYTES {
            data.clear();
            self.row_scratch = data;
        }
        result
    }

    pub(crate) async fn discard_row(&mut self, length: u64) -> Result<(), Failure> {
        self.count(Event::Row);
        if let Some(limit) = self.max_value_bytes {
            let n =
                usize::try_from(length).map_err(|_| Failure::Protocol("invalid DataRow length"))?;
            if let Some(row) = self.socket.fill_buf().await?.get(..n) {
                let result = crate::rows::Fields(row).check_value_sizes(limit);
                self.socket.consume(n);
                return result;
            }
            self.read_data_row(length, None).await
        } else {
            self.skip(length).await
        }
    }

    /// Read or discard one user DataRow. A field-size error consumes the rest of the frame so
    /// the caller can synchronize the operation, without allocating the rejected field.
    async fn read_data_row(
        &mut self,
        mut left: u64,
        mut data: Option<&mut Vec<u8>>,
    ) -> Result<(), Failure> {
        let Some(limit) = self.max_value_bytes else {
            if let Some(data) = data {
                return self.append(left, data).await;
            }
            return self.skip(left).await;
        };
        let bad = || Failure::Protocol("malformed PostgreSQL DataRow");
        left = left.checked_sub(2).ok_or_else(bad)?;
        let n = self.socket.read_u16().await?;
        if let Some(data) = &mut data {
            data.extend_from_slice(&n.to_be_bytes());
        }
        for index in 0..n {
            left = left.checked_sub(4).ok_or_else(bad)?;
            let size = self.socket.read_i32().await?;
            if let Some(data) = &mut data {
                data.extend_from_slice(&size.to_be_bytes());
            }
            let bytes = match crate::rows::Fields::admit_field_len(
                size,
                left,
                Some(limit),
                "malformed PostgreSQL DataRow",
            )? {
                crate::rows::FieldLen::Null => continue,
                crate::rows::FieldLen::Bytes(bytes) => bytes,
                crate::rows::FieldLen::ExceedsLimit => {
                    self.skip(left).await?;
                    return Err(Failure::Decoding("result field exceeds max_value_bytes")
                        .at_column(usize::from(index)));
                },
            };
            left = left.wrapping_sub(u64::from(bytes));
            if let Some(data) = &mut data {
                self.append(u64::from(bytes), data).await?;
            } else {
                self.skip(u64::from(bytes)).await?;
            }
        }
        if left != 0 {
            return Err(bad());
        }
        Ok(())
    }
    /// Consume exactly this frame from the existing transport buffer, without a staging allocation.
    pub(crate) async fn skip(&mut self, length: u64) -> Result<(), Failure> {
        let read =
            tokio::io::copy_buf(&mut (&mut self.socket).take(length), &mut tokio::io::sink())
                .await?;
        if read != length {
            return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
        }
        Ok(())
    }

    /// Target execution (unlike setup) may have server effects after this transition.
    pub(crate) fn admit_target(&self) -> Result<(), Failure> {
        if let Some(obs) = &self.observation
            && obs
                .dispatch
                .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                    (state & Observation::STOPPED == 0
                        && (state & Observation::SENDING == 0
                            || state & Observation::REPEATED != 0))
                        .then_some(state | Observation::SENDING)
                })
                .is_err()
        {
            return Err(Failure::Interface(
                "operation no longer owns target dispatch",
            ));
        }
        Ok(())
    }
    pub(crate) async fn send_target(&mut self, bytes: &[u8]) -> Result<(), Failure> {
        self.admit_target()?;
        self.send(bytes).await
    }
    /// A pipeline can provoke notices before the last Execute fits in the peer receive window.
    /// Split only this exchange, preserving already-buffered response bytes.
    pub(crate) fn duplex(
        &mut self,
    ) -> (
        Wire<impl ReadHeader + '_>,
        impl tokio::io::AsyncWrite + Unpin + '_,
    ) {
        let (socket, writer) = tokio::io::split(&mut self.socket);
        (
            Wire {
                socket,
                row_scratch: Vec::new(),
                max_value_bytes: self.max_value_bytes,
                observation: self.observation.clone(),
            },
            writer,
        )
    }
    pub(crate) async fn send(&mut self, bytes: &[u8]) -> Result<(), Failure> {
        self.socket.write_all(bytes).await?;
        self.socket.flush().await?;
        Ok(())
    }

    /// Flush any pending buffered writes to the underlying transport.
    #[cfg(unix)]
    pub(crate) async fn flush(&mut self) -> Result<(), Failure> {
        self.socket.flush().await?;
        Ok(())
    }

    /// Attempt to write and flush a small control packet in one non-blocking pass.
    #[cfg(unix)]
    pub(crate) fn try_send_nonblocking(
        &mut self,
        bytes: &[u8],
    ) -> Result<NonblockingSend, Failure> {
        use std::pin::Pin;
        use std::task::{Context, Poll, Waker};

        if !self.socket.write_buffer().is_empty() {
            return Ok(NonblockingSend::WouldBlock);
        }
        let mut cx = Context::from_waker(Waker::noop());
        let mut written = 0;
        while let Some(rem) = bytes.get(written..).filter(|s| !s.is_empty()) {
            match Pin::new(&mut self.socket).poll_write(&mut cx, rem) {
                Poll::Ready(Ok(0)) => {
                    return Err(Failure::Io(io::Error::from(ErrorKind::WriteZero)));
                },
                Poll::Ready(Ok(n)) => written = written.saturating_add(n),
                Poll::Ready(Err(e)) => return Err(Failure::Io(e)),
                Poll::Pending => {
                    return if written == 0 {
                        Ok(NonblockingSend::WouldBlock)
                    } else {
                        Err(Failure::Io(io::Error::from(ErrorKind::WriteZero)))
                    };
                },
            }
        }
        match Pin::new(&mut self.socket).poll_flush(&mut cx) {
            Poll::Ready(Ok(())) => Ok(NonblockingSend::Sent),
            Poll::Ready(Err(e)) => Err(Failure::Io(e)),
            Poll::Pending => Ok(NonblockingSend::PendingFlush),
        }
    }

    /// CancelRequest has no reply frame. Keep both sockets alive while a proxy forwards it;
    /// peer EOF ends this exchange, not necessarily the target SQL operation.
    pub(crate) async fn cancel_request(&mut self, key: &[u8]) -> Result<(), Failure> {
        self.send(&packet(None, &[&80_877_102_u32.to_be_bytes(), key])?)
            .await?;
        if self.socket.fill_buf().await?.is_empty() {
            Ok(())
        } else {
            Err(Failure::Protocol(
                "unexpected data on cancellation connection",
            ))
        }
    }

    /// A caller chunk need not fit in one CopyData frame. Do not duplicate its payload to add a header.
    pub(crate) async fn copy_data(&mut self, bytes: &[u8]) -> Result<(), Failure> {
        const MAX_PAYLOAD: usize = i32::MAX as usize - size_of::<i32>();
        for part in bytes.chunks(MAX_PAYLOAD) {
            self.socket.write_u8(b'd').await?;
            self.socket
                .write_i32((part.len() as i32).wrapping_add(size_of::<i32>() as i32))
                .await?;
            self.socket.write_all(part).await?;
        }
        self.socket.flush().await?;
        Ok(())
    }

    /// Send PostgreSQL `Terminate` (`X\0\0\0\x04`) and shut down the underlying transport
    /// (including TLS `close_notify` for `DirectTls`).
    #[cfg(unix)]
    pub(crate) async fn terminate_and_shutdown(&mut self) -> io::Result<()> {
        let _write = self.socket.write_all(b"X\0\0\0\x04").await;
        let _flush = self.socket.flush().await;
        self.socket.shutdown().await
    }

    /// Write one framed slice (`header` + `payload`) while simultaneously watching for readable
    /// server feedback (e.g. early `ErrorResponse`) whenever writes would block.
    ///
    /// Advances `*sent` by the number of bytes written into `BufStream` across `header` then
    /// `payload`. Returns `Ok(true)` if the entire frame was written and flushed, or `Ok(false)`
    /// if server data became readable before the write finished.
    #[cfg(unix)]
    pub(crate) async fn write_frame_or_readable(
        &mut self,
        header: &[u8; 5],
        payload: &[u8],
        sent: &mut usize,
    ) -> Result<bool, Failure> {
        use std::pin::Pin;
        use std::task::Poll;

        let total = header.len().saturating_add(payload.len());
        std::future::poll_fn(|cx| {
            loop {
                if let Some(rem) = header.get(*sent..).filter(|s| !s.is_empty()) {
                    match Pin::new(&mut self.socket).poll_write(cx, rem) {
                        Poll::Ready(Ok(0)) => {
                            return Poll::Ready(Err(Failure::Io(io::Error::from(
                                ErrorKind::WriteZero,
                            ))));
                        },
                        Poll::Ready(Ok(n)) => {
                            *sent = sent.saturating_add(n);
                            continue;
                        },
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(Failure::Io(e))),
                        Poll::Pending => {},
                    }
                } else if *sent < total {
                    let off = sent.saturating_sub(header.len());
                    let rem = payload.get(off..).unwrap_or(&[]);
                    match Pin::new(&mut self.socket).poll_write(cx, rem) {
                        Poll::Ready(Ok(0)) => {
                            return Poll::Ready(Err(Failure::Io(io::Error::from(
                                ErrorKind::WriteZero,
                            ))));
                        },
                        Poll::Ready(Ok(n)) => {
                            *sent = sent.saturating_add(n);
                            continue;
                        },
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(Failure::Io(e))),
                        Poll::Pending => {},
                    }
                } else {
                    match Pin::new(&mut self.socket).poll_flush(cx) {
                        Poll::Ready(Ok(())) => return Poll::Ready(Ok(true)),
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(Failure::Io(e))),
                        Poll::Pending => {},
                    }
                }
                match Pin::new(&mut self.socket).poll_fill_buf(cx) {
                    Poll::Ready(Ok([])) => {
                        return Poll::Ready(Err(Failure::Io(io::Error::from(
                            ErrorKind::UnexpectedEof,
                        ))));
                    },
                    Poll::Ready(Ok(_)) => return Poll::Ready(Ok(false)),
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(Failure::Io(e))),
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await
    }

    /// Cancellation-safe readiness: does not consume a partial frame header.
    pub(crate) async fn readable(&mut self) -> Result<(), Failure> {
        if self.socket.fill_buf().await?.is_empty() {
            Err(io::Error::from(ErrorKind::UnexpectedEof).into())
        } else {
            Ok(())
        }
    }

    /// Nonblocking, non-consuming readiness for coalescing immediately available frames.
    pub(crate) async fn read_ready(&mut self) -> Result<bool, Failure> {
        use std::task::Poll;
        let ready = std::future::poll_fn(|cx| {
            Poll::Ready(std::pin::pin!(self.readable()).as_mut().poll(cx))
        })
        .await;
        match ready {
            Poll::Pending => Ok(false),
            Poll::Ready(result) => result.map(|()| true),
        }
    }
    /// Consume exactly one unsolicited frame while no request owns the wire.
    pub(crate) async fn idle_message(&mut self) -> Result<(), Failure> {
        let (tag, len) = self.raw_header().await?;
        match tag {
            b'N' => self.notice(len).await,
            b'A' => self.skip(len).await,
            b'S' => self.parameter_status(len).await,
            b'E' => Err(Failure::server(&self.payload(len).await?)?),
            _ => Err(Failure::Protocol("unexpected backend frame while idle")),
        }
    }
}
impl<S> Wire<S> {
    pub(crate) fn counters(&self) -> Option<&Arc<Counters>> {
        self.observation
            .as_ref()
            .and_then(|obs| obs.counters.as_ref())
    }
    pub(crate) fn count(&self, event: Event) {
        if let Some(counters) = self.counters() {
            counters.add(event, 1);
        }
    }
}
impl<S: tokio::io::AsyncRead + Unpin> Wire<S> {
    /// ReadyForQuery has one byte of payload. Reject an invalid frame length before allocation.
    pub(crate) async fn read_status(&mut self, length: u64) -> Result<u8, Failure> {
        if length != 1 {
            return Err(Failure::Protocol("invalid transaction status"));
        }
        let status = self.socket.read_u8().await?;
        self.ready(&[status])?;
        // The exchange no longer owns buffered rows. Do not retain staging on idle sessions.
        self.row_scratch = Vec::new();
        Ok(status)
    }
    pub(crate) fn ready(&self, body: &[u8]) -> Result<(), Failure> {
        let status = match body {
            [b @ (b'I' | b'T' | b'E')] => *b,
            _ => return Err(Failure::Protocol("invalid transaction status")),
        };
        if let Some(obs) = &self.observation {
            let previous = obs.status.swap(status, Ordering::AcqRel);
            if status == b'I' {
                if previous != b'I' {
                    // Facts this transaction learned without changing types now outlive it.
                    obs.transaction_epoch.fetch_add(1, Ordering::AcqRel);
                    obs.scoped_metadata.store(false, Ordering::Release);
                }
                // Idle startup, session changes and pool reset can report a parameter
                // change without starting a transaction. The invalidation still holds,
                // but there is no transaction-local description to invalidate again.
                obs.scoped_signatures.store(false, Ordering::Release);
                obs.types_changed_in_transaction
                    .store(false, Ordering::Release);
                obs.wrote_in_transaction.store(false, Ordering::Release);
            }
        }
        Ok(())
    }
    /// An idle COPY input must resume its writer after one unsolicited message, not wait for another header.
    pub(crate) async fn parameter_status(&mut self, len: u64) -> Result<(), Failure> {
        let data = self.payload(len).await?;
        let mut pair = data
            .strip_suffix(&[0])
            .ok_or(Failure::Protocol("unterminated ParameterStatus"))?
            .split(|&c| c == 0);
        let (key, value) = match (pair.next(), pair.next(), pair.next()) {
            (Some(b"standard_conforming_strings"), Some(value), None) => {
                let standard = match value {
                    b"on" => true,
                    b"off" => false,
                    _ => {
                        return Err(Failure::Protocol(
                            "invalid standard_conforming_strings value",
                        ));
                    },
                };
                if let Some(obs) = &self.observation
                    && obs.standard_strings.swap(standard, Ordering::AcqRel) != standard
                {
                    // Parsed literals and caller-side placeholder scanning depend on this mode.
                    // A change via set_config() has no SET command tag.
                    obs.invalidate_statements();
                }
                (b"standard_conforming_strings".as_slice(), value)
            },
            (
                Some(key @ (b"role" | b"session_authorization" | b"search_path" | b"is_superuser")),
                Some(value),
                None,
            ) => {
                // Name resolution and privileges change; what a type OID means does not.
                // Stock PostgreSQL may report only is_superuser when the effective role changes.
                if let Some(obs) = &self.observation {
                    obs.invalidate_statements();
                }
                (key, value)
            },
            (Some(key), Some(value), None) if !key.is_empty() => {
                check_format(key, value)?;
                (key, value)
            },
            _ => return Err(Failure::Protocol("invalid ParameterStatus")),
        };
        if let Some(obs) = &self.observation {
            obs.parameters.write().insert(
                String::from_utf8_lossy(key).into_owned(),
                String::from_utf8_lossy(value).into_owned(),
            );
        }
        Ok(())
    }
    pub(crate) async fn payload(&mut self, length: u64) -> Result<Vec<u8>, Failure> {
        let mut data = Vec::new();
        self.append(length, &mut data).await?;
        Ok(data)
    }
    /// Append a complete frame or a bounded part of a streaming frame to caller-owned output.
    pub(crate) async fn append(&mut self, length: u64, data: &mut Vec<u8>) -> Result<(), Failure> {
        let read = (&mut self.socket).take(length).read_to_end(data).await?;
        if (read as u64) != length {
            return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
        }
        Ok(())
    }

    /// Decode a CommandComplete tag without attributing a driver-owned command to the borrower.
    pub(crate) async fn read_command_tag(&mut self, len: u64) -> Result<String, Failure> {
        let mut data = self.payload(len).await?;
        if data.pop() != Some(0) || data.contains(&0) {
            return Err(Failure::Protocol("invalid command tag"));
        }
        String::from_utf8(data).map_err(|_| Failure::Protocol("invalid command tag"))
    }
    pub(crate) async fn command_tag(&mut self, len: u64) -> Result<String, Failure> {
        let tag = self.read_command_tag(len).await?;
        // A borrower can shadow or release the innermost managed savepoint.
        // Neither the tag nor ReadyForQuery includes its name. Only a managed
        // owner checks this marker; driver-owned commands use the path below.
        if matches!(tag.as_str(), "SAVEPOINT" | "RELEASE")
            && let Some(obs) = &self.observation
        {
            let _first = obs
                .finish
                .compare_exchange(0, b'?', Ordering::AcqRel, Ordering::Acquire);
        }
        self.observe_command_tag(&tag);
        Ok(tag)
    }
    /// A managed command has a small, known set of possible tags. Bound its
    /// length before reading; it never has to become an owned SQL string.
    pub(crate) async fn read_control_tag<'a>(
        &mut self,
        len: u64,
        buffer: &'a mut [u8],
    ) -> Result<&'a str, Failure> {
        let invalid = Failure::Protocol("invalid transaction command tag");
        let Some(bytes) = usize::try_from(len).ok().and_then(|n| buffer.get_mut(..n)) else {
            return Err(invalid);
        };
        self.socket.read_exact(bytes).await?;
        let Some((&0, text)) = bytes.split_last() else {
            return Err(invalid);
        };
        str::from_utf8(text).map_err(|_| invalid)
    }
    pub(crate) fn observe_command_tag(&self, text: &str) {
        if let Some(obs) = &self.observation {
            if changes_types(text) {
                obs.changed_types();
            }
            // ROLLBACK TO SAVEPOINT shares this tag. Either form can undo a type change that
            // facts learned since then describe.
            if text == "ROLLBACK" && obs.types_changed_in_transaction.load(Ordering::Acquire) {
                obs.type_generation.fetch_add(1, Ordering::AcqRel);
            }
            if matches!(text, "DISCARD ALL" | "DISCARD TEMP") {
                obs.discard_temporary_types();
            }
            // Command tags are server facts, unlike a guess based on parsing user SQL.
            // A migration on another connection still needs explicit invalidation.
            let command = text.split(' ').next().unwrap_or(text);
            // COPY TO shares the tag; counting it as a write only skips a reuse.
            if matches!(command, "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "COPY") {
                obs.wrote_in_transaction.store(true, Ordering::Release);
            }
            let ends_scope = matches!(text, "ROLLBACK" | "COMMIT" | "PREPARE TRANSACTION");
            if matches!(
                command,
                "ALTER"
                    | "CREATE"
                    | "DROP"
                    | "GRANT"
                    | "REVOKE"
                    | "DO"
                    | "CALL"
                    | "SET"
                    | "RESET"
                    | "DEALLOCATE"
                    | "DISCARD"
            ) || (ends_scope && obs.scoped_signatures.load(Ordering::Acquire))
            {
                obs.invalidate_statements();
            } else if ends_scope && obs.scoped_metadata.load(Ordering::Acquire) {
                obs.metadata_epoch.fetch_add(1, Ordering::Release);
            }
            if text == "PREPARE" {
                obs.sql_prepared.store(true, Ordering::Release);
            }
            // ROLLBACK TO and ROLLBACK have the same command tag. A later control
            // command can make the final ReadyForQuery status insufficient to tell them apart.
            if matches!(
                text,
                "COMMIT" | "ROLLBACK" | "BEGIN" | "PREPARE TRANSACTION"
            ) {
                let _ambiguous =
                    obs.finish
                        .compare_exchange(b'R', b'?', Ordering::AcqRel, Ordering::Acquire);
            }
            if let Some(tag) = match text {
                "COMMIT" => Some(b'C'),
                "ROLLBACK" => Some(b'R'),
                "PREPARE TRANSACTION" => Some(b'?'),
                _ => None,
            } {
                let _first =
                    obs.finish
                        .compare_exchange(0, tag, Ordering::AcqRel, Ordering::Acquire);
            }
        }
    }
    /// Drain a split reader without reading ahead into the owning session's next frame.
    pub(crate) async fn drain_into(
        &mut self,
        length: u64,
        scratch: &mut [u8],
    ) -> Result<(), Failure> {
        let mut body = (&mut self.socket).take(length);
        while body.limit() != 0 {
            if body.read(scratch).await? == 0 {
                return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
            }
        }
        Ok(())
    }
}

/// Consume the five-byte backend frame header. The ordinary socket can read
/// it straight from its existing buffer; the duplex batch read half cannot
/// lend buffered bytes while its writer may hold the shared socket.
pub(crate) trait ReadHeader: AsyncRead + Unpin {
    fn read_header(&mut self) -> impl Future<Output = io::Result<[u8; 5]>> + Send;
}
impl<S: AsyncRead + AsyncWrite + Unpin + Send> ReadHeader for BufStream<S> {
    async fn read_header(&mut self) -> io::Result<[u8; 5]> {
        if let Some(&header) = self.fill_buf().await?.first_chunk::<5>() {
            self.consume(5);
            return Ok(header);
        }
        read_header_exact(self).await
    }
}
impl<S: AsyncRead + AsyncWrite + Unpin + Send> ReadHeader for ReadHalf<S> {
    async fn read_header(&mut self) -> io::Result<[u8; 5]> {
        read_header_exact(self).await
    }
}
async fn read_header_exact(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<[u8; 5]> {
    let mut header = [0; 5];
    reader.read_exact(&mut header).await?;
    Ok(header)
}
impl<S: ReadHeader> Wire<S> {
    /// Read a header and leave exactly `length` bytes for its consumer.
    pub(crate) async fn raw_header(&mut self) -> Result<(u8, u64), Failure> {
        let [tag, a, b, c, d] = self.socket.read_header().await?;
        let Some(length) = u32::try_from(i32::from_be_bytes([a, b, c, d]))
            .ok()
            .and_then(|n| n.checked_sub(4))
        else {
            return Err(Failure::Protocol("invalid backend message length"));
        };
        Ok((tag, u64::from(length)))
    }

    /// Read one operation message, processing interleaved session settings before returning it.
    pub(crate) async fn header(&mut self) -> Result<(u8, u64), Failure> {
        loop {
            let (tag, len) = self.raw_header().await?;
            if tag == b'E'
                && let Some(obs) = &self.observation
            {
                obs.invalidate_statements();
            }
            if tag != b'S' {
                return Ok((tag, len));
            }
            self.parameter_status(len).await?;
        }
    }
}
