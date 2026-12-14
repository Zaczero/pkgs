mod http;
mod websocket;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::{future, ptr};

use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::pybacked::{PyBackedBytes, PyBackedStr};
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyInt, PyList, PyString, PyWeakrefReference, SendOutput,
};
use pyo3_extra::dict;
use pyo3_extra::types::cast_exact_first;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, mpsc};
/// Everything only `http.response.zerocopysend` needs, which exists only on
/// Unix. Grouped so the extension leaves no trace in a build that cannot serve
/// it, rather than seven separately gated imports.
#[cfg(unix)]
use {
    pyo3::exceptions::{PyAttributeError, PyTypeError},
    pyo3::intern,
    rustix::fs::{FileType, fstat},
    std::fs::File,
    std::io,
};

use crate::async_util::{TryPush, try_push};
use crate::bridge::http::ReceiveWaitGuard;
pub(crate) use crate::bridge::http::{
    DisconnectWaiter, DisconnectWaiters, PyHttpReceive, PyHttpSend, RequestBodyCounter,
    RequestInputShared,
};
#[cfg(test)]
pub(crate) use crate::bridge::websocket::WebSocketSendDisposition;
pub(crate) use crate::bridge::websocket::{
    PyWebSocketReceive, PyWebSocketSend, WebSocketDisconnect, WebSocketInboundMessage,
    WebSocketInboundReceiver, WebSocketInboundSender, WebSocketSendBuffer, WebSocketSendState,
    websocket_inbound_channel,
};
use crate::error::{
    AsgiChannel, AsgiContainer, AsgiError, ErrorExt as _, H2CornError, HttpResponseError,
    WebSocketError,
};
use crate::http::app::HttpSendWaiter;
use crate::http::header::{
    ApplicationResponseField, RESPONSE_DEFAULT_BUILTIN_SLOTS, ResponseConnectionDirective,
    application_response_field, protocol_token_is_valid, split_commas_bytes,
    trailer_field_name_is_forbidden,
};
#[cfg(unix)]
use crate::http::pathsend::read_at;
use crate::http::types::{
    BytesStr, EarlyHintLinks, FinalResponseStatus, HttpStatusCode, ResponseHeaderName,
    ResponseHeaderValue, ResponseHeaders, ResponseTrailers,
};
use crate::pyapi::errors::into_pyerr;
use crate::pyloop::{
    CancelTicket, CatchUnwindFuture, PumpEvent, ResolveOp, ResolvePayload, Shard, WeakShard,
    new_rust_future, panic_message, runtime, spawn_observed_waiter,
};
use crate::runtime::H2InputCredit;
use crate::websocket::{
    SEC_WEBSOCKET_EXTENSIONS_HEADER_BYTES, SEC_WEBSOCKET_PROTOCOL_HEADER_BYTES, WebSocketCloseCode,
    close_code,
};

/// One declaration per outbound message type, per ASGI channel.
///
/// The enum, the interned-pointer fast path and the string fallback are all
/// generated from this list. Written out by hand they repeated every message
/// type three times, and omitting one from the pointer chain silently demoted
/// a canonical interned message to a string comparison on the hot path — a
/// slowdown with no wrong answer, so nothing would have caught it.
///
/// A variant may carry attributes, which reach every one of those places at
/// once. `#[cfg]` is the reason it exists: a message type the build cannot
/// serve should not have a name to resolve to, so gating it here makes the
/// wire string fall through to `unsupported_outbound_message` instead of
/// producing a variant with no handler.
macro_rules! asgi_outbound_types {
    (
        $name:ident, $channel:expr, $interned:ident, $resolve:ident {
            $($(#[$attr:meta])* $variant:ident => $wire:literal),+ $(,)?
        }
    ) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        enum $name {
            $($(#[$attr])* $variant),+
        }

        #[cfg(test)]
        impl $name {
            const WIRE_NAMES: &'static [(Self, &'static str)] =
                &[$($(#[$attr])* (Self::$variant, $wire)),+];
        }

        impl AsgiMessage<'_> {
            fn $interned(&self) -> Option<$name> {
                static INTERNED: pyo3::sync::PyOnceLock<Box<[(Py<PyString>, $name)]>> =
                    pyo3::sync::PyOnceLock::new();
                let py = self.message_type.py();
                let message_type = self.message_type.as_ptr();
                let table = INTERNED.get_or_init(py, || {
                    let mut entries = Vec::new();
                    $(
                        $(#[$attr])*
                        entries.push((PyString::intern(py, $wire).unbind(), $name::$variant));
                    )+
                    entries.into_boxed_slice()
                });
                for (interned, variant) in table {
                    if ptr::eq(message_type, interned.as_ptr()) {
                        return Some(*variant);
                    }
                }
                None
            }

            fn $resolve(&self) -> Result<$name, H2CornError> {
                self.$interned().map_or_else(
                    || match self.message_type()? {
                        $($(#[$attr])* $wire => Ok($name::$variant),)+
                        message_type => {
                            AsgiError::unsupported_outbound_message($channel, message_type).err()
                        },
                    },
                    Ok,
                )
            }
        }
    };
}

macro_rules! asgi_item {
    ($fn:ident, $name:literal) => {
        fn $fn(&self) -> Result<Option<Bound<'py, PyAny>>, H2CornError> {
            self.dict
                .get_item(pyo3::intern!(self.dict.py(), $name))
                .map_err(H2CornError::from)
        }
    };
}

/// Small event queues are appropriate for HTTP body chunks and outbound ASGI
/// notifications. Complete inbound WebSocket messages are byte-accounted in
/// `bridge::websocket`; giving all three one capacity hid their very different
/// retention costs.
pub(crate) const HTTP_ASGI_QUEUE_CAPACITY: usize = 32;
pub(crate) const WEBSOCKET_OUTBOUND_QUEUE_CAPACITY: usize = 32;
pub(crate) const WEBSOCKET_INBOUND_BYTE_CAPACITY: usize = 16 * 1024 * 1024;

asgi_outbound_types! {
    HttpOutboundType, AsgiChannel::Http, interned_http_outbound_type, http_outbound_type {
        Start => "http.response.start",
        Body => "http.response.body",
        ByteSpan => "h2corn.http.bytespan",
        Pathsend => "http.response.pathsend",
        #[cfg(unix)]
        ZeroCopySend => "http.response.zerocopysend",
        Trailers => "http.response.trailers",
        EarlyHint => "http.response.early_hint",
    }
}

asgi_outbound_types! {
    WebSocketOutboundType,
    AsgiChannel::WebSocket,
    interned_websocket_outbound_type,
    websocket_outbound_type {
        Accept => "websocket.accept",
        Send => "websocket.send",
        Close => "websocket.close",
        HttpResponseStart => "websocket.http.response.start",
        HttpResponseBody => "websocket.http.response.body",
        Utf8 => "h2corn.websocket.utf8",
    }
}

#[derive(Debug)]
pub(crate) enum HttpInboundEvent {
    Request {
        body: Bytes,
        more_body: bool,
        credit: Option<H2InputCredit>,
    },
    RequestBatch {
        bodies: Vec<Bytes>,
        body_bytes: usize,
        more_body: bool,
        credit: Option<H2InputCredit>,
    },
    HttpDisconnect,
}

#[derive(Debug)]
pub(crate) enum WebSocketInboundEvent {
    Connect,
    ReceiveBytes(Bytes),
    ReceiveText(BytesStr),
    Disconnect {
        code: WebSocketCloseCode,
        reason: Option<BytesStr>,
    },
}

/// A choice for one receive, never a setting on the connection or queued message.
#[derive(Clone, Copy)]
enum TextFormat {
    Unicode,
    Utf8,
}

#[derive(Debug)]
pub(crate) enum HttpOutboundEvent {
    Start {
        status: FinalResponseStatus,
        headers: ResponseHeaders,
        trailers: bool,
        directive: ResponseConnectionDirective,
    },
    Body {
        body: PayloadBytes,
        more_body: bool,
    },
    PathSend {
        path: PathBuf,
    },
    /// One `http.response.zerocopysend` segment.
    ///
    /// The descriptor is already ours: it is duplicated at parse time, while
    /// the application's `send()` is still on the stack. The spec leaves the
    /// original with the application — *"ASGI servers are not responsible for
    /// closing descriptors"* — so it may be closed the instant `send()`
    /// returns, which would otherwise pull the file out from under an
    /// in-flight sendfile.
    #[cfg(unix)]
    ZeroCopySend {
        file: File,
        /// Where to start reading, already resolved: the explicit `offset` when
        /// the application gave one, otherwise the descriptor's current
        /// position, which the spec names as the default.
        ///
        /// Reads are positional from here in **both** cases. The duplicate
        /// shares its file *description* — and therefore its position — with
        /// the application's own object, so sequential reads would drag that
        /// position along under an application still using the file. Resolving
        /// the default once, here, honours "current position" without ever
        /// moving it.
        start: u64,
        len: usize,
        more_body: bool,
    },
    Trailers {
        headers: ResponseTrailers,
        more_trailers: bool,
    },
    /// RFC 8297 103. Carries only its `link` values -- see `EarlyHintLinks`.
    EarlyHint(EarlyHintLinks),
}

#[derive(Debug)]
pub(crate) enum WebSocketOutboundEvent {
    Accept {
        subprotocol: Option<PyBackedStr>,
        headers: ResponseHeaders,
    },
    SendBytes(PayloadBytes),
    SendText(PyBackedStr),
    SendUtf8(PyBackedBytes),
    Close {
        code: WebSocketCloseCode,
        reason: Option<PyBackedStr>,
    },
    HttpResponseStart {
        status: FinalResponseStatus,
        headers: ResponseHeaders,
        directive: ResponseConnectionDirective,
    },
    HttpResponseBody {
        body: PayloadBytes,
        more_body: bool,
    },
}

impl WebSocketOutboundEvent {
    pub(crate) const fn message_type(&self) -> &'static str {
        match self {
            Self::Accept { .. } => "websocket.accept",
            Self::SendBytes(_) | Self::SendText(_) => "websocket.send",
            Self::SendUtf8(_) => "h2corn.websocket.utf8",
            Self::Close { .. } => "websocket.close",
            Self::HttpResponseStart { .. } => "websocket.http.response.start",
            Self::HttpResponseBody { .. } => "websocket.http.response.body",
        }
    }
}

#[derive(Debug)]
/// An outbound payload that owns its bytes, whoever produced them.
///
/// Text carries its Python owner rather than a copy: a WebSocket message the
/// application sent as `str` is written straight from the interpreter's buffer,
/// exactly like `bytes`.
pub(crate) enum PayloadBytes {
    Rust(Bytes),
    Python(PyBackedBytes),
    Span(Box<ByteSpan>),
    Text(PyBackedStr),
}

/// A checked interval of immutable bytes. Box only the uncommon span so it
/// does not enlarge every response event and WebSocket frame.
#[derive(Debug)]
pub(crate) struct ByteSpan {
    owner: PyBackedBytes,
    range: std::ops::Range<usize>,
}

impl PayloadBytes {
    /// Even a tiny slice pins the entire owner until the writer drops it.
    pub(crate) fn retained_len(&self) -> usize {
        match self {
            Self::Span(span) => span.owner.len(),
            Self::Rust(_) | Self::Python(_) | Self::Text(_) => self.len(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Rust(bytes) => bytes.as_ref(),
            Self::Python(bytes) => bytes.as_ref(),
            Self::Span(span) => span
                .owner
                .get(span.range.clone())
                .expect("span was checked against immutable bytes"),
            Self::Text(text) => text.as_bytes(),
        }
    }
}

impl AsRef<[u8]> for PayloadBytes {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Bytes> for PayloadBytes {
    fn from(value: Bytes) -> Self {
        Self::Rust(value)
    }
}

impl From<PyBackedBytes> for PayloadBytes {
    fn from(value: PyBackedBytes) -> Self {
        Self::Python(value)
    }
}

impl From<PyBackedStr> for PayloadBytes {
    fn from(value: PyBackedStr) -> Self {
        Self::Text(value)
    }
}

type ParsedHeaderPair = (ResponseHeaderName, ResponseHeaderValue);

struct AsgiMessage<'py> {
    dict: &'py Bound<'py, PyDict>,
    message_type: Bound<'py, PyString>,
}

impl<'py> AsgiMessage<'py> {
    asgi_item!(headers_item, "headers");
    asgi_item!(trailers_item, "trailers");
    asgi_item!(body_item, "body");
    asgi_item!(more_body_item, "more_body");
    asgi_item!(path_item, "path");
    #[cfg(unix)]
    asgi_item!(file_item, "file");
    asgi_item!(offset_item, "offset");
    asgi_item!(count_item, "count");
    asgi_item!(links_item, "links");
    asgi_item!(more_trailers_item, "more_trailers");
    asgi_item!(subprotocol_item, "subprotocol");
    asgi_item!(text_item, "text");
    asgi_item!(bytes_item, "bytes");
    asgi_item!(code_item, "code");
    asgi_item!(reason_item, "reason");
    asgi_item!(status_item, "status");

    fn parse(dict: &'py Bound<'py, PyDict>) -> Result<Self, H2CornError> {
        let value = dict
            .get_item(pyo3::intern!(dict.py(), "type"))
            .map_err(H2CornError::from)?
            .ok_or_else(|| AsgiError::missing_field(AsgiContainer::Message, "type").into_error())?;
        let message_type = match value.cast_into_exact::<PyString>() {
            Ok(value) => value,
            Err(error) => {
                let value = error.into_inner();
                match value.cast_into::<PyString>() {
                    Ok(value) => value,
                    Err(error) => {
                        let value = error.into_inner();
                        return Err(field_type_error(
                            AsgiContainer::Message,
                            "type",
                            "a str",
                            &value,
                        ));
                    },
                }
            },
        };
        Ok(Self { dict, message_type })
    }

    fn message_type(&self) -> Result<&str, H2CornError> {
        self.message_type.to_str().map_err(H2CornError::from)
    }

    fn require(
        container: AsgiContainer,
        field: &'static str,
        value: Option<Bound<'py, PyAny>>,
    ) -> Result<Bound<'py, PyAny>, H2CornError> {
        value.ok_or_else(|| AsgiError::missing_field(container, field).into_error())
    }

    fn optional_item(value: Option<Bound<'py, PyAny>>) -> Option<Bound<'py, PyAny>> {
        value.filter(|value| !value.is_none())
    }

    fn bool_or_false(
        container: AsgiContainer,
        field: &'static str,
        value: Option<Bound<'py, PyAny>>,
    ) -> Result<bool, H2CornError> {
        value.map_or(Ok(false), |value| {
            cast_exact_first::<PyBool>(&value)
                .map(PyBoolMethods::is_true)
                .map_err(|_| field_type_error(container, field, "a bool", &value))
        })
    }

    fn payload_bytes_or_empty(
        container: AsgiContainer,
        field: &'static str,
        value: Option<Bound<'py, PyAny>>,
    ) -> Result<PayloadBytes, H2CornError> {
        value.map_or_else(
            || Ok(PayloadBytes::from(Bytes::new())),
            |value| extract_payload_bytes(container, field, &value),
        )
    }

    fn application_response_headers(
        &self,
        container: AsgiContainer,
    ) -> Result<(ResponseHeaders, ResponseConnectionDirective), H2CornError> {
        parse_application_response_headers(container, self.headers_item()?)
    }

    fn response_trailers(&self, container: AsgiContainer) -> Result<ResponseTrailers, H2CornError> {
        parse_response_trailers(container, self.headers_item()?)
    }

    fn status(&self, container: AsgiContainer) -> Result<HttpStatusCode, H2CornError> {
        let value = Self::require(container, "status", self.status_item()?)?;
        let status = cast_exact_first::<PyInt>(&value)
            .map_err(|_| field_type_error(container, "status", "an int", &value))?
            .extract::<i64>()
            .map_err(|_| HttpResponseError::StatusOutsideSigned64BitRange { container })?;
        let status = u16::try_from(status)
            .map_err(|_| HttpResponseError::StatusMustBeThreeDigitCode { container, status })?;
        HttpStatusCode::new(status).ok_or_else(|| {
            HttpResponseError::StatusMustBeThreeDigitCode {
                container,
                status: i64::from(status),
            }
            .into_error()
        })
    }

    fn trailers_flag(&self, container: AsgiContainer) -> Result<bool, H2CornError> {
        Self::bool_or_false(container, "trailers", self.trailers_item()?)
    }

    fn body_or_empty(&self, container: AsgiContainer) -> Result<PayloadBytes, H2CornError> {
        Self::payload_bytes_or_empty(container, "body", self.body_item()?)
    }

    fn byte_span(&self, container: AsgiContainer) -> Result<PayloadBytes, H2CornError> {
        let body = Self::require(container, "body", self.body_item()?)?;
        let bytes = cast_exact_first::<PyBytes>(&body)
            .map_err(|_| field_type_error(container, "body", "bytes", &body))?;
        let offset = Self::require(container, "offset", self.offset_item()?)?;
        let count = Self::require(container, "count", self.count_item()?)?;
        let start = extract_unsigned(container, "offset", &offset)?;
        let len = extract_unsigned(container, "count", &count)?;
        let end = start
            .checked_add(len)
            .filter(|&end| end <= bytes.as_bytes().len() as u64)
            .ok_or(HttpResponseError::ByteSpanOutOfBounds)?;
        if len == 0 {
            return Ok(Bytes::new().into());
        }
        let owner = PyBackedBytes::from(bytes.to_owned());
        if len == owner.len() as u64 {
            return Ok(owner.into());
        }
        // Both indices fit usize because the end fits the backing slice.
        Ok(PayloadBytes::Span(Box::new(ByteSpan {
            owner,
            range: start as usize..end as usize,
        })))
    }

    fn more_body_flag(&self, container: AsgiContainer) -> Result<bool, H2CornError> {
        Self::bool_or_false(container, "more_body", self.more_body_item()?)
    }

    /// The `link` values of an `http.response.early_hint`.
    ///
    /// Any iterable of `bytes` is accepted, including a generator, and order
    /// and duplicates are preserved: RFC 8288 grammar is not parsed here
    /// because a Link value is inert application data to this server. An
    /// empty iterable is valid and produces a bare 103.
    fn early_hint_links(&self, container: AsgiContainer) -> Result<EarlyHintLinks, H2CornError> {
        let value = Self::require(container, "links", self.links_item()?)?;
        // A failure inside `__iter__`/`__next__` belongs to the application's
        // producer, not to the type of `links` -- propagate it rather than
        // reporting a `TypeError` the caller cannot act on.
        let iterator = value.try_iter().map_err(H2CornError::from)?;
        let mut links = Vec::new();
        for item in iterator {
            let item = item.map_err(H2CornError::from)?;
            let bytes = PyBackedBytes::from(
                cast_exact_first::<PyBytes>(&item)
                    .map_err(|_| field_type_error(container, "links", "bytes", &item))?
                    .to_owned(),
            );
            // The type is right and the value is not: CR/LF or a control byte
            // in a field value is a `ValueError`, exactly as it is for an
            // ordinary response header.
            let link = ResponseHeaderValue::from_python(bytes)
                .ok_or_else(|| H2CornError::from(HttpResponseError::InvalidResponseHeaderValue))?;
            links.push(link);
        }
        Ok(EarlyHintLinks::new(links))
    }

    fn path(&self, container: AsgiContainer) -> Result<PathBuf, H2CornError> {
        let value = Self::require(container, "path", self.path_item()?)?;
        Ok(PathBuf::from(
            extract_backed_str(container, "path", &value)?.as_str(),
        ))
    }

    fn more_trailers_flag(&self, container: AsgiContainer) -> Result<bool, H2CornError> {
        Self::bool_or_false(container, "more_trailers", self.more_trailers_item()?)
    }

    /// The descriptor, range and continuation flag of an
    /// `http.response.zerocopysend`.
    ///
    /// Unix only, because the whole message is: `std::os::fd` does not exist on
    /// Windows, and a CRT file descriptor there is a different object needing
    /// its own duplication and metadata handling. The extension is not
    /// advertised where this is not compiled, so an application never sees a
    /// capability the server cannot honour.
    ///
    /// The duplicate is taken here, synchronously, because this is the closest
    /// this server can get to the moment the application still holds the
    /// descriptor.
    #[cfg(unix)]
    fn zerocopysend(&self, container: AsgiContainer) -> Result<(File, u64, usize), H2CornError> {
        use std::os::fd::RawFd;

        let value = Self::require(container, "file", self.file_item()?)?;
        // The spec's field is a file *object*, not a raw descriptor. A missing
        // or non-callable `fileno` is a wrong type; a `fileno()` that raises --
        // a closed file raises `ValueError` -- is the application's own error
        // and is propagated rather than relabelled as a type problem.
        let fileno = match value.call_method0(intern!(value.py(), "fileno")) {
            Ok(fileno) => fileno,
            Err(err)
                if err.is_instance_of::<PyAttributeError>(value.py())
                    || err.is_instance_of::<PyTypeError>(value.py()) =>
            {
                return Err(field_type_error(
                    container,
                    "file",
                    "an object with fileno()",
                    &value,
                ));
            },
            Err(err) => return Err(err.into()),
        };
        let raw = fileno.extract::<RawFd>().map_err(|_| {
            field_type_error(container, "file", "fileno() returning an int", &fileno)
        })?;

        let duplicated = crate::server::dup_raw_fd_cloexec(raw).map_err(H2CornError::from)?;

        let (file, size) = value.py().detach(move || {
            let metadata =
                fstat(&duplicated).map_err(|err| H2CornError::from(io::Error::from(err)))?;
            // sendfile requires a regular file as its input, and a directory or
            // socket here is an application bug rather than a transport condition.
            if FileType::from_raw_mode(metadata.st_mode) != FileType::RegularFile {
                return HttpResponseError::ZeroCopySendNotRegularFile.err();
            }
            // Readability is checked here rather than discovered by the first read:
            // an `O_WRONLY` or `O_PATH` descriptor fails only once the response
            // head is already committed, where the application can no longer
            // substitute a fallback.
            let flags = rustix::fs::fcntl_getfl(&duplicated)
                .map_err(|err| H2CornError::from(io::Error::from(err)))?;
            let is_path_only = {
                #[cfg(any(target_os = "linux", target_os = "android"))]
                {
                    flags.contains(rustix::fs::OFlags::PATH)
                }
                #[cfg(not(any(target_os = "linux", target_os = "android")))]
                {
                    false
                }
            };
            if flags & rustix::fs::OFlags::ACCMODE == rustix::fs::OFlags::WRONLY || is_path_only {
                return HttpResponseError::ZeroCopySendNotReadable.err();
            }
            let file = File::from(duplicated);
            Ok((file, u64::try_from(metadata.st_size).unwrap_or(0)))
        })?;

        let offset = Self::optional_item(self.offset_item()?)
            .map(|value| extract_unsigned(container, "offset", &value))
            .transpose()?;
        let count = Self::optional_item(self.count_item()?)
            .map(|value| extract_unsigned(container, "count", &value))
            .transpose()?;

        value.py().detach(move || {
            // "Defaults to current position if absent". Read once, here, and never
            // advanced: the duplicate shares its file *description* -- and so its
            // position -- with the object the application still holds.
            let start = match offset {
                Some(offset) => offset,
                None => rustix::fs::seek(&file, rustix::fs::SeekFrom::Current(0))
                    .map_err(|err| H2CornError::from(io::Error::from(err)))?,
            };
            let available = size.saturating_sub(start);
            let len = usize::try_from(count.map_or(available, |count| count.min(available)))
                .map_err(|_| {
                    H2CornError::from(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "zerocopysend length does not fit usize",
                    ))
                })?;

            // "Until its end" is an I/O condition; `st_size` is only a snapshot of
            // it. They disagree on the synthetic filesystems: `/proc/version` is a
            // regular, seekable file reporting `st_size == 0` that nonetheless
            // reads its contents. Believing the metadata there would answer an
            // empty body and call it a complete response, so the disagreement is
            // detected and reported instead of served.
            if len == 0 && count.is_none() {
                let mut probe = [0_u8; 1];
                if read_at(&file, &mut probe, start).map_err(H2CornError::from)? != 0 {
                    return HttpResponseError::ZeroCopySendLengthUnknown.err();
                }
            }

            Ok((file, start, len))
        })
    }

    fn optional_backed_str(
        container: AsgiContainer,
        field: &'static str,
        value: Option<Bound<'py, PyAny>>,
    ) -> Result<Option<PyBackedStr>, H2CornError> {
        Self::optional_item(value)
            .map(|value| extract_backed_str(container, field, &value))
            .transpose()
    }

    fn subprotocol(&self, container: AsgiContainer) -> Result<Option<PyBackedStr>, H2CornError> {
        Self::optional_backed_str(container, "subprotocol", self.subprotocol_item()?)
    }

    fn close_code_or_default(
        &self,
        container: AsgiContainer,
    ) -> Result<WebSocketCloseCode, H2CornError> {
        Self::optional_item(self.code_item()?).map_or(Ok(close_code::NORMAL), |value| {
            let code = cast_exact_first::<PyInt>(&value)
                .map_err(|_| field_type_error(container, "code", "an int", &value))?
                .extract::<u16>()
                .map_err(|_| WebSocketError::CloseCodeInvalid.into_error())?;
            WebSocketCloseCode::new(code)
                .ok_or_else(|| WebSocketError::CloseCodeInvalid.into_error())
        })
    }

    fn reason(&self, container: AsgiContainer) -> Result<Option<PyBackedStr>, H2CornError> {
        Self::optional_backed_str(container, "reason", self.reason_item()?)
    }

    fn websocket_send_payload(&self) -> Result<WebSocketOutboundEvent, H2CornError> {
        match (
            Self::optional_item(self.text_item()?),
            Self::optional_item(self.bytes_item()?),
        ) {
            (Some(value), None) => Ok(WebSocketOutboundEvent::SendText(extract_backed_str(
                AsgiContainer::WebSocketSend,
                "text",
                &value,
            )?)),
            (None, Some(value)) => Ok(WebSocketOutboundEvent::SendBytes(extract_payload_bytes(
                AsgiContainer::WebSocketSend,
                "bytes",
                &value,
            )?)),
            _ => AsgiError::WebSocketSendRequiresExactlyOnePayload.err(),
        }
    }

    fn websocket_utf8(&self) -> Result<WebSocketOutboundEvent, H2CornError> {
        let container = AsgiContainer::WebSocketUtf8;
        let value = Self::require(container, "bytes", self.bytes_item()?)?;
        let data = value.cast_into_exact::<PyBytes>().map_err(|error| {
            field_type_error(container, "bytes", "exact bytes", &error.into_inner())
        })?;
        // Validate before admission. The immutable owner stays with the frame,
        // so the bytes cannot change between this check and the write.
        str::from_utf8(data.as_bytes()).map_err(|_| WebSocketError::InvalidUtf8)?;
        Ok(WebSocketOutboundEvent::SendUtf8(PyBackedBytes::from(data)))
    }
}

#[pyclass(name = "_ReadyAwaitable", immutable_type, freelist = 32)]
struct ReadyAwaitable {
    result: Option<Py<PyAny>>,
}

impl ReadyAwaitable {
    fn take_ready(&mut self) -> PyResult<Py<PyAny>> {
        self.result
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("awaitable was already awaited"))
    }
}

#[pymethods]
impl ReadyAwaitable {
    fn send(&mut self, py: Python<'_>, _value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.__next__(py)
    }

    fn __am_send__(&mut self, _value: &Bound<'_, PyAny>) -> PyResult<SendOutput<Py<PyAny>>> {
        self.take_ready().map(SendOutput::Return)
    }

    fn close(&mut self) {
        self.result = None;
    }

    const fn __await__(self_: Py<Self>) -> Py<Self> {
        self_
    }

    const fn __iter__(self_: Py<Self>) -> Py<Self> {
        self_
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let result = self.take_ready()?;
        // Inbound events are dicts, so CPython can take StopIteration.value
        // directly from the object instead of unpacking an argument tuple.
        debug_assert!(result.bind(py).is_exact_instance_of::<PyDict>());
        Err(PyStopIteration::new_err(result))
    }
}

/// A stateless, re-awaitable awaitable that always resolves to `None`.
///
/// Every successful ASGI `send()` resolves to `None`, so instead of building a
/// fresh awaitable per send we hand out a reference to one cached instance per
/// shard. It holds no state, so repeated or concurrent awaits are safe.
/// Neither iterator exhaustion nor the send slot needs to set a Python
/// exception; only a direct Python call to `.send()` raises `StopIteration`.
#[pyclass(frozen, immutable_type, name = "_ReadyNone")]
pub(crate) struct ReadyNone;

#[pymethods]
impl ReadyNone {
    fn send(&self, _value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        Err(PyStopIteration::new_err(()))
    }

    fn __am_send__(&self, py: Python<'_>, _value: &Bound<'_, PyAny>) -> SendOutput<Py<PyAny>> {
        SendOutput::Return(py.None())
    }

    const fn close(&self) {}

    const fn __await__(self_: Py<Self>) -> Py<Self> {
        self_
    }

    const fn __iter__(self_: Py<Self>) -> Py<Self> {
        self_
    }

    const fn __next__(&self) -> Option<Py<PyAny>> {
        None
    }
}

/// A receive guard covers one pull through publication or cancellation.
/// Both pull paths must serve a returned event before consuming new input.
pub(crate) trait EventSource: Send + pyo3::marker::Ungil + 'static {
    type Event: Send + pyo3::marker::Ungil + 'static;

    fn pull(&mut self) -> impl future::Future<Output = Self::Event> + Send + '_;

    fn try_pull(&mut self) -> Option<Self::Event>;

    /// Return the unpublished event to its input owner unless already retired.
    fn requeue(&mut self, event: Self::Event);

    /// If input has been retired, this event supersedes any undelivered data.
    fn retired_event(&self) -> Option<Self::Event> {
        None
    }

    /// Mark a slow-path waiter as live. Request ownership uses this to
    /// distinguish an application already awaiting disconnect from an
    /// abandoned task that can be cancelled immediately.
    fn wait_signal(&self) -> Option<Arc<RequestInputShared>> {
        None
    }
}

/// Resolve payload for a consumed receive event: convert on the loop thread,
/// or give the event back after a cancellation race.
struct ReceiveResolve<S: EventSource> {
    event: S::Event,
    guard: OwnedMutexGuard<S>,
    build_event: fn(Python<'_>, &S::Event) -> PyResult<Py<PyAny>>,
}

impl<S: EventSource> ResolveOp for ReceiveResolve<S> {
    fn convert(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // The worker can pull data just before retirement but the loop may
        // not run until afterwards. The original event still owns its credit.
        let terminal = self.guard.retired_event();
        (self.build_event)(py, terminal.as_ref().unwrap_or(&self.event))
    }

    fn requeue(self: Box<Self>) {
        let Self {
            event, mut guard, ..
        } = *self;
        guard.requeue(event);
    }
}

pub(crate) fn ready_awaitable(py: Python<'_>, result: Py<PyAny>) -> PyResult<Bound<'_, PyAny>> {
    Ok(Py::new(py, ReadyAwaitable {
        result: Some(result),
    })?
    .into_bound(py)
    .into_any())
}

struct ParkedReceive {
    ticket: u64,
    shard: Shard,
    fut: Py<PyWeakrefReference>,
    wait_guard: Option<ReceiveWaitGuard>,
}

#[derive(Default)]
struct ReceiveWaiterQueue {
    next_ticket: u64,
    queue: VecDeque<ParkedReceive>,
    active_ticket: Option<u64>,
    active_cancelled: bool,
    worker_running: bool,
    driver_dropped: bool,
}

impl ReceiveWaiterQueue {
    #[expect(
        clippy::missing_const_for_fn,
        reason = "VecDeque::is_empty is not const on Kani's bundled rustc"
    )]
    fn is_idle(&self) -> bool {
        self.active_ticket.is_none() && self.queue.is_empty()
    }

    fn is_cancelled(&self, ticket: u64) -> bool {
        self.active_ticket == Some(ticket) && self.active_cancelled
    }
}

struct ReceiveDriverShared<S: EventSource> {
    source: Arc<Mutex<S>>,
    waiter: SyncMutex<ReceiveWaiterQueue>,
    wake: Notify,
    cancel_notify: Notify,
}

impl<S: EventSource> CancelTicket for ReceiveDriverShared<S> {
    fn cancel(&self, ticket: u64) {
        let mut queue = self.waiter.lock();
        if queue.active_ticket == Some(ticket) {
            queue.active_cancelled = true;
            drop(queue);
            self.cancel_notify.notify_one();
            return;
        }
        let pos = queue.queue.iter().position(|entry| entry.ticket == ticket);
        let removed = pos.and_then(|index| queue.queue.remove(index));
        drop(queue);
        drop(removed);
    }
}

/// Persistent per-stream receive coordinator.
///
/// The first parked `receive()` lazily spawns one Tokio worker task that stays
/// alive for subsequent parked receives on the same stream, avoiding a per-chunk
/// `tokio::spawn` while preserving FIFO ordering, cancellation, and requeueing.
pub(crate) struct ReceiveDriver<S: EventSource> {
    shared: Arc<ReceiveDriverShared<S>>,
}

impl<S: EventSource> ReceiveDriver<S> {
    pub(crate) fn new(source: S) -> Self {
        Self {
            shared: Arc::new(ReceiveDriverShared {
                source: Arc::new(Mutex::new(source)),
                waiter: SyncMutex::new(ReceiveWaiterQueue::default()),
                wake: Notify::new(),
                cancel_notify: Notify::new(),
            }),
        }
    }
}

impl<S: EventSource> Drop for ReceiveDriver<S> {
    fn drop(&mut self) {
        let mut queue = self.shared.waiter.lock();
        queue.driver_dropped = true;
        drop(queue);
        self.shared.wake.notify_one();
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the receive guard travels with the event until it is committed or requeued"
)]
async fn run_receive_worker<S: EventSource>(
    shared: Arc<ReceiveDriverShared<S>>,
    build_event: fn(Python<'_>, &S::Event) -> PyResult<Py<PyAny>>,
) {
    loop {
        let next = loop {
            let notified = shared.wake.notified();
            let step = {
                let mut queue = shared.waiter.lock();
                if let Some(entry) = queue.queue.pop_front() {
                    queue.active_ticket = Some(entry.ticket);
                    queue.active_cancelled = false;
                    Some(Some(entry))
                } else if queue.driver_dropped {
                    queue.worker_running = false;
                    Some(None)
                } else {
                    None
                }
            };
            match step {
                Some(Some(entry)) => break entry,
                Some(None) => return,
                None => notified.await,
            }
        };

        let ParkedReceive {
            ticket,
            shard,
            fut,
            wait_guard,
        } = next;

        let outcome = CatchUnwindFuture(async {
            let cancel = async {
                loop {
                    let notified = shared.cancel_notify.notified();
                    if shared.waiter.lock().is_cancelled(ticket) {
                        return;
                    }
                    notified.await;
                }
            };
            let pull = async {
                let mut guard = Arc::clone(&shared.source).lock_owned().await;
                let wait_guard = wait_guard
                    .or_else(|| guard.wait_signal().and_then(|signal| signal.begin_wait()));
                let event = guard.pull().await;
                let payload = ResolvePayload::Op(Box::new(ReceiveResolve {
                    event,
                    guard,
                    build_event,
                }));
                (payload, wait_guard)
            };
            tokio::select! {
                biased;
                () = cancel => None,
                result = pull => Some(result),
            }
        })
        .await;

        {
            let mut queue = shared.waiter.lock();
            if queue.active_ticket == Some(ticket) {
                queue.active_ticket = None;
                queue.active_cancelled = false;
            }
        }

        match outcome {
            Ok(Some((payload, wait_guard))) => {
                shard.push(PumpEvent::Resolve { fut, payload });
                // Drop strictly after pushing `PumpEvent::Resolve`, preserving
                // the cancellation ordering handshake with request-input producers.
                drop(wait_guard);
            },
            Ok(None) => {
                drop(fut);
            },
            Err(panic_payload) => {
                let detail = format!(
                    "background task failed: {}",
                    panic_message(panic_payload.as_ref())
                );
                crate::server::report_failure(
                    shard.log_format,
                    "receive waiter",
                    Err(H2CornError::from(std::io::Error::other(detail.clone()))),
                );
                shard.push(PumpEvent::Resolve {
                    fut,
                    payload: ResolvePayload::Simple(Box::new(move |_| {
                        Err(PyRuntimeError::new_err(detail))
                    })),
                });
            },
        }
    }
}

pub(crate) fn receive_or_await<'py, S>(
    py: Python<'py>,
    shard: &WeakShard,
    driver: &ReceiveDriver<S>,
    build_event: fn(Python<'_>, &S::Event) -> PyResult<Py<PyAny>>,
    disconnected: impl FnOnce() -> S::Event,
) -> PyResult<Bound<'py, PyAny>>
where
    S: EventSource,
{
    let wait_signal = if let Ok(mut guard) = driver.shared.source.try_lock() {
        if driver.shared.waiter.lock().is_idle()
            && let Some(event) = guard.try_pull()
        {
            return ready_awaitable(py, build_event(py, &event)?);
        }
        guard.wait_signal()
    } else {
        None
    };
    // Register the common uncontended waiter before returning the awaitable
    // to Python. A peer can close immediately after receive() is called; the
    // producer must not mistake that scheduling window for an abandoned app.
    let Some(shard) = shard.upgrade() else {
        return ready_awaitable(py, build_event(py, &disconnected())?);
    };
    let wait_guard = wait_signal.and_then(|signal| signal.begin_wait());

    // Slow path: a duck future resolved through the pump by this stream's
    // persistent waiter task. Cancellation either unblocks the waiter before it
    // consumes (mpsc recv is cancel-safe) or the pump requeues the in-flight event.
    let fut = new_rust_future(py, &shard)?;
    let waiter_fut = PyWeakrefReference::new(fut.bind(py).as_any())?.unbind();
    let (ticket, should_spawn) = {
        let mut queue = driver.shared.waiter.lock();
        let ticket = queue.next_ticket;
        queue.next_ticket = ticket.wrapping_add(1);
        queue.queue.push_back(ParkedReceive {
            ticket,
            shard,
            fut: waiter_fut,
            wait_guard,
        });
        let should_spawn = !queue.worker_running;
        if should_spawn {
            queue.worker_running = true;
        }
        drop(queue);
        (ticket, should_spawn)
    };
    let cancel_target: Arc<dyn CancelTicket> = Arc::clone(&driver.shared) as Arc<dyn CancelTicket>;
    fut.get().set_cancel_ticket(cancel_target, ticket);
    if should_spawn {
        runtime().spawn(run_receive_worker(Arc::clone(&driver.shared), build_event));
    } else {
        driver.shared.wake.notify_one();
    }
    Ok(fut.into_bound(py).into_any())
}

pub(crate) fn build_http_inbound_event(
    py: Python<'_>,
    event: HttpInboundEvent,
) -> PyResult<Py<PyAny>> {
    let result = build_http_inbound_event_ref(py, &event);
    if let HttpInboundEvent::Request {
        credit: Some(credit),
        ..
    }
    | HttpInboundEvent::RequestBatch {
        credit: Some(credit),
        ..
    } = event
    {
        credit.release();
    }
    result
}

fn build_http_inbound_event_ref(py: Python<'_>, event: &HttpInboundEvent) -> PyResult<Py<PyAny>> {
    let dict = match event {
        HttpInboundEvent::Request {
            body, more_body, ..
        } => dict!(py, {
            "type" => "http.request",
            if !body.is_empty() => {
                "body" => PyBytes::new(py, body.as_ref()),
            },
            if *more_body => {
                "more_body" => true,
            },
        }),
        HttpInboundEvent::RequestBatch {
            bodies,
            body_bytes,
            more_body,
            ..
        } => {
            debug_assert_eq!(*body_bytes, bodies.iter().map(Bytes::len).sum::<usize>());
            let body = PyBytes::from_slices(py, bodies.iter().map(Bytes::as_ref))?;
            dict!(py, {
                "type" => "http.request",
                "body" => body,
                if *more_body => {
                    "more_body" => true,
                },
            })
        },
        HttpInboundEvent::HttpDisconnect => dict!(py, {
            "type" => "http.disconnect",
        }),
    };
    Ok(dict.into_any().unbind())
}

fn build_websocket_inbound_event_ref(
    py: Python<'_>,
    event: &WebSocketInboundEvent,
    format: TextFormat,
) -> PyResult<Py<PyAny>> {
    let dict = match event {
        WebSocketInboundEvent::Connect => dict!(py, {
            "type" => "websocket.connect",
        }),
        WebSocketInboundEvent::ReceiveBytes(body) => dict!(py, {
            "type" => "websocket.receive",
            "bytes" => PyBytes::new(py, body.as_ref()),
        }),
        WebSocketInboundEvent::ReceiveText(text) if matches!(format, TextFormat::Utf8) => {
            dict!(py, {
                "type" => "h2corn.websocket.utf8",
                "bytes" => PyBytes::new(py, text.as_str().as_bytes()),
            })
        },
        WebSocketInboundEvent::ReceiveText(text) => dict!(py, {
            "type" => "websocket.receive",
            "text" => text.as_str(),
        }),
        WebSocketInboundEvent::Disconnect { code, reason } => dict!(py, {
            "type" => "websocket.disconnect",
            "code" => code.get(),
            if let Some(reason) = reason.as_ref().filter(|reason| !reason.is_empty()) => {
                "reason" => reason.as_str(),
            },
        }),
    };
    Ok(dict.into_any().unbind())
}

trait HeaderSink {
    fn push(
        &mut self,
        name: ResponseHeaderName,
        value: ResponseHeaderValue,
    ) -> Result<(), H2CornError>;
}

struct ApplicationResponseHeaderBuilder {
    headers: ResponseHeaders,
    directive: ResponseConnectionDirective,
    has_upgrade: bool,
}

struct TrailerHeaderSink(ResponseHeaders);

impl ApplicationResponseHeaderBuilder {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            headers: ResponseHeaders::with_capacity(capacity),
            directive: ResponseConnectionDirective::default(),
            has_upgrade: false,
        }
    }

    fn finish(self) -> Result<(ResponseHeaders, ResponseConnectionDirective), H2CornError> {
        if (self.directive == ResponseConnectionDirective::Upgrade) != self.has_upgrade {
            return Err(HttpResponseError::InvalidResponseHeaderValue.into());
        }
        Ok((self.headers, self.directive))
    }
}

impl HeaderSink for ApplicationResponseHeaderBuilder {
    fn push(
        &mut self,
        name: ResponseHeaderName,
        value: ResponseHeaderValue,
    ) -> Result<(), H2CornError> {
        match application_response_field(name.as_bytes()) {
            // Transport-owned fields. ASGI explicitly assigns
            // `transfer-encoding` to the server, and the rest are hop-by-hop:
            // an application may send any of them and the server removes them
            // without comment.
            ApplicationResponseField::TransferEncoding
            | ApplicationResponseField::Te
            | ApplicationResponseField::KeepAlive
            | ApplicationResponseField::ProxyConnection => Ok(()),
            ApplicationResponseField::Connection => {
                for token in split_commas_bytes(value.as_bytes()).map(<[u8]>::trim_ascii) {
                    match token {
                        b"close" if self.directive != ResponseConnectionDirective::Upgrade => {
                            self.directive = ResponseConnectionDirective::Close;
                        },
                        b"keep-alive" => {},
                        b"upgrade" if self.directive != ResponseConnectionDirective::Close => {
                            self.directive = ResponseConnectionDirective::Upgrade;
                        },
                        _ => return Err(HttpResponseError::InvalidResponseHeaderValue.into()),
                    }
                }
                Ok(())
            },
            ApplicationResponseField::Upgrade => {
                let valid = split_commas_bytes(value.as_bytes()).all(|token| {
                    let token = token.trim_ascii();
                    !token.is_empty() && protocol_token_is_valid(token)
                });
                if !valid || self.has_upgrade {
                    return Err(HttpResponseError::InvalidResponseHeaderValue.into());
                }
                self.has_upgrade = true;
                self.headers.push((name, value));
                Ok(())
            },
            ApplicationResponseField::Other => {
                if name.as_bytes() == b"trailer" {
                    // The ASGI trailers extension puts semantic announcement
                    // policy in the framework. Only its list grammar belongs
                    // to the server; actual trailer fields stay separately
                    // validated by ResponseTrailers.
                    let valid = split_commas_bytes(value.as_bytes()).all(|field| {
                        let field = field.trim_ascii();
                        !field.is_empty() && protocol_token_is_valid(field)
                    });
                    if !valid {
                        return Ok(());
                    }
                }
                self.headers.push((name, value));
                Ok(())
            },
        }
    }
}

impl HeaderSink for TrailerHeaderSink {
    fn push(
        &mut self,
        name: ResponseHeaderName,
        value: ResponseHeaderValue,
    ) -> Result<(), H2CornError> {
        if trailer_field_name_is_forbidden(name.as_bytes()) {
            return Err(HttpResponseError::InvalidResponseTrailerField.into());
        }
        self.0.push((name, value));
        Ok(())
    }
}

fn parse_application_response_headers(
    container: AsgiContainer,
    value: Option<Bound<'_, PyAny>>,
) -> Result<(ResponseHeaders, ResponseConnectionDirective), H2CornError> {
    let Some(value) = value else {
        return Ok((
            ResponseHeaders::new(),
            ResponseConnectionDirective::default(),
        ));
    };
    if let Ok(list) = value.cast_exact::<PyList>() {
        let capacity = list
            .len()
            .checked_add(RESPONSE_DEFAULT_BUILTIN_SLOTS)
            .unwrap_or_else(|| list.len());
        let mut builder = ApplicationResponseHeaderBuilder::with_capacity(capacity);
        if try_parse_exact_header_list(list, &mut builder)? {
            return builder.finish();
        }
    }
    let mut builder = ApplicationResponseHeaderBuilder::with_capacity(0);
    parse_header_iterable(container, &value, &mut builder)?;
    builder.finish()
}

fn parse_response_trailers(
    container: AsgiContainer,
    value: Option<Bound<'_, PyAny>>,
) -> Result<ResponseTrailers, H2CornError> {
    let Some(value) = value else {
        return Ok(ResponseTrailers::new());
    };
    if let Ok(list) = value.cast_exact::<PyList>() {
        let mut sink = TrailerHeaderSink(ResponseHeaders::with_capacity(list.len()));
        if try_parse_exact_header_list(list, &mut sink)? {
            return Ok(ResponseTrailers::from_validated(sink.0));
        }
    }
    let mut sink = TrailerHeaderSink(ResponseHeaders::new());
    parse_header_iterable(container, &value, &mut sink)?;
    Ok(ResponseTrailers::from_validated(sink.0))
}

fn parse_header_iterable<S: HeaderSink>(
    container: AsgiContainer,
    value: &Bound<'_, PyAny>,
    sink: &mut S,
) -> Result<(), H2CornError> {
    let items = value.try_iter().map_err(|_| {
        field_type_error(
            container,
            "headers",
            "an iterable of two-item (bytes, bytes) pairs",
            value,
        )
    })?;
    for item in items {
        let item = item.map_err(|_| {
            field_type_error(
                container,
                "headers",
                "an iterable of two-item (bytes, bytes) pairs",
                value,
            )
        })?;
        let invalid_pair =
            || field_type_error(container, "headers", "two-item (bytes, bytes) pairs", &item);
        let mut pair = item.try_iter().map_err(|_| invalid_pair())?;
        let mut next_field = || {
            pair.next()
                .ok_or_else(invalid_pair)?
                .map_err(|_| invalid_pair())
        };
        let name = next_field()?;
        let value = next_field()?;
        // One surplus item establishes rejection; an unbounded malformed pair
        // must not trap the response parser while it drains the iterator.
        if pair.next().is_some() {
            return Err(invalid_pair());
        }
        let name = cast_exact_first::<PyBytes>(&name)
            .map_err(|_| {
                field_type_error(container, "headers", "two-item (bytes, bytes) pairs", &item)
            })?
            .to_owned();
        let value = cast_exact_first::<PyBytes>(&value)
            .map_err(|_| {
                field_type_error(container, "headers", "two-item (bytes, bytes) pairs", &item)
            })?
            .to_owned();
        let (name, value) =
            parse_response_header(PyBackedBytes::from(name), PyBackedBytes::from(value))?;
        sink.push(name, value)?;
    }
    Ok(())
}

fn try_parse_exact_header_list<S: HeaderSink>(
    list: &Bound<'_, PyList>,
    sink: &mut S,
) -> Result<bool, H2CornError> {
    for item in list.iter() {
        let Ok(tuple) = item.cast_exact::<pyo3::types::PyTuple>() else {
            return Ok(false);
        };
        let mut pair = tuple.iter_borrowed();
        let (Some(name), Some(value), None) = (pair.next(), pair.next(), pair.next()) else {
            return Ok(false);
        };
        let Ok(name) = name
            .cast_exact::<PyBytes>()
            .map(|bytes| PyBackedBytes::from(bytes.to_owned()))
        else {
            return Ok(false);
        };
        let Ok(value) = value
            .cast_exact::<PyBytes>()
            .map(|bytes| PyBackedBytes::from(bytes.to_owned()))
        else {
            return Ok(false);
        };
        let (name, value) = parse_response_header(name, value)?;
        sink.push(name, value)?;
    }
    Ok(true)
}

fn parse_response_header(
    name: PyBackedBytes,
    value: PyBackedBytes,
) -> Result<ParsedHeaderPair, H2CornError> {
    let name = ResponseHeaderName::from_python(name)
        .ok_or_else(|| H2CornError::from(HttpResponseError::InvalidResponseHeaderName))?;
    let value = ResponseHeaderValue::from_python(value)
        .ok_or_else(|| H2CornError::from(HttpResponseError::InvalidResponseHeaderValue))?;
    Ok((name, value))
}

fn extract_payload_bytes(
    container: AsgiContainer,
    field: &'static str,
    value: &Bound<'_, PyAny>,
) -> Result<PayloadBytes, H2CornError> {
    cast_exact_first::<PyBytes>(value).map_or_else(
        |_| {
            cast_exact_first::<PyByteArray>(value).map_or_else(
                |_| {
                    Err(field_type_error(
                        container,
                        field,
                        "bytes or bytearray",
                        value,
                    ))
                },
                |bytearray| {
                    Ok(PayloadBytes::from(PyBackedBytes::from(
                        bytearray.to_owned(),
                    )))
                },
            )
        },
        |bytes| Ok(PayloadBytes::from(PyBackedBytes::from(bytes.to_owned()))),
    )
}

fn extract_backed_str(
    container: AsgiContainer,
    field: &'static str,
    value: &Bound<'_, PyAny>,
) -> Result<PyBackedStr, H2CornError> {
    Ok(PyBackedStr::try_from(
        cast_exact_first::<PyString>(value)
            .map_err(|_| field_type_error(container, field, "a str", value))?
            .to_owned(),
    )?)
}

/// A non-negative integer field.
///
/// A negative `offset` or `count` is rejected here rather than wrapping into a
/// huge unsigned value, which would otherwise surface much later as a
/// nonsensical range. The range is named in the message: a Python integer of
/// 2^64 is both an int and non-negative, so reporting it as neither would send
/// the caller looking for the wrong mistake.
fn extract_unsigned(
    container: AsgiContainer,
    field: &'static str,
    value: &Bound<'_, PyAny>,
) -> Result<u64, H2CornError> {
    cast_exact_first::<PyInt>(value)
        .map_err(|_| field_type_error(container, field, "an int", value))?
        .extract::<u64>()
        .map_err(|_| field_type_error(container, field, "an int in 0..=2**64-1", value))
}

fn field_type_error(
    container: AsgiContainer,
    field: &'static str,
    expected: &'static str,
    value: &Bound<'_, PyAny>,
) -> H2CornError {
    let actual = value
        .get_type()
        .name()
        .ok()
        .and_then(|name| name.to_str().ok().map(str::to_owned))
        .unwrap_or_else(|| String::from("unknown"));
    AsgiError::invalid_field_type(container, field, expected, actual.into()).into_error()
}

pub(crate) fn try_send_or_await<'py, T: Send + 'static>(
    py: Python<'py>,
    shard: &WeakShard,
    ready_none: &Py<ReadyNone>,
    tx: &mpsc::Sender<T>,
    event: T,
) -> PyResult<Bound<'py, PyAny>> {
    match try_push(tx, event) {
        // The uncontended send never upgrades the weak shard; only the
        // backpressure arm, which spawns, does.
        TryPush::Sent => Ok(ready_none.bind(py).clone().into_any()),
        TryPush::Full(event) => {
            let shard = shard
                .upgrade()
                .ok_or_else(|| into_pyerr(AsgiError::SendAfterClose))?;
            send_after_full(py, shard, tx.clone(), event)
        },
        TryPush::Closed(_) => Err(into_pyerr(AsgiError::SendAfterClose)),
    }
}

/// Resolve a Python awaitable from an asynchronous send whose commit point is
/// admission into the transport channel (accepted for write, not peer receipt).
///
/// Cancelling the Python awaitable before `deliver` completes aborts the
/// waiter before admission, so the event is not enqueued. Once `deliver` has
/// enqueued the event, a racing Python cancellation cannot retract that
/// committed admission.
fn await_send_result<F>(py: Python<'_>, shard: Shard, deliver: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = bool> + Send + 'static,
{
    let fut = new_rust_future(py, &shard)?;
    let waiter_fut = PyWeakrefReference::new(fut.bind(py).as_any())?.unbind();
    let abort = spawn_observed_waiter(shard, waiter_fut, "send waiter", async move {
        let sent = deliver.await;
        let payload = ResolvePayload::Simple(Box::new(move |py| {
            if sent {
                Ok(py.None())
            } else {
                Err(into_pyerr(AsgiError::SendAfterClose))
            }
        }));
        (payload, ())
    });
    fut.get().set_abort(abort);
    Ok(fut.into_bound(py).into_any())
}

/// Install a waiter after a bounded channel has already reported full.
/// Taking the sender by value makes the refcount transition explicit and
/// keeps clones out of the uncontended path.
pub(crate) fn send_after_full<T: Send + 'static>(
    py: Python<'_>,
    shard: Shard,
    tx: mpsc::Sender<T>,
    event: T,
) -> PyResult<Bound<'_, PyAny>> {
    await_send_result(py, shard, async move { tx.send(event).await.is_ok() })
}

/// Resolve an HTTP ASGI send after its connection-wide byte credit and event
/// queue slot are both admitted. Cancellation drops any acquired credit.
pub(crate) fn await_http_send(
    py: Python<'_>,
    shard: Shard,
    waiter: HttpSendWaiter,
) -> PyResult<Bound<'_, PyAny>> {
    await_send_result(py, shard, async move { waiter.send().await })
}

pub(crate) fn parse_http_outbound_event(
    message: &Bound<'_, PyDict>,
) -> Result<HttpOutboundEvent, H2CornError> {
    let message = AsgiMessage::parse(message)?;

    match message.http_outbound_type()? {
        HttpOutboundType::Start => {
            let status = message.status(AsgiContainer::HttpResponseStart)?;
            let status = FinalResponseStatus::new(status).ok_or_else(|| {
                HttpResponseError::InformationalStatusUnsupported {
                    container: AsgiContainer::HttpResponseStart,
                    status: status.get(),
                }
            })?;
            let (headers, directive) =
                message.application_response_headers(AsgiContainer::HttpResponseStart)?;
            let trailers = message.trailers_flag(AsgiContainer::HttpResponseStart)?;
            Ok(HttpOutboundEvent::Start {
                status,
                headers,
                trailers,
                directive,
            })
        },
        HttpOutboundType::Body => {
            let body = message.body_or_empty(AsgiContainer::HttpResponseBody)?;
            let more_body = message.more_body_flag(AsgiContainer::HttpResponseBody)?;
            Ok(HttpOutboundEvent::Body { body, more_body })
        },
        HttpOutboundType::ByteSpan => {
            let container = AsgiContainer::HttpResponseByteSpan;
            let body = message.byte_span(container)?;
            let more_body = message.more_body_flag(container)?;
            Ok(HttpOutboundEvent::Body { body, more_body })
        },
        HttpOutboundType::EarlyHint => Ok(HttpOutboundEvent::EarlyHint(
            message.early_hint_links(AsgiContainer::HttpResponseEarlyHint)?,
        )),
        HttpOutboundType::Pathsend => Ok(HttpOutboundEvent::PathSend {
            path: message.path(AsgiContainer::HttpResponsePathsend)?,
        }),
        #[cfg(unix)]
        HttpOutboundType::ZeroCopySend => {
            let container = AsgiContainer::HttpResponseZeroCopySend;
            let (file, start, len) = message.zerocopysend(container)?;
            Ok(HttpOutboundEvent::ZeroCopySend {
                file,
                start,
                len,
                more_body: message.more_body_flag(container)?,
            })
        },
        HttpOutboundType::Trailers => {
            let headers = message.response_trailers(AsgiContainer::HttpResponseTrailers)?;
            let more_trailers = message.more_trailers_flag(AsgiContainer::HttpResponseTrailers)?;
            Ok(HttpOutboundEvent::Trailers {
                headers,
                more_trailers,
            })
        },
    }
}

pub(crate) fn parse_websocket_outbound_event(
    message: &Bound<'_, PyDict>,
) -> Result<WebSocketOutboundEvent, H2CornError> {
    let message = AsgiMessage::parse(message)?;

    match message.websocket_outbound_type()? {
        WebSocketOutboundType::Accept => {
            let subprotocol = message.subprotocol(AsgiContainer::WebSocketAccept)?;
            let (mut headers, _) =
                message.application_response_headers(AsgiContainer::WebSocketAccept)?;
            // Connection is handled by the generic response policy above.
            // The WebSocket transport exclusively owns its Upgrade and Accept
            // fields, so application copies are deliberately ignored.
            headers.retain(|(name, _)| {
                !name.as_bytes().eq_ignore_ascii_case(b"upgrade")
                    && !name
                        .as_bytes()
                        .eq_ignore_ascii_case(b"sec-websocket-accept")
            });
            if headers.iter().any(|(name, _)| {
                let name = name.as_bytes();
                name.eq_ignore_ascii_case(SEC_WEBSOCKET_PROTOCOL_HEADER_BYTES)
                    || name.eq_ignore_ascii_case(SEC_WEBSOCKET_EXTENSIONS_HEADER_BYTES)
            }) {
                return WebSocketError::AcceptHeadersForbidden.err();
            }
            Ok(WebSocketOutboundEvent::Accept {
                subprotocol,
                headers,
            })
        },
        WebSocketOutboundType::Send => message.websocket_send_payload(),
        WebSocketOutboundType::Utf8 => message.websocket_utf8(),
        WebSocketOutboundType::Close => {
            let code = message.close_code_or_default(AsgiContainer::WebSocketClose)?;
            let reason = message.reason(AsgiContainer::WebSocketClose)?;
            Ok(WebSocketOutboundEvent::Close { code, reason })
        },
        WebSocketOutboundType::HttpResponseStart => {
            let status = message.status(AsgiContainer::WebSocketHttpResponseStart)?;
            let status = FinalResponseStatus::new(status).ok_or_else(|| {
                HttpResponseError::InformationalStatusUnsupported {
                    container: AsgiContainer::WebSocketHttpResponseStart,
                    status: status.get(),
                }
            })?;
            let (headers, directive) =
                message.application_response_headers(AsgiContainer::WebSocketHttpResponseStart)?;
            Ok(WebSocketOutboundEvent::HttpResponseStart {
                status,
                headers,
                directive,
            })
        },
        WebSocketOutboundType::HttpResponseBody => {
            let body = message.body_or_empty(AsgiContainer::WebSocketHttpResponseBody)?;
            let more_body = message.more_body_flag(AsgiContainer::WebSocketHttpResponseBody)?;
            Ok(WebSocketOutboundEvent::HttpResponseBody { body, more_body })
        },
    }
}

#[cfg(test)]
mod tests;
