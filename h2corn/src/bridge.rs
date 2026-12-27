mod http;
mod websocket;

use std::path::PathBuf;
use std::ptr;

use bytes::Bytes;
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::pybacked::{PyBackedBytes, PyBackedStr};
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyInt, PyList, PyString, PyWeakrefReference, SendOutput,
};
use pyo3_extra::iter::iter_or_none;
use pyo3_extra::types::cast_exact_first;
use tokio::sync::oneshot;
/// Everything only `http.response.zerocopysend` needs, which exists only on
/// Unix. Grouped so the extension leaves no trace in a build that cannot serve
/// it, rather than seven separately gated imports.
#[cfg(unix)]
use {
    pyo3::intern,
    rustix::fs::{FileType, fstat},
    std::fs::File,
    std::io,
};

use crate::bridge::http::ReceiveWaitGuard;
pub(crate) use crate::bridge::http::{
    DisconnectWaiter, DisconnectWaiters, HTTP_RECEIVE_COALESCE_MAX_BYTES, PyHttpReceive,
    PyHttpSend, RequestBodyCounter, RequestInputShared, collect_request_body,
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
use crate::http::header::{
    ApplicationResponseField, RESPONSE_DEFAULT_BUILTIN_SLOTS, ResponseConnectionDirective,
    application_response_field, protocol_token_is_valid, split_commas_bytes,
    trailer_field_name_is_forbidden,
};
#[cfg(unix)]
use crate::http::pathsend::read_at;
use crate::http::types::{
    EarlyHintLinks, FinalResponseStatus, HttpStatusCode, ResponseHeaderName, ResponseHeaderValue,
    ResponseHeaders, ResponseTrailers,
};
use crate::pyapi::errors::into_pyerr;
use crate::pyloop::{
    ResolvePayload, RustFuture, Shard, new_rust_future, spawn_observed_waiter, thrown_exception,
};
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

/// A complete response cannot promise trailers or leave a body unfinished.
pub(crate) struct CompleteResponse {
    pub(crate) status: FinalResponseStatus,
    pub(crate) headers: ResponseHeaders,
    pub(crate) directive: ResponseConnectionDirective,
    pub(crate) body: PayloadBytes,
}

impl CompleteResponse {
    pub(crate) fn into_events(self) -> [HttpOutboundEvent; 2] {
        [
            HttpOutboundEvent::Start {
                status: self.status,
                headers: self.headers,
                trailers: false,
                directive: self.directive,
            },
            HttpOutboundEvent::Body {
                body: self.body,
                more_body: false,
            },
        ]
    }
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
        written: Option<oneshot::Sender<()>>,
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
        written: Option<oneshot::Sender<()>>,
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

    fn final_status(&self, container: AsgiContainer) -> Result<FinalResponseStatus, H2CornError> {
        let value = Self::require(container, "status", self.status_item()?)?;
        parse_final_status(container, &value)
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
        let fileno = value
            .getattr_opt(intern!(value.py(), "fileno"))?
            .filter(PyAnyMethods::is_callable)
            .ok_or_else(|| field_type_error(container, "file", "an object with fileno()", &value))?
            .call0()?;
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

    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires this name for the generated GC traversal slot"
    )]
    fn __traverse__(&self, visit: pyo3::PyVisit<'_>) -> Result<(), pyo3::PyTraverseError> {
        visit.call(&self.result)
    }

    fn __clear__(&mut self) {
        self.result = None;
    }

    #[pyo3(signature = (exc_type, exc_val = None, exc_tb = None))]
    fn throw(
        &mut self,
        exc_type: &Bound<'_, PyAny>,
        exc_val: Option<Py<PyAny>>,
        exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let error = thrown_exception(exc_type, exc_val, exc_tb)?;
        self.close();
        Err(error)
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

    /// With `send`, `close` and `__await__` this makes both ready awaitables
    /// `collections.abc.Coroutine`s, which asyncio requires in places where
    /// ASGI only promises an awaitable.
    #[expect(clippy::unused_self, reason = "Python calls this as a method")]
    #[pyo3(signature = (exc_type, exc_val = None, exc_tb = None))]
    fn throw(
        &self,
        exc_type: &Bound<'_, PyAny>,
        exc_val: Option<Py<PyAny>>,
        exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        Err(thrown_exception(exc_type, exc_val, exc_tb)?)
    }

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

/// Python owns the future. The native waiter holds only a weak reference to
/// that same future so an abandoned awaitable can cancel its pending work.
fn new_waiter_future(
    py: Python<'_>,
    shard: &Shard,
) -> PyResult<(Py<RustFuture>, Py<PyWeakrefReference>)> {
    let future = new_rust_future(py, shard)?;
    let weak = PyWeakrefReference::new(future.bind(py).as_any())?.unbind();
    Ok((future, weak))
}

fn ready_awaitable(py: Python<'_>, result: Py<PyAny>) -> PyResult<Bound<'_, PyAny>> {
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

trait HeaderSink {
    fn push(
        &mut self,
        name: ResponseHeaderName,
        value: ResponseHeaderValue,
    ) -> Result<(), H2CornError>;
}

pub(crate) struct ApplicationResponseHeaderBuilder {
    headers: ResponseHeaders,
    directive: ResponseConnectionDirective,
    has_upgrade: bool,
}

struct TrailerHeaderSink(ResponseHeaders);

impl ApplicationResponseHeaderBuilder {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            headers: ResponseHeaders::with_capacity(capacity),
            directive: ResponseConnectionDirective::default(),
            has_upgrade: false,
        }
    }

    pub(crate) fn push_field(
        &mut self,
        name: ResponseHeaderName,
        value: ResponseHeaderValue,
    ) -> Result<(), H2CornError> {
        HeaderSink::push(self, name, value)
    }

    pub(crate) fn finish(
        self,
    ) -> Result<(ResponseHeaders, ResponseConnectionDirective), H2CornError> {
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

fn parse_final_status(
    container: AsgiContainer,
    value: &Bound<'_, PyAny>,
) -> Result<FinalResponseStatus, H2CornError> {
    let status = cast_exact_first::<PyInt>(value)
        .map_err(|_| field_type_error(container, "status", "an int", value))?
        .extract::<i64>()
        .map_err(|_| HttpResponseError::StatusOutsideSigned64BitRange { container })?;
    let status = u16::try_from(status)
        .map_err(|_| HttpResponseError::StatusMustBeThreeDigitCode { container, status })?;
    let status = HttpStatusCode::new(status).ok_or_else(|| {
        HttpResponseError::StatusMustBeThreeDigitCode {
            container,
            status: i64::from(status),
        }
        .into_error()
    })?;
    FinalResponseStatus::new(status).ok_or_else(|| {
        HttpResponseError::InformationalStatusUnsupported {
            container,
            status: status.get(),
        }
        .into_error()
    })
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
    parse_supplied_headers(container, &value)
}

fn parse_supplied_headers(
    container: AsgiContainer,
    value: &Bound<'_, PyAny>,
) -> Result<(ResponseHeaders, ResponseConnectionDirective), H2CornError> {
    parse_header_iterable(
        container,
        value,
        RESPONSE_DEFAULT_BUILTIN_SLOTS,
        ApplicationResponseHeaderBuilder::with_capacity,
    )?
    .finish()
}

fn parse_response_trailers(
    container: AsgiContainer,
    value: Option<Bound<'_, PyAny>>,
) -> Result<ResponseTrailers, H2CornError> {
    let Some(value) = value else {
        return Ok(ResponseTrailers::new());
    };
    let sink = parse_header_iterable(container, &value, 0, |capacity| {
        TrailerHeaderSink(ResponseHeaders::with_capacity(capacity))
    })?;
    Ok(ResponseTrailers::from_validated(sink.0))
}

fn parse_header_iterable<S: HeaderSink>(
    container: AsgiContainer,
    value: &Bound<'_, PyAny>,
    extra_slots: usize,
    build: impl FnOnce(usize) -> S,
) -> Result<S, H2CornError> {
    // Reserve only from a real list, never a provider's length hint. Use
    // Python's cursor even for a list: a pair callback can change its length.
    let capacity = value.cast_exact::<PyList>().map_or(0, |list| {
        let len = list.len();
        len.checked_add(extra_slots).unwrap_or(len)
    });
    let items = iter_or_none(value)?.ok_or_else(|| {
        field_type_error(
            container,
            "headers",
            "an iterable of two-item (bytes, bytes) pairs",
            value,
        )
    })?;
    let mut sink = build(capacity);
    for item in items {
        let (name, value) = parse_header_pair(container, &item?)?;
        sink.push(name, value)?;
    }
    Ok(sink)
}

fn parse_header_pair(
    container: AsgiContainer,
    item: &Bound<'_, PyAny>,
) -> Result<ParsedHeaderPair, H2CornError> {
    let invalid_pair =
        || field_type_error(container, "headers", "two-item (bytes, bytes) pairs", item);
    let parse = |name: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>| {
        let name = cast_exact_first::<PyBytes>(name).map_err(|_| invalid_pair())?;
        let value = cast_exact_first::<PyBytes>(value).map_err(|_| invalid_pair())?;
        parse_response_header(name, value)
    };
    if let Ok(tuple) = item.cast_exact::<pyo3::types::PyTuple>() {
        let mut pair = tuple.iter_borrowed();
        let (Some(name), Some(value), None) = (pair.next(), pair.next(), pair.next()) else {
            return Err(invalid_pair());
        };
        return parse(&name, &value);
    }
    let mut pair = iter_or_none(item)?.ok_or_else(invalid_pair)?;
    let name = pair.next().transpose()?.ok_or_else(invalid_pair)?;
    let value = pair.next().transpose()?.ok_or_else(invalid_pair)?;
    // One surplus item establishes rejection; a failed pull is not an item.
    if pair.next().transpose()?.is_some() {
        return Err(invalid_pair());
    }
    parse(&name, &value)
}

fn parse_response_header(
    name: &Bound<'_, PyBytes>,
    value: &Bound<'_, PyBytes>,
) -> Result<ParsedHeaderPair, H2CornError> {
    let name = ResponseHeaderName::from_python(name)
        .ok_or_else(|| H2CornError::from(HttpResponseError::InvalidResponseHeaderName))?;
    let value = ResponseHeaderValue::from_python(PyBackedBytes::from(value.to_owned()))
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

/// A whole response can lose to an earlier start while ordinary body sends
/// are still legal. Keep that case distinct from a disconnected stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SendFailure {
    Closed,
    ResponseStarted,
}

impl From<SendFailure> for PyErr {
    fn from(failure: SendFailure) -> Self {
        match failure {
            SendFailure::Closed => into_pyerr(AsgiError::SendAfterClose),
            SendFailure::ResponseStarted => {
                PyRuntimeError::new_err("send.complete requires an unstarted HTTP response")
            },
        }
    }
}

/// Resolve a backpressured send on local admission, not peer receipt.
/// Cancellation requests a waiter abort; it cannot retract an admission
/// that won the race, even if Python hasn't observed success yet.
fn await_send_result<F>(py: Python<'_>, shard: Shard, deliver: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = bool> + Send + 'static,
{
    await_send_outcome(py, shard, async move {
        deliver.await.ok_or(SendFailure::Closed)
    })
}

fn await_send_outcome<F>(py: Python<'_>, shard: Shard, deliver: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = Result<(), SendFailure>> + Send + 'static,
{
    let (fut, waiter_fut) = new_waiter_future(py, &shard)?;
    let abort = spawn_observed_waiter(shard, waiter_fut, "send waiter", async move {
        let result = deliver.await;
        let payload = ResolvePayload::Simple(Box::new(move |py| {
            result?;
            Ok(py.None())
        }));
        (payload, ())
    });
    fut.get().set_abort(abort);
    Ok(fut.into_bound(py).into_any())
}

fn parse_complete_response(
    status: &Bound<'_, PyAny>,
    headers: &Bound<'_, PyAny>,
    body: &Bound<'_, PyAny>,
) -> Result<CompleteResponse, H2CornError> {
    let container = AsgiContainer::HttpResponseStart;
    let status = parse_final_status(container, status)?;
    let (headers, directive) = parse_supplied_headers(container, headers)?;
    let body = cast_exact_first::<PyBytes>(body)
        .map_err(|_| field_type_error(AsgiContainer::HttpResponseBody, "body", "bytes", body))?;
    Ok(CompleteResponse {
        status,
        headers,
        directive,
        body: PayloadBytes::from(PyBackedBytes::from(body.to_owned())),
    })
}

pub(crate) fn parse_http_outbound_event(
    message: &Bound<'_, PyDict>,
) -> Result<HttpOutboundEvent, H2CornError> {
    let message = AsgiMessage::parse(message)?;

    match message.http_outbound_type()? {
        HttpOutboundType::Start => {
            let container = AsgiContainer::HttpResponseStart;
            let status = message.final_status(container)?;
            let (headers, directive) = message.application_response_headers(container)?;
            let trailers = message.trailers_flag(container)?;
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
            written: None,
            path: message.path(AsgiContainer::HttpResponsePathsend)?,
        }),
        #[cfg(unix)]
        HttpOutboundType::ZeroCopySend => {
            let container = AsgiContainer::HttpResponseZeroCopySend;
            let (file, start, len) = message.zerocopysend(container)?;
            Ok(HttpOutboundEvent::ZeroCopySend {
                written: None,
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
            let container = AsgiContainer::WebSocketHttpResponseStart;
            let status = message.final_status(container)?;
            let (headers, directive) = message.application_response_headers(container)?;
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
