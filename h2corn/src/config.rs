use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use bitflags::bitflags;
use bytes::Bytes;
use pyo3::Py;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyString;
use tokio_rustls::TlsAcceptor;

use crate::http::header::lowercase_header_name_is_valid;
use crate::http::header_value::header_value_is_valid;
use crate::http::policy::RequestPolicies;
use crate::http::types::{
    ResponseField, ResponseHeaderKind, ResponseHeaderName, ResponseHeaderValue,
};
use crate::proxy_protocol::{ProxyProtocolMode, TrustedPeer};

pub(crate) const DEFAULT_MAX_INBOUND_FRAME_SIZE: u32 = 0x0001_0000;

/// Floor charged against the outbound response budget for one queued file
/// segment.
///
/// A segment holds a descriptor for as long as it is queued, and descriptors
/// are a far scarcer process resource than the couple of megabytes the byte
/// budget guards. Charging a floor turns that budget into a descriptor bound
/// too: with the 2 MiB connection capacity this admits at most 32 queued
/// segments per connection before the application's next `send()` waits.
/// This bounds admitted segments, not the application's open files or the
/// duplicates already taken by calls still awaiting admission.
#[cfg(unix)]
pub(crate) const QUEUED_FILE_SEGMENT_MIN_CHARGE: usize = 64 * 1024;

pub(crate) const PATHSEND_PRELOAD_MAX: usize = 128 * 1024;
pub(crate) const PATHSEND_READ_BUFFER_SIZE: usize = 128 * 1024;
/// Reserve before opening, then retain only the bytes actually preloaded.
pub(crate) const PATHSEND_OPEN_CHARGE: usize = if PATHSEND_READ_BUFFER_SIZE > PATHSEND_PRELOAD_MAX {
    PATHSEND_READ_BUFFER_SIZE
} else {
    PATHSEND_PRELOAD_MAX
};

/// How this server names itself when asked to.
pub(crate) const SERVER_NAME: &str = "h2corn";
/// The same, with the version — Apache spells this level `Full`.
pub(crate) const SERVER_NAME_AND_VERSION: &str = concat!("h2corn/", env!("CARGO_PKG_VERSION"));

#[derive(Clone, Debug, Default)]
pub(crate) struct Http1Config {
    pub enabled: bool,
    pub limit_request_head_size: Option<NonZeroUsize>,
    pub limit_request_line_size: Option<NonZeroUsize>,
    pub limit_request_field_size: Option<NonZeroUsize>,
}

#[derive(Clone, Debug)]
pub(crate) struct Http2Config {
    /// RFC 8441: the server's initial SETTINGS and `:protocol` admission must agree.
    pub extended_connect: bool,
    /// Never zero: a connection that admits no streams serves nothing, so
    /// the configuration rejects it rather than advertising it.
    pub max_concurrent_streams: NonZeroU32,
    pub max_header_list_size: Option<NonZeroUsize>,
    pub max_header_block_size: Option<NonZeroUsize>,
    pub max_inbound_frame_size: NonZeroU32,
    /// An explicit window stays fixed. Otherwise new streams share the
    /// connection until the consumer asks to read.
    pub fixed_stream_window: Option<NonZeroU32>,
    /// Receive-side connection flow-control window.
    pub initial_connection_window_size: NonZeroU32,
    pub timeout_write: Option<Duration>,
}

bitflags! {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) struct ForwardedFields: u8 {
        const FOR = 1 << 0;
        const PROTO = 1 << 1;
        const HOST = 1 << 2;
        const PORT = 1 << 3;
        const PREFIX = 1 << 4;
        const FORWARDED = 1 << 5;
        // The same header as PREFIX, but removed before the request reached us.
        const STRIPPED_PREFIX = 1 << 6;
    }
}

impl Default for ForwardedFields {
    fn default() -> Self {
        Self::FOR | Self::PROTO
    }
}

impl Http2Config {
    pub(crate) fn initial_stream_window(&self) -> NonZeroU32 {
        self.fixed_stream_window.unwrap_or_else(|| {
            self.initial_connection_window_size
                .min(NonZeroU32::new(256 << 10).expect("non-zero"))
        })
    }

    /// Extra stream credit only: expanding a stream never expands the connection.
    pub(crate) fn stream_window_growth(&self) -> Option<NonZeroU32> {
        if self.fixed_stream_window.is_some() {
            return None;
        }
        let target = self.initial_connection_window_size.get().min(8 << 20);
        NonZeroU32::new(
            target
                .checked_sub(self.initial_stream_window().get())
                .expect("initial window fits target"),
        )
    }
}

impl Default for Http2Config {
    fn default() -> Self {
        Self {
            extended_connect: true,
            max_concurrent_streams: NonZeroU32::new(256).expect("non-zero"),
            max_header_list_size: None,
            max_header_block_size: None,
            max_inbound_frame_size: NonZeroU32::new(DEFAULT_MAX_INBOUND_FRAME_SIZE)
                .expect("default HTTP/2 inbound frame size is non-zero"),
            fixed_stream_window: None,
            initial_connection_window_size: NonZeroU32::new(8 << 20)
                .expect("default connection window is non-zero"),
            timeout_write: None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ProxyConfig {
    pub trust_headers: bool,
    pub trusted_peers: Box<[TrustedPeer]>,
    pub forwarded_fields: ForwardedFields,
    pub protocol: ProxyProtocolMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ClientCertMode {
    None,
    Optional,
    Required,
}

#[derive(Clone)]
pub(crate) struct TlsConfig {
    pub acceptor: TlsAcceptor,
    /// The leaf certificate this server presents, PEM-encoded once at startup
    /// for `scope["extensions"]["tls"]["server_cert"]`.
    pub server_certificate: Arc<str>,
}

// Safety: TLS construction installs native Rust providers and verifiers only;
// rustls's erased provider traits retain no attached Python references.
unsafe impl pyo3::marker::Ungil for TlsConfig {}

/// Server-initiated WebSocket keepalive. Absent entirely when pings are off
/// (`websocket_ping_interval == 0`); the configured timeout is irrelevant in
/// that state and is not retained.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WebSocketKeepAlive {
    pub interval: Duration,
    pub timeout: Option<Duration>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WebSocketConfig {
    pub max_message_size: Option<NonZeroUsize>,
    pub per_message_deflate: bool,
    pub keep_alive: Option<WebSocketKeepAlive>,
}

#[derive(Clone, Debug)]
pub(crate) enum BindTarget {
    Tcp { host: Box<str>, port: u16 },
    Unix { path: Box<str> },
    Fd,
}

#[derive(Debug, Default)]
pub(crate) struct ResponseHeaderConfig {
    /// The `Server` value to send, already resolved from the configured mode:
    /// `None` for `off`, the name for `on`, name and version for `full`.
    pub server_header: Option<Bytes>,
    pub date_header: bool,
    pub extra_headers: Box<[ConfiguredResponseHeader]>,
}

#[derive(Debug)]
pub(crate) struct ConfiguredResponseHeader {
    name: Bytes,
    value: Bytes,
    kind: ResponseHeaderKind,
}

impl ConfiguredResponseHeader {
    /// Callers validate application or configuration rules first. Check wire
    /// invariants once at registration, never on a response hit.
    pub(crate) fn new(name: Bytes, value: Bytes) -> Self {
        assert!(lowercase_header_name_is_valid(&name));
        assert!(header_value_is_valid(&value));
        let kind = ResponseHeaderKind::from_bytes(name.as_ref());
        Self { name, value, kind }
    }

    pub(crate) fn name(&self) -> &[u8] {
        &self.name
    }

    pub(crate) fn value(&self) -> &[u8] {
        &self.value
    }

    pub(crate) const fn kind(&self) -> ResponseHeaderKind {
        self.kind
    }

    pub(crate) fn to_field(&self) -> ResponseField {
        (
            ResponseHeaderName::from_configured(self.name.clone(), self.kind),
            ResponseHeaderValue::Rust(self.value.clone()),
        )
    }
}

/// How everything h2corn writes to stderr is encoded.
///
/// One encoding for the whole stream -- banner, worker lifecycle, errors and
/// access records alike. A consumer that has opted into JSON must not have to
/// parse prose out of the same file, which is the reason this is a property of
/// the stream rather than of the access log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LogFormat {
    Text,
    Json,
}

impl<'a, 'py> pyo3::FromPyObject<'a, 'py> for LogFormat {
    type Error = pyo3::PyErr;

    fn extract(obj: pyo3::Borrowed<'a, 'py, pyo3::PyAny>) -> Result<Self, Self::Error> {
        // `Config` already rejects anything else, so this is a total mapping
        // over the vocabulary rather than a second validation layer.
        match obj.extract::<std::borrow::Cow<'_, str>>()?.as_ref() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(pyo3::exceptions::PyValueError::new_err(format!(
                "invalid log format: {other:?}"
            ))),
        }
    }
}

pub(crate) struct ServerConfig {
    pub binds: Box<[BindTarget]>,
    pub backlog: usize,
    pub access_log: bool,
    pub log_format: LogFormat,
    /// Full static ASGI mount: stripped prefix followed by the retained root.
    pub root_path: Box<str>,
    pub stripped_prefix_len: usize,
    /// `root_path` as the scope sees it, built once per configuration.
    ///
    /// Every request under a mounted application carries the same string, and
    /// building it each time measured 521 instructions of the request's work.
    /// A forwarded prefix produces a different string and is not cached — see
    /// `build_base_scope`, which uses this only for the configured value
    /// itself.
    pub root_path_scope: PyOnceLock<Py<PyString>>,
    pub limit_request_fields: Option<NonZeroUsize>,
    pub http1: Http1Config,
    pub http2: Http2Config,
    pub request_policies: RequestPolicies,
    pub timeout_graceful_shutdown: Duration,
    pub timeout_keep_alive: Option<Duration>,
    pub timeout_request_header: Option<Duration>,
    pub limit_concurrency: Option<NonZeroUsize>,
    pub limit_connections: Option<NonZeroUsize>,
    pub max_requests: Option<NonZeroU64>,
    pub runtime_threads: usize,
    pub loop_threads: usize,
    pub websocket: WebSocketConfig,
    pub proxy: ProxyConfig,
    pub tls: Option<TlsConfig>,
    pub timeout_handshake: Option<Duration>,
    pub response_headers: ResponseHeaderConfig,
}
