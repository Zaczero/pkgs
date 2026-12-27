//! Incremental HTTP/1 request framing and admission before application launch.

mod chunk;

use std::num::{NonZeroU64, NonZeroUsize};
use std::range::Range;
use std::sync::LazyLock;
use std::{io, str};

use bytes::{Buf as _, Bytes, BytesMut};
use http::{Method, Uri};
use memchr::{memchr, memchr2, memmem};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, BufWriter};
use tokio::sync::mpsc;
use tokio::time::Duration;

use crate::ascii::trim_ows;
use crate::async_util::{send_best_effort, send_if_open, with_optional_timeout};
use crate::config::ServerConfig;
use crate::error::{ErrorExt as _, H2CornError, Http1Error};
use crate::h1::http::write_empty_response;
use crate::h1::parse::chunk::parse_chunk_size;
use crate::h1::{
    ConnectionPersistence, ParsedRequest, RequestBodyKind, RequestRoute, StreamedBodyKind,
    UpgradeRequest,
};
use crate::h2::frame::{PeerSettings, SETTING_ENTRY_LEN, parse_settings_payload};
use crate::http::body::{RequestBodyFinish, RequestBodyProgress, RequestBodyState};
use crate::http::header::{
    ConnectionHeaderTokens, TransferCoding, classify_transfer_coding, header_contains_token,
    parse_connection_header_tokens, request_authority_is_valid,
    request_header_name_needs_lowercase, request_path_is_valid, request_scheme_is_valid,
    trailer_field_name_is_forbidden,
};
use crate::http::header_meta::{ParsedWebSocketKey, ParsedWebSocketVersion, RequestHeaderMeta};
use crate::http::header_value::header_value_is_valid;
use crate::http::policy::RequestPolicies;
use crate::http::types::{
    BytesStr, ConnectAuthority, H1RequestHeaders, H1RequestHeadersBuilder, HeaderIndex,
    HttpStatusCode, HttpVersion, KnownRequestHeaderName, ParsedAuthority, RequestHead,
    RequestHeaders, RequestTarget as DomainRequestTarget, parse_request_method, status_code,
};
use crate::runtime::StreamInput;

const HEADER_TERMINATOR: &[u8; 4] = b"\r\n\r\n";
const LINE_TERMINATOR: &[u8; 2] = b"\r\n";
const CHUNK_BUFFER_SIZE: usize = 8192;
const MAX_CHUNK_SIZE_LINE_BYTES: usize = 16 * 1024;
const MAX_CHUNK_SIZE_LINE_WIRE_BYTES: usize = MAX_CHUNK_SIZE_LINE_BYTES + LINE_TERMINATOR.len();
const CHUNK_DELIVERY_BATCH_BYTES: usize = 64 * 1024;
const MAX_TRAILER_SECTION_BYTES: usize = 64 * 1024;
static HEADER_TERMINATOR_FINDER: LazyLock<memmem::Finder<'static>> =
    LazyLock::new(|| memmem::Finder::new(HEADER_TERMINATOR));
static LINE_TERMINATOR_FINDER: LazyLock<memmem::Finder<'static>> =
    LazyLock::new(|| memmem::Finder::new(LINE_TERMINATOR));

/// Owns the read half and its unread bytes until HTTP/1 gives up the connection.
/// Head, body, and disconnect observation borrow this same cursor in turn.
pub(super) struct RequestReader<R> {
    reader: R,
    buffer: BytesMut,
}

impl<R: AsyncRead + Unpin> RequestReader<R> {
    pub(super) const fn new(reader: R, buffer: BytesMut) -> Self {
        Self { reader, buffer }
    }

    /// Only bytes still upstream of the HTTP parser need draining on close.
    pub(super) const fn closing_reader(&mut self) -> &mut R {
        &mut self.reader
    }

    /// Transfer the unread bytes with the transport on upgrade.
    pub(super) fn into_parts(self) -> (R, BytesMut) {
        (self.reader, self.buffer)
    }

    /// With fixed framing, any read-ahead is content (RFC 9110 §10.1.1).
    /// A chunk size line alone is not: the client can still be waiting.
    pub(super) fn awaiting_content(&self, kind: RequestBodyKind) -> bool {
        match kind {
            RequestBodyKind::None => false,
            RequestBodyKind::ContentLength(_) => self.buffer.is_empty(),
            RequestBodyKind::Chunked => true,
        }
    }

    /// Watch the socket only when no buffered bytes await the next request.
    pub(super) fn watch_peer(&mut self) -> impl Future<Output = io::Error> + '_ {
        super::watch_peer(&mut self.reader, &mut self.buffer)
    }

    /// Take a complete fixed body without reading or consuming a following request.
    pub(super) fn take_buffered_body(
        &mut self,
        body_kind: StreamedBodyKind,
    ) -> Result<Option<Bytes>, H2CornError> {
        let StreamedBodyKind::ContentLength(len) = body_kind else {
            return Ok(None);
        };
        let len = usize::try_from(len.get()).map_err(|_| Http1Error::RequestBodyTooLarge)?;
        if self.buffer.len() < len {
            return Ok(None);
        }
        Ok(Some(self.buffer.split_to(len).freeze()))
    }

    /// Bound only the next read, not time spent delivering buffered body data.
    async fn read_body_more(
        &mut self,
        timeout_duration: Option<Duration>,
        read_cap: Option<usize>,
        closed: Http1Error,
    ) -> Result<(), H2CornError> {
        if !self
            .read_more(timeout_duration, Http1Error::RequestBodyTimedOut, read_cap)
            .await?
        {
            return closed.err();
        }
        Ok(())
    }

    async fn read_more(
        &mut self,
        timeout_duration: Option<Duration>,
        timeout_error: Http1Error,
        max_bytes: Option<usize>,
    ) -> Result<bool, H2CornError> {
        let read = if let Some(max_bytes) = max_bytes {
            debug_assert!(max_bytes != 0);
            self.buffer.reserve(max_bytes.min(CHUNK_BUFFER_SIZE));
            let mut limited = (&mut self.reader).take(max_bytes as u64);
            with_optional_timeout(timeout_duration, limited.read_buf(&mut self.buffer))
                .await
                .map_err(|_| timeout_error.into_error())??
        } else {
            self.buffer.reserve(CHUNK_BUFFER_SIZE);
            with_optional_timeout(timeout_duration, self.reader.read_buf(&mut self.buffer))
                .await
                .map_err(|_| timeout_error.into_error())??
        };
        Ok(read != 0)
    }
}

struct BufferedTerminatorFinder<'a> {
    finder: &'a memmem::Finder<'static>,
    search_start: usize,
    overlap: usize,
}

impl<'a> BufferedTerminatorFinder<'a> {
    const fn new(finder: &'a memmem::Finder<'static>, needle_len: usize) -> Self {
        Self {
            finder,
            search_start: 0,
            overlap: needle_len.saturating_sub(1),
        }
    }

    fn find(&mut self, buffer: &[u8]) -> Option<usize> {
        let start = self.search_start.min(buffer.len());
        if let Some(offset) = buffer.get(start..).and_then(|tail| self.finder.find(tail)) {
            return Some(
                start
                    .checked_add(offset)
                    .expect("located delimiter is within buffer"),
            );
        }
        self.search_start = buffer.len().saturating_sub(self.overlap);
        None
    }

    const fn reset(&mut self) {
        self.search_start = 0;
    }
}

#[derive(Default)]
struct UpgradeHeaderFlags {
    websocket: bool,
    h2c: bool,
}

struct HeaderParseState {
    headers: H1RequestHeadersBuilder,
    host_header_index: Option<HeaderIndex>,
    connection: ConnectionHeaderTokens,
    upgrade: UpgradeHeaderFlags,
    chunked: bool,
    http2_settings: Option<PeerSettings>,
    header_meta: RequestHeaderMeta,
    collect_proxy_headers: bool,
}

/// The configured field policy, applied to trailers as well as headers.
///
/// Trailer values are discarded — ASGI does not expose request trailers — but
/// the grammar and the operator's limits still apply. Draining them as bare
/// CRLF-terminated lines admitted arbitrary text and any number of fields
/// through a second parser that knew nothing about `limit_request_fields`.
#[derive(Clone, Copy)]
pub(super) struct FieldLimits {
    max_fields: Option<usize>,
    max_field_size: Option<usize>,
}

impl FieldLimits {
    pub(super) fn from_config(config: &ServerConfig) -> Self {
        Self {
            max_fields: config.limit_request_fields.map(NonZeroUsize::get),
            max_field_size: config.http1.limit_request_field_size.map(NonZeroUsize::get),
        }
    }
}

/// Coalesce decoded chunked-body bytes before handing them to Python.
///
/// Chunk framing is a transport detail: exposing every legal one-byte chunk
/// turns a small request into an unbounded stream of Python calls. Only batch
/// bytes already buffered: a client can wait for the app before sending more.
struct ChunkDeliveryBatch {
    pending: BytesMut,
}

impl ChunkDeliveryBatch {
    fn new() -> Self {
        Self {
            pending: BytesMut::new(),
        }
    }

    async fn flush(&mut self, tx: &mpsc::Sender<StreamInput>, body: &mut RequestBodyState) {
        if self.pending.is_empty() || !body.should_deliver() {
            self.pending.clear();
            return;
        }

        let chunk = self.pending.split().freeze();
        if !send_if_open(tx, StreamInput::data(chunk)).await {
            body.stop_delivering();
        }
    }

    async fn push(
        &mut self,
        buffer: &mut BytesMut,
        chunk_len: usize,
        tx: &mpsc::Sender<StreamInput>,
        body: &mut RequestBodyState,
    ) -> Result<(), H2CornError> {
        match body.record_chunk(chunk_len as u64) {
            RequestBodyProgress::Continue => {},
            RequestBodyProgress::SizeLimitExceeded => {
                self.flush(tx, body).await;
                return Http1Error::RequestBodyLimitExceeded.err();
            },
            RequestBodyProgress::ContentLengthExceeded => {
                self.flush(tx, body).await;
                return Http1Error::RequestBodyTooLarge.err();
            },
        }

        if !body.should_deliver() {
            buffer.advance(chunk_len);
            return Ok(());
        }

        // With at most the trailing CRLF left, a refill would flush this
        // fragment alone. Forward substantial reads directly, but keep
        // packing tiny reads into shared batch storage so each queued byte
        // can't pin a separate socket buffer.
        if self.pending.is_empty()
            && (chunk_len >= CHUNK_DELIVERY_BATCH_BYTES
                || (chunk_len >= CHUNK_BUFFER_SIZE / 2
                    && buffer.len().saturating_sub(chunk_len) <= LINE_TERMINATOR.len()))
        {
            let chunk = buffer.split_to(chunk_len).freeze();
            if !send_if_open(tx, StreamInput::data(chunk)).await {
                body.stop_delivering();
            }
            return Ok(());
        }

        // A partial flush leaves the tail of the allocation available. Reuse
        // it instead of reserving a fresh 64 KiB for every short read.
        if self.pending.capacity() == 0 {
            self.pending.reserve(CHUNK_DELIVERY_BATCH_BYTES);
        }
        self.pending.extend_from_slice(&buffer.split_to(chunk_len));
        if self.pending.len() >= CHUNK_DELIVERY_BATCH_BYTES {
            self.flush(tx, body).await;
        }
        Ok(())
    }

    /// Refill while reading a chunk's data or its trailing CRLF. Apply app
    /// backpressure before starting the next network idle timeout.
    async fn refill<R: AsyncRead + Unpin>(
        &mut self,
        input: &mut RequestReader<R>,
        tx: &mpsc::Sender<StreamInput>,
        body: &mut RequestBodyState,
        timeout_duration: Option<Duration>,
    ) -> Result<(), H2CornError> {
        self.flush(tx, body).await;
        input
            .read_body_more(timeout_duration, None, Http1Error::ChunkClosed)
            .await
    }
}

/// A request target in one of the four forms of RFC 9112 §3.2, already checked
/// against the method that may use it: authority-form only for `CONNECT`,
/// asterisk-form only for `OPTIONS`, and neither of the other two for
/// `CONNECT`. Constructing one is the only way past that check.
enum ParsedRequestTarget {
    Origin(BytesStr),
    Absolute(Uri),
    Asterisk,
    Authority(ConnectAuthority),
}

struct RequestLineParts<'a> {
    method: Method,
    target: &'a [u8],
}

impl HeaderParseState {
    fn new(collect_proxy_headers: bool) -> Self {
        Self {
            headers: H1RequestHeadersBuilder::new(),
            host_header_index: None,
            connection: ConnectionHeaderTokens::default(),
            upgrade: UpgradeHeaderFlags::default(),
            chunked: false,
            http2_settings: None,
            header_meta: RequestHeaderMeta::default(),
            collect_proxy_headers,
        }
    }

    fn push_header(&mut self, head: &[u8], line: &[u8]) -> Result<(), HttpStatusCode> {
        let Some((name, [b':', raw_value @ ..])) =
            memchr(b':', line).and_then(|at| line.split_at_checked(at))
        else {
            return Err(status_code::BAD_REQUEST);
        };
        let value = trim_ows(raw_value);
        let index = self.headers.len();
        let known_name = self
            .headers
            .push(head, name, value)
            .map_err(|()| status_code::BAD_REQUEST)?;
        let Some(known_name) = known_name else {
            return Ok(());
        };

        self.apply_known_header(known_name, value, index)
    }

    fn apply_known_header(
        &mut self,
        known_name: KnownRequestHeaderName,
        value: &[u8],
        index: usize,
    ) -> Result<(), HttpStatusCode> {
        self.header_meta.observe_known_header_slice(
            known_name,
            value,
            index,
            self.collect_proxy_headers,
        );
        match known_name {
            KnownRequestHeaderName::Host => {
                if !request_authority_is_valid(value) || self.host_header_index.is_some() {
                    return Err(status_code::BAD_REQUEST);
                }
                self.host_header_index =
                    Some(HeaderIndex::new(index).expect("materialized header index fits isize"));
            },
            KnownRequestHeaderName::Connection => {
                self.connection |= parse_connection_header_tokens(value);
            },
            KnownRequestHeaderName::Upgrade => {
                // RFC 9110 §7.8: Upgrade is a list of protocols in order of
                // preference, so a client that also offers something we do
                // not speak still asked for the one we do.
                self.upgrade.websocket |= header_contains_token(value, b"websocket");
                self.upgrade.h2c |= header_contains_token(value, b"h2c");
            },
            KnownRequestHeaderName::Te => {
                if header_contains_token(value, b"trailers") {
                    self.header_meta.set_accepts_trailers();
                }
            },
            KnownRequestHeaderName::ContentLength => {
                if self.chunked {
                    return Err(status_code::BAD_REQUEST);
                }
                self.header_meta
                    .record_content_length(value)
                    .map_err(|_| status_code::BAD_REQUEST)?;
            },
            KnownRequestHeaderName::TransferEncoding => {
                // A repeated field line is a second application of chunked,
                // and Content-Length alongside Transfer-Encoding is RFC 9112
                // 6.3 rule 3. Both are unframed, so both stay 400.
                if self.chunked || self.header_meta.content_length().is_some() {
                    return Err(status_code::BAD_REQUEST);
                }
                match classify_transfer_coding(value) {
                    TransferCoding::Chunked => self.chunked = true,
                    TransferCoding::Unsupported => {
                        // RFC 9112 6.1: valid framing, but we do not implement the coding.
                        return Err(status_code::NOT_IMPLEMENTED);
                    },
                    TransferCoding::Malformed => {
                        return Err(status_code::BAD_REQUEST);
                    },
                }
            },
            KnownRequestHeaderName::Http2Settings => {
                let settings = parse_http2_settings(value).map_err(|_| status_code::BAD_REQUEST)?;
                if self.http2_settings.replace(settings).is_some() {
                    return Err(status_code::BAD_REQUEST);
                }
            },
            KnownRequestHeaderName::Accept
            | KnownRequestHeaderName::AcceptEncoding
            | KnownRequestHeaderName::AcceptLanguage
            | KnownRequestHeaderName::Authorization
            | KnownRequestHeaderName::CacheControl
            | KnownRequestHeaderName::ContentType
            | KnownRequestHeaderName::Cookie
            | KnownRequestHeaderName::Expect
            | KnownRequestHeaderName::Forwarded
            | KnownRequestHeaderName::IfModifiedSince
            | KnownRequestHeaderName::IfNoneMatch
            | KnownRequestHeaderName::KeepAlive
            | KnownRequestHeaderName::Origin
            | KnownRequestHeaderName::Pragma
            | KnownRequestHeaderName::ProxyConnection
            | KnownRequestHeaderName::Referer
            | KnownRequestHeaderName::SecWebSocketVersion
            | KnownRequestHeaderName::SecWebSocketKey
            | KnownRequestHeaderName::SecWebSocketProtocol
            | KnownRequestHeaderName::SecWebSocketExtensions
            | KnownRequestHeaderName::UserAgent
            | KnownRequestHeaderName::XForwardedFor
            | KnownRequestHeaderName::XForwardedProto
            | KnownRequestHeaderName::XForwardedHost
            | KnownRequestHeaderName::XForwardedPort
            | KnownRequestHeaderName::XForwardedPrefix => {},
        }
        Ok(())
    }
}

#[derive(Debug)]
enum HeadReadError {
    /// End the connection without writing a response.
    Close(H2CornError),
    /// Write an empty response with this status before closing.
    Reject(HttpStatusCode),
}

impl From<H2CornError> for HeadReadError {
    fn from(error: H2CornError) -> Self {
        Self::Close(error)
    }
}

impl From<HttpStatusCode> for HeadReadError {
    fn from(status: HttpStatusCode) -> Self {
        Self::Reject(status)
    }
}

struct HeadLineCursor<'a> {
    remaining: Option<&'a [u8]>,
}

impl<'a> HeadLineCursor<'a> {
    const fn new(head: &'a [u8]) -> Self {
        Self {
            remaining: Some(head),
        }
    }

    fn next_line(&mut self) -> Result<Option<&'a [u8]>, HttpStatusCode> {
        let Some(remaining) = self.remaining else {
            return Ok(None);
        };
        let Some(delimiter_start) = memchr2(b'\r', b'\n', remaining) else {
            self.remaining = None;
            return Ok(Some(remaining));
        };
        let (line, delimiter) = remaining.split_at(delimiter_start);
        let [b'\r', b'\n', rest @ ..] = delimiter else {
            return Err(status_code::BAD_REQUEST);
        };
        self.remaining = Some(rest);
        Ok(Some(line))
    }
}

async fn read_request_head<R>(
    input: &mut RequestReader<R>,
    timeout_duration: Option<Duration>,
    first_request: bool,
    limit_request_head_size: Option<usize>,
) -> Result<Option<Bytes>, HeadReadError>
where
    R: AsyncRead + Unpin,
{
    let mut header_search =
        BufferedTerminatorFinder::new(&HEADER_TERMINATOR_FINDER, HEADER_TERMINATOR.len());
    let (header_len, total_len) = loop {
        if let Some(end) = header_search.find(&input.buffer) {
            let total_len = end
                .checked_add(HEADER_TERMINATOR.len())
                .expect("located header terminator fits buffer");
            if limit_request_head_size.is_some_and(|limit| total_len > limit) {
                return Err(status_code::REQUEST_HEADER_FIELDS_TOO_LARGE.into());
            }
            break (end, total_len);
        }
        let read_cap =
            limit_request_head_size.map(|limit| limit.saturating_sub(input.buffer.len()));
        if read_cap == Some(0) {
            return Err(status_code::REQUEST_HEADER_FIELDS_TOO_LARGE.into());
        }
        let timeout_error = if !first_request && input.buffer.is_empty() {
            Http1Error::KeepAliveTimedOut
        } else {
            Http1Error::RequestHeadTimedOut
        };
        if !input
            .read_more(timeout_duration, timeout_error, read_cap)
            .await?
        {
            if input.buffer.is_empty() {
                return Ok(None);
            }
            return Err(HeadReadError::Close(
                Http1Error::RequestHeadClosed.into_error(),
            ));
        }
    };

    let mut head = input.buffer.split_to(total_len);
    head.truncate(header_len);
    Ok(Some(head.freeze()))
}

fn parse_request_line(
    line: &[u8],
    max_size: Option<usize>,
) -> Result<RequestLineParts<'_>, HeadReadError> {
    if max_size.is_some_and(|limit| line.len() > limit) {
        return Err(status_code::URI_TOO_LONG.into());
    }
    let Some((method_bytes, [b' ', after_method @ ..])) =
        memchr(b' ', line).and_then(|at| line.split_at_checked(at))
    else {
        return Err(HeadReadError::Close(
            Http1Error::InvalidRequestLine.into_error(),
        ));
    };
    let Some((target, [b' ', version @ ..])) =
        memchr(b' ', after_method).and_then(|at| after_method.split_at_checked(at))
    else {
        return Err(HeadReadError::Close(
            Http1Error::InvalidRequestLine.into_error(),
        ));
    };
    let method = parse_request_method(method_bytes)
        .map_err(|_| Http1Error::InvalidRequestMethod.into_error())?;
    // Every other version is refused with 400, including HTTP/1.0. Not
    // 505: RFC 9110 15.6.6 scopes that status to the *major* version, and
    // major version 1 is supported. h2corn does not serve HTTP/1.0 -- that
    // needs close-delimited framing, no chunked, no keep-alive-by-default
    // and no 100-continue, a second framing regime through the whole
    // response path -- but saying so with 505 misstated the reason.
    if version != b"HTTP/1.1" {
        return Err(status_code::BAD_REQUEST.into());
    }
    Ok(RequestLineParts { method, target })
}

fn parse_headers(
    lines: &mut HeadLineCursor<'_>,
    head: &[u8],
    limits: FieldLimits,
    collect_proxy_headers: bool,
) -> Result<HeaderParseState, HttpStatusCode> {
    let mut state = HeaderParseState::new(collect_proxy_headers);
    while let Some(line) = lines.next_line()? {
        if line.is_empty() {
            continue;
        }
        // Earlier nonempty lines have each inserted a field. Apply the limits
        // before interpreting this line, so an over-limit field returns 431
        // regardless of its name or value.
        if limits
            .max_fields
            .is_some_and(|limit| state.headers.len() >= limit)
            || limits
                .max_field_size
                .is_some_and(|limit| line.len() > limit)
        {
            return Err(status_code::REQUEST_HEADER_FIELDS_TOO_LARGE);
        }
        state.push_header(head, line)?;
    }
    Ok(state)
}

fn parsed_request_from_head(
    head: Bytes,
    method: Method,
    target_range: Range<usize>,
    header_state: HeaderParseState,
    scheme: &'static str,
    request_policies: &RequestPolicies,
) -> Result<ParsedRequest, HttpStatusCode> {
    let scheme = BytesStr::from_static(scheme);
    let HeaderParseState {
        headers,
        host_header_index,
        connection,
        upgrade,
        chunked,
        http2_settings,
        header_meta,
        ..
    } = header_state;
    // Every way a target can fail to parse is the client's, and the framing is
    // intact by the time we get here, so each one is answerable with a status
    // rather than a dropped connection.
    let Some(host_header_index) = host_header_index else {
        return Err(status_code::BAD_REQUEST);
    };
    let headers = headers.finish(head);
    let target_bytes = headers
        .head()
        .get(target_range)
        .expect("request target belongs to head");
    let Ok(request_target) =
        parse_request_target(&method, target_bytes, &headers, host_header_index)
    else {
        return Err(status_code::BAD_REQUEST);
    };
    let target = match request_target {
        // The authority is the whole target: `CONNECT` asks for a tunnel to it,
        // which the shared planner answers with 501 for both protocols.
        ParsedRequestTarget::Authority(authority) => DomainRequestTarget::connect(authority),
        ParsedRequestTarget::Origin(path) => DomainRequestTarget::normal(scheme, path),
        ParsedRequestTarget::Absolute(uri) => DomainRequestTarget::normal(
            scheme,
            uri.path_and_query()
                .map_or(BytesStr::from_static("/"), |path_and_query| {
                    BytesStr::from(path_and_query.as_str())
                }),
        ),
        ParsedRequestTarget::Asterisk => {
            DomainRequestTarget::normal(scheme, BytesStr::from_static("*"))
        },
    };
    // One source of truth: `Content-Length: 0` means no body, and that is a
    // derivation rather than a second assignment kept in step by hand.
    let body_kind = if chunked {
        RequestBodyKind::Chunked
    } else {
        header_meta
            .content_length()
            .and_then(NonZeroU64::new)
            .map_or(RequestBodyKind::None, RequestBodyKind::ContentLength)
    };
    let request = RequestHead {
        http_version: HttpVersion::Http1_1,
        method,
        target,
        headers: RequestHeaders::from_h1(headers),
        header_meta,
    };
    let route = if upgrade.websocket && connection.upgrade() {
        if body_kind != RequestBodyKind::None {
            return Err(status_code::BAD_REQUEST);
        }
        let bad_request = RequestRoute::Upgrade(UpgradeRequest::WebSocketBadRequest);
        match request.header_meta.websocket() {
            Some(websocket)
                if websocket.version == ParsedWebSocketVersion::Supported
                    && request.method == Method::GET
                    && let ParsedWebSocketKey::Valid(key) = websocket.key
                    && let Some(meta) = websocket.request.clone().into_valid() =>
            {
                RequestRoute::Upgrade(UpgradeRequest::WebSocket {
                    key,
                    meta: Box::new(meta),
                })
            },
            Some(websocket) if !websocket.version.is_unsupported() => bad_request,
            _ => RequestRoute::Upgrade(UpgradeRequest::WebSocketUnsupportedVersion),
        }
    } else if let Some(settings) = http2_settings
        && upgrade.h2c
        && connection.upgrade()
        && connection.http2_settings()
    {
        if body_kind == RequestBodyKind::None {
            RequestRoute::Upgrade(UpgradeRequest::H2c { settings })
        } else {
            RequestRoute::Http(body_kind)
        }
    } else {
        RequestRoute::Http(body_kind)
    };
    let policy = if matches!(
        &route,
        RequestRoute::Upgrade(
            UpgradeRequest::WebSocket { .. }
                | UpgradeRequest::WebSocketBadRequest
                | UpgradeRequest::WebSocketUnsupportedVersion
        )
    ) {
        request_policies.default_policy()
    } else {
        request_policies.resolve(&request)?
    };

    Ok(ParsedRequest {
        request,
        route,
        persistence: if connection.close() {
            ConnectionPersistence::Close
        } else {
            ConnectionPersistence::KeepAlive
        },
        policy,
    })
}

async fn read_parsed_head<R: AsyncRead + Unpin>(
    input: &mut RequestReader<R>,
    config: &ServerConfig,
    scheme: &'static str,
    timeout_duration: Option<Duration>,
    first_request: bool,
) -> Result<Option<ParsedRequest>, HeadReadError> {
    let http1 = &config.http1;
    let Some(head) = read_request_head(
        input,
        timeout_duration,
        first_request,
        http1.limit_request_head_size.map(NonZeroUsize::get),
    )
    .await?
    else {
        return Ok(None);
    };

    let mut lines = HeadLineCursor::new(head.as_ref());
    let mut first = lines.next_line()?;
    // RFC 9112 2.2: a server SHOULD ignore at least one empty line received
    // before the request-line. Clients have historically left a stray CRLF
    // after a request body, and dropping the connection over it is the least
    // robust thing available.
    if first == Some(&b""[..]) {
        first = lines.next_line()?;
    }
    let request_line = first.ok_or_else(|| Http1Error::EmptyRequestHead.into_error())?;
    let RequestLineParts { method, target } = parse_request_line(
        request_line,
        http1.limit_request_line_size.map(NonZeroUsize::get),
    )?;
    let target_range = head
        .subslice_range(target)
        .expect("request target belongs to head");
    let header_state = parse_headers(
        &mut lines,
        head.as_ref(),
        FieldLimits::from_config(config),
        config.proxy.trust_headers,
    )?;
    let parsed = parsed_request_from_head(
        head,
        method,
        target_range,
        header_state,
        scheme,
        &config.request_policies,
    )?;
    Ok(Some(parsed))
}

pub(super) async fn read_request<R, W>(
    input: &mut RequestReader<R>,
    writer: &mut BufWriter<W>,
    config: &ServerConfig,
    scheme: &'static str,
    timeout_duration: Option<Duration>,
    first_request: bool,
) -> Result<Option<ParsedRequest>, H2CornError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    match read_parsed_head(input, config, scheme, timeout_duration, first_request).await {
        Ok(parsed) => Ok(parsed),
        Err(HeadReadError::Close(error)) => Err(error),
        Err(HeadReadError::Reject(status)) => {
            write_empty_response(writer, &config.response_headers, status, true).await?;
            Ok(None)
        },
    }
}

/// Deliver a streamed body through its framing boundary, then queue end-of-stream.
pub(super) async fn read_body<R>(
    input: &mut RequestReader<R>,
    kind: StreamedBodyKind,
    tx: &mpsc::Sender<StreamInput>,
    mut body: RequestBodyState,
    timeout_duration: Option<Duration>,
    limits: FieldLimits,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin,
{
    match kind {
        StreamedBodyKind::ContentLength(len) => {
            read_fixed_body(input, len.get(), tx, &mut body, timeout_duration).await?;
        },
        StreamedBodyKind::Chunked => {
            read_chunked_body(input, tx, &mut body, timeout_duration, limits).await?;
        },
    }
    send_best_effort(tx, StreamInput::EndStream).await;
    Ok(())
}

async fn read_fixed_body<R>(
    input: &mut RequestReader<R>,
    len: u64,
    tx: &mpsc::Sender<StreamInput>,
    body: &mut RequestBodyState,
    timeout_duration: Option<Duration>,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin,
{
    let mut remaining = usize::try_from(len).map_err(|_| Http1Error::RequestBodyTooLarge)?;

    while remaining > 0 {
        if input.buffer.is_empty() {
            input
                .read_body_more(timeout_duration, None, Http1Error::RequestBodyClosed)
                .await?;
        }
        let chunk_len = usize::min(input.buffer.len(), remaining);
        consume_body_bytes(&mut input.buffer, chunk_len, tx, body).await?;
        remaining = remaining
            .checked_sub(chunk_len)
            .expect("consumed bytes fit remaining fixed body");
    }

    Ok(())
}

async fn read_chunked_body<R>(
    input: &mut RequestReader<R>,
    tx: &mpsc::Sender<StreamInput>,
    body: &mut RequestBodyState,
    timeout_duration: Option<Duration>,
    limits: FieldLimits,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin,
{
    let mut batch = ChunkDeliveryBatch::new();
    loop {
        let size = read_chunk_size_line(input, timeout_duration, &mut batch, tx, body).await?;
        if size == 0 {
            batch.flush(tx, body).await;
            drain_chunked_trailers(input, timeout_duration, limits).await?;
            return match body.finish() {
                RequestBodyFinish::Complete => Ok(()),
                RequestBodyFinish::ContentLengthMismatch => Http1Error::RequestBodyClosed.err(),
            };
        }
        match body.preview_chunk(size as u64) {
            RequestBodyProgress::Continue => {},
            RequestBodyProgress::SizeLimitExceeded => {
                batch.flush(tx, body).await;
                return Http1Error::RequestBodyLimitExceeded.err();
            },
            RequestBodyProgress::ContentLengthExceeded => {
                batch.flush(tx, body).await;
                return Http1Error::RequestBodyTooLarge.err();
            },
        }

        let mut remaining = size;
        while remaining > 0 {
            if input.buffer.is_empty() {
                batch.refill(input, tx, body, timeout_duration).await?;
            }
            let chunk_len = input.buffer.len().min(remaining);
            batch.push(&mut input.buffer, chunk_len, tx, body).await?;
            remaining = remaining
                .checked_sub(chunk_len)
                .expect("consumed bytes fit remaining chunk");
        }

        while input.buffer.len() < LINE_TERMINATOR.len() {
            batch.refill(input, tx, body, timeout_duration).await?;
        }
        if input.buffer.first_chunk::<2>() != Some(LINE_TERMINATOR) {
            batch.flush(tx, body).await;
            return Http1Error::ChunkMissingCrlf.err();
        }
        input.buffer.advance(LINE_TERMINATOR.len());
    }
}

async fn consume_body_bytes(
    buffer: &mut BytesMut,
    chunk_len: usize,
    tx: &mpsc::Sender<StreamInput>,
    body: &mut RequestBodyState,
) -> Result<(), H2CornError> {
    match body.record_chunk(chunk_len as u64) {
        RequestBodyProgress::Continue => {},
        RequestBodyProgress::SizeLimitExceeded => Http1Error::RequestBodyLimitExceeded.err()?,
        RequestBodyProgress::ContentLengthExceeded => Http1Error::RequestBodyTooLarge.err()?,
    }
    if body.should_deliver() {
        let chunk = buffer.split_to(chunk_len).freeze();
        if !send_if_open(tx, StreamInput::data(chunk)).await {
            body.stop_delivering();
        }
    } else {
        buffer.advance(chunk_len);
    }
    Ok(())
}

async fn read_chunk_size_line<R>(
    input: &mut RequestReader<R>,
    timeout_duration: Option<Duration>,
    batch: &mut ChunkDeliveryBatch,
    tx: &mpsc::Sender<StreamInput>,
    body: &mut RequestBodyState,
) -> Result<usize, H2CornError>
where
    R: AsyncRead + Unpin,
{
    let mut line_search =
        BufferedTerminatorFinder::new(&LINE_TERMINATOR_FINDER, LINE_TERMINATOR.len());
    loop {
        if let Some(end) = line_search.find(&input.buffer) {
            let size = consume_chunk_size_line(&mut input.buffer, end);
            if size.is_err() {
                batch.flush(tx, body).await;
            }
            return size;
        }
        batch.flush(tx, body).await;
        let read_cap = MAX_CHUNK_SIZE_LINE_WIRE_BYTES.saturating_sub(input.buffer.len());
        if read_cap == 0 {
            return Http1Error::InvalidChunkSize.err();
        }
        input
            .read_body_more(
                timeout_duration,
                Some(read_cap),
                Http1Error::ChunkedBodyClosed,
            )
            .await?;
    }
}

fn consume_chunk_size_line(buffer: &mut BytesMut, line_end: usize) -> Result<usize, H2CornError> {
    if line_end > MAX_CHUNK_SIZE_LINE_BYTES {
        return Http1Error::InvalidChunkSize.err();
    }
    let Some(line) = buffer.get(..line_end) else {
        return Http1Error::InvalidChunkSize.err();
    };
    let size = parse_chunk_size(line)?;
    buffer.advance(
        line_end
            .checked_add(LINE_TERMINATOR.len())
            .expect("located chunk line terminator fits buffer"),
    );
    Ok(size)
}

fn validate_trailer_line(line: &[u8], limits: FieldLimits) -> Result<(), H2CornError> {
    if limits
        .max_field_size
        .is_some_and(|limit| line.len() > limit)
    {
        return Http1Error::TrailerFieldTooLarge.err();
    }
    let Some((name, [b':', raw_value @ ..])) =
        memchr(b':', line).and_then(|at| line.split_at_checked(at))
    else {
        return Http1Error::MalformedHeaderLine.err();
    };
    if request_header_name_needs_lowercase(name).is_none() {
        return Http1Error::InvalidHeaderName.err();
    }
    if trailer_field_name_is_forbidden(name) {
        return Http1Error::MalformedHeaderLine.err();
    }
    if !header_value_is_valid(raw_value) {
        return Http1Error::InvalidHeaderValue.err();
    }
    Ok(())
}

async fn drain_chunked_trailers<R>(
    input: &mut RequestReader<R>,
    timeout_duration: Option<Duration>,
    limits: FieldLimits,
) -> Result<(), H2CornError>
where
    R: AsyncRead + Unpin,
{
    let mut field_budget = limits.max_fields;
    let mut line_search =
        BufferedTerminatorFinder::new(&LINE_TERMINATOR_FINDER, LINE_TERMINATOR.len());
    let mut byte_budget = MAX_TRAILER_SECTION_BYTES;
    loop {
        let Some(end) = line_search.find(&input.buffer) else {
            let Some(read_cap) = byte_budget
                .checked_sub(input.buffer.len())
                .filter(|&bytes| bytes != 0)
            else {
                return Http1Error::MalformedHeaderLine.err();
            };
            input
                .read_body_more(
                    timeout_duration,
                    Some(read_cap),
                    Http1Error::ChunkedTrailersClosed,
                )
                .await?;
            continue;
        };
        let line_len = end
            .checked_add(LINE_TERMINATOR.len())
            .expect("located trailer line terminator fits buffer");
        byte_budget = byte_budget
            .checked_sub(line_len)
            .ok_or(Http1Error::MalformedHeaderLine)?;
        if end == 0 {
            input.buffer.advance(line_len);
            return Ok(());
        }
        if let Some(remaining) = &mut field_budget {
            *remaining = remaining
                .checked_sub(1)
                .ok_or(Http1Error::TooManyTrailerFields)?;
        }
        let Some(line) = input.buffer.get(..end) else {
            return Http1Error::MalformedHeaderLine.err();
        };
        validate_trailer_line(line, limits)?;
        input.buffer.advance(line_len);
        line_search.reset();
    }
}

fn parse_request_target(
    method: &Method,
    target: &[u8],
    headers: &H1RequestHeaders,
    host_header_index: HeaderIndex,
) -> Result<ParsedRequestTarget, H2CornError> {
    // `CONNECT` names a tunnel endpoint, never a resource: the other three
    // forms carry no authority to tunnel to, and admitting one would hand the
    // application an ordinary request for `/` instead (RFC 9112 §3.4).
    if method == Method::CONNECT {
        // Authority-form is the host and port of the tunnel destination and
        // nothing else (RFC 9112 §3.2.3), which also makes the authority the
        // whole target — so it borrows the head rather than being rebuilt.
        let Some(authority) = ParsedAuthority::parse(headers.head().slice_ref(target))
            .and_then(ParsedAuthority::into_connect)
        else {
            return Http1Error::InvalidRequestTargetForm.err();
        };
        return Ok(ParsedRequestTarget::Authority(authority));
    }
    match target {
        // Asterisk-form addresses the server itself, which only `OPTIONS` may
        // ask about (RFC 9112 §3.2.4).
        b"*" if method == Method::OPTIONS => return Ok(ParsedRequestTarget::Asterisk),
        b"*" => return Http1Error::InvalidRequestTargetForm.err(),
        [b'/', ..] => {
            let Some(path) = BytesStr::from_valid_path(method, headers.head().slice_ref(target))
            else {
                return Http1Error::InvalidRequestTargetForm.err();
            };
            return Ok(ParsedRequestTarget::Origin(path));
        },
        _ => {},
    }
    if !raw_absolute_form_target_is_valid(method, target) {
        return Http1Error::InvalidAbsoluteFormTarget.err();
    }
    let uri = str::from_utf8(target)
        .map_err(|_| Http1Error::RequestTargetNotUtf8)?
        .parse::<Uri>()
        .map_err(|_| Http1Error::InvalidAbsoluteFormTarget)?;
    // Absolute-form is the only remaining legal form, and it is absolute only
    // with a scheme; a bare `host:port` is authority-form, which no method but
    // `CONNECT` may send.
    let Some(scheme) = uri.scheme() else {
        return Http1Error::InvalidRequestTargetForm.err();
    };
    let Some(authority) = uri.authority() else {
        return Http1Error::InvalidAbsoluteFormTarget.err();
    };
    if !request_scheme_is_valid(scheme.as_str().as_bytes())
        || !request_authority_is_valid(authority.as_str().as_bytes())
        || uri
            .path_and_query()
            .is_some_and(|path| !request_path_is_valid(method, path.as_str().as_bytes()))
    {
        return Http1Error::InvalidAbsoluteFormTarget.err();
    }
    if !headers
        .get(host_header_index.as_inner())
        .expect("recorded host index must exist")
        .value()
        .eq_ignore_ascii_case(authority.as_str().as_bytes())
    {
        return Http1Error::ConflictingAbsoluteFormAuthority.err();
    }
    Ok(ParsedRequestTarget::Absolute(uri))
}

/// Validate the absolute-form grammar directly on the request-target bytes.
///
/// This intentionally precedes `Uri` parsing: `Uri` has no fragment field and
/// therefore cannot report a `#fragment` that appeared on the wire.
fn raw_absolute_form_target_is_valid(method: &Method, target: &[u8]) -> bool {
    let Some((scheme, [b':', after_scheme @ ..])) =
        memchr(b':', target).and_then(|at| target.split_at_checked(at))
    else {
        return false;
    };
    let Some(after_authority) = after_scheme.strip_prefix(b"//") else {
        return false;
    };
    let authority_end = after_authority
        .iter()
        .position(|byte| matches!(*byte, b'/' | b'?' | b'#'))
        .unwrap_or(after_authority.len());
    let (authority, path_and_query) = after_authority.split_at(authority_end);

    !target.contains(&b'#')
        && request_scheme_is_valid(scheme)
        && request_authority_is_valid(authority)
        && (path_and_query.is_empty() || request_path_is_valid(method, path_and_query))
}

fn parse_http2_settings(value: &[u8]) -> Result<PeerSettings, H2CornError> {
    let decoded = crate::base64::decode_url(value.trim_ascii())
        .map_err(|()| Http1Error::InvalidHttp2SettingsBase64UrlPayload.into_error())?;
    if !decoded.len().is_multiple_of(SETTING_ENTRY_LEN) {
        return Http1Error::InvalidHttp2SettingsPayloadLength.err();
    }
    parse_settings_payload(decoded.as_ref())
}

#[cfg(test)]
mod tests;
