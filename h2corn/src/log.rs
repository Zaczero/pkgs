mod event;
mod sink;

use core::fmt::NumBuffer;
use std::ascii::Char;
use std::io::{self, Write};
use std::mem::MaybeUninit;
use std::num::{NonZeroU8, NonZeroU64};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use std::{fmt, str};

use anstream::{AutoStream, ColorChoice};
use http::Method;
use owo_colors::{OwoColorize as _, Style};

use crate::config::LogFormat;
use crate::http::digits;
use crate::http::response::ResponseAction;
use crate::http::scope::{ScopeHost, forwarded_client};
use crate::http::types::{BytesStr, HttpStatusCode, HttpVersion, RequestHead, status_code};
pub(crate) use crate::log::event::Event;
use crate::proxy_protocol::ConnectionInfo;
use crate::runtime::{ConnectionShared, RequestContext};
use crate::websocket::{WebSocketCloseCode, close_code};

const MAX_IPV4_CLIENT: &str = "255.255.255.255:65535";
const MAX_IPV6_CLIENT: &str = "[ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]:65535";
const ACCESS_LOG_LINE_CAPACITY: usize = 128;
const IPV4_CLIENT_WIDTH: usize = MAX_IPV4_CLIENT.len() - 2;
/// Each unit with the scale it divides by. One table rather than two keeps a
/// suffix from drifting away from the magnitude it names.
const BYTE_UNITS: [(NonZeroU64, &str); 5] = [
    (NonZeroU64::MIN, "b"),
    (
        NonZeroU64::new(1 << 10).expect("positive unit scale"),
        "kib",
    ),
    (
        NonZeroU64::new(1 << 20).expect("positive unit scale"),
        "mib",
    ),
    (
        NonZeroU64::new(1 << 30).expect("positive unit scale"),
        "gib",
    ),
    (
        NonZeroU64::new(1 << 40).expect("positive unit scale"),
        "tib",
    ),
];

static ACCESS_LOG_MODE: LazyLock<AccessLogMode> = LazyLock::new(|| {
    if AutoStream::choice(&io::stderr()) == ColorChoice::Never {
        AccessLogMode::Plain
    } else {
        AccessLogMode::Styled
    }
});

/// How long graceful shutdown waits for queued access-log lines to be written.
const LOG_FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

/// Decimal places for a scaled figure. An enum rather than a count keeps the
/// formatting match exhaustive, so no arm has to stand in for the impossible.
#[derive(Clone, Copy)]
enum Decimals {
    None,
    One,
    Two,
}

impl Decimals {
    const fn factor(self) -> NonZeroU8 {
        NonZeroU8::new(match self {
            Self::None => 1,
            Self::One => 10,
            Self::Two => 100,
        })
        .expect("decimal scale is positive")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AccessLogMode {
    Plain,
    Styled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RequestSummaryKind {
    Http,
    WebSocket,
}

#[derive(Clone, Debug)]
pub(crate) struct AccessLogRequest {
    method: Method,
    path_and_query: BytesStr,
    http_version: HttpVersion,
}

impl AccessLogRequest {
    fn from_request(request: &RequestHead) -> Self {
        Self {
            method: request.method.clone(),
            path_and_query: request.log_target().clone(),
            http_version: request.http_version,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HttpAccessLogEntry<'a> {
    pub request: &'a AccessLogRequest,
    pub client_label: &'a str,
    pub format: LogFormat,
    pub status: HttpStatusCode,
    pub duration: Duration,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct WebSocketAccessLogEntry<'a> {
    pub request: &'a AccessLogRequest,
    pub client_label: &'a str,
    pub format: LogFormat,
    pub close_code: WebSocketCloseCode,
    pub duration: Duration,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
struct AccessLogIoSummary {
    duration: Duration,
    rx_bytes: u64,
    tx_bytes: u64,
}

struct IoSummaryDisplay(AccessLogIoSummary);

impl fmt::Display for IoSummaryDisplay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_io_summary_to(f, self.0.duration, self.0.rx_bytes, self.0.tx_bytes)
    }
}

pub(crate) enum AccessLogBuf {
    Inline {
        bytes: [MaybeUninit<u8>; ACCESS_LOG_LINE_CAPACITY],
        len: u8,
    },
    Spilled(Vec<u8>),
}

impl AccessLogBuf {
    const fn new() -> Self {
        Self::Inline {
            bytes: [MaybeUninit::uninit(); ACCESS_LOG_LINE_CAPACITY],
            len: 0,
        }
    }

    fn append(&mut self, value: &[u8]) {
        let (bytes, len) = match self {
            Self::Spilled(spilled) => {
                spilled.extend_from_slice(value);
                return;
            },
            Self::Inline { bytes, len } => (bytes, len),
        };
        let used = usize::from(*len);
        let end = used
            .checked_add(value.len())
            .expect("access line extent fits usize");
        if let Some(destination) = bytes.get_mut(used..end) {
            destination.write_copy_of_slice(value);
            *len = u8::try_from(end).expect("inline access line fits its length field");
            return;
        }

        // A first spill happens before the rest of the access-line fields are
        // formatted. Leave room for that suffix rather than immediately
        // reallocating and copying this prefix on the next append.
        let capacity = end
            .checked_next_power_of_two()
            .unwrap_or(end)
            .max(ACCESS_LOG_LINE_CAPACITY * 2);
        let mut spilled = Vec::with_capacity(capacity);
        spilled.extend_from_slice(self.as_slice());
        spilled.extend_from_slice(value);
        *self = Self::Spilled(spilled);
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { bytes, len } => {
                let initialized = bytes
                    .get(..usize::from(*len))
                    .expect("inline access log length fits its fixed buffer");
                // SAFETY: `len` is bounded by the inline capacity and append
                // advances it only after initializing the preceding byte range.
                unsafe { initialized.assume_init_ref() }
            },
            Self::Spilled(bytes) => bytes,
        }
    }
}

struct AccessLogWriter<'a>(&'a mut AccessLogBuf);

impl fmt::Write for AccessLogWriter<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0.append(value.as_bytes());
        Ok(())
    }
}

/// Client-controlled text, rendered so no byte of it can act on whoever reads
/// the log.
///
/// The HTTP/1 request-target grammar excludes space, CR and LF — so a client
/// cannot forge a second log entry — but not the other control bytes, so `ESC`
/// reaches this far and would otherwise drive an operator's terminal. Escaping
/// it here, rather than scrubbing at the write end, keeps the entry faithful:
/// `/\x1b[31m` is what was requested, where stripping it left `/` and said
/// nothing about the difference.
fn write_escaped(out: &mut impl fmt::Write, value: &str) -> fmt::Result {
    let mut rest = value;
    while let Some(offset) = rest.find(char::is_control) {
        let (printable, tail) = rest.split_at(offset);
        out.write_str(printable)?;
        let mut chars = tail.chars();
        let control = chars.next().ok_or(fmt::Error)?;
        // `\xNN` names one byte, so it may only stand for a character that
        // *is* one byte; C1 controls are two and get their code point.
        if control.is_ascii() {
            write!(out, "\\x{:02x}", u32::from(control))?;
        } else {
            write!(out, "\\u{{{:02x}}}", u32::from(control))?;
        }
        rest = chars.as_str();
    }
    out.write_str(rest)
}

const REDACTED_QUERY_VALUE: &str = "REDACTED";

/// Query parameter keys whose values are redacted in default access logs so
/// credentials carried in URLs (for example WebSocket auth tokens or OAuth
/// callback codes) do not leak to stderr or log shippers.
fn is_sensitive_query_key(key: &str) -> bool {
    const SENSITIVE_KEYS: &[&str] = &[
        "token",
        "access_token",
        "refresh_token",
        "id_token",
        "api_key",
        "apikey",
        "key",
        "secret",
        "password",
        "passwd",
        "auth",
        "ticket",
        "code",
        "sig",
        "signature",
        "jwt",
        "session",
        "session_id",
    ];
    SENSITIVE_KEYS
        .iter()
        .any(|sensitive| key.eq_ignore_ascii_case(sensitive))
}

/// Stream a request target with sensitive query parameter values replaced by
/// `REDACTED`, without allocating a temporary `String`. When no `?` is present
/// (the common case), `write_part` is called once on the entire target.
fn write_redacted_target<W: fmt::Write>(
    out: &mut W,
    target: &str,
    mut write_part: impl FnMut(&mut W, &str) -> fmt::Result,
) -> fmt::Result {
    let Some((path, query_and_frag)) = target.split_once('?') else {
        return write_part(out, target);
    };
    write_part(out, path)?;
    out.write_char('?')?;
    let (query, fragment) = match query_and_frag.split_once('#') {
        Some((query, fragment)) => (query, Some(fragment)),
        None => (query_and_frag, None),
    };
    for (index, pair) in query.split('&').enumerate() {
        if index > 0 {
            out.write_char('&')?;
        }
        if let Some((key, _value)) = pair.split_once('=')
            && is_sensitive_query_key(key)
        {
            write_part(out, key)?;
            out.write_char('=')?;
            out.write_str(REDACTED_QUERY_VALUE)?;
            continue;
        }
        write_part(out, pair)?;
    }
    if let Some(fragment) = fragment {
        out.write_char('#')?;
        write_part(out, fragment)?;
    }
    Ok(())
}

struct RedactedTarget<'a>(&'a str);

impl fmt::Display for RedactedTarget<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_redacted_target(f, self.0, fmt::Formatter::write_str)
    }
}

fn format_client_label(format: LogFormat, append: impl FnOnce(&mut String)) -> String {
    let mut label = String::with_capacity(MAX_IPV6_CLIENT.len());
    append(&mut label);
    // Column alignment is a property of the human-readable line. JSON must
    // carry the label verbatim: a forwarded host can legitimately end in a
    // space, so padding here and trimming there would silently rewrite
    // peer-supplied content.
    if format != LogFormat::Json && !label.starts_with('[') {
        while label.len() < IPV4_CLIENT_WIDTH {
            label.push(' ');
        }
    }
    label
}

pub(crate) fn format_peer_label(format: LogFormat, info: &ConnectionInfo) -> Box<str> {
    format_client_label(format, |out| append_connection_client_label(out, info)).into_boxed_str()
}

struct ActiveAccessLog {
    // Keep server settlement waiting until this request has emitted its last line,
    // and borrow the connection-cached client label without copying per request.
    connection: Arc<ConnectionShared>,
    request: AccessLogRequest,
    /// Per-request label only when trusted proxy headers can vary the client per request;
    /// `None` borrows `connection.default_client_label()` directly with zero copy.
    per_request_client_label: Option<String>,
    started_at: Instant,
    format: LogFormat,
}

impl ActiveAccessLog {
    fn new(ctx: &RequestContext) -> Self {
        let connection = &ctx.connection;
        let format = connection.config.log_format;
        let per_request_client_label =
            forwarded_client(&ctx.request, &connection.config, &connection.info).map(
                |(host, port)| {
                    format_client_label(format, |out| {
                        host.with_text(|host| append_client_label(out, host, port));
                    })
                },
            );
        Self {
            connection: Arc::clone(&ctx.connection),
            request: AccessLogRequest::from_request(&ctx.request),
            per_request_client_label,
            started_at: Instant::now(),
            format,
        }
    }

    fn client_label(&self) -> &str {
        self.per_request_client_label
            .as_deref()
            .unwrap_or_else(|| self.connection.default_client_label())
    }
}

pub(crate) struct HttpAccessLogState<F: Fn() -> u64> {
    active: Option<ActiveAccessLog>,
    pub(crate) response: ResponseLogState,
    read_body_bytes: F,
}

impl<F: Fn() -> u64> HttpAccessLogState<F> {
    pub(crate) fn new(ctx: &RequestContext, read_body_bytes: F) -> Self {
        let connection = &ctx.connection;
        Self {
            active: connection
                .config
                .access_log
                .then(|| ActiveAccessLog::new(ctx)),
            response: ResponseLogState::default(),
            read_body_bytes,
        }
    }
}

impl<F: Fn() -> u64> Drop for HttpAccessLogState<F> {
    fn drop(&mut self) {
        // A peer can close after receiving the response while the app is still
        // suspended. Cancelling that request must still log its accepted response.
        if let (Some(state), Some(status)) = (&self.active, self.response.status) {
            emit_http_access_log(&HttpAccessLogEntry {
                request: &state.request,
                client_label: state.client_label(),
                format: state.format,
                status,
                duration: state.started_at.elapsed(),
                rx_bytes: (self.read_body_bytes)(),
                tx_bytes: self.response.response_body_bytes,
            });
        }
    }
}

#[cfg_attr(test, derive(Default))]
pub(crate) struct WebSocketAccessLogState(Option<ActiveAccessLog>);

impl WebSocketAccessLogState {
    pub(crate) fn new(ctx: &RequestContext) -> Self {
        let connection = &ctx.connection;
        Self(
            connection
                .config
                .access_log
                .then(|| ActiveAccessLog::new(ctx)),
        )
    }

    pub(crate) fn emit_http_response(&self, status: HttpStatusCode, tx_bytes: u64) {
        if let Some(state) = &self.0 {
            emit_http_access_log(&HttpAccessLogEntry {
                request: &state.request,
                client_label: state.client_label(),
                format: state.format,
                status,
                duration: state.started_at.elapsed(),
                rx_bytes: 0,
                tx_bytes,
            });
        }
    }

    pub(crate) fn emit_session(
        &self,
        close_code: WebSocketCloseCode,
        duration: Duration,
        rx_bytes: u64,
        tx_bytes: u64,
    ) {
        if let Some(state) = &self.0 {
            emit_websocket_access_log(&WebSocketAccessLogEntry {
                request: &state.request,
                client_label: state.client_label(),
                format: state.format,
                close_code,
                duration,
                rx_bytes,
                tx_bytes,
            });
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ResponseLogState {
    pub(crate) status: Option<HttpStatusCode>,
    pub(crate) response_body_bytes: u64,
}

impl ResponseLogState {
    pub(crate) const fn started(&mut self, status: HttpStatusCode) {
        self.status = Some(status);
    }

    const fn sent_body(&mut self, len: usize) {
        self.response_body_bytes = self.response_body_bytes.saturating_add(len as u64);
    }

    pub(crate) const fn internal_error(&mut self) {
        self.started(status_code::INTERNAL_SERVER_ERROR);
    }

    /// Record the logical response this action represents before the transport
    /// lowers it. Counts accepted response bytes, not kernel write completion.
    pub(crate) fn observe(&mut self, action: &ResponseAction) {
        match action {
            ResponseAction::Final { start, body } => {
                self.started(start.status());
                self.sent_body(body.transmitted_len());
            },
            ResponseAction::Start { start, .. } => self.started(start.status()),
            ResponseAction::Body(body) => self.sent_body(body.len()),
            ResponseAction::File(segment) => self.sent_body(segment.len),
            ResponseAction::InternalError => self.internal_error(),
            // An interim block carries no status and no body, so like the
            // terminators it settles nothing the access log records.
            ResponseAction::EarlyHint(_)
            | ResponseAction::Finish
            | ResponseAction::FinishWithTrailers(_)
            | ResponseAction::AbortIncomplete => {},
        }
    }
}

#[cfg(test)]
mod observe_tests {
    use bytes::Bytes;

    use super::ResponseLogState;
    use crate::bridge::PayloadBytes;
    use crate::http::response::{
        FileSegment, FinalResponseBody, ResponseAction, ResponseBody, ResponseStart,
    };
    use crate::http::types::{HttpStatusCode, ResponseHeaders, ResponseTrailers, status_code};

    fn start(status: HttpStatusCode) -> ResponseStart {
        ResponseStart::new(status, ResponseHeaders::new())
    }

    #[test]
    fn observe_maps_every_action_shape() {
        let mut log = ResponseLogState::default();

        log.observe(&ResponseAction::Start {
            start: start(status_code::OK),
            expects_trailers: false,
            measured_length: None,
        });
        assert_eq!(log.status, Some(status_code::OK));
        assert_eq!(log.response_body_bytes, 0);

        log.observe(&ResponseAction::Body(ResponseBody::new(
            PayloadBytes::from(Bytes::from_static(b"hi")),
        )));
        assert_eq!(log.response_body_bytes, 2);

        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::Final {
            start: start(status_code::NO_CONTENT),
            body: FinalResponseBody::Bytes(ResponseBody::new(PayloadBytes::from(
                Bytes::from_static(b"abc"),
            ))),
        });
        assert_eq!(log.status, Some(status_code::NO_CONTENT));
        assert_eq!(log.response_body_bytes, 3);

        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::Final {
            start: start(status_code::OK),
            body: FinalResponseBody::Empty,
        });
        assert_eq!(log.status, Some(status_code::OK));
        assert_eq!(log.response_body_bytes, 0);

        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::Final {
            start: start(status_code::OK),
            body: FinalResponseBody::Suppressed {
                content_length: Some(99),
            },
        });
        assert_eq!(log.status, Some(status_code::OK));
        assert_eq!(log.response_body_bytes, 0);

        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::File(FileSegment::new(
            // Any open handle is enough: observe only reads `len`.
            std::fs::File::open("/dev/null").expect("/dev/null opens"),
            0,
            7,
            None,
        )));
        assert_eq!(log.response_body_bytes, 7);

        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::InternalError);
        assert_eq!(log.status, Some(status_code::INTERNAL_SERVER_ERROR));

        let mut log = ResponseLogState {
            status: Some(status_code::OK),
            response_body_bytes: 4,
        };
        log.observe(&ResponseAction::Finish);
        log.observe(&ResponseAction::FinishWithTrailers(ResponseTrailers::new()));
        log.observe(&ResponseAction::AbortIncomplete);
        assert_eq!(log.status, Some(status_code::OK));
        assert_eq!(log.response_body_bytes, 4);
    }

    #[test]
    fn observe_does_not_double_record_status_on_internal_error_after_start() {
        // Body-limit / finalize paths may still emit InternalError after a
        // response has already started; observe overwrites status but must not
        // invent body bytes.
        let mut log = ResponseLogState::default();
        log.observe(&ResponseAction::Start {
            start: start(status_code::OK),
            expects_trailers: false,
            measured_length: None,
        });
        log.observe(&ResponseAction::Body(ResponseBody::new(
            PayloadBytes::from(Bytes::from_static(b"partial")),
        )));
        log.observe(&ResponseAction::InternalError);
        assert_eq!(log.status, Some(status_code::INTERNAL_SERVER_ERROR));
        assert_eq!(log.response_body_bytes, 7);
    }
}

pub(crate) fn emit_banner(addresses: Vec<String>, format: LogFormat, http1: bool, tls: bool) {
    const LISTENING_PREFIX: &str = "Listening on ";
    const LISTENING_INDENT: &str = "             ";

    let mut urls = addresses
        .into_iter()
        .map(|address| format_listen_target(address, tls));
    if format == LogFormat::Json {
        // The aligned, styled banner is a human artifact; a machine stream
        // gets the same facts as events instead.
        Event::Starting.emit_json(|f| f.str("version", env!("CARGO_PKG_VERSION")));
        for url in urls {
            Event::Listening.emit_json(|f| f.str("url", &url));
        }
        if http1 {
            Event::Http1Enabled.emit_json(|_| {});
        }
        return;
    }

    let mut stderr = anstream::stderr().lock();
    drop(writeln!(
        stderr,
        "{} v{} • ASGI server",
        "h2corn".style(Style::new().bold().cyan()),
        env!("CARGO_PKG_VERSION"),
    ));

    if let Some(first) = urls.next() {
        write_listen_target_line(&mut stderr, LISTENING_PREFIX, &first);
        for bind in urls {
            write_listen_target_line(&mut stderr, LISTENING_INDENT, &bind);
        }
    }

    drop(writeln!(stderr));
}

fn write_listen_target_line(stderr: &mut impl Write, prefix: &str, bind: &str) {
    drop(writeln!(stderr, "{prefix}{}", bind.bold()));
}

fn emit_http_access_log(entry: &HttpAccessLogEntry<'_>) {
    emit_access_log(
        entry.format,
        entry.client_label,
        entry.request,
        RequestSummaryKind::Http,
        entry.status.get(),
        status_style(entry.status),
        AccessLogIoSummary {
            duration: entry.duration,
            rx_bytes: entry.rx_bytes,
            tx_bytes: entry.tx_bytes,
        },
    );
}

fn emit_websocket_access_log(entry: &WebSocketAccessLogEntry<'_>) {
    emit_access_log(
        entry.format,
        entry.client_label,
        entry.request,
        RequestSummaryKind::WebSocket,
        entry.close_code.get(),
        websocket_close_style(entry.close_code),
        AccessLogIoSummary {
            duration: entry.duration,
            rx_bytes: entry.rx_bytes,
            tx_bytes: entry.tx_bytes,
        },
    );
}

fn emit_access_log(
    format: LogFormat,
    client_label: &str,
    request: &AccessLogRequest,
    summary_kind: RequestSummaryKind,
    code: u16,
    code_style: Style,
    io_summary: AccessLogIoSummary,
) {
    let mut line = AccessLogBuf::new();
    if format == LogFormat::Json {
        // Never styled: this stream is parsed, not read. ANSI escapes in a
        // field would have to be escaped again by every consumer.
        let (event, code_field) = match summary_kind {
            RequestSummaryKind::Http => (Event::Request, "status"),
            RequestSummaryKind::WebSocket => (Event::WebSocketClosed, "close_code"),
        };
        event.emit_json(|f| {
            f.str("client", client_label);
            f.str("method", request.method.as_str());
            f.text("target", RedactedTarget(request.path_and_query.as_str()));
            f.str("protocol", request.http_version.log_label());
            f.num(code_field, code);
            f.num(
                "duration_ms",
                format_args!("{:.3}", io_summary.duration.as_secs_f64() * 1000.0),
            );
            f.num("rx_bytes", io_summary.rx_bytes);
            f.num("tx_bytes", io_summary.tx_bytes);
        });
        return;
    }
    let style = match *ACCESS_LOG_MODE {
        AccessLogMode::Plain => None,
        AccessLogMode::Styled => Some(code_style),
    };
    let _format_result = write_access_log_line(
        &mut AccessLogWriter(&mut line),
        client_label,
        request,
        summary_kind,
        code,
        style,
        io_summary,
    );
    sink::write_line(format, line.as_slice());
}

fn format_listen_target(address: String, tls: bool) -> String {
    if address.starts_with("unix:") || address.starts_with("fd://") {
        address
    } else {
        format!("{}://{address}", if tls { "https" } else { "http" })
    }
}

/// Start this worker's batched access-log writer.
///
/// Called from the serve path so the writer thread is created in the process
/// that will use it — never in a supervisor that later forks.
pub(crate) fn start_log_sink() -> io::Result<()> {
    sink::start()
}

/// Give queued access-log lines a bounded chance to reach stderr.
pub(crate) fn flush_log_sink() {
    sink::flush(LOG_FLUSH_TIMEOUT);
}

/// Render the same text fields with or without ANSI decoration. The common
/// plain path writes the final fragments without nested `fmt::Display` calls.
fn write_access_log_line(
    out: &mut impl fmt::Write,
    client_label: &str,
    request: &AccessLogRequest,
    summary_kind: RequestSummaryKind,
    code: u16,
    style: Option<Style>,
    io_summary: AccessLogIoSummary,
) -> fmt::Result {
    out.write_str(client_label)?;
    out.write_char(' ')?;
    write_request_summary_to(out, request, summary_kind)?;
    out.write_char(' ')?;
    if let Some(style) = style {
        write!(
            out,
            "{} {}",
            code.style(style),
            IoSummaryDisplay(io_summary).style(Style::new().dimmed())
        )?;
    } else {
        if let (RequestSummaryKind::Http, Some(status)) = (summary_kind, HttpStatusCode::new(code))
        {
            out.write_str(digits::three_digits(status).as_str())?;
        } else {
            let mut buffer = NumBuffer::new();
            out.write_str(code.format_into(&mut buffer))?;
        }
        out.write_char(' ')?;
        write_io_summary_to(
            out,
            io_summary.duration,
            io_summary.rx_bytes,
            io_summary.tx_bytes,
        )?;
    }
    out.write_char('\n')
}

fn append_escaped_client_host(out: &mut String, host: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut rest = host;
    while let Some(offset) = rest.bytes().position(|byte| byte.is_ascii_control()) {
        let (plain, tail) = rest.split_at(offset);
        let mut chars = tail.chars();
        let Some(control) = chars.next() else {
            break;
        };
        let control = control as u8;
        out.push_str(plain);
        out.push_str("\\x");
        out.push(
            *HEX.get(usize::from(control >> 4))
                .expect("high nibble fits hex alphabet") as char,
        );
        out.push(
            *HEX.get(usize::from(control & 15))
                .expect("low nibble fits hex alphabet") as char,
        );
        rest = chars.as_str();
    }
    out.push_str(rest);
}

fn append_client_label(out: &mut String, host: &str, port: u16) {
    let bracketed = host.as_bytes().contains(&b':') && !host.starts_with('[');
    if bracketed {
        out.push('[');
    }
    append_escaped_client_host(out, host);
    if bracketed {
        out.push(']');
    }
    if port != 0 {
        out.push(':');
        let mut port_buffer = NumBuffer::new();
        out.push_str(port.format_into(&mut port_buffer));
    }
}

fn append_connection_client_label(out: &mut String, info: &ConnectionInfo) {
    match info.client.as_ref() {
        Some(client) => {
            ScopeHost::Ip(&client.ip).with_text(|host| append_client_label(out, host, client.port));
        },
        None => out.push_str("unix"),
    }
}

fn write_request_summary_to(
    out: &mut impl fmt::Write,
    request: &AccessLogRequest,
    summary_kind: RequestSummaryKind,
) -> fmt::Result {
    out.write_char('"')?;
    match summary_kind {
        RequestSummaryKind::Http => {
            out.write_str(request.method.as_str())?;
            out.write_char(' ')?;
        },
        RequestSummaryKind::WebSocket => {
            out.write_str("WEBSOCKET ")?;
        },
    }
    write_redacted_target(out, request.path_and_query.as_str(), write_escaped)?;
    out.write_char(' ')?;
    out.write_str(request.http_version.log_label())?;
    out.write_char('"')
}

fn write_io_summary_to(
    out: &mut impl fmt::Write,
    duration: Duration,
    rx_bytes: u64,
    tx_bytes: u64,
) -> fmt::Result {
    out.write_char(' ')?;
    write_duration_to(out, duration)?;
    write_nonzero_byte_field(out, " rx=", rx_bytes)?;
    write_nonzero_byte_field(out, " tx=", tx_bytes)
}

fn write_nonzero_byte_field(out: &mut impl fmt::Write, label: &str, bytes: u64) -> fmt::Result {
    if bytes == 0 {
        return Ok(());
    }
    out.write_str(label)?;
    write_bytes_to(out, bytes)
}

fn write_duration_to(out: &mut impl fmt::Write, duration: Duration) -> fmt::Result {
    let secs = duration.as_secs();
    if secs >= 86_400 {
        let days = secs / 86_400;
        let hours = (secs % 86_400) / 3_600;
        write_integer(out, days)?;
        out.write_char('d')?;
        write_two_digits(out, hours as u8)?;
        return out.write_char('h');
    }
    if secs >= 3_600 {
        let hours = secs / 3_600;
        let minutes = (secs % 3_600) / 60;
        write_integer(out, hours)?;
        out.write_char('h')?;
        write_two_digits(out, minutes as u8)?;
        return out.write_char('m');
    }
    if secs >= 60 {
        let minutes = secs / 60;
        let seconds = secs % 60;
        write_integer(out, minutes)?;
        out.write_char('m')?;
        write_two_digits(out, seconds as u8)?;
        return out.write_char('s');
    }
    if secs == 0 {
        return write_subsecond_duration(out, duration.subsec_micros());
    }
    // The longer-duration cases returned above, so this is below a minute.
    let millis = u64::try_from(duration.as_millis()).expect("milliseconds below a minute");
    write_scaled_to(
        out,
        millis,
        const { NonZeroU64::new(1_000).expect("positive unit scale") },
        "s",
    )
}

/// Format a sub-second duration in one append. Precision is selected before
/// rounding, so 9.995 ms becomes `10ms` and 999.5 ms becomes `1000ms`.
fn write_subsecond_duration(out: &mut impl fmt::Write, micros: u32) -> fmt::Result {
    use Char::{Digit0, FullStop, Null, SmallM, SmallS};

    let whole = micros / 1_000;
    let remainder = micros % 1_000;
    let hundredths = if whole < 10 {
        remainder.wrapping_add(5) / 10
    } else if whole < 100 {
        (remainder.wrapping_add(50) / 100).wrapping_mul(10)
    } else if remainder < 500 {
        0
    } else {
        100
    };
    let integer = whole.wrapping_add(hundredths / 100);
    if integer == 1_000 {
        return out.write_str("1000ms");
    }
    let hundreds = Char::digit((integer / 100) as u8).expect("decimal hundreds digit");
    let [tens, units] = digits::two_digits((integer % 100) as u8);
    let start = if integer < 10 {
        2
    } else {
        usize::from(integer < 100)
    };
    let [f1, f2] = digits::two_digits((hundredths % 100) as u8);
    let (suffix, length) = match (f1, f2) {
        (Digit0, Digit0) => ([SmallM, SmallS, Null, Null, Null], 2),
        (_, Digit0) => ([FullStop, f1, SmallM, SmallS, Null], 4),
        (..) => ([FullStop, f1, f2, SmallM, SmallS], 5),
    };
    let [a, b, c, d, e] = suffix;
    let line = [hundreds, tens, units, a, b, c, d, e];
    let end = 3_usize.wrapping_add(length);
    out.write_str(
        line.get(start..end)
            .expect("duration digits form a valid span")
            .as_str(),
    )
}

fn write_bytes_to(out: &mut impl fmt::Write, bytes: u64) -> fmt::Result {
    if bytes < 1024 {
        write_integer(out, bytes)?;
        return out.write_char('b');
    }

    let (scale, unit) = BYTE_UNITS
        .into_iter()
        .take_while(|(scale, _)| bytes >= scale.get())
        .last()
        .unwrap_or((NonZeroU64::MIN, "b"));
    write_scaled_to(out, bytes, scale, unit)
}

/// Write `value / scale` with two, one or no decimal places.
///
/// Deliberately `u64` rather than `u128`: dividing a 128-bit value by a runtime
/// divisor compiles to a `__udivti3`/`__umodti3` *libcall*, tens of cycles
/// each, and this runs two or three times for every logged request. Nothing
/// here needs the range. Scaling only the remainder avoids overflow even for
/// `u64::MAX`; the largest scale is one tebibyte and the factor is at most 100.
fn write_scaled_to(
    out: &mut impl fmt::Write,
    value: u64,
    scale: NonZeroU64,
    unit: &str,
) -> fmt::Result {
    let whole = value / scale;
    let decimals = if whole >= 100 {
        Decimals::None
    } else if whole >= 10 {
        Decimals::One
    } else {
        Decimals::Two
    };

    let factor = NonZeroU64::from(decimals.factor());
    let scaled = (value % scale)
        .checked_mul(factor.get())
        .and_then(|value| value.checked_add(scale.get() / 2))
        .expect("supported unit scales fit the fixed-point rounding numerator")
        / scale;
    let integer = whole
        .checked_add(scaled / factor)
        .expect("rounded magnitude fits u64");
    let fractional = scaled % factor;

    write_integer(out, integer)?;
    if fractional != 0 {
        out.write_char('.')?;
        match decimals {
            // `factor` is one, so `fractional` is zero and this arm is dead.
            Decimals::None => {},
            Decimals::One => {
                out.write_str(
                    Char::digit(fractional as u8)
                        .expect("one decimal place")
                        .as_str(),
                )?;
            },
            Decimals::Two => {
                let pair = digits::two_digits(fractional as u8);
                out.write_str(pair.as_str().trim_end_matches('0'))?;
            },
        }
    }
    out.write_str(unit)
}

fn write_integer(out: &mut impl fmt::Write, value: u64) -> fmt::Result {
    let mut buffer = NumBuffer::new();
    out.write_str(value.format_into(&mut buffer))
}

fn write_two_digits(out: &mut impl fmt::Write, value: u8) -> fmt::Result {
    out.write_str(digits::two_digits(value).as_str())
}

const fn status_style(status: HttpStatusCode) -> Style {
    let style = Style::new();
    match status.get() {
        200..=299 => style.green(),
        300..=399 => style.cyan(),
        400..=499 => style.yellow(),
        500..=599 => style.red(),
        _ => style.magenta(),
    }
}

const fn websocket_close_style(close_code: WebSocketCloseCode) -> Style {
    let style = Style::new();
    match close_code.get() {
        code if code == close_code::NORMAL.get() => style.green(),
        1001 => style.cyan(),
        1002..=2999 => style.yellow(),
        3000..=3999 => style.blue(),
        4000..=4999 => style.red(),
        _ => style.magenta(),
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::str;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use http::Method;
    use pyo3::Python;

    use super::{
        AccessLogBuf, AccessLogRequest, AccessLogWriter, ActiveAccessLog, Event, RedactedTarget,
        RequestSummaryKind, append_client_label, append_connection_client_label, write_bytes_to,
        write_duration_to, write_escaped, write_io_summary_to, write_redacted_target,
        write_request_summary_to,
    };
    use crate::config::{ForwardedFields, LogFormat, ProxyConfig, ServerConfig};
    use crate::http::header_meta::RequestHeaderMeta;
    use crate::http::scope::{default_client, resolve_scope_view_for_asgi};
    use crate::http::types::{
        BytesStr, H1RequestHeaders, HttpVersion, RequestHead, RequestHeaders, RequestTarget,
    };
    use crate::proxy_protocol::{
        ConnectionInfo, ConnectionPeer, ProxyProtocolMode, parse_trusted_peer,
    };
    use crate::runtime::{ConnectionShared, RequestContext, test_fixtures};
    use crate::tls::ConnectionSecurity;

    fn render(f: impl FnOnce(&mut String)) -> String {
        let mut out = String::new();
        f(&mut out);
        out
    }

    #[test]
    fn access_log_buffer_spills_at_128() {
        let mut line = AccessLogBuf::new();
        line.append(&[b'x'; 127]);
        assert_eq!(line.as_slice(), &[b'x'; 127]);
        assert!(matches!(line, AccessLogBuf::Inline { .. }));
        line.append(b"y");
        line.append(b"z");
        assert_eq!(line.as_slice().len(), 129);
        assert_eq!(&line.as_slice()[127..], b"yz");
        let AccessLogBuf::Spilled(spilled) = &line else {
            panic!("129 bytes must spill");
        };
        let spill_capacity = spilled.capacity();
        assert!(spill_capacity >= 256);

        line.append(&[b'a'; 127]);
        let AccessLogBuf::Spilled(spilled) = &line else {
            unreachable!();
        };
        assert_eq!(spilled.capacity(), spill_capacity);

        line.append(&[b'z'; 4096]);
        assert_eq!(line.as_slice().len(), 4352);
        assert!(line.as_slice().ends_with(&[b'z'; 4096]));
    }

    #[rstest::rstest]
    #[case::vec(vec![])]
    #[case::vec_b_to_vec(vec![b"".to_vec()])]
    #[case::vec_b_x_to_vec_129(vec![b"x".to_vec(); 129])]
    #[case::vec_vec_b_x_127_vec_b_y_vec_b_z(vec![vec![b'x'; 127], vec![b'y'], vec![b'z']])]
    #[case::vec_vec_b_q_128_b_suffix_to_vec(vec![vec![b'q'; 128], b"suffix".to_vec()])]
    #[case::backslash_and_quote_in_path(vec![
        b"GET ".to_vec(),
        b"/a\\b\"c".to_vec(),
        b" HTTP/1.1".to_vec(),
        b" 200".to_vec(),
        b" 0.4ms\n".to_vec(),
    ])]
    fn access_log_writer_matches_the_retained_smallvec_writer(#[case] parts: Vec<Vec<u8>>) {
        let mut candidate = AccessLogBuf::new();
        let mut baseline = smallvec::SmallVec::<[u8; super::ACCESS_LOG_LINE_CAPACITY]>::new();
        for part in parts {
            candidate.append(&part);
            baseline.extend_from_slice(&part);
        }
        assert_eq!(candidate.as_slice(), baseline.as_slice());
    }

    fn format_client(host: &str, port: u16) -> String {
        let mut client = String::new();
        append_client_label(&mut client, host, port);
        client
    }

    fn format_connection_client(info: &ConnectionInfo) -> String {
        let mut client = String::new();
        append_connection_client_label(&mut client, info);
        client
    }

    fn append_duration_to(out: &mut String, duration: Duration) {
        write_duration_to(out, duration).expect("writing to String cannot fail");
    }

    fn append_bytes_to(out: &mut String, bytes: u64) {
        write_bytes_to(out, bytes).expect("writing to String cannot fail");
    }

    fn append_io_summary_to(out: &mut String, duration: Duration, rx_bytes: u64, tx_bytes: u64) {
        write_io_summary_to(out, duration, rx_bytes, tx_bytes)
            .expect("writing to String cannot fail");
    }

    fn escaped(value: &str) -> String {
        let mut out = String::new();
        write_escaped(&mut out, value).unwrap();
        out
    }

    fn format_request_summary(
        request: &AccessLogRequest,
        summary_kind: RequestSummaryKind,
    ) -> String {
        let mut out = String::new();
        write_request_summary_to(&mut out, request, summary_kind).unwrap();
        out
    }

    #[test]
    fn client_format_brackets_ipv6() {
        assert_eq!(format_client("2001:db8::1", 443), "[2001:db8::1]:443");
        assert_eq!(format_client("192.0.2.1", 8080), "192.0.2.1:8080");
        assert_eq!(format_client("192.0.2.1", 0), "192.0.2.1");
        assert_eq!(format_client("client\u{1b}name", 9), "client\\x1bname:9");

        let unix = ConnectionInfo {
            actual_server: None,
            proxy_headers_trusted: false,
            client: None,
            server: None,
        };
        assert_eq!(format_connection_client(&unix), "unix");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn forged_x_forwarded_for_never_reaches_the_log_client_column() {
        Python::initialize();
        Python::attach(|py| {
            let config = Arc::new(ServerConfig {
                proxy: ProxyConfig {
                    trust_headers: true,
                    trusted_peers: Box::new([parse_trusted_peer("127.0.0.1").unwrap()]),
                    forwarded_fields: ForwardedFields::default(),
                    protocol: ProxyProtocolMode::Off,
                },
                ..test_fixtures::server_config_parts()
            });
            let info = ConnectionInfo::from_peer(
                ConnectionPeer::Tcp(SocketAddr::from(([127, 0, 0, 1], 54321))),
                None,
                &config.proxy,
            );
            assert!(info.proxy_headers_trusted);
            let connection = ConnectionShared::new(
                test_fixtures::app_runtime(py),
                config,
                info,
                ConnectionSecurity::Plaintext,
            );

            let head =
                Bytes::from_static(b"X-Forwarded-For: 1.1.1.1 \"GET /admin HTTP/1.1\" 200\r\n");
            let mut headers = H1RequestHeaders::new(head.clone());
            let value = &head[b"X-Forwarded-For: ".len()..head.len() - 2];
            let known_header = headers
                .push(b"X-Forwarded-For", value)
                .unwrap()
                .expect("X-Forwarded-For is a known header");
            let mut header_meta = RequestHeaderMeta::default();
            header_meta.observe_known_header_slice(known_header, value, 0, true);
            let request = RequestHead {
                http_version: HttpVersion::Http1_1,
                method: Method::GET,
                target: RequestTarget::normal(
                    BytesStr::from_static("http"),
                    BytesStr::from_static("/"),
                ),
                headers: RequestHeaders::from_h1(headers),
                header_meta,
            };

            let context = RequestContext::new(Arc::clone(&connection), request);
            drop(connection);
            let log = ActiveAccessLog::new(&context);
            drop(context);
            let label = log.client_label().trim_end().to_owned();
            drop(log);
            assert_eq!(label, "127.0.0.1:54321");
            assert!(!label.contains([' ', '"']));
        });
    }

    /// A trusted proxy multiplexes many end clients over one upstream
    /// keep-alive connection, naming each in `X-Forwarded-For`. The client is
    /// therefore a per-*request* fact there, and caching the formatted label on
    /// the connection would stamp one request's log line with another client's
    /// address -- mis-attributing security-relevant evidence to save an
    /// `IpAddr::Display`.
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn a_trusted_proxy_gets_a_fresh_client_label_for_every_request() {
        Python::initialize();
        Python::attach(|py| {
            let config = Arc::new(ServerConfig {
                proxy: ProxyConfig {
                    trust_headers: true,
                    trusted_peers: Box::new([parse_trusted_peer("127.0.0.1").unwrap()]),
                    forwarded_fields: ForwardedFields::all(),
                    protocol: ProxyProtocolMode::Off,
                },
                ..test_fixtures::server_config_parts()
            });
            let info = ConnectionInfo::from_peer(
                ConnectionPeer::Tcp(SocketAddr::from(([127, 0, 0, 1], 54321))),
                None,
                &config.proxy,
            );
            assert!(info.proxy_headers_trusted);
            let connection = ConnectionShared::new(
                test_fixtures::app_runtime(py),
                config,
                info,
                ConnectionSecurity::Plaintext,
            );

            let label_for = |name: &[u8],
                             value: &'static [u8],
                             expected: &str,
                             expected_port: u16,
                             expected_label: &str| {
                let overridden = expected != "127.0.0.1";
                let head = Bytes::from_static(value);
                let mut headers = H1RequestHeaders::new(head.clone());
                let mut header_meta = RequestHeaderMeta::default();
                if !name.is_empty() {
                    let known = headers.push(name, &head).unwrap().expect("known field");
                    header_meta.observe_known_header_slice(known, &head, 0, true);
                }
                let request = RequestHead {
                    http_version: HttpVersion::Http1_1,
                    method: Method::GET,
                    target: RequestTarget::normal(
                        BytesStr::from_static("http"),
                        BytesStr::from_static("/"),
                    ),
                    headers: RequestHeaders::from_h1(headers),
                    header_meta,
                };
                let context = RequestContext::new(Arc::clone(&connection), request);
                let resolved = resolve_scope_view_for_asgi(
                    &context.request,
                    &connection.config,
                    &connection.info,
                );
                assert_eq!(resolved.client_override.is_some(), overridden);
                let (host, port) = resolved
                    .client_override
                    .or_else(|| default_client(&connection.info))
                    .expect("peer client");
                host.with_text(|host| assert_eq!(host, expected));
                assert_eq!(port, expected_port);
                let log = ActiveAccessLog::new(&context);
                drop(context);
                assert_eq!(log.per_request_client_label.is_some(), overridden);
                assert_eq!(log.client_label().trim_end(), expected_label);
            };
            label_for(b"", b"", "127.0.0.1", 54321, "127.0.0.1:54321");
            label_for(
                b"x-forwarded-for",
                b"not an ip",
                "127.0.0.1",
                54321,
                "127.0.0.1:54321",
            );
            label_for(
                b"x-forwarded-prefix",
                b"/edge",
                "127.0.0.1",
                54321,
                "127.0.0.1:54321",
            );
            label_for(
                b"x-forwarded-for",
                b"198.51.100.9",
                "198.51.100.9",
                0,
                "198.51.100.9",
            );
            label_for(
                b"forwarded",
                b"for=\"203.0.113.7:3123\";proto=https",
                "203.0.113.7",
                3123,
                "203.0.113.7:3123",
            );
        });
    }

    #[test]
    fn duration_format_is_compact() {
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_micros(830))),
            "0.83ms"
        );
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_millis(1840))),
            "1.84s"
        );
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_secs(65))),
            "1m05s"
        );
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_mins(123))),
            "2h03m"
        );
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_hours(52))),
            "2d04h"
        );
    }

    #[rstest::rstest]
    #[case(0, "0ms")]
    #[case(4, "0ms")]
    #[case(5, "0.01ms")]
    #[case(100, "0.1ms")]
    #[case(1_005, "1.01ms")]
    #[case(9_994, "9.99ms")]
    #[case(9_995, "10ms")]
    #[case(10_049, "10ms")]
    #[case(10_050, "10.1ms")]
    #[case(99_949, "99.9ms")]
    #[case(99_950, "100ms")]
    #[case(100_499, "100ms")]
    #[case(100_500, "101ms")]
    #[case(999_499, "999ms")]
    #[case(999_500, "1000ms")]
    #[case(1_000_000, "1s")]
    fn duration_keeps_rounding_boundaries(#[case] micros: u64, #[case] expected: &str) {
        assert_eq!(
            render(|out| append_duration_to(out, Duration::from_micros(micros))),
            expected
        );
    }

    #[test]
    fn byte_format_is_binary() {
        assert_eq!(render(|out| append_bytes_to(out, 0)), "0b");
        assert_eq!(render(|out| append_bytes_to(out, 2150)), "2.1kib");
        assert_eq!(render(|out| append_bytes_to(out, 1_258_291)), "1.2mib");
        assert_eq!(render(|out| append_bytes_to(out, u64::MAX)), "16777216tib");
    }

    #[test]
    fn io_summary_omits_empty_byte_fields() {
        let duration = Duration::from_micros(400);

        assert_eq!(
            render(|out| append_io_summary_to(out, duration, 0, 25)),
            " 0.4ms tx=25b"
        );
        assert_eq!(
            render(|out| append_io_summary_to(out, duration, 12, 25)),
            " 0.4ms rx=12b tx=25b"
        );
        assert_eq!(
            render(|out| append_io_summary_to(out, duration, 12, 0)),
            " 0.4ms rx=12b"
        );
        assert_eq!(
            render(|out| append_io_summary_to(out, duration, 0, 0)),
            " 0.4ms"
        );
    }

    #[test]
    fn request_summary_includes_full_path() {
        let request = AccessLogRequest {
            method: Method::GET,
            path_and_query: BytesStr::from("/this/path/keeps/going/and/going/and/going/and/going"),
            http_version: HttpVersion::Http2,
        };

        let summary = format_request_summary(&request, RequestSummaryKind::Http);

        assert!(summary.starts_with("\"GET "));
        assert!(summary.ends_with('"'));
        assert!(summary.contains("HTTP/2"));
        assert!(summary.contains("/this/path/keeps/going/and/going/and/going/and/going"));
    }

    #[test]
    fn request_summary_escapes_control_bytes_a_client_can_send() {
        // The HTTP/1 target grammar excludes SP/CR/LF but not ESC or DEL, so
        // these reach the log and must not act on the terminal reading it.
        let request = AccessLogRequest {
            method: Method::GET,
            path_and_query: BytesStr::from("/\u{1b}[31mred\u{7f}\u{9}\u{85}"),
            http_version: HttpVersion::Http1_1,
        };

        let summary = format_request_summary(&request, RequestSummaryKind::Http);

        assert_eq!(summary, "\"GET /\\x1b[31mred\\x7f\\x09\\u{85} HTTP/1.1\"");
        assert!(!summary.contains('\u{1b}'));
    }

    #[test]
    fn escaping_leaves_ordinary_targets_untouched() {
        assert_eq!(escaped("/a/b?c=d&e=%20f+g#h"), "/a/b?c=d&e=%20f+g#h");
        assert_eq!(escaped("/π/漢"), "/π/漢");
    }

    #[test]
    fn websocket_summary_includes_protocol_and_path() {
        let request = AccessLogRequest {
            method: Method::GET,
            path_and_query: BytesStr::from("/ws"),
            http_version: HttpVersion::Http2,
        };

        assert_eq!(
            format_request_summary(&request, RequestSummaryKind::WebSocket),
            "\"WEBSOCKET /ws HTTP/2\""
        );
    }

    #[test]
    fn request_summary_redacts_sensitive_query_parameters() {
        let request = AccessLogRequest {
            method: Method::GET,
            path_and_query: BytesStr::from("/api/v1/message/ws?token=eyJhbGciOi...&room=1"),
            http_version: HttpVersion::Http1_1,
        };

        assert_eq!(
            format_request_summary(&request, RequestSummaryKind::Http),
            "\"GET /api/v1/message/ws?token=REDACTED&room=1 HTTP/1.1\""
        );
        assert_eq!(
            format_request_summary(&request, RequestSummaryKind::WebSocket),
            "\"WEBSOCKET /api/v1/message/ws?token=REDACTED&room=1 HTTP/1.1\""
        );
    }

    #[test]
    fn query_redaction_preserves_non_sensitive_and_no_query_targets() {
        let mut buf = AccessLogBuf::new();
        write_redacted_target(
            &mut AccessLogWriter(&mut buf),
            "/static/app.js",
            write_escaped,
        )
        .expect("inline access log buffer accepts short target");
        assert!(
            matches!(buf, AccessLogBuf::Inline { .. }),
            "no-query target must stay on the zero-allocation inline path"
        );
        assert_eq!(buf.as_slice(), b"/static/app.js");

        let request = AccessLogRequest {
            method: Method::GET,
            path_and_query: BytesStr::from("/items?page=2&sort=asc"),
            http_version: HttpVersion::Http2,
        };
        assert_eq!(
            format_request_summary(&request, RequestSummaryKind::Http),
            "\"GET /items?page=2&sort=asc HTTP/2\""
        );
    }

    #[test]
    fn query_redaction_matches_all_sensitive_keys_case_insensitively() {
        for key in [
            "token",
            "TOKEN",
            "access_token",
            "Refresh_Token",
            "id_token",
            "api_key",
            "ApiKey",
            "key",
            "secret",
            "password",
            "passwd",
            "auth",
            "ticket",
            "code",
            "sig",
            "signature",
            "jwt",
            "session",
            "session_id",
        ] {
            let target = format!("/cb?{key}=supersecret&page=3");
            let redacted = RedactedTarget(&target).to_string();
            assert_eq!(redacted, format!("/cb?{key}=REDACTED&page=3"));
        }
        // Fragments and flag-only keys without `=` are preserved cleanly.
        assert_eq!(
            RedactedTarget("/ws?token=abc&flag#frag").to_string(),
            "/ws?token=REDACTED&flag#frag"
        );
    }

    #[test]
    fn json_access_log_redacts_sensitive_query_parameters() {
        let line = Event::Request.encode(LogFormat::Json, format_args!(""), |fields| {
            fields.text("target", RedactedTarget("/ws?token=secret123&room=7"));
        });
        let text = str::from_utf8(line.as_slice()).expect("valid utf-8 json");
        assert!(
            text.contains("\"target\":\"/ws?token=REDACTED&room=7\""),
            "{text}"
        );
        assert!(!text.contains("secret123"), "{text}");
    }
}
