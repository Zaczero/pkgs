use std::mem::discriminant;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::LazyLock;
use std::time::Duration;

use bytes::{Buf as _, BytesMut};
use http::Method;
use tokio::io::{AsyncWriteExt as _, BufWriter, duplex, sink};
use tokio::spawn;
use tokio::sync::mpsc;

use super::{
    ChunkDeliveryBatch, HeadLineCursor, MAX_CHUNK_SIZE_LINE_BYTES, MAX_TRAILER_SECTION_BYTES,
    RequestReader, drain_chunked_trailers, parse_chunk_size, parse_http2_settings, read_body,
    read_chunk_size_line, read_chunked_body, read_request, read_request_head,
};
use crate::config::{
    BindTarget, ForwardedFields, Http1Config, Http2Config, LogFormat, ProxyConfig,
    ResponseHeaderConfig, ServerConfig, WebSocketConfig,
};
use crate::error::{ErrorKind, H2CornError, Http1Error};
use crate::h1::{
    ConnectionPersistence, RequestBodyKind, RequestRoute, StreamedBodyKind, UpgradeRequest,
};
use crate::h2::frame;
use crate::http::body::RequestBodyState;
use crate::http::policy::RequestPolicies;
use crate::http::types::RequestAuthority;
use crate::proxy_protocol::ProxyProtocolMode;
use crate::runtime::StreamInput;

fn test_server_config() -> &'static ServerConfig {
    static CONFIG: LazyLock<ServerConfig> = LazyLock::new(|| make_server_config(None));
    &CONFIG
}

fn make_server_config(limit_request_fields: Option<NonZeroUsize>) -> ServerConfig {
    ServerConfig {
        binds: Box::new([BindTarget::Tcp {
            host: Box::from("127.0.0.1"),
            port: 8000,
        }]),
        backlog: 1024,
        access_log: false,
        log_format: LogFormat::Text,
        root_path: Box::from(""),
        stripped_prefix_len: 0,
        root_path_scope: pyo3::sync::PyOnceLock::new(),
        limit_request_fields,
        http1: Http1Config {
            enabled: true,
            ..Default::default()
        },
        http2: Http2Config {
            max_concurrent_streams: NonZeroU32::new(8).expect("non-zero"),
            max_inbound_frame_size: NonZeroU32::new(frame::DEFAULT_MAX_FRAME_SIZE as u32)
                .expect("default HTTP/2 frame size is non-zero"),
            fixed_stream_window: NonZeroU32::new(1 << 20),
            initial_connection_window_size: NonZeroU32::new(2 << 20).expect("non-zero"),
            ..Default::default()
        },
        request_policies: RequestPolicies::default(),
        timeout_graceful_shutdown: Duration::from_secs(30),
        timeout_keep_alive: None,
        timeout_request_header: None,
        limit_concurrency: None,
        limit_connections: None,
        max_requests: None,
        runtime_threads: 2,
        loop_threads: 1,
        websocket: WebSocketConfig::default(),
        proxy: ProxyConfig {
            trust_headers: false,
            trusted_peers: Box::new([]),
            forwarded_fields: ForwardedFields::default(),
            protocol: ProxyProtocolMode::Off,
        },
        tls: None,
        timeout_handshake: Some(Duration::from_secs(5)),
        response_headers: ResponseHeaderConfig::default(),
    }
}

async fn read_test_request(request: &[u8]) -> Result<Option<super::ParsedRequest>, H2CornError> {
    let (mut client, server) = duplex(512);
    let mut writer = BufWriter::new(Vec::new());
    let request = request.to_vec();
    let write_task = spawn(async move {
        client
            .write_all(&request)
            .await
            .expect("request write succeeds");
        client.shutdown().await.expect("request shutdown succeeds");
    });

    let parsed = read_request(
        &mut RequestReader::new(server, BytesMut::new()),
        &mut writer,
        test_server_config(),
        "http",
        None,
        true,
    )
    .await;
    write_task.await.expect("writer task finishes");
    if matches!(parsed, Ok(None)) {
        assert!(writer.buffer().is_empty(), "the response has been flushed");
        assert!(
            writer.get_ref().starts_with(b"HTTP/1.1 400 "),
            "{:?}",
            writer.get_ref()
        );
    }
    parsed
}

async fn parse_test_request(request: &[u8]) -> super::ParsedRequest {
    read_test_request(request)
        .await
        .expect("request parse succeeds")
        .expect("request is present")
}

#[tokio::test]
async fn untrusted_proxy_header_reaches_the_asgi_header_list_without_metadata() {
    let parsed = parse_test_request(
        b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Forwarded-For: 198.51.100.9\r\n\r\n",
    )
    .await;

    assert!(
        parsed
            .request
            .headers
            .iter()
            .any(|header| header.value() == b"198.51.100.9")
    );
    assert!(parsed.request.header_meta.proxy_headers().is_none());
}

const fn unlimited_fields() -> super::FieldLimits {
    super::FieldLimits {
        max_fields: None,
        max_field_size: None,
    }
}

#[test]
fn parse_http2_settings_rejects_zero_max_frame_size() {
    let err = parse_http2_settings(b"AAUAAAAA").unwrap_err();
    assert_eq!(err.to_string(), "invalid SETTINGS_MAX_FRAME_SIZE value");
}

#[rstest::rstest]
#[case::url_safe_hyphen(b"AAH-7wAA".as_slice(), 0xFEEF_0000)]
#[case::url_safe_underscore(b"AAH_____".as_slice(), u32::MAX)]
#[case::outer_whitespace(b" \tAAH-7wAA\t ".as_slice(), 0xFEEF_0000)]
fn parse_http2_settings_accepts_unpadded_url_safe_values(
    #[case] encoded: &[u8],
    #[case] header_table_size: u32,
) {
    let settings = parse_http2_settings(encoded).expect("valid base64url settings decode");
    assert_eq!(settings.header_table_size, Some(header_table_size));
}

#[rstest::rstest]
#[case::one_sextet(b"A".as_slice())]
#[case::padding(b"AA==".as_slice())]
#[case::standard_alphabet(b"a+b/".as_slice())]
#[case::internal_whitespace(b"AA A".as_slice())]
fn parse_http2_settings_rejects_invalid_base64url_values(#[case] encoded: &[u8]) {
    let err = parse_http2_settings(encoded).unwrap_err();
    assert_eq!(err.to_string(), "invalid HTTP2-Settings base64url payload");
}

#[test]
fn parse_http2_settings_preserves_noncanonical_trailing_bit_acceptance() {
    let err = parse_http2_settings(b"AB").unwrap_err();
    assert_eq!(err.to_string(), "invalid HTTP2-Settings payload length");
}

#[tokio::test]
async fn request_head_with_an_empty_field_section_is_accepted() {
    let (mut client, server) = duplex(64);
    client
        .write_all(b"GET / HTTP/1.1\r\n\r\n")
        .await
        .expect("request write succeeds");
    client.shutdown().await.expect("request shutdown succeeds");
    let head = read_request_head(
        &mut RequestReader::new(server, BytesMut::new()),
        None,
        true,
        None,
    )
    .await
    .expect("request head reads")
    .expect("request head is present");

    let mut lines = HeadLineCursor::new(&head);
    assert_eq!(
        lines.next_line().expect("valid line"),
        Some(b"GET / HTTP/1.1".as_slice())
    );
    assert!(lines.next_line().expect("valid line ending").is_none());
}

#[tokio::test]
async fn read_request_accepts_a_head_split_mid_crlf() {
    let (mut client, server) = duplex(1);
    let write_task = spawn(async move {
        for chunk in [
            b"GET / HTTP/1.1\r".as_slice(),
            b"\nHost: example.com\r".as_slice(),
            b"\n\r".as_slice(),
            b"\n".as_slice(),
        ] {
            client
                .write_all(chunk)
                .await
                .expect("request write succeeds");
        }
        client.shutdown().await.expect("request shutdown succeeds");
    });

    let mut writer = BufWriter::new(sink());
    let parsed = read_request(
        &mut RequestReader::new(server, BytesMut::new()),
        &mut writer,
        test_server_config(),
        "http",
        None,
        true,
    )
    .await;
    write_task.await.expect("writer task finishes");

    assert!(parsed.expect("request parse succeeds").is_some());
}

#[tokio::test]
async fn request_head_timeouts_distinguish_idle_keep_alive_from_partial_headers() {
    let (_client, server) = duplex(64);
    let mut writer = BufWriter::new(sink());
    let Err(idle) = read_request(
        &mut RequestReader::new(server, BytesMut::new()),
        &mut writer,
        test_server_config(),
        "http",
        Some(Duration::ZERO),
        false,
    )
    .await
    else {
        panic!("an idle keep-alive connection times out");
    };
    assert_eq!(
        idle.to_string(),
        "keep-alive connection did not receive the next request within timeout_keep_alive"
    );

    let (_client, server) = duplex(64);
    let mut writer = BufWriter::new(sink());
    let Err(partial) = read_request(
        &mut RequestReader::new(server, BytesMut::from(&b"GET"[..])),
        &mut writer,
        test_server_config(),
        "http",
        Some(Duration::ZERO),
        false,
    )
    .await
    else {
        panic!("a partial request head times out");
    };
    assert_eq!(
        partial.to_string(),
        "HTTP/1.1 request head did not arrive within timeout_request_header"
    );
}

#[tokio::test]
async fn read_request_accepts_extension_method() {
    let parsed = parse_test_request(b"PROPFIND /items HTTP/1.1\r\nHost: example.com\r\n\r\n").await;

    assert_eq!(
        parsed.request.method,
        Method::from_bytes(b"PROPFIND").expect("extension method is valid")
    );
}

#[tokio::test]
async fn read_request_accepts_options_asterisk() {
    // RFC 9112 §3.2: authority-form belongs to CONNECT, asterisk-form to
    // OPTIONS, and the other two to neither.

    assert!(
        parse_test_request(b"OPTIONS * HTTP/1.1\r\nHost: example.com\r\n\r\n")
            .await
            .request
            .target
            .path_and_query()
            .is_some_and(|target| target.as_str() == "*")
    );
}

#[rstest::rstest]
#[case::connect_tunnel_http_1_1_r_nhost_example_com_r_n_r_n(b"CONNECT /tunnel HTTP/1.1\r\nHost: example.com\r\n\r\n".as_slice())]
#[case::connect_http_1_1_r_nhost_example_com_r_n_r_n(
    b"CONNECT * HTTP/1.1\r\nHost: example.com\r\n\r\n"
)]
#[case::connect_http_example_com_p_http_1_1_r_nhost_example_com_r_n_r_n(
    b"CONNECT http://example.com/p HTTP/1.1\r\nHost: example.com\r\n\r\n"
)]
#[case::get_http_1_1_r_nhost_example_com_r_n_r_n(b"GET * HTTP/1.1\r\nHost: example.com\r\n\r\n")]
#[case::get_example_com_443_http_1_1_r_nhost_example_com_r_n_r_n(
    b"GET example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n"
)]
#[case::get_p_q_http_1_1_r_nhost_example_com_r_n_r_n(
    b"GET p/q HTTP/1.1\r\nHost: example.com\r\n\r\n"
)]
#[tokio::test]
async fn read_request_rejects_target_forms_for_incompatible_methods(#[case] request: &[u8]) {
    assert!(
        read_test_request(request)
            .await
            .expect("a malformed target is answered, not fatal")
            .is_none(),
        "expected rejection of {:?}",
        str::from_utf8(request).expect("test input is UTF-8")
    );
}

#[tokio::test]
async fn read_request_parses_connect_as_a_tunnel_to_its_authority() {
    // Without an authority form the target parsed as an ordinary `/`, and
    // the tunnel request reached the application instead of a 501.
    let parsed =
        parse_test_request(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            .await;

    assert_eq!(parsed.request.method, Method::CONNECT);
    assert!(parsed.request.is_connect());
    assert_eq!(
        parsed
            .request
            .target
            .authority()
            .map(RequestAuthority::as_str),
        Some("example.com:443")
    );
}

#[tokio::test]
async fn connect_keeps_raw_decimal_port_without_narrowing() {
    let parsed =
        parse_test_request(b"CONNECT [::1]:99999 HTTP/1.1\r\nHost: [::1]:99999\r\n\r\n").await;
    assert_eq!(
        parsed
            .request
            .target
            .authority()
            .map(RequestAuthority::as_str),
        Some("[::1]:99999")
    );
}

#[tokio::test]
async fn read_request_keeps_content_length_body_shape() {
    let parsed = parse_test_request(
        b"POST /upload HTTP/1.1\r\nHost: example.com\r\nContent-Length: 7\r\n\r\npayload",
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Http(RequestBodyKind::ContentLength(value)) if value.get() == 7
    ));
    assert_eq!(parsed.persistence, ConnectionPersistence::KeepAlive);
}

#[tokio::test]
async fn read_request_keeps_chunked_body_shape() {
    let parsed = parse_test_request(
        b"POST /upload HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n",
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Http(RequestBodyKind::Chunked)
    ));
    assert_eq!(parsed.persistence, ConnectionPersistence::KeepAlive);
}

#[tokio::test]
async fn read_request_keeps_connection_close_disposition() {
    let parsed =
        parse_test_request(b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
            .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Http(RequestBodyKind::None)
    ));
    assert_eq!(parsed.persistence, ConnectionPersistence::Close);
}

#[tokio::test]
async fn read_request_classifies_valid_websocket_upgrade() {
    let parsed = parse_test_request(
        concat!(
            "GET /ws HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade\r\n",
            "Upgrade: websocket\r\n",
            "Sec-WebSocket-Version: 13\r\n",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Upgrade(UpgradeRequest::WebSocket { .. })
    ));
}

#[tokio::test]
async fn read_request_classifies_unsupported_websocket_version() {
    let parsed = parse_test_request(
        concat!(
            "GET /ws HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade\r\n",
            "Upgrade: websocket\r\n",
            "Sec-WebSocket-Version: 12\r\n",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Upgrade(UpgradeRequest::WebSocketUnsupportedVersion)
    ));
}

#[tokio::test]
async fn read_request_classifies_bad_websocket_handshake() {
    let parsed = parse_test_request(
        concat!(
            "POST /ws HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade\r\n",
            "Upgrade: websocket\r\n",
            "Sec-WebSocket-Version: 13\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Upgrade(UpgradeRequest::WebSocketBadRequest)
    ));
}

#[rstest::rstest]
#[case::portless_connect(b"CONNECT example.com HTTP/1.1\r\nHost: example.com\r\n\r\n".as_slice())]
#[case::space_before_colon(b"GET / HTTP/1.1\r\nHost : example.com\r\n\r\n")]
#[case::control_after_whitespace(
    b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Demo: \x0cvalue\r\n\r\n"
)]
#[case::extra_cr(b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Demo: value\r\r\n\r\n")]
#[tokio::test]
async fn read_request_answers_malformed_heads_with_400(#[case] request: &[u8]) {
    let parsed = read_test_request(request)
        .await
        .expect("a malformed head gets a response");
    assert!(parsed.is_none());
}

#[rstest::rstest]
#[case::exact_count("X-Demo: 1\r\nX-Demo: 2\r\n", None)]
#[case::malformed_after_limit("X-Demo: 1\r\nX-Demo: 2\r\nNo colon\r\n", Some(b"HTTP/1.1 431 ".as_slice()))]
#[case::malformed_before_limit("No colon\r\nX-Demo: 1\r\nX-Demo: 2\r\n", Some(b"HTTP/1.1 400 ".as_slice()))]
#[case::unsupported_before_limit("Transfer-Encoding: gzip, chunked\r\nX-Demo: 1\r\nX-Demo: 2\r\n", Some(b"HTTP/1.1 501 ".as_slice()))]
#[tokio::test]
async fn request_header_count_limit_preserves_rejection_order(
    #[case] fields: &str,
    #[case] rejection_prefix: Option<&[u8]>,
) {
    let config = make_server_config(NonZeroUsize::new(3));
    let request = format!("GET / HTTP/1.1\r\nHost: example.com\r\n{fields}\r\n");
    let mut input = RequestReader::new(request.as_bytes(), BytesMut::new());
    let mut writer = BufWriter::new(Vec::new());
    let parsed = read_request(&mut input, &mut writer, &config, "http", None, true)
        .await
        .expect("request accepted or rejected with a response");

    assert!(writer.buffer().is_empty(), "any response has been flushed");
    if let Some(prefix) = rejection_prefix {
        assert!(parsed.is_none());
        assert!(
            writer.get_ref().starts_with(prefix),
            "{:?}",
            writer.get_ref()
        );
    } else {
        let parsed = parsed.expect("the exact field count is accepted");
        assert_eq!(parsed.request.headers.len(), 3);
        assert!(writer.get_ref().is_empty());
    }
}

#[rstest::rstest]
#[case::no_request_line(b"\r\n\r\n".as_slice(), Http1Error::EmptyRequestHead)]
#[case::missing_fields(b"BAD\r\nHost: example.com\r\n\r\n".as_slice(), Http1Error::InvalidRequestLine)]
#[case::invalid_method(b"G@T / HTTP/1.1\r\nHost: example.com\r\n\r\n".as_slice(), Http1Error::InvalidRequestMethod)]
#[tokio::test]
async fn unreadable_request_line_closes_without_writing_a_status(
    #[case] request: &[u8],
    #[case] expected: Http1Error,
) {
    let mut input = RequestReader::new(request, BytesMut::new());
    let mut writer = BufWriter::new(Vec::new());
    let Err(error) = read_request(
        &mut input,
        &mut writer,
        test_server_config(),
        "http",
        None,
        true,
    )
    .await
    else {
        panic!("expected the request line error");
    };
    let ErrorKind::Http1(actual) = error.kind() else {
        panic!("expected an HTTP/1 error, got {error}");
    };
    assert_eq!(discriminant(actual), discriminant(&expected));
    assert!(writer.buffer().is_empty() && writer.get_ref().is_empty());
}

#[tokio::test]
async fn failed_rejection_write_propagates_the_io_error() {
    let mut input = RequestReader::new(b"GET / HTTP/1.1\r\n\r\n".as_slice(), BytesMut::new());
    let (transport, peer) = duplex(128);
    drop(peer);
    let mut writer = BufWriter::new(transport);
    let Err(error) = read_request(
        &mut input,
        &mut writer,
        test_server_config(),
        "http",
        None,
        true,
    )
    .await
    else {
        panic!("a missing host requires a 400 response");
    };
    assert!(matches!(error.kind(), ErrorKind::Io(_)));
}

#[tokio::test]
async fn read_request_rejects_duplicate_host_even_when_identical() {
    let parsed = read_test_request(
        concat!(
            "GET / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Host: example.com\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await
    .expect("request parse succeeds");

    assert!(parsed.is_none());
}

#[tokio::test]
async fn read_request_rejects_duplicate_websocket_key() {
    let parsed = parse_test_request(
        concat!(
            "GET /ws HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade\r\n",
            "Upgrade: websocket\r\n",
            "Sec-WebSocket-Version: 13\r\n",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Upgrade(UpgradeRequest::WebSocketBadRequest)
    ));
}

#[tokio::test]
async fn read_request_classifies_h2c_upgrade() {
    let parsed = parse_test_request(
        concat!(
            "GET / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade, HTTP2-Settings\r\n",
            "Upgrade: h2c\r\n",
            "HTTP2-Settings:\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;

    assert!(matches!(
        parsed.route,
        RequestRoute::Upgrade(UpgradeRequest::H2c { .. })
    ));
}

#[tokio::test]
async fn read_request_classifies_h2c_bodies() {
    let content_length = parse_test_request(
        concat!(
            "POST / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade, HTTP2-Settings\r\n",
            "Upgrade: h2c\r\n",
            "HTTP2-Settings:\r\n",
            "Content-Length: 1\r\n",
            "\r\n",
            "x",
        )
        .as_bytes(),
    )
    .await;
    assert!(matches!(
        content_length.route,
        RequestRoute::Http(RequestBodyKind::ContentLength(_))
    ));

    let chunked = parse_test_request(
        concat!(
            "POST / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade, HTTP2-Settings\r\n",
            "Upgrade: h2c\r\n",
            "HTTP2-Settings:\r\n",
            "Transfer-Encoding: chunked\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;
    assert!(matches!(
        chunked.route,
        RequestRoute::Http(RequestBodyKind::Chunked)
    ));

    let no_body = parse_test_request(
        concat!(
            "GET / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade, HTTP2-Settings\r\n",
            "Upgrade: h2c\r\n",
            "HTTP2-Settings:\r\n",
            "Content-Length: 0\r\n",
            "\r\n",
        )
        .as_bytes(),
    )
    .await;
    assert!(matches!(
        no_body.route,
        RequestRoute::Upgrade(UpgradeRequest::H2c { .. })
    ));
}

#[rstest::rstest]
#[case::settings_empty("")]
#[case::aaeaaaab("AAEAAAAB")]
#[tokio::test]
async fn read_request_rejects_duplicate_h2c_settings(#[case] settings: &str) {
    let request = format!(
        concat!(
            "GET / HTTP/1.1\r\n",
            "Host: example.com\r\n",
            "Connection: Upgrade, HTTP2-Settings\r\n",
            "Upgrade: h2c\r\n",
            "HTTP2-Settings:\r\n",
            "HTTP2-Settings: {settings}\r\n",
            "\r\n",
        ),
        settings = settings,
    );
    assert!(
        read_test_request(request.as_bytes())
            .await
            .expect("malformed upgrade is a client error")
            .is_none(),
        "a duplicate HTTP2-Settings header must be rejected: {settings:?}"
    );
}

#[rstest::rstest]
#[case::fixed(NonZeroU64::new(3), b"a", b"bc")]
#[case::chunked(None, b"3;foo=bar\r\nabc\r\n0\r\nX-Ignored: y", b"es\r\n\r\n")]
#[tokio::test]
async fn streamed_body_ends_before_the_pipelined_head(
    #[case] content_length: Option<NonZeroU64>,
    #[case] buffered: &[u8],
    #[case] on_wire: &[u8],
) {
    const NEXT_HEAD: &[u8] = b"GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n";
    // The last framing bytes and the next head are ready in the same read.
    let wire = [on_wire, NEXT_HEAD].concat();
    let mut input = RequestReader::new(std::io::Cursor::new(wire), BytesMut::from(buffered));
    let (tx, mut rx) = mpsc::channel(8);

    read_body(
        &mut input,
        content_length.map_or(StreamedBodyKind::Chunked, StreamedBodyKind::ContentLength),
        &tx,
        RequestBodyState::new(content_length.map(NonZeroU64::get), None, None),
        None,
        unlimited_fields(),
    )
    .await
    .expect("streamed body framing completes");

    let mut payload = Vec::new();
    loop {
        match rx.try_recv().expect("body must queue an end marker") {
            StreamInput::Data { body, credit: None } => payload.extend_from_slice(&body),
            StreamInput::EndStream => break,
            StreamInput::Data { .. }
            | StreamInput::BufferedData { .. }
            | StreamInput::DataBatch { .. }
            | StreamInput::Reset(_) => panic!("expected body data or end marker"),
        }
    }
    assert_eq!(payload, b"abc");
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(input.buffer.as_ref(), NEXT_HEAD);
}

#[tokio::test]
async fn read_chunked_body_accepts_empty_trailer_block() {
    let (mut client, server) = duplex(64);
    let writer = spawn(async move {
        client
            .write_all(b"3\r\nabc\r\n0\r\n\r\n")
            .await
            .expect("duplex write succeeds");
    });
    let mut input = RequestReader::new(server, BytesMut::new());
    let (tx, mut rx) = mpsc::channel(4);

    let mut body = RequestBodyState::new(None, None, None);
    read_chunked_body(&mut input, &tx, &mut body, None, unlimited_fields())
        .await
        .expect("empty trailer block is accepted");
    writer.await.expect("writer task finishes");

    let StreamInput::Data { body, credit: None } = rx.try_recv().expect("body chunk is forwarded")
    else {
        panic!("expected body data event");
    };
    assert_eq!(body.as_ref(), b"abc");
    rx.try_recv().unwrap_err();
}

#[tokio::test]
async fn chunk_delivery_batch_allocates_only_for_small_decoded_fragments() {
    let (tx, mut rx) = mpsc::channel(4);
    let mut body = RequestBodyState::new(None, None, None);

    let empty = ChunkDeliveryBatch::new();
    assert_eq!(
        empty.pending.capacity(),
        0,
        "an empty body has no batch allocation"
    );
    assert!(
        rx.try_recv().is_err(),
        "an empty body makes no delivery call"
    );

    let mut small = ChunkDeliveryBatch::new();
    let mut small_input = BytesMut::from(&[b'a'; 1024][..]);
    small
        .push(&mut small_input, 1024, &tx, &mut body)
        .await
        .expect("small fragment is accepted");
    assert!(
        small.pending.capacity() >= super::CHUNK_DELIVERY_BATCH_BYTES,
        "the first small copy reserves one full batch"
    );
    small.flush(&tx, &mut body).await;
    assert!(matches!(rx.try_recv(), Ok(StreamInput::Data { body, .. }) if body.len() == 1024));
    assert!(
        rx.try_recv().is_err(),
        "one small fragment makes one delivery call"
    );

    let mut direct = ChunkDeliveryBatch::new();
    let mut direct_input = BytesMut::from(vec![b'b'; super::CHUNK_DELIVERY_BATCH_BYTES].as_slice());
    direct
        .push(
            &mut direct_input,
            super::CHUNK_DELIVERY_BATCH_BYTES,
            &tx,
            &mut body,
        )
        .await
        .expect("full batch is accepted");
    assert_eq!(
        direct.pending.capacity(),
        0,
        "a contiguous full batch stays zero-copy"
    );
    assert!(
        matches!(rx.try_recv(), Ok(StreamInput::Data { body, .. }) if body.len() == super::CHUNK_DELIVERY_BATCH_BYTES)
    );
    assert!(
        rx.try_recv().is_err(),
        "one full fragment makes one delivery call"
    );

    let mut tiny = ChunkDeliveryBatch::new();
    let prefix_len = super::CHUNK_DELIVERY_BATCH_BYTES - 3;
    let mut prefix = BytesMut::from(vec![b'c'; prefix_len].as_slice());
    prefix.extend_from_slice(b"\r\n1\r\nc\r\n1\r\nc\r\n1\r\nc\r\n");
    tiny.push(&mut prefix, prefix_len, &tx, &mut body)
        .await
        .expect("partial batch is accepted");
    for _ in 0..2 {
        prefix.advance(b"\r\n1\r\n".len());
        tiny.push(&mut prefix, 1, &tx, &mut body)
            .await
            .expect("one-byte fragment is accepted");
    }
    assert!(
        tiny.pending.capacity() >= super::CHUNK_DELIVERY_BATCH_BYTES,
        "many tiny fragments reuse the one full batch allocation"
    );
    prefix.advance(b"\r\n1\r\n".len());
    tiny.push(&mut prefix, 1, &tx, &mut body)
        .await
        .expect("the final one-byte fragment is accepted");
    assert!(
        matches!(rx.try_recv(), Ok(StreamInput::Data { body, .. }) if body.len() == super::CHUNK_DELIVERY_BATCH_BYTES)
    );
    assert!(
        rx.try_recv().is_err(),
        "many tiny fragments retain one delivery call"
    );
}

#[tokio::test]
async fn chunk_delivery_forwards_a_read_before_refill_without_copying() {
    let (tx, mut rx) = mpsc::channel(1);
    let mut body = RequestBodyState::new(None, None, None);
    let mut batch = ChunkDeliveryBatch::new();
    for suffix in [b"".as_slice(), b"\r", b"\r\n"] {
        let mut input = BytesMut::zeroed(super::CHUNK_BUFFER_SIZE);
        input.extend_from_slice(suffix);
        let start = input.as_ptr();
        batch
            .push(&mut input, super::CHUNK_BUFFER_SIZE, &tx, &mut body)
            .await
            .expect("read is accepted");
        let StreamInput::Data { body: data, .. } = rx.try_recv().expect("direct delivery") else {
            panic!("expected body data event");
        };
        assert_eq!(data.as_ptr(), start);
        assert_eq!(data.len(), super::CHUNK_BUFFER_SIZE);
        assert_eq!(input.as_ref(), suffix);
        assert_eq!(batch.pending.capacity(), 0);
    }
}

#[tokio::test]
async fn read_chunked_body_accepts_extensions_and_ignores_trailers() {
    let (mut client, server) = duplex(128);
    let writer = spawn(async move {
        client
            .write_all(b"3;foo=bar\r\nabc\r\n4;baz=qux\r\ndefg\r\n0\r\nX-Test: yes\r\n\r\n")
            .await
            .expect("duplex write succeeds");
    });
    let mut input = RequestReader::new(server, BytesMut::new());
    let (tx, mut rx) = mpsc::channel(8);

    let mut body = RequestBodyState::new(None, None, None);
    read_chunked_body(&mut input, &tx, &mut body, None, unlimited_fields())
        .await
        .expect("chunk extensions and trailers are accepted");
    writer.await.expect("writer task finishes");

    let StreamInput::Data {
        body: chunk,
        credit: None,
    } = rx.try_recv().expect("coalesced body chunk exists")
    else {
        panic!("expected coalesced body chunk");
    };
    assert_eq!(chunk.as_ref(), b"abcdefg");
    rx.try_recv().unwrap_err();
}

#[tokio::test]
async fn read_chunked_body_batches_tiny_wire_chunks_by_decoded_size() {
    const CHUNKS: usize = 17;

    let mut request = Vec::with_capacity(CHUNKS * 6 + 5);
    for _ in 0..CHUNKS {
        request.extend_from_slice(b"1\r\na\r\n");
    }
    request.extend_from_slice(b"0\r\n\r\n");

    let (mut client, server) = duplex(1024);
    let writer = spawn(async move {
        client
            .write_all(&request)
            .await
            .expect("duplex write succeeds");
    });
    let mut input = RequestReader::new(server, BytesMut::new());
    let (tx, mut rx) = mpsc::channel(2);
    let mut body = RequestBodyState::new(None, None, None);

    read_chunked_body(&mut input, &tx, &mut body, None, unlimited_fields())
        .await
        .expect("tiny chunks are accepted");
    writer.await.expect("writer task finishes");

    let StreamInput::Data {
        body: chunk,
        credit: None,
    } = rx.try_recv().expect("one batched body event exists")
    else {
        panic!("expected body data event");
    };
    assert_eq!(chunk.as_ref(), vec![b'a'; CHUNKS]);
    rx.try_recv().unwrap_err();
}

#[tokio::test]
async fn read_chunk_size_line_rejects_overlong_buffered_line() {
    let (_client, server) = duplex(1);
    let (tx, _rx) = mpsc::channel(1);
    let mut body = RequestBodyState::new(None, None, None);
    let mut batch = ChunkDeliveryBatch::new();
    let buffer =
        BytesMut::from(format!("{}\r\n", "f".repeat(MAX_CHUNK_SIZE_LINE_BYTES + 1)).as_bytes());
    let mut input = RequestReader::new(server, buffer);

    let err = read_chunk_size_line(&mut input, None, &mut batch, &tx, &mut body)
        .await
        .expect_err("overlong buffered chunk size line is rejected");

    assert!(matches!(
        err.kind(),
        ErrorKind::Http1(Http1Error::InvalidChunkSize)
    ));
}

#[tokio::test]
async fn read_chunk_size_line_accepts_the_exact_wire_boundary() {
    let (tx, _rx) = mpsc::channel(1);
    let mut body = RequestBodyState::new(None, None, None);
    let mut batch = ChunkDeliveryBatch::new();
    let line = format!("1;{}\r\n", "a".repeat(MAX_CHUNK_SIZE_LINE_BYTES - 2));
    assert_eq!(line.len(), MAX_CHUNK_SIZE_LINE_BYTES + 2);

    let (_client, server) = duplex(1);
    let mut buffered = RequestReader::new(server, BytesMut::from(line.as_bytes()));
    assert_eq!(
        read_chunk_size_line(&mut buffered, None, &mut batch, &tx, &mut body)
            .await
            .expect("the exact limit is accepted"),
        1
    );

    let (prefix, boundary) = line.as_bytes().split_at(line.len() - 3);
    let boundary = boundary.to_owned();
    let (mut client, server) = duplex(1);
    let writer = spawn(async move {
        for byte in boundary {
            client
                .write_all(&[byte])
                .await
                .expect("byte-split line writes");
        }
    });
    assert_eq!(
        read_chunk_size_line(
            &mut RequestReader::new(server, BytesMut::from(prefix)),
            None,
            &mut batch,
            &tx,
            &mut body,
        )
        .await
        .expect("the byte-split exact limit is accepted"),
        1
    );
    writer.await.expect("writer task completes");
}

#[tokio::test]
async fn drain_chunked_trailers_rejects_oversized_total_section() {
    let (_client, server) = duplex(1);
    let mut payload = Vec::new();
    while payload.len() <= MAX_TRAILER_SECTION_BYTES {
        payload.extend_from_slice(b"X-Test: abcdefghijklmnop\r\n");
    }
    payload.extend_from_slice(b"\r\n");
    let mut input = RequestReader::new(server, BytesMut::from(payload.as_slice()));

    let err = drain_chunked_trailers(&mut input, None, unlimited_fields())
        .await
        .expect_err("oversized trailer section is rejected");

    assert!(matches!(
        err.kind(),
        ErrorKind::Http1(Http1Error::MalformedHeaderLine)
    ));
}

#[tokio::test]
async fn read_chunked_body_rejects_announced_chunk_over_limit_before_consuming_data() {
    let (mut client, server) = duplex(64);
    let writer = spawn(async move {
        client
            .write_all(b"5\r\nhello\r\n")
            .await
            .expect("duplex write succeeds");
    });
    let mut input = RequestReader::new(server, BytesMut::new());
    let (tx, mut rx) = mpsc::channel(4);

    let mut body = RequestBodyState::new(None, None, NonZeroU64::new(4));
    let err = read_chunked_body(&mut input, &tx, &mut body, None, unlimited_fields())
        .await
        .expect_err("announced chunk beyond configured limit is rejected");
    writer.await.expect("writer task finishes");

    assert!(matches!(
        err.kind(),
        ErrorKind::Http1(Http1Error::RequestBodyLimitExceeded)
    ));
    rx.try_recv().unwrap_err();
    assert_eq!(&input.buffer[..], b"hello\r\n");
}

#[test]
fn parse_chunk_size_accepts_hex_extensions_and_rejects_whitespace() {
    assert_eq!(parse_chunk_size(b"1a").unwrap(), 0x1A);
    assert_eq!(parse_chunk_size(b"1A;foo=bar").unwrap(), 0x1A);
    parse_chunk_size(b" \t1A").unwrap_err();
}

#[rstest::rstest]
#[case::line_1_foo_bar_token_baz_quoted_value(b"1;foo; bar = token;baz=\"quoted \\\"value\\\"\"".as_slice(), 1)]
#[case::f_t_x_t_t_quoted(b"F \t; X\t=\t\"quoted\"", 15)]
fn parse_chunk_size_accepts_extension_grammar(#[case] line: &[u8], #[case] expected: usize) {
    assert_eq!(parse_chunk_size(line).unwrap(), expected);
}

#[rstest::rstest]
#[case::line_1(b" 1".as_slice())]
#[case::line_0x1(b"0x1")]
#[case::semicolon_without_extension(b"1;")]
#[case::line_1_value(b"1;=value")]
#[case::line_1_0(b"1;\0")]
#[case::line_1_foo_unterminated(b"1;foo=\"unterminated")]
#[case::line_1_foo(b"1;foo ")]
#[case::line_1_foo_bar(b"1;foo=bar ")]
fn parse_chunk_size_rejects_malformed_extensions(#[case] line: &[u8]) {
    assert!(parse_chunk_size(line).is_err(), "{line:?} is illegal");
}

#[test]
fn parse_chunk_size_rejects_empty_and_invalid_values() {
    assert!(matches!(
        parse_chunk_size(b"").unwrap_err().kind(),
        ErrorKind::Http1(Http1Error::InvalidChunkSize)
    ));
    assert!(matches!(
        parse_chunk_size(b";foo=bar").unwrap_err().kind(),
        ErrorKind::Http1(Http1Error::InvalidChunkSize)
    ));
    assert!(matches!(
        parse_chunk_size(b"1 g").unwrap_err().kind(),
        ErrorKind::Http1(Http1Error::InvalidChunkSize)
    ));
}

#[test]
fn parse_chunk_size_accepts_the_maximum_native_size() {
    let maximum = format!("{:x}", usize::MAX);
    assert_eq!(parse_chunk_size(maximum.as_bytes()).unwrap(), usize::MAX);
}

#[rstest::rstest]
#[case::line_10000000000000000(b"10000000000000000".as_slice())]
#[case::line_10000000000000001_extension_value(b"10000000000000001;extension=value")]
#[case::fffffffffffffffff(b"fffffffffffffffff")]
fn parse_chunk_size_rejects_hexadecimal_overflow(#[case] line: &[u8]) {
    assert!(matches!(
        parse_chunk_size(line).unwrap_err().kind(),
        ErrorKind::Http1(Http1Error::InvalidChunkSize)
    ));
}
