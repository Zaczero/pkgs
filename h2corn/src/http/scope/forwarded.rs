use std::borrow::Cow;
use std::fmt::{self, Write};
use std::net::IpAddr;
use std::num::NonZeroU16;

use atoi_simd::parse_pos;

use crate::config::{BindTarget, ForwardedFields, ServerConfig};
use crate::http::header::{
    ForwardedView, header_value_text, last_csv_token, normalize_scheme, parse_forwarded_value,
    parse_host_port, parse_x_forwarded_for_value,
};
use crate::http::header_meta::{ProxyHeaderIndex, ProxyHeaderSlots};
use crate::http::types::{RequestHead, RequestHeaders};
use crate::proxy_protocol::{ConnectionInfo, ServerEndpoint};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ScopeHost<'a> {
    Text(Cow<'a, str>),
    Ip(&'a IpAddr),
}

impl ScopeHost<'_> {
    pub(crate) fn with_text<T>(self, f: impl FnOnce(&str) -> T) -> T {
        match self {
            Self::Text(text) => f(&text),
            Self::Ip(ip) => {
                let mut text = IpText::default();
                write!(text, "{ip}").expect("an IP address fits in its fixed display buffer");
                let written = text
                    .bytes
                    .get(..text.len)
                    .expect("IP text length is within its buffer");
                f(std::str::from_utf8(written).expect("`IpAddr::fmt` writes valid ASCII"))
            },
        }
    }
}

struct IpText {
    bytes: [u8; 45],
    len: usize,
}

impl Default for IpText {
    fn default() -> Self {
        Self {
            bytes: [0; 45],
            len: 0,
        }
    }
}

impl Write for IpText {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let destination = self
            .bytes
            .get_mut(self.len..)
            .and_then(|remaining| remaining.get_mut(..value.len()))
            .ok_or(fmt::Error)?;
        destination.copy_from_slice(value.as_bytes());
        self.len = self
            .len
            .checked_add(value.len())
            .expect("formatted IP text fits its destination");
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScopeView<'a> {
    pub scheme: Cow<'a, str>,
    pub client: Option<(ScopeHost<'a>, u16)>,
    pub server: (ScopeHost<'a>, Option<u16>),
    pub root_path: Cow<'a, str>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ProxyHeaderView<'a> {
    x_forwarded_proto: Option<&'a str>,
    x_forwarded_host: Option<&'a str>,
    x_forwarded_port: Option<&'a str>,
    x_forwarded_prefix: Option<&'a str>,
}

fn default_server<'a>(
    config: &'a ServerConfig,
    info: &'a ConnectionInfo,
) -> (ScopeHost<'a>, Option<u16>) {
    if let Some(server) = &info.server {
        return (ScopeHost::Ip(&server.ip), server.port.map(NonZeroU16::get));
    }
    if let Some(server) = &info.actual_server {
        return match server {
            ServerEndpoint::Tcp(server) => {
                (ScopeHost::Ip(&server.ip), server.port.map(NonZeroU16::get))
            },
            #[cfg(unix)]
            ServerEndpoint::Unix(path) => (ScopeHost::Text(Cow::Borrowed(path)), None),
        };
    }
    match config.binds.first() {
        Some(BindTarget::Tcp { host, port }) => (ScopeHost::Text(Cow::Borrowed(host)), Some(*port)),
        Some(BindTarget::Unix { path }) => (ScopeHost::Text(Cow::Borrowed(path)), None),
        Some(BindTarget::Fd) | None => (ScopeHost::Text(Cow::Borrowed("")), None),
    }
}

fn default_client(info: &ConnectionInfo) -> Option<(ScopeHost<'_>, u16)> {
    info.client
        .as_ref()
        .map(|client| (ScopeHost::Ip(&client.ip), client.port))
}

pub(crate) fn default_scope_view<'a>(
    scheme: &'a str,
    config: &'a ServerConfig,
    info: &'a ConnectionInfo,
) -> ScopeView<'a> {
    ScopeView {
        scheme: Cow::Borrowed(scheme),
        client: default_client(info),
        server: default_server(config, info),
        root_path: Cow::Borrowed(config.root_path.as_ref()),
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedScopeView<'a> {
    pub view: ScopeView<'a>,
    pub server_overridden: bool,
    pub client_overridden: bool,
    pub consumed_fields: ForwardedFields,
}

/// Parse only headers that can identify the client. ASGI also consumes the
/// other parts of the same Forwarded element; the access log needs neither
/// the default scope nor a reconstructed scheme, server, or mounted path.
struct ClientForwarding<'a> {
    host: Option<Cow<'a, str>>,
    forwarded: Option<ForwardedView<'a>>,
    consumed: ForwardedFields,
}

fn client_forwarding<'a>(
    request: &'a RequestHead,
    config: &ServerConfig,
    slots: &ProxyHeaderSlots,
) -> ClientForwarding<'a> {
    let fields = config.proxy.forwarded_fields;
    let mut consumed = ForwardedFields::empty();
    let mut forwarded = fields
        .contains(ForwardedFields::FORWARDED)
        .then(|| {
            parse_forwarded_value(
                proxy_header_value(&request.headers, slots.forwarded.single_index())?,
                config,
            )
        })
        .flatten();
    let host = if fields.contains(ForwardedFields::FOR)
        && let Some(client) = proxy_header_value(&request.headers, slots.x_forwarded_for)
            .and_then(|value| parse_x_forwarded_for_value(value, config))
    {
        if forwarded.is_some() {
            consumed.insert(ForwardedFields::FORWARDED);
        }
        consumed.insert(ForwardedFields::FOR);
        Some(Cow::Borrowed(client))
    } else {
        forwarded.as_mut().and_then(|value| {
            consumed.insert(ForwardedFields::FORWARDED);
            value.client_host.take()
        })
    };
    ClientForwarding {
        host,
        forwarded,
        consumed,
    }
}

pub(crate) fn forwarded_client<'a>(
    request: &'a RequestHead,
    config: &ServerConfig,
    info: &ConnectionInfo,
) -> Option<(ScopeHost<'a>, u16)> {
    if !info.proxy_headers_trusted {
        return None;
    }
    let host = client_forwarding(request, config, request.header_meta.proxy_headers()?).host?;
    Some((
        ScopeHost::Text(host),
        info.client.as_ref().map_or(0, |client| client.port),
    ))
}

/// Resolve the request's scope view and record whether trusted proxy headers
/// replaced the connection's default client or server endpoints.
///
/// The untrusted fast path returns the connection defaults directly without
/// cloning `ScopeView` or comparing endpoints against themselves.
pub(crate) fn resolve_scope_view_for_asgi<'a>(
    request: &'a RequestHead,
    config: &'a ServerConfig,
    info: &'a ConnectionInfo,
) -> ResolvedScopeView<'a> {
    let defaults = default_scope_view(request.scheme_str(), config, info);

    if !info.proxy_headers_trusted {
        return ResolvedScopeView {
            view: defaults,
            server_overridden: false,
            client_overridden: false,
            consumed_fields: ForwardedFields::empty(),
        };
    }
    let Some(slots) = request.header_meta.proxy_headers() else {
        return ResolvedScopeView {
            view: defaults,
            server_overridden: false,
            client_overridden: false,
            consumed_fields: ForwardedFields::empty(),
        };
    };

    let mut view = defaults.clone();
    let ClientForwarding {
        host,
        forwarded,
        consumed: mut consumed_fields,
    } = client_forwarding(request, config, slots);
    let client_overridden = host.is_some();
    if let Some(host) = host {
        view.client = Some((
            ScopeHost::Text(host),
            info.client.as_ref().map_or(0, |client| client.port),
        ));
    }
    let proxy_headers = request_proxy_headers(&request.headers, slots);
    let forwarded_fields = config.proxy.forwarded_fields;
    if let Some(forwarded) = forwarded {
        if let Some(proto) = forwarded.proto {
            view.scheme = match proto {
                Cow::Borrowed(proto) => normalize_scheme(proto),
                Cow::Owned(proto) => Cow::Owned(proto.to_ascii_lowercase()),
            };
        }
        if let Some((host, port)) = forwarded.host {
            view.server = (
                ScopeHost::Text(host),
                port.or_else(|| default_port_for_scheme(&view.scheme))
                    .or(view.server.1),
            );
        }
    }

    if forwarded_fields.contains(ForwardedFields::PROTO)
        && let Some(proto) = proxy_headers
            .x_forwarded_proto
            .map(last_csv_token)
            .filter(|value| !value.is_empty())
    {
        consumed_fields.insert(ForwardedFields::PROTO);
        view.scheme = normalize_scheme(proto);
    }
    if forwarded_fields.contains(ForwardedFields::HOST)
        && let Some(host) = proxy_headers
            .x_forwarded_host
            .map(last_csv_token)
            .filter(|value| !value.is_empty())
        && let Some((host, port)) = parse_host_port(host)
    {
        consumed_fields.insert(ForwardedFields::HOST);
        view.server = (
            ScopeHost::Text(Cow::Borrowed(host)),
            port.or_else(|| default_port_for_scheme(&view.scheme))
                .or(view.server.1),
        );
    }
    if forwarded_fields.contains(ForwardedFields::PORT)
        && let Some(port) = proxy_headers
            .x_forwarded_port
            .map(last_csv_token)
            .and_then(|value| parse_pos::<u16, false>(value.as_bytes()).ok())
    {
        consumed_fields.insert(ForwardedFields::PORT);
        view.server.1 = Some(port);
    }

    if forwarded_fields.contains(ForwardedFields::PREFIX)
        && let Some(prefix) = proxy_headers
            .x_forwarded_prefix
            .map(last_csv_token)
            .filter(|value| !value.is_empty())
    {
        consumed_fields.insert(ForwardedFields::PREFIX);
        view.root_path = join_root_path(prefix, config.root_path.as_ref());
    }

    let server_overridden = view.server != defaults.server;
    ResolvedScopeView {
        view,
        server_overridden,
        client_overridden,
        consumed_fields,
    }
}

/// The request's scope view alone, for callers with no use for the defaults.
#[cfg(test)]
fn resolve_scope_view<'a>(
    request: &'a RequestHead,
    config: &'a ServerConfig,
    info: &'a ConnectionInfo,
) -> ScopeView<'a> {
    resolve_scope_view_for_asgi(request, config, info).view
}

fn request_proxy_headers<'a>(
    headers: &'a RequestHeaders,
    slots: &ProxyHeaderSlots,
) -> ProxyHeaderView<'a> {
    ProxyHeaderView {
        x_forwarded_proto: proxy_header_value(headers, slots.x_forwarded_proto),
        x_forwarded_host: proxy_header_value(headers, slots.x_forwarded_host),
        x_forwarded_port: proxy_header_value(headers, slots.x_forwarded_port),
        x_forwarded_prefix: proxy_header_value(headers, slots.x_forwarded_prefix),
    }
}

fn proxy_header_value(headers: &RequestHeaders, index: Option<ProxyHeaderIndex>) -> Option<&str> {
    ProxyHeaderSlots::index(index)
        .and_then(|index| headers.get(index))
        .and_then(|header| header_value_text(header.value()))
}

fn default_port_for_scheme(scheme: &str) -> Option<u16> {
    match scheme {
        "http" | "ws" => Some(80),
        "https" | "wss" => Some(443),
        _ => None,
    }
}

fn join_root_path<'a>(prefix: &'a str, root_path: &'a str) -> Cow<'a, str> {
    let original_root_path = root_path;
    let prefix = prefix.trim_end_matches('/');
    let root_path = root_path.trim_start_matches('/');
    match (prefix.is_empty(), root_path.is_empty()) {
        (true, true) => Cow::Borrowed(""),
        (false, true) => Cow::Borrowed(prefix),
        (true, false) => {
            if let Some(rest) = original_root_path.strip_prefix('/')
                && !rest.starts_with('/')
            {
                return Cow::Borrowed(original_root_path);
            }
            let mut joined = String::with_capacity(
                root_path
                    .len()
                    .checked_add(1)
                    .expect("root path and slash fit usize"),
            );
            joined.push('/');
            joined.push_str(root_path);
            Cow::Owned(joined)
        },
        (false, false) => {
            let mut joined = String::with_capacity(
                prefix
                    .len()
                    .checked_add(root_path.len())
                    .and_then(|bytes| bytes.checked_add(1))
                    .expect("two path strings and separator fit usize"),
            );
            joined.push_str(prefix);
            joined.push('/');
            joined.push_str(root_path);
            Cow::Owned(joined)
        },
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    #[cfg(unix)]
    use std::sync::Arc;

    use bytes::Bytes;
    use http::Method;

    use super::resolve_scope_view;
    use crate::config::{ForwardedFields, ServerConfig};
    use crate::http::header_meta::RequestHeaderMeta;
    use crate::http::types::{
        BytesStr, H1RequestHeaders, HttpVersion, KnownRequestHeaderName, RequestHead,
        RequestHeaderName, RequestHeaderValue, RequestHeaders, RequestTarget,
    };
    use crate::proxy_protocol::{ClientAddr, ConnectionInfo, ServerAddr, ServerEndpoint};
    use crate::runtime::test_fixtures;

    #[test]
    fn forwarded_prefix_borrows_the_request_header_until_scope_construction() {
        let raw = Bytes::from_static(b"/edge");
        let mut headers = H1RequestHeaders::new(raw.clone());
        let known = headers
            .push(b"x-forwarded-prefix", raw.as_ref())
            .expect("field is valid")
            .expect("field is known");
        let mut header_meta = RequestHeaderMeta::default();
        header_meta.observe_known_header(known, &raw, 0, true);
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
        let info = ConnectionInfo {
            actual_server: None,
            proxy_headers_trusted: true,
            client: None,
            server: None,
        };
        let mut config = ServerConfig {
            root_path: Box::from(""),
            ..test_fixtures::server_config_parts()
        };
        config.proxy.forwarded_fields = ForwardedFields::PREFIX;

        let view = resolve_scope_view(&request, &config, &info);
        assert!(matches!(view.root_path, Cow::Borrowed("/edge")));
    }

    #[test]
    #[cfg(unix)]
    fn unix_listener_path_overrides_an_unrelated_first_configured_bind() {
        let info = ConnectionInfo {
            actual_server: Some(ServerEndpoint::Unix(Arc::from("/run/h2corn.sock"))),
            proxy_headers_trusted: false,
            client: None,
            server: None,
        };
        let config = test_fixtures::server_config_parts();

        let view = super::default_scope_view("http", &config, &info);

        assert_eq!(view.server.1, None);
        view.server
            .0
            .with_text(|host| assert_eq!(host, "/run/h2corn.sock"));
    }

    #[rstest::rstest]
    #[case::bytes_from_static_b_for_203_0_113_10_proto_https(
        Bytes::from_static(b"for=203.0.113.10;proto=\"https"),
        false
    )]
    #[case::bytes_from_static_b_for_203_0_113_10_proto_1http_d255cd73(
        Bytes::from_static(b"for=203.0.113.10;proto=1https;host=bad.example"),
        false
    )]
    #[case::bytes_from_static_b_for_xff(Bytes::from_static(b"for=\xff"), false)]
    #[case::bytes_from_static_br_for_203_0_113_10_proto_http_9f80c9a0(
        Bytes::from_static(
            br#"for=203.0.113.10;proto=https;host="good.example:8443";ext="edge;one""#,
        ),
        true
    )]
    #[case::bytes_from_static_br_for_203_0_113_10_proto_http_ef722432(
        Bytes::from_static(
            br#"for=203.0.113.10;proto=https;host="good.example:8443";ext="edge\;one""#,
        ),
        true
    )]
    fn malformed_forwarded_dialect_changes_nothing_and_never_applies_prefix(
        #[case] forwarded: Bytes,
        #[case] valid: bool,
    ) {
        let prefix = Bytes::from_static(b"/edge");
        let mut header_meta = RequestHeaderMeta::default();
        header_meta.observe_known_header_slice(
            KnownRequestHeaderName::Forwarded,
            forwarded.as_ref(),
            0,
            true,
        );
        header_meta.observe_known_header_slice(
            KnownRequestHeaderName::XForwardedPrefix,
            prefix.as_ref(),
            1,
            true,
        );
        let x_for = Bytes::from_static(b"192.0.2.66");
        let x_proto = Bytes::from_static(b"https");
        let x_host = Bytes::from_static(b"attacker.example");
        let x_port = Bytes::from_static(b"9443");
        for (name, value, index) in [
            (KnownRequestHeaderName::XForwardedFor, &x_for, 2),
            (KnownRequestHeaderName::XForwardedProto, &x_proto, 3),
            (KnownRequestHeaderName::XForwardedHost, &x_host, 4),
            (KnownRequestHeaderName::XForwardedPort, &x_port, 5),
        ] {
            header_meta.observe_known_header_slice(name, value.as_ref(), index, true);
        }
        let request = RequestHead {
            http_version: HttpVersion::Http2,
            method: Method::GET,
            target: RequestTarget::normal(
                BytesStr::from_static("http"),
                BytesStr::from_static("/"),
            ),
            headers: RequestHeaders::from_h2(vec![
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::Forwarded),
                    RequestHeaderValue::from_h2_validated(forwarded),
                ),
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::XForwardedPrefix),
                    RequestHeaderValue::from_h2_validated(prefix),
                ),
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::XForwardedFor),
                    RequestHeaderValue::from_h2_validated(x_for),
                ),
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::XForwardedProto),
                    RequestHeaderValue::from_h2_validated(x_proto),
                ),
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::XForwardedHost),
                    RequestHeaderValue::from_h2_validated(x_host),
                ),
                (
                    RequestHeaderName::Known(KnownRequestHeaderName::XForwardedPort),
                    RequestHeaderValue::from_h2_validated(x_port),
                ),
            ]),
            header_meta,
        };
        let info = ConnectionInfo {
            actual_server: Some(ServerEndpoint::Tcp(ServerAddr {
                ip: "198.51.100.20".parse().unwrap(),
                port: Some(std::num::NonZeroU16::new(8443).unwrap()),
            })),
            proxy_headers_trusted: true,
            client: Some(ClientAddr {
                ip: "192.0.2.66".parse().unwrap(),
                port: 41234,
            }),
            server: None,
        };
        let mut config = ServerConfig {
            root_path: Box::from(""),
            ..test_fixtures::server_config_parts()
        };
        config.proxy.forwarded_fields = ForwardedFields::FORWARDED;
        let view = resolve_scope_view(&request, &config, &info);
        if valid {
            assert_eq!(view.scheme, "https");
            view.client
                .unwrap()
                .0
                .with_text(|host| assert_eq!(host, "203.0.113.10"));
            view.server
                .0
                .with_text(|host| assert_eq!(host, "good.example"));
            assert_eq!(view.server.1, Some(8443));
            assert_eq!(view.root_path, "");
            return;
        }
        assert_eq!(view.scheme, "http");
        view.client
            .unwrap()
            .0
            .with_text(|host| assert_eq!(host, "192.0.2.66"));
        view.server
            .0
            .with_text(|host| assert_eq!(host, "198.51.100.20"));
        assert_eq!(view.server.1, Some(8443));
        assert_eq!(view.root_path, "");
    }
}
