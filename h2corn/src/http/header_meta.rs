use core::num::niche_types::U32NotAllOnes;

use bitflags::bitflags;
use bytes::Bytes;

use crate::base64;
use crate::config::ForwardedFields;
use crate::http::header::{expects_continue, parse_content_length_header, protocol_token_is_valid};
use crate::http::types::{BytesStr, KnownRequestHeaderName, RequestHeaderNameRef};
use crate::websocket::{
    ParsedRequestedSubprotocols, ParsedWebSocketRequestMeta, WEBSOCKET_KEY_LEN, WEBSOCKET_VERSION,
    WebSocketKey, offers_compatible_permessage_deflate,
};

pub(crate) type ProxyHeaderIndex = U32NotAllOnes;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ForwardedSlot {
    #[default]
    Absent,
    Single(ProxyHeaderIndex),
    Duplicate(ProxyHeaderIndex),
}

impl ForwardedSlot {
    pub(crate) const fn index(self) -> Option<ProxyHeaderIndex> {
        match self {
            Self::Absent => None,
            Self::Single(index) | Self::Duplicate(index) => Some(index),
        }
    }

    const fn is_absent(self) -> bool {
        matches!(self, Self::Absent)
    }

    pub(crate) const fn single_index(self) -> Option<ProxyHeaderIndex> {
        match self {
            Self::Single(index) => Some(index),
            Self::Absent | Self::Duplicate(_) => None,
        }
    }

    const fn record(&mut self, index: ProxyHeaderIndex) {
        *self = match *self {
            Self::Absent => Self::Single(index),
            Self::Single(first) | Self::Duplicate(first) => Self::Duplicate(first),
        };
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ProxyHeaderSlots {
    pub(crate) forwarded: ForwardedSlot,
    pub(crate) x_forwarded_for: Option<ProxyHeaderIndex>,
    pub(crate) x_forwarded_proto: Option<ProxyHeaderIndex>,
    pub(crate) x_forwarded_host: Option<ProxyHeaderIndex>,
    pub(crate) x_forwarded_port: Option<ProxyHeaderIndex>,
    pub(crate) x_forwarded_prefix: Option<ProxyHeaderIndex>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProxyHeaderKind {
    Forwarded,
    For,
    Proto,
    Host,
    Port,
    Prefix,
}

impl ProxyHeaderKind {
    pub(crate) const fn field(self) -> ForwardedFields {
        match self {
            Self::Forwarded => ForwardedFields::FORWARDED,
            Self::For => ForwardedFields::FOR,
            Self::Proto => ForwardedFields::PROTO,
            Self::Host => ForwardedFields::HOST,
            Self::Port => ForwardedFields::PORT,
            Self::Prefix => ForwardedFields::PREFIX,
        }
    }

    pub(crate) const fn index(self, slots: &ProxyHeaderSlots) -> Option<usize> {
        ProxyHeaderSlots::index(match self {
            Self::Forwarded => slots.forwarded.index(),
            Self::For => slots.x_forwarded_for,
            Self::Proto => slots.x_forwarded_proto,
            Self::Host => slots.x_forwarded_host,
            Self::Port => slots.x_forwarded_port,
            Self::Prefix => slots.x_forwarded_prefix,
        })
    }
}

impl ProxyHeaderSlots {
    pub(crate) const fn index(slot: Option<ProxyHeaderIndex>) -> Option<usize> {
        match slot {
            Some(index) => Some(index.as_inner() as usize),
            None => None,
        }
    }

    const fn is_empty(&self) -> bool {
        self.forwarded.is_absent()
            && self.x_forwarded_for.is_none()
            && self.x_forwarded_proto.is_none()
            && self.x_forwarded_host.is_none()
            && self.x_forwarded_port.is_none()
            && self.x_forwarded_prefix.is_none()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ParsedWebSocketKey {
    #[default]
    Missing,
    Valid(WebSocketKey),
    Invalid,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ParsedWebSocketVersion {
    #[default]
    Missing,
    Supported,
    Unsupported,
    Duplicate,
}

impl ParsedWebSocketVersion {
    pub(crate) const fn is_unsupported(self) -> bool {
        matches!(self, Self::Missing | Self::Unsupported)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct WebSocketHandshakeMeta {
    pub(crate) key: ParsedWebSocketKey,
    pub(crate) request: ParsedWebSocketRequestMeta,
    pub(crate) version: ParsedWebSocketVersion,
}

bitflags! {
    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    struct RequestHeaderFlags: u8 {
        const HAS_CONTENT_LENGTH = 1 << 0;
        const ACCEPTS_TRAILERS = 1 << 1;
        const IS_GRPC = 1 << 2;
        const HAS_EXPECT = 1 << 3;
        const EXPECTS_CONTINUE = 1 << 4;
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RequestHeaderMeta {
    content_length: u64,
    flags: RequestHeaderFlags,
    rare: Option<Box<RequestHeaderSidecar>>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum RequestContentLengthError {
    Malformed,
    Conflicting,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct RequestHeaderSidecar {
    websocket: WebSocketHandshakeMeta,
    proxy_headers: ProxyHeaderSlots,
}

impl RequestHeaderMeta {
    pub(crate) const fn has_expect(&self) -> bool {
        self.flags.contains(RequestHeaderFlags::HAS_EXPECT)
    }

    pub(crate) const fn expects_continue(&self) -> bool {
        self.flags.contains(RequestHeaderFlags::EXPECTS_CONTINUE)
    }

    pub(crate) const fn accepts_trailers(&self) -> bool {
        self.flags.contains(RequestHeaderFlags::ACCEPTS_TRAILERS)
    }

    pub(crate) const fn is_grpc(&self) -> bool {
        self.flags.contains(RequestHeaderFlags::IS_GRPC)
    }

    pub(crate) const fn set_accepts_trailers(&mut self) {
        self.flags = self.flags.union(RequestHeaderFlags::ACCEPTS_TRAILERS);
    }

    pub(crate) const fn content_length(&self) -> Option<u64> {
        if self.flags.contains(RequestHeaderFlags::HAS_CONTENT_LENGTH) {
            Some(self.content_length)
        } else {
            None
        }
    }

    /// Parse and record a Content-Length field, without changing metadata on rejection.
    ///
    /// All comma-separated values must agree within the field; a valid field
    /// must also agree with any length already recorded by an earlier field.
    pub(crate) fn record_content_length(
        &mut self,
        value: &[u8],
    ) -> Result<(), RequestContentLengthError> {
        let content_length =
            parse_content_length_header(value).ok_or(RequestContentLengthError::Malformed)?;
        match self.content_length() {
            Some(existing) if existing != content_length => {
                return Err(RequestContentLengthError::Conflicting);
            },
            Some(_) => {},
            None => {
                self.content_length = content_length;
                self.flags.insert(RequestHeaderFlags::HAS_CONTENT_LENGTH);
            },
        }
        Ok(())
    }

    pub(crate) fn websocket(&self) -> Option<&WebSocketHandshakeMeta> {
        self.rare.as_deref().map(|rare| &rare.websocket)
    }

    pub(crate) fn proxy_headers(&self) -> Option<&ProxyHeaderSlots> {
        self.rare
            .as_deref()
            .map(|rare| &rare.proxy_headers)
            .filter(|headers| !headers.is_empty())
    }

    fn rare_mut(&mut self) -> &mut RequestHeaderSidecar {
        self.rare
            .get_or_insert_with(|| Box::new(RequestHeaderSidecar::default()))
    }

    pub(crate) fn observe_known_header(
        &mut self,
        known_name: KnownRequestHeaderName,
        value: &Bytes,
        index: usize,
        collect_proxy_headers: bool,
    ) {
        self.observe_known_header_value(known_name, value.as_ref(), index, collect_proxy_headers);
        if known_name == KnownRequestHeaderName::SecWebSocketProtocol {
            push_requested_subprotocols(
                value.as_ref(),
                |item| value.slice_ref(item),
                &mut self.rare_mut().websocket.request,
            );
        }
    }

    pub(crate) fn observe_known_header_slice(
        &mut self,
        known_name: KnownRequestHeaderName,
        value: &[u8],
        index: usize,
        collect_proxy_headers: bool,
    ) {
        self.observe_known_header_value(known_name, value, index, collect_proxy_headers);
        if known_name == KnownRequestHeaderName::SecWebSocketProtocol {
            push_requested_subprotocols(
                value,
                Bytes::copy_from_slice,
                &mut self.rare_mut().websocket.request,
            );
        }
    }

    fn observe_known_header_value(
        &mut self,
        known_name: KnownRequestHeaderName,
        value_bytes: &[u8],
        index: usize,
        collect_proxy_headers: bool,
    ) {
        let slot = || {
            u32::try_from(index)
                .ok()
                .and_then(ProxyHeaderIndex::new)
                .expect("a request cannot contain 2^32 materialized headers")
        };
        match known_name {
            KnownRequestHeaderName::Expect => {
                // Repeated fields extend the list; any Expect excludes fast body collection.
                self.flags.insert(RequestHeaderFlags::HAS_EXPECT);
                if expects_continue(value_bytes) {
                    self.flags.insert(RequestHeaderFlags::EXPECTS_CONTINUE);
                }
            },
            KnownRequestHeaderName::Forwarded => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.forwarded.record(slot());
                }
            },
            KnownRequestHeaderName::XForwardedFor => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.x_forwarded_for = Some(slot());
                }
            },
            KnownRequestHeaderName::XForwardedProto => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.x_forwarded_proto = Some(slot());
                }
            },
            KnownRequestHeaderName::XForwardedHost => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.x_forwarded_host = Some(slot());
                }
            },
            KnownRequestHeaderName::XForwardedPort => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.x_forwarded_port = Some(slot());
                }
            },
            KnownRequestHeaderName::XForwardedPrefix => {
                if collect_proxy_headers {
                    self.rare_mut().proxy_headers.x_forwarded_prefix = Some(slot());
                }
            },
            KnownRequestHeaderName::SecWebSocketVersion => {
                let version = &mut self.rare_mut().websocket.version;
                *version = match *version {
                    ParsedWebSocketVersion::Missing if value_bytes == WEBSOCKET_VERSION => {
                        ParsedWebSocketVersion::Supported
                    },
                    ParsedWebSocketVersion::Missing => ParsedWebSocketVersion::Unsupported,
                    ParsedWebSocketVersion::Supported
                    | ParsedWebSocketVersion::Unsupported
                    | ParsedWebSocketVersion::Duplicate => ParsedWebSocketVersion::Duplicate,
                };
            },
            KnownRequestHeaderName::SecWebSocketKey => {
                let key = &mut self.rare_mut().websocket.key;
                *key = match *key {
                    ParsedWebSocketKey::Missing
                        if let Ok(&key) = <&[u8; WEBSOCKET_KEY_LEN]>::try_from(value_bytes)
                            && websocket_key_is_syntactically_valid(value_bytes) =>
                    {
                        ParsedWebSocketKey::Valid(key)
                    },
                    ParsedWebSocketKey::Missing
                    | ParsedWebSocketKey::Valid(_)
                    | ParsedWebSocketKey::Invalid => ParsedWebSocketKey::Invalid,
                };
            },
            KnownRequestHeaderName::SecWebSocketExtensions => {
                self.rare_mut().websocket.request.per_message_deflate |=
                    offers_compatible_permessage_deflate(value_bytes);
            },
            KnownRequestHeaderName::ContentType => {
                if is_grpc_content_type(value_bytes) {
                    self.flags = self.flags.union(RequestHeaderFlags::IS_GRPC);
                }
            },
            KnownRequestHeaderName::Accept
            | KnownRequestHeaderName::AcceptEncoding
            | KnownRequestHeaderName::AcceptLanguage
            | KnownRequestHeaderName::Authorization
            | KnownRequestHeaderName::CacheControl
            | KnownRequestHeaderName::Connection
            | KnownRequestHeaderName::ContentLength
            | KnownRequestHeaderName::Cookie
            | KnownRequestHeaderName::Host
            | KnownRequestHeaderName::Http2Settings
            | KnownRequestHeaderName::IfModifiedSince
            | KnownRequestHeaderName::IfNoneMatch
            | KnownRequestHeaderName::KeepAlive
            | KnownRequestHeaderName::Origin
            | KnownRequestHeaderName::Pragma
            | KnownRequestHeaderName::ProxyConnection
            | KnownRequestHeaderName::Referer
            | KnownRequestHeaderName::SecWebSocketProtocol
            | KnownRequestHeaderName::Te
            | KnownRequestHeaderName::TransferEncoding
            | KnownRequestHeaderName::Upgrade
            | KnownRequestHeaderName::UserAgent => {},
        }
    }
}

fn is_grpc_content_type(value: &[u8]) -> bool {
    let media_type = value
        .split(|byte| *byte == b';')
        .next()
        .unwrap_or(value)
        .trim_ascii();
    let Some((kind, subtype)) = media_type.split_once(|&byte| byte == b'/') else {
        return false;
    };
    if !kind.eq_ignore_ascii_case(b"application") {
        return false;
    }
    if subtype.eq_ignore_ascii_case(b"grpc") {
        return true;
    }
    if !subtype_has_nonempty_extension(subtype, b"grpc+") {
        return false;
    }
    protocol_token_is_valid(subtype)
}

fn subtype_has_nonempty_extension(subtype: &[u8], prefix: &[u8]) -> bool {
    subtype.len() > prefix.len()
        && subtype
            .get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

/// Classify standard forwarding names and the underscore spellings accepted by
/// the HTTP field-name grammar. Underscore names are never consumable facts;
/// they are only recognized so proxy-header mode can remove them.
pub(crate) fn proxy_header_kind(name: RequestHeaderNameRef<'_>) -> Option<(ProxyHeaderKind, bool)> {
    match name {
        RequestHeaderNameRef::Known(KnownRequestHeaderName::Forwarded) => {
            Some((ProxyHeaderKind::Forwarded, true))
        },
        RequestHeaderNameRef::Known(KnownRequestHeaderName::XForwardedFor) => {
            Some((ProxyHeaderKind::For, true))
        },
        RequestHeaderNameRef::Known(KnownRequestHeaderName::XForwardedProto) => {
            Some((ProxyHeaderKind::Proto, true))
        },
        RequestHeaderNameRef::Known(KnownRequestHeaderName::XForwardedHost) => {
            Some((ProxyHeaderKind::Host, true))
        },
        RequestHeaderNameRef::Known(KnownRequestHeaderName::XForwardedPort) => {
            Some((ProxyHeaderKind::Port, true))
        },
        RequestHeaderNameRef::Known(KnownRequestHeaderName::XForwardedPrefix) => {
            Some((ProxyHeaderKind::Prefix, true))
        },
        RequestHeaderNameRef::Other("x_forwarded_for") => Some((ProxyHeaderKind::For, false)),
        RequestHeaderNameRef::Other("x_forwarded_proto") => Some((ProxyHeaderKind::Proto, false)),
        RequestHeaderNameRef::Other("x_forwarded_host") => Some((ProxyHeaderKind::Host, false)),
        RequestHeaderNameRef::Other("x_forwarded_port") => Some((ProxyHeaderKind::Port, false)),
        RequestHeaderNameRef::Other("x_forwarded_prefix") => Some((ProxyHeaderKind::Prefix, false)),
        RequestHeaderNameRef::Known(_) | RequestHeaderNameRef::Other(_) => None,
    }
}

fn websocket_key_is_syntactically_valid(value: &[u8]) -> bool {
    value.len() == WEBSOCKET_KEY_LEN
        && value
            .strip_suffix(b"==")
            .is_some_and(|head| head.iter().all(|byte| base64::is_base64(*byte)))
}

/// Parse one `Sec-WebSocket-Protocol` field value into `out`.
///
/// `own` is the only thing that differed between the HTTP/1 and HTTP/2 copies
/// of this loop: HTTP/2 slices the connection buffer the field already lives
/// in, while HTTP/1 copies because its parse buffer is reused for the next
/// request. Everything else — splitting, trimming, skipping empty items,
/// token validation, and poisoning the whole field on a bad token — was
/// duplicated, so a change to the token rules had to be made twice.
fn push_requested_subprotocols(
    value: &[u8],
    own: impl Fn(&[u8]) -> Bytes,
    out: &mut ParsedWebSocketRequestMeta,
) {
    let tokens = || {
        value
            .split(|&byte| byte == b',')
            .map(<[u8]>::trim_ascii)
            .filter(|item| !item.is_empty())
    };
    // Validated before the list is borrowed, so one bad token poisons the
    // field without leaving a half-appended list behind.
    if !tokens().all(protocol_token_is_valid) {
        out.requested_subprotocols = ParsedRequestedSubprotocols::Invalid;
        return;
    }
    let ParsedRequestedSubprotocols::Valid(requested) = &mut out.requested_subprotocols else {
        // An earlier field already poisoned this one.
        return;
    };
    for item in tokens() {
        requested.push(
            BytesStr::from_valid_token(own(item)).expect("subprotocol token was validated above"),
        );
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{
        ParsedWebSocketKey, ParsedWebSocketVersion, ProxyHeaderSlots, RequestContentLengthError,
        RequestHeaderMeta, websocket_key_is_syntactically_valid,
    };
    use crate::http::types::{BytesStr, KnownRequestHeaderName};
    use crate::websocket::{ParsedRequestedSubprotocols, RequestedSubprotocols};

    #[test]
    fn ordinary_header_metadata_stays_inline_without_a_rare_sidecar() {
        for length in [0, u64::MAX] {
            let mut meta = RequestHeaderMeta::default();
            assert_eq!(meta.content_length(), None);
            meta.record_content_length(length.to_string().as_bytes())
                .unwrap();
            meta.set_accepts_trailers();

            assert_eq!(meta.content_length(), Some(length));
            assert!(meta.accepts_trailers());
            assert!(meta.rare.is_none());
            assert!(meta.proxy_headers().is_none());
            assert!(meta.websocket().is_none());
        }
    }

    #[test]
    fn request_content_length_preserves_metadata_on_rejection() {
        let mut meta = RequestHeaderMeta::default();
        meta.set_accepts_trailers();
        let before = meta.clone();
        assert_eq!(
            meta.record_content_length(b"invalid"),
            Err(RequestContentLengthError::Malformed)
        );
        assert_eq!(meta, before);

        assert_eq!(meta.record_content_length(b"5, 05"), Ok(()));
        assert_eq!(meta.record_content_length(b"5"), Ok(()));
        assert_eq!(meta.content_length(), Some(5));
        let before = meta.clone();
        assert_eq!(
            meta.record_content_length(b"5, 6"),
            Err(RequestContentLengthError::Malformed)
        );
        assert_eq!(meta, before);
        assert_eq!(
            meta.record_content_length(b"6"),
            Err(RequestContentLengthError::Conflicting)
        );
        assert_eq!(meta, before);
    }

    #[test]
    fn content_type_classifies_native_grpc_without_a_sidecar() {
        for (content_type, expected) in [
            (Some(b"application/grpc".as_slice()), true),
            (Some(b"application/grpc+proto"), true),
            (Some(b"APPLICATION/GRPC"), true),
            (Some(b"APPLICATION/GRPC+PROTO"), true),
            (Some(b"application/grpc; charset=utf-8"), true),
            (Some(b"application/grpc+proto; charset=utf-8"), true),
            (Some(b"application/grpc-web"), false),
            (Some(b"application/grpc-web+proto"), false),
            (Some(b"application/grpc+"), false),
            (Some(b"application/grpc+proto/invalid"), false),
            (Some(b"application/connect+proto"), false),
            (Some(b"application/proto"), false),
            (None, false),
        ] {
            let mut meta = RequestHeaderMeta::default();
            if let Some(content_type) = content_type {
                meta.observe_known_header_slice(
                    KnownRequestHeaderName::ContentType,
                    content_type,
                    0,
                    false,
                );
            }

            assert_eq!(
                meta.is_grpc(),
                expected,
                "unexpected classification for {content_type:?}"
            );
            assert!(meta.rare.is_none());
        }
    }

    #[test]
    fn repeated_forwarded_is_poisoned_without_losing_first_presence() {
        let mut meta = RequestHeaderMeta::default();
        meta.observe_known_header(KnownRequestHeaderName::Forwarded, &Bytes::new(), 2, true);
        meta.observe_known_header(KnownRequestHeaderName::Forwarded, &Bytes::new(), 9, true);
        meta.observe_known_header(
            KnownRequestHeaderName::XForwardedProto,
            &Bytes::new(),
            4,
            true,
        );
        meta.observe_known_header(
            KnownRequestHeaderName::XForwardedProto,
            &Bytes::new(),
            7,
            true,
        );
        let slots = *meta.proxy_headers().expect("proxy metadata sidecar exists");

        assert_eq!(ProxyHeaderSlots::index(slots.forwarded.index()), Some(2));
        assert!(matches!(
            slots.forwarded,
            super::ForwardedSlot::Duplicate(_)
        ));
        assert_eq!(ProxyHeaderSlots::index(slots.x_forwarded_proto), Some(7));
    }

    #[test]
    fn untrusted_proxy_headers_do_not_allocate_the_rare_sidecar() {
        let mut meta = RequestHeaderMeta::default();
        meta.observe_known_header(
            KnownRequestHeaderName::XForwardedFor,
            &Bytes::from_static(b"198.51.100.9"),
            0,
            false,
        );

        assert!(meta.proxy_headers().is_none());
        assert!(meta.rare.is_none());
    }

    #[test]
    fn websocket_handshake_meta_parses_version_key_subprotocols_and_extensions() {
        let mut meta = RequestHeaderMeta::default();

        meta.observe_known_header(
            KnownRequestHeaderName::SecWebSocketVersion,
            &Bytes::from_static(b"13"),
            0,
            true,
        );
        meta.observe_known_header(
            KnownRequestHeaderName::SecWebSocketKey,
            &Bytes::from_static(b"dGhlIHNhbXBsZSBub25jZQ=="),
            1,
            true,
        );
        meta.observe_known_header(
            KnownRequestHeaderName::SecWebSocketProtocol,
            &Bytes::from_static(b"chat, superchat"),
            2,
            true,
        );
        meta.observe_known_header(
            KnownRequestHeaderName::SecWebSocketExtensions,
            &Bytes::from_static(b"permessage-deflate"),
            3,
            true,
        );

        let websocket = meta.websocket().expect("WebSocket metadata sidecar exists");
        assert_eq!(websocket.version, ParsedWebSocketVersion::Supported);
        assert_eq!(
            websocket.key,
            ParsedWebSocketKey::Valid(*b"dGhlIHNhbXBsZSBub25jZQ==")
        );
        let expected: RequestedSubprotocols = smallvec::smallvec![
            BytesStr::from_static("chat"),
            BytesStr::from_static("superchat"),
        ];
        assert_eq!(
            websocket.request.requested_subprotocols,
            ParsedRequestedSubprotocols::Valid(expected)
        );
        assert!(websocket.request.per_message_deflate);
    }

    #[rstest::rstest]
    #[case::rfc_example(b"dGhlIHNhbXBsZSBub25jZQ==".as_slice(), true)]
    #[case::standard_symbols(b"++++++++++++++++++++++==".as_slice(), true)]
    #[case::url_safe_hyphen(b"----------------------==".as_slice(), false)]
    #[case::url_safe_underscore(b"______________________==".as_slice(), false)]
    #[case::invalid_alphabet_byte(b"?GhlIHNhbXBsZSBub25jZQ==".as_slice(), false)]
    fn websocket_key_uses_the_standard_base64_alphabet(#[case] key: &[u8], #[case] expected: bool) {
        assert_eq!(websocket_key_is_syntactically_valid(key), expected);
    }

    #[rstest::rstest]
    #[case::malformed_then_valid(&Bytes::from_static(b"not-a-websocket-key"), &Bytes::from_static(b"dGhlIHNhbXBsZSBub25jZQ=="))]
    #[case::valid_then_malformed(&Bytes::from_static(b"dGhlIHNhbXBsZSBub25jZQ=="), &Bytes::from_static(b"not-a-websocket-key"))]
    #[case::duplicate_valid(&Bytes::from_static(b"dGhlIHNhbXBsZSBub25jZQ=="), &Bytes::from_static(b"dGhlIHNhbXBsZSBub25jZQ=="))]
    fn websocket_key_is_invalid_after_a_malformed_or_second_occurrence(
        #[case] first: &Bytes,
        #[case] second: &Bytes,
    ) {
        let mut meta = RequestHeaderMeta::default();
        meta.observe_known_header(KnownRequestHeaderName::SecWebSocketKey, first, 0, true);
        meta.observe_known_header(KnownRequestHeaderName::SecWebSocketKey, second, 1, true);
        assert_eq!(
            meta.websocket()
                .expect("key creates handshake metadata")
                .key,
            ParsedWebSocketKey::Invalid
        );
    }

    #[rstest::rstest]
    #[case::first_12_as_slice(b"12".as_slice(), b"13".as_slice())]
    #[case::first_13(b"13", b"12")]
    #[case::repeated_version_13(b"13", b"13")]
    fn websocket_version_is_duplicate_after_any_second_occurrence(
        #[case] first: &'static [u8],
        #[case] second: &'static [u8],
    ) {
        let mut meta = RequestHeaderMeta::default();
        meta.observe_known_header_slice(
            KnownRequestHeaderName::SecWebSocketVersion,
            first,
            0,
            true,
        );
        meta.observe_known_header_slice(
            KnownRequestHeaderName::SecWebSocketVersion,
            second,
            1,
            true,
        );
        assert_eq!(
            meta.websocket()
                .expect("version creates handshake metadata")
                .version,
            ParsedWebSocketVersion::Duplicate
        );
    }
}
