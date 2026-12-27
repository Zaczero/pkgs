use std::num::NonZeroUsize;

use bytes::{Bytes, BytesMut};
use http::Method;

use crate::error::{ErrorExt as _, H2CornError, H2Error};
use crate::h2::frame::{self, ErrorCode, RawFrame, StreamId};
use crate::hpack::{DecodeBlockError, Decoder, DecoderError, HpackField};
use crate::http::header::{
    request_authority_is_valid, request_scheme_is_valid, trailer_field_name_is_forbidden,
};
use crate::http::header_meta::{RequestContentLengthError, RequestHeaderMeta};
use crate::http::header_value::header_value_is_valid;
use crate::http::types::{
    BytesStr, HeaderIndex, HttpStatusCode, HttpVersion, KnownRequestHeaderName, ParsedAuthority,
    Protocol, RequestHead, RequestHeaderName, RequestHeaderValue, RequestHeaders, RequestTarget,
    parse_request_method, status_code,
};

/// The two octets RFC 9113 8.2.3 names for rejoining split `cookie` lines.
const COOKIE_LINE_SEPARATOR: &[u8] = b"; ";

#[derive(Clone, Copy, Debug)]
pub(super) struct HeaderLimits {
    pub(super) max_list_size: Option<NonZeroUsize>,
    pub(super) max_fields: Option<NonZeroUsize>,
}

impl HeaderLimits {
    pub(super) const fn new(
        max_list_size: Option<NonZeroUsize>,
        max_fields: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            max_list_size,
            max_fields,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct HeaderBudget {
    limits: HeaderLimits,
    list_size: usize,
    fields: usize,
}

impl HeaderBudget {
    const fn new(limits: HeaderLimits) -> Self {
        Self {
            limits,
            list_size: 0,
            fields: 0,
        }
    }

    /// Charge decoded-list size and, for regular fields, the field count.
    ///
    /// Pseudo-headers are sized into the list budget but do not consume the
    /// regular-field count (see `limit_request_fields`).
    fn account(&mut self, field: &HpackField) -> Result<(), RequestHeadError> {
        if !field.name().starts_with(b":") {
            self.account_field()?;
        }
        if let Some(max_header_list_size) = self.limits.max_list_size {
            let admitted = self
                .list_size
                .checked_add(field.table_size())
                .filter(|&size| size <= max_header_list_size.get());
            let Some(size) = admitted else {
                return Err(RequestHeadError::reject(
                    status_code::REQUEST_HEADER_FIELDS_TOO_LARGE,
                ));
            };
            self.list_size = size;
        }
        Ok(())
    }

    const fn account_field(&mut self) -> Result<(), RequestHeadError> {
        if let Some(max_fields) = self.limits.max_fields {
            let fields = match self.fields.checked_add(1) {
                Some(fields) if fields <= max_fields.get() => fields,
                _ => {
                    return Err(RequestHeadError::reject(
                        status_code::REQUEST_HEADER_FIELDS_TOO_LARGE,
                    ));
                },
            };
            self.fields = fields;
        }
        Ok(())
    }
}

/// What a HEADERS/CONTINUATION sequence becomes once the compressed block is
/// complete. Classification is fixed at the first fragment so CONTINUATION
/// never reinterprets the owner.
#[derive(Clone, Copy, Debug)]
pub(super) enum HeaderBlockTarget {
    RequestHead { end_stream: bool },
    Trailers { end_stream: bool },
    RejectedNew { error_code: ErrorCode },
    RejectedTracked { error_code: ErrorCode },
}

/// One in-flight header block, owned from the first fragment through HPACK
/// consumption — request head, trailers, or a stream that will be reset after
/// the block is fully decoded.
#[derive(Debug)]
pub(super) struct PendingHeaderBlock {
    pub stream_id: StreamId,
    pub target: HeaderBlockTarget,
    pub block: BytesMut,
}

pub(super) struct HeaderBlockFragment {
    pub block: Bytes,
    pub end_headers: bool,
    pub end_stream: bool,
}

#[derive(Debug)]
pub(super) enum RequestHeadError {
    Connection {
        error_code: ErrorCode,
        error: H2Error,
    },
    Reject {
        status: HttpStatusCode,
    },
    Stream {
        error_code: ErrorCode,
        error: H2Error,
    },
}

impl RequestHeadError {
    const fn compression(error: H2Error) -> Self {
        Self::Connection {
            error_code: ErrorCode::COMPRESSION_ERROR,
            error,
        }
    }

    pub(super) const fn stream_protocol(error: H2Error) -> Self {
        Self::Stream {
            error_code: ErrorCode::PROTOCOL_ERROR,
            error,
        }
    }

    pub(super) const fn reject(status: HttpStatusCode) -> Self {
        Self::Reject { status }
    }
}

/// Connection-specific rules for interpreting request fields after HPACK.
#[derive(Clone, Copy)]
pub(super) struct RequestHeadOptions {
    /// TLS forces `:scheme` to `https`; plaintext keeps the peer value.
    pub(super) force_https: bool,
    pub(super) collect_proxy_headers: bool,
    pub(super) extended_connect: bool,
}

struct RequestHeadBuilder {
    method: Option<Method>,
    scheme: Option<BytesStr>,
    authority: Option<ParsedAuthority>,
    path: Option<Bytes>,
    protocol: Option<Protocol>,
    regular_headers: Vec<(RequestHeaderName, RequestHeaderValue)>,
    section: HeaderSection,
    host_header_index: Option<HeaderIndex>,
    cookie: Option<CookieMerge>,
    budget: HeaderBudget,
    header_meta: RequestHeaderMeta,
    options: RequestHeadOptions,
}

/// Where the request's `cookie` value is being assembled.
///
/// A client may split `cookie` across field lines for HPACK efficiency, and
/// RFC 9113 8.2.3 requires the pieces to be rejoined before the request
/// reaches a generic HTTP application. Rejoining in place keeps every
/// recorded header index valid, which removing the extra lines would not.
struct CookieMerge {
    /// The slot holding the first `cookie` line, and the joined value's home.
    index: HeaderIndex,
    /// Stays `None` until a second line arrives, so the overwhelmingly common
    /// single-`cookie` request allocates nothing and copies nothing.
    joined: Option<BytesMut>,
}

/// A regular HTTP/2 field after the syntax shared by request heads and
/// trailers has been accepted. Head-specific metadata is deliberately added
/// only after this boundary, so a trailer cannot accidentally affect routing
/// or request framing.
struct ValidatedH2RegularField {
    name: BytesStr,
    value: Bytes,
    known_name: Option<KnownRequestHeaderName>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum HeaderSection {
    #[default]
    Pseudo,
    Regular,
}

impl RequestHeadBuilder {
    fn new(limits: HeaderLimits, options: RequestHeadOptions) -> Self {
        Self {
            method: None,
            scheme: None,
            authority: None,
            path: None,
            protocol: None,
            regular_headers: Vec::with_capacity(16),
            section: HeaderSection::default(),
            host_header_index: None,
            cookie: None,
            budget: HeaderBudget::new(limits),
            header_meta: RequestHeaderMeta::default(),
            options,
        }
    }

    /// Semantic ingress for decoded HPACK fields.
    ///
    /// Budgets are charged from raw `table_size` before any HTTP validation so
    /// list accounting tracks the same octets the peer spent. Malformed fields
    /// become stream `PROTOCOL_ERROR`; configured header-budget rejection is
    /// the existing 431 response path.
    fn push(&mut self, field: HpackField) -> Result<(), RequestHeadError> {
        self.budget.account(&field)?;

        let (name, value) = field.into_parts();
        if let Some(pseudo) = name.as_ref().strip_prefix(b":") {
            return self.push_pseudo(pseudo, value);
        }

        self.section = HeaderSection::Regular;
        let field =
            validate_regular_h2_field(name, value).map_err(RequestHeadError::stream_protocol)?;
        self.push_regular_header(field)
            .map_err(RequestHeadError::stream_protocol)
    }

    fn push_pseudo(&mut self, pseudo: &[u8], value: Bytes) -> Result<(), RequestHeadError> {
        if !header_value_is_valid(value.as_ref())
            || value
                .first()
                .is_some_and(|byte| matches!(*byte, b' ' | b'\t'))
            || value
                .last()
                .is_some_and(|byte| matches!(*byte, b' ' | b'\t'))
        {
            return Err(RequestHeadError::stream_protocol(
                H2Error::InvalidRequestPseudoField,
            ));
        }
        match pseudo {
            b"method" => {
                let method = parse_request_method(&value).map_err(|_| {
                    RequestHeadError::stream_protocol(H2Error::InvalidRequestMethod)
                })?;
                push_request_pseudo(&mut self.method, self.section, method)
                    .map_err(RequestHeadError::stream_protocol)
            },
            b"scheme" => {
                let value = BytesStr::from_valid_scheme(value).ok_or_else(|| {
                    RequestHeadError::stream_protocol(H2Error::InvalidRequestScheme)
                })?;
                push_request_pseudo(&mut self.scheme, self.section, value)
                    .map_err(RequestHeadError::stream_protocol)
            },
            b"authority" => {
                let value = ParsedAuthority::parse(value).ok_or_else(|| {
                    RequestHeadError::stream_protocol(H2Error::InvalidRequestAuthority)
                })?;
                push_request_pseudo(&mut self.authority, self.section, value)
                    .map_err(RequestHeadError::stream_protocol)
            },
            b"path" => push_request_pseudo(&mut self.path, self.section, value)
                .map_err(RequestHeadError::stream_protocol),
            // RFC 8441 §3: without the advertised setting this is an unknown pseudo-field.
            b"protocol" if self.options.extended_connect => {
                let value = Protocol::from_valid_token(value).ok_or_else(|| {
                    RequestHeadError::stream_protocol(H2Error::InvalidRequestPseudoField)
                })?;
                push_request_pseudo(&mut self.protocol, self.section, value)
                    .map_err(RequestHeadError::stream_protocol)
            },
            // `:status` and unknown pseudos are malformed on requests.
            _ => Err(RequestHeadError::stream_protocol(
                H2Error::InvalidRequestPseudoField,
            )),
        }
    }

    fn push_regular_header(&mut self, field: ValidatedH2RegularField) -> Result<(), H2Error> {
        let ValidatedH2RegularField {
            name,
            value,
            known_name,
        } = field;
        let value_bytes = value.as_ref();

        match known_name {
            Some(KnownRequestHeaderName::Host) if !request_authority_is_valid(value_bytes) => {
                return Err(H2Error::InvalidRequestHost);
            },
            Some(KnownRequestHeaderName::Te) => {
                self.header_meta.set_accepts_trailers();
            },
            Some(KnownRequestHeaderName::ContentLength) => {
                use RequestContentLengthError::{Conflicting, Malformed};
                self.header_meta
                    .record_content_length(value_bytes)
                    .map_err(|error| match error {
                        Malformed => H2Error::InvalidRequestContentLength,
                        Conflicting => H2Error::ConflictingRequestContentLength,
                    })?;
            },
            // RFC 9113 8.2.3: multiple `cookie` field lines MUST reach the
            // application as one `"; "`-joined value. Without this, anything
            // that resolves a header by first match — Starlette's
            // `Request.cookies` does — sees a single cookie over HTTP/2 and
            // every cookie over HTTP/1.1, from the same browser.
            //
            // Appending to an accumulator rather than re-joining the pair each
            // time keeps this linear: `limit_request_fields` documents 0 as
            // "no limit", so the number of lines is peer-controlled.
            Some(KnownRequestHeaderName::Cookie) => {
                if let Some(merge) = self.cookie.take() {
                    let index = merge.index;
                    let mut joined = match merge.joined {
                        Some(joined) => joined,
                        None => BytesMut::from(
                            self.regular_headers
                                .get(index.as_inner())
                                .expect("recorded cookie index must exist")
                                .1
                                .as_bytes(),
                        ),
                    };
                    joined.extend_from_slice(COOKIE_LINE_SEPARATOR);
                    joined.extend_from_slice(value_bytes);
                    self.cookie = Some(CookieMerge {
                        index,
                        joined: Some(joined),
                    });
                    return Ok(());
                }
                self.cookie = Some(CookieMerge {
                    index: HeaderIndex::new(self.regular_headers.len())
                        .expect("materialized header index fits isize"),
                    joined: None,
                });
            },
            _ => {},
        }
        if let Some(known_name) = known_name {
            self.header_meta.observe_known_header(
                known_name,
                &value,
                self.regular_headers.len(),
                self.options.collect_proxy_headers,
            );
        }
        if known_name == Some(KnownRequestHeaderName::Host) {
            if self.host_header_index.is_some() {
                return Err(H2Error::DuplicateRequestHost);
            }
            self.host_header_index = Some(
                HeaderIndex::new(self.regular_headers.len())
                    .expect("materialized header index fits isize"),
            );
        }
        let name = known_name.map_or(RequestHeaderName::Other(name), RequestHeaderName::Known);
        let value = RequestHeaderValue::from_h2_validated(value);
        self.regular_headers.push((name, value));
        Ok(())
    }

    /// Write the joined `cookie` value back into the slot its first line took.
    fn settle_cookie(&mut self) {
        if let Some(CookieMerge {
            index,
            joined: Some(joined),
        }) = self.cookie.take()
        {
            let (_, value) = self
                .regular_headers
                .get_mut(index.as_inner())
                .expect("recorded cookie index must exist");
            *value = RequestHeaderValue::from_h2_validated(joined.freeze());
        }
    }

    fn finish(mut self) -> Result<RequestHead, H2Error> {
        let method = self.method.take().ok_or(H2Error::MissingRequestMethod)?;

        self.settle_cookie();

        // RFC 9113 8.3.1: a Host header that disagrees with :authority makes
        // the request malformed. This runs before the target below takes the
        // authority, so CONNECT and extended CONNECT are covered too.
        if let (Some(authority), Some(host_header_index)) =
            (&self.authority, self.host_header_index)
            && !self
                .regular_headers
                .get(host_header_index.as_inner())
                .expect("recorded host index must exist")
                .1
                .as_bytes()
                .eq_ignore_ascii_case(authority.as_bytes())
        {
            return Err(H2Error::ConflictingRequestAuthority);
        }

        let target = match (method == Method::CONNECT, self.protocol.take()) {
            (false, None) => {
                let scheme = self.scheme.take().ok_or(H2Error::MissingRequestScheme)?;
                let path = self.path.take().ok_or(H2Error::MissingRequestPath)?;
                let scheme = self.resolve_scheme(scheme);
                debug_assert!(request_scheme_is_valid(scheme.as_ref()));
                let path =
                    BytesStr::from_valid_path(&method, path).ok_or(H2Error::InvalidRequestPath)?;
                RequestTarget::normal(scheme, path)
            },
            (false, Some(_)) => return Err(H2Error::ProtocolOnNonConnect),
            (true, None) => {
                if self.scheme.is_some() || self.path.is_some() {
                    return Err(H2Error::ConnectWithSchemeOrPath);
                }
                let authority = self
                    .authority
                    .take()
                    .ok_or(H2Error::MissingConnectAuthority)?;
                RequestTarget::connect(
                    authority
                        .into_connect()
                        .ok_or(H2Error::InvalidConnectAuthority)?,
                )
            },
            (true, Some(protocol)) => {
                let scheme = self.scheme.take().ok_or(H2Error::MissingRequestScheme)?;
                let path = self.path.take().ok_or(H2Error::MissingRequestPath)?;
                let scheme = self.resolve_scheme(scheme);
                let authority = self
                    .authority
                    .take()
                    .ok_or(H2Error::MissingConnectAuthority)?;
                debug_assert!(request_scheme_is_valid(scheme.as_ref()));
                let path =
                    BytesStr::from_valid_path(&method, path).ok_or(H2Error::InvalidRequestPath)?;
                RequestTarget::extended_connect(authority.into_authority(), protocol, scheme, path)
            },
        };

        if self.host_header_index.is_none() {
            let host = self
                .authority
                .take()
                .map(ParsedAuthority::into_authority)
                .map(|authority| {
                    RequestHeaderValue::from_h2_validated(authority.into_bytes_str().into_inner())
                })
                .or_else(|| {
                    target.authority().map(|authority| {
                        RequestHeaderValue::from_h2_validated(
                            authority.clone().into_bytes_str().into_inner(),
                        )
                    })
                });
            if let Some(host) = host {
                if self.regular_headers.is_empty() {
                    self.regular_headers.reserve(1);
                }
                self.regular_headers
                    .push((KnownRequestHeaderName::Host.into(), host));
            }
        }

        Ok(RequestHead {
            http_version: HttpVersion::Http2,
            method,
            target,
            headers: RequestHeaders::from_h2(self.regular_headers),
            header_meta: self.header_meta,
        })
    }

    fn resolve_scheme(&self, scheme: BytesStr) -> BytesStr {
        if self.options.force_https {
            BytesStr::from_static("https")
        } else {
            scheme
        }
    }
}

fn validate_regular_h2_field(
    name: Bytes,
    value: Bytes,
) -> Result<ValidatedH2RegularField, H2Error> {
    // Generated names are grammar-proven lower-case HTTP tokens. Try that
    // exact classification before scanning the generic-name path; unknown
    // names, including every upper-case spelling, still require the full H2
    // lower-case validation below.
    let Some((known_name, name)) = BytesStr::from_valid_h2_header_name(name) else {
        return Err(H2Error::InvalidRequestField);
    };
    if !header_value_is_valid(value.as_ref())
        || value
            .first()
            .is_some_and(|byte| matches!(*byte, b' ' | b'\t'))
        || value
            .last()
            .is_some_and(|byte| matches!(*byte, b' ' | b'\t'))
    {
        return Err(H2Error::InvalidRequestField);
    }
    match known_name {
        Some(
            KnownRequestHeaderName::Connection
            | KnownRequestHeaderName::ProxyConnection
            | KnownRequestHeaderName::KeepAlive
            | KnownRequestHeaderName::TransferEncoding
            | KnownRequestHeaderName::Upgrade,
        ) => return Err(H2Error::InvalidRequestField),
        Some(KnownRequestHeaderName::Te) if !value.as_ref().eq_ignore_ascii_case(b"trailers") => {
            return Err(H2Error::InvalidRequestField);
        },
        _ => {},
    }
    Ok(ValidatedH2RegularField {
        name,
        value,
        known_name,
    })
}

fn push_request_pseudo<T>(
    slot: &mut Option<T>,
    section: HeaderSection,
    value: T,
) -> Result<(), H2Error> {
    if section != HeaderSection::Pseudo {
        return Err(H2Error::RequestPseudoFieldAfterRegularField);
    }
    if slot.is_some() {
        return Err(H2Error::DuplicateRequestPseudoField);
    }
    *slot = Some(value);
    Ok(())
}

pub(super) fn parse_header_block_fragment(
    frame: RawFrame,
) -> Result<HeaderBlockFragment, H2CornError> {
    let header = frame.header;
    let payload = frame.payload;
    let mut block = payload.as_ref();
    let padded = header.flags.contains(frame::FrameFlags::PADDED);
    let priority = header.flags.contains(frame::FrameFlags::PRIORITY);

    let pad_len = if padded {
        let Some(&pad_len) = block.split_off_first() else {
            return H2Error::HeadersPaddedMissingPadLength.err();
        };
        usize::from(pad_len)
    } else {
        0
    };

    if priority && block.split_off(..5).is_none() {
        return H2Error::HeadersPriorityTooShort.err();
    }

    let Some(block_len) = block.len().checked_sub(pad_len) else {
        return H2Error::HeadersPaddingExceedsPayload.err();
    };
    let block = if block_len == payload.len() {
        payload
    } else {
        payload.slice_ref(block.split_at(block_len).0)
    };

    Ok(HeaderBlockFragment {
        block,
        end_headers: header.flags.contains(frame::FrameFlags::END_HEADERS),
        end_stream: header.flags.contains(frame::FrameFlags::END_STREAM),
    })
}

pub(super) fn resolve_request_head(
    end_stream: bool,
    decoded: Result<RequestHead, RequestHeadError>,
) -> Result<RequestHead, RequestHeadError> {
    let request = decoded?;
    if end_stream
        && request
            .content_length()
            .is_some_and(|content_length| content_length != 0)
    {
        return Err(RequestHeadError::stream_protocol(
            H2Error::RequestContentLengthMismatch,
        ));
    }
    Ok(request)
}

pub(super) fn decode_request_head(
    decoder: &mut Decoder,
    block: Bytes,
    limits: HeaderLimits,
    options: RequestHeadOptions,
) -> Result<RequestHead, RequestHeadError> {
    let mut builder = RequestHeadBuilder::new(limits, options);
    let mut bytes = block;
    match decoder.decode_block(&mut bytes, |field| builder.push(field)) {
        Ok(()) => {},
        Err(DecodeBlockError::Compression(err)) => return Err(map_hpack_error(err)),
        Err(DecodeBlockError::Rejected(err)) => return Err(err),
    }

    builder.finish().map_err(RequestHeadError::stream_protocol)
}

pub(super) fn decode_trailer_block(
    decoder: &mut Decoder,
    block: Bytes,
    limits: HeaderLimits,
) -> Result<(), RequestHeadError> {
    let mut budget = HeaderBudget::new(limits);
    let mut bytes = block;
    match decoder.decode_block(&mut bytes, |field| {
        if field.name().starts_with(b":") {
            return Err(RequestHeadError::stream_protocol(
                H2Error::PseudoFieldInTrailers,
            ));
        }
        budget.account(&field)?;
        let (name, value) = field.into_parts();
        let field =
            validate_regular_h2_field(name, value).map_err(RequestHeadError::stream_protocol)?;
        if trailer_field_name_is_forbidden(field.name.as_ref()) {
            return Err(RequestHeadError::stream_protocol(
                H2Error::ForbiddenTrailerField,
            ));
        }
        Ok(())
    }) {
        Ok(()) => Ok(()),
        Err(DecodeBlockError::Compression(err)) => Err(map_hpack_error(err)),
        Err(DecodeBlockError::Rejected(err)) => Err(err),
    }
}

/// Consume a block whose stream is already rejected: keep the dynamic table
/// aligned with the peer without applying request or trailer semantics.
pub(super) fn decode_discarded_header_block(
    decoder: &mut Decoder,
    block: Bytes,
) -> Result<(), DecoderError> {
    let mut bytes = block;
    match decoder.decode_block(&mut bytes, |_| Ok::<(), std::convert::Infallible>(())) {
        Ok(()) => Ok(()),
        Err(DecodeBlockError::Compression(err)) => Err(err),
        Err(DecodeBlockError::Rejected(never)) => match never {},
    }
}

fn map_hpack_error(err: DecoderError) -> RequestHeadError {
    RequestHeadError::compression(err.into())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use bytes::{Bytes, BytesMut};
    use http::Method;

    use super::{
        HeaderLimits, RequestHeadError, RequestHeadOptions, decode_request_head,
        decode_trailer_block,
    };
    use crate::error::H2Error;
    use crate::h2::frame::ErrorCode;
    use crate::hpack::{DecodeBlockError, Decoder, DecoderError, Encoder, HpackField};
    use crate::http::header_meta::ProxyHeaderSlots;
    use crate::http::types::{
        KnownRequestHeaderName, RequestAuthority, RequestHeaderNameRef, status_code,
    };

    const DIRECT_HTTP: RequestHeadOptions = RequestHeadOptions {
        force_https: false,
        collect_proxy_headers: false,
        extended_connect: true,
    };

    fn encode_request_block(headers: &[(&[u8], &[u8])]) -> Bytes {
        let mut encoder = Encoder::new();
        let mut block = BytesMut::new();
        encoder.begin_block(&mut block);
        for (name, value) in headers {
            encoder.encode_field_bytes(name, value, &mut block);
        }
        block.freeze()
    }

    #[rstest::rstest]
    #[case::flags_0x05(0x05, &b"\x82"[..], &b"\x82"[..])]
    #[case::flags_0x0d(0x0D, &b"\x02\x82\0\0"[..], &b"\x82"[..])]
    #[case::flags_0x2d(0x2D, &b"\x02\0\0\0\x01\x10\x82\0\0"[..], &b"\x82"[..])]
    #[case::priority_and_two_pad_bytes_no_fragment(0x2D, &b"\x02\0\0\0\x01\x10\0\0"[..], &b""[..])]
    #[case::zero_padding_no_fragment(0x0D, &b"\0"[..], &b""[..])]
    fn header_fragment_excludes_priority_and_padding_at_empty_and_nonempty_boundaries(
        #[case] flags: u8,
        #[case] payload: &'static [u8],
        #[case] expected: &[u8],
    ) {
        use crate::h2::frame::{FrameFlags, FrameHeader, FrameType, RawFrame, StreamId};
        let fragment = super::parse_header_block_fragment(RawFrame {
            header: FrameHeader {
                frame_type: FrameType::HEADERS,
                flags: FrameFlags::from_bits_retain(flags),
                stream_id: StreamId::new(1),
            },
            payload: Bytes::from_static(payload),
        })
        .unwrap();
        assert_eq!(fragment.block.as_ref(), expected);
        assert!(fragment.end_headers);
        assert!(fragment.end_stream);
    }

    #[rstest::rstest]
    #[case::flags_0x08(0x08, &b""[..], H2Error::HeadersPaddedMissingPadLength)]
    #[case::flags_0x20(0x20, &b"\0\0\0\0"[..], H2Error::HeadersPriorityTooShort)]
    #[case::flags_0x28(0x28, &b"\0\0\0\0\0"[..], H2Error::HeadersPriorityTooShort)]
    #[case::pad_length_exceeds_remaining_payload(0x08, &b"\x01"[..], H2Error::HeadersPaddingExceedsPayload)]
    #[case::pad_length_exceeds_payload_after_priority(0x28, &b"\x01\0\0\0\x01\x10"[..], H2Error::HeadersPaddingExceedsPayload)]
    fn header_fragment_rejects_truncated_prefixes_and_excess_padding(
        #[case] flags: u8,
        #[case] payload: &'static [u8],
        #[case] expected: H2Error,
    ) {
        use crate::error::ErrorKind;
        use crate::h2::frame::{FrameFlags, FrameHeader, FrameType, RawFrame, StreamId};
        let result = super::parse_header_block_fragment(RawFrame {
            header: FrameHeader {
                frame_type: FrameType::HEADERS,
                flags: FrameFlags::from_bits_retain(flags),
                stream_id: StreamId::new(1),
            },
            payload: Bytes::from_static(payload),
        });
        let Err(error) = result else {
            panic!("malformed HEADERS fragment was accepted");
        };
        let ErrorKind::H2(actual) = error.kind() else {
            panic!("expected HTTP/2 protocol error, got {error:?}");
        };
        assert_eq!(
            std::mem::discriminant(actual),
            std::mem::discriminant(&expected)
        );
    }

    #[test]
    fn header_list_limit_counts_rfc_overhead() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"x0", b"1"),
            (b"x1", b"1"),
            (b"x2", b"1"),
            (b"x3", b"1"),
            (b"x4", b"1"),
            (b"x5", b"1"),
            (b"x6", b"1"),
            (b"x7", b"1"),
            (b"x8", b"1"),
            (b"x9", b"1"),
        ]);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(NonZeroUsize::new(90), None),
            DIRECT_HTTP,
        );

        assert!(matches!(
            result,
            Err(RequestHeadError::Reject {
                status: status_code::REQUEST_HEADER_FIELDS_TOO_LARGE,
            })
        ));
    }

    #[test]
    fn synthesized_host_is_not_counted_against_received_limit() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
        ]);
        let exact_received_size = HpackField::from_static(b":method", b"GET").table_size()
            + HpackField::from_static(b":scheme", b"http").table_size()
            + HpackField::from_static(b":authority", b"example.com").table_size()
            + HpackField::from_static(b":path", b"/").table_size();

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(NonZeroUsize::new(exact_received_size), None),
            DIRECT_HTTP,
        )
        .expect("received header list size should ignore synthesized host");

        assert_eq!(request.headers.len(), 1);
        let host = request.headers.get(0).expect("synthesized host exists");
        assert_eq!(
            host.name(),
            RequestHeaderNameRef::Known(KnownRequestHeaderName::Host)
        );
        assert_eq!(host.value(), b"example.com");
    }

    #[test]
    fn split_cookie_lines_are_rejoined_into_one_field() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"cookie", b"a=1"),
            (b"cookie", b"b=2"),
            (b"cookie", b"c=3"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        )
        .expect("valid HTTP/2 request should decode");

        let cookies: Vec<&[u8]> = request
            .headers
            .iter()
            .filter(|header| {
                header.name() == RequestHeaderNameRef::Known(KnownRequestHeaderName::Cookie)
            })
            .map(crate::http::types::RequestHeaderRef::value)
            .collect();
        assert_eq!(cookies, vec![b"a=1; b=2; c=3".as_slice()]);
    }

    #[test]
    fn a_single_cookie_line_is_untouched() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"cookie", b"a=1; b=2"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        )
        .expect("valid HTTP/2 request should decode");

        let cookie = request
            .headers
            .iter()
            .find(|header| {
                header.name() == RequestHeaderNameRef::Known(KnownRequestHeaderName::Cookie)
            })
            .expect("the cookie header survives");
        assert_eq!(cookie.value(), b"a=1; b=2");
    }

    /// Rejoining happens in the first `cookie` slot precisely so that the
    /// one-based indices recorded for proxy headers keep pointing at the field
    /// they were recorded for. Removing the extra lines would shift them.
    #[test]
    fn rejoining_cookies_leaves_later_recorded_header_indices_valid() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"cookie", b"a=1"),
            (b"cookie", b"b=2"),
            (b"x-forwarded-for", b"198.51.100.9"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            RequestHeadOptions {
                collect_proxy_headers: true,
                ..DIRECT_HTTP
            },
        )
        .expect("valid HTTP/2 request should decode");

        let slots = request
            .header_meta
            .proxy_headers()
            .expect("the forwarded slot was recorded");
        let index =
            ProxyHeaderSlots::index(slots.x_forwarded_for).expect("x-forwarded-for was recorded");
        assert_eq!(
            request
                .headers
                .get(index)
                .expect("the recorded index resolves")
                .value(),
            b"198.51.100.9"
        );
    }

    #[test]
    fn secure_connection_overrides_http2_scheme() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            RequestHeadOptions {
                force_https: true,
                ..DIRECT_HTTP
            },
        )
        .expect("valid HTTP/2 request should decode");

        assert_eq!(request.scheme_str(), "https");
    }

    #[test]
    fn cleartext_connection_preserves_http2_scheme() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"https"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        )
        .expect("valid HTTP/2 request should decode");

        assert_eq!(request.scheme_str(), "https");
    }

    #[test]
    fn untrusted_proxy_header_stays_in_h2_request_headers_without_proxy_metadata() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"x-forwarded-for", b"198.51.100.9"),
        ]);
        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        )
        .expect("valid HTTP/2 request should decode");

        assert!(
            request
                .headers
                .iter()
                .any(|header| header.value() == b"198.51.100.9")
        );
        assert!(request.header_meta.proxy_headers().is_none());
    }

    #[test]
    fn header_field_limit_counts_regular_fields_only() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"x0", b"1"),
            (b"x1", b"1"),
        ]);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, NonZeroUsize::new(1)),
            DIRECT_HTTP,
        );

        assert!(matches!(
            result,
            Err(RequestHeadError::Reject {
                status: status_code::REQUEST_HEADER_FIELDS_TOO_LARGE,
            })
        ));
    }

    /// RFC 9113 8.3.1 — the check must cover CONNECT, whose target consumes
    /// the authority. A proxy that routes on `:authority` while the
    /// application trusts `Host` must never see the two disagree.
    #[rstest::rstest]
    #[case::classic(&[])]
    #[case::extended(&[(b":protocol".as_slice(), b"websocket".as_slice())])]
    fn connect_rejects_host_disagreeing_with_authority(#[case] extra: &[(&[u8], &[u8])]) {
        let mut headers: Vec<(&[u8], &[u8])> =
            vec![(b":method", b"CONNECT"), (b":authority", b"example.com")];
        if !extra.is_empty() {
            headers.extend_from_slice(&[(b":scheme", b"https"), (b":path", b"/chat")]);
            headers.extend_from_slice(extra);
        }
        headers.push((b"host", b"attacker.example"));
        let block = encode_request_block(&headers);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            RequestHeadOptions {
                force_https: true,
                ..DIRECT_HTTP
            },
        );

        assert!(
            matches!(
                result,
                Err(RequestHeadError::Stream {
                    error: H2Error::ConflictingRequestAuthority,
                    ..
                })
            ),
            "CONNECT with a mismatched Host must be a stream protocol error, \
             got {result:?}"
        );
    }

    #[test]
    fn connect_keeps_authority_error_precedence() {
        let check = |fields: &[(&[u8], &[u8])], expected| {
            let mut decoder = Decoder::new(4096);
            let result = decode_request_head(
                &mut decoder,
                encode_request_block(fields),
                HeaderLimits::new(None, None),
                DIRECT_HTTP,
            );
            assert!(
                matches!(&result, Err(RequestHeadError::Stream {
                error_code: ErrorCode::PROTOCOL_ERROR,
                error,
            }) if std::mem::discriminant(error) == std::mem::discriminant(&expected)),
                "{result:?}"
            );
        };
        check(
            &[
                (b":method", b"CONNECT"),
                (b":authority", b"example.com:443"),
                (b":authority", b"example.com:bad"),
            ],
            H2Error::InvalidRequestAuthority,
        );
        check(
            &[
                (b":method", b"CONNECT"),
                (b":authority", b"example.com:443"),
                (b":authority", b"example.com"),
            ],
            H2Error::DuplicateRequestPseudoField,
        );
        check(
            &[
                (b":method", b"CONNECT"),
                (b":authority", b"[::1]"),
                (b":scheme", b"https"),
            ],
            H2Error::ConnectWithSchemeOrPath,
        );
        check(
            &[
                (b":method", b"CONNECT"),
                (b":authority", b"[::1]"),
                (b"host", b"example.com"),
            ],
            H2Error::ConflictingRequestAuthority,
        );
        check(
            &[(b":method", b"CONNECT"), (b":authority", b"[::1]")],
            H2Error::InvalidConnectAuthority,
        );
    }

    #[test]
    fn connect_keeps_authority_port_syntax() {
        for (fields, expected) in [
            (
                &[
                    (b":method".as_slice(), b"CONNECT".as_slice()),
                    (b":authority", b"[::1]:99999"),
                ][..],
                "[::1]:99999",
            ),
            (
                &[
                    (b":method".as_slice(), b"CONNECT".as_slice()),
                    (b":authority", b"[::1]"),
                    (b":scheme", b"https"),
                    (b":path", b"/chat"),
                    (b":protocol", b"websocket"),
                ][..],
                "[::1]",
            ),
        ] {
            let mut decoder = Decoder::new(4096);
            let request = decode_request_head(
                &mut decoder,
                encode_request_block(fields),
                HeaderLimits::new(None, None),
                DIRECT_HTTP,
            )
            .expect("valid CONNECT authority");
            assert_eq!(
                request.target.authority().map(RequestAuthority::as_str),
                Some(expected)
            );
        }
    }

    #[test]
    fn connect_accepts_host_matching_authority() {
        let block = encode_request_block(&[
            (b":method", b"CONNECT"),
            (b":authority", b"example.com:443"),
            (b"host", b"EXAMPLE.com:443"),
        ]);

        let mut decoder = Decoder::new(4096);
        let request = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            RequestHeadOptions {
                force_https: true,
                ..DIRECT_HTTP
            },
        )
        .expect("a matching Host is a valid CONNECT request");

        assert_eq!(request.method, Method::CONNECT);
    }

    #[test]
    fn trailer_field_limit_rejects_excess_fields() {
        let block = encode_request_block(&[(b"x0", b"1"), (b"x1", b"1")]);

        let mut decoder = Decoder::new(4096);
        let result = decode_trailer_block(
            &mut decoder,
            block,
            HeaderLimits::new(None, NonZeroUsize::new(1)),
        );

        assert!(matches!(
            result,
            Err(RequestHeadError::Reject {
                status: status_code::REQUEST_HEADER_FIELDS_TOO_LARGE,
            })
        ));
    }

    #[test]
    fn repeated_content_length_keeps_the_stream_error_cause() {
        let reject = |second: &[u8]| {
            let block = encode_request_block(&[
                (b":method", b"POST"),
                (b":scheme", b"http"),
                (b":authority", b"example.com"),
                (b":path", b"/"),
                (b"content-length", b"5"),
                (b"content-length", second),
            ]);
            let Err(RequestHeadError::Stream {
                error_code: ErrorCode::PROTOCOL_ERROR,
                error,
            }) = decode_request_head(
                &mut Decoder::new(4096),
                block,
                HeaderLimits::new(None, None),
                DIRECT_HTTP,
            )
            else {
                panic!("expected a stream protocol error for {second:?}");
            };
            error
        };
        assert!(matches!(
            reject(b"5, 6"),
            H2Error::InvalidRequestContentLength
        ));
        assert!(matches!(
            reject(b"6"),
            H2Error::ConflictingRequestContentLength
        ));
    }

    #[test]
    fn uppercase_field_name_is_stream_protocol_error() {
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"X-Bad", b"1"),
        ]);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        );

        assert!(matches!(
            result,
            Err(RequestHeadError::Stream {
                error_code: ErrorCode::PROTOCOL_ERROR,
                error: H2Error::InvalidRequestField,
            })
        ));
    }

    #[test]
    fn invalid_request_field_does_not_echo_peer_header_data() {
        let token = "sk-live-SECRET-TOKEN-12345";
        let block = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"X-Secret", token.as_bytes()),
        ]);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        );
        let Err(RequestHeadError::Stream { error, .. }) = result else {
            panic!("upper-case field must be rejected");
        };

        assert_eq!(error.to_string(), "invalid HTTP/2 request field");
        assert!(!error.to_string().contains(token));
    }

    #[test]
    fn invalid_trailer_field_keeps_its_validation_cause() {
        let block = encode_request_block(&[(b"X-Secret", b"sk-live-SECRET-TOKEN-12345")]);

        let mut decoder = Decoder::new(4096);
        let result = decode_trailer_block(&mut decoder, block, HeaderLimits::new(None, None));
        let Err(RequestHeadError::Stream { error, .. }) = result else {
            panic!("upper-case trailer field must be rejected");
        };

        assert!(matches!(error, H2Error::InvalidRequestField));
        assert!(!error.to_string().contains("sk-live-SECRET-TOKEN-12345"));
    }

    #[test]
    fn unknown_field_names_keep_h2_lowercase_token_validation() {
        let valid = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"x-extension_1", b"ok"),
        ]);
        let invalid = encode_request_block(&[
            (b":method", b"GET"),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
            (b"x invalid", b"bad"),
        ]);

        let mut decoder = Decoder::new(4096);
        decode_request_head(
            &mut decoder,
            valid,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        )
        .expect("valid unknown field must be accepted");

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            invalid,
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        );
        assert!(matches!(
            result,
            Err(RequestHeadError::Stream {
                error_code: ErrorCode::PROTOCOL_ERROR,
                ..
            })
        ));
    }

    /// Budget rejection then bad HPACK must still surface as compression error.
    #[test]
    fn budget_rejection_then_hpack_error_is_compression_error() {
        let mut encoder = Encoder::new();
        let mut block = BytesMut::new();
        encoder.begin_block(&mut block);
        for (name, value) in [
            (b":method".as_slice(), b"GET".as_slice()),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", b"/"),
        ] {
            encoder.encode_field_bytes(name, value, &mut block);
        }
        // Two regular fields with limit 1 → 431 mid-block after first.
        encoder.encode_field_bytes(b"x0", b"1", &mut block);
        encoder.encode_field_bytes(b"x1", b"1", &mut block);
        // Invalid indexed representation: index 0.
        block.extend_from_slice(&[0x80]);

        let mut decoder = Decoder::new(4096);
        let result = decode_request_head(
            &mut decoder,
            block.freeze(),
            HeaderLimits::new(None, NonZeroUsize::new(1)),
            DIRECT_HTTP,
        );

        assert!(matches!(
            result,
            Err(RequestHeadError::Connection {
                error_code: ErrorCode::COMPRESSION_ERROR,
                error: H2Error::InvalidHpackTableIndex,
            })
        ));
    }

    #[test]
    fn rejected_indexed_field_stays_in_dynamic_table_for_next_stream() {
        // Stream-shaped: first block inserts X-Bad via indexing and rejects;
        // second block reuses the dynamic entry with a valid request around it.
        let mut encoder = Encoder::new();
        let mut bad = BytesMut::new();
        encoder.begin_block(&mut bad);
        encoder.encode_field_bytes(b":method", b"GET", &mut bad);
        encoder.encode_field_bytes(b":scheme", b"http", &mut bad);
        encoder.encode_field_bytes(b":authority", b"example.com", &mut bad);
        encoder.encode_field_bytes(b":path", b"/bad", &mut bad);
        encoder.encode_field_bytes(b"X-Bad", b"1", &mut bad);

        let mut decoder = Decoder::new(4096);
        let first = decode_request_head(
            &mut decoder,
            bad.freeze(),
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        );
        assert!(matches!(
            first,
            Err(RequestHeadError::Stream {
                error_code: ErrorCode::PROTOCOL_ERROR,
                ..
            })
        ));

        // Peer reuses the dynamic table entry for X-Bad as an indexed field.
        // Build a second block: static pseudos + indexed dynamic (0xBE if sole entry).
        // After 5 incremental inserts, X-Bad is newest → index 62 → 0xBE.
        // But method/scheme/etc may also be indexed. Encode via the same encoder.
        let mut good = BytesMut::new();
        encoder.begin_block(&mut good);
        encoder.encode_field_bytes(b":method", b"GET", &mut good);
        encoder.encode_field_bytes(b":scheme", b"http", &mut good);
        encoder.encode_field_bytes(b":authority", b"example.com", &mut good);
        encoder.encode_field_bytes(b":path", b"/good", &mut good);
        // Reuse X-Bad from the dynamic table (same name/value → indexed).
        encoder.encode_field_bytes(b"X-Bad", b"1", &mut good);

        // Decode with the connection decoder that kept the insertion, but the
        // accept path will reject X-Bad again — the point is table lookup must
        // succeed (no compression error).
        let second = decode_request_head(
            &mut decoder,
            good.freeze(),
            HeaderLimits::new(None, None),
            DIRECT_HTTP,
        );
        assert!(
            matches!(
                second,
                Err(RequestHeadError::Stream {
                    error_code: ErrorCode::PROTOCOL_ERROR,
                    ..
                })
            ),
            "dynamic reuse must not become COMPRESSION_ERROR, got {second:?}"
        );
    }

    #[test]
    fn decode_block_error_maps_compression_and_rejection() {
        let mut decoder = Decoder::new(4096);
        let mut empty = Bytes::new();
        decoder
            .decode_block(&mut empty, |_| Ok::<(), &str>(()))
            .expect("empty block is valid");

        let mut bad_index = Bytes::from_static(&[0x80]);
        let err = decoder
            .decode_block(&mut bad_index, |_| Ok::<(), &str>(()))
            .unwrap_err();
        assert!(matches!(
            err,
            DecodeBlockError::Compression(DecoderError::InvalidTableIndex)
        ));
    }
}
