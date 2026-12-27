use std::num::NonZeroU64;

use crate::http::types::{HttpStatusCode, RequestHead, ResponseHeaders, status_code};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RequestInputPlan {
    None,
    Stream { count_body_bytes: bool },
}

/// The launch decision couples each route with the input shape it requires:
/// websocket sessions always stream their input, so the pairing is typed
/// rather than re-checked at the launch site.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RequestLaunchPlan<WebSocketMeta> {
    Http { input: RequestInputPlan },
    WebSocket { meta: WebSocketMeta },
}

/// An HTTP response generated before the request reaches an application.
#[derive(Debug)]
pub(crate) struct RejectedResponse {
    pub(crate) status: HttpStatusCode,
    pub(crate) headers: ResponseHeaders,
}

impl RejectedResponse {
    const fn payload_too_large() -> Self {
        Self {
            status: status_code::PAYLOAD_TOO_LARGE,
            headers: ResponseHeaders::new(),
        }
    }

    const fn not_implemented() -> Self {
        Self {
            status: status_code::NOT_IMPLEMENTED,
            headers: ResponseHeaders::new(),
        }
    }

    pub(crate) fn unsupported_websocket_version() -> Self {
        Self {
            status: status_code::UPGRADE_REQUIRED,
            headers: ResponseHeaders::from([(
                bytes::Bytes::from_static(b"sec-websocket-version").into(),
                bytes::Bytes::from_static(crate::websocket::WEBSOCKET_VERSION).into(),
            )]),
        }
    }

    pub(crate) const fn bad_request() -> Self {
        Self {
            status: status_code::BAD_REQUEST,
            headers: ResponseHeaders::new(),
        }
    }
}

/// Every reason a request is refused before an application can see it, for a
/// caller that has already ruled out a WebSocket handshake.
///
/// HTTP/1 had no way to express a `CONNECT` target at all, so it never asked
/// this and handed tunnel requests to the application as an ordinary `GET /`.
pub(crate) fn reject_before_launch(
    request: &RequestHead,
    limit_request_body_size: Option<NonZeroU64>,
) -> Result<(), RejectedResponse> {
    reject_oversized_request(request, limit_request_body_size)?;
    reject_tunnel(request)
}

/// A tunnel has no request/response shape to give an ASGI application.
///
/// Kept apart from the size check because a WebSocket handshake over HTTP/2 is
/// itself an extended `CONNECT`: only a request already known not to be one may
/// be turned away here.
const fn reject_tunnel(request: &RequestHead) -> Result<(), RejectedResponse> {
    if request.is_connect() {
        return Err(RejectedResponse::not_implemented());
    }
    Ok(())
}

fn reject_oversized_request(
    request: &RequestHead,
    limit_request_body_size: Option<NonZeroU64>,
) -> Result<(), RejectedResponse> {
    if limit_request_body_size.is_some_and(|limit| {
        request
            .content_length()
            .is_some_and(|len| len > limit.get())
    }) {
        Err(RejectedResponse::payload_too_large())
    } else {
        Ok(())
    }
}

pub(crate) const fn plan_http_input(input_finished: bool, access_log: bool) -> RequestInputPlan {
    if input_finished {
        RequestInputPlan::None
    } else {
        RequestInputPlan::Stream {
            count_body_bytes: access_log,
        }
    }
}

pub(crate) fn plan_request<WebSocketMeta>(
    request: &RequestHead,
    websocket: Option<Result<WebSocketMeta, RejectedResponse>>,
    input_finished: bool,
    access_log: bool,
    limit_request_body_size: Option<NonZeroU64>,
) -> Result<RequestLaunchPlan<WebSocketMeta>, RejectedResponse> {
    reject_oversized_request(request, limit_request_body_size)?;

    match websocket {
        Some(Ok(meta)) => Ok(RequestLaunchPlan::WebSocket { meta }),
        Some(Err(rejection)) => Err(rejection),
        None => {
            reject_tunnel(request)?;
            Ok(RequestLaunchPlan::Http {
                input: plan_http_input(input_finished, access_log),
            })
        },
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use http::Method;

    use super::{
        RequestInputPlan, RequestLaunchPlan, plan_http_input, plan_request,
        reject_oversized_request,
    };
    use crate::http::header_meta::RequestHeaderMeta;
    use crate::http::types::{
        BytesStr, HttpVersion, ParsedAuthority, Protocol, RequestAuthority, RequestHead,
        RequestHeaders, RequestTarget, status_code,
    };

    fn http_request(content_length: &[u8]) -> RequestHead {
        let mut header_meta = RequestHeaderMeta::default();
        header_meta.record_content_length(content_length).unwrap();
        RequestHead {
            http_version: HttpVersion::Http1_1,
            method: Method::GET,
            target: RequestTarget::normal(
                BytesStr::from_static("http"),
                BytesStr::from_static("/demo"),
            ),
            headers: RequestHeaders::default(),
            header_meta,
        }
    }

    fn websocket_request() -> RequestHead {
        RequestHead {
            http_version: HttpVersion::Http2,
            method: Method::CONNECT,
            target: RequestTarget::extended_connect(
                RequestAuthority::from_static("example.com:443"),
                Protocol::from("websocket"),
                BytesStr::from_static("https"),
                BytesStr::from_static("/chat"),
            ),
            headers: RequestHeaders::default(),
            header_meta: RequestHeaderMeta::default(),
        }
    }

    fn connect_request() -> RequestHead {
        RequestHead {
            http_version: HttpVersion::Http2,
            method: Method::CONNECT,
            target: RequestTarget::connect(
                ParsedAuthority::parse(bytes::Bytes::from_static(b"example.com:443"))
                    .and_then(ParsedAuthority::into_connect)
                    .expect("test tunnel authority has a port"),
            ),
            headers: RequestHeaders::default(),
            header_meta: RequestHeaderMeta::default(),
        }
    }

    #[test]
    fn oversized_requests_are_rejected() {
        let request = http_request(b"11");
        let rejection = reject_oversized_request(&request, NonZeroU64::new(10))
            .expect_err("oversized requests are rejected");

        assert_eq!(rejection.status, status_code::PAYLOAD_TOO_LARGE);
        assert!(rejection.headers.is_empty());
    }

    #[test]
    fn websocket_version_rejection_is_a_regular_http_response() {
        let rejection = super::RejectedResponse::unsupported_websocket_version();

        assert_eq!(rejection.status, status_code::UPGRADE_REQUIRED);
        assert_eq!(rejection.headers.len(), 1);
    }

    #[test]
    fn http_input_without_body_is_none() {
        assert_eq!(plan_http_input(true, true), RequestInputPlan::None);
    }

    #[test]
    fn http_stream_input_uses_access_log_policy() {
        assert_eq!(plan_http_input(false, true), RequestInputPlan::Stream {
            count_body_bytes: true
        });
        assert_eq!(plan_http_input(false, false), RequestInputPlan::Stream {
            count_body_bytes: false
        });
    }

    #[test]
    fn websocket_requests_always_expect_stream_input() {
        let request = websocket_request();
        let plan = plan_request(&request, Some(Ok("meta")), true, true, None)
            .expect("websocket request is accepted");

        assert_eq!(plan, RequestLaunchPlan::WebSocket { meta: "meta" });
    }

    #[test]
    fn plain_connect_is_rejected() {
        let request = connect_request();
        let rejection = plan_request::<()>(&request, None, true, false, None)
            .expect_err("plain CONNECT is not implemented");

        assert_eq!(rejection.status, status_code::NOT_IMPLEMENTED);
        assert!(rejection.headers.is_empty());
    }
}
