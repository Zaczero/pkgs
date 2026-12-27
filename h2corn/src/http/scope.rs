mod forwarded;

use std::borrow::Cow;

use http::Method;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyMappingProxy, PyString};
use pyo3_extra::{cached_bytes, cached_string, dict};

use crate::app_call::DisableCancellation;
use crate::ascii;
use crate::bridge::{PyHttpReceive, PyHttpSend, PyWebSocketReceive, PyWebSocketSend};
use crate::config::ServerConfig;
use crate::http::header_meta::proxy_header_kind;
pub(crate) use crate::http::scope::forwarded::{
    ResolvedScopeView, ScopeHost, default_client, default_server, forwarded_client,
    resolve_scope_view_for_asgi,
};
use crate::http::types::{
    BytesStr, HttpVersion, KnownRequestHeaderName, RequestHeaderNameRef, RequestHeaderRef,
};
use crate::runtime::RequestContext;

/// A stripped mount is already decoded. Copy it once, never scan it for escapes.
fn decode_path<'a>(raw_path: &'a str, prefix: &str) -> Cow<'a, str> {
    let bytes = raw_path.as_bytes();
    let mut out = if prefix.is_empty() || !raw_path.starts_with('/') {
        None
    } else {
        let mut buffer = Vec::with_capacity(
            prefix
                .len()
                .checked_add(bytes.len())
                .expect("two paths fit usize"),
        );
        buffer.extend_from_slice(prefix.as_bytes());
        Some(buffer)
    };
    let mut remaining = bytes;
    let mut uncopied = bytes;
    while let Some(index) = ascii::find_byte(b'%', remaining) {
        let tail = remaining.split_at(index).1;
        if let [b'%', high_digit, low_digit, suffix @ ..] = tail {
            let high = *ascii::HEX_VALUE
                .get(usize::from(*high_digit))
                .expect("byte table entry");
            let low = *ascii::HEX_VALUE
                .get(usize::from(*low_digit))
                .expect("byte table entry");
            if high != ascii::INVALID_VALUE && low != ascii::INVALID_VALUE {
                let out = out.get_or_insert_with(|| Vec::with_capacity(bytes.len()));
                let prefix_len = uncopied
                    .len()
                    .checked_sub(tail.len())
                    .expect("escape belongs to the uncopied path suffix");
                out.extend_from_slice(uncopied.split_at(prefix_len).0);
                out.push((high << 4) | low);
                remaining = suffix;
                uncopied = suffix;
                continue;
            }
        }
        remaining = tail.split_first().expect("located percent byte").1;
    }
    let Some(mut out) = out else {
        return Cow::Borrowed(raw_path);
    };
    out.extend_from_slice(uncopied);
    Cow::Owned(String::from_utf8_lossy_owned(out))
}

pub(super) struct ScopePath<'a> {
    pub raw: &'a str,
    pub query: &'a str,
    pub decoded: Cow<'a, str>,
}

/// Native request facts shared by direct lookup and ASGI. Only build Python
/// objects if dispatch actually selects a full scope.
pub(crate) struct ScopeRequest<'a> {
    pub(super) ctx: &'a RequestContext,
    pub(super) view: ResolvedScopeView<'a>,
    pub(super) path: ScopePath<'a>,
    pub(super) filter_headers: bool,
}

impl<'a> ScopeRequest<'a> {
    pub(crate) fn resolve(ctx: &'a RequestContext) -> Self {
        let request = &ctx.request;
        let config = &ctx.connection.config;
        let view = resolve_scope_view_for_asgi(request, config, &ctx.connection.info);
        let target = request.path_and_query().map_or("", BytesStr::as_str);
        let (raw, query) = target.split_once('?').unwrap_or((target, ""));
        let path = ScopePath {
            raw,
            query,
            decoded: decode_path(raw, view.stripped_prefix()),
        };
        Self {
            ctx,
            view,
            path,
            filter_headers: config.proxy.trust_headers,
        }
    }

    pub(crate) fn build_http<'py>(
        self,
        py: Python<'py>,
        state: Option<Bound<'py, PyDict>>,
        disable: DisableCancellation,
    ) -> PyResult<Bound<'py, PyDict>> {
        let extensions = http_scope_extensions(py, self.ctx, disable)?;
        build_base_scope::<true>(py, self, extensions, &[], state)
    }
}

/// Proxies can report either the handshake scheme or the WebSocket scheme.
pub(super) fn scope_scheme<const IS_HTTP: bool>(scheme: &str) -> &str {
    match (IS_HTTP, scheme) {
        (true, "ws") => "http",
        (true, "wss") => "https",
        (true, scheme) => scheme,
        (false, "https" | "wss") => "wss",
        (false, _) => "ws",
    }
}

pub(crate) fn build_websocket_scope<'py>(
    py: Python<'py>,
    ctx: &RequestContext,
    requested_subprotocols: &[BytesStr],
    state: Option<Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    build_base_scope::<false>(
        py,
        ScopeRequest::resolve(ctx),
        websocket_scope_extensions(py, ctx)?,
        requested_subprotocols,
        state,
    )
}

fn build_base_scope<'py, const IS_HTTP: bool>(
    py: Python<'py>,
    scope: ScopeRequest<'_>,
    extensions: Bound<'py, PyDict>,
    websocket_subprotocols: &[BytesStr],
    state: Option<Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let headers = scope.headers_to_python(py)?;
    let ScopeRequest {
        ctx, view, path, ..
    } = scope;
    let request = &ctx.request;
    let resolved_scheme = scope_scheme::<IS_HTTP>(&view.scheme);
    let ResolvedScopeView {
        root_path,
        server_override,
        client_override,
        ..
    } = view;
    Ok(dict!(py, {
        "type" => scope_type_to_python::<IS_HTTP>(py),
        "asgi" => asgi_scope_dict(py)?,
        "http_version" => match request.http_version {
            HttpVersion::Http1_1 => intern!(py, "1.1"),
            HttpVersion::Http2 => intern!(py, "2"),
        },
        "scheme" => scheme_to_python(py, resolved_scheme),
        "raw_path" => raw_path_to_python(py, path.raw),
        "path" => path_to_python(py, path.decoded.as_ref()),
        "query_string" => query_string_to_python(py, path.query),
        // Omitted when empty, which the spec allows and every ASGI framework
        // already handles -- Starlette, FastAPI and Django all read it with
        // `scope.get("root_path", "")`. Emitting it anyway measured
        // +0.554% instructions/request (95% CI +0.500..+0.593), so the default
        // is served by not building it.
        if !root_path.is_empty() => {
            "root_path" => root_path_to_python(py, &ctx.connection.config, root_path.as_ref()),
        },
        "server" => server_scope_value(py, ctx, server_override)?,
        "headers" => headers,
        "extensions" => extensions,
        if !IS_HTTP => {
            "subprotocols" => PyList::new(
                py,
                websocket_subprotocols.iter().map(BytesStr::as_str),
            )?,
        },
        if IS_HTTP => {
            "method" => method_to_python(py, &request.method),
        },
        if let Some(client) = client_scope_value(py, ctx, client_override)? => {
            "client" => client,
        },
        if let Some(state) = state => {
            "state" => state,
        },
    }))
}

/// Return a fresh mapping for each scope. The shared template never escapes.
fn copy_template<'py>(
    py: Python<'py>,
    cell: &'static PyOnceLock<Py<PyDict>>,
    build: impl FnOnce() -> PyResult<Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    cell.get_or_try_init(py, || -> PyResult<Py<PyDict>> { Ok(build()?.unbind()) })?
        .bind(py)
        .copy()
}

/// Shared read-only mapping for parameterless ASGI extensions (enforced at
/// runtime via `mappingproxy`; the outer `scope["extensions"]` dict stays
/// per-request so applications may add namespaced keys).
fn empty_extension_params(py: Python<'_>) -> PyResult<Bound<'_, PyMappingProxy>> {
    static EMPTY: PyOnceLock<Py<PyMappingProxy>> = PyOnceLock::new();
    Ok(EMPTY
        .get_or_try_init(py, || -> PyResult<Py<PyMappingProxy>> {
            Ok(PyMappingProxy::try_new(py, &PyDict::new(py))?.unbind())
        })?
        .bind(py)
        .clone())
}

fn http_scope_extensions<'py>(
    py: Python<'py>,
    ctx: &RequestContext,
    disable: DisableCancellation,
) -> PyResult<Bound<'py, PyDict>> {
    static HTTP1: PyOnceLock<Py<PyDict>> = PyOnceLock::new();
    static HTTP2: PyOnceLock<Py<PyDict>> = PyOnceLock::new();
    // Copy only the outer dict. Capabilities that don't depend on a request
    // use shared immutable parameters. Only HTTP/2 advertises early hints.
    let h2 = ctx.request.http_version == HttpVersion::Http2;
    let extensions = copy_template(py, if h2 { &HTTP2 } else { &HTTP1 }, || {
        let empty = empty_extension_params(py)?;
        let span = PyMappingProxy::try_new(py, dict!(py, { "version" => 1 }).as_any())?;
        // Reserve the private request slot too, to avoid resizing every copy.
        let extensions = dict!(py, {
            "h2corn.http.bytespan" => span,
            "h2corn._http.v1" => py.None(),
            "http.response.pathsend" => &empty,
            if cfg!(unix) => {
                "http.response.zerocopysend" => &empty,
            },
        });
        if h2 {
            extensions.set_item(
                intern!(py, "http.response.early_hint"),
                empty_extension_params(py)?,
            )?;
        }
        Ok(extensions)
    })?;
    extensions.set_item(
        intern!(py, "h2corn._http.v1"),
        // Only the weak cancellation handle is request-specific. Middleware
        // can replace either channel, so expose types, never another callback.
        dict!(py, {
            "receive_type" => py.get_type::<PyHttpReceive>(),
            "send_type" => py.get_type::<PyHttpSend>(),
            "disable_cancellation" => Py::new(py, disable)?,
        }),
    )?;
    if ctx.request.accepts_trailers() {
        extensions.set_item(
            intern!(py, "http.response.trailers"),
            empty_extension_params(py)?,
        )?;
    }
    if let Some(tls) = ctx.connection.tls_scope_extension(py)? {
        extensions.set_item(intern!(py, "tls"), tls)?;
    }
    Ok(extensions)
}

fn websocket_scope_extensions<'py>(
    py: Python<'py>,
    ctx: &RequestContext,
) -> PyResult<Bound<'py, PyDict>> {
    let empty = empty_extension_params(py)?;
    // Advertise the types, never a second handle to the underlying session.
    // A replaced callback must not be bypassed by its downstream consumer.
    let utf8 = dict!(py, {
        "version" => 1,
        "receive_type" => py.get_type::<PyWebSocketReceive>(),
        "send_type" => py.get_type::<PyWebSocketSend>(),
    });
    Ok(dict!(py, {
        "websocket.http.response" => &empty,
        "h2corn.websocket.utf8" => utf8,
        if let Some(tls) = ctx.connection.tls_scope_extension(py)? => {
            "tls" => tls,
        },
    }))
}

fn asgi_scope_dict(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    static ASGI: PyOnceLock<Py<PyDict>> = PyOnceLock::new();
    copy_template(py, &ASGI, || {
        Ok(dict!(py, {
            "version" => "3.0",
            "spec_version" => "2.5",
        }))
    })
}

impl<'a> ScopeRequest<'a> {
    /// In proxy-header mode expose only the canonical field actually consumed.
    pub(super) fn filtered_headers(&self) -> Option<impl Iterator<Item = RequestHeaderRef<'a>>> {
        if !self.filter_headers {
            return None;
        }
        let request = &self.ctx.request;
        let proxy_headers = request.header_meta.proxy_headers();
        let consumed_fields = self.view.consumed_fields;
        Some(
            request
                .headers
                .iter()
                .enumerate()
                .filter_map(move |(index, header)| {
                    if let Some((kind, canonical)) = proxy_header_kind(header.name())
                        && (!canonical
                            || !consumed_fields.contains(kind.field())
                            || proxy_headers.is_none_or(|slots| kind.index(slots) != Some(index)))
                    {
                        return None;
                    }
                    Some(header)
                }),
        )
    }

    fn headers_to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let known_names = cached_known_header_names(py);
        let to_python = |header: RequestHeaderRef<'_>| {
            (
                header_name_to_python(py, known_names, header.name()),
                PyBytes::new(py, header.value()),
            )
        };
        // The unfiltered iterator has an exact length, so PyO3 can allocate
        // the Python list at its final size.
        if let Some(headers) = self.filtered_headers() {
            return PyList::new(py, headers.map(to_python));
        }
        PyList::new(py, self.ctx.request.headers.iter().map(to_python))
    }
}

/// The configured root path is the same string on every request under a
/// mounted application, so it is built once; a forwarded prefix is not, and is
/// built per request.
///
/// Identity, not equality, decides: the view borrows the configuration's own
/// string unless a trusted proxy replaced it, and comparing the pointers says
/// which happened without walking the bytes.
fn root_path_to_python<'py>(
    py: Python<'py>,
    config: &ServerConfig,
    root_path: &str,
) -> Bound<'py, PyString> {
    if !std::ptr::eq(root_path, config.root_path.as_ref()) {
        return PyString::new(py, root_path);
    }
    config
        .root_path_scope
        .get_or_init(py, || PyString::new(py, root_path).unbind())
        .bind(py)
        .clone()
}

fn scope_type_to_python<const IS_HTTP: bool>(py: Python<'_>) -> Bound<'_, PyString> {
    if IS_HTTP {
        intern!(py, "http").clone()
    } else {
        intern!(py, "websocket").clone()
    }
}

fn header_name_to_python<'py>(
    py: Python<'py>,
    known_names: &'static [Py<PyBytes>; KnownRequestHeaderName::COUNT],
    name: RequestHeaderNameRef<'_>,
) -> Bound<'py, PyBytes> {
    match name {
        RequestHeaderNameRef::Known(name) => known_names.get(name as usize).map_or_else(
            || PyBytes::new(py, name.as_bytes()),
            |bytes| bytes.bind(py).clone(),
        ),
        RequestHeaderNameRef::Other(name) => PyBytes::new(py, name.as_bytes()),
    }
}

fn cached_known_header_names(
    py: Python<'_>,
) -> &'static [Py<PyBytes>; KnownRequestHeaderName::COUNT] {
    static CACHED: PyOnceLock<[Py<PyBytes>; KnownRequestHeaderName::COUNT]> = PyOnceLock::new();
    CACHED.get_or_init(py, || {
        KnownRequestHeaderName::ALL.map(|known| PyBytes::new(py, known.as_bytes()).unbind())
    })
}

#[cfg(test)]
fn known_header_name_to_python(py: Python<'_>, name: KnownRequestHeaderName) -> Bound<'_, PyBytes> {
    header_name_to_python(
        py,
        cached_known_header_names(py),
        RequestHeaderNameRef::Known(name),
    )
}

fn scheme_to_python<'py>(py: Python<'py>, scheme: &str) -> Bound<'py, PyString> {
    cached_string!(py, scheme, ["http", "https", "ws", "wss"])
}

fn server_scope_value<'py>(
    py: Python<'py>,
    ctx: &RequestContext,
    server: Option<(ScopeHost<'_>, Option<u16>)>,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(server) = server {
        server
            .0
            .with_text(|host| Ok((host, server.1).into_pyobject(py)?.into_any()))
    } else {
        Ok(ctx.connection.default_server_scope_value(py))
    }
}

fn client_scope_value<'py>(
    py: Python<'py>,
    ctx: &RequestContext,
    client: Option<(ScopeHost<'_>, u16)>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    if let Some((host, port)) = client {
        host.with_text(|host| Ok(Some((host, port).into_pyobject(py)?.into_any())))
    } else {
        Ok(ctx.connection.default_client_scope_value(py))
    }
}

fn raw_path_to_python<'py>(py: Python<'py>, raw_path: &str) -> Bound<'py, PyBytes> {
    cached_bytes!(py, raw_path, ["", "/"])
}

fn query_string_to_python<'py>(py: Python<'py>, query: &str) -> Bound<'py, PyBytes> {
    cached_bytes!(py, query, [""])
}

fn path_to_python<'py>(py: Python<'py>, path: &str) -> Bound<'py, PyString> {
    cached_string!(py, path, ["", "/"])
}

fn method_to_python<'py>(py: Python<'py>, method: &Method) -> Bound<'py, PyString> {
    cached_string!(py, method.as_str(), [
        "DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT",
    ])
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::sync::Arc;

    use bytes::Bytes;
    use http::Method;
    use pyo3::types::{
        PyAnyMethods as _, PyBytesMethods as _, PyDict, PyDictMethods as _, PyMappingProxy,
    };
    use pyo3::{PyResult, Python};

    use super::{ScopeRequest, build_websocket_scope, decode_path};
    use crate::config::ServerConfig;
    use crate::http::header_meta::RequestHeaderMeta;
    use crate::http::types::{
        BytesStr, H1RequestHeaders, HttpVersion, KnownRequestHeaderName, RequestHead,
        RequestHeaders, RequestTarget,
    };
    use crate::runtime::test_fixtures::connection_context;
    use crate::runtime::{RequestContext, test_fixtures};

    fn init_python() {
        Python::initialize();
    }

    fn test_request() -> RequestHead {
        RequestHead {
            http_version: HttpVersion::Http1_1,
            method: Method::GET,
            target: RequestTarget::normal(
                BytesStr::from_static("http"),
                BytesStr::from_static("/"),
            ),
            headers: RequestHeaders::default(),
            header_meta: RequestHeaderMeta::default(),
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn configured_root_path_is_built_once() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            let config = ServerConfig {
                root_path: Box::from("/api"),
                ..test_fixtures::server_config_parts()
            };
            let connection = test_fixtures::connection_context_with(py, Arc::new(config));

            let scope_one = {
                let request = RequestContext::new(Arc::clone(&connection), test_request());
                ScopeRequest::resolve(&request).build_http(
                    py,
                    None,
                    crate::app_call::DisableCancellation(std::sync::Weak::new()),
                )?
            };
            let scope_two = {
                let request = RequestContext::new(Arc::clone(&connection), test_request());
                ScopeRequest::resolve(&request).build_http(
                    py,
                    None,
                    crate::app_call::DisableCancellation(std::sync::Weak::new()),
                )?
            };
            drop(connection);

            let root_one = scope_one.get_item("root_path")?.expect("root_path exists");
            let root_two = scope_two.get_item("root_path")?.expect("root_path exists");

            assert_eq!(root_one.extract::<String>()?, "/api");
            assert!(
                root_one.is(&root_two),
                "the configured root path is the same string every request"
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn known_header_names_share_one_exhaustive_python_bytes_cache() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            assert_eq!(
                KnownRequestHeaderName::ALL.len(),
                KnownRequestHeaderName::COUNT,
                "the generated vocabulary fixes the cache length"
            );
            for (index, name) in KnownRequestHeaderName::ALL.iter().enumerate() {
                assert_eq!(
                    *name as usize, index,
                    "the generated enum remains densely indexable"
                );
                let first = super::known_header_name_to_python(py, *name);
                let second = super::known_header_name_to_python(py, *name);
                assert_eq!(first.as_bytes(), name.as_bytes());
                assert!(
                    first.is(&second),
                    "every known name reuses its one cached Python bytes object"
                );
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn http_scope_omits_empty_root_path_and_reuses_default_endpoint_objects() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            let request_one = RequestContext::new(connection_context(py), test_request());
            let scope_one = ScopeRequest::resolve(&request_one).build_http(
                py,
                None,
                crate::app_call::DisableCancellation(std::sync::Weak::new()),
            )?;
            let request_two =
                RequestContext::new(Arc::clone(&request_one.connection), test_request());
            let scope_two = ScopeRequest::resolve(&request_two).build_http(
                py,
                None,
                crate::app_call::DisableCancellation(std::sync::Weak::new()),
            )?;
            drop(request_one);
            drop(request_two);

            assert_eq!(
                scope_one
                    .get_item("query_string")?
                    .expect("query_string exists")
                    .extract::<Vec<u8>>()?,
                Vec::<u8>::new()
            );
            assert!(scope_one.get_item("root_path")?.is_none());

            let server_one = scope_one.get_item("server")?.expect("server exists");
            let server_two = scope_two.get_item("server")?.expect("server exists");
            let client_one = scope_one.get_item("client")?.expect("client exists");
            let client_two = scope_two.get_item("client")?.expect("client exists");

            assert!(server_one.is(&server_two));
            assert!(client_one.is(&client_two));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn scope_keeps_untrusted_proxy_headers_in_the_asgi_header_list() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            let raw = Bytes::from_static(b"198.51.100.9");
            let mut headers = H1RequestHeaders::new(raw.clone());
            headers
                .push(b"x-forwarded-for", raw.as_ref())
                .expect("header is valid");
            let request = RequestHead {
                http_version: HttpVersion::Http1_1,
                method: Method::GET,
                target: RequestTarget::normal(
                    BytesStr::from_static("http"),
                    BytesStr::from_static("/"),
                ),
                headers: RequestHeaders::from_h1(headers),
                header_meta: RequestHeaderMeta::default(),
            };
            let request = RequestContext::new(connection_context(py), request);
            let scope = ScopeRequest::resolve(&request).build_http(
                py,
                None,
                crate::app_call::DisableCancellation(std::sync::Weak::new()),
            )?;
            drop(request);
            let headers = scope
                .get_item("headers")?
                .expect("ASGI headers are present")
                .extract::<Vec<(Vec<u8>, Vec<u8>)>>()?;

            assert!(headers.contains(&(b"x-forwarded-for".to_vec(), b"198.51.100.9".to_vec())));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn http_scope_isolates_mappings_and_shares_immutable_parameters() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            let request_one = RequestContext::new(connection_context(py), test_request());
            let request_two =
                RequestContext::new(Arc::clone(&request_one.connection), test_request());
            let scope_one = ScopeRequest::resolve(&request_one).build_http(
                py,
                None,
                crate::app_call::DisableCancellation(std::sync::Weak::new()),
            )?;
            let scope_two = ScopeRequest::resolve(&request_two).build_http(
                py,
                None,
                crate::app_call::DisableCancellation(std::sync::Weak::new()),
            )?;
            drop(request_one);
            drop(request_two);

            let asgi_one = scope_one
                .get_item("asgi")?
                .expect("asgi exists")
                .cast_into::<PyDict>()?;
            let asgi_two = scope_two
                .get_item("asgi")?
                .expect("asgi exists")
                .cast_into::<PyDict>()?;
            let extensions_one = scope_one
                .get_item("extensions")?
                .expect("extensions exists")
                .cast_into::<PyDict>()?;
            let extensions_two = scope_two
                .get_item("extensions")?
                .expect("extensions exists")
                .cast_into::<PyDict>()?;
            let pathsend_one = extensions_one
                .get_item("http.response.pathsend")?
                .expect("pathsend extension exists")
                .cast_into::<PyMappingProxy>()?;
            let pathsend_two = extensions_two
                .get_item("http.response.pathsend")?
                .expect("pathsend extension exists")
                .cast_into::<PyMappingProxy>()?;

            // `asgi` and `extensions` are isolated per request so mutating one
            // scope never leaks into subsequent requests.
            assert!(!asgi_one.is(&asgi_two));
            assert!(!extensions_one.is(&extensions_two));
            // Parameterless extension metadata is a shared read-only mappingproxy.
            assert!(pathsend_one.is(&pathsend_two));
            assert!(pathsend_one.set_item("mutated", true).is_err());

            asgi_one.set_item("version", "mutated")?;
            extensions_one.set_item("application.private", true)?;

            assert_eq!(
                asgi_two
                    .get_item("version")?
                    .expect("ASGI version exists")
                    .extract::<&str>()?,
                "3.0",
            );
            assert!(extensions_two.get_item("application.private")?.is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn websocket_scope_extension_dicts_are_isolated_per_request() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            let request_one = RequestContext::new(connection_context(py), test_request());
            let request_two =
                RequestContext::new(Arc::clone(&request_one.connection), test_request());
            let scope_one = build_websocket_scope(py, &request_one, &[], None)?;
            let scope_two = build_websocket_scope(py, &request_two, &[], None)?;
            drop(request_one);
            drop(request_two);

            let extensions_one = scope_one
                .get_item("extensions")?
                .expect("extensions exists")
                .cast_into::<PyDict>()?;
            let extensions_two = scope_two
                .get_item("extensions")?
                .expect("extensions exists")
                .cast_into::<PyDict>()?;
            let response_one = extensions_one
                .get_item("websocket.http.response")?
                .expect("HTTP response extension exists")
                .cast_into::<PyMappingProxy>()?;
            let response_two = extensions_two
                .get_item("websocket.http.response")?
                .expect("HTTP response extension exists")
                .cast_into::<PyMappingProxy>()?;

            assert!(!extensions_one.is(&extensions_two));
            // Shared read-only mappingproxy, like the HTTP side.
            assert!(response_one.is(&response_two));
            assert!(response_one.set_item("mutated", true).is_err());
            extensions_one.set_item("application.private", true)?;
            assert!(extensions_two.get_item("application.private")?.is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn websocket_scope_always_exposes_http_version_and_subprotocols() {
        init_python();
        Python::attach(|py| -> PyResult<()> {
            for (http_version, expected) in
                [(HttpVersion::Http1_1, "1.1"), (HttpVersion::Http2, "2")]
            {
                let mut request = test_request();
                request.http_version = http_version;
                let request = RequestContext::new(connection_context(py), request);
                let scope = build_websocket_scope(py, &request, &[], None)?;
                drop(request);

                assert_eq!(
                    scope
                        .get_item("http_version")?
                        .expect("http_version exists")
                        .extract::<&str>()?,
                    expected,
                );
                assert_eq!(
                    scope
                        .get_item("subprotocols")?
                        .expect("subprotocols exists")
                        .extract::<Vec<String>>()?,
                    Vec::<String>::new(),
                );
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn decode_path_keeps_borrowed_input_without_valid_percent_escapes() {
        assert!(matches!(
            decode_path("/demo%zz", ""),
            Cow::Borrowed("/demo%zz")
        ));
        assert!(matches!(decode_path("/demo%", ""), Cow::Borrowed("/demo%")));
        assert_eq!(decode_path("*", "/api"), Cow::Borrowed("*"));
        assert_eq!(decode_path("/%2F", "/a%20b"), "/a%20b//");
        assert!(matches!(decode_path("/demo%2Fok", ""), Cow::Owned(s) if s == "/demo/ok"));
        // Valid percent-decoding must survive an unrelated invalid UTF-8 escape.
        assert!(matches!(decode_path("/a%20b/%FF", ""), Cow::Owned(s) if s == "/a b/\u{FFFD}"));
    }
}
