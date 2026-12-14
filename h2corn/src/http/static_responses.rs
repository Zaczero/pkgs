//! Immutable GET responses published by one application at lifespan startup.
//! No Python scope, callback or refcount operation is needed on a hit.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use http::Method;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyTuple};

use crate::bridge::HttpOutboundEvent;
use crate::http::header::{
    ApplicationResponseField, ResponseConnectionDirective, application_response_field,
    lowercase_header_name_is_valid, split_commas_bytes,
};
use crate::http::header_value::header_value_is_valid;
use crate::http::types::{FinalResponseStatus, RequestHeaderNameRef, status_code};
use crate::runtime::RequestContext;

const MAX_ENTRIES: usize = 16 * 1024;
const MAX_BYTES: usize = 128 << 20;
const MAX_FIELDS: usize = 64;

#[pyclass(frozen, immutable_type, name = "_StaticResponses")]
pub(crate) struct StaticResponses(pub(crate) Arc<Table>);

pub(crate) struct Table(HashMap<Bytes, Response>);

pub(crate) struct Response {
    headers: Vec<(Bytes, Bytes)>,
    body: Bytes,
}

#[pymethods]
impl StaticResponses {
    #[new]
    fn new(entries: &Bound<'_, PyAny>) -> PyResult<Self> {
        let mut table = HashMap::new();
        let mut remaining = MAX_BYTES;
        // Pull at most the advertised capacity. This is a hint: the application
        // must always implement the full fallback, even for accepted paths.
        for entry in entries.try_iter()?.take(MAX_ENTRIES) {
            let (path, fields, body): (Bound<'_, PyBytes>, Bound<'_, PyTuple>, Bound<'_, PyBytes>) =
                entry?.extract()?;
            let body = body.cast_exact::<PyBytes>()?;
            let path = path.as_bytes();
            if !path.starts_with(b"/")
                || !path
                    .iter()
                    .all(|c| c.is_ascii_graphic() && !matches!(c, b'%' | b'?' | b'#' | b'\\'))
            {
                return Err(PyValueError::new_err(
                    "expected an unescaped absolute ASCII path",
                ));
            }
            if fields.len() > MAX_FIELDS {
                return Err(PyValueError::new_err("too many static response fields"));
            }
            let mut size = body.as_bytes().len().saturating_add(path.len());
            let mut headers = Vec::with_capacity(fields.len());
            let mut has_length = false;
            for field in fields.iter() {
                let (name, value): (Bound<'_, PyBytes>, Bound<'_, PyBytes>) = field.extract()?;
                let (name, value) = (name.as_bytes(), value.as_bytes());
                if !lowercase_header_name_is_valid(name)
                    || !header_value_is_valid(value)
                    || value.trim_ascii() != value
                    || !matches!(
                        application_response_field(name),
                        ApplicationResponseField::Other
                    )
                    || matches!(
                        name,
                        b"content-encoding" | b"content-range" | b"set-cookie" | b"trailer"
                    )
                {
                    return Err(PyValueError::new_err("invalid static response header"));
                }
                if name == b"content-length" {
                    if has_length || value != body.as_bytes().len().to_string().as_bytes() {
                        return Err(PyValueError::new_err("invalid static content-length"));
                    }
                    has_length = true;
                }
                size = size.saturating_add(name.len()).saturating_add(value.len());
                if size > remaining {
                    break;
                }
                headers.push((Bytes::copy_from_slice(name), Bytes::copy_from_slice(value)));
            }
            let Some(left) = remaining.checked_sub(size) else {
                break;
            };
            remaining = left;
            let response = Response {
                headers,
                body: Bytes::from_owner(PyBackedBytes::from(body.clone())),
            };
            if table
                .insert(Bytes::copy_from_slice(path), response)
                .is_some()
            {
                return Err(PyValueError::new_err("duplicate static path"));
            }
        }
        Ok(Self(Arc::new(Table(table))))
    }
}

impl Table {
    pub(crate) fn lookup(&self, ctx: &RequestContext) -> Option<&Response> {
        let request = &ctx.request;
        if request.method != Method::GET || !ctx.connection.config.root_path.is_empty() {
            return None;
        }
        let response = self.0.get(request.path_and_query()?.as_bytes())?;
        let mut accept = false;
        let mut encoding = false;
        // Unknown fields, including forwarded prefixes, credentials, ranges
        // and conditions, need the application. Never treat a forwarded
        // mount prefix as harmless address metadata.
        for header in request.headers.iter() {
            let name = match header.name() {
                RequestHeaderNameRef::Known(name) => name.as_bytes(),
                RequestHeaderNameRef::Other(name) => name.as_bytes(),
            };
            match name {
                b"host"
                | b"user-agent"
                | b"connection"
                | b"referer"
                | b"accept-language"
                | b"priority"
                | b"dnt"
                | b"sec-gpc"
                | b"upgrade-insecure-requests"
                | b"via"
                | b"forwarded"
                | b"x-forwarded-for"
                | b"x-forwarded-host"
                | b"x-forwarded-port"
                | b"x-forwarded-proto"
                | b"cdn-loop" => {},
                name if name.starts_with(b"sec-fetch-") || name.starts_with(b"sec-ch-") => {},
                b"te" if header.value() == b"trailers" => {},
                b"accept" if !accept && response.acceptable(header.value()) => accept = true,
                b"accept-encoding"
                    if !encoding
                        && matches!(
                            header.value(),
                            b"identity"
                                | b"gzip"
                                | b"gzip, br"
                                | b"gzip, deflate"
                                | b"gzip, deflate, br"
                                | b"gzip, deflate, br, zstd"
                        ) =>
                {
                    encoding = true;
                },
                _ => return None,
            }
        }
        Some(response)
    }
}

impl Response {
    // A positive match suffices only if *all* ranges are positive. Leave
    // exclusions, parameter precedence and quoted fields to the application.
    fn acceptable(&self, accept: &[u8]) -> bool {
        if accept == b"*/*" {
            return true;
        }
        let mut types = self
            .headers
            .iter()
            .filter(|(name, _)| name.as_ref() == b"content-type");
        let Some((_, media)) = types.next() else {
            return false;
        };
        if types.next().is_some() || media.contains(&b';') || accept.contains(&b'"') {
            return false;
        }
        let mut matched = false;
        for item in split_commas_bytes(accept) {
            let mut parts = item.splitn(2, |&c| c == b';');
            let Some(range) = parts.next().map(<[u8]>::trim_ascii) else {
                return false;
            };
            if let Some(weight) = parts.next() {
                match weight.trim_ascii() {
                    b"q=1" | b"q=1.0" | b"q=1.00" | b"q=1.000" => {},
                    [b'q', b'=', b'0', b'.', digits @ ..]
                        if digits.len() <= 3
                            && digits.iter().all(u8::is_ascii_digit)
                            && digits.iter().any(|&d| d != b'0') => {},
                    _ => return false,
                }
            }
            matched |= range == b"*/*"
                || range.eq_ignore_ascii_case(media)
                || range.strip_suffix(b"/*").is_some_and(|prefix| {
                    media.get(prefix.len()) == Some(&b'/')
                        && media
                            .get(..prefix.len())
                            .is_some_and(|kind| prefix.eq_ignore_ascii_case(kind))
                });
        }
        matched
    }

    pub(crate) fn events(&self) -> [HttpOutboundEvent; 2] {
        [
            HttpOutboundEvent::Start {
                status: FinalResponseStatus::new(status_code::OK).expect("200 is a final status"),
                headers: self
                    .headers
                    .iter()
                    .map(|(name, value)| (name.clone().into(), value.clone().into()))
                    .collect(),
                trailers: false,
                directive: ResponseConnectionDirective::None,
            },
            HttpOutboundEvent::Body {
                body: self.body.clone().into(),
                more_body: false,
            },
        ]
    }
}
