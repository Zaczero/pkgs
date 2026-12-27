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

use crate::bridge::{CompleteResponse, HttpOutboundEvent};
use crate::config::ConfiguredResponseHeader;
use crate::http::header::{
    ApplicationResponseField, ResponseConnectionDirective, application_response_field,
    header_contains_token, lowercase_header_name_is_valid, protocol_token_is_valid,
    split_commas_bytes,
};
use crate::http::header_value::header_value_is_valid;
use crate::http::types::{FinalResponseStatus, status_code};
use crate::runtime::RequestContext;

const MAX_ENTRIES: usize = 16 * 1024;
const MAX_BYTES: usize = 128 << 20;
const MAX_FIELDS: usize = 64;

// Exact, single Accept-Encoding fields, not a coding preference order. Only
// unweighted tokens: validate_encoding checks membership, not quality.
const ACCEPT_ENCODING: &[&[u8]] = &[
    b"identity",
    b"gzip",
    b"gzip, br",
    b"gzip, deflate",
    b"gzip, deflate, br",
    b"gzip, deflate, br, zstd",
    b"br",
    b"zstd",
    b"",
    b"deflate, gzip, br, zstd",
    b"gzip, compress, deflate, br",
];
const ABSENT: u16 = 1 << ACCEPT_ENCODING.len();
const MAX_ENCODING_CHOICES: usize = ACCEPT_ENCODING.len() + 1;
const UNSCOPED: u16 = u16::MAX;
// Leave at least one unused bit so a scoped entry can select every exact
// value and absence without becoming indistinguishable from a triple.
const _: () = assert!(MAX_ENCODING_CHOICES < u16::BITS as usize);

fn encoding_bit(value: &[u8]) -> Option<u16> {
    ACCEPT_ENCODING
        .iter()
        .position(|&v| v == value)
        .map(|i| 1 << i)
}

fn encoding_mask(values: &Bound<'_, PyTuple>) -> PyResult<u16> {
    if values.is_empty() || values.len() > MAX_ENCODING_CHOICES {
        return Err(PyValueError::new_err("invalid static Accept-Encoding list"));
    }
    let mut mask = 0;
    for value in values.iter() {
        let bit = if value.is_none() {
            ABSENT
        } else {
            encoding_bit(value.cast::<PyBytes>()?.as_bytes())
                .ok_or_else(|| PyValueError::new_err("unsupported static Accept-Encoding"))?
        };
        if mask & bit != 0 {
            return Err(PyValueError::new_err("duplicate static Accept-Encoding"));
        }
        mask |= bit;
    }
    Ok(mask)
}

#[pyclass(frozen, immutable_type, name = "_StaticResponses")]
pub(crate) struct StaticResponses(pub(crate) Arc<Table>);

#[derive(Default)]
pub(crate) struct Table(HashMap<Box<[u8]>, Vec<Response>>);

pub(crate) struct Response {
    encodings: u16,
    headers: Box<[ConfiguredResponseHeader]>,
    body: Bytes,
}

#[pymethods]
impl StaticResponses {
    #[classattr]
    fn accept_encoding(py: Python<'_>) -> PyResult<Bound<'_, PyTuple>> {
        PyTuple::new(py, ACCEPT_ENCODING.iter().copied())
    }

    #[classattr]
    const fn accept_encoding_absent() -> bool {
        true
    }

    #[new]
    fn new(entries: &Bound<'_, PyAny>) -> PyResult<Self> {
        let mut table = Table::default();
        let mut remaining = MAX_BYTES;
        // Pull at most the advertised capacity. This is a hint: the application
        // must always implement the full fallback, even for accepted paths.
        for entry in entries.try_iter()?.take(MAX_ENTRIES) {
            let entry = entry?.cast_into::<PyTuple>()?;
            let encodings = match entry.len() {
                3 => UNSCOPED, // Identity for every supported request, including absence.
                4 => encoding_mask(entry.get_item(3)?.cast::<PyTuple>()?)?,
                _ => {
                    return Err(PyValueError::new_err(
                        "expected three or four static entry items",
                    ));
                },
            };
            let path = entry.get_item(0)?.cast_into::<PyBytes>()?;
            let path = path.as_bytes();
            let fields = entry.get_item(1)?.cast_into::<PyTuple>()?;
            let body = entry.get_item(2)?.cast_into_exact::<PyBytes>()?;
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
            let body_len = body.as_bytes().len();
            let mut size = body_len.saturating_add(path.len());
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
                    || matches!(name, b"content-range" | b"set-cookie" | b"trailer")
                {
                    return Err(PyValueError::new_err("invalid static response header"));
                }
                if name == b"content-length" {
                    if has_length
                        || value
                            != body_len
                                .format_into(&mut core::fmt::NumBuffer::new())
                                .as_bytes()
                    {
                        return Err(PyValueError::new_err("invalid static content-length"));
                    }
                    has_length = true;
                }
                size = size.saturating_add(name.len()).saturating_add(value.len());
                if size > remaining {
                    break;
                }
                // Only reuse the spelling: the same fields feed both transports.
                let name =
                    crate::hpack::static_name(name).unwrap_or_else(|| Bytes::copy_from_slice(name));
                headers.push(ConfiguredResponseHeader::new(
                    name,
                    Bytes::copy_from_slice(value),
                ));
            }
            let Some(left) = remaining.checked_sub(size) else {
                break;
            };
            remaining = left;
            let response = Response {
                encodings,
                headers: headers.into_boxed_slice(),
                body: Bytes::from_owner(PyBackedBytes::from(body)),
            };
            response.validate_encoding()?;
            if let Some(variants) = table.0.get_mut(path) {
                if variants
                    .iter()
                    .any(|other| other.encodings & encodings != 0)
                {
                    return Err(PyValueError::new_err(
                        "overlapping static path and Accept-Encoding",
                    ));
                }
                // Most paths have just one or two resident representations.
                variants.reserve_exact(1);
                variants.push(response);
            } else {
                table.0.insert(path.into(), vec![response]);
            }
        }
        Ok(Self(Arc::new(table)))
    }
}

impl Table {
    pub(crate) fn lookup(&self, ctx: &RequestContext) -> Option<&Response> {
        let request = &ctx.request;
        if request.method != Method::GET || !ctx.connection.config.root_path.is_empty() {
            return None;
        }
        let variants = self.0.get(request.path_and_query()?.as_bytes())?;
        let mut accept = None;
        let mut encoding = ABSENT;
        // Unknown fields, including forwarded prefixes, credentials, ranges
        // and conditions, need the application. Never treat a forwarded
        // mount prefix as harmless address metadata.
        for header in request.headers.iter() {
            match header.name().as_bytes() {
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
                b"accept" if accept.is_none() => accept = Some(header.value()),
                b"accept-encoding" if encoding == ABSENT => {
                    encoding = encoding_bit(header.value())?;
                },
                _ => return None,
            }
        }
        // A capacity cutoff can leave any subset of the scoped responses.
        // Neither the first response nor identity is a default in that case.
        variants
            .iter()
            .find(|r| r.encodings & encoding != 0)
            .filter(|r| accept.is_none_or(|value| r.acceptable(value)))
    }
}

impl Response {
    fn validate_encoding(&self) -> PyResult<()> {
        let mut varies = false;
        let mut encoded = false;
        for header in &self.headers {
            let value = header.value();
            match header.name() {
                b"vary" => varies |= header_contains_token(value, b"accept-encoding"),
                b"content-encoding" => {
                    if encoded
                        || self.encodings == UNSCOPED
                        || !protocol_token_is_valid(value)
                        || value == b"*"
                        || value.eq_ignore_ascii_case(b"identity")
                        // Absence permits any coding. Present profiles (which
                        // include the empty field) must explicitly offer it.
                        || ACCEPT_ENCODING.iter().enumerate().any(|(i, field)| {
                            self.encodings & (1 << i) != 0 && !header_contains_token(field, value)
                        })
                    {
                        return Err(PyValueError::new_err("invalid static content-encoding"));
                    }
                    encoded = true;
                },
                _ => {},
            }
        }
        if self.encodings != UNSCOPED && !varies {
            return Err(PyValueError::new_err(
                "static variant must vary on Accept-Encoding",
            ));
        }
        Ok(())
    }

    // A positive match suffices only if *all* ranges are positive. Leave
    // exclusions, parameter precedence and quoted fields to the application.
    fn acceptable(&self, accept: &[u8]) -> bool {
        if accept == b"*/*" {
            return true;
        }
        let mut types = self
            .headers
            .iter()
            .filter(|header| header.name() == b"content-type");
        let Some(media) = types.next().map(ConfiguredResponseHeader::value) else {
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
        CompleteResponse {
            status: FinalResponseStatus::new(status_code::OK).expect("200 is a final status"),
            headers: self
                .headers
                .iter()
                .map(ConfiguredResponseHeader::to_field)
                .collect(),
            directive: ResponseConnectionDirective::None,
            body: self.body.clone().into(),
        }
        .into_events()
    }
}
