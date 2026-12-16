//! Resolve and reconcile CRS metadata carried by wire identifiers.
//!
//! Python mappings are admitted once at the boundary; scalar, bulk, and Arrow
//! readers resolve each encountered identifier through that namespace or the
//! standalone EPSG registry before publishing a shared frame.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use pyo3::exceptions::{PyKeyError, PyTypeError};
use pyo3::prelude::*;

use crate::crs::frame;
use crate::crs::frame::FrameError;
use crate::geometry::space::WireConvention;
use crate::{Crs, GeometryError, Space, io, parse_crs};

/// Parse the declared ring-side convention at the Python boundary.
pub(crate) fn parse_wire_convention(value: Option<&str>) -> PyResult<Option<WireConvention>> {
    value
        .map(|value| match value {
            "left" => Ok(WireConvention::Left),
            "smaller" => Ok(WireConvention::Smaller),
            "postgis_geography" => Ok(WireConvention::PostgisGeography),
            _ => Err(GeometryError::new_err(
                "convention must be 'left', 'smaller', or 'postgis_geography'",
            )),
        })
        .transpose()
}

/// Operation-owned database namespace. A lookup attaches only for a referenced key;
/// the caller retains native frame definitions, not Python objects, in published values.
#[derive(Clone)]
pub(crate) struct InputNamespace(Arc<Py<PyAny>>);

impl InputNamespace {
    fn lookup(&self, code: NonZeroU32) -> PyResult<Crs> {
        Python::attach(|py| {
            let value = self.0.bind(py).get_item(code.get()).map_err(|err| {
                if err.is_instance_of::<PyKeyError>(py) {
                    PyErr::from(crate::crs::CrsError::message(format!(
                        "SRID {code} is not present in the supplied srids namespace"
                    )))
                } else {
                    err
                }
            })?;
            parse_crs(Some(&value))?
                .ok_or_else(|| PyTypeError::new_err("srids values must be CRS values, not None"))
        })
    }
}

/// Admit the mapping protocol without copying or enumerating the catalog.
pub(crate) fn parse_srid_namespace(
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<InputNamespace>> {
    value
        .map(|value| {
            if !crate::is_mapping_like(value)? {
                return Err(PyTypeError::new_err(
                    "srids must be a mapping of integer identifiers to CRS values",
                ));
            }
            Ok(InputNamespace(Arc::new(value.clone().unbind())))
        })
        .transpose()
}

fn resolve_code(
    code: NonZeroU32,
    namespace: Option<&InputNamespace>,
    convention: Option<WireConvention>,
) -> PyResult<Crs> {
    let catalog = match namespace {
        Some(mapping) => mapping.lookup(code)?,
        None => io::crs_from_srid(code)?,
    };
    if convention == Some(WireConvention::PostgisGeography) {
        Ok(crate::crs::postgis_geography_payload_crs(&catalog)?)
    } else {
        Ok(catalog)
    }
}

/// Prepare the one possible nonzero destination identity before handing the writer native data.
pub(crate) fn output_namespace(
    value: Option<&Bound<'_, PyAny>>,
    selection: io::SridSelection,
    crs: Option<&str>,
    present: bool,
    convention: Option<WireConvention>,
) -> PyResult<Option<io::DestinationCrs>> {
    let Some(mapping) = parse_srid_namespace(value)? else {
        return Ok(None);
    };
    let id = match selection {
        io::SridSelection::Auto => io::automatic_srid_code(crs),
        io::SridSelection::Explicit(id) => Some(id),
        io::SridSelection::Omit => None,
    };
    let Some(id) = id.and_then(NonZeroU32::new).filter(|_| present) else {
        return Ok(None);
    };
    Ok(Some(io::DestinationCrs(resolve_code(
        id,
        Some(&mapping),
        convention,
    )?)))
}

pub(crate) enum SharedRowCrs {
    Unseen,
    Shared(Option<Crs>),
}

impl SharedRowCrs {
    /// One shared CRS across the bulk rows: with an explicit ``crs=`` every
    /// embedded SRID already matched it (the conflict guard runs per row),
    /// and otherwise every present row must agree with the first. Conflicts use the
    /// geometry frame-admission boundary's `SharedCrs` error.
    ///
    /// A CRS-free row against a shared frame established by an embedded SRID
    /// (or vice versa) is a mismatch when no explicit payload/argument CRS
    /// covers both — the silent stamp of an SRID onto plain rows is forbidden.
    pub(crate) fn admit(
        &mut self,
        row_crs: Option<Crs>,
        fallback: Option<&Crs>,
        row: usize,
        context: &str,
    ) -> crate::error::Result<()> {
        match self {
            Self::Unseen => *self = Self::Shared(row_crs),
            Self::Shared(existing) if fallback.is_none() => {
                let agrees = match (existing.as_ref(), row_crs.as_ref()) {
                    (None, None) => true,
                    (Some(left), Some(right)) => frame::crs_operationally_equal(left, right)?,
                    _ => false,
                };
                if !agrees {
                    return Err(FrameError::SharedCrs {
                        context: context.into(),
                        index: row,
                        first: existing.clone(),
                        other: row_crs,
                    }
                    .into());
                }
            },
            Self::Shared(_) => {},
        }
        Ok(())
    }

    /// The frame the rows agreed on: an explicit ``crs=`` wins (embedded
    /// SRIDs already matched it), else what the first present row established.
    pub(crate) fn into_crs(self, fallback: Option<Crs>) -> Option<Crs> {
        match (fallback, self) {
            (Some(fallback), _) => Some(fallback),
            (None, Self::Shared(crs)) => crs,
            (None, Self::Unseen) => None,
        }
    }
}

/// A complete unreferenced Space is an assertion, not an absent CRS hint.
enum SridSource {
    Unreferenced,
    Declared { primary: Crs, storage: Option<Crs> },
    Rows(SharedRowCrs),
}

/// One wire column has one effective frame. Resolve and check each identifier
/// on its first row; only successful admissions can reach a later row.
pub(crate) struct SridFrameAdmission {
    source: SridSource,
    namespace: Option<InputNamespace>,
    convention: Option<WireConvention>,
    admitted: BTreeSet<NonZeroU32>,
}

impl SridFrameAdmission {
    pub(crate) fn new(
        explicit: Option<Crs>,
        storage: Option<Crs>,
        namespace: Option<InputNamespace>,
    ) -> Self {
        let source = match (explicit, storage) {
            (Some(primary), storage) => SridSource::Declared { primary, storage },
            (None, Some(primary)) => SridSource::Declared {
                primary,
                storage: None,
            },
            (None, None) => SridSource::Rows(SharedRowCrs::Unseen),
        };
        Self {
            source,
            namespace,
            convention: None,
            admitted: BTreeSet::new(),
        }
    }

    /// The caller reconciles any column metadata with the complete Space
    /// before admitting values, including for all-missing and empty columns.
    pub(crate) fn with_complete_space(
        space: &Space,
        storage: Option<Crs>,
        namespace: Option<InputNamespace>,
    ) -> Self {
        let mut frame = Self::new(space.crs_owned(), storage, namespace);
        if space.is_unreferenced() {
            frame.source = SridSource::Unreferenced;
        }
        frame
    }

    pub(crate) const fn with_convention(mut self, convention: Option<WireConvention>) -> Self {
        self.convention = convention;
        self
    }

    pub(crate) const fn current_crs(&self) -> Option<&Crs> {
        match &self.source {
            SridSource::Declared { primary, .. } => Some(primary),
            SridSource::Unreferenced | SridSource::Rows(SharedRowCrs::Unseen) => None,
            SridSource::Rows(SharedRowCrs::Shared(crs)) => crs.as_ref(),
        }
    }

    /// Publishing an empty first batch commits its unreferenced frame. Later
    /// batches cannot supply a CRS retroactively or stamp an earlier EWKB
    /// label onto a plain WKB record.
    pub(crate) fn commit(&mut self) {
        if matches!(self.source, SridSource::Rows(SharedRowCrs::Unseen)) {
            self.source = SridSource::Unreferenced;
        }
    }

    pub(crate) fn namespace_owner(&self) -> Option<&Py<PyAny>> {
        self.namespace.as_ref().map(|mapping| mapping.0.as_ref())
    }

    pub(crate) fn parse_wkb(&self, bytes: &[u8]) -> crate::error::Result<io::WireGeometry> {
        if self.namespace.is_some() {
            io::parse_wkb_with_namespace(bytes)
        } else {
            io::parse_wkb(bytes)
        }
    }

    fn admit_srid(
        &mut self,
        srid: Option<NonZeroU32>,
        row: usize,
        context: &str,
        source: &str,
    ) -> PyResult<()> {
        let embedded = match srid {
            Some(code) if !self.admitted.insert(code) => return Ok(()),
            Some(code) => Some(resolve_code(
                code,
                self.namespace.as_ref(),
                self.convention,
            )?),
            None => None,
        };
        match &mut self.source {
            SridSource::Unreferenced => {
                if embedded.is_some() {
                    return Err(crate::error::Error::from(FrameError::CrsMismatch {
                        operation: context.into(),
                        left: None,
                        right: embedded,
                    })
                    .into());
                }
            },
            SridSource::Declared { primary, storage } => {
                guard_embedded_crs_conflict(embedded.as_deref(), Some(primary.as_str()), source)?;
                guard_embedded_crs_conflict(embedded.as_deref(), storage.as_deref(), source)?;
            },
            SridSource::Rows(shared) => shared.admit(embedded, None, row, context)?,
        }
        Ok(())
    }

    /// Admit all SRID identifiers collected from one nested WKB value.
    ///
    /// With a namespace, numerically distinct identifiers are resolved and
    /// compared by effective CRS. The member path is retained in failures.
    pub(crate) fn admit_parsed_srids(
        &mut self,
        srid: Option<NonZeroU32>,
        namespace_srids: Option<&[(NonZeroU32, String)]>,
        row: usize,
        context: &str,
        source: &str,
    ) -> PyResult<()> {
        let Some(namespace_srids) = namespace_srids else {
            return self.admit_srid(srid, row, context, source);
        };
        if namespace_srids.is_empty() {
            return self.admit_srid(None, row, context, source);
        }
        for (code, path) in namespace_srids {
            if self.admitted.contains(code) {
                continue;
            }
            let path_context = format!("{context} at {path}");
            let path_source = format!("{source} at {path}");
            self.admit_srid(Some(*code), row, &path_context, &path_source)?;
        }
        Ok(())
    }
}

pub(crate) fn guard_embedded_crs_conflict(
    embedded: Option<&str>,
    explicit: Option<&str>,
    source: &str,
) -> crate::error::Result<()> {
    if let (Some(embedded), Some(explicit)) = (embedded, explicit)
        && embedded != explicit
        && !io::is_wire_alias_restore(explicit, embedded)
        && !frame::crs_labels_operationally_equal(embedded, explicit)?
    {
        return Err(FrameError::EmbeddedCrsConflict {
            explicit: explicit.into(),
            embedded: embedded.into(),
            origin: source.into(),
        }
        .into());
    }
    Ok(())
}

/// Keep the caller's spelling (including CRS84) after agreement. Use the
/// embedded label only when the caller supplied no CRS.
pub(crate) fn resolve_wire_crs(
    embedded: Option<Crs>,
    fallback: Option<&Crs>,
    source: &str,
) -> PyResult<Option<Crs>> {
    guard_embedded_crs_conflict(embedded.as_deref(), fallback.map(Crs::as_str), source)?;
    Ok(fallback.cloned().or(embedded))
}

/// Shared by EWKT parsing and the WKT/GeoJSON classifier in `require`.
pub(crate) fn strip_ewkt_prefix(trimmed: &str) -> Option<&str> {
    let (head, rest) = trimmed.split_at_checked(5)?;
    head.eq_ignore_ascii_case("SRID=").then_some(rest)
}

fn split_ewkt_srid(text: &str) -> crate::error::Result<(&str, Option<NonZeroU32>)> {
    // The EWKT prefix is `SRID=<code>;` — recognized ASCII-case-insensitively
    // and after any leading whitespace, matching PostGIS's lenient acceptance.
    // A bare WKT body is returned verbatim (the WKT parser trims it itself).
    let Some(rest) = strip_ewkt_prefix(text.trim_start()) else {
        return Ok((text, None));
    };
    let Some((code, body)) = rest.split_once(';') else {
        return Err(io::IoError::wkt("expected EWKT 'SRID=<code>;<wkt>'"));
    };
    let code: u32 = code
        .trim()
        .parse()
        .map_err(|_| io::IoError::wkt(format!("EWKT SRID {code:?}; expected an EPSG code")))?;
    Ok((body, io::normalize_wire_srid(Some(code))))
}

fn rebase_ewkt_parse_error(
    error: crate::error::Error,
    text: &str,
    body: &str,
) -> crate::error::Error {
    error.with_parse_position_offset(text.len().saturating_sub(body.len()))
}

/// Parse the full record before consulting its CRS namespace, as for WKB.
pub(crate) fn parse_wkt_row(source: &str) -> crate::error::Result<io::WireGeometry> {
    let (body, srid) = split_ewkt_srid(source)?;
    Ok(io::WireGeometry {
        shape: io::parse_wkt(body).map_err(|error| rebase_ewkt_parse_error(error, source, body))?,
        srid,
        namespace_srids: None,
    })
}
