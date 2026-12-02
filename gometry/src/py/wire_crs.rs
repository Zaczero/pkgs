//! Resolve and reconcile CRS metadata carried by wire identifiers.
//!
//! Python mappings are admitted once at the boundary; scalar, bulk, and Arrow
//! readers resolve each encountered identifier through that namespace or the
//! standalone EPSG registry before publishing a shared frame.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use pyo3::exceptions::{PyKeyError, PyTypeError};
use pyo3::prelude::*;

use crate::crs::frame;
use crate::crs::frame::FrameError;
use crate::geometry::space::WireConvention;
use crate::{Crs, GeometryError, crs_arc, io, parse_crs};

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

pub(crate) fn resolve_wire_srid_with_convention(
    srid: Option<NonZeroU32>,
    namespace: Option<&InputNamespace>,
    convention: Option<WireConvention>,
) -> PyResult<Option<Crs>> {
    srid.map(|code| resolve_code(code, namespace, convention))
        .transpose()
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

/// Resolve each encountered EWKB/EWKT SRID once for one frame-admission pass.
///
/// A wire convention may derive an effective payload CRS from the resolved
/// catalog definition before rows compare or publish their shared frame.
struct SridCrsCache {
    resolved: BTreeMap<NonZeroU32, smol_str::SmolStr>,
    namespace: Option<InputNamespace>,
    convention: Option<WireConvention>,
}

impl SridCrsCache {
    pub(crate) const fn with_convention(
        namespace: Option<InputNamespace>,
        convention: Option<WireConvention>,
    ) -> Self {
        Self {
            resolved: BTreeMap::new(),
            namespace,
            convention,
        }
    }

    /// Resolve a nonzero `srid` through the supplied namespace or the standalone
    /// EPSG registry, reusing the result for every repeated occurrence.
    fn resolve(&mut self, code: NonZeroU32) -> PyResult<Crs> {
        if let Some(crs) = self.resolved.get(&code) {
            return Ok(crs.clone());
        }
        let crs = resolve_code(code, self.namespace.as_ref(), self.convention)?;
        self.resolved.insert(code, crs.clone());
        Ok(crs)
    }
}

pub(crate) enum SharedRowCrs {
    Unseen,
    Shared(Option<Crs>),
}

impl SharedRowCrs {
    /// One shared CRS across the bulk rows: with an explicit ``crs=`` every
    /// embedded SRID already matched it (the conflict guard runs per row),
    /// and without one every row must agree with row 0. Conflicts use the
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
    /// SRIDs already matched it), else whatever row 0 established.
    pub(crate) fn into_crs(self, fallback: Option<Crs>) -> Option<Crs> {
        match (fallback, self) {
            (Some(fallback), _) => Some(fallback),
            (None, Self::Shared(crs)) => crs,
            (None, Self::Unseen) => None,
        }
    }
}

/// Shared effective frame across present bulk rows.
enum SharedSridFrame {
    /// No present row admitted yet.
    Unseen,
    /// Rows with this source identifier agree on one effective CRS. The CRS
    /// stays unresolved until a different identifier requires comparison or
    /// the common frame is published.
    Agreed {
        srid: Option<NonZeroU32>,
        crs: Option<Crs>,
    },
}

/// Serialized-frame admission: resolve source identifiers, compare effective
/// frames across rows, check explicit/storage CRS on each row, and yield one
/// shared final [`Crs`]. Replaces per-row `SharedRowCrs` clone/compare on
/// Arrow WKB, BinaryView, bulk `from_wkb`, EWKT, and pickle.
pub(crate) struct SridFrameAdmission {
    /// Explicit caller `crs=` (wins the final frame when set).
    explicit: Option<Crs>,
    /// Arrow storage CRS (or other non-SRID payload frame), used as fallback
    /// when `explicit` is absent.
    storage: Option<Crs>,
    /// First present row's effective CRS agreement.
    shared_crs: SharedSridFrame,
    cache: SridCrsCache,
}

impl SridFrameAdmission {
    pub(crate) const fn new(
        explicit: Option<Crs>,
        storage: Option<Crs>,
        namespace: Option<InputNamespace>,
    ) -> Self {
        Self::with_convention(explicit, storage, namespace, None)
    }

    /// Create a frame admission that interprets SRID definitions under a
    /// coordinate-format convention. Explicit/storage frames are already
    /// resolved for that convention by the caller.
    pub(crate) const fn with_convention(
        explicit: Option<Crs>,
        storage: Option<Crs>,
        namespace: Option<InputNamespace>,
        convention: Option<WireConvention>,
    ) -> Self {
        Self {
            explicit,
            storage,
            shared_crs: SharedSridFrame::Unseen,
            cache: SridCrsCache::with_convention(namespace, convention),
        }
    }

    /// Admit one present row's normalized embedded SRID (`None` = plain WKB).
    /// Null/missing rows must not call this (they establish no CRS).
    ///
    /// `source` is the conflict label (`"EWKB SRID"` / `"EWKT SRID"`).
    pub(crate) fn admit_srid(
        &mut self,
        srid: Option<NonZeroU32>,
        row: usize,
        context: &str,
        source: &str,
    ) -> PyResult<()> {
        if let Some(code) = srid
            && (self.explicit.is_some() || self.storage.is_some())
        {
            let embedded = self.cache.resolve(code)?;
            if let Some(explicit) = self.explicit.as_deref() {
                guard_embedded_crs_conflict(Some(&embedded), Some(explicit), source)?;
            }
            if let Some(storage) = self.storage.as_deref() {
                guard_embedded_crs_conflict(Some(&embedded), Some(storage), source)?;
            }
        }
        if self.explicit.is_none() && self.storage.is_none() {
            match &mut self.shared_crs {
                SharedSridFrame::Unseen => {
                    self.shared_crs = SharedSridFrame::Agreed { srid, crs: None };
                },
                SharedSridFrame::Agreed {
                    srid: first_srid,
                    crs: first_crs,
                } if *first_srid != srid => {
                    let first = match first_crs {
                        Some(crs) => Some(crs.clone()),
                        None => first_srid
                            .map(|code| self.cache.resolve(code).map(crs_arc))
                            .transpose()?,
                    };
                    let other = srid
                        .map(|code| self.cache.resolve(code).map(crs_arc))
                        .transpose()?;
                    let agrees = match (first.as_ref(), other.as_ref()) {
                        (None, None) => true,
                        (Some(first), Some(other)) => frame::crs_operationally_equal(first, other)?,
                        _ => false,
                    };
                    if !agrees {
                        return Err(crate::error::Error::from(FrameError::SharedCrs {
                            context: context.into(),
                            index: row,
                            first,
                            other,
                        })
                        .into());
                    }
                    *first_crs = first;
                },
                SharedSridFrame::Agreed { .. } => {},
            }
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
            let path_context = format!("{context} at {path}");
            let path_source = format!("{source} at {path}");
            self.admit_srid(Some(*code), row, &path_context, &path_source)?;
        }
        Ok(())
    }

    /// Finish: one shared final CRS. Explicit wins; else storage; else the
    /// resolved shared SRID.
    pub(crate) fn finish(mut self) -> PyResult<Option<Crs>> {
        if let Some(explicit) = self.explicit {
            return Ok(Some(explicit));
        }
        if let Some(storage) = self.storage {
            return Ok(Some(storage));
        }
        match self.shared_crs {
            SharedSridFrame::Unseen => Ok(None),
            SharedSridFrame::Agreed { srid, crs } => crs.map_or_else(
                || {
                    srid.map(|code| self.cache.resolve(code).map(crs_arc))
                        .transpose()
                },
                |crs| Ok(Some(crs)),
            ),
        }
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
            source: source.into(),
        }
        .into());
    }
    Ok(())
}

/// After a successful conflict guard, prefer an explicit wire-alias CRS when
/// the embedded SRID is exactly that alias's EPSG code (restores CRS84 after
/// an EWKB round-trip). Otherwise keep the embedded CRS.
pub(crate) fn prefer_wire_alias_crs(embedded: Option<Crs>, explicit: Option<&Crs>) -> Option<Crs> {
    match (embedded, explicit) {
        (Some(embedded), Some(explicit))
            if io::is_wire_alias_restore(explicit.as_str(), embedded.as_str()) =>
        {
            Some(explicit.clone())
        },
        (embedded, _) => embedded,
    }
}

/// Reconcile one embedded wire CRS with the caller's fallback CRS.
pub(crate) fn resolve_wire_crs(
    embedded: Option<Crs>,
    fallback: Option<&Crs>,
    source: &str,
) -> PyResult<Option<Crs>> {
    guard_embedded_crs_conflict(embedded.as_deref(), fallback.map(Crs::as_str), source)?;
    Ok(prefer_wire_alias_crs(embedded, fallback).or_else(|| fallback.cloned()))
}

/// Split an optional EWKT ``SRID=<code>;`` prefix from a WKT string,
/// returning the WKT body and the normalized embedded SRID.
///
/// `None` means no CRS (missing prefix or PostGIS SRID 0). Nonzero codes are
/// unresolved — callers resolve them through [`io::crs_from_srid`].
/// Does `text` carry the EWKT `SRID=` prefix?
///
/// The ONE rule [`split_ewkt_srid`] and `validation::is_wkt_string` genuinely
/// share. They are otherwise different jobs — a parser and a classifier — so
/// they are NOT merged; but this predicate was written out twice, and if the
/// prefix rule ever changed the classifier would silently stop recognizing
/// EWKT and `require` would misroute it to the GeoJSON decoder.
///
/// Case-insensitive and leading-whitespace tolerant, matching PostGIS.
pub(crate) fn has_ewkt_srid_prefix(text: &str) -> bool {
    text.trim_start()
        .get(..5)
        .is_some_and(|head| head.eq_ignore_ascii_case("SRID="))
}

pub(crate) fn split_ewkt_srid(text: &str) -> crate::error::Result<(&str, Option<NonZeroU32>)> {
    // The EWKT prefix is `SRID=<code>;` — recognized ASCII-case-insensitively
    // and after any leading whitespace, matching PostGIS's lenient acceptance.
    // A bare WKT body is returned verbatim (the WKT parser trims it itself).
    let trimmed = text.trim_start();
    if !has_ewkt_srid_prefix(text) {
        return Ok((text, None));
    }
    let rest = trimmed
        .get(5..)
        .ok_or_else(|| io::IoError::wkt("expected EWKT 'SRID=<code>;<wkt>'"))?;
    let Some((code, body)) = rest.split_once(';') else {
        return Err(io::IoError::wkt("expected EWKT 'SRID=<code>;<wkt>'"));
    };
    let code: u32 = code
        .trim()
        .parse()
        .map_err(|_| io::IoError::wkt(format!("EWKT SRID {code:?}; expected an EPSG code")))?;
    Ok((body, io::normalize_wire_srid(Some(code))))
}

pub(crate) fn rebase_ewkt_parse_error(
    error: crate::error::Error,
    text: &str,
    body: &str,
) -> crate::error::Error {
    error.with_parse_position_offset(text.len().saturating_sub(body.len()))
}
