//! Lossless exchange of Shapely geometry. Only batch the EWKB export:
//! models, validity, frame conflicts and error order still belong to each
//! receiving operation, just as when reading a scalar or a generator.

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};

use super::{OwnedGeometryItem, PyTypeError, wkb_payload};
use crate::py::functions::bulk_rows::DETACHED_BATCH_ROWS;

fn geometry_class(py: Python<'_>) -> PyResult<Option<Bound<'_, PyAny>>> {
    super::loaded_class(&super::loaded_modules(py)?, "shapely", "Geometry")
}

pub(crate) fn is_shapely_geometry(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    let Some(class) = geometry_class(value.py())? else {
        return Ok(false);
    };
    value.get_type().is_subclass(&class)
}

/// The mapping protocol has neither axis tags nor an SRID. Always use the
/// same EWKB settings for a scalar, a homogeneous batch and a GeoSeries.
pub(super) fn to_wkb<'py>(value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    let py = value.py();
    let options = PyDict::new(py);
    options.set_item(pyo3::intern!(py, "include_srid"), true)?;
    // Shapely 2.0 defaults to three ordinates even if linked against
    // a GEOS which stores ZM. Request all supported axes explicitly.
    let shapely = py.import("shapely")?;
    let version = shapely
        .getattr(pyo3::intern!(py, "geos_version"))?
        .extract::<(u32, u32, u32)>()?;
    if version >= (3, 12, 0) {
        options.set_item(pyo3::intern!(py, "output_dimension"), 4)?;
    }
    shapely
        .getattr(pyo3::intern!(py, "to_wkb"))?
        .call((value,), Some(&options))
}

/// EWKB exported from a Planar geometry is not an anonymous WKB buffer.
pub(crate) enum GeometryInputRow<'py> {
    Original(Bound<'py, PyAny>),
    Shapely(Bound<'py, PyAny>),
}

impl<'py> AsRef<Bound<'py, PyAny>> for GeometryInputRow<'py> {
    fn as_ref(&self) -> &Bound<'py, PyAny> {
        match self {
            Self::Original(value) | Self::Shapely(value) => value,
        }
    }
}

impl GeometryInputRow<'_> {
    pub(crate) fn capture(
        &self,
        policy: super::FeaturePolicy,
    ) -> PyResult<Option<OwnedGeometryItem>> {
        match self {
            Self::Original(value) => super::own_geometry_item(value, policy),
            Self::Shapely(bytes) => Ok(Some(OwnedGeometryItem::Shapely(wkb_payload(bytes)?))),
        }
    }
}

/// Vectorize a leading run of Shapely objects in a concrete batch. Nulls
/// don't select the scalar path. Stop at the first other carrier so that its
/// own capture happens before the source advances again. Streams never peek.
pub(crate) fn geometry_inputs<'py>(
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    batch_capacity: Option<usize>,
) -> impl Iterator<Item = PyResult<GeometryInputRow<'py>>> {
    let mut iter = iter.peekable();
    let mut pending = Vec::new().into_iter();
    let mut probe = batch_capacity;
    std::iter::from_fn(move || {
        if let Some(item) = pending.next() {
            return Some(Ok(item));
        }
        let first = iter.next()?;
        Some(first.and_then(|first| {
            let Some(capacity) = probe else {
                return Ok(GeometryInputRow::Original(first));
            };
            if first.is_none() {
                return Ok(GeometryInputRow::Original(first));
            }
            probe = None;
            if crate::exact_geometry(&first).is_some() {
                return Ok(GeometryInputRow::Original(first));
            }
            let py = first.py();
            let Some(class) = geometry_class(py)? else {
                return Ok(GeometryInputRow::Original(first));
            };
            if !first.get_type().is_subclass(&class)? {
                return Ok(GeometryInputRow::Original(first));
            }
            let mut rows = Vec::with_capacity(capacity.min(DETACHED_BATCH_ROWS));
            rows.push(first);
            while rows.len() < DETACHED_BATCH_ROWS
                && let Some(Ok(next)) = iter.peek()
                && (next.is_none() || next.get_type().is_subclass(&class)?)
            {
                crate::check_python_signals(py, rows.len())?;
                rows.push(iter.next().expect("peeked row")?);
            }
            if rows.len() == DETACHED_BATCH_ROWS {
                probe = Some(capacity.saturating_sub(DETACHED_BATCH_ROWS));
            }
            let snapshot = PyTuple::new(py, rows)?;
            let exported = to_wkb(snapshot.as_any())?;
            let invalid =
                || PyTypeError::new_err("Shapely EWKB export must preserve row positions");
            if exported.len()? != snapshot.len()
                || exported.getattr("ndim")?.extract::<usize>()? != 1
            {
                return Err(invalid());
            }
            let mut result = Vec::with_capacity(snapshot.len());
            for (original, bytes) in snapshot.iter_borrowed().zip(exported.try_iter()?) {
                let bytes = bytes?;
                if original.is_none() != bytes.is_none() {
                    return Err(invalid());
                }
                result.push(if bytes.is_none() {
                    GeometryInputRow::Original(bytes)
                } else {
                    GeometryInputRow::Shapely(bytes)
                });
            }
            if result.len() != snapshot.len() {
                return Err(invalid());
            }
            pending = result.into_iter();
            Ok(pending.next().expect("at least one Shapely geometry"))
        }))
    })
}
