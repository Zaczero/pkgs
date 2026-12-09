//! Binary-op operand classification: a Python argument resolved once into a
//! scalar `Geometry` or a `GeometryArray`, plus the native-type extractors.

use crate::broadcast::{
    Bound, GeoJsonDecodeContext, PyAny, PyAnyMethods as _, PyErr, PyGeometry, PyGeometryArray,
    PyResult, PyTypeError, PyTypeMethods as _, coerce_geojson_geometry_value, crs_arc,
    ensure_same_len, is_mapping_like, is_one_byte_buffer,
};
use crate::geometry::space::{ModelConstraint, Space};
use crate::py::support::geojson::parse_geojson_geometry_mapping;
#[cfg(test)]
use crate::test_support::binary_dispatch_counters;

pub(crate) fn parse_wkb_geometry(value: &[u8]) -> crate::error::Result<PyGeometry> {
    let geometry = crate::io::parse_wkb(value)?;
    let crs = crate::io::crs_from_optional_srid(geometry.srid)?;
    Ok(PyGeometry::with_frame(
        geometry.shape,
        Space::new_planar(crs.map(crs_arc), None)?,
    ))
}

/// The canonical "wrong argument type" error for the dispatch helpers, owned in
/// one place instead of repeating the literal at every operand check.
pub(crate) fn expected_geometry_or_array() -> PyErr {
    PyTypeError::new_err("expected Geometry or GeometryArray")
}

/// The value-aware form: a foreign geometry object (shapely, geojson, ...)
/// exposing ``__geo_interface__`` gets a conversion hint instead of a bare
/// type error — the ecosystem's duck type is the #1 mixed-object mistake.
pub(crate) fn expected_geometry_or_array_for(value: &Bound<'_, PyAny>) -> PyErr {
    if value
        .getattr_opt(pyo3::intern!(value.py(), "__geo_interface__"))
        .unwrap_or(None)
        .is_some()
    {
        return PyTypeError::new_err(
            "expected Geometry or GeometryArray, got a foreign geometry object; \
             convert it with gometry.from_geojson(obj) (reads __geo_interface__)",
        );
    }
    expected_geometry_or_array()
}

/// `classify_input` with the canonical error baked in — the one spelling for
/// "this operand must be a Geometry or GeometryArray".
pub(crate) fn classify_required<'a>(value: &'a Bound<'_, PyAny>) -> PyResult<GeometryInput<'a>> {
    #[cfg(test)]
    binary_dispatch_counters::classification();
    classify_input(value).ok_or_else(|| expected_geometry_or_array_for(value))
}

/// One operand of a binary op, resolved once: a scalar `Geometry` or a
/// `GeometryArray`. The classifier behind every binary broadcast.
#[derive(Clone, Copy)]
pub(crate) enum GeometryInput<'a> {
    One(&'a PyGeometry),
    Many(&'a PyGeometryArray),
}

impl<'a> GeometryInput<'a> {
    /// Complete context of this scalar or column, retained on empty selections.
    pub(crate) const fn space(self) -> &'a Space {
        match self {
            Self::One(geometry) => &geometry.frame,
            Self::Many(array) => &array.frame,
        }
    }

    /// Model constraint of a whole operand when no actual row pair exists.
    /// Empty/all-missing columns retain their declared model. Present columns
    /// inspect row kinds only, without materializing packed coordinate payloads.
    pub(crate) fn model_constraint(self) -> ModelConstraint {
        match self {
            Self::One(geometry) => ModelConstraint::of(geometry.shape.shape()),
            Self::Many(array) => {
                if array.len() == 0
                    || array
                        .missing()
                        .is_some_and(|mask| mask.present_count() == 0)
                {
                    return ModelConstraint::Declared;
                }
                match array.storage().uniform_kind() {
                    Some(
                        crate::geometry::GeometryKind::Point
                        | crate::geometry::GeometryKind::MultiPoint,
                    ) => ModelConstraint::Points,
                    Some(_) => ModelConstraint::Declared,
                    None => {
                        if array
                            .row_operation()
                            .present_rows()
                            .all(|row| row.row().model_constraint() == ModelConstraint::Points)
                        {
                            ModelConstraint::Points
                        } else {
                            ModelConstraint::Declared
                        }
                    },
                }
            },
        }
    }
}

pub(crate) fn classify_input<'a>(value: &'a Bound<'_, PyAny>) -> Option<GeometryInput<'a>> {
    exact_geometry(value)
        .map(GeometryInput::One)
        .or_else(|| exact_geometry_array(value).map(GeometryInput::Many))
}

pub(crate) fn exact_geometry<'a>(value: &'a Bound<'_, PyAny>) -> Option<&'a PyGeometry> {
    // `cast` (not `cast_exact`) so the typed leaf subclasses (Point, Polygon, …)
    // are accepted as geometries — every returned geometry is now a subclass.
    value.cast::<PyGeometry>().ok().map(pyo3::Bound::get)
}

pub(crate) fn exact_geometry_array<'a>(value: &'a Bound<'_, PyAny>) -> Option<&'a PyGeometryArray> {
    value
        .cast_exact::<PyGeometryArray>()
        .ok()
        .map(pyo3::Bound::get)
}

/// Validate the structural contract for a Many×Many broadcast. Length is
/// checked before frame compatibility so the error does not depend on any
/// storage or metric work.
pub(crate) fn validate_paired_arrays(
    left: &PyGeometryArray,
    right: &PyGeometryArray,
    operation: &str,
) -> PyResult<Space> {
    #[cfg(test)]
    binary_dispatch_counters::paired_array_validation();
    ensure_same_len(left.len(), right.len())?;
    let frame = {
        #[cfg(test)]
        binary_dispatch_counters::frame_resolution();
        left.frame.compatible(&right.frame, operation)?
    };
    Ok(frame)
}

/// Resolve one array element: a native `Geometry`, a GeoJSON mapping, or any
/// object exposing ``__geo_interface__`` (Shapely and other adapters).
///
/// Mapping / interface rows use the single shared GeoJSON Shape+Space coercer
/// with the caller's [`LegacyGeoJsonCrsPolicy`] so legacy ``crs`` is reconciled
/// semantically (``IgnoreAxisOrder``) before generic frame equality.
pub(crate) fn coerce_geometry(
    item: &Bound<'_, PyAny>,
    policy: crate::io::LegacyGeoJsonCrsPolicy<'_>,
) -> PyResult<PyGeometry> {
    if let Some(geometry) = exact_geometry(item) {
        return Ok(geometry.clone());
    }
    if is_one_byte_buffer(item)? {
        let bytes = crate::copy_wkb_payload(item)?;
        return Ok(item.py().detach(move || parse_wkb_geometry(&bytes))?);
    }
    // Mapping or ``__geo_interface__``: classify without enumerating keys
    // (one-shot keys() streams), then parse once via the keystone.
    let geojson_value = if is_mapping_like(item)? {
        Some(parse_geojson_geometry_mapping(item)?)
    } else if let Some(interface) =
        item.getattr_opt(pyo3::intern!(item.py(), "__geo_interface__"))?
    {
        Some(parse_geojson_geometry_mapping(&interface)?)
    } else {
        None
    };
    if let Some(value) = geojson_value {
        return Ok(item.py().detach(move || {
            let Some((shape, frame)) = coerce_geojson_geometry_value(
                &value,
                GeoJsonDecodeContext::GeometryLike,
                policy,
                None,
            )?
            else {
                return Err(crate::io::IoError::geojson(
                    "Feature has null geometry (an unlocated feature); use \
                     from_geojson to retain its properties and ID",
                ));
            };
            Ok(PyGeometry::with_frame(shape, frame))
        })?);
    }
    if item.cast::<pyo3::types::PyString>().is_ok() {
        return Err(PyTypeError::new_err(
            "expected Geometry, got a str; strings parse via from_wkt/from_geojson",
        ));
    }
    Err(PyTypeError::new_err(format!(
        "expected Geometry, got {}",
        item.get_type()
            .name()
            .map_or_else(|_| "<unknown>".to_owned(), |name| name.to_string())
    )))
}
