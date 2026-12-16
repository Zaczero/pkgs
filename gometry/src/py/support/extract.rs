use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyString, PyTypeMethods as _};

use crate::boundary::FloatInput;
use crate::crs::frame::Frame;
use crate::geometry::space::GeometryModel;
use crate::geometry::{MOrdinate, Point, Shape, ZOrdinate};
use crate::io::LegacyGeoJsonCrsPolicy;
use crate::py::errors;
use crate::py::errors::GeometryError;
use crate::py::functions::bulk_rows::{StreamedRow, native_geometry_rows};
use crate::py::numpy::reject_masked_array;
use crate::py::support::{
    Bound, InvalidGeometryError, PyAny, PyAnyMethods as _, PyErr, PyGeometry, PyGeometryArray,
    PyResult, PyTypeError, Python, Space, Value, classify_input, exact_geometry,
    float_values_at_most, float_values_exact, mapping_as_dict,
};

pub(crate) fn point_xy(shape: &Shape) -> PyResult<(f64, f64)> {
    let Shape::Point(point) = shape else {
        return Err(errors::geometry_type_err_with(
            "expected Point geometry",
            "Point",
            Some(shape.geometry_type()),
        ));
    };
    Ok((point.x, point.y))
}

pub(crate) enum OwnedBytes {
    Backed(PyBackedBytes),
    Copied(Vec<u8>),
}

impl OwnedBytes {
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Backed(bytes) => bytes.as_ref(),
            Self::Copied(bytes) => bytes,
        }
    }
}

pub(crate) fn exact_backed_bytes(value: &Bound<'_, PyAny>) -> Option<PyBackedBytes> {
    value
        .cast::<PyBytes>()
        .ok()
        .map(|bytes| bytes.clone().into())
}

/// A whole table can project its existing geometry column even when empty.
fn feature_geometries<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyGeometryArray>>> {
    let py = value.py();
    if value.is_instance(super::features_type(py)?)? {
        return Ok(Some(
            value
                .getattr(pyo3::intern!(py, "geometries"))?
                .cast_into_exact()?,
        ));
    }
    Ok(None)
}

/// Resolve a column before its scalar/row decision. A replacement is either
/// an already interpreted GeometryArray or unlabelled rows in input order.
/// Exact native arrays need neither a replacement nor a Python refcount.
pub(crate) fn geometry_source<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    if value.is_exact_instance_of::<PyGeometryArray>() {
        return Ok(None);
    }
    if let Some(array) = feature_geometries(value)? {
        return Ok(Some(array.into_any()));
    }
    super::normalize_column(value, super::ColumnReader::Geometry)
}

/// Geometry rows in a native array, directly or through an owning column.
/// Do not clone the array or acquire a Python reference in the direct lane.
pub(crate) enum NativeGeometryColumn<'a, 'py> {
    Array(&'a PyGeometryArray),
    Owned(Bound<'py, PyGeometryArray>),
}

impl NativeGeometryColumn<'_, '_> {
    pub(crate) fn array(&self) -> &PyGeometryArray {
        match self {
            Self::Array(array) => array,
            Self::Owned(column) => column.get(),
        }
    }
}

pub(crate) fn native_geometry_column<'a, 'py>(
    value: &'a Bound<'py, PyAny>,
) -> PyResult<Option<NativeGeometryColumn<'a, 'py>>> {
    if let Some(array) = crate::exact_geometry_array(value) {
        return Ok(Some(NativeGeometryColumn::Array(array)));
    }
    let array = match feature_geometries(value)? {
        Some(array) => Some(array),
        None => super::declared_geometry_column(value)?,
    };
    Ok(array.map(NativeGeometryColumn::Owned))
}

/// Normalize a scalar, native array, or iterable of native geometry rows to
/// the representation used by pairwise operations. Multipart geometries are
/// classified before iteration because they implement Python iteration too.
pub(crate) fn normalize_geometry_batch<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    if classify_input(value).is_some() {
        return Ok(value.clone());
    }
    let source = geometry_source(value)?;
    let value = source.as_ref().unwrap_or(value);
    if value.is_exact_instance_of::<PyGeometryArray>() {
        return Ok(value.clone());
    }
    let iterator = crate::py_iter_or_error(value, || {
        crate::broadcast::expected_geometry_or_array_for(value)
    })?;
    let array = native_geometry_rows(value, iterator, |_, _| Ok(()))?;
    Ok(Bound::new(py, array)?.into_any())
}

pub(crate) fn missing_geometry_items_error() -> PyErr {
    GeometryError::new_err(
        "values contains missing geometries; call drop_missing() or \
         fill_missing(...) first (aggregates and spatial indexes skip \
         them, but collections need every row present)",
    )
}

/// Projecting features is intentional for a geometry query, but would
/// silently discard an existing ID and attributes when building a new table.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FeaturePolicy {
    Project,
    Reject,
}

/// Even an unlocated Feature can declare a CRS. Preserve that constraint
/// without inventing a geometry or letting a bare None establish a frame.
pub(crate) enum GeometryRow<T = PyGeometry> {
    Present(T),
    Missing(Option<Space>),
}

pub(crate) enum OwnedGeometryItem {
    Native(PyGeometry),
    Bytes(OwnedBytes),
    Shapely(OwnedBytes),
    Mapping(Value),
    Missing,
}

/// The transport is binary for Shapely, but its source model is still Planar.
fn require_planar_import(selected: Option<&Space>) -> crate::error::Result<()> {
    if let Some(space) = selected
        && space.model() != GeometryModel::Planar
    {
        return Err(crate::GeometryErrorKind::ModelMismatch {
            operation: "planar geometry import".into(),
            left: GeometryModel::Planar.name(),
            right: space.model().name(),
        }
        .into());
    }
    Ok(())
}

pub(crate) fn own_geo_interface(item: &Bound<'_, PyAny>) -> PyResult<Option<OwnedGeometryItem>> {
    if super::is_shapely_geometry(item)? {
        let bytes = super::shapely::to_wkb(item)?;
        return Ok(Some(OwnedGeometryItem::Shapely(wkb_payload(&bytes)?)));
    }
    let interface = item.getattr_opt(pyo3::intern!(item.py(), "__geo_interface__"))?;
    let Some(mapping) = mapping_as_dict(interface.as_ref().unwrap_or(item))? else {
        if interface.is_some() {
            return Err(PyTypeError::new_err(
                "__geo_interface__ must provide a geometry mapping",
            ));
        }
        return Ok(None);
    };
    Ok(Some(OwnedGeometryItem::Mapping(
        super::project_geo_interface(&mapping)?,
    )))
}

/// Capture a scalar exactly once. `None` here means it isn't a geometry
/// carrier: a caller accepting batches can still acquire the iterator.
pub(crate) fn try_own_geometry_item(
    item: &Bound<'_, PyAny>,
    rows: FeaturePolicy,
) -> PyResult<Option<OwnedGeometryItem>> {
    if let Some(geometry) = exact_geometry(item) {
        return Ok(Some(OwnedGeometryItem::Native(geometry.clone())));
    }
    if super::is_builtin_buffer(item) {
        return Ok(crate::capture_bytes(item)?
            .bytes()
            .map(OwnedGeometryItem::Bytes));
    }
    let py = item.py();
    if item.is_instance(super::feature_type(py)?)? {
        if rows == FeaturePolicy::Reject {
            return Err(PyTypeError::new_err(
                "expected a geometry column, not Feature rows; use Features.from_rows(rows) or pass each feature.geometry",
            ));
        }
        let geometry = item.getattr(pyo3::intern!(py, "geometry"))?;
        if geometry.is_none() {
            return Ok(Some(OwnedGeometryItem::Missing));
        }
        let value = exact_geometry(&geometry)
            .ok_or_else(|| PyTypeError::new_err("Feature.geometry must be a Geometry or None"))?;
        return Ok(Some(OwnedGeometryItem::Native(value.clone())));
    }
    if crate::exact_geometry_array(item).is_some() || item.is_instance(super::features_type(py)?)? {
        return Err(PyTypeError::new_err(
            "expected one geometry per row, not a geometry or feature column",
        ));
    }
    if let Some(bytes) = crate::capture_bytes(item)?.bytes() {
        return Ok(Some(OwnedGeometryItem::Bytes(bytes)));
    }
    let captured = own_geo_interface(item)?;
    if rows == FeaturePolicy::Reject
        && let Some(OwnedGeometryItem::Mapping(projected)) = &captured
        && projected
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                kind.eq_ignore_ascii_case("Feature")
                    || kind.eq_ignore_ascii_case("FeatureCollection")
            })
    {
        return Err(PyTypeError::new_err(
            "expected a geometry column, not feature mappings; use from_geojson for GeoJSON features or select their geometries explicitly",
        ));
    }
    Ok(captured)
}

pub(crate) fn own_geometry_item(
    item: &Bound<'_, PyAny>,
    rows: FeaturePolicy,
) -> PyResult<Option<OwnedGeometryItem>> {
    if !item.is_none() {
        match try_own_geometry_item(item, rows)? {
            Some(OwnedGeometryItem::Missing) => {},
            Some(owned) => return Ok(Some(owned)),
            None if item.is_instance_of::<PyString>() => {
                return Err(PyTypeError::new_err(
                    "expected Geometry, got a str; strings parse via from_wkt/from_geojson",
                ));
            },
            None => {
                return Err(PyTypeError::new_err(format!(
                    "expected Geometry, got {}",
                    item.get_type().name()?
                )));
            },
        }
    }
    Ok(None)
}

fn import_geo_interface<T: From<StreamedRow>>(
    value: &Value,
    selected: Option<&Space>,
) -> crate::error::Result<GeometryRow<T>> {
    require_planar_import(selected)?;
    let policy = selected.map_or(LegacyGeoJsonCrsPolicy::Adopt, |space| {
        LegacyGeoJsonCrsPolicy::Fixed(space.crs_str())
    });
    let (shape, adopted) = crate::io::parse_geo_interface(value, policy)?;
    let space = match selected {
        Some(space) => Some(space.clone()),
        None => adopted
            .map(|crs| Space::new_planar(Some(crate::crs_arc(crs)), None))
            .transpose()?,
    };
    Ok(match shape {
        Some(shape) => GeometryRow::Present(T::from(StreamedRow {
            shape,
            space: space.unwrap_or_default(),
        })),
        None => GeometryRow::Missing(space),
    })
}

impl OwnedGeometryItem {
    /// Consume native owners directly; leave binary owners in the batch for
    /// release when the thread is attached again.
    pub(crate) fn parse_row<T: From<PyGeometry> + From<StreamedRow>>(
        &mut self,
        selected: Option<&Space>,
        srids: &mut crate::io::EpsgSrids,
    ) -> crate::error::Result<GeometryRow<T>> {
        let bytes = match self {
            Self::Native(_) => {
                let Self::Native(geometry) = std::mem::replace(self, Self::Missing) else {
                    unreachable!("matched a native geometry")
                };
                return Ok(GeometryRow::Present(geometry.into()));
            },
            Self::Mapping(value) => return import_geo_interface(value, selected),
            Self::Missing => return Ok(GeometryRow::Missing(None)),
            Self::Bytes(bytes) => bytes,
            Self::Shapely(bytes) => {
                require_planar_import(selected)?;
                bytes
            },
        };
        let (shape, crs) = srids.decode_wkb(bytes.as_slice())?;
        let space = Space::for_import(Frame::new(crs, None)?, selected, "geometry import")?;
        Ok(GeometryRow::Present(T::from(StreamedRow {
            shape: space.admit_coordinates(shape)?,
            space,
        })))
    }
}

pub(crate) fn extract_points(
    value: &Bound<'_, PyAny>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<Point>> {
    reject_masked_array(value)?;
    let coordinates = crate::collect_py_iter(value, |item| {
        float_values_at_most(
            item.py(),
            &item,
            "coordinate",
            FloatInput::Coordinate,
            4,
            |got| {
                InvalidGeometryError::new_err(format!(
                    "coordinate has too many ordinates (got {got})"
                ))
            },
        )
    })?;
    let z = optional_coordinates(z, coordinates.len(), "z")?;
    let m = optional_coordinates(m, coordinates.len(), "m")?;
    let mut points = Vec::with_capacity(coordinates.len());
    for (idx, coordinate) in coordinates.into_iter().enumerate() {
        let [x, y, rest @ ..] = coordinate.as_slice() else {
            return Err(InvalidGeometryError::new_err("coordinate requires x and y"));
        };
        if !rest.is_empty() && (z.is_some() || m.is_some()) {
            return Err(InvalidGeometryError::new_err(
                "inline Z/M coordinates cannot be combined with z/m arrays",
            ));
        }
        if coordinate.iter().any(|value| !value.is_finite()) {
            return Err(InvalidGeometryError::new_err("coordinates must be finite"));
        }
        points.push(Point::new_raw_axes(
            *x,
            *y,
            ZOrdinate(
                z.as_ref()
                    .and_then(|values| values.get(idx).copied())
                    .or_else(|| rest.first().copied()),
            ),
            MOrdinate(
                m.as_ref()
                    .and_then(|values| values.get(idx).copied())
                    .or_else(|| rest.get(1).copied()),
            ),
        ));
    }
    ensure_homogeneous_axes(&points)?;
    Ok(points)
}

pub(crate) fn extract_coordinate(value: &Bound<'_, PyAny>) -> PyResult<Point> {
    extract_coordinate_or_empty(value)?
        .ok_or_else(|| InvalidGeometryError::new_err("coordinate requires x and y"))
}

/// Admit one raw coordinate once, retaining an empty member for multipart
/// constructors that use an explicit empty point.
pub(crate) fn extract_coordinate_or_empty(value: &Bound<'_, PyAny>) -> PyResult<Option<Point>> {
    reject_masked_array(value)?;
    let coordinate = float_values_at_most(
        value.py(),
        value,
        "coordinate",
        FloatInput::Coordinate,
        4,
        |got| {
            InvalidGeometryError::new_err(format!("coordinate has too many ordinates (got {got})"))
        },
    )?;
    if coordinate.is_empty() {
        return Ok(None);
    }
    let [x, y, rest @ ..] = coordinate.as_slice() else {
        return Err(InvalidGeometryError::new_err("coordinate requires x and y"));
    };
    if coordinate.iter().any(|value| !value.is_finite()) {
        return Err(InvalidGeometryError::new_err("coordinates must be finite"));
    }
    Ok(Some(Point::new_raw_axes(
        *x,
        *y,
        ZOrdinate(rest.first().copied()),
        MOrdinate(rest.get(1).copied()),
    )))
}

/// Reject a vertex sequence whose points do not all share one coordinate-axis
/// layout (all XY, all XYZ, all XYM, or all XYZM). A mixed layout would make
/// `coordinate_axes` over-report and serialize missing ordinates as `NaN`.
pub(crate) fn ensure_homogeneous_axes(points: &[Point]) -> PyResult<()> {
    let Some(first) = points.first() else {
        return Ok(());
    };
    let (has_z, has_m) = (first.z().is_some(), first.m().is_some());
    if points
        .iter()
        .any(|point| point.z().is_some() != has_z || point.m().is_some() != has_m)
    {
        return Err(InvalidGeometryError::new_err(
            "all coordinates of a geometry must share one axis layout (XY, XYZ, XYM, or XYZM); mixed Z/M presence is not allowed",
        ));
    }
    Ok(())
}

pub(crate) fn optional_coordinates(
    value: Option<&Bound<'_, PyAny>>,
    expected_len: usize,
    name: &str,
) -> PyResult<Option<Vec<f64>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    let values = float_values_exact(
        value.py(),
        value,
        name,
        FloatInput::Coordinate,
        expected_len,
        |got| {
            InvalidGeometryError::new_err(format!(
                "{name} must have the same length as x/y coordinates (got length {got})"
            ))
        },
    )?;
    Ok(Some(values))
}

pub(crate) fn wkb_payload(value: &Bound<'_, PyAny>) -> PyResult<OwnedBytes> {
    crate::capture_bytes(value)?
        .bytes()
        .ok_or_else(|| PyTypeError::new_err("expected WKB bytes or iterable of WKB bytes"))
}
