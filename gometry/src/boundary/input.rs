//! Scalar argument parsers shared across the `#[pyfunction]` surfaces.
//!
//! Small boundary helpers that coerce Python ints/floats/option values and
//! parse affine-transform / origin / epoch / accuracy arguments. Re-exported at
//! the crate root so every module reaches them through `use super::*`.
use numpy::{PyArrayDescrMethods as _, PyUntypedArray, PyUntypedArrayMethods as _};
use pyo3::exceptions::{PyIndexError, PyOverflowError, PyTypeError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyComplex, PyDict, PyFloat, PyInt, PyString, PyType};
use pyo3::{PyTypeInfo as _, ffi};
use pyo3_extra::protocol::{has_float_slot, has_index};

use crate::boundary::FloatInput;
use crate::geometry::OriginSpec;
use crate::geometry::constructive::PlanarGrid;
use crate::py::errors;
use crate::py::errors::{GeometryError, InvalidGeometryError};
use crate::py::numpy::reject_masked_array;
use crate::{Finite, Positive, crs, float_values_exact};

pub(crate) fn py_i64_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<i64> {
    // A non-int where an int is required is a plain `TypeError` (like the
    // float lane) — `GeometryError` is for bad *values*: an oversized int has
    // the right type and stays a value error.
    let integer = py_index_object(name, value)?;
    integer
        .extract::<i64>()
        .map_err(|_| GeometryError::new_err(format!("{name} is too large")))
}

/// Strict unsigned integer admission for packed cell identities and other
/// public non-negative identifiers. Python ``bool`` is an ``int`` subclass,
/// but it is not an identifier in any gometry API.
pub(crate) fn py_u64_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<u64> {
    let integer = py_index_object(name, value)?;
    integer.extract::<u64>().map_err(|_| {
        GeometryError::new_err(format!("{name} must be a non-negative 64-bit integer"))
    })
}

pub(crate) fn py_u64_if_index(name: &str, value: &Bound<'_, PyAny>) -> PyResult<Option<u64>> {
    if value.cast_exact::<PyBool>().is_ok() {
        return Err(PyTypeError::new_err(format!("{name} must be an integer")));
    }
    if !py_index_check(value) {
        return Ok(None);
    }
    let integer = pyo3_extra::protocol::index(value)?;
    integer.extract::<u64>().map(Some).map_err(|_| {
        GeometryError::new_err(format!("{name} must be a non-negative 64-bit integer"))
    })
}

/// Strict signed machine-index admission. The conversion remains at the
/// declared platform-index boundary; no intermediate Rust integer is used to
/// probe the Python value. A returned integer outside that boundary is an
/// `IndexError`; provider errors from `__index__` pass through unchanged.
pub(crate) fn py_isize_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<isize> {
    let integer = py_index_object(name, value)?;
    integer
        .extract::<isize>()
        .map_err(|_| PyIndexError::new_err(format!("{name} is too large")))
}

pub(crate) fn strict_i64(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    py_i64_required("integer", value)
}

pub(crate) fn strict_i64_overflow(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    py_index_object("integer", value)?
        .extract::<i64>()
        .map_err(|_| PyOverflowError::new_err("integer is too large"))
}

pub(crate) fn strict_optional_i64(value: &Bound<'_, PyAny>) -> PyResult<Option<i64>> {
    if value.is_none() {
        Ok(None)
    } else {
        strict_i64(value).map(Some)
    }
}

pub(crate) fn strict_i32(value: &Bound<'_, PyAny>) -> PyResult<i32> {
    let value = strict_i64(value)?;
    i32::try_from(value).map_err(|_| GeometryError::new_err("integer is too large"))
}

pub(crate) fn strict_i32_overflow(value: &Bound<'_, PyAny>) -> PyResult<i32> {
    let value = strict_i64_overflow(value)?;
    i32::try_from(value).map_err(|_| PyOverflowError::new_err("integer is too large"))
}

pub(crate) fn strict_u64(value: &Bound<'_, PyAny>) -> PyResult<u64> {
    py_u64_required("integer", value)
}

pub(crate) fn strict_i128(value: &Bound<'_, PyAny>) -> PyResult<i128> {
    py_index_object("integer", value)?
        .extract::<i128>()
        .map_err(|_| GeometryError::new_err("integer is too large"))
}

pub(crate) use pyo3_extra::protocol::has_index as py_index_check;

/// Admit Python's integer protocol (`__index__`) once, rejecting the special
/// ``bool`` subtype before conversion. NumPy integer scalars therefore follow
/// the same path as built-in integers, while arbitrary Python integer
/// precision remains intact until the caller's declared Rust domain.
pub(crate) fn py_index_object<'py>(
    name: &str,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    reject_masked_array(value)?;
    if !pyo3_extra::protocol::has_non_bool_index(value) {
        return Err(PyTypeError::new_err(format!("{name} must be an integer")));
    }
    pyo3_extra::protocol::index(value)
}

pub(super) fn complex_not_supported(name: &str) -> PyErr {
    PyTypeError::new_err(format!("{name}: complex numbers are not supported"))
}

/// Test the actual NumPy dtype, not a subclass's Python attribute.
pub(crate) fn reject_complex_array(value: &Bound<'_, PyAny>, name: &str) -> PyResult<()> {
    if let Ok(array) = value.cast::<PyUntypedArray>()
        && array.dtype().kind() == b'c'
    {
        return Err(complex_not_supported(name));
    }
    Ok(())
}

fn is_complex_scalar(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    static NUMPY_COMPLEX: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    if value.cast::<PyComplex>().is_ok() {
        return Ok(true);
    }
    // NumPy complex floating scalars do not all inherit Python's complex.
    // Look at the actual type, without invoking provider attributes such as
    // __class__, dtype, or __complex__.
    let complex = NUMPY_COMPLEX.import(value.py(), "numpy", "complexfloating")?;
    value.get_type().is_subclass(complex.as_any())
}

/// Only ndarray's own float implementation is known to reject array rank
/// rather than report a provider error. Preserve overridden slots on subclasses.
fn uses_numpy_float_slot(array: &Bound<'_, PyUntypedArray>) -> bool {
    if array.is_exact_instance_of::<PyUntypedArray>() {
        return true;
    }
    let ndarray = PyUntypedArray::type_object_raw(array.py());
    // SAFETY: Both pointers name live types; Py_nb_float is a public slot ID.
    unsafe {
        ffi::PyType_GetSlot(array.get_type_ptr(), ffi::Py_nb_float)
            == ffi::PyType_GetSlot(ndarray, ffi::Py_nb_float)
    }
}

/// Convert a number once without probing a provider's conversion first.
/// Nonzero-rank arrays stay in the sequence lane when that lane is allowed.
fn f64_number<const ALLOW_ARRAY_SEQUENCE: bool>(
    name: &str,
    value: &Bound<'_, PyAny>,
) -> PyResult<Option<f64>> {
    if let Ok(float) = value.cast_exact::<PyFloat>() {
        return Ok(Some(float.value()));
    }
    if value.cast_exact::<PyInt>().is_ok() {
        return value.extract().map(Some);
    }
    reject_masked_array(value)?;
    if let Ok(array) = value.cast::<PyUntypedArray>() {
        match array.dtype().kind() {
            b'c' => return Err(complex_not_supported(name)),
            b'O' if array.ndim() == 0 => {
                // NumPy delegates a 0-D object array's float conversion to
                // its cell. Inspect that cell before conversion can discard
                // the imaginary part of a NumPy complex scalar.
                let item = value
                    .py()
                    .get_type::<PyUntypedArray>()
                    .call_method1(pyo3::intern!(value.py(), "item"), (array,))?;
                if is_complex_scalar(&item)? {
                    return Err(complex_not_supported(name));
                }
            },
            _ => {},
        }
        if ALLOW_ARRAY_SEQUENCE && array.ndim() != 0 && uses_numpy_float_slot(array) {
            return Ok(None);
        }
    } else if is_complex_scalar(value)? {
        return Err(complex_not_supported(name));
    }
    if has_float_slot(value) || has_index(value) {
        value.extract::<f64>().map(Some)
    } else {
        Ok(None)
    }
}

pub(crate) fn f64_scalar_named(name: &str, value: &Bound<'_, PyAny>) -> PyResult<Option<f64>> {
    match f64_number::<true>(name, value) {
        Err(_error) if value.cast_exact::<PyInt>().is_ok() => Err(not_a_float(name)),
        result => result,
    }
}

/// Canonical parameter-value violation for integer minimum bounds.
///
/// Attaches structured ``.param`` / ``.value`` so handlers can branch without
/// parsing the message (AGENTS error-attribute contract).
pub(crate) fn int_min_error(op: &str, param: &str, min: i64, got: i64) -> PyErr {
    let label = if op.is_empty() {
        param.to_owned()
    } else {
        format!("{op} {param}")
    };
    errors::integer_parameter_error(format!("{label} must be >= {min}, got {got}"), param, got)
}

/// Require ``value >= 0`` with the canonical ``{op} {param}`` message.
pub(crate) fn non_negative_int(op: &str, param: &str, value: i64) -> PyResult<i64> {
    if value >= 0 {
        Ok(value)
    } else {
        Err(int_min_error(op, param, 0, value))
    }
}

/// Require ``value >= 1`` with the canonical ``{op} {param}`` message.
pub(crate) fn positive_int(op: &str, param: &str, value: i64) -> PyResult<i64> {
    if value >= 1 {
        Ok(value)
    } else {
        Err(int_min_error(op, param, 1, value))
    }
}

/// Inclusive ``[min, max]`` integer gate with canonical bound messages.
pub(crate) fn bounded_int(
    op: &str,
    param: &str,
    value: i64,
    range: std::ops::RangeInclusive<i64>,
) -> PyResult<i64> {
    if range.contains(&value) {
        return Ok(value);
    }
    if value < *range.start() {
        Err(int_min_error(op, param, *range.start(), value))
    } else {
        Err(errors::integer_parameter_error(
            format!("{op} {param} must be <= {}, got {value}", range.end()),
            param,
            value,
        ))
    }
}

/// An exactly-two float lane (any iterable or buffer, like `bounds`) shared
/// by the grid pair parameters; wrong type raises `TypeError`, wrong arity
/// `GeometryError`.
fn grid_pair(value: &Bound<'_, PyAny>, name: &str, expected: &str) -> PyResult<(f64, f64)> {
    let values =
        match float_values_exact(value.py(), value, name, FloatInput::Parameter, 2, |got| {
            errors::parameter_error(
                format!("snap_to_grid {name} must be {expected}, got {got} values"),
                name,
            )
        }) {
            Ok(values) => values,
            Err(error)
                if error.is_instance_of::<PyTypeError>(value.py())
                    && (value.cast::<PyString>().is_ok()
                        || value.cast::<PyBytes>().is_ok()
                        || !crate::has_iter_protocol(value)) =>
            {
                return Err(PyTypeError::new_err(format!(
                    "snap_to_grid {name} must be {expected}"
                )));
            },
            Err(error) => return Err(error),
        };
    let [x, y] = values.as_slice() else {
        return Err(errors::parameter_error(
            format!(
                "snap_to_grid {name} must be {expected}, got {} values",
                values.len()
            ),
            name,
        ));
    };
    Ok((*x, *y))
}

/// Admit the standalone snap lattice: a positive finite scalar or XY pair.
pub(crate) fn parse_snap_grid(
    value: &Bound<'_, PyAny>,
    origin: GridOrigin,
) -> PyResult<PlanarGrid> {
    let scalar = f64_number::<true>("grid_size", value)?;
    let spacing = positive_spacing(value, scalar)?;
    Ok(PlanarGrid::from_admitted(spacing, origin.0))
}

/// Optional spacing for a named set operation; only a scalar zero disables the lattice.
#[derive(Clone, Copy)]
pub struct OverlaySpacing(Option<[Positive; 2]>);

impl OverlaySpacing {
    pub(crate) const DISABLED: Self = Self(None);

    pub(crate) const fn lattice(self, origin: GridOrigin) -> Option<PlanarGrid> {
        match self.0 {
            None => None,
            Some(spacing) => Some(PlanarGrid::from_admitted(spacing, origin.0)),
        }
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for OverlaySpacing {
    type Error = PyErr;

    fn extract(value: pyo3::Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        let scalar = f64_number::<true>("grid_size", &value)?;
        if scalar == Some(0.0) {
            return Ok(Self::DISABLED);
        }
        positive_spacing(&value, scalar).map(|spacing| Self(Some(spacing)))
    }
}

fn positive_spacing(value: &Bound<'_, PyAny>, scalar: Option<f64>) -> PyResult<[Positive; 2]> {
    Ok(if let Some(size) = scalar {
        let size = Positive::try_new("grid_size", size)?;
        [size; 2]
    } else {
        let (sx, sy) = grid_pair(value, "grid_size", "a positive number or an (sx, sy) pair")?;
        [
            Positive::try_new("grid_size", sx)?,
            Positive::try_new("grid_size", sy)?,
        ]
    })
}

/// Finite XY origin for precision lattices. Explicit Python None is invalid.
#[derive(Clone, Copy)]
pub struct GridOrigin([Finite; 2]);

impl GridOrigin {
    pub(crate) const DEFAULT: Self = Self([Finite::ZERO; 2]);
}

impl<'a, 'py> FromPyObject<'a, 'py> for GridOrigin {
    type Error = PyErr;

    fn extract(value: pyo3::Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if value.is_none() {
            return Err(PyTypeError::new_err("origin cannot be None"));
        }
        let (x, y) = grid_pair(&value, "origin", "a finite (x, y) pair of numbers")?;
        let finite = |v| {
            Finite::try_new("origin", v).map_err(|_| {
                errors::float_parameter_error(
                    format!("grid origin must be finite, got ({x}, {y})"),
                    "origin",
                    v,
                )
            })
        };
        Ok(Self([finite(x)?, finite(y)?]))
    }
}

/// Validate space-filling-curve `level` (grid order): `1..=32`, default 16
/// (the GeoPandas/DuckDB-interoperable order).
pub(crate) fn validate_curve_level(level: i64) -> PyResult<crate::curves::CurveLevel> {
    if !(1..=32).contains(&level) {
        return Err(errors::integer_parameter_error(
            format!("curve level must be between 1 and 32, got {level}"),
            "level",
            level,
        ));
    }
    let level = u8::try_from(level).expect("level <= 32 fits u8");
    crate::curves::CurveLevel::try_new(level).map_err(|_| {
        errors::integer_parameter_error(
            format!("curve level must be between 1 and 32, got {level}"),
            "level",
            i64::from(level),
        )
    })
}

/// `subdivide` budget: at least 8 vertices per part (anything lower cannot
/// represent a clipped polygon part).
pub(crate) fn validate_subdivide_max_vertices(max_vertices: i64) -> PyResult<usize> {
    bounded_int("subdivide", "max_vertices", max_vertices, 8..=i64::MAX)?;
    usize::try_from(max_vertices).map_err(|_| {
        errors::integer_parameter_error(
            "subdivide max_vertices is too large",
            "max_vertices",
            max_vertices,
        )
    })
}

/// Boundary parser for `sample_points` count: any non-negative integer
/// (zero samples nothing).
pub(crate) fn parse_sample_count(value: &Bound<'_, PyAny>) -> PyResult<usize> {
    let count = py_i64_required("count", value)?;
    non_negative_int("sample_points", "count", count)?;
    usize::try_from(count).map_err(|_| {
        errors::integer_parameter_error("sample_points count is too large", "count", count)
    })
}

/// Boundary parser for `sample_points` seed: any integer, folded into the
/// 64-bit stream state (negatives wrap two's-complement, deterministically).
pub(crate) fn parse_sample_seed(value: &Bound<'_, PyAny>) -> PyResult<u64> {
    Ok(py_i64_required("seed", value)? as u64)
}

/// One randomness input: an integer/row array, a NumPy Generator, or fresh
/// entropy. A Generator advances once per call; the native row streams then
/// preserve the same scalar/array derivation as an integer seed.
pub(crate) fn resolve_sample_seed<'py>(
    py: Python<'py>,
    seed: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(seed) = seed
        && py_index_check(seed)
    {
        return Ok(seed.clone());
    }
    let random = py.import("numpy.random")?;
    let generator = random.getattr("Generator")?;
    match seed {
        Some(seed) if !seed.is_none() && !seed.is_instance(&generator)? => Ok(seed.clone()),
        Some(seed) if !seed.is_none() => seed.call_method1("integers", (i64::MAX,)),
        _ => random
            .call_method0("default_rng")?
            .call_method1("integers", (i64::MAX,)),
    }
}

/// Python transform options shared by raw CRS operations and geometry `to_space`.
/// Geometry callers leave both epoch inputs as `None`; the frame owner fills
/// them from its source metadata and output epoch policy after this parse.
pub(crate) struct TransformOptionArgs<'py> {
    pub area_of_interest: Option<&'py Bound<'py, PyAny>>,
    pub source_epoch: Option<&'py Bound<'py, PyAny>>,
    pub target_epoch: Option<&'py Bound<'py, PyAny>>,
    pub authority: Option<String>,
    pub accuracy: Option<&'py Bound<'py, PyAny>>,
    pub allow_ballpark: Option<bool>,
    pub only_best: Option<bool>,
    pub force_over: bool,
}

impl TransformOptionArgs<'_> {
    pub(crate) fn parse(self) -> PyResult<crs::TransformOptions> {
        Ok(crs::TransformOptions {
            area_of_interest: parse_area(self.area_of_interest, "area_of_interest")?,
            source_epoch: coordinate_epoch_option("source_epoch", self.source_epoch)?,
            target_epoch: coordinate_epoch_option("target_epoch", self.target_epoch)?,
            authority: self.authority,
            accuracy: accuracy_option(self.accuracy)?,
            allow_ballpark: self.allow_ballpark,
            only_best: self.only_best,
            force_over: self.force_over,
        })
    }
}

/// Parse an angle argument, converting degrees to radians unless `radians` is
/// set.
pub(crate) fn angle_radians(name: &str, value: &Bound<'_, PyAny>, radians: bool) -> PyResult<f64> {
    let angle = finite_f64_required(name, value)?;
    Ok(if radians { angle } else { angle.to_radians() })
}

/// Parse a 6-element `(a, b, d, e, xoff, yoff)` affine matrix of finite floats.
pub(crate) fn parse_affine_matrix(matrix: &Bound<'_, PyAny>) -> PyResult<[f64; 6]> {
    reject_masked_array(matrix)?;
    let mut names = ["a", "b", "d", "e", "xoff", "yoff"].into_iter();
    let iter = crate::py_iter_or_error(matrix, || {
        GeometryError::new_err("affine matrix must be a sequence of 6 finite numbers")
    })?;
    let values = crate::collect_py_iter_exact_from_iter(
        matrix,
        iter,
        6,
        |item| {
            let name = names.next().expect("the affine matrix has six values");
            let value = f64_required_with(name, &item, || {
                GeometryError::new_err("affine matrix must be a sequence of 6 finite numbers")
            })?;
            require_finite(name, value, GeometryError::new_err)
        },
        |_| GeometryError::new_err("affine matrix must have exactly 6 elements"),
    )?;
    values
        .try_into()
        .map_err(|_| GeometryError::new_err("affine matrix must have exactly 6 elements"))
}

impl<'a, 'py> FromPyObject<'a, 'py> for OriginSpec {
    type Error = PyErr;

    fn extract(value: pyo3::Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if value.is_none() {
            return Err(PyTypeError::new_err("origin cannot be None"));
        }
        if let Ok(label) = value.cast::<pyo3::types::PyString>() {
            let label = label.to_cow()?;
            return match label.as_ref() {
                "centroid" => Ok(Self::Centroid),
                "center" => Ok(Self::Center),
                other => Err(GeometryError::new_err(format!(
                    "origin must be 'centroid', 'center', or an (x, y) pair, got {other:?}"
                ))),
            };
        }
        let (x, y) = parse_xy_pair(&value)?;
        Ok(Self::Fixed(x, y))
    }
}

/// Parse a 2-element `(x, y)` sequence of finite numbers.
pub(crate) fn parse_xy_pair(value: &Bound<'_, PyAny>) -> PyResult<(f64, f64)> {
    reject_masked_array(value)?;
    // Propagate provider exceptions from `__iter__` / `__next__`; only a
    // bare "not iterable" TypeError becomes the domain message.
    let mut items = crate::py_iter_or_error(value, || {
        GeometryError::new_err("origin must be an (x, y) pair of finite numbers")
    })?;
    let x = items
        .next()
        .ok_or_else(|| GeometryError::new_err("origin (x, y) pair requires two values"))??;
    let y = items
        .next()
        .ok_or_else(|| GeometryError::new_err("origin (x, y) pair requires two values"))??;
    match items.next() {
        None => {},
        Some(Err(error)) => return Err(error),
        Some(Ok(_)) => {
            return Err(GeometryError::new_err(
                "origin (x, y) pair must have exactly two values",
            ));
        },
    }
    Ok((
        finite_f64_required("origin x", &x)?,
        finite_f64_required("origin y", &y)?,
    ))
}

fn require_finite(name: &str, value: f64, make_err: impl FnOnce(String) -> PyErr) -> PyResult<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(make_err(format!("{name} must be finite")))
    }
}

pub(crate) fn finite_f64_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<f64> {
    require_finite(name, f64_required(name, value)?, GeometryError::new_err)
}

/// [`finite_f64_required`] for coordinate ordinates: a non-finite coordinate
/// is a structural geometry rule, so it raises `InvalidGeometryError` (matching the
/// column lanes), not the generic parameter class.
pub(crate) fn finite_coordinate_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<f64> {
    finite_coordinate_with(name, value, || not_a_float(name))
}

pub(super) fn finite_coordinate_with(
    name: &str,
    value: &Bound<'_, PyAny>,
    on_absence: impl FnOnce() -> PyErr,
) -> PyResult<f64> {
    coordinate_number::<false>(name, value, || {
        InvalidGeometryError::new_err(format!("{name} must be finite"))
    })?
    .ok_or_else(on_absence)
}

/// Only report our own numeric violations through `non_finite`. Exceptions
/// from provider callbacks must propagate without added coordinate metadata.
pub(super) fn coordinate_number<const ALLOW_ARRAY_SEQUENCE: bool>(
    name: &str,
    value: &Bound<'_, PyAny>,
    non_finite: impl FnOnce() -> PyErr,
) -> PyResult<Option<f64>> {
    match f64_number::<ALLOW_ARRAY_SEQUENCE>(name, value) {
        Ok(Some(number)) if !number.is_finite() => Err(non_finite()),
        Err(_) if value.cast_exact::<PyInt>().is_ok() => Err(non_finite()),
        result => result,
    }
}

fn not_a_float(name: &str) -> PyErr {
    PyTypeError::new_err(format!("{name} must be a finite float"))
}

pub(crate) fn f64_required(name: &str, value: &Bound<'_, PyAny>) -> PyResult<f64> {
    f64_required_with(name, value, || not_a_float(name))
}

pub(super) fn f64_required_with(
    name: &str,
    value: &Bound<'_, PyAny>,
    on_absence: impl FnOnce() -> PyErr,
) -> PyResult<f64> {
    match f64_number::<false>(name, value) {
        Ok(value) => value.ok_or_else(on_absence),
        Err(_error) if value.cast_exact::<PyInt>().is_ok() => Err(not_a_float(name)),
        Err(error) => Err(error),
    }
}

pub(crate) fn finite_f64_option(
    name: &str,
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<f64>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    finite_f64_required(name, value).map(Some)
}

/// Parse CDT mesh-refinement controls. Supplying either quality constraint
/// activates refinement; omitting both requests the plain constrained mesh.
pub(crate) fn parse_cdt_refinement(
    min_angle: Option<&Bound<'_, PyAny>>,
    max_area: Option<&Bound<'_, PyAny>>,
) -> PyResult<crate::geometry::CdtRefinement> {
    cdt_refinement_values(
        finite_f64_option("min_angle", min_angle)?,
        finite_f64_option("max_area", max_area)?,
    )
}

/// Validate already-parsed constrained-mesh quality values. Array callers use
/// this per row after `F64Param` has performed scalar/column broadcasting.
// Exact zero disables angle refinement, including signed zero.
pub(crate) fn cdt_refinement_values(
    min_angle: Option<f64>,
    max_area: Option<f64>,
) -> PyResult<crate::geometry::CdtRefinement> {
    use crate::geometry::CdtRefinement;
    let min_angle = match min_angle.filter(|&angle| angle != 0.0) {
        Some(angle) => {
            let angle = crate::Positive::try_new("min_angle", angle)?;
            if angle.get() > 180.0 {
                return Err(GeometryError::new_err(format!(
                    "min_angle must be at most 180 degrees, got {}",
                    angle.get()
                )));
            }
            Some(angle)
        },
        None => None,
    };
    let max_area = match max_area {
        Some(area) => Some(crate::Positive::try_new("max_area", area)?),
        None => None,
    };
    if min_angle.is_some() || max_area.is_some() {
        Ok(CdtRefinement::On {
            min_angle,
            max_area,
        })
    } else {
        Ok(CdtRefinement::Off)
    }
}

pub(crate) fn coordinate_epoch_option(
    name: &str,
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<f64>> {
    let Some(value) = f64_option(name, value)? else {
        return Ok(None);
    };
    if value.is_finite() {
        // Canonicalize so `-0.0` and `+0.0` are one epoch: plain `==` and
        // bitwise hash keys then agree everywhere (no `to_bits` for equality).
        Ok(Some(if value == 0.0 { 0.0 } else { value }))
    } else if name == "epoch" {
        Err(GeometryError::new_err(
            "coordinate epoch must be a finite decimal year",
        ))
    } else {
        Err(GeometryError::new_err(format!(
            "{name} must be a finite decimal year"
        )))
    }
}

pub(crate) fn accuracy_option(
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<crate::NonNegative>> {
    let Some(value) = f64_option("accuracy", value)? else {
        return Ok(None);
    };
    Ok(Some(crate::NonNegative::try_new("accuracy", value)?))
}

pub(crate) fn f64_option(name: &str, value: Option<&Bound<'_, PyAny>>) -> PyResult<Option<f64>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    f64_required(name, value).map(Some)
}

// --- Area-of-interest argument parsing (used by transform options) ---

pub(crate) fn parse_area(
    value: Option<&Bound<'_, PyAny>>,
    name: &str,
) -> PyResult<Option<crs::AreaOfInterest>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    if let Some(dict) = crate::mapping_as_dict(value)? {
        let dict = &dict;
        return Ok(Some(crs::AreaOfInterest::new(
            area_dict_f64(dict, name, "west", "west_lon_degree")?,
            area_dict_f64(dict, name, "south", "south_lat_degree")?,
            area_dict_f64(dict, name, "east", "east_lon_degree")?,
            area_dict_f64(dict, name, "north", "north_lat_degree")?,
        )?));
    }
    if let Some(area) = area_from_object(value, name)? {
        return Ok(Some(area));
    }
    let values = float_values_exact(value.py(), value, name, FloatInput::Parameter, 4, |got| {
        GeometryError::new_err(format!(
            "{name} must be a (west, south, east, north) tuple, got {got} values"
        ))
    })?;
    let [west, south, east, north] = values.as_slice() else {
        return Err(GeometryError::new_err(format!(
            "{name} must be a (west, south, east, north) tuple, area dictionary, \
             or AreaOfInterest-like object"
        )));
    };
    Ok(Some(crs::AreaOfInterest::new(
        *west, *south, *east, *north,
    )?))
}

pub(crate) fn area_dict_f64(
    dict: &Bound<'_, PyDict>,
    name: &str,
    key: &str,
    alias: &str,
) -> PyResult<f64> {
    if let Some(value) = dict.get_item(key)? {
        return finite_f64_required(&format!("{name} {key}"), &value);
    }
    if let Some(value) = dict.get_item(alias)? {
        return finite_f64_required(&format!("{name} {alias}"), &value);
    }
    Err(GeometryError::new_err(format!(
        "{name} dictionary requires {key:?} or {alias:?}"
    )))
}

pub(crate) fn area_from_object(
    value: &Bound<'_, PyAny>,
    name: &str,
) -> PyResult<Option<crs::AreaOfInterest>> {
    let standard = [
        "west_lon_degree",
        "south_lat_degree",
        "east_lon_degree",
        "north_lat_degree",
    ];
    let standard_values = standard
        .into_iter()
        .map(|attr| value.getattr_opt(attr))
        .collect::<PyResult<Vec<_>>>()?;
    if standard_values.iter().any(Option::is_some) {
        let [west, south, east, north] = standard_values.as_slice() else {
            unreachable!("four fixed area attributes");
        };
        return Ok(Some(crs::AreaOfInterest::new(
            area_value_f64(west.as_ref(), name, standard[0])?,
            area_value_f64(south.as_ref(), name, standard[1])?,
            area_value_f64(east.as_ref(), name, standard[2])?,
            area_value_f64(north.as_ref(), name, standard[3])?,
        )?));
    }
    let short = ["west", "south", "east", "north"];
    let short_values = short
        .into_iter()
        .map(|attr| value.getattr_opt(attr))
        .collect::<PyResult<Vec<_>>>()?;
    if short_values.iter().any(Option::is_some) {
        let [west, south, east, north] = short_values.as_slice() else {
            unreachable!("four fixed area attributes");
        };
        return Ok(Some(crs::AreaOfInterest::new(
            area_value_f64(west.as_ref(), name, short[0])?,
            area_value_f64(south.as_ref(), name, short[1])?,
            area_value_f64(east.as_ref(), name, short[2])?,
            area_value_f64(north.as_ref(), name, short[3])?,
        )?));
    }
    Ok(None)
}

fn area_value_f64(value: Option<&Bound<'_, PyAny>>, name: &str, attr: &str) -> PyResult<f64> {
    let value = value.ok_or_else(|| {
        GeometryError::new_err(format!("{name} object requires attribute \"{attr}\""))
    })?;
    finite_f64_required(&format!("{name} {attr}"), value)
}
