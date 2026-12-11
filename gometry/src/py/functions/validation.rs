//! Validation-at-the-boundary free functions: `require` and `repair`.
//!
//! `require` parses an input and enforces a geometry contract (kind/dimension/
//! CRS); `repair` fixes invalid geometries. Both delegate to the crate-root and
//! `geometry` validation kernels via `use super::*`.

use pyo3::prelude::*;

use crate::crs::frame::optional_epochs_equal;
use crate::error::Error;
use crate::geometry::GeometryErrorKind;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::storage::GeometryArrayStorage;
use crate::geometry::types::ShapeHeapMemo;
use crate::py::errors::crs_mismatch_error;
use crate::py::functions::bulk_rows::{StreamedRow, stream_bulk};
use crate::py::sizeof::python_sizeof;
use crate::py::space::{PySpace, declared_space, parse_model};
use crate::py::support::geojson::parse_geojson_geometry_mapping;
use crate::py::support::native_geometry_column;
use crate::py::wire_crs::{rebase_ewkt_parse_error, resolve_wire_crs, split_ewkt_srid};
use crate::py::{errors, support, vectors};
use crate::{
    CoordinateAxes, Crs, FrameError, GeoJsonDecodeContext, HeapSize, PyGeometry, PyGeometryArray,
    ScalarOrIterator, Typed, ValidationIssue, classify_scalar_or_iterator,
    coerce_geojson_geometry_value, crs_arc, crs_label, exact_geometry, expected_geometry_or_array,
    geometry, guard_epoch_frame, io, is_wkt_string, parse_crs, parse_geojson_slice,
    parse_wkb_geometry,
};

/// Parse and require a geometry contract at an input boundary.
///
/// Parameters
/// ----------
/// value : geometry-like or iterable of geometry-like
///     One geometry, a `GeometryArray`, a geometry-valued `ListArray`, or an
///     iterable. Foreign scalar inputs may be WKT, WKB, GeoJSON mappings/text,
///     or ``__geo_interface__`` objects. Geometry-valued groups are flattened
///     in group order and return a `GeometryArray`.
/// space : Space, optional
///     Require the complete interpretation, including frame, model and epoch.
///     Cannot be combined with ``crs``, ``model`` or ``epoch``.
/// crs : CrsInput, optional
///     Expected CRS for the result. Native values are checked without changing
///     their labels or interpretation; compatible CRS spellings are accepted.
///     Raw formats can use the expected CRS to supply absent source metadata
///     before validation. A conflicting CRS raises ``CRSMismatchError``. When omitted or
///     ``None``, no target is required and an existing CRS is preserved.
///     Accepted forms include authority/WKT/PROJ strings, non-boolean
///     integer-like EPSG codes, ``(authority, code)`` pairs, PROJJSON/CF
///     mappings, objects exposing ``to_authority()``, ``to_epsg()``,
///     ``to_wkt()``, or ``to_json()``, and objects whose ``crs`` or ``srs``
///     property contains another accepted form. Native epochs and models are
///     preserved.
/// model : {'planar', 'chart', 'spherical'}, optional
///     Require the declared interpretation, including for point-only values.
/// epoch : numeric scalar, optional
///     Require the coordinate epoch in decimal years.
/// axes : {'XY', 'XYZ', 'XYM', 'XYZM'}, optional
///     If given, require the geometry's coordinate axes to match exactly,
///     otherwise raise.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     The validated input. Iterables return a `GeometryArray`.
///
/// Raises
/// ------
/// CRSError
///     If ``crs`` is not a recognized CRS.
/// ParseError
///     If foreign GeoJSON is malformed, or its legacy ``crs`` member is
///     unsupported or conflicts with ``crs`` (``format`` is ``"geojson"``).
/// CRSMismatchError
///     If an already-decoded / native / non-GeoJSON geometry's CRS conflicts
///     with ``crs`` or its epoch conflicts with the requirement. EWKT/EWKB
///     embedded SRID conflicts use this error too.
/// GeometryError
///     If the geometry model conflicts with the requested interpretation.
/// TypeError
///     If ``space`` is combined with ``crs``, ``model`` or ``epoch``.
/// InvalidGeometryError
///     If the geometry is invalid, or its axes differ from ``axes``.
///     Geographic validity uses exact quotient topology, so longitude aliases
///     and seam cuts do not depend on stored spelling. Out-of-domain latitude
///     is invalid. For quotient-topology issues, the location is a canonical
///     coordinate of the issue's contact set, chosen deterministically by
///     minimum latitude then longitude.
///     Projected and CRS-free geometry remains planar.
///
/// See Also
/// --------
/// Geometry.validate : Structured validity report.
/// Geometry.repair : Fix the geometry.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.require(gm.Point(1, 2, space=gm.Space(crs=4326)), crs=4326).to_wkt()
/// 'POINT (1 2)'
#[pyfunction]
#[pyo3(signature = (value, *, space = None, crs = None, model = None, epoch = None, axes = None))]
pub(crate) fn require(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
    crs: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    epoch: Option<&Bound<'_, PyAny>>,
    axes: Option<CoordinateAxes>,
) -> PyResult<Py<PyAny>> {
    if space.is_some() && (crs.is_some() || model.is_some() || epoch.is_some()) {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "space is mutually exclusive with crs, model and epoch",
        ));
    }
    let required_space = space.map(|space| space.value.clone());
    let required_model = model.map(parse_model).transpose()?;
    let required_epoch = crate::coordinate_epoch_option("epoch", epoch)?;
    // Parse the expected CRS once for every lane (scalar, array, foreign
    // iterable) so row parsers never re-canonicalize the same text.
    let expected = match &required_space {
        Some(space) => space.crs_owned(),
        None => parse_crs(crs)?,
    };
    let crs = if required_space.is_some() {
        None
    } else {
        expected.clone()
    };
    let contract = SpaceContract {
        space: required_space,
        crs,
        model: required_model,
        epoch: required_epoch,
    };
    if let Some(geometry) = exact_geometry(value) {
        let geometry =
            require_geometry_contract(geometry.clone(), &contract, axes, None, Some(py))?;
        return Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind());
    }
    if let Some(column) = native_geometry_column(value)? {
        let array = column.array();
        let array = require_array_contract(array.clone(), &contract, axes, Some(py))?;
        return Ok(array.into_pyobject(py)?.into_any().unbind());
    }
    if let Ok(groups) = value.cast::<vectors::Groups>()
        && let Some(array) = groups.get().geometry_values_view()?
    {
        let array = require_array_contract(array, &contract, axes, Some(py))?;
        return Ok(array.into_pyobject(py)?.into_any().unbind());
    }
    match classify_scalar_or_iterator(value)? {
        ScalarOrIterator::Bytes(bytes) => {
            let geometry =
                parse_require_bytes_slice(bytes.as_slice(), expected.as_ref(), &contract)?;
            let geometry = require_geometry_contract(geometry, &contract, axes, None, None)?;
            Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind())
        },
        ScalarOrIterator::Scalar => {
            let geometry = require_geometry_contract(
                parse_require_text_or_mapping(value, expected.as_ref(), &contract)?,
                &contract,
                axes,
                None,
                None,
            )?;
            Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind())
        },
        ScalarOrIterator::GeoInterface(interface) => {
            let parsed = parse_geojson_geometry_mapping(&interface)?;
            let geometry = require_geometry_contract(
                parse_require_geojson_value(&parsed, expected.as_ref(), &contract)?,
                &contract,
                axes,
                None,
                None,
            )?;
            Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind())
        },
        ScalarOrIterator::Iterator(iter) => {
            let expected_for_rows = expected.clone();
            let empty_space = if expected.is_none() && contract.space.is_none() {
                Space::new_planar(None, None)?
            } else {
                contract.input_space(expected)?
            };
            let row_contract = contract.clone();
            let array = stream_bulk(
                value,
                iter,
                empty_space,
                declared_space(value),
                move |item, row| {
                    let geometry = if let Some(geometry) = exact_geometry(item) {
                        geometry.clone()
                    } else {
                        parse_require_input(item, expected_for_rows.as_ref(), &row_contract)?
                    };
                    let geometry =
                        require_geometry_contract(geometry, &row_contract, axes, Some(row), None)?;
                    Ok(StreamedRow {
                        shape: geometry.shape.shape().clone(),
                        space: geometry.frame,
                    })
                },
            )?;
            contract.check(&array.frame, None)?;
            Ok(array.into_pyobject(py)?.into_any().unbind())
        },
    }
}

/// Requirements are checked against admitted values without changing their labels.
#[derive(Clone)]
struct SpaceContract {
    space: Option<Space>,
    crs: Option<Crs>,
    model: Option<GeometryModel>,
    epoch: Option<f64>,
}

impl SpaceContract {
    fn check(&self, actual: &Space, row: Option<usize>) -> PyResult<()> {
        if let Some(expected) = &self.space {
            actual.compatible(expected, "require")?;
        } else {
            require_crs_match(actual.crs_ref(), self.crs.as_ref(), row)?;
            if let Some(model) = self.model
                && actual.model() != model
            {
                return Err(Error::from(GeometryErrorKind::ModelMismatch {
                    operation: "require".into(),
                    left: actual.model().name(),
                    right: model.name(),
                })
                .into());
            }
            if let Some(epoch) = self.epoch
                && !optional_epochs_equal(actual.epoch(), Some(epoch))
            {
                return Err(Error::from(FrameError::EpochMismatch {
                    operation: "require".into(),
                    left: actual.epoch(),
                    right: Some(epoch),
                })
                .into());
            }
        }
        Ok(())
    }

    fn input_space(&self, crs: Option<Crs>) -> PyResult<Space> {
        let epoch = self.space.as_ref().map_or(self.epoch, Space::epoch);
        let model = self
            .space
            .as_ref()
            .map_or_else(|| self.model.unwrap_or(GeometryModel::Planar), Space::model);
        Ok(Space::new(crate::Frame::new(crs, epoch)?, model)?)
    }
}

/// Check a native value's CRS without adopting metadata or replacing its label.
fn require_crs_match(
    actual: Option<&Crs>,
    expected: Option<&Crs>,
    row: Option<usize>,
) -> PyResult<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    match actual {
        Some(actual) if crate::crs_operationally_equal(actual, expected)? => Ok(()),
        actual => Err(crs_mismatch_error(
            format!(
                "expected CRS {}, got {}",
                crs_label(Some(expected.as_str())),
                crs_label(actual.map(Crs::as_str)),
            ),
            Some(expected.as_str()),
            actual.map(Crs::as_str),
            row,
        )),
    }
}

fn require_geometry_contract(
    geometry: PyGeometry,
    contract: &SpaceContract,
    axes: Option<CoordinateAxes>,
    row: Option<usize>,
    py: Option<Python<'_>>,
) -> PyResult<PyGeometry> {
    contract.check(&geometry.frame, row)?;
    if let Some(axes) = axes
        && geometry.shape.coordinate_axes() != axes.as_str()
    {
        let issue = ValidationIssue::new(
            "coordinate_axes_mismatch",
            format!(
                "expected axes {:?}, got {:?}",
                axes.as_str(),
                geometry.shape.coordinate_axes(),
            ),
            None,
            "$",
        );
        return Err(errors::invalid_geometry_issue(&issue, row));
    }
    let plan = geometry.prepared_plan();
    let domain = geometry::topology_domain(&geometry.frame)?;
    let issue = match py {
        Some(py) => py.detach(move || geometry::validate_data_in_frame(&plan, domain)),
        None => geometry::validate_data_in_frame(&plan, domain),
    }?;
    if let Some(issue) = issue {
        return Err(errors::invalid_geometry_issue(&issue, row));
    }
    Ok(geometry)
}

#[expect(
    clippy::redundant_closure_for_method_calls,
    reason = "PresentRow is private to array::prepared; the closure avoids exposing that implementation type"
)]
fn require_array_contract(
    array: PyGeometryArray,
    contract: &SpaceContract,
    axes: Option<CoordinateAxes>,
    py: Option<Python<'_>>,
) -> PyResult<PyGeometryArray> {
    contract.check(&array.frame, None)?;
    if let Some(axes) = axes {
        let axes_diagnostic = match array.storage() {
            GeometryArrayStorage::Packed(packed) => {
                let actual = packed.axes();
                (actual != axes).then(|| {
                    let row = array
                        .row_operation()
                        .present_rows()
                        .next()
                        .map(|row| row.logical());
                    (format!("{:?}", actual.as_str()), row)
                })
            },
            GeometryArrayStorage::Mixed(_) => {
                let mut seen: Vec<CoordinateAxes> = Vec::new();
                let mut first_mismatch = None;
                for row in array.row_operation().present_rows() {
                    let row_axes = row.row().axes();
                    if !seen.contains(&row_axes) {
                        seen.push(row_axes);
                    }
                    if first_mismatch.is_none() && row_axes != axes {
                        first_mismatch = Some(row.logical());
                    }
                }
                let mismatch =
                    first_mismatch.is_some() || (seen.is_empty() && axes != CoordinateAxes::XY);
                mismatch.then(|| {
                    let got = match seen.as_slice() {
                        [] => format!("{:?}", CoordinateAxes::XY.as_str()),
                        [one] => format!("{:?}", one.as_str()),
                        many => format!(
                            "mixed ({})",
                            many.iter()
                                .map(|axes| axes.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    };
                    (got, first_mismatch)
                })
            },
        };
        if let Some((got, row)) = axes_diagnostic {
            let issue = ValidationIssue::new(
                "coordinate_axes_mismatch",
                format!("expected axes {:?}, got {got}", axes.as_str()),
                None,
                "$",
            );
            return Err(errors::invalid_geometry_issue(&issue, row));
        }
    }
    let domain = geometry::topology_domain(&array.frame)?;
    let first_issue = |array: &PyGeometryArray| -> crate::error::Result<_> {
        for row in array.row_operation().present_rows() {
            let logical = row.logical();
            if let Some(issue) = row
                .row()
                .try_with_shape(|shape| geometry::validate_shape_in_frame(shape, domain))?
            {
                return Ok(Some((logical, issue)));
            }
        }
        Ok(None)
    };
    if let Some(py) = py {
        let (array, issue) = py.detach(move || {
            let issue = first_issue(&array)?;
            Ok::<_, crate::error::Error>((array, issue))
        })?;
        if let Some((row, issue)) = issue {
            return Err(errors::invalid_geometry_issue(&issue, Some(row)));
        }
        return Ok(array);
    }
    if let Some((row, issue)) = first_issue(&array)? {
        return Err(errors::invalid_geometry_issue(&issue, Some(row)));
    }
    Ok(array)
}

fn parse_require_wkt(
    text: &str,
    fallback: Option<&Crs>,
    contract: &SpaceContract,
) -> PyResult<PyGeometry> {
    let (body, srid) = split_ewkt_srid(text)?;
    let embedded = io::crs_from_optional_srid(srid)?;
    let crs = resolve_wire_crs(embedded.map(crs_arc), fallback, "EWKT SRID")?;
    guard_epoch_frame(None, crs.as_ref())?;
    let shape = io::parse_wkt(body).map_err(|error| rebase_ewkt_parse_error(error, text, body))?;
    let space = contract.input_space(crs.clone())?;
    let geometry = PyGeometry::new_with_crs_epoch(shape, crs, space.epoch())?;
    Ok(geometry.retag_frame(space))
}

fn parse_require_geojson_value(
    value: &serde_json::Value,
    target: Option<&Crs>,
    contract: &SpaceContract,
) -> PyResult<PyGeometry> {
    let Some((shape, frame)) = coerce_geojson_geometry_value(
        value,
        GeoJsonDecodeContext::GeometryLike,
        crate::io::LegacyGeoJsonCrsPolicy::Adopt(target.map(Crs::as_str)),
        None,
    )?
    else {
        return Err(crate::io::IoError::geojson(
            "Feature has null geometry (an unlocated feature); use \
             from_geojson to retain its properties and ID",
        )
        .into());
    };
    let epoch = contract.space.as_ref().map_or(contract.epoch, Space::epoch);
    let frame = if let Some(epoch) = epoch {
        Space::new(
            crate::Frame::new(frame.crs_owned(), Some(epoch))?,
            frame.model(),
        )?
    } else {
        frame
    };
    Ok(PyGeometry::with_frame(shape, frame))
}

fn parse_require_bytes_slice(
    data: &[u8],
    fallback: Option<&Crs>,
    contract: &SpaceContract,
) -> PyResult<PyGeometry> {
    if matches!(
        data.iter()
            .copied()
            .find(|byte| !byte.is_ascii_whitespace()),
        Some(b'{' | b'[')
    ) {
        let parsed = parse_geojson_slice(data)?;
        return parse_require_geojson_value(&parsed, fallback, contract);
    }
    let geometry = parse_wkb_geometry(data)?;
    let resolved = resolve_wire_crs(geometry.crs_ref().cloned(), fallback, "EWKB SRID")?;
    Ok(geometry.retag_frame(contract.input_space(resolved)?))
}

fn parse_require_input(
    geom: &Bound<'_, PyAny>,
    fallback: Option<&Crs>,
    contract: &SpaceContract,
) -> PyResult<PyGeometry> {
    if let Some(bytes) = crate::capture_bytes(geom)?.bytes() {
        return parse_require_bytes_slice(bytes.as_slice(), fallback, contract);
    }
    parse_require_text_or_mapping(geom, fallback, contract)
}
fn parse_require_text_or_mapping(
    geom: &Bound<'_, PyAny>,
    fallback: Option<&Crs>,
    contract: &SpaceContract,
) -> PyResult<PyGeometry> {
    if let Ok(text) = geom.cast::<pyo3::types::PyString>() {
        let text = text.to_cow()?;
        if is_wkt_string(text.as_ref()) {
            return parse_require_wkt(text.as_ref(), fallback, contract);
        }
        // GeoJSON text: same shared coercer as mapping / interface / bytes.
        let parsed = support::parse_geojson_text(text.as_ref())?;
        return parse_require_geojson_value(&parsed, fallback, contract);
    }
    let interface = geom.getattr_opt(pyo3::intern!(geom.py(), "__geo_interface__"))?;
    let parsed = parse_geojson_geometry_mapping(interface.as_ref().unwrap_or(geom))?;
    parse_require_geojson_value(&parsed, fallback, contract)
}

/// A structured geometry-validity verdict.
///
/// Returned by ``geom.validate()``: truthy when the geometry is valid;
/// otherwise ``report.reason`` names the OGC violation, ``report.location``
/// pinpoints it, ``report.path`` addresses the offending part, and
/// ``report.code``/``report.detail`` provide stable machine-readable and
/// human-readable issue data.
/// Validation reports describe invalid geometries and their reasons.
#[pyclass(name = "ValidationReport", module = "gometry", frozen, immutable_type)]
#[derive(Clone, Debug)]
pub struct PyValidationReport {
    pub geometry: PyGeometry,
    pub issue: Option<ValidationIssue>,
}

type ValidationReportPickleArgs = (Typed,);

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled `ValidationReport` from its geometry only (internal;
/// see ``ValidationReport.__reduce__``).
///
/// The verdict is always re-derived via the same path as ``Geometry.validate``
/// — forged `.valid` / nonfinite diagnostic locations in the payload are never
/// trusted.
#[pyfunction]
pub(crate) fn _unpickle_validation_report_v1(
    py: Python<'_>,
    geometry: &Bound<'_, PyAny>,
) -> PyResult<PyValidationReport> {
    let geometry = exact_geometry(geometry)
        .ok_or_else(expected_geometry_or_array)?
        .clone();
    geometry.validate_impl(py)
}

// --- ValidationReport #[pymethods] (moved from crate root) ---

frozen_pymethods! {
impl PyValidationReport {
    /// ``case ValidationReport(False, reason)`` destructures the verdict.
    #[classattr]
    const fn __match_args__() -> (
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
    ) {
        ("is_valid", "reason", "location", "path", "code", "detail")
    }

    /// Whether the geometry is valid (also the report's truth value).
    ///
    /// Returns
    /// -------
    /// bool
    #[getter]
    pub const fn is_valid(&self) -> bool {
        self.issue.is_none()
    }

    /// Human-readable reason for the first validity problem, or ``None``.
    ///
    /// Returns
    /// -------
    /// str or None
    #[getter]
    pub fn reason(&self) -> Option<String> {
        self.issue.as_ref().map(|issue| issue.detail.clone())
    }

    /// Stable machine-readable validity code, or ``None`` for a valid report.
    ///
    /// Returns
    /// -------
    /// str or None
    #[getter]
    pub fn code(&self) -> Option<&'static str> {
        self.issue.as_ref().map(|issue| issue.code)
    }

    /// Detail for the first validity issue, or ``None`` for a valid report.
    ///
    /// Returns
    /// -------
    /// str or None
    #[getter]
    pub fn detail(&self) -> Option<String> {
        self.issue.as_ref().map(|issue| issue.detail.clone())
    }

    /// ``(x, y)`` location of the first problem, when known.
    ///
    /// For quotient-topology issues, the location is a canonical coordinate of
    /// the issue's contact set, chosen deterministically by minimum latitude
    /// then longitude.
    ///
    /// Returns
    /// -------
    /// tuple or None
    #[getter]
    pub fn location(&self) -> Option<(f64, f64)> {
        self.issue
            .as_ref()
            .and_then(|issue| issue.location)
            .map(|point| (point.x, point.y))
    }

    /// Structural path to the first problem (e.g. ``'$.shell'``), when known.
    ///
    /// Returns
    /// -------
    /// str or None
    #[getter]
    pub fn path(&self) -> Option<String> {
        self.issue.as_ref().and_then(|issue| issue.path.clone())
    }

    /// ``sys.getsizeof`` support: Python's allocation base plus the retained geometry
    /// coordinate payload and any validation issue strings.
    ///
    /// Raises
    /// ------
    /// OverflowError
    ///     If the reported size exceeds Python's ``Py_ssize_t`` range.
    pub fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<isize> {
        python_sizeof(slf.py(), slf.as_any(), slf.borrow().heap_bytes())
    }

    pub const fn __bool__(&self) -> bool {
        self.is_valid()
    }

    /// Reports are immutable values: equal when they describe the same
    /// geometry with the same verdict. Other types defer.
    pub fn __eq__(&self, other: &Self) -> bool {
        let (left, right) = (&self.geometry, &other.geometry);
        left.frame == right.frame
            && left.shape == right.shape
            && self.issue == other.issue
    }

    /// Hash consistent with `__eq__`.
    pub fn __hash__(&self) -> u64 {
        crate::collections::python_hash(&(
            &self.geometry.frame,
            &self.geometry.shape,
            &self.issue,
        ))
    }

    /// Pickle support: serialize the geometry only; the verdict is recomputed
    /// on unpickle (never trusts derived state in the payload).
    pub fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, ValidationReportPickleArgs)> {
        Ok((
            crate::gometry_lib_module(py)?
                .getattr(pyo3::intern!(py, "_unpickle_validation_report_v1"))?
                .unbind(),
            (Typed(self.geometry.clone()),),
        ))
    }

    pub fn __repr__(&self) -> String {
        self.issue.as_ref().map_or_else(
            || "<ValidationReport valid>".to_owned(),
            |issue| format!("<ValidationReport invalid reason={:?}>", issue.detail),
        )
    }
}
}

impl HeapSize for PyValidationReport {
    fn heap_bytes(&self) -> usize {
        ShapeHeapMemo::default()
            .coordinate_bytes(self.geometry.shape.shape())
            .saturating_add(self.issue.heap_bytes())
    }
}

impl HeapSize for ValidationIssue {
    fn heap_bytes(&self) -> usize {
        self.detail
            .heap_bytes()
            .saturating_add(self.path.heap_bytes())
    }
}
