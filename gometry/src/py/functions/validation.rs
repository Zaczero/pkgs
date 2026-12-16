//! Validation-at-the-boundary free functions: `require` and `repair`.
//!
//! `require` parses an input and enforces a geometry contract (kind/dimension/
//! CRS); `repair` fixes invalid geometries. Both delegate to the crate-root and
//! `geometry` validation kernels via `use super::*`.

use pyo3::prelude::*;

use crate::crs::frame::{
    epoch_label, optional_crs_labels_operationally_equal, optional_epochs_equal,
};
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::storage::GeometryArrayStorage;
use crate::geometry::types::ShapeHeapMemo;
use crate::py::functions::bulk_rows::{StreamedRow, stream_bulk};
use crate::py::sizeof::python_sizeof;
use crate::py::space::{PySpace, declared_space, parse_model};
use crate::py::support::{
    FeaturePolicy, GeometryInputRow, GeometryRow, OwnedGeometryItem, geometry_inputs,
    geometry_source, try_own_geometry_item,
};
use crate::py::wire_crs::{parse_wkt_row, resolve_wire_crs};
use crate::py::{errors, support, vectors};
use crate::{
    CoordinateAxes, Crs, GeoJsonDecodeContext, HeapSize, PyGeometry, PyGeometryArray, Typed,
    ValidationIssue, coerce_geojson_geometry_value, crs_label, exact_geometry,
    expected_geometry_or_array, geometry, io, is_wkt_string, parse_crs, parse_geojson_slice,
};

/// Parse and require a geometry contract at an input boundary.
///
/// Parameters
/// ----------
/// value : geometry-like or iterable of geometry-like
///     One geometry, a `GeometryArray`, a geometry-valued `ListArray`, or an
///     iterable. A native ``Feature`` supplies its geometry, keeping its Space.
///     In an iterable, a missing geometry contributes a missing row. Foreign
///     mappings and providers follow ``from_geo_interface``; serialized inputs
///     may be WKT, WKB or GeoJSON. Serialized GeoJSON defaults to CRS84;
///     a raw mapping without a CRS is unreferenced. Geometry-valued groups
///     are flattened in group order and return a `GeometryArray`.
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
///     If a foreign geometry is malformed, or a named CRS member conflicts
///     with the requested Space. ``format`` distinguishes a geometry mapping
///     (``"geo_interface"``) from GeoJSON text (``"geojson"``).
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
    let contract = match space {
        Some(space) => SpaceContract::Complete(space.value.clone()),
        None => SpaceContract::Fields {
            model: model.map(parse_model).transpose()?,
            epoch: crate::coordinate_epoch_option("epoch", epoch)?,
            crs: parse_crs(crs)?,
        },
    };
    if let Some(geometry) = exact_geometry(value) {
        let geometry =
            require_geometry_contract(geometry.clone(), &contract, axes, None, Some(py))?;
        return Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind());
    }
    let source = geometry_source(value)?;
    let value = source.as_ref().unwrap_or(value);
    if let Some(array) = crate::exact_geometry_array(value) {
        let array = require_array_contract(array.clone(), &contract, axes, Some(py))?;
        return Ok(array.into_pyobject(py)?.into_any().unbind());
    }
    if let Ok(groups) = value.cast::<vectors::Groups>()
        && let Some(array) = groups.get().geometry_values_view()?
    {
        let array = require_array_contract(array, &contract, axes, Some(py))?;
        return Ok(array.into_pyobject(py)?.into_any().unbind());
    }
    let mut srids = io::EpsgSrids::default();
    if source.is_none()
        && let Some(input) = parse_require_input(value, &contract, &mut srids)?
    {
        let GeometryRow::Present(geometry) = input else {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "require expects a geometry, but Feature.geometry is None",
            ));
        };
        let geometry = require_geometry_contract(geometry, &contract, axes, None, Some(py))?;
        return Ok(Typed(geometry).into_pyobject(py)?.into_any().unbind());
    }
    let iter = value.try_iter()?;
    let empty_space = match contract.crs() {
        Some(crs) => contract.input_space(Some(crs.clone()))?,
        None => Space::default(),
    };
    let capacity = crate::optional_len(value)?.unwrap_or_default();
    let array = stream_bulk(
        capacity,
        geometry_inputs(iter, crate::is_concrete_batch(value)?.then_some(capacity)),
        empty_space,
        declared_space(value),
        |item, row| {
            let parsed = match item {
                GeometryInputRow::Original(value) => {
                    parse_require_input(value, &contract, &mut srids)?
                        .ok_or_else(expected_geometry_or_array)?
                },
                GeometryInputRow::Shapely(bytes) => parse_require_item(
                    OwnedGeometryItem::Shapely(support::wkb_payload(bytes)?),
                    &contract,
                    &mut srids,
                )?,
            };
            match parsed {
                GeometryRow::Missing(space) => {
                    if let Some(declared) = &space {
                        contract.check(declared, Some(row))?;
                    }
                    Ok(GeometryRow::Missing(space))
                },
                GeometryRow::Present(geometry) => {
                    let validated =
                        require_geometry_contract(geometry, &contract, axes, Some(row), None)?;
                    Ok(GeometryRow::Present(StreamedRow::from(validated)))
                },
            }
        },
    )?;
    contract.check(&array.frame, None)?;
    Ok(array.into_pyobject(py)?.into_any().unbind())
}

/// A complete Space asserts even the absence of a CRS or epoch. An omitted
/// field in a partial requirement leaves that field unconstrained.
enum SpaceContract {
    Complete(Space),
    Fields {
        crs: Option<Crs>,
        model: Option<GeometryModel>,
        epoch: Option<f64>,
    },
}

impl SpaceContract {
    const fn crs(&self) -> Option<&Crs> {
        match self {
            Self::Complete(space) => space.crs_ref(),
            Self::Fields { crs, .. } => crs.as_ref(),
        }
    }

    const fn epoch(&self) -> Option<f64> {
        match self {
            Self::Complete(space) => space.epoch(),
            Self::Fields { epoch, .. } => *epoch,
        }
    }

    const fn model(&self) -> Option<GeometryModel> {
        match self {
            Self::Complete(space) => Some(space.model()),
            Self::Fields { model, .. } => *model,
        }
    }

    fn check(&self, actual: &Space, row: Option<usize>) -> PyResult<()> {
        let complete = matches!(self, Self::Complete(_));
        let crs = self.crs().map(Crs::as_str);
        if (complete || crs.is_some())
            && !optional_crs_labels_operationally_equal(crs, actual.crs_str())?
        {
            return Err(errors::crs_mismatch_error(
                format!(
                    "expected CRS {}, got {}",
                    crs_label(crs),
                    crs_label(actual.crs_str())
                ),
                crs,
                actual.crs_str(),
                row,
            ));
        }
        let epoch = self.epoch();
        if (complete || epoch.is_some()) && !optional_epochs_equal(epoch, actual.epoch()) {
            return Err(errors::epoch_mismatch_error(
                format!(
                    "expected coordinate epoch {}, got {}",
                    epoch_label(epoch),
                    epoch_label(actual.epoch())
                ),
                epoch,
                actual.epoch(),
                row,
            ));
        }
        if let Some(model) = self.model()
            && actual.model() != model
        {
            return Err(errors::model_mismatch_error(
                format!(
                    "expected model {}, got {}",
                    model.name(),
                    actual.model().name()
                ),
                "require",
            ));
        }
        Ok(())
    }

    fn input_space(&self, crs: Option<Crs>) -> PyResult<Space> {
        if let Self::Complete(space) = self
            && crs.as_ref() == space.crs_ref()
        {
            return Ok(space.clone());
        }
        let model = self.model().unwrap_or(GeometryModel::Planar);
        Ok(Space::new(crate::Frame::new(crs, self.epoch())?, model)?)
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
    contract: &SpaceContract,
    srids: &mut io::EpsgSrids,
) -> PyResult<PyGeometry> {
    let parsed = parse_wkt_row(text)?;
    let embedded = srids.resolve(parsed.srid)?;
    let crs = resolve_wire_crs(embedded, contract.crs(), "EWKT SRID")?;
    let shape = parsed.shape;
    let space = contract.input_space(crs)?;
    Ok(PyGeometry::with_frame(
        space.admit_coordinates(shape)?,
        space,
    ))
}

/// Serialized documents use the same CRS and Planar edge convention as
/// `from_geojson`, even when the caller supplied no additional requirements.
fn parse_require_geojson_value(
    value: &serde_json::Value,
    contract: &SpaceContract,
) -> PyResult<GeometryRow> {
    let crs = match contract {
        SpaceContract::Fields { crs: None, .. } => Some(crate::wgs84_crs()),
        SpaceContract::Complete(_) | SpaceContract::Fields { crs: Some(_), .. } => {
            contract.crs().cloned()
        },
    };
    let epoch = contract.epoch();
    support::require_geojson_crs(crs.as_deref())?;
    let parsed = coerce_geojson_geometry_value(
        value,
        GeoJsonDecodeContext::NullableRow,
        io::LegacyGeoJsonCrsPolicy::Fixed(crs.as_deref()),
        epoch,
    )?;
    Ok(match parsed {
        Some((shape, frame)) => GeometryRow::Present(PyGeometry::with_frame(shape, frame)),
        None => GeometryRow::Missing(Some(Space::new_planar(crs, epoch)?)),
    })
}

/// Acquire once, both for the scalar/iterator decision and for every row.
/// Only a non-scalar returns None; a missing feature is still a scalar row.
fn parse_require_input(
    value: &Bound<'_, PyAny>,
    contract: &SpaceContract,
    srids: &mut io::EpsgSrids,
) -> PyResult<Option<GeometryRow>> {
    if let Ok(text) = value.cast::<pyo3::types::PyString>() {
        let text = text.to_cow()?;
        let row = if is_wkt_string(&text) {
            GeometryRow::Present(parse_require_wkt(&text, contract, srids)?)
        } else {
            parse_require_geojson_value(&support::parse_geojson_text(&text)?, contract)?
        };
        return Ok(Some(row));
    }
    let Some(item) = try_own_geometry_item(value, FeaturePolicy::Project)? else {
        return Ok(None);
    };
    Ok(Some(parse_require_item(item, contract, srids)?))
}

fn parse_require_item(
    mut item: OwnedGeometryItem,
    contract: &SpaceContract,
    srids: &mut io::EpsgSrids,
) -> PyResult<GeometryRow> {
    let row = match item {
        OwnedGeometryItem::Missing => GeometryRow::Missing(None),
        OwnedGeometryItem::Native(geometry) => GeometryRow::Present(geometry),
        OwnedGeometryItem::Bytes(bytes) => {
            let data = bytes.as_slice();
            if matches!(
                data.iter()
                    .copied()
                    .find(|byte| !byte.is_ascii_whitespace()),
                Some(b'{' | b'[')
            ) {
                parse_require_geojson_value(&parse_geojson_slice(data)?, contract)?
            } else {
                let (shape, embedded) = srids.decode_wkb(data)?;
                let resolved = resolve_wire_crs(embedded, contract.crs(), "EWKB SRID")?;
                let space = contract.input_space(resolved)?;
                GeometryRow::Present(PyGeometry::with_frame(
                    space.admit_coordinates(shape)?,
                    space,
                ))
            }
        },
        OwnedGeometryItem::Mapping(_) | OwnedGeometryItem::Shapely(_) => {
            // The carrier supplies Planar edges. Import its frame first, then
            // check the requested model just as for native and GeoJSON rows.
            let selected = match contract {
                SpaceContract::Complete(space) => Some(Space::planar(space.frame().clone())),
                SpaceContract::Fields {
                    crs: Some(crs),
                    epoch,
                    ..
                } => Some(Space::new_planar(Some(crs.clone()), *epoch)?),
                SpaceContract::Fields { crs: None, .. } => None,
            };
            let row: GeometryRow = item.parse_row(selected.as_ref(), srids)?;
            // A partial requirement can supply an epoch while adopting an
            // embedded CRS. An explicit Space already includes its own epoch.
            if selected.is_none()
                && let Some(epoch) = contract.epoch()
            {
                let stamped = |space: &Space| Space::new_planar(space.crs_owned(), Some(epoch));
                match row {
                    GeometryRow::Present(geometry) => {
                        let space = stamped(&geometry.frame)?;
                        GeometryRow::Present(geometry.retag_frame(space))
                    },
                    GeometryRow::Missing(space) => {
                        GeometryRow::Missing(space.as_ref().map(stamped).transpose()?)
                    },
                }
            } else {
                row
            }
        },
    };
    Ok(row)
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
