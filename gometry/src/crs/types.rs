//! Public CRS data-transfer objects: `CrsInfo` and the metadata/options/
//! catalog structs returned across the CRS API, plus the internal transform
//! failure carrier. FFI and cache logic stays in the sibling engine modules.
//!
//! Result DTOs mostly derive [`IntoPyObject`], which converts a named struct
//! into a `PyDict` keyed by field names — the field names and order ARE the
//! Python dict contract, so renames here are API changes.

use std::borrow::Cow;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3::{IntoPyObject, IntoPyObjectRef};
use smol_str::SmolStr;

use crate::crs::Confidence;

crate::tokens::token_enum! {
    /// How `CRS.same_as` compares two CRS — one mutually-exclusive choice
    /// instead of an `(exact, ignore_axis_order)` bool pair whose
    /// `(true, true)` state was illegal and only rejected at runtime.
    pub(crate) enum CrsComparison("CRS comparison mode", token = none, param = "mode") {
        /// Equivalent ignoring geographic axis order (lon/lat vs lat/lon).
        IgnoreAxisOrder = "ignore_axis_order",
        /// Strict, exact match (every detail identical).
        Exact = "exact",
    }
}

crate::tokens::token_enum! {
    /// WKT dialect/version for CRS serialization, parsed once at the boundary
    /// instead of re-matching the version string on every export.
    pub(crate) enum WktVersion("WKT version", normalize = export_token, token = none) {
        /// WKT2:2019 (the default).
        Wkt2_2019 = "WKT2_2019",
        /// WKT2:2019, simplified profile.
        Wkt2_2019Simplified = "WKT2_2019_SIMPLIFIED",
        /// WKT2:2015.
        Wkt2_2015 = "WKT2_2015",
        /// WKT2:2015, simplified profile.
        Wkt2_2015Simplified = "WKT2_2015_SIMPLIFIED",
        /// WKT1, GDAL dialect.
        Wkt1Gdal = "WKT1_GDAL",
        /// WKT1, ESRI dialect.
        Wkt1Esri = "WKT1_ESRI",
    }
}

impl std::hash::Hash for WktVersion {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (*self as u8).hash(state);
    }
}

crate::tokens::token_enum! {
    /// WKT `OUTPUT_AXIS` rule: whether to emit `AXIS[]` nodes. One enum
    /// instead of the `"auto"`/`"yes"`/`"no"` string re-parsed in both
    /// validation and export.
    pub(crate) enum WktAxisRule("WKT output_axis", normalize = lowercase_token, token = none, param = "output_axis") {
        /// Let PROJ decide based on the WKT version (the default).
        Auto = "auto",
        /// Always emit axis nodes.
        Yes = "yes",
        /// Never emit axis nodes.
        No = "no",
    }
}

crate::tokens::token_from_pyobject!(WktVersion, WktAxisRule, CrsComparison, ProjDirection);

/// PROJ database object type — one enum behind the `kind` string.
///
/// Used by the CRS catalog/search/codes APIs, replacing the
/// string↔`PJ_TYPE`↔`PJ_CATEGORY` re-matching that was split across three free
/// functions and re-run on every catalog query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CrsObjectKind {
    /// Any CRS (the default).
    Crs,
    GeodeticCrs,
    GeographicCrs,
    Geographic2dCrs,
    Geographic3dCrs,
    GeocentricCrs,
    ProjectedCrs,
    VerticalCrs,
    CompoundCrs,
    TemporalCrs,
    EngineeringCrs,
    BoundCrs,
    OtherCrs,
    DerivedProjectedCrs,
    Ellipsoid,
    PrimeMeridian,
    GeodeticReferenceFrame,
    DynamicGeodeticReferenceFrame,
    VerticalReferenceFrame,
    DynamicVerticalReferenceFrame,
    DatumEnsemble,
    TemporalDatum,
    EngineeringDatum,
    ParametricDatum,
    Conversion,
    Transformation,
    ConcatenatedOperation,
    OtherCoordinateOperation,
}

#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent CRS catalog flags, not a mode bitfield"
)]
pub(crate) struct CrsInfo {
    pub definition: SmolStr,
    pub name: Option<String>,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub kind: &'static str,
    pub is_derived: bool,
    pub deprecated: bool,
    pub remarks: Option<String>,
    pub scope: Option<String>,
    pub coordinate_system: Option<&'static str>,
    pub axis_order: Vec<&'static str>,
    pub celestial_body: Option<String>,
    pub has_point_motion_operation: bool,
    pub area_of_use: Option<AreaOfUse>,
    pub axes: Vec<AxisInfo>,
    pub domains: Vec<DomainInfo>,
    pub sub_crs: Vec<AuthorityObjectInfo>,
    pub source_crs: Option<AuthorityObjectInfo>,
    pub target_crs: Option<AuthorityObjectInfo>,
    pub coordinate_operation: Option<CrsCoordinateOperationInfo>,
    pub geodetic_crs: Option<AuthorityObjectInfo>,
    pub horizontal_datum: Option<AuthorityObjectInfo>,
    pub datum: Option<DatumInfo>,
    pub ellipsoid: Option<EllipsoidInfo>,
    pub prime_meridian: Option<PrimeMeridianInfo>,
    pub(crate) geographic_frame: Option<crate::geographic::GeographicFrame>,
    /// Geometry `Frame` epoch policy, computed from live PROJ objects while
    /// this snapshot is built. Omitted from the public info dict.
    pub(crate) admits_geometry_epoch: bool,
}

impl CrsInfo {
    pub(crate) const fn geographic_frame(&self) -> Option<crate::geographic::GeographicFrame> {
        self.geographic_frame
    }

    /// Whether this CRS — or any component of a compound CRS — has a kind
    /// matching `predicate`.
    pub(crate) fn has_kind(&self, predicate: impl Fn(&str) -> bool) -> bool {
        predicate(self.kind) || self.sub_crs.iter().any(|item| predicate(item.kind))
    }

    pub(crate) fn is_geographic(&self) -> bool {
        self.has_kind(|kind| kind.starts_with("geographic"))
    }

    pub(crate) fn is_projected(&self) -> bool {
        self.has_kind(|kind| kind == "projected")
    }

    pub(crate) fn is_vertical(&self) -> bool {
        self.has_kind(|kind| kind == "vertical")
    }

    pub(crate) fn is_geocentric(&self) -> bool {
        self.has_kind(|kind| kind == "geocentric")
    }

    pub(crate) fn is_compound(&self) -> bool {
        self.kind == "compound"
    }

    pub(crate) fn is_engineering(&self) -> bool {
        self.has_kind(|kind| kind == "engineering")
    }

    pub(crate) fn is_bound(&self) -> bool {
        self.kind == "bound"
    }

    pub(crate) const fn is_deprecated(&self) -> bool {
        self.deprecated
    }
}

impl<'py> IntoPyObject<'py> for CrsInfo {
    type Target = PyDict;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let is_geographic = self.is_geographic();
        let is_projected = self.is_projected();
        let is_vertical = self.is_vertical();
        let is_geocentric = self.is_geocentric();
        let is_compound = self.is_compound();
        let is_engineering = self.is_engineering();
        let is_bound = self.is_bound();
        let Self {
            definition,
            name,
            authority,
            code,
            kind,
            is_derived,
            deprecated,
            remarks,
            scope,
            coordinate_system,
            axis_order,
            celestial_body,
            has_point_motion_operation,
            area_of_use,
            axes,
            domains,
            sub_crs,
            source_crs,
            target_crs,
            coordinate_operation,
            geodetic_crs,
            horizontal_datum,
            datum,
            ellipsoid,
            prime_meridian,
            ..
        } = self;
        let dict = PyDict::new(py);
        dict.set_item("crs", definition.to_string())?;
        dict.set_item("name", name)?;
        dict.set_item("authority", authority)?;
        dict.set_item("code", code)?;
        dict.set_item("kind", kind)?;
        dict.set_item("is_derived", is_derived)?;
        dict.set_item("deprecated", deprecated)?;
        dict.set_item("remarks", remarks)?;
        dict.set_item("scope", scope)?;
        dict.set_item("coordinate_system", coordinate_system)?;
        dict.set_item("axis_order", axis_order)?;
        dict.set_item("celestial_body", celestial_body)?;
        dict.set_item("has_point_motion_operation", has_point_motion_operation)?;
        dict.set_item("area_of_use", area_of_use)?;
        dict.set_item("axes", axes)?;
        dict.set_item("domains", domains)?;
        dict.set_item("sub_crs", sub_crs)?;
        dict.set_item("source_crs", source_crs)?;
        dict.set_item("target_crs", target_crs)?;
        dict.set_item("coordinate_operation", coordinate_operation)?;
        dict.set_item("geodetic_crs", geodetic_crs)?;
        dict.set_item("horizontal_datum", horizontal_datum)?;
        dict.set_item("datum", datum)?;
        dict.set_item("ellipsoid", ellipsoid)?;
        dict.set_item("prime_meridian", prime_meridian)?;
        dict.set_item("is_geographic", is_geographic)?;
        dict.set_item("is_projected", is_projected)?;
        dict.set_item("is_vertical", is_vertical)?;
        dict.set_item("is_geocentric", is_geocentric)?;
        dict.set_item("is_compound", is_compound)?;
        dict.set_item("is_engineering", is_engineering)?;
        dict.set_item("is_bound", is_bound)?;
        Ok(dict)
    }
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct DomainInfo {
    pub scope: Option<String>,
    pub area_of_use: Option<AreaOfUse>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct DatumInfo {
    pub name: Option<String>,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub kind: &'static str,
    pub frame_reference_epoch: Option<f64>,
    pub ensemble_accuracy: Option<f64>,
    pub ensemble_members: Vec<Self>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct EllipsoidInfo {
    pub name: Option<String>,
    pub semi_major_metre: f64,
    pub semi_minor_metre: f64,
    pub inverse_flattening: f64,
    pub is_semi_minor_computed: bool,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct PrimeMeridianInfo {
    pub name: Option<String>,
    pub longitude: f64,
    pub unit_name: Option<String>,
    pub unit_conversion_factor: f64,
}

#[derive(Debug, Clone)]
pub(crate) struct AxisInfo {
    pub name: Option<String>,
    pub abbreviation: Option<String>,
    pub direction: Option<String>,
    pub unit_name: Option<String>,
    pub unit_conversion_factor: f64,
    /// Catalog identity from `proj_cs_get_axis_info`. Not part of `CrsAxisInfo`.
    pub(crate) unit_authority: Option<String>,
    pub(crate) unit_code: Option<String>,
}

impl<'py> IntoPyObject<'py> for AxisInfo {
    type Target = PyDict;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let Self {
            name,
            abbreviation,
            direction,
            unit_name,
            unit_conversion_factor,
            ..
        } = self;
        let dict = PyDict::new(py);
        dict.set_item("name", name)?;
        dict.set_item("abbreviation", abbreviation)?;
        dict.set_item("direction", direction)?;
        dict.set_item("unit_name", unit_name)?;
        dict.set_item("unit_conversion_factor", unit_conversion_factor)?;
        Ok(dict)
    }
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct AreaOfUse {
    pub west: f64,
    pub south: f64,
    pub east: f64,
    pub north: f64,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub(crate) struct AreaOfInterest {
    pub west: f64,
    pub south: f64,
    pub east: f64,
    pub north: f64,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Default)]
pub(crate) struct TransformOptions {
    pub area_of_interest: Option<AreaOfInterest>,
    pub source_epoch: Option<f64>,
    pub target_epoch: Option<f64>,
    pub authority: Option<String>,
    pub(crate) accuracy: Option<crate::NonNegative>,
    pub allow_ballpark: Option<bool>,
    pub only_best: Option<bool>,
    pub force_over: bool,
}

/// A transform failure plus the coordinate ordinal that caused it, when the
/// backend can identify one. Setup, cardinality, allocation, and other
/// operation-wide failures deliberately carry no ordinal.
#[derive(Debug)]
pub(crate) struct TransformFailure {
    pub(crate) error: crate::error::Error,
    pub(crate) coordinate: Option<usize>,
}

impl TransformFailure {
    pub(crate) const fn at(error: crate::error::Error, coordinate: usize) -> Self {
        Self {
            error,
            coordinate: Some(coordinate),
        }
    }

    pub(crate) fn with_coordinate(self, coordinate: Option<usize>) -> Self {
        Self {
            error: self.error,
            coordinate,
        }
    }

    pub(crate) fn offset_coordinate(mut self, offset: usize, chunk_end: usize) -> Self {
        self.coordinate = self.coordinate.map(|coordinate| {
            assert!(
                offset <= chunk_end && coordinate < chunk_end.wrapping_sub(offset),
                "transform returned a coordinate outside its batch"
            );
            offset.wrapping_add(coordinate)
        });
        self
    }
}

impl From<crate::error::Error> for TransformFailure {
    fn from(error: crate::error::Error) -> Self {
        Self {
            error,
            coordinate: None,
        }
    }
}

#[derive(Debug, Default)]
struct TransformExecutionState {
    accuracy_diagnostic: Option<String>,
    diagnostic_events: usize,
    operation: Option<OperationInfo>,
}

/// Execution policy and state accumulated by one [`TransformPlan`].
///
/// The handle is cloneable so a plan can cross the Python GIL-release seam
/// while its caller retains access to diagnostics. It is deliberately not
/// thread-local: one plan owns one execution record, including the selected
/// operation and the first degraded-grid diagnostic in a batch.
#[derive(Debug, Clone, Default)]
pub(crate) struct TransformExecution {
    state: std::sync::Arc<std::sync::Mutex<TransformExecutionState>>,
    /// Required physical observation-epoch transition for geometry execution.
    point_motion: Option<(f64, f64)>,
}

impl TransformExecution {
    /// Begin an independent invocation with the same physical-motion policy.
    ///
    /// Unlike cloning a diagnostic handle, this does not share observations or
    /// warning consumption with another query of a prepared source.
    pub(crate) fn for_invocation(&self) -> Self {
        Self {
            state: std::sync::Arc::default(),
            point_motion: self.point_motion,
        }
    }

    /// Require each selected coordinate operation to carry this epoch motion.
    pub(crate) fn with_point_motion(source_epoch: f64, target_epoch: f64) -> Self {
        Self {
            state: std::sync::Arc::default(),
            point_motion: Some((source_epoch, target_epoch)),
        }
    }

    /// Source and target observation epochs, when physical motion is required.
    pub(crate) const fn point_motion(&self) -> Option<(f64, f64)> {
        self.point_motion
    }

    pub(crate) fn record_diagnostic(&self, message: String) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.diagnostic_events = state.diagnostic_events.saturating_add(1);
        if state.accuracy_diagnostic.is_none() {
            state.accuracy_diagnostic = Some(message);
        }
    }

    pub(crate) fn diagnostic_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .diagnostic_events
    }

    pub(crate) fn take_diagnostic(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .accuracy_diagnostic
            .take()
    }

    pub(crate) fn diagnostic(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .accuracy_diagnostic
            .clone()
    }

    pub(crate) fn record_operation(&self, operation: OperationInfo) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .operation = Some(operation);
    }

    pub(crate) fn operation(&self) -> Option<OperationInfo> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .operation
            .clone()
    }
}

crate::tokens::token_enum! {
    /// Direction of a PROJ pipeline application.
    pub(crate) enum ProjDirection("direction", normalize = lowercase_token, token = none, param = "direction") {
        Forward = "forward",
        Inverse = "inverse",
    }
}

#[derive(Debug, Clone, IntoPyObject)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors the Python operation-dict contract: independent PROJ capability flags"
)]
pub(crate) struct OperationInfo {
    pub name: Option<String>,
    pub definition: Option<String>,
    pub description: Option<String>,
    pub accuracy: Option<f64>,
    pub has_inverse: bool,
    pub has_ballpark_transformation: bool,
    pub requires_coordinate_epoch: bool,
    pub instantiable: bool,
    pub method: Option<MethodInfo>,
    pub parameters: Vec<OperationParameterInfo>,
    pub grids: Vec<GridInfo>,
    pub steps: Vec<CrsCoordinateOperationInfo>,
    pub area_of_use: Option<AreaOfUse>,
    pub source: String,
    pub target: String,
    pub source_epoch: Option<f64>,
    pub target_epoch: Option<f64>,
}

#[derive(Debug, Clone, Copy, IntoPyObject)]
pub(crate) struct ProjectionFactors {
    pub meridional_scale: f64,
    pub parallel_scale: f64,
    pub areal_scale: f64,
    pub angular_distortion: f64,
    pub meridian_parallel_angle: f64,
    pub meridian_convergence: f64,
    pub tissot_semimajor: f64,
    pub tissot_semiminor: f64,
    pub dx_dlam: f64,
    pub dx_dphi: f64,
    pub dy_dlam: f64,
    pub dy_dphi: f64,
}

#[derive(Debug, Clone)]
pub(crate) struct ProjectionFactorColumns {
    pub meridional_scale: Vec<f64>,
    pub parallel_scale: Vec<f64>,
    pub areal_scale: Vec<f64>,
    pub angular_distortion: Vec<f64>,
    pub meridian_parallel_angle: Vec<f64>,
    pub meridian_convergence: Vec<f64>,
    pub tissot_semimajor: Vec<f64>,
    pub tissot_semiminor: Vec<f64>,
    pub dx_dlam: Vec<f64>,
    pub dx_dphi: Vec<f64>,
    pub dy_dlam: Vec<f64>,
    pub dy_dphi: Vec<f64>,
}

#[derive(Debug, Clone)]
pub(crate) struct GeodesicDirectInfo {
    pub longitude: f64,
    pub latitude: f64,
    pub final_azimuth: f64,
}

#[derive(Debug, Clone)]
pub(crate) enum CfValue {
    String(String),
    Float(f64),
    FloatList(Vec<f64>),
}

#[derive(Debug, Clone, IntoPyObject)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors the Python operation-dict contract: independent PROJ capability flags"
)]
pub(crate) struct CrsCoordinateOperationInfo {
    pub name: Option<String>,
    pub definition: Option<String>,
    pub description: Option<String>,
    pub accuracy: Option<f64>,
    pub has_inverse: bool,
    pub has_ballpark_transformation: bool,
    pub requires_coordinate_epoch: bool,
    pub instantiable: bool,
    pub method: Option<MethodInfo>,
    pub parameters: Vec<OperationParameterInfo>,
    pub grids: Vec<GridInfo>,
    pub steps: Vec<Self>,
    pub area_of_use: Option<AreaOfUse>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct OperationParameterInfo {
    pub name: Option<String>,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub value: f64,
    pub value_string: Option<String>,
    pub unit_conversion_factor: f64,
    pub unit_name: Option<String>,
    pub unit_authority: Option<String>,
    pub unit_code: Option<String>,
    pub unit_category: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct MethodInfo {
    pub name: Option<String>,
    pub authority: Option<String>,
    pub code: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct GridInfo {
    pub short_name: Option<String>,
    pub full_name: Option<String>,
    pub package_name: Option<String>,
    pub available: bool,
}

/// Database metadata and local native-header availability of a transformation grid.
#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct GridDatabaseInfo {
    pub name: String,
    pub full_name: Option<String>,
    pub package_name: Option<String>,
    pub url: Option<String>,
    pub direct_download: bool,
    /// Native grid metadata opens in the configured resource context.
    /// This does not imply coverage or usable interpolation at every coordinate.
    pub available: bool,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct UnitInfo {
    pub authority: Option<String>,
    pub code: Option<String>,
    pub name: Option<String>,
    pub category: Option<String>,
    pub conversion_factor: f64,
    pub proj_short_name: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject, IntoPyObjectRef)]
pub(crate) struct ProjOperationCatalogInfo {
    pub id: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject, IntoPyObjectRef)]
pub(crate) struct EllipsoidCatalogInfo {
    pub id: String,
    pub semi_major: Option<String>,
    pub definition: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject, IntoPyObjectRef)]
pub(crate) struct PrimeMeridianCatalogInfo {
    pub id: String,
    pub definition: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct CrsCatalogInfo {
    pub crs: String,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub name: Option<String>,
    pub kind: &'static str,
    pub deprecated: bool,
    pub area_of_use: Option<AreaOfUse>,
    pub projection_method_name: Option<String>,
    pub celestial_body: Option<String>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct CelestialBodyInfo {
    pub authority: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CrsCatalogOptions {
    pub kind: Option<CrsObjectKind>,
    pub area: Option<AreaOfInterest>,
    pub contains_area: bool,
    pub allow_deprecated: bool,
    pub celestial_body: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UtmCatalogOptions {
    pub datum_name: Option<String>,
    pub area: Option<AreaOfInterest>,
    pub contains_area: bool,
    pub allow_deprecated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrsNameMatchOptions {
    pub authority: Option<String>,
    pub kind: Option<CrsObjectKind>,
    pub approximate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrsWktOptions {
    pub pretty: bool,
    pub indentation_width: u8,
    pub output_axis: Option<WktAxisRule>,
    pub strict: bool,
}

impl Default for CrsWktOptions {
    fn default() -> Self {
        Self {
            pretty: false,
            indentation_width: 4,
            output_axis: None,
            strict: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrsProjOptions {
    pub pretty: bool,
    pub indentation_width: u8,
    pub max_line_length: usize,
    pub approximate_tmerc: bool,
}

impl Default for CrsProjOptions {
    fn default() -> Self {
        Self {
            pretty: false,
            indentation_width: 2,
            max_line_length: 80,
            approximate_tmerc: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrsProjJsonOptions {
    pub pretty: bool,
    pub indentation_width: u8,
}

impl Default for CrsProjJsonOptions {
    fn default() -> Self {
        Self {
            pretty: false,
            indentation_width: 2,
        }
    }
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct EngineInfo {
    pub backend: &'static str,
    pub bundled_proj: bool,
    pub version: Option<String>,
    pub release: Option<String>,
    pub major: i32,
    pub minor: i32,
    pub patch: i32,
    pub search_path: Option<String>,
    pub paths: Vec<String>,
    pub database_path: Option<String>,
    #[pyo3(into_py_with = metadata_dict)]
    pub database_metadata: Vec<(String, String)>,
    pub user_writable_directory: Option<String>,
}

/// Render `(key, value)` metadata pairs as a Python dict (PROJ database
/// metadata is a keyed record, not a sequence).
#[expect(
    clippy::needless_pass_by_value,
    reason = "PyO3 IntoPyObject conversion callbacks receive Cow values by value"
)]
fn metadata_dict<'py>(
    items: Cow<'_, [(String, String)]>,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let dict = pyo3::types::PyDict::new(py);
    for (key, value) in items.as_ref() {
        dict.set_item(key, value)?;
    }
    Ok(dict.into_any())
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct CacheBucketInfo {
    pub name: &'static str,
    pub entries: usize,
    pub capacity: usize,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct CacheInfo {
    pub generation: u64,
    pub total_entries: usize,
    pub total_capacity: usize,
    pub buckets: Vec<CacheBucketInfo>,
    /// Engine selected by the most recent transform on this thread.
    pub last_transform_engine: Option<&'static str>,
    /// Actual in-core batches and PROJ calls since the current cache generation.
    pub transform_invocations: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, IntoPyObject)]
pub(crate) struct RuntimeConfig {
    pub search_paths: Option<Vec<String>>,
    pub user_writable_directory: Option<String>,
}

/// Immutable configuration and generation used by one CRS operation.
///
/// The runtime publishes this value by replacing an `Arc`, so a context and
/// every cache or metadata observation for one operation can retain the same
/// configuration even if another thread reconfigures PROJ meanwhile.
#[derive(Debug, Clone)]
pub(crate) struct RuntimeState {
    pub generation: u64,
    pub config: std::sync::Arc<RuntimeConfig>,
}

#[derive(Debug, Clone, IntoPyObject)]
pub(crate) struct IdentifyCandidate {
    pub crs: String,
    pub name: Option<String>,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub confidence: Confidence,
}

#[derive(Debug, Clone)]
pub(crate) struct AuthorityObjectInfo {
    pub crs: String,
    /// Full child definition when this object was inspected as part of a CRS
    /// definition. The authority label remains metadata in `crs`.
    pub(crate) definition: Option<smol_str::SmolStr>,
    pub authority: Option<String>,
    pub code: Option<String>,
    pub name: Option<String>,
    pub kind: &'static str,
    pub deprecated: bool,
    pub area_of_use: Option<AreaOfUse>,
}

impl<'py> IntoPyObject<'py> for AuthorityObjectInfo {
    type Target = PyDict;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let Self {
            crs,
            definition,
            authority,
            code,
            name,
            kind,
            deprecated,
            area_of_use,
        } = self;
        let dict = PyDict::new(py);
        dict.set_item("crs", crs)?;
        if let Some(definition) = definition {
            dict.set_item("definition", definition.to_string())?;
        }
        dict.set_item("authority", authority)?;
        dict.set_item("code", code)?;
        dict.set_item("name", name)?;
        dict.set_item("kind", kind)?;
        dict.set_item("deprecated", deprecated)?;
        dict.set_item("area_of_use", area_of_use)?;
        Ok(dict)
    }
}

/// Z/T lane state: absent, Z-only, T-only, or Z+T.
#[derive(Clone, Copy)]
#[expect(
    clippy::enum_variant_names,
    reason = "Zt::Zt mirrors the compact Z/T lane vocabulary"
)]
pub(crate) enum Zt<T> {
    None,
    Z(T),
    T(T),
    Zt { z: T, t: T },
}

pub(crate) type ZtLanes<'a> = Zt<&'a mut [f64]>;
pub(crate) type ZtLaneRefs<'a> = Zt<&'a [f64]>;
pub(crate) type ZtValues = Zt<f64>;

#[cfg(test)]
mod tests {
    use super::TransformExecution;

    #[test]
    fn invocation_diagnostics_are_independent_and_keep_point_motion() {
        let prepared = TransformExecution::with_point_motion(2012.5, 2026.0);
        prepared.record_diagnostic("prepared".into());
        let first = prepared.for_invocation();
        let second = prepared.for_invocation();
        first.record_diagnostic("first query".into());
        second.record_diagnostic("second query".into());

        assert_eq!(prepared.take_diagnostic().as_deref(), Some("prepared"));
        assert_eq!(first.take_diagnostic().as_deref(), Some("first query"));
        assert_eq!(second.take_diagnostic().as_deref(), Some("second query"));
        for execution in [&prepared, &first, &second] {
            assert_eq!(execution.point_motion(), Some((2012.5, 2026.0)));
        }
    }
}
