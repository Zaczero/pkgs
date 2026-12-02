//! Trace original-source locations and resolve attributes per output scope.
//!
//! Retained source parameters preserve endpoint identity; generated projections
//! keep edge identity and producer-supplied parameter accuracy through request
//! interning. Each output row resolves its original contributors once.

#[cfg(test)]
use std::cell::Cell;

use super::{
    EvaluatedSourceMeasure, NodeOrdinates, OriginalValueId, OriginalValueSite, RootMetricState,
    SourceArcCurve, SourceArcMetricAccess, SourceArcRequest, SourceFraction,
    affine_source_measure_estimate, source_arc_measure_estimate, source_arc_ordinates,
};
use crate::collections::IndexMap;
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, RetainedChartDisplacement};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::{ChartMetric, CoordinateAxes, GeometryErrorKind, Point};
use crate::work::Work;

mod record_evaluation;

#[cfg(test)]
thread_local! {
    static ROOT_RANGE_ENDPOINT_REQUESTS: Cell<usize> = const { Cell::new(0) };
    static ROOT_RANGE_INTERIOR_MAPPINGS: Cell<usize> = const { Cell::new(0) };
    static ROOT_REQUEST_TABLE_BUILDS: Cell<usize> = const { Cell::new(0) };
    static ROOT_REQUEST_ROW_SORTS: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_root_range_mapping_counts() {
    ROOT_RANGE_ENDPOINT_REQUESTS.with(|count| count.set(0));
    ROOT_RANGE_INTERIOR_MAPPINGS.with(|count| count.set(0));
    ROOT_REQUEST_TABLE_BUILDS.with(|count| count.set(0));
    ROOT_REQUEST_ROW_SORTS.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn root_range_mapping_counts() -> (usize, usize) {
    (
        ROOT_RANGE_ENDPOINT_REQUESTS.with(Cell::get),
        ROOT_RANGE_INTERIOR_MAPPINGS.with(Cell::get),
    )
}

#[cfg(test)]
pub(crate) fn root_request_table_builds() -> usize {
    ROOT_REQUEST_TABLE_BUILDS.with(Cell::get)
}

#[cfg(test)]
pub(crate) fn root_request_row_sorts() -> usize {
    ROOT_REQUEST_ROW_SORTS.with(Cell::get)
}

fn reserve_with_work<T>(
    values: &mut Vec<T>,
    additional: usize,
    work: &mut impl Work,
) -> Result<()> {
    if additional == 0 {
        return Ok(());
    }
    prepay_slots(additional, work)?;
    values.reserve(additional);
    Ok(())
}

fn prepay_slots(additional: usize, work: &mut impl Work) -> Result<()> {
    if additional > 0 {
        work.charge_into_error(
            u64::try_from(additional).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct RootId(u32);

impl RootId {
    pub(crate) const fn from_index(index: u32) -> Self {
        Self(index)
    }

    pub(crate) const fn index(self) -> usize {
        self.0 as usize
    }
}

impl TryFrom<usize> for RootId {
    type Error = ResourceError;

    fn try_from(index: usize) -> Result<Self, Self::Error> {
        u32::try_from(index)
            .map(Self::from_index)
            .map_err(|_| ResourceError::SizeOverflow)
    }
}

/// Original source data with the interpretation of its request parameter.
///
/// Point roots need no curve context. Chart roots use an affine longitude/
/// latitude parameter; spherical roots use an angular parameter on the original
/// normal arc. Neither parameter family can stand in for the other.
#[derive(Clone, Copy)]
pub(crate) enum RootSourceData<'a> {
    Point(Point),
    /// Literal coordinate fraction, including geographic-CRS planar sources.
    PlanarEdge([Point; 2]),
    ChartEdge {
        frame: &'a GeographicFrame,
        points: [Point; 2],
        longitude: Option<RetainedChartDisplacement>,
    },
    SphericalEdge {
        frame: &'a GeographicFrame,
        /// Gathered original endpoint records, not constructed or published XY.
        points: [Point; 2],
    },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RequestProvenance {
    /// The producer retained this location as an original-source binding.
    Retained,
    /// The producer projected a constructed site onto this original edge.
    Projected(SourceParameterUncertainty),
}

/// Accuracy of the selected original-edge parameter for a generated sample.
///
/// `Bounded` is an absolute radius in normalized source-parameter units;
/// `Unqualified` preserves a central sample value without claiming a bound.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SourceParameterUncertainty {
    /// The producer establishes zero uncertainty under its source-location policy.
    Exact,
    /// The producer bounds the parameter's absolute error in `[0, 1]` units.
    Bounded(f64),
    /// The producer cannot qualify parameter uncertainty.
    Unqualified,
}

/// Admitted and internable form of a generated parameter's uncertainty.
impl SourceParameterUncertainty {
    // Zero radius is canonicalized to the exact source-parameter state.
    fn admitted(self) -> Result<Self> {
        match self {
            Self::Exact | Self::Unqualified => Ok(self),
            Self::Bounded(radius) if radius.is_finite() && radius >= 0.0 => {
                Ok(if radius == 0.0 { Self::Exact } else { self })
            },
            Self::Bounded(_) => Err(GeometryErrorKind::Invalid(
                "source parameter uncertainty must be finite and non-negative".into(),
            )
            .into()),
        }
    }

    const fn radius(self) -> Option<f64> {
        match self {
            Self::Exact => Some(0.0),
            Self::Bounded(radius) => Some(radius),
            Self::Unqualified => None,
        }
    }
}

impl PartialEq for SourceParameterUncertainty {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for SourceParameterUncertainty {}

impl PartialOrd for SourceParameterUncertainty {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SourceParameterUncertainty {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (*self, *other) {
            (Self::Exact, Self::Exact) | (Self::Unqualified, Self::Unqualified) => Ordering::Equal,
            (Self::Exact, _) | (_, Self::Unqualified) => Ordering::Less,
            (Self::Unqualified, _) | (_, Self::Exact) => Ordering::Greater,
            (Self::Bounded(left), Self::Bounded(right)) => left.total_cmp(&right),
        }
    }
}

/// Borrow original records and their curve interpretation by root identity.
pub(crate) trait RootCatalog {
    /// Return original coordinates with their source curve interpretation for a
    /// stable edge or point root. `None` means the root is not owned here.
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>>;

    /// Stable original-record key used after source requests are coalesced.
    ///
    /// Catalogs with shared path ownership override the root-index default.
    fn source_record(&self, root: RootId) -> usize {
        root.index()
    }

    /// Stable original edge identity for a generated interior sample.
    fn source_edge(&self, root: RootId) -> usize {
        root.index()
    }

    /// Original endpoint ordinal for a source edge or point root.
    ///
    /// Explicit points use vertex 0; graph point aliases retain their path vertex.
    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        match self.source_root(root) {
            Some(RootSourceData::Point(_)) => 0,
            Some(_) => usize::from(end),
            None => root.index(),
        }
    }

    /// Optional logical occurrence weight for a source record.
    fn source_weight(&self, _record: usize) -> Option<&crate::geometry::ExactDyadic> {
        None
    }

    /// Stable source-record identity for one requested root location.
    ///
    /// Only retained endpoint requests bind original vertex records. Projected
    /// samples remain edge identities even when their center parameter is 0/1.
    fn source_value_id(
        &self,
        root: RootId,
        parameter: &ExactRational,
        point_root: bool,
        provenance: RequestProvenance,
    ) -> OriginalValueId {
        let site = if matches!(provenance, RequestProvenance::Projected(_)) {
            OriginalValueSite::Interior {
                source: self.source_edge(root),
            }
        } else if point_root || parameter.is_zero() {
            OriginalValueSite::Vertex(self.source_vertex(root, false))
        } else if parameter.is_one() {
            OriginalValueSite::Vertex(self.source_vertex(root, true))
        } else {
            OriginalValueSite::Interior {
                source: self.source_edge(root),
            }
        };
        OriginalValueId {
            record: self.source_record(root),
            site,
        }
    }
}

pub(crate) enum SourceRootLongitude<'a> {
    Retained(RetainedChartDisplacement),
    Derived(&'a mut Option<RetainedChartDisplacement>),
}

impl From<RetainedChartDisplacement> for SourceRootLongitude<'_> {
    fn from(longitude: RetainedChartDisplacement) -> Self {
        Self::Retained(longitude)
    }
}

impl SourceRootLongitude<'_> {
    fn resolve(
        self,
        frame: GeographicFrame,
        source: &[Point; 2],
    ) -> Result<RetainedChartDisplacement> {
        match self {
            Self::Retained(longitude) => Ok(longitude),
            Self::Derived(cached) => {
                if let Some(longitude) = *cached {
                    return Ok(longitude);
                }
                let longitude = frame
                    .longitude()
                    .chart_connection(source[0].x, source[1].x)
                    .map(crate::geographic::ChartConnection::retained)
                    .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
                *cached = Some(longitude);
                Ok(longitude)
            },
        }
    }
}

pub(crate) fn resolve_source_root<'longitude, M: ChartMetric, L>(
    frame: GeographicFrame,
    source: &[Point; 2],
    longitude: L,
    parameter: &ExactRational,
    axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    state: &mut RootMetricState,
    fraction: &mut Option<SourceFraction>,
    work: &mut impl Work,
) -> Result<NodeOrdinates>
where
    L: Into<SourceRootLongitude<'longitude>>,
{
    #[cfg(test)]
    super::record_source_root_resolution();

    let longitude = longitude.into();
    let request = SourceArcRequest::new(frame, source, axes, parameter, || {
        longitude.resolve(frame, source)
    })?;
    source_arc_ordinates(
        &request,
        || {
            metric_access.map_or_else(
                || Err(crate::crs::CrsError::invalid(
                    "geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied",
                )),
                |access| access(),
            )
        },
        state,
        fraction,
        work,
    )
}

#[derive(Clone, Copy, Default)]
struct RootEvaluationState {
    metric: RootMetricState,
    longitude: Option<RetainedChartDisplacement>,
}

fn source_measure_at_request<M: ChartMetric, W: Work>(
    source: RootSourceData<'_>,
    axes: CoordinateAxes,
    parameter: &ExactRational,
    provenance: RequestProvenance,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    state: &mut RootEvaluationState,
    fraction: &mut Option<SourceFraction>,
    work: &mut W,
) -> Result<Option<EvaluatedSourceMeasure>> {
    if !axes.has_m() {
        return Ok(None);
    }
    let uncertainty = match provenance {
        RequestProvenance::Retained => SourceParameterUncertainty::Exact,
        RequestProvenance::Projected(accuracy) => accuracy,
    };
    // A constant source field is independent of the projected parameter, even
    // when the parameter itself has no qualified error bound.
    if matches!(uncertainty, SourceParameterUncertainty::Unqualified) {
        let constant_measure = match source {
            RootSourceData::Point(_) => None,
            RootSourceData::PlanarEdge(points)
            | RootSourceData::ChartEdge { points, .. }
            | RootSourceData::SphericalEdge { points, .. } => {
                points[0].m().zip(points[1].m()).and_then(|(first, last)| {
                    (first.is_finite()
                        && last.is_finite()
                        && (first.to_bits() == last.to_bits()
                            || (first.abs().to_bits() == 0 && last.abs().to_bits() == 0)))
                        .then_some(first)
                })
            },
        };
        if let Some(value) = constant_measure {
            return Ok(Some(EvaluatedSourceMeasure::exact(value)));
        }
    }
    let unqualified = matches!(uncertainty, SourceParameterUncertainty::Unqualified);
    let projected_endpoint_is_resolved =
        !matches!(uncertainty, SourceParameterUncertainty::Bounded(_));
    // Keep the selected center value for an unqualified projection, but never
    // let the estimator's zero-radius evaluation imply multi-source agreement.
    let parameter_radius = uncertainty.radius().unwrap_or(0.0);
    let projected_endpoint = |point: Point| {
        point.m().map(|value| match uncertainty {
            SourceParameterUncertainty::Exact => EvaluatedSourceMeasure::exact(value),
            SourceParameterUncertainty::Bounded(_) => {
                unreachable!("bounded endpoint uses its curve")
            },
            SourceParameterUncertainty::Unqualified => EvaluatedSourceMeasure::unqualified(value),
        })
    };
    let result = match source {
        RootSourceData::Point(point) => point.m().map(EvaluatedSourceMeasure::exact),
        RootSourceData::PlanarEdge(points) => {
            if provenance == RequestProvenance::Retained && parameter.is_zero() {
                points[0].m().map(EvaluatedSourceMeasure::exact)
            } else if provenance == RequestProvenance::Retained && parameter.is_one() {
                points[1].m().map(EvaluatedSourceMeasure::exact)
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_zero()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[0])
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_one()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[1])
            } else {
                affine_source_measure_estimate(&points, parameter, parameter_radius, work)?
            }
        },
        RootSourceData::ChartEdge {
            frame,
            points,
            longitude,
        } => {
            if provenance == RequestProvenance::Retained && parameter.is_zero() {
                points[0].m().map(EvaluatedSourceMeasure::exact)
            } else if provenance == RequestProvenance::Retained && parameter.is_one() {
                points[1].m().map(EvaluatedSourceMeasure::exact)
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_zero()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[0])
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_one()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[1])
            } else {
                let longitude = if let Some(longitude) = longitude {
                    longitude
                } else {
                    SourceRootLongitude::Derived(&mut state.longitude).resolve(*frame, &points)?
                };
                let request = if provenance == RequestProvenance::Retained {
                    SourceArcRequest::new(*frame, &points, axes, parameter, || Ok(longitude))?
                } else {
                    SourceArcRequest::evaluated(&points, axes, parameter, || {
                        Ok(SourceArcCurve::Chart {
                            frame: *frame,
                            longitude,
                        })
                    })?
                };
                source_arc_measure_estimate(
                    &request,
                    || {
                        metric_access.map_or_else(
                            || {
                                Err(crate::crs::CrsError::invalid(
                                    "geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied",
                                ))
                            },
                            |access| access(),
                        )
                    },
                    &mut state.metric,
                    fraction,
                    parameter_radius,
                    work,
                )?
            }
        },
        RootSourceData::SphericalEdge { frame, points } => {
            if provenance == RequestProvenance::Retained && parameter.is_zero() {
                points[0].m().map(EvaluatedSourceMeasure::exact)
            } else if provenance == RequestProvenance::Retained && parameter.is_one() {
                points[1].m().map(EvaluatedSourceMeasure::exact)
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_zero()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[0])
            } else if matches!(provenance, RequestProvenance::Projected(_))
                && parameter.is_one()
                && projected_endpoint_is_resolved
            {
                projected_endpoint(points[1])
            } else {
                let request = if provenance == RequestProvenance::Retained {
                    SourceArcRequest::spherical(*frame, &points, axes, parameter)?
                } else {
                    SourceArcRequest::evaluated(&points, axes, parameter, || {
                        Ok(SourceArcCurve::Spherical { frame: *frame })
                    })?
                };
                source_arc_measure_estimate(
                    &request,
                    || {
                        metric_access.map_or_else(
                            || {
                                Err(crate::crs::CrsError::invalid(
                                    "geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied",
                                ))
                            },
                            |access| access(),
                        )
                    },
                    &mut state.metric,
                    fraction,
                    parameter_radius,
                    work,
                )?
            }
        },
    };
    Ok(result.map(|measure| {
        if unqualified {
            EvaluatedSourceMeasure::unqualified(measure.value)
        } else {
            measure
        }
    }))
}

#[derive(Default)]
pub(crate) struct RootEvaluationStates {
    states: IndexMap<RootId, RootEvaluationState>,
    chart_stations:
        Option<IndexMap<RootId, crate::collections::HashMap<ExactRational, SourceFraction>>>,
}

impl RootEvaluationStates {
    /// Reuse successful Chart fractions across cut batches sharing one original
    /// catalogue and metric. Recipient admission and field resolution stay local.
    pub(crate) fn for_chart_subdivision() -> Self {
        Self {
            chart_stations: Some(IndexMap::default()),
            ..Self::default()
        }
    }
}

pub(crate) struct RootEvaluationContext<'authority, 'access, 'metric, 'states, C, M>
where
    C: RootCatalog,
    M: ChartMetric,
{
    authority: &'authority C,
    metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
    states: &'states mut RootEvaluationStates,
}

impl<'authority, 'access, 'metric, 'states, C: RootCatalog, M: ChartMetric>
    RootEvaluationContext<'authority, 'access, 'metric, 'states, C, M>
{
    pub(crate) fn new(
        authority: &'authority C,
        metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
        states: &'states mut RootEvaluationStates,
    ) -> Self {
        Self {
            authority,
            metric_access,
            states,
        }
    }

    /// Resolve each output site independently without coordinate-operation Z transport.
    ///
    /// Root-keyed metric scratch survives rows; contributor values and known
    /// endpoint bindings are reused but cleared between recipient scopes.
    /// Conversion uses `resolve_rows_with_z` to map each source field before
    /// the shared occurrence-weighted resolution.
    pub(crate) fn resolve_rows(
        &mut self,
        rows: &[RequestRowInput],
        work: &mut impl Work,
    ) -> Result<Vec<NodeOrdinates>> {
        self.resolve_rows_with_z(rows, work, |_, _, _, _, _, z| Ok(z))
    }
}

/// Affine source-parameter transport over a producer interval.
///
/// Endpoint provenance belongs to the endpoint image, not its parameter value:
/// a projected endpoint at zero is still generated. Interior requests combine
/// endpoint accuracy conservatively, and never acquire retained identity from
/// a generated endpoint. Zero source width is valid over nonzero producer width.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct RootRange {
    root: RootId,
    source_start: ExactRational,
    source_end: ExactRational,
    producer_start: ExactRational,
    producer_end: ExactRational,
    provenance_start: RequestProvenance,
    provenance_end: RequestProvenance,
}

impl RootRange {
    pub(crate) fn try_clone_with_work(&self, work: &mut impl Work) -> Result<Self> {
        Ok(Self {
            root: self.root,
            source_start: self.source_start.try_clone_with_work(work)?,
            source_end: self.source_end.try_clone_with_work(work)?,
            producer_start: self.producer_start.try_clone_with_work(work)?,
            producer_end: self.producer_end.try_clone_with_work(work)?,
            provenance_start: self.provenance_start,
            provenance_end: self.provenance_end,
        })
    }

    #[cfg(test)]
    pub(crate) const fn whole(root: RootId) -> Self {
        Self {
            root,
            source_start: ExactRational::zero(),
            source_end: ExactRational::one(),
            producer_start: ExactRational::zero(),
            producer_end: ExactRational::one(),
            provenance_start: RequestProvenance::Retained,
            provenance_end: RequestProvenance::Retained,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_mapped(
        root: RootId,
        source_start: ExactRational,
        source_end: ExactRational,
        producer_start: ExactRational,
        producer_end: ExactRational,
    ) -> Result<Self> {
        let mut work = crate::work::Unmetered;
        Self::from_mapped_with_work(
            root,
            source_start,
            source_end,
            producer_start,
            producer_end,
            &mut work,
        )
    }

    pub(crate) fn from_mapped_with_work(
        root: RootId,
        source_start: ExactRational,
        source_end: ExactRational,
        producer_start: ExactRational,
        producer_end: ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::RootRange);
        for parameter in [&source_start, &source_end, &producer_start, &producer_end] {
            check_unit_parameter_with_work(parameter, work)?;
        }
        if producer_start
            .try_cmp_with_work(&producer_end, work)?
            .is_eq()
            && !source_start.try_cmp_with_work(&source_end, work)?.is_eq()
        {
            return Err(GeometryErrorKind::Invalid(
                "point producer support has distinct source endpoints".into(),
            )
            .into());
        }
        Ok(Self {
            root,
            source_start,
            source_end,
            producer_start,
            producer_end,
            provenance_start: RequestProvenance::Retained,
            provenance_end: RequestProvenance::Retained,
        })
    }

    /// Map two requests on the same original source, retaining each endpoint's
    /// identity and accuracy. A point producer requires identical requests.
    pub(crate) fn from_requests_with_work(
        start: &RootRequest,
        end: &RootRequest,
        producer_start: ExactRational,
        producer_end: ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        if start.root != end.root
            || (producer_start.try_eq_with_work(&producer_end, work)?
                && !start.compare_with_work(end, work)?.is_eq())
        {
            return Err(GeometryErrorKind::Invalid(
                "source range endpoints must share a root and agree on point support".into(),
            )
            .into());
        }
        let mut range = Self::from_mapped_with_work(
            start.root,
            start.parameter.try_clone_with_work(work)?,
            end.parameter.try_clone_with_work(work)?,
            producer_start,
            producer_end,
            work,
        )?;
        range.provenance_start = start.provenance;
        range.provenance_end = end.provenance;
        Ok(range)
    }

    pub(crate) fn try_eq_with_work(&self, other: &Self, work: &mut impl Work) -> Result<bool> {
        if self.root != other.root
            || self.provenance_start != other.provenance_start
            || self.provenance_end != other.provenance_end
        {
            return Ok(false);
        }
        Ok(self
            .source_start
            .try_eq_with_work(&other.source_start, work)?
            && self.source_end.try_eq_with_work(&other.source_end, work)?
            && self
                .producer_start
                .try_eq_with_work(&other.producer_start, work)?
            && self
                .producer_end
                .try_eq_with_work(&other.producer_end, work)?)
    }

    #[cfg(test)]
    pub(crate) fn point(
        root: RootId,
        source_parameter: ExactRational,
        producer_parameter: ExactRational,
    ) -> Result<Self> {
        let mut work = crate::work::Unmetered;
        Self::point_with_work(root, source_parameter, producer_parameter, &mut work)
    }

    pub(crate) fn point_with_work(
        root: RootId,
        source_parameter: ExactRational,
        producer_parameter: ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::RootRange);
        check_unit_parameter_with_work(&source_parameter, work)?;
        check_unit_parameter_with_work(&producer_parameter, work)?;
        Ok(Self {
            root,
            source_start: source_parameter.try_clone_with_work(work)?,
            source_end: source_parameter,
            producer_start: producer_parameter.try_clone_with_work(work)?,
            producer_end: producer_parameter,
            provenance_start: RequestProvenance::Retained,
            provenance_end: RequestProvenance::Retained,
        })
    }

    #[cfg(test)]
    pub(crate) fn compose(
        &self,
        local_start: &ExactRational,
        local_end: &ExactRational,
    ) -> Result<Option<Self>> {
        let mut work = crate::work::Unmetered;
        self.compose_with_work(local_start, local_end, &mut work)
    }

    pub(crate) fn compose_with_work(
        &self,
        local_start: &ExactRational,
        local_end: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        check_unit_parameter_with_work(local_start, work)?;
        check_unit_parameter_with_work(local_end, work)?;
        let child_order = local_start.try_cmp_with_work(local_end, work)?;
        if child_order.is_eq() {
            return Ok(None);
        }
        if self
            .producer_start
            .try_cmp_with_work(&self.producer_end, work)?
            .is_eq()
        {
            let (child_low, child_high) = if child_order.is_lt() {
                (local_start, local_end)
            } else {
                (local_end, local_start)
            };
            if self
                .producer_start
                .try_cmp_with_work(child_low, work)?
                .is_lt()
                || self
                    .producer_start
                    .try_cmp_with_work(child_high, work)?
                    .is_gt()
            {
                return Ok(None);
            }
            let child_width = local_end.try_subtract_with_work(local_start, work)?;
            let local_parameter = self
                .producer_start
                .try_subtract_with_work(local_start, work)?
                .try_quotient_with_work(&child_width, work)?;
            let request = self
                .request_at_with_work(&self.producer_start, work)?
                .expect("point support contains its producer parameter");
            return Ok(Some(request.point_range_with_work(local_parameter, work)?));
        }
        let producer_order = self
            .producer_start
            .try_cmp_with_work(&self.producer_end, work)?;
        let owner_low = if producer_order.is_lt() {
            &self.producer_start
        } else {
            &self.producer_end
        };
        let owner_high = if producer_order.is_lt() {
            &self.producer_end
        } else {
            &self.producer_start
        };
        let (child_low, child_high) = if child_order.is_lt() {
            (local_start, local_end)
        } else {
            (local_end, local_start)
        };
        let overlap_start = if owner_low.try_cmp_with_work(child_low, work)?.is_gt() {
            owner_low.try_clone_with_work(work)?
        } else {
            child_low.try_clone_with_work(work)?
        };
        let overlap_end = if owner_high.try_cmp_with_work(child_high, work)?.is_lt() {
            owner_high.try_clone_with_work(work)?
        } else {
            child_high.try_clone_with_work(work)?
        };
        let overlap_order = overlap_start.try_cmp_with_work(&overlap_end, work)?;
        if overlap_order.is_gt() {
            return Ok(None);
        }
        let (directed_start, directed_end) = if child_order.is_lt() {
            (&overlap_start, &overlap_end)
        } else {
            (&overlap_end, &overlap_start)
        };
        let source_start = self
            .request_at_with_work(directed_start, work)?
            .expect("overlap start belongs to source range");
        let child_width = local_end.try_subtract_with_work(local_start, work)?;
        let producer_start = directed_start
            .try_subtract_with_work(local_start, work)?
            .try_quotient_with_work(&child_width, work)?;
        if overlap_order.is_eq() {
            return Ok(Some(
                source_start.point_range_with_work(producer_start, work)?,
            ));
        }
        let source_end = self
            .request_at_with_work(directed_end, work)?
            .expect("overlap end belongs to source range");
        let producer_end = directed_end
            .try_subtract_with_work(local_start, work)?
            .try_quotient_with_work(&child_width, work)?;
        Ok(Some(Self::from_requests_with_work(
            &source_start,
            &source_end,
            producer_start,
            producer_end,
            work,
        )?))
    }

    fn producer_to_source_with_work(
        &self,
        producer_parameter: &ExactRational,
        producer_width: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let local = producer_parameter
            .try_subtract_with_work(&self.producer_start, work)?
            .try_quotient_with_work(producer_width, work)?;
        self.source_start.try_add_with_work(
            &self
                .source_end
                .try_subtract_with_work(&self.source_start, work)?
                .try_product_with_work(&local, work)?,
            work,
        )
    }

    pub(crate) fn parameter_at_with_work(
        &self,
        producer_parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Option<ExactRational>> {
        check_unit_parameter_with_work(producer_parameter, work)?;
        if producer_parameter.is_zero() {
            if self.producer_start.is_zero() {
                #[cfg(test)]
                ROOT_RANGE_ENDPOINT_REQUESTS.with(|count| {
                    count.set(count.get().saturating_add(1));
                });
                return Ok(Some(self.source_start.try_clone_with_work(work)?));
            }
            if self.producer_end.is_zero() {
                #[cfg(test)]
                ROOT_RANGE_ENDPOINT_REQUESTS.with(|count| {
                    count.set(count.get().saturating_add(1));
                });
                return Ok(Some(self.source_end.try_clone_with_work(work)?));
            }
            return Ok(None);
        }
        if producer_parameter.is_one() {
            if self.producer_start.is_one() {
                #[cfg(test)]
                ROOT_RANGE_ENDPOINT_REQUESTS.with(|count| {
                    count.set(count.get().saturating_add(1));
                });
                return Ok(Some(self.source_start.try_clone_with_work(work)?));
            }
            if self.producer_end.is_one() {
                #[cfg(test)]
                ROOT_RANGE_ENDPOINT_REQUESTS.with(|count| {
                    count.set(count.get().saturating_add(1));
                });
                return Ok(Some(self.source_end.try_clone_with_work(work)?));
            }
            return Ok(None);
        }
        if self
            .producer_start
            .try_cmp_with_work(&self.producer_end, work)?
            .is_eq()
        {
            if self
                .producer_start
                .try_cmp_with_work(producer_parameter, work)?
                .is_eq()
            {
                return Ok(Some(self.source_start.try_clone_with_work(work)?));
            }
            return Ok(None);
        }
        let producer_order = self
            .producer_start
            .try_cmp_with_work(&self.producer_end, work)?;
        let low = if producer_order.is_le() {
            &self.producer_start
        } else {
            &self.producer_end
        };
        let high = if producer_order.is_le() {
            &self.producer_end
        } else {
            &self.producer_start
        };
        if producer_parameter.try_cmp_with_work(low, work)?.is_lt()
            || producer_parameter.try_cmp_with_work(high, work)?.is_gt()
        {
            return Ok(None);
        }
        #[cfg(test)]
        ROOT_RANGE_INTERIOR_MAPPINGS.with(|count| {
            count.set(count.get().saturating_add(1));
        });
        let producer_width = self
            .producer_end
            .try_subtract_with_work(&self.producer_start, work)?;
        Ok(Some(self.producer_to_source_with_work(
            producer_parameter,
            &producer_width,
            work,
        )?))
    }

    #[cfg(test)]
    pub(crate) fn request_at(
        &self,
        producer_parameter: &ExactRational,
    ) -> Result<Option<RootRequest>> {
        let mut work = crate::work::Unmetered;
        self.request_at_with_work(producer_parameter, &mut work)
    }

    pub(crate) fn request_at_with_work(
        &self,
        producer_parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Option<RootRequest>> {
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::RootRequest);
        let Some(parameter) = self.parameter_at_with_work(producer_parameter, work)? else {
            return Ok(None);
        };
        let provenance = if producer_parameter.try_eq_with_work(&self.producer_start, work)? {
            self.provenance_start
        } else if producer_parameter.try_eq_with_work(&self.producer_end, work)? {
            self.provenance_end
        } else {
            // Affine interpolation is a convex combination on this admitted
            // interval. The larger endpoint radius bounds every interior
            // radius without rounding a new accuracy claim.
            match (self.provenance_start, self.provenance_end) {
                (RequestProvenance::Retained, RequestProvenance::Retained) => {
                    RequestProvenance::Retained
                },
                (start, end) => {
                    let accuracy = |provenance| match provenance {
                        RequestProvenance::Retained => SourceParameterUncertainty::Exact,
                        RequestProvenance::Projected(uncertainty) => uncertainty,
                    };
                    RequestProvenance::Projected(accuracy(start).max(accuracy(end)))
                },
            }
        };
        Ok(Some(RootRequest {
            root: self.root,
            parameter,
            provenance,
        }))
    }

    pub(crate) const fn root(&self) -> RootId {
        self.root
    }

    #[cfg(test)]
    pub(crate) const fn source_start(&self) -> &ExactRational {
        &self.source_start
    }

    #[cfg(test)]
    pub(crate) const fn source_end(&self) -> &ExactRational {
        &self.source_end
    }

    pub(crate) const fn producer_start(&self) -> &ExactRational {
        &self.producer_start
    }

    pub(crate) const fn producer_end(&self) -> &ExactRational {
        &self.producer_end
    }

    pub(crate) fn is_point_support_with_work(&self, work: &mut impl Work) -> Result<bool> {
        Ok(self
            .source_start
            .try_cmp_with_work(&self.source_end, work)?
            .is_eq()
            && self
                .producer_start
                .try_cmp_with_work(&self.producer_end, work)?
                .is_eq())
    }
}

/// Source location together with the provenance and accuracy needed for M resolution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RootRequest {
    /// Root in the original source catalog.
    root: RootId,
    /// Normalized center parameter on the original edge.
    parameter: ExactRational,
    /// Retained source identity or generated projection with its accuracy.
    provenance: RequestProvenance,
}

impl RootRequest {
    /// Request a retained location on the original source.
    ///
    /// Its parameter is exact. At zero or one, the producer asserts that the
    /// corresponding original endpoint image contributes to this output site.
    pub(crate) fn new_with_work(
        root: RootId,
        parameter: ExactRational,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::admit(root, parameter, RequestProvenance::Retained, work)
    }

    /// Request a generated contributor sample on an original edge.
    ///
    /// The explicit uncertainty is part of request identity: two bounds for
    /// the same root and parameter cannot share an accuracy claim through
    /// request-table interning. `Unqualified` retains the evaluated center
    /// value but cannot establish agreement among multiple M contributors.
    pub(crate) fn projected_with_work(
        root: RootId,
        parameter: ExactRational,
        uncertainty: SourceParameterUncertainty,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::admit(
            root,
            parameter,
            RequestProvenance::Projected(uncertainty.admitted()?),
            work,
        )
    }

    /// Mark this inherited source location as a newly generated projection.
    ///
    /// Use after transporting an exact local projection through a source
    /// range. The original-source parameter and its inherited uncertainty
    /// remain unchanged, but even a retained parameter at zero or one no
    /// longer asserts that an original endpoint image occupies the new site.
    /// This does not qualify an inexact local projection.
    pub(crate) const fn into_projected(mut self) -> Self {
        if matches!(self.provenance, RequestProvenance::Retained) {
            self.provenance = RequestProvenance::Projected(SourceParameterUncertainty::Exact);
        }
        self
    }

    fn admit(
        root: RootId,
        parameter: ExactRational,
        provenance: RequestProvenance,
        work: &mut impl Work,
    ) -> Result<Self> {
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::RootRequest);
        check_unit_parameter_with_work(&parameter, work)?;
        Ok(Self {
            root,
            parameter,
            provenance,
        })
    }

    pub(crate) fn try_clone_with_work(&self, work: &mut impl Work) -> Result<Self> {
        Ok(Self {
            root: self.root,
            parameter: self.parameter.try_clone_with_work(work)?,
            provenance: self.provenance,
        })
    }

    fn compare_with_work(&self, other: &Self, work: &mut impl Work) -> Result<std::cmp::Ordering> {
        let root = self.root.cmp(&other.root);
        if !root.is_eq() {
            return Ok(root);
        }
        work.charge_into_error(1)?;
        let parameter = self.parameter.try_cmp_with_work(&other.parameter, work)?;
        Ok(parameter.then_with(|| self.provenance.cmp(&other.provenance)))
    }

    pub(crate) const fn root(&self) -> RootId {
        self.root
    }

    pub(crate) const fn parameter(&self) -> &ExactRational {
        &self.parameter
    }

    /// Complete request identity keeps generated endpoint estimates distinct
    /// from actual original endpoint images, even at the same center parameter.
    pub(crate) const fn provenance(&self) -> RequestProvenance {
        self.provenance
    }

    /// Carry this complete request as point support at a producer location.
    pub(crate) fn point_range_with_work(
        &self,
        producer_parameter: ExactRational,
        work: &mut impl Work,
    ) -> Result<RootRange> {
        let mut range = RootRange::point_with_work(
            self.root,
            self.parameter.try_clone_with_work(work)?,
            producer_parameter,
            work,
        )?;
        range.provenance_start = self.provenance;
        range.provenance_end = self.provenance;
        Ok(range)
    }
}

pub(crate) struct RequestRowInput {
    /// Axes the output site attempts to retain.
    pub(crate) axes: CoordinateAxes,
    /// Original records and generated source contributors in this output scope.
    pub(crate) requests: Vec<RootRequest>,
}

impl RequestRowInput {
    /// Keep the first eligible original vertex at a selected source site.
    ///
    /// Root catalog order identifies original records and path vertex order;
    /// duplicate incidences and shared occurrences do not change that order.
    /// If no original vertex is bound, leave all generated edge contributors
    /// for ordinary per-axis resolution. This is for source-site selection,
    /// not overlay events or independently selected nearest witnesses.
    pub(crate) fn retain_first_original_vertex(
        &mut self,
        catalog: &impl RootCatalog,
    ) -> Result<()> {
        let mut first = None;
        for (index, request) in self.requests.iter().enumerate() {
            if request.provenance != RequestProvenance::Retained {
                continue;
            }
            let source = catalog.source_root(request.root).ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "source request references an unknown source root".into(),
                )
            })?;
            let point = matches!(source, RootSourceData::Point(_));
            if !point && !request.parameter.is_zero() && !request.parameter.is_one() {
                continue;
            }
            let id = catalog.source_value_id(
                request.root,
                &request.parameter,
                point,
                RequestProvenance::Retained,
            );
            if first.is_none_or(|(_, previous)| id < previous) {
                first = Some((index, id));
            }
        }
        if let Some((index, _)) = first {
            let request = self.requests.swap_remove(index);
            self.requests.clear();
            self.requests.push(request);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct RequestRowId(u32);

impl RequestRowId {
    pub(crate) fn from_index(index: usize) -> Result<Self> {
        u32::try_from(index)
            .map(Self)
            .map_err(|_| ResourceError::SizeOverflow.into())
    }

    pub(crate) const fn index(self) -> usize {
        self.0 as usize
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct UniqueRequestId(u32);

/// Interned root request and its cached metric interpolation fraction.
#[derive(Debug)]
pub(crate) struct UniqueRootRequest {
    /// Original source root.
    root: RootId,
    /// Normalized center parameter.
    parameter: ExactRational,
    /// Retained record binding versus a generated contributor.
    provenance: RequestProvenance,
    /// Reusable source-curve arclength fraction for this exact request.
    fraction: Option<SourceFraction>,
}

pub(crate) struct RootRequestTable {
    records: Vec<UniqueRootRequest>,
    row_offsets: Vec<u32>,
    row_requests: Vec<UniqueRequestId>,
    row_axes: Vec<CoordinateAxes>,
}

fn push_unique_root_request(
    records: &mut Vec<UniqueRootRequest>,
    request: &RootRequest,
    work: &mut impl Work,
) -> Result<UniqueRequestId> {
    let request_id =
        UniqueRequestId(u32::try_from(records.len()).map_err(|_| ResourceError::SizeOverflow)?);
    reserve_with_work(records, 1, work)?;
    records.push(UniqueRootRequest {
        root: request.root,
        parameter: request.parameter.try_clone_with_work(work)?,
        provenance: request.provenance,
        fraction: None,
    });
    Ok(request_id)
}

impl RootRequestTable {
    pub(crate) fn from_rows(rows: &[RequestRowInput], work: &mut impl Work) -> Result<Self> {
        #[cfg(test)]
        ROOT_REQUEST_TABLE_BUILDS.with(|count| count.set(count.get().saturating_add(1)));
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::RequestTable);
        #[cfg(test)]
        super::record_source_root_request_table();
        work.charge_into_error(
            u64::try_from(rows.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut request_count = 0_usize;
        for row in rows {
            work.charge_into_error(1)?;
            request_count = request_count
                .checked_add(row.requests.len())
                .ok_or(ResourceError::SizeOverflow)?;
        }
        let mut request_views = Vec::new();
        reserve_with_work(&mut request_views, rows.len(), work)?;
        request_views.extend(rows.iter().map(|row| row.requests.as_slice()));
        let row_offset_capacity = rows
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        let mut row_offsets = Vec::new();
        reserve_with_work(&mut row_offsets, row_offset_capacity, work)?;
        row_offsets.push(0);
        let mut ordered = Vec::new();
        reserve_with_work(&mut ordered, request_count, work)?;
        for (row_index, row) in request_views.iter().enumerate() {
            for index in 0..row.len() {
                work.charge_into_error(1)?;
                ordered.push(RequestIndex {
                    row: row_index,
                    index,
                });
            }
            let offset = u32::try_from(ordered.len()).map_err(|_| ResourceError::SizeOverflow)?;
            row_offsets.push(offset);
        }
        try_sort_by_with_work(&mut ordered, work, |left, right, work| {
            let left = request_at(&request_views, *left)?;
            let right = request_at(&request_views, *right)?;
            left.compare_with_work(right, work)
        })?;

        let mut records: Vec<UniqueRootRequest> = Vec::new();
        let mut row_requests = Vec::new();
        reserve_with_work(&mut row_requests, request_count, work)?;
        row_requests.resize(request_count, None);
        let mut previous: Option<UniqueRequestId> = None;
        for occurrence in ordered {
            work.charge_into_error(1)?;
            let request = request_at(&request_views, occurrence)?;
            let duplicate = if let Some(previous_id) = previous {
                let previous_record = records.get(previous_id.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid("unique source request index is unknown".into())
                })?;
                work.charge_into_error(1)?;
                previous_record.root == request.root
                    && previous_record.provenance == request.provenance
                    && previous_record
                        .parameter
                        .try_cmp_with_work(&request.parameter, work)?
                        .is_eq()
            } else {
                false
            };
            let request_id = if duplicate {
                previous.expect("a duplicate has a previous unique record")
            } else {
                let request_id = push_unique_root_request(&mut records, request, work)?;
                previous = Some(request_id);
                request_id
            };
            let row_offset = *row_offsets.get(occurrence.row).ok_or_else(|| {
                GeometryErrorKind::Invalid("source request row offset is unknown".into())
            })? as usize;
            let flattened_index = row_offset
                .checked_add(occurrence.index)
                .ok_or(ResourceError::SizeOverflow)?;
            *row_requests.get_mut(flattened_index).ok_or_else(|| {
                GeometryErrorKind::Invalid("source request occurrence index is unknown".into())
            })? = Some(request_id);
        }
        let mut indexed_requests = Vec::new();
        reserve_with_work(&mut indexed_requests, request_count, work)?;
        for request in row_requests {
            indexed_requests.push(request.ok_or_else(|| {
                GeometryErrorKind::Invalid("source request occurrence was not indexed".into())
            })?);
        }
        let mut row_axes = Vec::new();
        reserve_with_work(&mut row_axes, rows.len(), work)?;
        for row in rows {
            work.charge_into_error(1)?;
            row_axes.push(row.axes);
        }
        Ok(Self {
            records,
            row_offsets,
            row_requests: indexed_requests,
            row_axes,
        })
    }

    pub(crate) fn row(&self, row: RequestRowId) -> Result<&[UniqueRequestId]> {
        let start = *self
            .row_offsets
            .get(row.index())
            .ok_or_else(|| GeometryErrorKind::Invalid("source request row is unknown".into()))?;
        let end_index = row.index().wrapping_add(1);
        let end = *self.row_offsets.get(end_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("source request row end is unknown".into())
        })?;
        self.row_requests
            .get(start as usize..end as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("source request row is incomplete".into()).into()
            })
    }

    pub(crate) fn axes(&self, row: RequestRowId) -> Result<CoordinateAxes> {
        self.row_axes.get(row.index()).copied().ok_or_else(|| {
            GeometryErrorKind::Invalid("source request row has no axis mask".into()).into()
        })
    }

    pub(crate) fn request_id_at(&self, row: RequestRowId, index: usize) -> Result<UniqueRequestId> {
        self.row(row)?.get(index).copied().ok_or_else(|| {
            GeometryErrorKind::Invalid("source request row index is unknown".into()).into()
        })
    }

    pub(crate) fn record(&self, request: UniqueRequestId) -> Result<&UniqueRootRequest> {
        self.records.get(request.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("unique source request is unknown".into()).into()
        })
    }

    pub(crate) fn record_mut(
        &mut self,
        request: UniqueRequestId,
    ) -> Result<&mut UniqueRootRequest> {
        self.records.get_mut(request.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("unique source request is unknown".into()).into()
        })
    }

    #[cfg(test)]
    pub(crate) fn root_count(&self) -> Result<usize> {
        let mut count = 0_usize;
        let mut previous_root = None;
        for record in &self.records {
            if previous_root != Some(record.root) {
                count = count.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
                previous_root = Some(record.root);
            }
        }
        Ok(count)
    }
}

pub(crate) fn resolve_request_rows<M: ChartMetric, C: RootCatalog>(
    rows: &[RequestRowInput],
    roots: &C,
    metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    work: &mut impl Work,
) -> Result<Vec<NodeOrdinates>> {
    let mut states = RootEvaluationStates::default();
    RootEvaluationContext::new(roots, metric_access, &mut states).resolve_rows(rows, work)
}

pub(crate) struct TraceRows {
    offsets: Vec<u32>,
    sample_offsets: Vec<u32>,
    ranges: Vec<RootRange>,
}

impl TraceRows {
    pub(crate) fn row(&self, edge: usize) -> Result<&[RootRange]> {
        let start = *self.offsets.get(edge).ok_or_else(|| {
            GeometryErrorKind::Invalid("source trace has no requested edge row".into())
        })?;
        let end_index = edge.wrapping_add(1);
        let end = *self.offsets.get(end_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("source trace has no terminal edge row".into())
        })?;
        self.ranges
            .get(start as usize..end as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("source trace edge row is incomplete".into()).into()
            })
    }

    fn sample_row(&self, sample: usize) -> Result<&[RootRange]> {
        let start = *self.sample_offsets.get(sample).ok_or_else(|| {
            GeometryErrorKind::Invalid("source trace has no requested sample row".into())
        })?;
        let end_index = sample.wrapping_add(1);
        let end = *self.sample_offsets.get(end_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("source trace has no terminal sample row".into())
        })?;
        self.ranges
            .get(start as usize..end as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("source trace sample row is incomplete".into()).into()
            })
    }

    pub(crate) const fn edge_count(&self) -> usize {
        self.offsets
            .len()
            .checked_sub(1)
            .expect("TraceRows has its initial zero offset")
    }

    #[cfg(test)]
    pub(crate) fn owner_count(&self) -> usize {
        *self
            .offsets
            .last()
            .expect("TraceRows has its initial zero offset") as usize
    }

    #[cfg(test)]
    pub(crate) fn request_support_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(bool, bool)> {
        check_unit_parameter_with_work(local, work)?;
        let mut has_request = false;
        let mut all_point_support = true;
        for owner in self.row(edge)? {
            work.charge_into_error(1)?;
            if owner.parameter_at_with_work(local, work)?.is_some() {
                has_request = true;
                all_point_support &= owner.is_point_support_with_work(work)?;
            }
        }
        Ok((has_request, has_request && all_point_support))
    }

    #[cfg(test)]
    pub(crate) fn requests_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Vec<RootRequest>> {
        if let [owner] = self.row(edge)? {
            let Some(request) = owner.request_at_with_work(local, work)? else {
                return Ok(Vec::new());
            };
            let mut requests = Vec::new();
            reserve_with_work(&mut requests, 1, work)?;
            requests.push(request);
            return Ok(requests);
        }
        Ok(self.requests_with_support_at(edge, local, work)?.0)
    }

    pub(crate) fn append_requests_at(
        &self,
        edge: usize,
        local: &ExactRational,
        requests: &mut Vec<RootRequest>,
        work: &mut impl Work,
    ) -> Result<usize> {
        let owners = self.row(edge)?;
        if let [owner] = owners {
            work.charge_into_error(1)?;
            if let Some(request) = owner.request_at_with_work(local, work)? {
                reserve_with_work(requests, 1, work)?;
                requests.push(request);
                return Ok(1);
            }
            return Ok(0);
        }
        let (additional, _) = unique_requests_at(owners, local, work)?;
        let count = additional.len();
        reserve_with_work(requests, count, work)?;
        requests.extend(additional);
        Ok(count)
    }

    #[cfg(test)]
    pub(crate) fn requests_with_support_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(Vec<RootRequest>, bool)> {
        check_unit_parameter_with_work(local, work)?;
        unique_requests_at(self.row(edge)?, local, work)
    }

    pub(crate) fn sample_requests_at(
        &self,
        sample: usize,
        work: &mut impl Work,
    ) -> Result<Vec<RootRequest>> {
        Ok(unique_requests_at(self.sample_row(sample)?, &ExactRational::zero(), work)?.0)
    }
}

fn unique_requests_at(
    owners: &[RootRange],
    local: &ExactRational,
    work: &mut impl Work,
) -> Result<(Vec<RootRequest>, bool)> {
    if let [owner] = owners {
        let Some(request) = owner.request_at_with_work(local, work)? else {
            return Ok((Vec::new(), false));
        };
        let endpoint_only = owner.is_point_support_with_work(work)?;
        let mut requests = Vec::new();
        reserve_with_work(&mut requests, 1, work)?;
        requests.push(request);
        return Ok((requests, endpoint_only));
    }
    check_unit_parameter_with_work(local, work)?;
    let mut requests = Vec::new();
    reserve_with_work(&mut requests, owners.len(), work)?;
    let mut has_request = false;
    let mut endpoint_only = true;
    for owner in owners {
        work.charge_into_error(1)?;
        let Some(request) = owner.request_at_with_work(local, work)? else {
            continue;
        };
        has_request = true;
        endpoint_only &= owner.is_point_support_with_work(work)?;
        requests.push(request);
    }
    let unique = unique_request_indices(&requests, work)?;
    let mut unique_requests = Vec::new();
    reserve_with_work(&mut unique_requests, unique.len(), work)?;
    for index in unique {
        work.charge_into_error(1)?;
        unique_requests.push(
            requests
                .get(index)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "unique source request index is outside its row".into(),
                    )
                })?
                .try_clone_with_work(work)?,
        );
    }
    Ok((unique_requests, has_request && endpoint_only))
}

#[derive(Clone, Copy)]
struct RequestIndex {
    row: usize,
    index: usize,
}

fn request_at<'rows>(
    rows: &[&'rows [RootRequest]],
    occurrence: RequestIndex,
) -> Result<&'rows RootRequest> {
    rows.get(occurrence.row)
        .and_then(|row| row.get(occurrence.index))
        .ok_or_else(|| {
            GeometryErrorKind::Invalid("source request index is outside its occurrence row".into())
                .into()
        })
}

fn unique_request_indices(requests: &[RootRequest], work: &mut impl Work) -> Result<Vec<usize>> {
    let mut ordered = true;
    for [left, right] in requests.array_windows() {
        work.charge_into_error(1)?;
        let order = left.compare_with_work(right, work)?;
        if order.is_gt() {
            ordered = false;
            break;
        }
    }

    if ordered {
        let mut unique = Vec::new();
        reserve_with_work(&mut unique, requests.len(), work)?;
        let mut previous: Option<&RootRequest> = None;
        for (index, request) in requests.iter().enumerate() {
            let duplicate = if let Some(previous) = previous {
                work.charge_into_error(1)?;
                previous.root == request.root
                    && previous.provenance == request.provenance
                    && previous
                        .parameter
                        .try_cmp_with_work(&request.parameter, work)?
                        .is_eq()
            } else {
                false
            };
            if !duplicate {
                unique.push(index);
                previous = Some(request);
            }
        }
        return Ok(unique);
    }

    #[cfg(test)]
    ROOT_REQUEST_ROW_SORTS.with(|count| count.set(count.get().saturating_add(1)));
    let mut ordered_indices = Vec::new();
    reserve_with_work(&mut ordered_indices, requests.len(), work)?;
    for index in 0..requests.len() {
        work.charge_into_error(1)?;
        ordered_indices.push(index);
    }
    try_sort_by_with_work(&mut ordered_indices, work, |&left, &right, work| {
        let left = requests.get(left).ok_or_else(|| {
            GeometryErrorKind::Invalid("source request index is outside its row".into())
        })?;
        let right = requests.get(right).ok_or_else(|| {
            GeometryErrorKind::Invalid("source request index is outside its row".into())
        })?;
        left.compare_with_work(right, work)
    })?;

    let mut duplicates = Vec::new();
    reserve_with_work(&mut duplicates, requests.len(), work)?;
    duplicates.resize(requests.len(), false);
    let mut unique_count = 0_usize;
    let mut previous: Option<usize> = None;
    for &index in &ordered_indices {
        work.charge_into_error(1)?;
        let current = requests.get(index).ok_or_else(|| {
            GeometryErrorKind::Invalid("source request index is outside its row".into())
        })?;
        let duplicate = if let Some(previous) = previous {
            let previous = requests.get(previous).ok_or_else(|| {
                GeometryErrorKind::Invalid("source request index is outside its row".into())
            })?;
            work.charge_into_error(1)?;
            previous.root == current.root
                && previous.provenance == current.provenance
                && previous
                    .parameter
                    .try_cmp_with_work(&current.parameter, work)?
                    .is_eq()
        } else {
            false
        };
        if duplicate {
            *duplicates
                .get_mut(index)
                .ok_or(ResourceError::SizeOverflow)? = true;
        } else {
            previous = Some(index);
            unique_count = unique_count
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
        }
    }
    let mut unique = Vec::new();
    reserve_with_work(&mut unique, unique_count, work)?;
    for (index, duplicate) in duplicates.into_iter().enumerate() {
        work.charge_into_error(1)?;
        if !duplicate {
            unique.push(index);
        }
    }
    Ok(unique)
}

pub(crate) struct TraceRowsBuilder {
    offsets: Vec<u32>,
    ranges: Vec<RootRange>,
    sample_offsets: Vec<u32>,
    sample_ranges: Vec<RootRange>,
}

impl TraceRowsBuilder {
    pub(crate) fn new(work: &mut impl Work) -> Result<Self> {
        #[cfg(test)]
        super::record_root_work(super::RootWorkEvent::TraceRowsBuilder);
        #[cfg(test)]
        super::record_source_trace_row_table();
        prepay_slots(1, work)?;
        prepay_slots(1, work)?;
        let offsets = vec![0];
        let sample_offsets = vec![0];
        Ok(Self {
            offsets,
            ranges: Vec::new(),
            sample_offsets,
            sample_ranges: Vec::new(),
        })
    }

    pub(crate) fn push_row<I>(&mut self, ranges: I, work: &mut impl Work) -> Result<()>
    where
        I: IntoIterator<Item = RootRange>,
        I::IntoIter: ExactSizeIterator,
    {
        let ranges = ranges.into_iter();
        let range_count = ranges.len();
        let new_range_count = self
            .ranges
            .len()
            .checked_add(range_count)
            .ok_or(ResourceError::SizeOverflow)?;
        let offset = u32::try_from(new_range_count).map_err(|_| ResourceError::SizeOverflow)?;
        prepay_slots(range_count, work)?;
        prepay_slots(1, work)?;
        self.ranges.reserve(range_count);
        self.offsets.reserve(1);
        self.ranges.extend(ranges);
        self.offsets.push(offset);
        Ok(())
    }

    pub(crate) fn push_sample_row<I>(&mut self, ranges: I, work: &mut impl Work) -> Result<()>
    where
        I: IntoIterator<Item = RootRange>,
        I::IntoIter: ExactSizeIterator,
    {
        let ranges = ranges.into_iter();
        let range_count = ranges.len();
        let new_range_count = self
            .sample_ranges
            .len()
            .checked_add(range_count)
            .ok_or(ResourceError::SizeOverflow)?;
        let offset = u32::try_from(new_range_count).map_err(|_| ResourceError::SizeOverflow)?;
        prepay_slots(range_count, work)?;
        prepay_slots(1, work)?;
        self.sample_ranges.reserve(range_count);
        self.sample_offsets.reserve(1);
        self.sample_ranges.extend(ranges);
        self.sample_offsets.push(offset);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn push_composed_row(
        &mut self,
        parents: &[RootRange],
        local_start: &ExactRational,
        local_end: &ExactRational,
        work: &mut impl Work,
    ) -> Result<()> {
        prepay_slots(parents.len(), work)?;
        prepay_slots(1, work)?;
        self.ranges.reserve(parents.len());
        self.offsets.reserve(1);
        for parent in parents {
            work.charge_into_error(1)?;
            if let Some(child) = parent.compose_with_work(local_start, local_end, work)? {
                self.ranges.push(child);
            }
        }
        self.offsets
            .push(u32::try_from(self.ranges.len()).map_err(|_| ResourceError::SizeOverflow)?);
        Ok(())
    }

    pub(crate) fn finish(self, work: &mut impl Work) -> Result<TraceRows> {
        let edge_range_count =
            u32::try_from(self.ranges.len()).map_err(|_| ResourceError::SizeOverflow)?;
        let total = self
            .ranges
            .len()
            .checked_add(self.sample_ranges.len())
            .ok_or(ResourceError::SizeOverflow)?;
        u32::try_from(total).map_err(|_| ResourceError::SizeOverflow)?;
        prepay_slots(total, work)?;
        let mut sample_offsets = self.sample_offsets;
        if edge_range_count > 0 {
            prepay_slots(sample_offsets.len(), work)?;
            for offset in &mut sample_offsets {
                *offset = offset
                    .checked_add(edge_range_count)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
        }
        let mut ranges = Vec::with_capacity(total);
        ranges.extend(self.ranges);
        ranges.extend(self.sample_ranges);
        Ok(TraceRows {
            offsets: self.offsets,
            sample_offsets,
            ranges,
        })
    }
}

fn check_unit_parameter_with_work(parameter: &ExactRational, work: &mut impl Work) -> Result<()> {
    if parameter.is_zero() || parameter.is_one() {
        work.charge_into_error(1)?;
        return Ok(());
    }
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    if parameter.try_cmp_with_work(&zero, work)?.is_lt()
        || parameter.try_cmp_with_work(&one, work)?.is_gt()
    {
        return Err(GeometryErrorKind::Invalid(
            "source trace parameter is outside its directed interval".into(),
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the fallible trace-builder setup propagates with `?`; assertions are the test oracle"
)]
mod tests {
    use std::rc::Rc;

    use super::*;
    use crate::geometry::Shape;
    use crate::geometry::embedding_search::account::{EvaluationBudget, EvaluationOnly};
    use crate::geometry::sources::SourceCatalog;
    use crate::work::Unmetered;

    const TRACE_OPERATION: &str = "trace_storage_test";

    #[derive(Clone, Copy)]
    struct ChargeAttempt {
        spent_before: u128,
        ticks: u128,
        progress: usize,
        accepted: bool,
    }

    struct RecordingWork<'a> {
        budget: &'a mut EvaluationBudget,
        progress: Rc<Cell<usize>>,
        spent: u128,
        attempts: Vec<ChargeAttempt>,
    }

    impl Work for RecordingWork<'_> {
        type Error = crate::error::Error;

        fn charge(&mut self, ticks: u64) -> Result<()> {
            let spent_before = self.spent;
            let result = <EvaluationBudget as Work>::charge(self.budget, ticks);
            self.attempts.push(ChargeAttempt {
                spent_before,
                ticks: u128::from(ticks),
                progress: self.progress.get(),
                accepted: result.is_ok(),
            });
            if result.is_ok() {
                self.spent = self
                    .spent
                    .checked_add(u128::from(ticks))
                    .expect("recorded work total fits u128");
            }
            result
        }

        fn charge_product(&mut self, count: usize, ticks_per_item: usize) -> Result<()> {
            let ticks = u128::try_from(count)
                .expect("usize fits u128")
                .checked_mul(u128::try_from(ticks_per_item).expect("usize fits u128"))
                .expect("recorded work product fits u128");
            let spent_before = self.spent;
            let result =
                <EvaluationBudget as Work>::charge_product(self.budget, count, ticks_per_item);
            self.attempts.push(ChargeAttempt {
                spent_before,
                ticks,
                progress: self.progress.get(),
                accepted: result.is_ok(),
            });
            if result.is_ok() {
                self.spent = self
                    .spent
                    .checked_add(ticks)
                    .expect("recorded work total fits u128");
            }
            result
        }
    }

    fn refusing_budget(attempt: ChargeAttempt) -> EvaluationBudget {
        assert!(attempt.ticks > 0);
        EvaluationBudget::with_remaining_ticks_for_test(
            TRACE_OPERATION,
            0,
            attempt
                .spent_before
                .checked_add(
                    attempt
                        .ticks
                        .checked_sub(1)
                        .expect("recorded work refusal has positive cost"),
                )
                .expect("the calibrated allowance is representable"),
        )
        .expect("the calibrated allowance fits the actual EvaluationBudget")
    }

    fn assert_work_limit(error: &crate::error::Error) {
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::ExactEmbeddingSearchLimit {
                operation: TRACE_OPERATION,
                ..
            })
        ));
    }

    struct ProgressRoots(Rc<Cell<usize>>);

    impl RootCatalog for ProgressRoots {
        fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
            self.0.set(
                self.0
                    .get()
                    .checked_add(1)
                    .expect("test source lookup count fits usize"),
            );
            let value = f64::from(u32::try_from(root.index()).ok()?);
            Some(RootSourceData::Point(Point::new_raw_axes(
                0.0,
                0.0,
                crate::geometry::ZOrdinate(Some(value)),
                crate::geometry::MOrdinate(Some(-value)),
            )))
        }
    }

    struct SignedZeroRoots;

    impl RootCatalog for SignedZeroRoots {
        fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
            Some(RootSourceData::Point(Point::new_raw_axes(
                0.0,
                0.0,
                crate::geometry::ZOrdinate(Some(if root.index() == 0 { 0.0 } else { -0.0 })),
                crate::geometry::MOrdinate(None),
            )))
        }
    }

    struct Fuel(u64);

    impl Work for Fuel {
        type Error = crate::error::Error;

        fn charge(&mut self, units: u64) -> Result<()> {
            self.0 = self
                .0
                .checked_sub(units)
                .ok_or_else(|| GeometryErrorKind::Invalid("test work fuel exhausted".into()))?;
            Ok(())
        }

        fn charge_product(&mut self, count: usize, ticks_per_item: usize) -> Result<()> {
            self.charge(crate::work::work_product_ticks(count, ticks_per_item)?)
        }
    }

    #[test]
    fn directed_child_ranges_compose_immediately_to_the_original_root() {
        let root = RootId(7);
        let original = RootRange::whole(root);
        let quarter = ExactRational::from_f64(0.25);
        let half = ExactRational::from_f64(0.5);
        let three_quarters = ExactRational::from_f64(0.75);

        let first_child = original
            .compose(&quarter, &three_quarters)
            .unwrap()
            .ok_or_else(|| GeometryErrorKind::Invalid("first trace child is empty".into()))
            .unwrap();
        let nested_child = first_child
            .compose(&half, &ExactRational::one())
            .unwrap()
            .ok_or_else(|| GeometryErrorKind::Invalid("nested trace child is empty".into()))
            .unwrap();
        let direct_child = original
            .compose(&ExactRational::from_f64(0.5), &three_quarters)
            .unwrap()
            .ok_or_else(|| GeometryErrorKind::Invalid("direct trace child is empty".into()))
            .unwrap();

        assert_eq!(nested_child, direct_child);
        assert_eq!(nested_child.source_start, ExactRational::from_f64(0.5));
        assert_eq!(nested_child.source_end, three_quarters);
    }

    #[test]
    fn generated_local_projection_preserves_inherited_source_accuracy() {
        let mut work = Unmetered;
        let root = RootId::from_index(7);
        for parameter in [ExactRational::zero(), ExactRational::one()] {
            let retained = RootRequest::new_with_work(root, parameter.clone(), &mut work).unwrap();
            let projected = retained.into_projected();
            assert_eq!(projected.root(), root);
            assert_eq!(projected.parameter(), &parameter);
            assert_eq!(
                projected.provenance,
                RequestProvenance::Projected(SourceParameterUncertainty::Exact)
            );
            for uncertainty in [
                SourceParameterUncertainty::Exact,
                SourceParameterUncertainty::Bounded(0.125),
                SourceParameterUncertainty::Unqualified,
            ] {
                let inherited = RootRequest::projected_with_work(
                    root,
                    parameter.clone(),
                    uncertainty,
                    &mut work,
                )
                .unwrap();
                let range = inherited
                    .point_range_with_work(ExactRational::from_f64(0.5), &mut work)
                    .unwrap();
                let request = range
                    .request_at(&ExactRational::from_f64(0.5))
                    .unwrap()
                    .unwrap()
                    .into_projected();
                assert_eq!(request, inherited);
            }
        }
    }

    #[test]
    fn mixed_endpoint_ranges_preserve_generated_identity_through_reversal_and_collapse() {
        let mut work = Unmetered;
        let root = RootId::from_index(7);
        let retained = RootRequest::new_with_work(root, ExactRational::zero(), &mut work).unwrap();
        // Two different output sites can project onto the same original
        // endpoint. Only the actual original endpoint image is retained.
        let projected = RootRequest::projected_with_work(
            root,
            ExactRational::zero(),
            SourceParameterUncertainty::Unqualified,
            &mut work,
        )
        .unwrap();
        let range = RootRange::from_requests_with_work(
            &retained,
            &projected,
            ExactRational::zero(),
            ExactRational::one(),
            &mut work,
        )
        .unwrap();
        let reversed = range
            .compose(&ExactRational::one(), &ExactRational::zero())
            .unwrap()
            .unwrap();
        assert_eq!(
            reversed.request_at(&ExactRational::zero()).unwrap(),
            Some(projected.clone())
        );
        assert_eq!(
            reversed.request_at(&ExactRational::one()).unwrap(),
            Some(retained)
        );
        let middle = reversed
            .request_at(&ExactRational::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(middle, projected);
        let point = middle
            .point_range_with_work(ExactRational::from_f64(0.75), &mut work)
            .unwrap()
            .compose(&ExactRational::one(), &ExactRational::zero())
            .unwrap()
            .unwrap();
        assert_eq!(
            point.request_at(&ExactRational::from_f64(0.25)).unwrap(),
            Some(projected)
        );
        assert!(
            point
                .request_at(&ExactRational::from_f64(0.5))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn range_subdivision_preserves_endpoint_accuracy_and_bounds_interior_requests() {
        let mut work = Unmetered;
        let root = RootId::from_index(4);
        let start = RootRequest::projected_with_work(
            root,
            ExactRational::from_f64(0.25),
            SourceParameterUncertainty::Bounded(0.125),
            &mut work,
        )
        .unwrap();
        let end = RootRequest::projected_with_work(
            root,
            ExactRational::from_f64(0.75),
            SourceParameterUncertainty::Exact,
            &mut work,
        )
        .unwrap();
        let range = RootRange::from_requests_with_work(
            &start,
            &end,
            ExactRational::zero(),
            ExactRational::one(),
            &mut work,
        )
        .unwrap();
        let child = range
            .compose(&ExactRational::from_f64(0.5), &ExactRational::one())
            .unwrap()
            .unwrap();
        assert_eq!(child.request_at(&ExactRational::one()).unwrap(), Some(end));
        let middle = child
            .request_at(&ExactRational::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(middle.parameter(), &ExactRational::from_f64(0.625));
        assert_eq!(
            middle.provenance,
            RequestProvenance::Projected(SourceParameterUncertainty::Bounded(0.125))
        );
        assert!(
            !range
                .try_eq_with_work(
                    &RootRange::from_mapped_with_work(
                        root,
                        ExactRational::from_f64(0.25),
                        ExactRational::from_f64(0.75),
                        ExactRational::zero(),
                        ExactRational::one(),
                        &mut work,
                    )
                    .unwrap(),
                    &mut work,
                )
                .unwrap()
        );
    }

    #[test]
    fn identical_geometry_keeps_distinct_source_root_occurrences() {
        let first = RootId::from_index(0);
        let second = RootId::from_index(1);
        let mut work = Unmetered;
        let mut rows = TraceRowsBuilder::new(&mut work).unwrap();
        rows.push_row(
            [RootRange::whole(first), RootRange::whole(second)],
            &mut work,
        )
        .unwrap();
        let rows = rows.finish(&mut work).unwrap();
        let requests = rows
            .requests_at(0, &ExactRational::from_f64(0.5), &mut work)
            .unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].root(), first);
        assert_eq!(requests[1].root(), second);
        assert!(
            requests
                .iter()
                .all(|request| { request.parameter() == &ExactRational::from_f64(0.5) })
        );
    }

    #[test]
    fn request_dedup_keeps_first_occurrence_order() {
        let first = RootId::from_index(7);
        let second = RootId::from_index(2);
        reset_root_range_mapping_counts();
        let mut work = Unmetered;
        let mut rows = TraceRowsBuilder::new(&mut work).unwrap();
        rows.push_row(
            [
                RootRange::whole(first),
                RootRange::whole(second),
                RootRange::whole(first),
            ],
            &mut work,
        )
        .unwrap();
        let rows = rows.finish(&mut work).unwrap();
        let requests = rows
            .requests_at(0, &ExactRational::from_f64(0.5), &mut work)
            .unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].root(), first);
        assert_eq!(requests[1].root(), second);
        assert_eq!(root_request_row_sorts(), 1);
    }

    #[test]
    fn ordered_request_dedup_preserves_order_without_sorting() -> Result<()> {
        let first = RootId::from_index(1);
        let second = RootId::from_index(2);
        let third = RootId::from_index(3);
        reset_root_range_mapping_counts();
        let mut work = Unmetered;
        let mut rows = TraceRowsBuilder::new(&mut work)?;
        rows.push_row(
            [
                RootRange::whole(first),
                RootRange::whole(second),
                RootRange::whole(second),
                RootRange::whole(third),
            ],
            &mut work,
        )?;
        let rows = rows.finish(&mut work)?;
        let requests = rows.requests_at(0, &ExactRational::from_f64(0.5), &mut work)?;
        assert_eq!(
            requests
                .iter()
                .map(super::RootRequest::root)
                .collect::<Vec<_>>(),
            [first, second, third]
        );
        assert_eq!(root_request_row_sorts(), 0);
        Ok(())
    }

    #[test]
    fn request_table_shares_exact_keys_and_keeps_each_axis_mask() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let root = RootId::from_index(4);
        let half = ExactRational::from_f64(0.5);
        let rounded_twin = half
            .try_add(&ExactRational::from_f64(exact_power_of_two(-54)))
            .unwrap();
        assert_eq!(rounded_twin.round().unwrap(), 0.5);
        assert_ne!(rounded_twin, half);
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XY,
                requests: vec![RootRequest {
                    root,
                    parameter: half.clone(),
                    provenance: RequestProvenance::Retained,
                }],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![RootRequest {
                    root,
                    parameter: half,
                    provenance: RequestProvenance::Retained,
                }],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZ,
                requests: vec![RootRequest {
                    root,
                    parameter: rounded_twin,
                    provenance: RequestProvenance::Retained,
                }],
            },
        ];
        let mut work = Unmetered;
        let table = RootRequestTable::from_rows(&rows, &mut work).unwrap();
        let first = RequestRowId::from_index(0).unwrap();
        let second = RequestRowId::from_index(1).unwrap();
        let rounded = RequestRowId::from_index(2).unwrap();
        let first_request = table.request_id_at(first, 0).unwrap();
        assert_eq!(first_request, table.request_id_at(second, 0).unwrap());
        assert_ne!(first_request, table.request_id_at(rounded, 0).unwrap());
        assert_eq!(table.axes(first).unwrap(), CoordinateAxes::XY);
        assert_eq!(table.axes(second).unwrap(), CoordinateAxes::XYZM);
        assert_eq!(table.axes(rounded).unwrap(), CoordinateAxes::XYZ);
        assert!(table.record(first_request).unwrap().fraction.is_none());
    }

    #[test]
    fn projected_parameter_accuracy_is_part_of_request_interning() {
        let root = RootId::from_index(4);
        let parameter = ExactRational::from_f64(0.5);
        let mut work = Unmetered;
        let requests = [
            SourceParameterUncertainty::Exact,
            SourceParameterUncertainty::Bounded(0.0),
            SourceParameterUncertainty::Bounded(1e-8),
            SourceParameterUncertainty::Unqualified,
            SourceParameterUncertainty::Bounded(1e-8),
        ]
        .into_iter()
        .map(|accuracy| {
            RootRequest::projected_with_work(root, parameter.clone(), accuracy, &mut work).unwrap()
        })
        .collect::<Vec<_>>();
        let rows = requests
            .into_iter()
            .map(|request| RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![request],
            })
            .collect::<Vec<_>>();
        let table = RootRequestTable::from_rows(&rows, &mut work).unwrap();
        let ids = (0..rows.len())
            .map(|row| {
                table
                    .request_id_at(RequestRowId::from_index(row).unwrap(), 0)
                    .unwrap()
            })
            .collect::<Vec<_>>();

        assert_eq!(ids[0], ids[1]);
        assert_ne!(ids[0], ids[2]);
        assert_ne!(ids[2], ids[3]);
        assert_eq!(ids[2], ids[4]);
    }

    #[test]
    fn unqualified_projection_preserves_agreeing_constant_measures() {
        let lines = [
            crate::io::parse_wkt("LINESTRING M(0 0 7,1 0 7)").unwrap(),
            crate::io::parse_wkt("LINESTRING M(0 0 7,1 0 7)").unwrap(),
            crate::io::parse_wkt("LINESTRING M(0 0 7,1 0 9)").unwrap(),
            crate::io::parse_wkt("LINESTRING M(0 0 -0,1 0 0)").unwrap(),
        ];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Cartesian,
            lines.iter(),
            CoordinateAxes::XYM,
        )
        .unwrap();
        let mut work = Unmetered;
        let mut request = |root| {
            RootRequest::projected_with_work(
                RootId::from_index(root),
                ExactRational::from_f64(0.5),
                SourceParameterUncertainty::Unqualified,
                &mut work,
            )
            .unwrap()
        };
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![request(0), request(1)],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![request(0), request(2)],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![request(3)],
            },
        ];
        let endpoints = [
            RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![
                    RootRequest::new_with_work(
                        RootId::from_index(3),
                        ExactRational::one(),
                        &mut work,
                    )
                    .unwrap(),
                ],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYM,
                requests: vec![
                    RootRequest::projected_with_work(
                        RootId::from_index(3),
                        ExactRational::one(),
                        SourceParameterUncertainty::Exact,
                        &mut work,
                    )
                    .unwrap(),
                ],
            },
        ];
        let values =
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(&rows, &sources, None, &mut work)
                .unwrap();
        assert_eq!(values[0].m_value(), Some(7.0));
        assert_eq!(values[1].m_value(), None);
        assert_eq!(values[2].m_value().unwrap().abs().to_bits(), 0);
        let endpoint = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &endpoints, &sources, None, &mut work,
        )
        .unwrap();
        for value in endpoint {
            assert_eq!(value.m_value().unwrap().to_bits(), 0.0_f64.to_bits());
        }
    }

    #[test]
    fn projected_endpoint_provenance_survives_cloning_and_global_request_interning() {
        let line = crate::io::parse_wkt("LINESTRING ZM(0 0 10 1,1 0 20 2)").unwrap();
        let literal_m = 1.0_f64.next_up();
        let point = Shape::Point(Point::new_raw_axes(
            -f64::EPSILON,
            0.0,
            crate::geometry::ZOrdinate(Some(90.0)),
            crate::geometry::MOrdinate(Some(literal_m)),
        ));
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Cartesian,
            [&line, &point].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let mut work = Unmetered;
        let edge = RootId::from_index(0);
        let point = RootId::from_index(1);
        let retained = RootRequest::new_with_work(edge, ExactRational::zero(), &mut work).unwrap();
        let projected = retained
            .try_clone_with_work(&mut work)
            .unwrap()
            .into_projected();
        let literal = RootRequest::new_with_work(point, ExactRational::zero(), &mut work).unwrap();
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![retained.clone(), literal.clone()],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![
                    projected
                        .point_range_with_work(ExactRational::zero(), &mut work)
                        .unwrap()
                        .compose(&ExactRational::one(), &ExactRational::zero())
                        .unwrap()
                        .unwrap()
                        .request_at(&ExactRational::one())
                        .unwrap()
                        .unwrap(),
                    literal.clone(),
                ],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![projected, retained, literal],
            },
        ];
        let values =
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(&rows, &sources, None, &mut work)
                .unwrap();
        // Retained t=0 binds a literal. Projected t=0 retains generated identity,
        // so only the unrelated point has literal priority in the second row.
        assert_eq!(values[0].m_value(), Some(1.0));
        assert_eq!(values[1].m_value(), Some(literal_m));
        assert_eq!(values[2].m_value(), Some(1.0));
        assert!(values.iter().all(|value| value.z_value() == Some(50.0)));
    }

    #[test]
    fn known_shared_vertex_replaces_an_adjacent_edges_generated_samples() {
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 10 1,1 0 20 2,2 0 30 3)").unwrap();
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Cartesian,
            std::iter::once(&shape),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let mut work = Unmetered;
        let rows = [RequestRowInput {
            axes: CoordinateAxes::XYZM,
            requests: vec![
                RootRequest::projected_with_work(
                    RootId::from_index(0),
                    ExactRational::zero(),
                    SourceParameterUncertainty::Exact,
                    &mut work,
                )
                .unwrap(),
                RootRequest::new_with_work(
                    RootId::from_index(0),
                    ExactRational::from_f64(0.5),
                    &mut work,
                )
                .unwrap(),
                RootRequest::new_with_work(RootId::from_index(1), ExactRational::zero(), &mut work)
                    .unwrap(),
            ],
        }];
        let values =
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(&rows, &sources, None, &mut work)
                .unwrap();
        assert_eq!(
            (values[0].z_value(), values[0].m_value()),
            (Some(20.0), Some(2.0))
        );
    }

    #[test]
    fn unique_root_records_are_ordered_and_shared_across_rows() {
        let first_root = RootId::from_index(7);
        let second_root = RootId::from_index(2);
        let third_root = RootId::from_index(5);
        let first_parameter = ExactRational::from_f64(0.75);
        let second_parameter = ExactRational::from_f64(0.25);
        let third_parameter = ExactRational::from_f64(0.5);
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XY,
                requests: vec![
                    RootRequest {
                        root: first_root,
                        parameter: first_parameter.clone(),
                        provenance: RequestProvenance::Retained,
                    },
                    RootRequest {
                        root: second_root,
                        parameter: second_parameter,
                        provenance: RequestProvenance::Retained,
                    },
                ],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![
                    RootRequest {
                        root: first_root,
                        parameter: first_parameter,
                        provenance: RequestProvenance::Retained,
                    },
                    RootRequest {
                        root: third_root,
                        parameter: third_parameter,
                        provenance: RequestProvenance::Retained,
                    },
                ],
            },
        ];
        let mut work = Unmetered;
        let table = RootRequestTable::from_rows(&rows, &mut work).unwrap();
        let first = RequestRowId::from_index(0).unwrap();
        let second = RequestRowId::from_index(1).unwrap();
        assert_eq!(table.root_count().unwrap(), 3);
        assert_eq!(
            table
                .records
                .iter()
                .map(|record| record.root)
                .collect::<Vec<_>>(),
            vec![second_root, third_root, first_root]
        );
        assert_eq!(
            table.request_id_at(first, 0).unwrap(),
            table.request_id_at(second, 0).unwrap()
        );
    }

    #[test]
    fn unique_request_records_pay_capacity_and_exact_parameter_clones() {
        let quarter_turn = ExactRational::from_f64(0.75);
        let mut parameter = ExactRational::one();
        let mut setup = Unmetered;
        for _ in 0..100 {
            parameter = parameter
                .try_product_with_work(&quarter_turn, &mut setup)
                .unwrap();
        }
        let request = RootRequest {
            root: RootId::from_index(3),
            parameter,
            provenance: RequestProvenance::Retained,
        };
        let target_attempts = {
            let progress = Rc::new(Cell::new(0));
            let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let mut records = Vec::new();
            let id = push_unique_root_request(&mut records, &request, &mut work).unwrap();
            progress.set(1);
            let record = records
                .get(id.0 as usize)
                .expect("the unique request was stored at its returned identifier");
            assert_eq!(record.root, request.root);
            assert_eq!(record.parameter, request.parameter);
            assert_eq!(progress.get(), 1);
            assert_eq!(work.attempts.first().map(|attempt| attempt.ticks), Some(1));
            assert!(
                work.attempts.len() > 1,
                "the arbitrary-width exact parameter clone has its own Work charges"
            );
            [work.attempts[0], work.attempts[1]]
        };

        for target in target_attempts {
            let progress = Rc::new(Cell::new(0));
            let mut budget = refusing_budget(target);
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let mut records = Vec::new();
            let Err(error) = push_unique_root_request(&mut records, &request, &mut work) else {
                panic!("request capacity and parameter payload must be paid before insert");
            };
            assert_work_limit(&error);
            assert!(records.is_empty());
            assert_eq!(progress.get(), 0);
            let refusal = work
                .attempts
                .last()
                .expect("the recorder observes the refused request-record phase");
            assert!(!refusal.accepted);
            assert_eq!(refusal.ticks, target.ticks);
            assert_eq!(refusal.spent_before, target.spent_before);
            assert_eq!(refusal.progress, 0);
        }
    }

    #[test]
    fn root_state_storage_refusal_precedes_first_ordinate_resolution() {
        let requests = (0..7)
            .map(|root| RootRequest {
                root: RootId::from_index(root),
                parameter: ExactRational::from_f64(0.5),
                provenance: RequestProvenance::Retained,
            })
            .collect();
        let rows = [RequestRowInput {
            axes: CoordinateAxes::XYZM,
            requests,
        }];
        let table_attempt_count = {
            let table_progress = Rc::new(Cell::new(0));
            let mut table_budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut table_work = RecordingWork {
                budget: &mut table_budget,
                progress: Rc::clone(&table_progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let table = RootRequestTable::from_rows(&rows, &mut table_work).unwrap();
            assert_eq!(table.root_count().unwrap(), 7);
            assert_eq!(
                table_work
                    .attempts
                    .iter()
                    .filter(|attempt| attempt.ticks == 7)
                    .count(),
                3,
                "the three occurrence-index vectors reserve seven slots; unique records pay individually"
            );
            table_work.attempts.len()
        };

        let target = {
            let progress = Rc::new(Cell::new(0));
            let roots = ProgressRoots(Rc::clone(&progress));
            let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let ordinates = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
                &rows, &roots, None, &mut work,
            )
            .unwrap();
            assert_eq!(ordinates.len(), 1);
            assert!(progress.get() >= 7);
            let target = *work
                .attempts
                .get(table_attempt_count)
                .expect("dense root-state storage follows the complete request table");
            assert!(target.accepted);
            assert_eq!(target.ticks, 7);
            assert_eq!(target.progress, 0);
            target
        };

        let progress = Rc::new(Cell::new(0));
        let roots = ProgressRoots(Rc::clone(&progress));
        let mut budget = refusing_budget(target);
        let mut work = RecordingWork {
            budget: &mut budget,
            progress: Rc::clone(&progress),
            spent: 0,
            attempts: Vec::new(),
        };
        let Err(error) =
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(&rows, &roots, None, &mut work)
        else {
            panic!("root state allocation must be paid before ordinate resolution");
        };
        assert_work_limit(&error);
        assert_eq!(progress.get(), 0);
        let refusal = work
            .attempts
            .last()
            .expect("the recorder observes the refused root-state charge");
        assert!(!refusal.accepted);
        assert_eq!(refusal.ticks, target.ticks);
        assert_eq!(refusal.spent_before, target.spent_before);
        assert_eq!(refusal.progress, 0);
    }

    #[test]
    fn request_table_storage_refusal_precedes_first_ordinate_resolution() {
        let rows = [RequestRowInput {
            axes: CoordinateAxes::XYZM,
            requests: (0..7)
                .map(|root| RootRequest {
                    root: RootId::from_index(root),
                    parameter: ExactRational::from_f64(0.5),
                    provenance: RequestProvenance::Retained,
                })
                .collect(),
        }];
        let target =
            {
                let progress = Rc::new(Cell::new(0));
                let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
                let mut work = RecordingWork {
                    budget: &mut budget,
                    progress: Rc::clone(&progress),
                    spent: 0,
                    attempts: Vec::new(),
                };
                RootRequestTable::from_rows(&rows, &mut work).unwrap();
                assert_eq!(progress.get(), 0);
                let target =
                    *work.attempts.iter().rev().nth(1).expect(
                        "row-axis storage is charged immediately before the one row is copied",
                    );
                assert!(target.accepted);
                assert_eq!(target.ticks, 1);
                target
            };

        let progress = Rc::new(Cell::new(0));
        let roots = ProgressRoots(Rc::clone(&progress));
        let mut budget = refusing_budget(target);
        let mut work = RecordingWork {
            budget: &mut budget,
            progress: Rc::clone(&progress),
            spent: 0,
            attempts: Vec::new(),
        };
        let Err(error) =
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(&rows, &roots, None, &mut work)
        else {
            panic!("request-table storage refusal must precede the first ordinate call");
        };
        assert_work_limit(&error);
        assert_eq!(progress.get(), 0);
        let refusal = work
            .attempts
            .last()
            .expect("the recorder observes the refused final pre-resolution charge");
        assert!(!refusal.accepted);
        assert_eq!(refusal.ticks, target.ticks);
        assert_eq!(refusal.spent_before, target.spent_before);
        assert_eq!(refusal.progress, 0);
    }

    #[test]
    fn evaluation_only_and_unmetered_request_rows_are_bit_identical() {
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![RootRequest {
                    root: RootId::from_index(7),
                    parameter: ExactRational::from_f64(0.25),
                    provenance: RequestProvenance::Retained,
                }],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![RootRequest {
                    root: RootId::from_index(2),
                    parameter: ExactRational::from_f64(0.5),
                    provenance: RequestProvenance::Retained,
                }],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![RootRequest {
                    root: RootId::from_index(7),
                    parameter: ExactRational::from_f64(0.25),
                    provenance: RequestProvenance::Retained,
                }],
            },
        ];
        let ordinate_bits = |values: &[NodeOrdinates]| {
            values
                .iter()
                .map(|value| {
                    (
                        value.z.value().map(f64::to_bits),
                        value.m.value().map(f64::to_bits),
                    )
                })
                .collect::<Vec<_>>()
        };
        let baseline_progress = Rc::new(Cell::new(0));
        let baseline_roots = ProgressRoots(Rc::clone(&baseline_progress));
        let mut unmetered = Unmetered;
        let baseline = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &rows,
            &baseline_roots,
            None,
            &mut unmetered,
        )
        .unwrap();

        let evaluation_progress = Rc::new(Cell::new(0));
        let evaluation_roots = ProgressRoots(Rc::clone(&evaluation_progress));
        let mut budget =
            EvaluationBudget::with_remaining_ticks_for_test(TRACE_OPERATION, 0, 0).unwrap();
        let evaluation_only = {
            let mut work = EvaluationOnly::new(&mut budget);
            resolve_request_rows::<crate::crs::GeodesicMetric, _>(
                &rows,
                &evaluation_roots,
                None,
                &mut work,
            )
            .unwrap()
        };
        assert_eq!(ordinate_bits(&baseline), ordinate_bits(&evaluation_only));
        assert_eq!(evaluation_progress.get(), baseline_progress.get());
        assert!(
            <EvaluationBudget as Work>::charge(&mut budget, 1).is_err(),
            "EvaluationOnly must not spend raw primitive-work allowance"
        );

        let ordinary_progress = Rc::new(Cell::new(0));
        let ordinary_roots = ProgressRoots(Rc::clone(&ordinary_progress));
        let mut ordinary = Unmetered;
        let ordinary_result = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &rows,
            &ordinary_roots,
            None,
            &mut ordinary,
        )
        .unwrap();
        assert_eq!(ordinate_bits(&baseline), ordinate_bits(&ordinary_result));
        assert_eq!(ordinary_progress.get(), baseline_progress.get());
    }

    #[test]
    fn distinct_root_signed_zero_values_resolve_in_the_same_output_scope() {
        let root_a = RootId::from_index(0);
        let root_b = RootId::from_index(1);
        let rows = [RequestRowInput {
            axes: CoordinateAxes::XYZ,
            requests: vec![
                RootRequest {
                    root: root_a,
                    parameter: ExactRational::from_f64(0.5),
                    provenance: RequestProvenance::Retained,
                },
                RootRequest {
                    root: root_b,
                    parameter: ExactRational::from_f64(0.5),
                    provenance: RequestProvenance::Retained,
                },
            ],
        }];
        let mut work = Unmetered;
        let output = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &rows,
            &SignedZeroRoots,
            None,
            &mut work,
        )
        .unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].z_value(), Some(0.0));
    }

    #[test]
    fn empty_sample_rows_keep_their_offsets() {
        let root = RootId::from_index(4);
        let mut work = Unmetered;
        let mut builder = TraceRowsBuilder::new(&mut work).unwrap();
        for _ in 0..128 {
            builder.push_sample_row([], &mut work).unwrap();
        }
        builder
            .push_sample_row([RootRange::whole(root)], &mut work)
            .unwrap();
        let rows = builder.finish(&mut work).unwrap();

        for sample in 0..128 {
            assert!(
                rows.sample_requests_at(sample, &mut work)
                    .unwrap()
                    .is_empty()
            );
        }
        let last = rows.sample_requests_at(128, &mut work).unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].root(), root);
    }

    fn append_test_trace_row(work: &mut impl Work, progress: &Cell<usize>) -> Result<()> {
        let mut builder = TraceRowsBuilder::new(work)?;
        builder.push_row(
            [
                RootRange::whole(RootId::from_index(0)),
                RootRange::whole(RootId::from_index(1)),
                RootRange::whole(RootId::from_index(2)),
                RootRange::whole(RootId::from_index(3)),
            ],
            work,
        )?;
        progress.set(1);
        Ok(())
    }

    #[test]
    fn trace_row_storage_and_offsets_refuse_before_append_progress() {
        let target_attempts = {
            let progress = Rc::new(Cell::new(0));
            let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            append_test_trace_row(&mut work, &progress).unwrap();
            assert_eq!(progress.get(), 1);
            assert_eq!(
                work.attempts
                    .iter()
                    .map(|attempt| attempt.ticks)
                    .collect::<Vec<_>>(),
                [1, 1, 4, 1]
            );
            [work.attempts[2], work.attempts[3]]
        };

        for target in target_attempts {
            let progress = Rc::new(Cell::new(0));
            let mut budget = refusing_budget(target);
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let error = append_test_trace_row(&mut work, &progress)
                .expect_err("trace row storage and its offset must be paid before append");
            assert_work_limit(&error);
            assert_eq!(progress.get(), 0);
            let refusal = work
                .attempts
                .last()
                .expect("the recorder observes the refused reservation");
            assert!(!refusal.accepted);
            assert_eq!(refusal.ticks, target.ticks);
            assert_eq!(refusal.spent_before, target.spent_before);
            assert_eq!(refusal.progress, 0);
        }
    }

    #[test]
    fn sample_row_storage_and_offset_refuse_before_append_progress() {
        let target_attempts = {
            let progress = Rc::new(Cell::new(0));
            let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let mut builder = TraceRowsBuilder::new(&mut work).unwrap();
            builder
                .push_sample_row([RootRange::whole(RootId::from_index(4))], &mut work)
                .unwrap();
            progress.set(1);
            assert_eq!(progress.get(), 1);
            assert_eq!(
                work.attempts
                    .iter()
                    .map(|attempt| attempt.ticks)
                    .collect::<Vec<_>>(),
                [1, 1, 1, 1]
            );
            [work.attempts[2], work.attempts[3]]
        };

        for target in target_attempts {
            let progress = Rc::new(Cell::new(0));
            let mut budget = refusing_budget(target);
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let mut builder = TraceRowsBuilder::new(&mut work).unwrap();
            let Err(error) =
                builder.push_sample_row([RootRange::whole(RootId::from_index(4))], &mut work)
            else {
                progress.set(1);
                panic!("sample row storage and offset must be paid before append");
            };
            assert_work_limit(&error);
            assert_eq!(progress.get(), 0);
            let refusal = work
                .attempts
                .last()
                .expect("the recorder observes the refused sample-row reservation");
            assert!(!refusal.accepted);
            assert_eq!(refusal.ticks, target.ticks);
            assert_eq!(refusal.spent_before, target.spent_before);
            assert_eq!(refusal.progress, 0);
        }
    }

    #[test]
    fn trace_finish_prepays_range_copy_and_sample_offsets() {
        fn finish_test_trace(work: &mut impl Work, progress: &Cell<usize>) -> Result<()> {
            let mut setup = Unmetered;
            let mut builder = TraceRowsBuilder::new(&mut setup)?;
            builder.push_row(
                [
                    RootRange::whole(RootId::from_index(0)),
                    RootRange::whole(RootId::from_index(1)),
                    RootRange::whole(RootId::from_index(2)),
                    RootRange::whole(RootId::from_index(3)),
                ],
                &mut setup,
            )?;
            builder.push_sample_row([], &mut setup)?;
            builder.push_sample_row([], &mut setup)?;
            let _rows = builder.finish(work)?;
            progress.set(1);
            Ok(())
        }

        let target_attempts = {
            let progress = Rc::new(Cell::new(0));
            let mut budget = EvaluationBudget::new(TRACE_OPERATION, 0).unwrap();
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            finish_test_trace(&mut work, &progress).unwrap();
            assert_eq!(progress.get(), 1);
            assert_eq!(
                work.attempts
                    .iter()
                    .map(|attempt| attempt.ticks)
                    .collect::<Vec<_>>(),
                [4, 3]
            );
            [work.attempts[0], work.attempts[1]]
        };

        for target in target_attempts {
            let progress = Rc::new(Cell::new(0));
            let mut budget = refusing_budget(target);
            let mut work = RecordingWork {
                budget: &mut budget,
                progress: Rc::clone(&progress),
                spent: 0,
                attempts: Vec::new(),
            };
            let error = finish_test_trace(&mut work, &progress)
                .expect_err("trace final storage and sample offsets must be paid before finish");
            assert_work_limit(&error);
            assert_eq!(progress.get(), 0);
            let refusal = work
                .attempts
                .last()
                .expect("the recorder observes the refused finish phase");
            assert!(!refusal.accepted);
            assert_eq!(refusal.ticks, target.ticks);
            assert_eq!(refusal.spent_before, target.spent_before);
            assert_eq!(refusal.progress, 0);
        }
    }

    #[test]
    fn request_table_preserves_grouped_occurrence_order_and_axis_masks() {
        let first_root = RootId::from_index(7);
        let second_root = RootId::from_index(2);
        let third_root = RootId::from_index(5);
        let first_parameter = ExactRational::from_f64(0.75);
        let second_parameter = ExactRational::from_f64(0.25);
        let third_parameter = ExactRational::from_f64(0.5);
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XY,
                requests: vec![
                    RootRequest {
                        root: first_root,
                        parameter: first_parameter.clone(),
                        provenance: RequestProvenance::Retained,
                    },
                    RootRequest {
                        root: second_root,
                        parameter: second_parameter.clone(),
                        provenance: RequestProvenance::Retained,
                    },
                ],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![
                    RootRequest {
                        root: first_root,
                        parameter: first_parameter.clone(),
                        provenance: RequestProvenance::Retained,
                    },
                    RootRequest {
                        root: third_root,
                        parameter: third_parameter.clone(),
                        provenance: RequestProvenance::Retained,
                    },
                ],
            },
        ];
        let mut work = Unmetered;
        let table = RootRequestTable::from_rows(&rows, &mut work).unwrap();
        let mut grouped_requests = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter().enumerate() {
            let row_id = RequestRowId::from_index(index).unwrap();
            assert_eq!(table.axes(row_id).unwrap(), row.axes);
            grouped_requests.push(
                table
                    .row(row_id)
                    .unwrap()
                    .iter()
                    .map(|&request_id| {
                        let request = table.record(request_id).unwrap();
                        (request.root, request.parameter.clone())
                    })
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(grouped_requests, vec![
            vec![
                (first_root, first_parameter.clone()),
                (second_root, second_parameter),
            ],
            vec![(first_root, first_parameter), (third_root, third_parameter),],
        ]);
    }

    #[test]
    fn endpoint_only_support_has_no_interior_root_requests() {
        let root = RootId::from_index(5);
        let start = ExactRational::from_f64(0.25);
        let end = ExactRational::from_f64(0.75);
        let mut work = Unmetered;
        let mut rows = TraceRowsBuilder::new(&mut work).unwrap();
        rows.push_row(
            [
                RootRange::point(root, start.clone(), ExactRational::zero()).unwrap(),
                RootRange::point(root, end.clone(), ExactRational::one()).unwrap(),
            ],
            &mut work,
        )
        .unwrap();
        let rows = rows.finish(&mut work).unwrap();

        let start_request = rows
            .requests_at(0, &ExactRational::zero(), &mut work)
            .unwrap();
        assert_eq!(start_request.len(), 1);
        assert_eq!(start_request[0].parameter(), &start);
        assert!(
            rows.requests_at(0, &ExactRational::from_f64(0.5), &mut work)
                .unwrap()
                .is_empty()
        );
        let end_request = rows
            .requests_at(0, &ExactRational::one(), &mut work)
            .unwrap();
        assert_eq!(end_request.len(), 1);
        assert_eq!(end_request[0].parameter(), &end);
    }

    #[test]
    fn point_producer_support_cannot_cover_a_source_interval() {
        RootRange::from_mapped(
            RootId::from_index(8),
            ExactRational::zero(),
            ExactRational::one(),
            ExactRational::from_f64(0.5),
            ExactRational::from_f64(0.5),
        )
        .unwrap_err();
    }

    #[test]
    fn endpoint_only_support_survives_a_split_at_its_written_point() {
        let root = RootId::from_index(6);
        let half = ExactRational::from_f64(0.5);
        let source_parameter = ExactRational::from_f64(0.375);
        let owner = RootRange::point(root, source_parameter.clone(), half.clone()).unwrap();
        let mut work = Unmetered;

        let mut left = TraceRowsBuilder::new(&mut work).unwrap();
        left.push_composed_row(
            std::slice::from_ref(&owner),
            &ExactRational::zero(),
            &half,
            &mut work,
        )
        .unwrap();
        let left = left.finish(&mut work).unwrap();
        let mut right = TraceRowsBuilder::new(&mut work).unwrap();
        right
            .push_composed_row(
                std::slice::from_ref(&owner),
                &half,
                &ExactRational::one(),
                &mut work,
            )
            .unwrap();
        let right = right.finish(&mut work).unwrap();

        for (rows, edge, local) in [
            (&left, 0, ExactRational::one()),
            (&right, 0, ExactRational::zero()),
        ] {
            let requests = rows.requests_at(edge, &local, &mut work).unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].root(), root);
            assert_eq!(requests[0].parameter(), &source_parameter);
        }
    }

    #[test]
    fn child_rows_retain_endpoint_only_contributors_at_support_boundaries() {
        let zero = ExactRational::zero();
        let quarter = ExactRational::from_f64(0.25);
        let half = ExactRational::from_f64(0.5);
        let one = ExactRational::one();
        let owner = RootRange::from_mapped(
            RootId::from_index(3),
            zero.clone(),
            one.clone(),
            quarter.clone(),
            half.clone(),
        )
        .unwrap();
        let mut work = Unmetered;

        let mut left = TraceRowsBuilder::new(&mut work).unwrap();
        left.push_composed_row(std::slice::from_ref(&owner), &zero, &quarter, &mut work)
            .unwrap();
        let left = left.finish(&mut work).unwrap();
        let mut middle = TraceRowsBuilder::new(&mut work).unwrap();
        middle
            .push_composed_row(std::slice::from_ref(&owner), &quarter, &half, &mut work)
            .unwrap();
        let middle = middle.finish(&mut work).unwrap();
        let mut right = TraceRowsBuilder::new(&mut work).unwrap();
        right
            .push_composed_row(std::slice::from_ref(&owner), &half, &one, &mut work)
            .unwrap();
        let right = right.finish(&mut work).unwrap();

        assert_eq!(left.owner_count(), 1);
        let left_owner = left.row(0).unwrap().first().unwrap();
        assert_eq!(left_owner.source_start, ExactRational::zero());
        assert_eq!(left_owner.source_end, ExactRational::zero());
        assert_eq!(left_owner.producer_start, ExactRational::one());
        assert_eq!(left_owner.producer_end, ExactRational::one());
        assert_eq!(middle.owner_count(), 1);
        let middle_owner = middle
            .row(0)
            .unwrap()
            .first()
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("middle trace row has no source owner".into())
            })
            .unwrap();
        assert_eq!(middle_owner.source_start, ExactRational::zero());
        assert_eq!(middle_owner.source_end, ExactRational::one());
        assert_eq!(middle_owner.producer_start, ExactRational::zero());
        assert_eq!(middle_owner.producer_end, ExactRational::one());
        assert_eq!(right.owner_count(), 1);
        let right_owner = right.row(0).unwrap().first().unwrap();
        assert_eq!(right_owner.source_start, ExactRational::one());
        assert_eq!(right_owner.source_end, ExactRational::one());
        assert_eq!(right_owner.producer_start, ExactRational::zero());
        assert_eq!(right_owner.producer_end, ExactRational::zero());
    }

    #[test]
    fn reversed_source_and_producer_ranges_keep_partial_composition_direction() {
        let quarter = ExactRational::from_f64(0.25);
        let half = ExactRational::from_f64(0.5);
        let three_quarters = ExactRational::from_f64(0.75);
        let owner = RootRange::from_mapped(
            RootId::from_index(9),
            three_quarters.clone(),
            quarter.clone(),
            three_quarters.clone(),
            quarter.clone(),
        )
        .unwrap();

        assert_eq!(
            owner
                .request_at(&three_quarters)
                .unwrap()
                .ok_or_else(|| GeometryErrorKind::Invalid("reversed range lost its start".into()))
                .unwrap()
                .parameter(),
            &three_quarters
        );
        assert_eq!(
            owner
                .request_at(&quarter)
                .unwrap()
                .ok_or_else(|| GeometryErrorKind::Invalid("reversed range lost its end".into()))
                .unwrap()
                .parameter(),
            &quarter
        );

        let child = owner
            .compose(&ExactRational::zero(), &half)
            .unwrap()
            .ok_or_else(|| GeometryErrorKind::Invalid("partial reversed child is empty".into()))
            .unwrap();
        assert_eq!(child.source_start, quarter);
        assert_eq!(child.source_end, half);
        assert_eq!(child.producer_start, ExactRational::from_f64(0.5));
        assert_eq!(child.producer_end, ExactRational::one());
    }

    #[test]
    fn request_at_join_keeps_both_endpoint_occurrences_before_child_composition() {
        let zero = ExactRational::zero();
        let half = ExactRational::from_f64(0.5);
        let one = ExactRational::one();
        let left = RootRange::from_mapped(
            RootId::from_index(3),
            zero.clone(),
            half.clone(),
            zero.clone(),
            half.clone(),
        )
        .unwrap();
        let right = RootRange::from_mapped(
            RootId::from_index(4),
            half.clone(),
            one.clone(),
            half.clone(),
            one.clone(),
        )
        .unwrap();
        let mut work = Unmetered;
        let left_copy = left.try_clone_with_work(&mut work).unwrap();
        let right_copy = right.try_clone_with_work(&mut work).unwrap();
        let mut rows = TraceRowsBuilder::new(&mut work).unwrap();
        rows.push_row([left_copy, right_copy], &mut work).unwrap();
        let rows = rows.finish(&mut work).unwrap();
        let requests = rows.requests_at(0, &half, &mut work).unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].root(), RootId::from_index(3));
        assert_eq!(requests[1].root(), RootId::from_index(4));
        assert!(requests.iter().all(|request| request.parameter() == &half));

        assert!(left.compose(&zero, &half).unwrap().is_some());
        let right_endpoint = right
            .compose(&zero, &half)
            .unwrap()
            .expect("the child retains the shared source endpoint");
        assert_eq!(right_endpoint.source_start, half);
        assert_eq!(right_endpoint.source_end, half);
        assert_eq!(right_endpoint.producer_start, one);
        assert_eq!(right_endpoint.producer_end, one);
    }

    #[test]
    fn composed_trace_charges_each_parent_range() {
        let mut work = Fuel(8);
        let mut rows = TraceRowsBuilder::new(&mut work).unwrap();
        let parents = [
            RootRange::whole(RootId::from_index(1)),
            RootRange::whole(RootId::from_index(2)),
        ];

        assert!(
            rows.push_composed_row(
                &parents,
                &ExactRational::zero(),
                &ExactRational::one(),
                &mut work,
            )
            .is_err()
        );
    }

    #[test]
    fn finishing_trace_rows_charges_stored_ranges() {
        let mut setup = Unmetered;
        let mut rows = TraceRowsBuilder::new(&mut setup).unwrap();
        rows.push_row(
            [
                RootRange::whole(RootId::from_index(1)),
                RootRange::whole(RootId::from_index(2)),
            ],
            &mut setup,
        )
        .unwrap();
        let mut work = Fuel(1);

        assert!(rows.finish(&mut work).is_err());
    }
}
