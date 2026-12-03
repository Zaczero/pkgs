//! Z/M carry for source-less operation output and source-bound geometric emission.

use std::borrow::{Borrow, Cow};
use std::cell::Cell;

use crate::collections::HashMap;
use crate::error::Result;
use crate::geographic::{ComputedSampleOrdinates, RetainedChartDisplacement};
#[cfg(test)]
use crate::geometry::TopologyDomain;
use crate::geometry::segments::projection::{
    point_segment_distance_and_projection, segment_projection,
};
use crate::geometry::storage::ShapeRow;
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, HasM, HasZ, MOrdinate, ON_SEGMENT_EPSILON,
    OverlayOp, Point, PointKey, Segment, SegmentProjection, Shape, XY, ZOrdinate, axis_pow2_scale,
    interpolate_optional_ordinate, interpolate_subdivision_ordinate, overlay, point_distance,
    point_on_segment, same_point, scaled_residual, sources,
};
use crate::work::{Unmetered, Work};

mod grid_crossing;
mod records;
pub(in crate::geometry) use grid_crossing::GridCrossingKey;
mod trace;
pub(in crate::geometry) use records::{
    OriginalValueId, OriginalValueSite, SourceValue, resolve_original_values,
};
pub(crate) use trace::{
    RequestProvenance, RequestRowId, RequestRowInput, RootCatalog, RootEvaluationContext,
    RootEvaluationStates, RootId, RootRange, RootRequest, RootSourceData,
    SourceParameterUncertainty, TraceRows, TraceRowsBuilder, resolve_request_rows,
    resolve_source_root,
};
#[cfg(test)]
pub(crate) use trace::{
    reset_root_range_mapping_counts, root_range_mapping_counts, root_request_table_builds,
};

pub(crate) type SourceArcMetricAccess<'access, 'metric, M = crate::crs::GeodesicMetric> =
    dyn Fn() -> crate::error::Result<&'metric M> + 'access;

/// Source domain and lazy metric authority for one operation's ordinate emission.
pub(crate) struct SourceArcContext<'access, 'metric, M: ChartMetric = crate::crs::GeodesicMetric> {
    domain: crate::geometry::TopologyDomain,
    metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
}

impl<M: ChartMetric> Copy for SourceArcContext<'_, '_, M> {}

impl<M: ChartMetric> Clone for SourceArcContext<'_, '_, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'access, 'metric, M: ChartMetric> SourceArcContext<'access, 'metric, M> {
    pub(crate) const fn new(
        domain: crate::geometry::TopologyDomain,
        metric_access: Option<&'access SourceArcMetricAccess<'access, 'metric, M>>,
    ) -> Self {
        Self {
            domain,
            metric_access,
        }
    }

    pub(crate) const fn domain(&self) -> crate::geometry::TopologyDomain {
        self.domain
    }

    pub(crate) const fn metric_access(
        &self,
    ) -> Option<&'access SourceArcMetricAccess<'access, 'metric, M>> {
        self.metric_access
    }
}

/// Optional authority to resolve source-root ordinates for one operation's
/// output axes. XY output has no root-capture capability.
pub(crate) struct SourceArcCapture<'access, 'metric, M: ChartMetric = crate::crs::GeodesicMetric> {
    context: Option<SourceArcContext<'access, 'metric, M>>,
}

impl<M: ChartMetric> Copy for SourceArcCapture<'_, '_, M> {}

impl<M: ChartMetric> Clone for SourceArcCapture<'_, '_, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'access, 'metric, M: ChartMetric> SourceArcCapture<'access, 'metric, M> {
    pub(crate) const fn none() -> Self {
        Self { context: None }
    }

    pub(crate) const fn with_context(context: &SourceArcContext<'access, 'metric, M>) -> Self {
        Self {
            context: Some(*context),
        }
    }

    pub(crate) const fn for_output_axes(
        output_axes: CoordinateAxes,
        context: &SourceArcContext<'access, 'metric, M>,
    ) -> Self {
        if output_axes.has_z() || output_axes.has_m() {
            Self::with_context(context)
        } else {
            Self::none()
        }
    }

    pub(crate) const fn context(&self) -> Option<&SourceArcContext<'access, 'metric, M>> {
        self.context.as_ref()
    }
}

impl SourceArcContext<'static, 'static, crate::crs::GeodesicMetric> {
    pub(crate) const fn cartesian() -> Self {
        Self::new(crate::geometry::TopologyDomain::Cartesian, None)
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RootWorkCounters {
    pub(crate) native_chain_entries: usize,
    pub(crate) nearest_source_context_calls: usize,
    pub(crate) source_context_setups: usize,
    pub(crate) source_arc_requests: usize,
    pub(crate) source_arc_resolutions: usize,
    pub(crate) root_requests: usize,
    pub(crate) root_ranges: usize,
    pub(crate) trace_rows_builders: usize,
    pub(crate) request_tables: usize,
    pub(crate) root_catalog_resolutions: usize,
    pub(crate) root_metric_edge_setups: usize,
    pub(crate) root_metric_length_setups: usize,
    pub(crate) source_fraction_evaluations: usize,
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum RootWorkEvent {
    NativeChainEntry,
    NearestSourceContext,
    SourceContextSetup,
    SourceArcRequest,
    SourceArcResolution,
    RootRequest,
    RootRange,
    TraceRowsBuilder,
    RequestTable,
    RootCatalogResolution,
    RootMetricEdgeSetup,
    RootMetricLengthSetup,
    SourceFractionEvaluation,
}

#[cfg(test)]
thread_local! {
    static ROOT_WORK_COUNTERS: Cell<RootWorkCounters> =
        const { Cell::new(RootWorkCounters {
            native_chain_entries: 0,
            nearest_source_context_calls: 0,
            source_context_setups: 0,
            source_arc_requests: 0,
            source_arc_resolutions: 0,
            root_requests: 0,
            root_ranges: 0,
            trace_rows_builders: 0,
            request_tables: 0,
            root_catalog_resolutions: 0,
            root_metric_edge_setups: 0,
            root_metric_length_setups: 0,
            source_fraction_evaluations: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn reset_root_work_counters() {
    ROOT_WORK_COUNTERS.with(|counters| counters.set(RootWorkCounters::default()));
}

#[cfg(test)]
pub(crate) fn root_work_counters() -> RootWorkCounters {
    ROOT_WORK_COUNTERS.with(Cell::get)
}

#[cfg(test)]
pub(crate) fn record_root_work(event: RootWorkEvent) {
    ROOT_WORK_COUNTERS.with(|counters| {
        let mut current = counters.get();
        match event {
            RootWorkEvent::NativeChainEntry => {
                current.native_chain_entries = current.native_chain_entries.wrapping_add(1);
            },
            RootWorkEvent::NearestSourceContext => {
                current.nearest_source_context_calls =
                    current.nearest_source_context_calls.wrapping_add(1);
            },
            RootWorkEvent::SourceContextSetup => {
                current.source_context_setups = current.source_context_setups.wrapping_add(1);
            },
            RootWorkEvent::SourceArcRequest => {
                current.source_arc_requests = current.source_arc_requests.wrapping_add(1);
            },
            RootWorkEvent::SourceArcResolution => {
                current.source_arc_resolutions = current.source_arc_resolutions.wrapping_add(1);
            },
            RootWorkEvent::RootRequest => {
                current.root_requests = current.root_requests.wrapping_add(1);
            },
            RootWorkEvent::RootRange => {
                current.root_ranges = current.root_ranges.wrapping_add(1);
            },
            RootWorkEvent::TraceRowsBuilder => {
                current.trace_rows_builders = current.trace_rows_builders.wrapping_add(1);
            },
            RootWorkEvent::RequestTable => {
                current.request_tables = current.request_tables.wrapping_add(1);
            },
            RootWorkEvent::RootCatalogResolution => {
                current.root_catalog_resolutions = current.root_catalog_resolutions.wrapping_add(1);
            },
            RootWorkEvent::RootMetricEdgeSetup => {
                current.root_metric_edge_setups = current.root_metric_edge_setups.wrapping_add(1);
            },
            RootWorkEvent::RootMetricLengthSetup => {
                current.root_metric_length_setups =
                    current.root_metric_length_setups.wrapping_add(1);
            },
            RootWorkEvent::SourceFractionEvaluation => {
                current.source_fraction_evaluations =
                    current.source_fraction_evaluations.wrapping_add(1);
            },
        }
        counters.set(current);
    });
}

/// Cartesian Z/M lookup for source-preserving operations without exact source
/// parameters. Geographic producers retain and resolve their source occurrences.
pub(super) struct OrdinateSource {
    catalog: sources::SourceCatalog,
    vertices: HashMap<PointKey, Vec<OriginalValueId>>,
    source_edges: Vec<(usize, usize)>,
    /// Cartesian output from snapped overlay kernels can differ slightly from
    /// its exact source intersection.
    tolerance: f64,
}

/// The engine-snap allowance relative to the inputs' coordinate magnitude.
const OVERLAY_SNAP_RELATIVE: f64 = 1.0 / (1_u64 << 28) as f64;

impl OrdinateSource {
    fn new<S: Borrow<Shape>>(inputs: &[S]) -> Result<Self> {
        let axes = inputs.iter().fold(CoordinateAxes::XY, |axes, input| {
            axes.union(Borrow::<Shape>::borrow(input).axes())
        });
        let catalog = sources::SourceCatalog::collect(
            crate::geometry::TopologyDomain::Cartesian,
            inputs
                .iter()
                .map(|input| ShapeRow::Shape(Borrow::<Shape>::borrow(input))),
            axes,
        )?;
        let vertex_count = catalog
            .paths
            .iter()
            .filter(|path| path.weight.is_some())
            .map(sources::SourcePath::vertex_count)
            .fold(0_usize, usize::saturating_add)
            .saturating_add(
                catalog
                    .points
                    .iter()
                    .filter(|point| point.weight.is_some())
                    .count(),
            );
        let mut vertices = crate::collections::try_hash_map()?;
        vertices.reserve(vertex_count);
        for path in &catalog.paths {
            if path.weight.is_none() {
                continue;
            }
            for vertex in 0..path.vertex_count() {
                let point = path.coordinates.point_at(vertex);
                vertices
                    .entry(PointKey::new(point))
                    .or_insert_with(Vec::new)
                    .push(OriginalValueId {
                        record: path.record,
                        site: OriginalValueSite::Vertex(vertex),
                    });
            }
        }
        for point in &catalog.points {
            if point.weight.is_some() {
                vertices
                    .entry(PointKey::new(point.point))
                    .or_insert_with(Vec::new)
                    .push(OriginalValueId {
                        record: point.record,
                        site: OriginalValueSite::Vertex(point.vertex),
                    });
            }
        }
        let mut source_edges = Vec::with_capacity(catalog.edge_count());
        for (source, _, [start, end]) in catalog.source_edges() {
            if start.z().is_some() || end.z().is_some() || start.m().is_some() || end.m().is_some()
            {
                let (path, _) = catalog
                    .original_edge_path(source)
                    .expect("source edge belongs to a captured path");
                source_edges.push((source, path));
            }
        }
        Ok(Self {
            catalog,
            vertices,
            source_edges,
            tolerance: ordinate_tolerance(inputs),
        })
    }

    fn build_direct<S: Borrow<Shape>>(
        inputs: &[S],
        context: &SourceArcContext<'_, '_>,
    ) -> Result<Self> {
        if context.domain().is_geographic() {
            return Err(GeometryErrorKind::Invalid(
                "geographic ordinate carry requires retained source occurrences".into(),
            )
            .into());
        }
        Self::new(inputs)
    }

    /// Resolve original records and source-edge projections once for this output site.
    fn resolve(&self, point: Point, axes: CoordinateAxes) -> Result<(Option<f64>, Option<f64>)> {
        let key = PointKey::new(point);
        let mut values = self
            .vertices
            .get(&key)
            .into_iter()
            .flatten()
            .map(|&id| {
                self.catalog
                    .original_vertex_value(id)
                    .expect("source vertex index belongs to the catalog")
            })
            .collect::<Vec<_>>();
        let source_vertex = !values.is_empty();

        let mut interior = Vec::new();
        let mut incident = false;
        for &(source, path) in &self.source_edges {
            let source_path = self
                .catalog
                .paths
                .get(path)
                .expect("source edge path index belongs to the catalog");
            let [start, end] = source_path.edge_points(source);
            incident |= point_on_segment(point.xy(), start.xy(), end.xy());
            let pad = self.tolerance;
            let segment_pad = ON_SEGMENT_EPSILON * point_distance(start, end);
            let min_x = start.x.min(end.x) - segment_pad;
            let max_x = start.x.max(end.x) + segment_pad;
            let min_y = start.y.min(end.y) - segment_pad;
            let max_y = start.y.max(end.y) + segment_pad;
            let resolved = if point.x < min_x - pad
                || point.x > max_x + pad
                || point.y < min_y - pad
                || point.y > max_y + pad
            {
                None
            } else {
                segment_ordinate_at(start, end, point, self.tolerance)?
            };
            if let Some((source_z, source_m)) = resolved
                && !same_point(start, point)
                && !same_point(end, point)
            {
                interior.push(SourceValue {
                    id: OriginalValueId {
                        record: source_path.record,
                        site: OriginalValueSite::Interior { source },
                    },
                    z: source_z,
                    m: source_m,
                });
            }
        }
        // A stored record wins over a merely nearby segment, but exact
        // incidence still lets other contributing edges supply samples.
        if !source_vertex || incident {
            values.extend(interior);
        }
        let (z, m) = resolve_original_values(&mut values, axes, |record| {
            self.catalog.original_record_weight(record)
        })?;
        Ok((z.0, m.0))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::geometry) enum AxisValue {
    /// No source has contributed this ordinate.
    #[default]
    Unseen,
    /// Every contribution has this exact binary64 spelling.
    Agreed(f64),
    /// Distinct source spellings prevent publication of an ordinate.
    Conflict,
}

impl AxisValue {
    pub(in crate::geometry) const fn observe(&mut self, candidate: Option<f64>) {
        let Some(candidate) = candidate else {
            return;
        };
        match *self {
            Self::Unseen => *self = Self::Agreed(candidate),
            Self::Agreed(value) if value.to_bits() == candidate.to_bits() => {},
            Self::Agreed(_) => *self = Self::Conflict,
            Self::Conflict => {},
        }
    }

    pub(in crate::geometry) const fn value(self) -> Option<f64> {
        match self {
            Self::Agreed(value) => Some(value),
            Self::Unseen | Self::Conflict => None,
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct NodeOrdinates {
    pub(in crate::geometry) z: AxisValue,
    pub(in crate::geometry) m: AxisValue,
}

impl NodeOrdinates {
    pub(crate) const fn z_value(self) -> Option<f64> {
        self.z.value()
    }

    pub(crate) const fn m_value(self) -> Option<f64> {
        self.m.value()
    }
}

/// The original curve stays separate from the lazy source-ellipsoid authority.
pub(in crate::geometry) enum SourceArcCurve {
    Chart {
        frame: crate::geographic::GeographicFrame,
        longitude: RetainedChartDisplacement,
    },
    Spherical {
        frame: crate::geographic::GeographicFrame,
    },
}

/// An admitted attribute request on an original geographic source curve.
pub(in crate::geometry) enum SourceArcRequest<'a> {
    NoOrdinates,
    Endpoint {
        point: Point,
        axes: CoordinateAxes,
    },
    Edge {
        source: &'a [Point; 2],
        curve: SourceArcCurve,
        parameter: &'a ExactRational,
        axes: CoordinateAxes,
    },
}

/// Whether endpoint parameters identify original records or evaluated edges.
#[derive(Clone, Copy)]
enum SourceArcSelection {
    LiteralEndpoints,
    Evaluated,
}

/// Derived chart geometry for one original root. The owner supplies the keyed
/// slot; exact-request fractions remain beside their `(root, parameter)` rows.
/// Cached totals are physical metre lengths for ordinary nonmeridian requests;
/// meridian carry instead evaluates the original dimensionless latitude profile.
#[derive(Clone, Copy, Default)]
pub(crate) struct RootMetricState {
    edge: Option<crate::crs::ChartEdge>,
    total_length: Option<f64>,
}

impl RootMetricState {
    pub(crate) const fn from_admitted_edge(
        edge: &crate::crs::ChartEdge,
        total_length: Option<f64>,
    ) -> Self {
        Self {
            edge: Some(*edge),
            total_length,
        }
    }
}

/// One exact source request's interpolation weight and its numerical anchor.
///
/// A small end-relative weight must not be stored as `1 - weight`: that can
/// discard a source field that remains representable after interpolation.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SourceFraction {
    /// Rounded arclength fraction measured from the original start.
    FromStart(f64),
    /// Rounded arclength fraction measured from the original end.
    FromEnd(f64),
    /// Retain the original parameter and numerical mean-speed ratio when their
    /// product has no useful binary64 scale. This preserves interpolation range,
    /// not an exact-real arclength guarantee.
    ExactParameter { ratio: f64, from_end: bool },
}

/// One evaluated source measure and its additional absolute M-unit allowance.
///
/// This excludes the adjacent-binary64 resolution interval applied by the
/// recipient resolver. The allowance is practical rather than certified.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EvaluatedSourceMeasure {
    pub(crate) value: f64,
    /// Additional M-unit error, or infinity when the evaluator cannot qualify
    /// this candidate. An infinite allowance must not establish agreement.
    pub(crate) absolute_allowance: f64,
}

impl EvaluatedSourceMeasure {
    pub(crate) const fn exact(value: f64) -> Self {
        Self {
            value,
            absolute_allowance: 0.0,
        }
    }

    pub(crate) const fn unqualified(value: f64) -> Self {
        Self {
            value,
            absolute_allowance: f64::INFINITY,
        }
    }
}

impl SourceFraction {
    fn near_endpoint_parameter(
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(f64, bool)> {
        let rounded = parameter.round_with_work(work)?;
        Ok(if rounded > 0.5 {
            (
                ExactRational::one()
                    .try_subtract_with_work(parameter, work)?
                    .round_with_work(work)?,
                true,
            )
        } else {
            (rounded, false)
        })
    }

    fn parallel(parameter: &ExactRational, work: &mut impl Work) -> Result<Self> {
        let (weight, from_end) = Self::near_endpoint_parameter(parameter, work)?;
        let exact_weight = if from_end {
            Cow::Owned(ExactRational::one().try_subtract_with_work(parameter, work)?)
        } else {
            Cow::Borrowed(parameter)
        };
        // A constructed fraction can carry information even when it rounds to
        // an ordinary midpoint: opposite large fields can cancel there. Preserve
        // that lineage until the source value, not its parameter, is narrowed.
        Ok(
            if weight < f64::MIN_POSITIVE
                || !exact_weight.try_eq_with_work(&ExactRational::from_f64(weight), work)?
            {
                Self::ExactParameter {
                    ratio: 1.0,
                    from_end,
                }
            } else if from_end {
                Self::FromEnd(weight)
            } else {
                Self::FromStart(weight)
            },
        )
    }

    #[expect(
        clippy::float_cmp,
        reason = "constant finite source fields retain their original signed-zero spelling"
    )]
    fn ordinate_values(
        self,
        start: Point,
        end: Point,
        axes: CoordinateAxes,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(ZOrdinate, MOrdinate)> {
        match self {
            Self::FromStart(weight) => {
                Ok(source_ordinate_values_at_fraction(start, end, axes, weight))
            },
            Self::FromEnd(weight) => {
                let interpolate = |start: Option<f64>, end: Option<f64>| match (start, end) {
                    (Some(start), Some(end)) if start == end => Some(start),
                    (start, end) => interpolate_optional_ordinate(end, start, weight),
                };
                Ok((
                    ZOrdinate(if axes.has_z() {
                        interpolate(start.z(), end.z())
                    } else {
                        None
                    }),
                    MOrdinate(if axes.has_m() {
                        interpolate(start.m(), end.m())
                    } else {
                        None
                    }),
                ))
            },
            Self::ExactParameter { ratio, from_end } => {
                let relative = if from_end {
                    ExactRational::one().try_subtract_with_work(parameter, work)?
                } else {
                    parameter.try_clone_with_work(work)?
                };
                let weight =
                    relative.try_product_with_work(&ExactRational::from_f64(ratio), work)?;
                let mut interpolate =
                    |start: Option<f64>, end: Option<f64>| -> Result<Option<f64>> {
                        let (Some(start), Some(end)) = (start, end) else {
                            return Ok(None);
                        };
                        // Constant fields retain their spelling and avoid losing
                        // equal subnormals through separate convex products.
                        if start == end {
                            return Ok(Some(start));
                        }
                        let (start, end) = if from_end { (end, start) } else { (start, end) };
                        let start = ExactRational::from_f64(start);
                        let delta =
                            ExactRational::from_f64(end).try_subtract_with_work(&start, work)?;
                        let contribution = delta.try_product_with_work(&weight, work)?;
                        Ok(Some(
                            start
                                .try_add_with_work(&contribution, work)?
                                .round_with_work(work)?,
                        ))
                    };
                let z = if axes.has_z() {
                    interpolate(start.z(), end.z())?
                } else {
                    None
                };
                let m = if axes.has_m() {
                    interpolate(start.m(), end.m())?
                } else {
                    None
                };
                Ok((ZOrdinate(z), MOrdinate(m)))
            },
        }
    }
}

fn rational_distance(
    left: &ExactRational,
    right: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactRational> {
    if left.try_cmp_with_work(right, work)?.is_ge() {
        left.try_subtract_with_work(right, work)
    } else {
        right.try_subtract_with_work(left, work)
    }
}

fn admit_parameter_radius(parameter_radius: f64) -> Result<()> {
    if parameter_radius.is_finite() && parameter_radius >= 0.0 {
        Ok(())
    } else {
        Err(GeometryErrorKind::Invalid(
            "source parameter uncertainty must be finite and non-negative".into(),
        )
        .into())
    }
}

/// Evaluate one M field with a practical absolute allowance in M units.
///
/// `parameter_radius` is an absolute uncertainty in the original normalized
/// source parameter, supplied by the operation that selected or projected it.
/// Exact retained parameters use zero. An infinite returned allowance means
/// the evaluator could not qualify the candidate and must not prove agreement.
// Zero evaluator error and zero parameter radius select exact paths.
fn measure_with_accuracy<W: Work>(
    fraction: SourceFraction,
    parameter: &ExactRational,
    parameter_radius: f64,
    start: Point,
    end: Point,
    mut estimate_ratio: impl FnMut(f64, bool, &mut W) -> Result<crate::geometry::MetricEstimate>,
    work: &mut W,
) -> Result<Option<EvaluatedSourceMeasure>> {
    let Some(value) = fraction
        .ordinate_values(start, end, CoordinateAxes::XYM, parameter, work)?
        .1
        .0
    else {
        return Ok(None);
    };
    let (rounded, from_end) = SourceFraction::near_endpoint_parameter(parameter, work)?;
    let relative = if from_end {
        ExactRational::one().try_subtract_with_work(parameter, work)?
    } else {
        parameter.try_clone_with_work(work)?
    };
    let estimate = estimate_ratio(rounded, from_end, work)?;
    if !estimate.value.is_finite() || !estimate.absolute_error.is_finite() {
        return Ok(Some(EvaluatedSourceMeasure {
            value,
            absolute_allowance: f64::INFINITY,
        }));
    }
    let mut ratio_error = estimate.absolute_error;
    if estimate.absolute_error != 0.0 {
        for probe in [rounded.next_down().max(0.0), rounded.next_up().min(1.0)] {
            let neighbor = estimate_ratio(probe, from_end, work)?;
            if !neighbor.value.is_finite() || !neighbor.absolute_error.is_finite() {
                return Ok(Some(EvaluatedSourceMeasure {
                    value,
                    absolute_allowance: f64::INFINITY,
                }));
            }
            ratio_error = ratio_error.max(
                (neighbor.value - estimate.value).abs()
                    + neighbor.absolute_error
                    + estimate.absolute_error,
            );
        }
    }
    if !ratio_error.is_finite() {
        return Ok(Some(EvaluatedSourceMeasure {
            value,
            absolute_allowance: f64::INFINITY,
        }));
    }
    let estimated_weight =
        relative.try_product_with_work(&ExactRational::from_f64(estimate.value), work)?;
    let actual_weight =
        match fraction {
            SourceFraction::FromStart(weight) if from_end => ExactRational::one()
                .try_subtract_with_work(&ExactRational::from_f64(weight), work)?,
            SourceFraction::FromEnd(weight) if !from_end => ExactRational::one()
                .try_subtract_with_work(&ExactRational::from_f64(weight), work)?,
            SourceFraction::FromStart(weight) | SourceFraction::FromEnd(weight) => {
                ExactRational::from_f64(weight)
            },
            SourceFraction::ExactParameter {
                ratio,
                from_end: source_from_end,
            } => {
                let source_relative = if source_from_end == from_end {
                    relative.try_clone_with_work(work)?
                } else {
                    ExactRational::one().try_subtract_with_work(&relative, work)?
                };
                let weight =
                    source_relative.try_product_with_work(&ExactRational::from_f64(ratio), work)?;
                if source_from_end == from_end {
                    weight
                } else {
                    ExactRational::one().try_subtract_with_work(&weight, work)?
                }
            },
        };
    let mut fraction_error = rational_distance(&actual_weight, &estimated_weight, work)?
        .try_add_with_work(
            &relative.try_product_with_work(&ExactRational::from_f64(ratio_error), work)?,
            work,
        )?;
    if parameter_radius > 0.0 {
        let mut parameter_error = ExactRational::zero();
        for probe in [
            (rounded - parameter_radius).next_down().max(0.0),
            (rounded + parameter_radius).next_up().min(1.0),
        ] {
            let boundary = estimate_ratio(probe, from_end, work)?;
            if !boundary.value.is_finite() || !boundary.absolute_error.is_finite() {
                return Ok(Some(EvaluatedSourceMeasure {
                    value,
                    absolute_allowance: f64::INFINITY,
                }));
            }
            let boundary_parameter = ExactRational::from_f64(probe);
            let boundary_weight = boundary_parameter
                .try_product_with_work(&ExactRational::from_f64(boundary.value), work)?;
            let distance = rational_distance(&boundary_weight, &estimated_weight, work)?
                .try_add_with_work(
                    &boundary_parameter.try_product_with_work(
                        &ExactRational::from_f64(boundary.absolute_error),
                        work,
                    )?,
                    work,
                )?;
            if distance.try_cmp_with_work(&parameter_error, work)?.is_gt() {
                parameter_error = distance;
            }
        }
        fraction_error = fraction_error.try_add_with_work(&parameter_error, work)?;
    }
    let (Some(start_m), Some(end_m)) = (start.m(), end.m()) else {
        return Ok(None);
    };
    let (anchor, other) = if from_end {
        (end_m, start_m)
    } else {
        (start_m, end_m)
    };
    let anchor = ExactRational::from_f64(anchor);
    let other = ExactRational::from_f64(other);
    let range = rational_distance(&anchor, &other, work)?;
    let signed_delta = other.try_subtract_with_work(&anchor, work)?;
    let exact_value = anchor.try_add_with_work(
        &signed_delta.try_product_with_work(&actual_weight, work)?,
        work,
    )?;
    let arithmetic_error = rational_distance(&exact_value, &ExactRational::from_f64(value), work)?;
    let allowance = range
        .try_product_with_work(&fraction_error, work)?
        .try_add_with_work(&arithmetic_error, work)?;
    let rounded_allowance = match allowance.round_with_work(work) {
        Ok(result) if allowance.is_zero() => result,
        Ok(result) => result.next_up(),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ExactCoordinateOutOfRange)
            ) =>
        {
            f64::INFINITY
        },
        Err(error) => return Err(error),
    };
    Ok(Some(EvaluatedSourceMeasure {
        value,
        absolute_allowance: rounded_allowance,
    }))
}

/// Evaluate an affine source measure and its M-unit error allowance.
///
/// `parameter_radius` is uncertainty in the normalized source parameter;
/// pass zero for an exact retained parameter. The result includes the actual
/// rounding discrepancy of the returned ordinate, including cancellation.
pub(in crate::geometry) fn affine_source_measure_estimate<W: Work>(
    source: &[Point; 2],
    parameter: &ExactRational,
    parameter_radius: f64,
    work: &mut W,
) -> Result<Option<EvaluatedSourceMeasure>> {
    admit_parameter_radius(parameter_radius)?;
    let fraction = SourceFraction::parallel(parameter, work)?;
    measure_with_accuracy(
        fraction,
        parameter,
        parameter_radius,
        source[0],
        source[1],
        |_value, _from_end, _work| {
            Ok(crate::geometry::MetricEstimate {
                value: 1.0,
                absolute_error: 0.0,
            })
        },
        work,
    )
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SourceArcActivity {
    pub(crate) request_constructions: usize,
    pub(crate) root_resolutions: usize,
    pub(crate) root_request_tables: usize,
    pub(crate) trace_row_tables: usize,
}

#[cfg(test)]
thread_local! {
    static SOURCE_ARC_ACTIVITY: Cell<SourceArcActivity> =
        const { Cell::new(SourceArcActivity {
            request_constructions: 0,
            root_resolutions: 0,
            root_request_tables: 0,
            trace_row_tables: 0,
        }) };
}

#[cfg(test)]
fn update_source_arc_activity(update: impl FnOnce(&mut SourceArcActivity)) {
    SOURCE_ARC_ACTIVITY.with(|activity| {
        let mut current = activity.get();
        update(&mut current);
        activity.set(current);
    });
}

#[cfg(test)]
pub(crate) fn take_source_arc_activity() -> SourceArcActivity {
    SOURCE_ARC_ACTIVITY.with(|activity| activity.replace(SourceArcActivity::default()))
}

#[cfg(test)]
pub(crate) fn record_source_arc_request() {
    update_source_arc_activity(|activity| {
        activity.request_constructions = activity.request_constructions.wrapping_add(1);
    });
}

#[cfg(test)]
pub(crate) fn record_source_root_resolution() {
    update_source_arc_activity(|activity| {
        activity.root_resolutions = activity.root_resolutions.wrapping_add(1);
    });
}

#[cfg(test)]
pub(crate) fn record_source_root_request_table() {
    update_source_arc_activity(|activity| {
        activity.root_request_tables = activity.root_request_tables.wrapping_add(1);
    });
}

#[cfg(test)]
pub(crate) fn record_source_trace_row_table() {
    update_source_arc_activity(|activity| {
        activity.trace_row_tables = activity.trace_row_tables.wrapping_add(1);
    });
}

#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct SourceArcObservation {
    pub(crate) source: [Point; 2],
    pub(crate) parameter: f64,
    pub(crate) z: Option<f64>,
    pub(crate) m: Option<f64>,
}

#[cfg(test)]
thread_local! {
    static SOURCE_ARC_OBSERVATIONS: std::cell::RefCell<Vec<SourceArcObservation>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
pub(crate) fn take_source_arc_observations() -> Vec<SourceArcObservation> {
    SOURCE_ARC_OBSERVATIONS.with(|observations| std::mem::take(&mut *observations.borrow_mut()))
}

impl<'a> SourceArcRequest<'a> {
    /// The frame is the original root's frame, not the resolved metric's frame.
    pub(in crate::geometry) fn new(
        source_frame: crate::geographic::GeographicFrame,
        source: &'a [Point; 2],
        axes: CoordinateAxes,
        chart_parameter: &'a ExactRational,
        longitude: impl FnOnce() -> crate::error::Result<RetainedChartDisplacement>,
    ) -> crate::error::Result<Self> {
        Self::with_curve(
            source,
            axes,
            chart_parameter,
            SourceArcSelection::LiteralEndpoints,
            || {
                Ok(SourceArcCurve::Chart {
                    frame: source_frame,
                    longitude: longitude()?,
                })
            },
        )
    }

    /// Request attributes at an original angular parameter, before XY publication.
    pub(in crate::geometry) fn spherical(
        source_frame: crate::geographic::GeographicFrame,
        source: &'a [Point; 2],
        axes: CoordinateAxes,
        parameter: &'a ExactRational,
    ) -> crate::error::Result<Self> {
        Self::with_curve(
            source,
            axes,
            parameter,
            SourceArcSelection::LiteralEndpoints,
            || {
                Ok(SourceArcCurve::Spherical {
                    frame: source_frame,
                })
            },
        )
    }

    /// Request an evaluated edge value, retaining the edge at either endpoint.
    ///
    /// This is for generated parameters, including projections that round or
    /// clamp to zero or one. It does not turn such a candidate into an original
    /// literal record. The caller owns parameter uncertainty and identity.
    pub(in crate::geometry) fn evaluated(
        source: &'a [Point; 2],
        axes: CoordinateAxes,
        parameter: &'a ExactRational,
        curve: impl FnOnce() -> crate::error::Result<SourceArcCurve>,
    ) -> crate::error::Result<Self> {
        Self::with_curve(
            source,
            axes,
            parameter,
            SourceArcSelection::Evaluated,
            curve,
        )
    }

    fn with_curve(
        source: &'a [Point; 2],
        axes: CoordinateAxes,
        parameter: &'a ExactRational,
        selection: SourceArcSelection,
        curve: impl FnOnce() -> crate::error::Result<SourceArcCurve>,
    ) -> crate::error::Result<Self> {
        #[cfg(test)]
        record_root_work(RootWorkEvent::SourceArcRequest);
        #[cfg(test)]
        record_source_arc_request();
        if !axes.has_z() && !axes.has_m() {
            return Ok(Self::NoOrdinates);
        }
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        if parameter.try_cmp(&zero)?.is_lt() || parameter.try_cmp(&one)?.is_gt() {
            return Err(GeometryErrorKind::Invalid(
                "source parameter is outside the retained edge".into(),
            )
            .into());
        }
        if matches!(selection, SourceArcSelection::LiteralEndpoints) && parameter.is_zero() {
            return Ok(Self::Endpoint {
                point: source[0],
                axes,
            });
        }
        if matches!(selection, SourceArcSelection::LiteralEndpoints) && parameter.is_one() {
            return Ok(Self::Endpoint {
                point: source[1],
                axes,
            });
        }
        let eligible_axes = CoordinateAxes::new(
            HasZ(axes.has_z() && source[0].z().is_some() && source[1].z().is_some()),
            HasM(axes.has_m() && source[0].m().is_some() && source[1].m().is_some()),
        );
        if !eligible_axes.has_z() && !eligible_axes.has_m() {
            return Ok(Self::NoOrdinates);
        }
        Ok(Self::Edge {
            source,
            curve: curve()?,
            parameter,
            axes: eligible_axes,
        })
    }
}

/// Evaluate available attributes at an original geographic curve parameter.
///
/// The caller owns the root-keyed chart state and exact-request fraction slot.
/// Eligible edge requests resolve source metric authority before consulting
/// a cached fraction. Curve interpretation comes from the request, independently
/// of that metric authority.
pub(crate) fn source_arc_ordinates<'m, M: ChartMetric + 'm>(
    request: &SourceArcRequest<'_>,
    metric: impl FnOnce() -> crate::error::Result<&'m M>,
    state: &mut RootMetricState,
    fraction: &mut Option<SourceFraction>,
    work: &mut impl Work,
) -> crate::error::Result<NodeOrdinates> {
    #[cfg(test)]
    record_root_work(RootWorkEvent::SourceArcResolution);
    match request {
        SourceArcRequest::NoOrdinates => Ok(NodeOrdinates::default()),
        SourceArcRequest::Endpoint { point, axes } => Ok(node_ordinates_at(*point, *axes)),
        SourceArcRequest::Edge {
            source,
            curve,
            parameter: source_parameter,
            axes,
        } => {
            let metric = metric()?;
            let [start, end] = **source;
            let mut ordinates = NodeOrdinates::default();
            let value = source_arc_fraction(
                metric,
                source,
                curve,
                source_parameter,
                state,
                fraction,
                work,
            )?;
            if let Some(value) = value {
                let (z, m) = value.ordinate_values(start, end, *axes, source_parameter, work)?;
                ordinates.z.observe(z.0);
                ordinates.m.observe(m.0);
            } else {
                if axes.has_z() {
                    ordinates.z.observe(start.z());
                    ordinates.z.observe(end.z());
                }
                if axes.has_m() {
                    ordinates.m.observe(start.m());
                    ordinates.m.observe(end.m());
                }
            }
            #[cfg(test)]
            SOURCE_ARC_OBSERVATIONS.with(|observations| {
                observations.borrow_mut().push(SourceArcObservation {
                    source: [start, end],
                    parameter: source_parameter
                        .round()
                        .expect("source request parameters stay in the unit interval"),
                    z: ordinates.z.value(),
                    m: ordinates.m.value(),
                });
            });
            Ok(ordinates)
        },
    }
}

/// Evaluate an original source's M and additional numerical allowance.
///
/// `parameter_radius` is the source-parameter uncertainty supplied by the
/// producer; zero means the retained parameter is exact. The existing
/// `fraction` and `state` slots belong to this original request and root.
/// A stationary physical arc has no interpolated M, except when its source
/// field is constant; location-only coalescing retains endpoint records separately.
/// Literal endpoint requests carry no edge, so a nonzero radius is unqualified.
/// Generated endpoint projections must use [`SourceArcRequest::evaluated`].
#[expect(
    clippy::float_cmp,
    reason = "zero uncertainty and equal stored measures select exact paths"
)]
pub(in crate::geometry) fn source_arc_measure_estimate<'m, M: ChartMetric + 'm, W: Work>(
    request: &SourceArcRequest<'_>,
    metric: impl FnOnce() -> Result<&'m M>,
    state: &mut RootMetricState,
    fraction: &mut Option<SourceFraction>,
    parameter_radius: f64,
    work: &mut W,
) -> Result<Option<EvaluatedSourceMeasure>> {
    admit_parameter_radius(parameter_radius)?;
    let SourceArcRequest::Edge {
        source,
        curve,
        parameter,
        axes,
    } = request
    else {
        return Ok(match request {
            SourceArcRequest::Endpoint { point, axes } if axes.has_m() => {
                point.m().map(|value| EvaluatedSourceMeasure {
                    value,
                    absolute_allowance: if parameter_radius == 0.0 {
                        0.0
                    } else {
                        f64::INFINITY
                    },
                })
            },
            SourceArcRequest::NoOrdinates | SourceArcRequest::Endpoint { .. } => None,
            SourceArcRequest::Edge { .. } => unreachable!("handled by the enclosing match"),
        });
    };
    if !axes.has_m() {
        return Ok(None);
    }
    let metric = metric()?;
    let selected = source_arc_fraction(metric, source, curve, parameter, state, fraction, work)?;
    let [start, end] = **source;
    if let (Some(start_m), Some(end_m)) = (start.m(), end.m())
        && start_m == end_m
    {
        return Ok(Some(EvaluatedSourceMeasure {
            value: start_m,
            absolute_allowance: 0.0,
        }));
    }
    let Some(selected) = selected else {
        return Ok(None);
    };
    match curve {
        SourceArcCurve::Chart { frame, longitude } => {
            let edge = if let Some(edge) = state.edge {
                edge
            } else {
                work.charge_into_error(1)?;
                let edge = crate::crs::ChartEdge::from_retained(start, end, *frame, *longitude)?;
                state.edge = Some(edge);
                edge
            };
            measure_with_accuracy(
                selected,
                parameter,
                parameter_radius,
                start,
                end,
                |value, from_end, work| {
                    if from_end {
                        metric.chart_edge_arclength_ratio_estimate_with_work::<true, _>(
                            &edge, value, work,
                        )
                    } else {
                        metric.chart_edge_arclength_ratio_estimate_with_work::<false, _>(
                            &edge, value, work,
                        )
                    }
                },
                work,
            )
        },
        SourceArcCurve::Spherical { frame } => {
            work.charge_into_error(1)?;
            let Some(arc) =
                crate::geographic::NormalArc::from_admitted_with_work(*frame, source, work)?
            else {
                return Ok(None);
            };
            measure_with_accuracy(
                selected,
                parameter,
                parameter_radius,
                start,
                end,
                |value, from_end, work| {
                    metric.normal_arc_arclength_ratio_estimate(&arc, value, from_end, work)
                },
                work,
            )
        },
    }
}

fn source_arc_fraction(
    metric: &impl ChartMetric,
    source: &[Point; 2],
    curve: &SourceArcCurve,
    parameter: &ExactRational,
    state: &mut RootMetricState,
    fraction: &mut Option<SourceFraction>,
    work: &mut impl Work,
) -> Result<Option<SourceFraction>> {
    if let Some(selected) = *fraction {
        return Ok(Some(selected));
    }
    #[cfg(test)]
    record_root_work(RootWorkEvent::SourceFractionEvaluation);
    let selected = match curve {
        SourceArcCurve::Chart { frame, longitude } => {
            chart_source_fraction(metric, *frame, source, *longitude, parameter, state, work)?
        },
        SourceArcCurve::Spherical { frame } => {
            spherical_source_fraction(metric, *frame, source, parameter, work)?
        },
    };
    *fraction = selected;
    Ok(selected)
}

/// Convert a retained chart parameter to its source-surface length weight.
///
/// Only chart roots use the reusable edge and whole-length state. A constant
/// path has no arclength parameter; its endpoint records remain separate.
fn chart_source_fraction(
    metric: &impl ChartMetric,
    frame: crate::geographic::GeographicFrame,
    source: &[Point; 2],
    longitude: RetainedChartDisplacement,
    source_parameter: &ExactRational,
    state: &mut RootMetricState,
    work: &mut impl Work,
) -> crate::error::Result<Option<SourceFraction>> {
    let edge = if let Some(edge) = state.edge {
        edge
    } else {
        work.charge_into_error(1)?;
        let [start, end] = *source;
        let edge = crate::crs::ChartEdge::from_retained(start, end, frame, longitude)?;
        state.edge = Some(edge);
        #[cfg(test)]
        record_root_work(RootWorkEvent::RootMetricEdgeSetup);
        edge
    };
    if edge.is_degenerate() {
        return Ok(None);
    }
    if edge.is_parallel() {
        // Constant speed makes the normalized weight independent of physical
        // length, ellipsoid scale and retained longitude turn count.
        return SourceFraction::parallel(source_parameter, work).map(Some);
    }
    let (parameter, from_end) = SourceFraction::near_endpoint_parameter(source_parameter, work)?;
    if parameter < f64::MIN_POSITIVE {
        // Evaluate the limiting speed ratio without first rounding the source
        // interval or multiplying it into a physical length. The exact tiny
        // parameter remains available for attribute multiplication.
        let ratio = if from_end {
            metric.chart_edge_arclength_ratio_with_work::<true, _>(&edge, 0.0, work)?
        } else {
            metric.chart_edge_arclength_ratio_with_work::<false, _>(&edge, 0.0, work)?
        };
        return Ok(Some(SourceFraction::ExactParameter { ratio, from_end }));
    }
    if !edge.is_meridian() && parameter > 0.0 && parameter < 1.0 && state.total_length.is_none() {
        state.total_length = Some(metric.chart_edge_length_with_work(&edge, work)?);
        #[cfg(test)]
        record_root_work(RootWorkEvent::RootMetricLengthSetup);
    }
    let weight = if from_end {
        metric.chart_edge_arclength_fraction_with_work::<true, _>(
            &edge,
            parameter,
            state.total_length,
            work,
        )?
    } else {
        metric.chart_edge_arclength_fraction_with_work::<false, _>(
            &edge,
            parameter,
            state.total_length,
            work,
        )?
    };
    Ok(Some(if weight < f64::MIN_POSITIVE {
        // A representable parameter can still have a subnormal length weight.
        // Recover the ratio before that rounding reaches the source attributes.
        let ratio = if from_end {
            metric.chart_edge_arclength_ratio_with_work::<true, _>(&edge, parameter, work)?
        } else {
            metric.chart_edge_arclength_ratio_with_work::<false, _>(&edge, parameter, work)?
        };
        SourceFraction::ExactParameter { ratio, from_end }
    } else if from_end {
        SourceFraction::FromEnd(weight)
    } else {
        SourceFraction::FromStart(weight)
    }))
}

/// Convert an original normal-arc parameter to its source-surface length weight.
fn spherical_source_fraction(
    metric: &impl ChartMetric,
    frame: crate::geographic::GeographicFrame,
    source: &[Point; 2],
    parameter: &ExactRational,
    work: &mut impl Work,
) -> crate::error::Result<Option<SourceFraction>> {
    work.charge_into_error(1)?;
    let Some(arc) = crate::geographic::NormalArc::from_admitted_with_work(frame, source, work)?
    else {
        return Ok(None);
    };
    let (relative, from_end) = SourceFraction::near_endpoint_parameter(parameter, work)?;
    let ratio = metric.normal_arc_arclength_ratio_with_work(&arc, relative, from_end, work)?;
    let weight = relative * ratio;
    Ok(Some(if weight < f64::MIN_POSITIVE {
        SourceFraction::ExactParameter { ratio, from_end }
    } else if from_end {
        SourceFraction::FromEnd(weight)
    } else {
        SourceFraction::FromStart(weight)
    }))
}

/// Carry ordinates at a publisher sample on one retained Native chart edge.
///
/// The publisher owns X and supplies the original edge parameter. Y stays
/// linear in that chart parameter; eligible Z/M follow the edge's ellipsoidal
/// arclength. `RootMetricState` is scoped by the caller to this edge root;
/// this one-shot sample adapter owns one local fraction slot.
pub(crate) fn computed_native_sample_ordinates<'m, M: ChartMetric + 'm>(
    source_frame: crate::geographic::GeographicFrame,
    source: &[Point; 2],
    longitude: RetainedChartDisplacement,
    parameter: f64,
    axes: CoordinateAxes,
    metric_access: Option<&SourceArcMetricAccess<'_, 'm, M>>,
    state: &mut RootMetricState,
    work: &mut impl Work,
) -> crate::error::Result<ComputedSampleOrdinates> {
    let chart_parameter = ExactRational::from_f64(parameter);
    let mut fraction = None;
    let ordinates = resolve_source_root(
        source_frame,
        source,
        longitude,
        &chart_parameter,
        axes,
        metric_access,
        state,
        &mut fraction,
        work,
    )?;
    let [start, end] = *source;
    Ok(ComputedSampleOrdinates {
        y: interpolate_subdivision_ordinate(start.y, end.y, parameter),
        z: ZOrdinate(ordinates.z.value()),
        m: MOrdinate(ordinates.m.value()),
    })
}

/// Standalone ordinary resolution owns one fresh root/request slot and delegates
/// to the same numerical path with `Unmetered`.
#[cfg(test)]
pub(in crate::geometry) fn source_arc_ordinates_unmetered<'m, M: ChartMetric + 'm>(
    request: &SourceArcRequest<'_>,
    metric: impl FnOnce() -> crate::error::Result<&'m M>,
) -> crate::error::Result<NodeOrdinates> {
    let mut state = RootMetricState::default();
    let mut fraction = None;
    let mut work = Unmetered;
    source_arc_ordinates(request, metric, &mut state, &mut fraction, &mut work)
}

fn node_ordinates_at(point: Point, axes: CoordinateAxes) -> NodeOrdinates {
    let mut ordinates = NodeOrdinates::default();
    if axes.has_z() {
        ordinates.z.observe(point.z());
    }
    if axes.has_m() {
        ordinates.m.observe(point.m());
    }
    ordinates
}

pub(crate) fn source_ordinate_values_at_fraction(
    start: Point,
    end: Point,
    axes: CoordinateAxes,
    fraction: f64,
) -> (ZOrdinate, MOrdinate) {
    let z = if axes.has_z() {
        interpolate_optional_ordinate(start.z(), end.z(), fraction)
    } else {
        None
    };
    let m = if axes.has_m() {
        interpolate_optional_ordinate(start.m(), end.m(), fraction)
    } else {
        None
    };
    (ZOrdinate(z), MOrdinate(m))
}

/// Interpolate Z and estimate M accuracy at `point`'s source projection when it
/// lies within the admitted segment neighborhood.
pub(super) fn segment_ordinate_at(
    start: Point,
    end: Point,
    point: Point,
    tolerance: f64,
) -> crate::error::Result<Option<(Option<f64>, Option<EvaluatedSourceMeasure>)>> {
    fn projected_values(
        projection: &SegmentProjection,
        start: Point,
        end: Point,
    ) -> crate::error::Result<(Option<f64>, Option<EvaluatedSourceMeasure>)> {
        let point = projection.interpolate_point(start, end)?;
        // The projection policy is exact for these represented binary64
        // coordinates: exact_fraction reconstructs its ratio from the inputs
        // rather than wrapping the rounded display fraction.
        let parameter = projection.exact_fraction()?;
        let mut work = Unmetered;
        let measure = affine_source_measure_estimate(&[start, end], &parameter, 0.0, &mut work)?;
        Ok((point.z(), measure))
    }

    let dx = end.x - start.x;
    let dy = end.y - start.y;
    // Plain ops: scalar `mul_add` is a libm call below x86-64-v3.
    let squared_length = dx * dx + dy * dy;
    if squared_length == 0.0 {
        if dx == 0.0 && dy == 0.0 {
            return Ok(same_point(start, point)
                .then_some((start.z(), start.m().map(EvaluatedSourceMeasure::exact))));
        }
        // A live reciprocal axis can have a zero squared length. Reuse the
        // segment owner's source distance before carrying Z/M.
        let segment = Segment {
            start: start.xy(),
            end: end.xy(),
        };
        let (distance, projection) = point_segment_distance_and_projection(point.xy(), segment)?;
        let length = point_distance(segment.start, segment.end);
        let allowed = (ON_SEGMENT_EPSILON * length).max(tolerance);
        if distance > allowed {
            return Ok(None);
        }
        return projected_values(&projection, start, end).map(Some);
    }
    // The perpendicular slack combines the per-segment relative epsilon
    // with the caller's ABSOLUTE engine-snap tolerance: short segments in
    // a large extent would otherwise reject the engine's jittered copies
    // of their own vertices.
    let (dx, dy, px, py, length, tolerance) = if squared_length.is_finite() {
        let length = squared_length.sqrt();
        (
            dx,
            dy,
            point.x - start.x,
            point.y - start.y,
            length,
            tolerance,
        )
    } else {
        // The overlay engine returns ordinary finite XY vertices, but the
        // source segment can span opposite-sign extremes.  Space the ORIGINAL
        // operands before every subtraction: `(x * s) - (origin * s)`, never
        // `(x - origin) * s`, whose first subtraction is already infinite.
        let max_abs = start
            .x
            .abs()
            .max(start.y.abs())
            .max(end.x.abs())
            .max(end.y.abs())
            .max(point.x.abs())
            .max(point.y.abs());
        let scale = axis_pow2_scale(max_abs);
        let dx = scaled_residual(end.x, start.x, scale);
        let dy = scaled_residual(end.y, start.y, scale);
        let px = scaled_residual(point.x, start.x, scale);
        let py = scaled_residual(point.y, start.y, scale);
        let length = point_distance(XY::new(0.0, 0.0), XY::new(dx, dy));
        (dx, dy, px, py, length, tolerance * scale)
    };
    if length == 0.0 || !length.is_finite() {
        return Ok(same_point(start, point)
            .then_some((start.z(), start.m().map(EvaluatedSourceMeasure::exact))));
    }
    let allowed = (ON_SEGMENT_EPSILON * length).max(tolerance);
    if (dx * py - dy * px).abs() / length > allowed {
        return Ok(None);
    }
    let denominator = (dx * dx) + (dy * dy);
    let fraction = ((px * dx) + (py * dy)) / denominator;
    let slack = ON_SEGMENT_EPSILON.max(tolerance / length);
    if !(-slack..=1.0 + slack).contains(&fraction) {
        return Ok(None);
    }
    let projection = segment_projection(point, Segment {
        start: start.xy(),
        end: end.xy(),
    })?;
    projected_values(&projection, start, end).map(Some)
}

fn ordinate_tolerance<S: Borrow<Shape>>(inputs: &[S]) -> f64 {
    let mut magnitude: f64 = 0.0;
    for input in inputs {
        let shape = Borrow::<Shape>::borrow(input);
        if let Some(bounds) = shape.bounds() {
            magnitude = magnitude
                .max(bounds.minx().abs())
                .max(bounds.maxx().abs())
                .max(bounds.miny().abs())
                .max(bounds.maxy().abs());
        }
    }
    magnitude * OVERLAY_SNAP_RELATIVE
}

/// Carry Z/M from an operation's inputs onto a single XY output shape. In
/// strict internal verification, an unsourceable vertex raises; ordinary
/// constructive operations naturally degrade the result to XY.
pub(super) fn carry_ordinates(
    output: Shape,
    inputs: &[&Shape],
    operation: &str,
    strict: bool,
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    // Pure-XY inputs: nothing to carry, the XY output is already final.
    if !inputs.iter().any(|shape| shape.has_z() || shape.has_m()) {
        return Ok(output);
    }
    let source = OrdinateSource::build_direct(inputs, context)?;
    carry_or_degrade(
        &output,
        &source,
        inputs
            .iter()
            .fold(CoordinateAxes::XY, |axes, shape| axes.union(shape.axes())),
        operation,
        strict,
    )
}

/// Carry ordinates for an overlay. The declared axes of an empty result follow
/// the set operation, while non-empty vertices are admitted by provenance.
pub(crate) fn carry_overlay_ordinates(
    output: Shape,
    inputs: &[&Shape],
    operation: OverlayOp,
    strict: bool,
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    if !inputs.iter().any(|shape| shape.has_z() || shape.has_m()) {
        return Ok(output);
    }
    let source = OrdinateSource::build_direct(inputs, context)?;
    let declared_axes = overlay::overlay_declared_axes(inputs, operation);
    carry_or_degrade(&output, &source, declared_axes, operation.name(), strict)
}

/// Source every vertex's Z/M from `source`; strict internal verification raises
/// when a declared axis cannot be carried. Lenient output drops only axes that
/// have a conflict or an unsourced vertex.
fn carry_or_degrade(
    output: &Shape,
    source: &OrdinateSource,
    declared_axes: CoordinateAxes,
    operation: &str,
    strict: bool,
) -> Result<Shape> {
    match output {
        Shape::Empty(kind, _) => Ok(Shape::typed_empty(*kind, declared_axes)),
        Shape::GeometryCollection(geometries) => {
            Ok(Shape::GeometryCollection(geometries.try_map_members(
                |geometry| carry_or_degrade(geometry, source, declared_axes, operation, strict),
            )?))
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_) => {
            let point_count = crate::geometry::ShapeCountQuery::default().coordinates(output)?;
            let mut resolved = Vec::with_capacity(point_count);
            output.try_for_each_point(|point| {
                resolved.push(source.resolve(point, declared_axes)?);
                Ok::<_, crate::error::Error>(())
            })?;
            let mut axes = declared_axes;
            for (z, m) in &resolved {
                axes = CoordinateAxes::new(
                    HasZ(axes.has_z() && z.is_some()),
                    HasM(axes.has_m() && m.is_some()),
                );
            }
            if strict && axes != declared_axes && !output.is_empty() {
                return Err(GeometryErrorKind::ordinate_dropped(operation));
            }
            let index = Cell::new(0_usize);
            let carried = output.map_points(&|point| {
                let current = index.get();
                let (z, m) = resolved
                    .get(current)
                    .copied()
                    .expect("point mapping follows the source-resolution traversal");
                index.set(current.wrapping_add(1));
                debug_assert!(
                    !axes.has_z() || z.is_some(),
                    "retained Z is not reproducible at {point:?}; axes={axes:?}"
                );
                debug_assert!(
                    !axes.has_m() || m.is_some(),
                    "retained M is not reproducible at {point:?}; axes={axes:?}"
                );
                Ok(Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(axes.has_z().then(|| z.expect("retained Z is sourced"))),
                    MOrdinate(axes.has_m().then(|| m.expect("retained M is sourced"))),
                ))
            })?;
            debug_assert_eq!(index.get(), resolved.len());
            Ok(carried)
        },
        crate::geometry::Shape::Extended(extended) => {
            Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "ordinate replacement",
                extended.kind(),
            ))
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::embedding_search::account::EvaluationBudget;
    use crate::geometry::{Coordinates as _, LineSeq};

    fn xy_source_line() -> Shape {
        Shape::LineString(
            LineSeq::try_new(
                crate::geometry::CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(10.0, 0.0),
                ])
                .expect("XY source coordinates are valid"),
            )
            .expect("two coordinates form a line"),
        )
    }

    fn geographic_xy_context() -> SourceArcContext<'static, 'static> {
        SourceArcContext::new(
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            None,
        )
    }

    #[test]
    fn xy_split_context_skips_source_arc_resolution() {
        let _ = take_source_arc_activity();
        let source = xy_source_line();
        let splitter = [Point::new_raw_xy(5.0, 0.0)];
        let result = source.split_at_points_with_context(&splitter, 0.0, &geographic_xy_context());
        let activity = take_source_arc_activity();

        assert_eq!(activity, SourceArcActivity::default());
        let pieces = result.expect("XY split does not need a geographic metric");
        assert_eq!(pieces.len(), 2);
        assert!(
            pieces
                .iter()
                .all(|piece| matches!(piece, Shape::LineString(line) if line.coord_count() == 2))
        );
    }

    #[test]
    fn xy_snap_context_skips_source_arc_resolution() {
        let _ = take_source_arc_activity();
        let source = xy_source_line();
        let reference = Shape::Point(Point::new_raw_xy(5.0, 1.0));
        let result = source.snap_proximity(
            &reference,
            1.0,
            &crate::crs::ResolvedMetric::COORDINATE,
            &geographic_xy_context(),
        );
        let activity = take_source_arc_activity();

        assert_eq!(activity, SourceArcActivity::default());
        let Shape::LineString(snapped) = result.expect("XY snap does not need a geographic metric")
        else {
            panic!("snapping a line preserves its geometry kind");
        };
        let points = snapped.iter_coords().collect::<Vec<_>>();
        assert_eq!(points.len(), 3);
        assert_eq!(points[1].xy(), XY::new(5.0, 1.0));
    }

    #[derive(Default)]
    struct CountingWork {
        ticks: u64,
    }

    impl crate::work::Work for CountingWork {
        type Error = crate::error::Error;

        fn charge(&mut self, ticks: u64) -> crate::error::Result<()> {
            self.ticks = self
                .ticks
                .checked_add(ticks)
                .expect("test work count fits in u64");
            Ok(())
        }

        fn charge_product(
            &mut self,
            count: usize,
            ticks_per_item: usize,
        ) -> crate::error::Result<()> {
            self.charge(crate::work::work_product_ticks(count, ticks_per_item)?)
        }
    }

    fn retained_source_longitude(
        frame: crate::geographic::GeographicFrame,
        source: &[Point; 2],
    ) -> RetainedChartDisplacement {
        frame
            .longitude()
            .chart_connection(source[0].x, source[1].x)
            .expect("source test endpoints are admitted")
            .retained()
    }

    fn from_start_fraction_bits(fraction: SourceFraction) -> u64 {
        match fraction {
            SourceFraction::FromStart(value) => value.to_bits(),
            SourceFraction::FromEnd(_) | SourceFraction::ExactParameter { .. } => {
                panic!("nonlinear source control retains a start-relative metric fraction")
            },
        }
    }

    #[test]
    fn source_measure_allowance_tracks_fraction_error_and_measure_range() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::wgs84();
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        for scale in [1.0, 1_000_000.0] {
            let source = [
                Point::new_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-scale))).unwrap(),
                Point::new_axes(10.0, 0.0, ZOrdinate(None), MOrdinate(Some(scale))).unwrap(),
            ];
            let parameter = ExactRational::from_f64(0.5);
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })
                .unwrap();
            let mut state = RootMetricState::default();
            let mut fraction = Some(SourceFraction::FromStart(0.5_f64.next_up()));
            let estimate = source_arc_measure_estimate(
                &request,
                || Ok(&metric),
                &mut state,
                &mut fraction,
                0.0,
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert!(estimate.absolute_allowance >= estimate.value.abs());
            assert!(estimate.absolute_allowance < scale * 1e-12);

            let expanded = source_arc_measure_estimate(
                &request,
                || Ok(&metric),
                &mut state,
                &mut fraction,
                1e-8,
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert!(expanded.absolute_allowance >= 2.0 * scale * 1e-8);
        }
    }

    #[test]
    fn affine_measure_allowance_preserves_cancellation_and_projection_radius() {
        for scale in [1.0, 1_000_000.0, 1e300] {
            let source = [
                Point::new_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-scale))).unwrap(),
                Point::new_axes(1.0, 0.0, ZOrdinate(None), MOrdinate(Some(scale))).unwrap(),
            ];
            let parameter = ExactRational::from_f64(0.5_f64.next_up());
            let estimate = affine_source_measure_estimate(
                &source,
                &parameter,
                0.5_f64.next_up() - 0.5,
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert!(estimate.absolute_allowance >= estimate.value.abs());
            assert!(estimate.absolute_allowance < scale * 1e-12);
        }
    }

    #[test]
    fn evaluated_endpoint_retains_its_source_curve_and_parameter_uncertainty() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::wgs84();
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let source = [
            Point::new_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(10.0))).unwrap(),
            Point::new_axes(10.0, 0.0, ZOrdinate(None), MOrdinate(Some(30.0))).unwrap(),
        ];
        for (parameter, expected) in [(0.0, 10.0), (1.0, 30.0)] {
            let parameter = ExactRational::from_f64(parameter);
            let literal =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYM, &parameter, || {
                    panic!("literal endpoint does not resolve its edge")
                })
                .unwrap();
            assert!(matches!(literal, SourceArcRequest::Endpoint { .. }));
            for spherical in [false, true] {
                let request =
                    SourceArcRequest::evaluated(&source, CoordinateAxes::XYM, &parameter, || {
                        Ok(if spherical {
                            SourceArcCurve::Spherical { frame }
                        } else {
                            SourceArcCurve::Chart {
                                frame,
                                longitude: retained_source_longitude(frame, &source),
                            }
                        })
                    })
                    .unwrap();
                assert!(matches!(request, SourceArcRequest::Edge { .. }));
                let measure = source_arc_measure_estimate(
                    &request,
                    || Ok(&metric),
                    &mut RootMetricState::default(),
                    &mut None,
                    0.01,
                    &mut Unmetered,
                )
                .unwrap()
                .unwrap();
                assert_eq!(measure.value, expected);
                assert!(measure.absolute_allowance.is_finite());
                assert!(measure.absolute_allowance >= 0.2);
                assert!(measure.absolute_allowance < 0.201);
            }
        }
    }

    #[test]
    fn prolate_source_measure_allowance_covers_independent_reference() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source = [
            Point::new_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(0.0))).unwrap(),
            Point::new_axes(0.9, 0.9, ZOrdinate(None), MOrdinate(Some(100.0))).unwrap(),
        ];
        let parameter = ExactRational::from_f64(0.375);
        let request =
            SourceArcRequest::new(frame, &source, CoordinateAxes::XYM, &parameter, || {
                Ok(retained_source_longitude(frame, &source))
            })
            .unwrap();
        for &(axis_ratio, fraction) in crate::test_support::PROLATE_ARC_FRACTIONS {
            let geodesic = geographiclib_rs::Geodesic::new(1.0, 1.0 - axis_ratio);
            let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
            let estimate = source_arc_measure_estimate(
                &request,
                || Ok(&metric),
                &mut RootMetricState::default(),
                &mut None,
                0.0,
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            let reference = 100.0 * fraction;
            assert!((estimate.value - reference).abs() <= estimate.absolute_allowance + 1e-11);
            assert!(estimate.absolute_allowance > 0.0);
            assert!(estimate.absolute_allowance < 1e-6);
        }
    }

    #[test]
    fn spherical_measure_allowance_covers_high_precision_meridian() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::wgs84();
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let start = Point::new_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-1e6))).unwrap();
        let end = Point::new_axes(0.0, 0.9, ZOrdinate(None), MOrdinate(Some(1e6))).unwrap();
        let mut values = Vec::new();
        for (source, fraction) in [([start, end], 0.375), ([end, start], 0.625)] {
            let parameter = ExactRational::from_f64(fraction);
            let request =
                SourceArcRequest::spherical(frame, &source, CoordinateAxes::XYM, &parameter)
                    .unwrap();
            values.push(
                source_arc_measure_estimate(
                    &request,
                    || Ok(&metric),
                    &mut RootMetricState::default(),
                    &mut None,
                    0.0,
                    &mut Unmetered,
                )
                .unwrap()
                .unwrap(),
            );
        }
        // Independent 70-decimal meridian integral, rounded to binary64.
        let reference = -250_000.532_279_704_58_f64;
        let reference_resolution = reference.next_up() - reference;
        for estimate in &values {
            assert!(
                (estimate.value - reference).abs()
                    <= estimate.absolute_allowance + reference_resolution
            );
            assert!(estimate.absolute_allowance < 1e-6);
        }
        assert!(
            (values[0].value - values[1].value).abs()
                <= values[0].absolute_allowance
                    + values[1].absolute_allowance
                    + 2.0 * reference_resolution
        );
    }

    #[test]
    fn reciprocal_axis_segment_interpolates_live_ordinate() {
        let large = 1e162;
        let tiny = 1e-162;
        let start =
            Point::new_axes(large, 0.0, ZOrdinate(Some(2.0)), MOrdinate(Some(4.0))).unwrap();
        let end = Point::new_axes(large, tiny, ZOrdinate(Some(6.0)), MOrdinate(Some(8.0))).unwrap();
        let midpoint = Point::new_raw_xy(large, tiny / 2.0);
        let (z, m) = segment_ordinate_at(start, end, midpoint, 0.0)
            .unwrap()
            .unwrap();
        assert_eq!(z, Some(4.0));
        let m = m.unwrap();
        assert_eq!(m.value, 6.0);
        assert_eq!(m.absolute_allowance, 0.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn assigned_xy_uses_the_original_arc_request_on_an_actual_non_wgs84_ellipsoid() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let state = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &state, |metric| {
            assert_eq!(metric.ellipsoid_parameters(), (7_000_000.0, 1.0 / 150.0));
            let frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(0.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let range_start = ExactRational::from_f64(0.125);
            let range_end = ExactRational::from_f64(0.375);
            let local_parameter = ExactRational::from_f64(0.5);
            let range_delta = range_end.try_subtract(&range_start)?;
            let parameter = range_start.try_add(&range_delta.try_product(&local_parameter)?)?;
            assert_eq!(parameter, ExactRational::from_f64(0.25));
            let mut longitude_accesses = 0;
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    longitude_accesses += 1;
                    Ok(retained_source_longitude(frame, &source))
                })?;
            let mut metric_accesses = 0;
            let ordinates = source_arc_ordinates_unmetered(&request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;

            assert_eq!(longitude_accesses, 1);
            assert_eq!(metric_accesses, 1);
            assert!((ordinates.z.value().unwrap() - 16.963_739_317_749_453).abs() <= 2.0e-13);
            assert!((ordinates.m.value().unwrap() - 250.456_089_766_241_8).abs() <= 2.0e-12);
            let assigned = Point::new_axes(
                12.25,
                -4.75,
                ZOrdinate(ordinates.z.value()),
                MOrdinate(ordinates.m.value()),
            )?;
            assert_eq!((assigned.x, assigned.y), (12.25, -4.75));
            assert!((assigned.m().unwrap() - 250.456_089_766_241_8).abs() <= 2.0e-12);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn stationary_source_arc_does_not_invent_an_interior_field() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        for (last_m, expected_m) in [(7.0, Some(7.0)), (20.0, None)] {
            let source = [
                Point::new_axes(12.0, 5.0, ZOrdinate(Some(10.0)), MOrdinate(Some(7.0))).unwrap(),
                Point::new_axes(12.0, 5.0, ZOrdinate(Some(20.0)), MOrdinate(Some(last_m))).unwrap(),
            ];
            let parameter = ExactRational::from_f64(0.5);
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })
                .unwrap();
            let result = source_arc_ordinates_unmetered(&request, || Ok(&metric)).unwrap();
            assert_eq!((result.z_value(), result.m_value()), (None, expected_m));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn source_arc_uses_original_root_frame_not_metric_chart_frame() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        let grad =
            crate::geographic::AngularFactor::try_new("longitude", std::f64::consts::PI / 200.0)
                .unwrap();
        let source_frame = crate::geographic::GeographicFrame::try_new_with_orientation(
            grad,
            grad,
            0.17,
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();

        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let metric_frame = metric.chart_frame();
            assert_ne!(source_frame, metric_frame);
            let source = [
                Point::new_axes(-30.0, -10.0, ZOrdinate(Some(3.0)), MOrdinate(Some(17.0)))?,
                Point::new_axes(50.0, -80.0, ZOrdinate(Some(49.0)), MOrdinate(Some(881.0)))?,
            ];
            let longitude = retained_source_longitude(source_frame, &source);
            let parameter = ExactRational::from_f64(0.375);
            let request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &parameter,
                || Ok(longitude),
            )?;
            let source_edge = crate::crs::ChartEdge::from_retained(
                source[0],
                source[1],
                source_frame,
                longitude,
            )?;
            let expected_fraction =
                metric.chart_edge_arclength_fraction(&source_edge, 0.375, None)?;

            let metric_longitude = retained_source_longitude(metric_frame, &source);
            let metric_frame_edge = crate::crs::ChartEdge::from_retained(
                source[0],
                source[1],
                metric_frame,
                metric_longitude,
            )?;
            let metric_frame_fraction =
                metric.chart_edge_arclength_fraction(&metric_frame_edge, 0.375, None)?;
            assert_ne!(expected_fraction.to_bits(), metric_frame_fraction.to_bits());

            let mut root = RootMetricState::default();
            let mut fraction = None;
            let mut work = Unmetered;
            let ordinates =
                source_arc_ordinates(&request, || Ok(metric), &mut root, &mut fraction, &mut work)?;
            let expected = source_ordinate_values_at_fraction(
                source[0],
                source[1],
                CoordinateAxes::XYZM,
                expected_fraction,
            );
            assert_eq!(
                ordinates.z.value().map(f64::to_bits),
                expected.0.0.map(f64::to_bits)
            );
            assert_eq!(
                ordinates.m.value().map(f64::to_bits),
                expected.1.0.map(f64::to_bits)
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn source_endpoint_records_do_not_acquire_an_interior_metric() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let state = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &state, |metric| {
            let frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(-0.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(0.0, 70.0, ZOrdinate(None), MOrdinate(Some(701.0)))?,
            ];
            let parameter = ExactRational::zero();
            let mut longitude_accesses = 0;
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    longitude_accesses += 1;
                    Ok(retained_source_longitude(frame, &source))
                })?;
            let mut metric_accesses = 0;
            let ordinates = source_arc_ordinates_unmetered(&request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;

            assert_eq!(longitude_accesses, 0);
            assert_eq!(metric_accesses, 0);
            assert_eq!(ordinates.z.value().unwrap().to_bits(), (-0.0_f64).to_bits());
            assert_eq!(ordinates.m.value().unwrap().to_bits(), 101.0_f64.to_bits());

            let end_parameter = ExactRational::one();
            let end_request = SourceArcRequest::new(
                frame,
                &source,
                CoordinateAxes::XYZM,
                &end_parameter,
                || {
                    longitude_accesses += 1;
                    Ok(retained_source_longitude(frame, &source))
                },
            )?;
            let end_ordinates = source_arc_ordinates_unmetered(&end_request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;
            assert_eq!(metric_accesses, 0);
            assert_eq!(longitude_accesses, 0);
            assert_eq!(end_ordinates.z.value(), None);
            assert_eq!(end_ordinates.m.value().unwrap(), 701.0);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn computed_native_sample_endpoint_and_xy_requests_skip_the_metric() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source = [
            Point::new_axes(0.0, -30.0, ZOrdinate(Some(-0.0)), MOrdinate(Some(101.0))).unwrap(),
            Point::new_axes(0.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0))).unwrap(),
        ];
        let longitude = retained_source_longitude(frame, &source);
        let endpoint_metric_accesses = Cell::new(0_usize);
        let endpoint_metric = || -> crate::error::Result<&crate::crs::GeodesicMetric> {
            endpoint_metric_accesses.set(endpoint_metric_accesses.get().wrapping_add(1));
            Err(crate::crs::CrsError::invalid(
                "unexpected computed-edge metric access",
            ))
        };
        let mut state = RootMetricState::default();
        let mut work = Unmetered;

        let endpoint = computed_native_sample_ordinates(
            frame,
            &source,
            longitude,
            0.0,
            CoordinateAxes::XYZM,
            Some(&endpoint_metric),
            &mut state,
            &mut work,
        )
        .unwrap();
        assert_eq!(endpoint.y, -30.0);
        assert_eq!(endpoint.z.0.unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(endpoint.m.0, Some(101.0));
        assert_eq!(endpoint_metric_accesses.get(), 0);
        assert!(state.edge.is_none());

        let xy_metric_accesses = Cell::new(0_usize);
        let xy_metric = || -> crate::error::Result<&crate::crs::GeodesicMetric> {
            xy_metric_accesses.set(xy_metric_accesses.get().wrapping_add(1));
            Err(crate::crs::CrsError::invalid(
                "unexpected computed-edge metric access",
            ))
        };
        let xy = computed_native_sample_ordinates(
            frame,
            &source,
            longitude,
            0.25,
            CoordinateAxes::XY,
            Some(&xy_metric),
            &mut state,
            &mut work,
        )
        .unwrap();
        assert_eq!(xy.y, -5.0);
        assert_eq!(xy.z.0, None);
        assert_eq!(xy.m.0, None);
        assert_eq!(xy_metric_accesses.get(), 0);
        assert!(state.edge.is_none());
    }

    #[test]
    fn computed_native_publisher_sample_uses_independent_wgs84_chart_arclength() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source = [
            Point::new_axes(0.0, 10.0, ZOrdinate(Some(10.0)), MOrdinate(Some(100.0))).unwrap(),
            Point::new_axes(120.0, 70.0, ZOrdinate(Some(210.0)), MOrdinate(Some(500.0))).unwrap(),
        ];
        let geodesic = geographiclib_rs::Geodesic::new(6_378_137.0, 1.0 / 298.257_223_563);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let metric_access = || Ok(&metric);
        let longitude = retained_source_longitude(frame, &source);
        let mut state = RootMetricState::default();
        let mut work = Unmetered;

        let sample = computed_native_sample_ordinates(
            frame,
            &source,
            longitude,
            0.5,
            CoordinateAxes::XYZM,
            Some(&metric_access),
            &mut state,
            &mut work,
        )
        .unwrap();

        assert_eq!(sample.y, 40.0);
        assert!((sample.z.0.unwrap() - 124.792_495_251_506_88).abs() <= 2.0e-12);
        assert!((sample.m.0.unwrap() - 329.584_990_503_013_7).abs() <= 4.0e-12);
    }

    #[rstest::rstest]
    #[case::tiny_meridian([0.0, f64::from_bits(1)], false, 1.0, 2.0_f64.powi(-400), false)]
    #[case::meridian_end([0.0, 90.0], true, 1.0, 2.0_f64.powi(400), false)]
    #[case::slant_start([60.0, 60.0], false, 1.085_233_399_983_146_2, 7.0, false)]
    #[case::slant_end_mixed_units([60.0, 60.0 / 0.9], true, 0.857_952_334_208_819_6, 7.0, true)]
    fn nonparallel_source_preserves_scaled_fields_below_the_parameter_range(
        #[case] end_xy: [f64; 2],
        #[case] near_end: bool,
        #[case] expected_ratio: f64,
        #[case] radius: f64,
        #[case] mixed_units: bool,
    ) {
        let frame = if mixed_units {
            let degree =
                crate::geographic::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0)
                    .unwrap();
            let grad =
                crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
                    .unwrap();
            crate::geographic::GeographicFrame::try_new(degree, grad, 17.5).unwrap()
        } else {
            crate::geographic::GeographicFrame::crs84()
        };
        let geodesic = geographiclib_rs::Geodesic::new(radius, 0.0);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let fields = (2.0_f64.powi(1000), -(2.0_f64.powi(900)));
        for multiplier in [0.25, 1.0] {
            for reverse in [false, true] {
                let (first, last) = if near_end {
                    (fields, (0.0, 0.0))
                } else {
                    ((0.0, 0.0), fields)
                };
                let mut source = [
                    Point::new_axes(0.0, 0.0, ZOrdinate(Some(first.0)), MOrdinate(Some(first.1)))
                        .unwrap(),
                    Point::new_axes(
                        end_xy[0],
                        end_xy[1],
                        ZOrdinate(Some(last.0)),
                        MOrdinate(Some(last.1)),
                    )
                    .unwrap(),
                ];
                let relative = ExactRational::from_f64(f64::from_bits(1))
                    .try_product(&ExactRational::from_f64(multiplier))
                    .unwrap();
                let mut parameter = if near_end {
                    ExactRational::one().try_subtract(&relative).unwrap()
                } else {
                    relative
                };
                if reverse {
                    source.reverse();
                    parameter = ExactRational::one().try_subtract(&parameter).unwrap();
                }
                let request =
                    SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                        Ok(retained_source_longitude(frame, &source))
                    })
                    .unwrap();
                let mut root = RootMetricState::default();
                let mut fraction = None;
                for _ in 0..2 {
                    let actual = source_arc_ordinates(
                        &request,
                        || Ok(&metric),
                        &mut root,
                        &mut fraction,
                        &mut Unmetered,
                    )
                    .unwrap();
                    for (value, expected) in [
                        (
                            actual.z_value().unwrap(),
                            multiplier * 2.0_f64.powi(-74) * expected_ratio,
                        ),
                        (
                            actual.m_value().unwrap(),
                            -multiplier * 2.0_f64.powi(-174) * expected_ratio,
                        ),
                    ] {
                        // The slant ratios follow independently from incomplete
                        // elliptic E; meridians on a sphere have constant speed.
                        // Allow the normalized integral, endpoint velocity and
                        // final field rounding, without an absolute zero floor.
                        assert!(
                            (value - expected).abs() <= 16.0 * f64::EPSILON * expected.abs(),
                            "{value:?} != {expected:?}; reverse={reverse}, multiplier={multiplier}",
                        );
                    }
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::small_spherical_meridian([0.0, f64::from_bits(1)], 2.0_f64.powi(-400), 0.0)]
    #[case::large_spherical_meridian([0.0, f64::from_bits(1)], 2.0_f64.powi(400), 0.0)]
    #[case::small_oblate_slant([f64::from_bits(1); 2], 2.0_f64.powi(-400), 0.02)]
    #[case::large_oblate_slant([f64::from_bits(1); 2], 2.0_f64.powi(400), 0.02)]
    #[case::short_oblate_meridian([0.0, 1e-12], 6_378_137.0, 0.02)]
    fn source_fractions_use_the_original_angular_profile(
        #[case] end_xy: [f64; 2],
        #[case] radius: f64,
        #[case] flattening: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::new(radius, flattening);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let records = [
            Point::new_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(100.0))).unwrap(),
            Point::new_axes(
                end_xy[0],
                end_xy[1],
                ZOrdinate(Some(110.0)),
                MOrdinate(Some(500.0)),
            )
            .unwrap(),
        ];
        for reverse in [false, true] {
            let mut source = records;
            if reverse {
                source.reverse();
            }
            let mut root = RootMetricState::default();
            for fraction in [0.25, 0.5, 0.75] {
                let parameter =
                    ExactRational::from_f64(if reverse { 1.0 - fraction } else { fraction });
                let request =
                    SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                        Ok(retained_source_longitude(frame, &source))
                    })
                    .unwrap();
                let value = source_arc_ordinates(
                    &request,
                    || Ok(&metric),
                    &mut root,
                    &mut None,
                    &mut Unmetered,
                )
                .unwrap();
                // Spherical meridians have constant speed. These oblate paths
                // start at the equator, where their tiny speed variation is
                // quadratic in latitude and below binary64 resolution. Neither
                // vanishing metre length nor angle rounding changes the ratio.
                approx::assert_relative_eq!(
                    value.z_value().unwrap(),
                    10.0 + 100.0 * fraction,
                    max_relative = 8.0 * f64::EPSILON,
                );
                approx::assert_relative_eq!(
                    value.m_value().unwrap(),
                    100.0 + 400.0 * fraction,
                    max_relative = 8.0 * f64::EPSILON,
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::near_start(false, 1.085_233_399_983_146_2)]
    #[case::near_end(true, 0.857_952_334_208_819_6)]
    fn ordinary_source_parameters_do_not_round_through_subnormal_metres(
        #[case] near_end: bool,
        #[case] expected_ratio: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::new(2.0_f64.powi(-400), 0.0);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        let fields = (2.0_f64.powi(1000), -(2.0_f64.powi(900)));
        for reverse in [false, true] {
            let (first, last) = if near_end {
                (fields, (0.0, 0.0))
            } else {
                ((0.0, 0.0), fields)
            };
            let mut source = [
                Point::new_axes(0.0, 0.0, ZOrdinate(Some(first.0)), MOrdinate(Some(first.1)))
                    .unwrap(),
                Point::new_axes(60.0, 60.0, ZOrdinate(Some(last.0)), MOrdinate(Some(last.1)))
                    .unwrap(),
            ];
            let relative = ExactRational::from_f64(1e-200);
            let mut parameter = if near_end {
                ExactRational::one().try_subtract(&relative).unwrap()
            } else {
                relative
            };
            if reverse {
                source.reverse();
                parameter = ExactRational::one().try_subtract(&parameter).unwrap();
            }
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })
                .unwrap();
            let value = source_arc_ordinates(
                &request,
                || Ok(&metric),
                &mut RootMetricState::default(),
                &mut None,
                &mut Unmetered,
            )
            .unwrap();
            for (actual, expected) in [
                (value.z_value().unwrap(), 1e-200 * fields.0 * expected_ratio),
                (value.m_value().unwrap(), 1e-200 * fields.1 * expected_ratio),
            ] {
                // The parameter and resulting fields are normal, while the
                // physical partial length is subnormal. The same elliptic-E
                // endpoint ratios apply; section variation is negligible here.
                assert!(
                    (actual - expected).abs() <= 16.0 * f64::EPSILON * expected.abs(),
                    "{actual:?} != {expected:?}; reverse={reverse}",
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::quarter(0.25, 0.243_240_236_370_536_65)]
    #[case::half(0.5, 0.490_355_093_274_532_1)]
    #[case::three_quarters(0.75, 0.743_118_452_759_407_9)]
    fn oblate_meridian_source_fraction_matches_ellipse_arclength(
        #[case] fraction: f64,
        #[case] expected_fraction: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let geodesic = geographiclib_rs::Geodesic::new(7.0, 0.02);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
        for reverse in [false, true] {
            let mut source = [
                Point::new_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(100.0))).unwrap(),
                Point::new_axes(0.0, 90.0, ZOrdinate(Some(110.0)), MOrdinate(Some(500.0))).unwrap(),
            ];
            let parameter = ExactRational::from_f64(if reverse {
                source.reverse();
                1.0 - fraction
            } else {
                fraction
            });
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })
                .unwrap();
            let value = source_arc_ordinates_unmetered(&request, || Ok(&metric)).unwrap();
            // Independent incomplete-elliptic-E meridian parameterization:
            // psi=atan2((1-f)*sin(phi), cos(phi)), f=1/50.
            approx::assert_relative_eq!(
                value.z_value().unwrap(),
                10.0 + 100.0 * expected_fraction,
                max_relative = 16.0 * f64::EPSILON,
            );
            approx::assert_relative_eq!(
                value.m_value().unwrap(),
                100.0 + 400.0 * expected_fraction,
                max_relative = 16.0 * f64::EPSILON,
            );
            let estimate = source_arc_measure_estimate(
                &request,
                || Ok(&metric),
                &mut RootMetricState::default(),
                &mut None,
                0.0,
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            let reference = 100.0 + 400.0 * expected_fraction;
            assert!(
                (estimate.value - reference).abs()
                    <= estimate.absolute_allowance + (reference.next_up() - reference)
            );
            assert!(estimate.absolute_allowance < 1e-8);
        }
    }

    #[rstest::rstest]
    #[case::below_binary64_start(false, 2.0_f64.powi(-1000), 2.0_f64.powi(-100), 2.0_f64.powi(-100), -(2.0_f64.powi(-200)))]
    #[case::below_binary64_end(true, 2.0_f64.powi(-1000), 2.0_f64.powi(-100), 2.0_f64.powi(-100), -(2.0_f64.powi(-200)))]
    #[case::subnormal_start(false, f64::from_bits(1), 1.25, 1.25 * 2.0_f64.powi(-74), -1.25 * 2.0_f64.powi(-174))]
    #[case::subnormal_end(true, f64::from_bits(1), 1.25, 1.25 * 2.0_f64.powi(-74), -1.25 * 2.0_f64.powi(-174))]
    #[case::endpoint_spacing_start(false, 2.0_f64.powi(-55), 3.0, 3.0 * 2.0_f64.powi(945), -3.0 * 2.0_f64.powi(845))]
    #[case::endpoint_spacing_end(true, 2.0_f64.powi(-55), 3.0, 3.0 * 2.0_f64.powi(945), -3.0 * 2.0_f64.powi(845))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn parallel_source_preserves_scaled_fields_at_exact_endpoint_neighbourhoods(
        #[case] from_end: bool,
        #[case] quantum: f64,
        #[case] multiplier: f64,
        #[case] expected_z: f64,
        #[case] expected_m: f64,
    ) {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let frame = metric.chart_frame();
            let fields = (2.0_f64.powi(1000), -(2.0_f64.powi(900)));
            let (first, last) = if from_end {
                (fields, (0.0, 0.0))
            } else {
                ((0.0, 0.0), fields)
            };
            let source = [
                Point::new_axes(
                    0.0,
                    30.0,
                    ZOrdinate(Some(first.0)),
                    MOrdinate(Some(first.1)),
                )?,
                Point::new_axes(90.0, 30.0, ZOrdinate(Some(last.0)), MOrdinate(Some(last.1)))?,
            ];
            let distance = ExactRational::from_f64(quantum)
                .try_product(&ExactRational::from_f64(multiplier))?;
            let parameter = if from_end {
                ExactRational::one().try_subtract(&distance)?
            } else {
                distance
            };
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })?;
            assert!(matches!(request, SourceArcRequest::Edge { .. }));
            let mut root = RootMetricState::default();
            let mut fraction = None;
            // Exercise first evaluation and the exact-request cache. A rounded
            // fraction alone must not erase the original endpoint neighbourhood.
            for _ in 0..2 {
                let actual = source_arc_ordinates(
                    &request,
                    || Ok(metric),
                    &mut root,
                    &mut fraction,
                    &mut Unmetered,
                )?;
                for (name, actual, expected) in [
                    ("Z", actual.z.value().unwrap(), expected_z),
                    ("M", actual.m.value().unwrap(), expected_m),
                ] {
                    // These affine answers follow from binary powers. Allow a
                    // few binary64 arithmetic roundings, with no absolute floor
                    // that could hide loss of a small representable field.
                    assert!(
                        (actual - expected).abs() <= 4.0 * f64::EPSILON * expected.abs(),
                        "{name}: {actual:?} != {expected:?}",
                    );
                }
            }
            assert!(root.total_length.is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn nonlinear_interior_parameters_that_round_to_endpoints_skip_full_length() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let state = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &state, |metric| {
            let frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(0.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let tiny = ExactRational::from_f64(f64::from_bits(1))
                .try_product(&ExactRational::from_f64(0.25))?;
            let near_one = ExactRational::one().try_subtract(&tiny)?;
            let cases = [(tiny, source[0], 0.0_f64), (near_one, source[1], 1.0_f64)];

            for (parameter, endpoint, rounded) in cases {
                let request = SourceArcRequest::new(
                    frame,
                    &source,
                    CoordinateAxes::XYZM,
                    &parameter,
                    || Ok(retained_source_longitude(frame, &source)),
                )?;
                let mut metric_accesses = 0;
                let mut metric_state = RootMetricState::default();
                let mut fraction = None;
                let mut work = Unmetered;
                let ordinates = source_arc_ordinates(
                    &request,
                    || {
                        metric_accesses += 1;
                        Ok(metric)
                    },
                    &mut metric_state,
                    &mut fraction,
                    &mut work,
                )?;

                assert_eq!(metric_accesses, 1);
                let cached = fraction.expect("the exact request retains its endpoint anchor");
                match cached {
                    SourceFraction::FromStart(weight) => {
                        assert_eq!(rounded, 0.0);
                        assert_eq!(weight, 0.0);
                    },
                    SourceFraction::FromEnd(weight) => {
                        assert_eq!(rounded, 1.0);
                        assert_eq!(weight, 0.0);
                    },
                    SourceFraction::ExactParameter { ratio, from_end } => {
                        assert!(ratio.is_finite() && ratio > 0.0);
                        assert_eq!(from_end, matches!(rounded, 1.0));
                    },
                }
                assert!(metric_state.edge.is_some());
                assert!(metric_state.total_length.is_none());
                assert_eq!(
                    ordinates.z.value().map(f64::to_bits),
                    endpoint.z().map(f64::to_bits)
                );
                assert_eq!(
                    ordinates.m.value().map(f64::to_bits),
                    endpoint.m().map(f64::to_bits)
                );
            }
            Ok(())
        })
        .unwrap();
    }

    #[rstest::rstest]
    #[case::meridian_start(false, 0.0, -30.0, 70.0, -8.0, 32.0)]
    #[case::meridian_end(true, 0.0, -30.0, 70.0, -8.0, 32.0)]
    #[case::oblique_start(
        false, 120.0, 10.0, 70.0, -9.888_347_481_417_318, 39.553_389_925_669_27
    )]
    #[case::oblique_end(
        true, 120.0, 10.0, 70.0, -5.423_642_365_941_258, 21.694_569_463_765_03
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn nonlinear_source_retains_the_original_endpoint_neighbourhood(
        #[case] from_end: bool,
        #[case] end_longitude: f64,
        #[case] start_latitude: f64,
        #[case] end_latitude: f64,
        #[case] expected_z: f64,
        #[case] expected_m: f64,
    ) {
        const CRS: &str = "+proj=longlat +R=7000000 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let frame = metric.chart_frame();
            let fields = (-(2.0_f64.powi(58)), 2.0_f64.powi(60));
            let (first, last) = if from_end {
                (fields, (0.0, 0.0))
            } else {
                ((0.0, 0.0), fields)
            };
            let source = [
                Point::new_axes(
                    0.0,
                    start_latitude,
                    ZOrdinate(Some(first.0)),
                    MOrdinate(Some(first.1)),
                )?,
                Point::new_axes(
                    end_longitude,
                    end_latitude,
                    ZOrdinate(Some(last.0)),
                    MOrdinate(Some(last.1)),
                )?,
            ];
            let distance = ExactRational::from_f64(2.0_f64.powi(-55));
            let parameter = if from_end {
                ExactRational::one().try_subtract(&distance)?
            } else {
                distance
            };
            let request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    Ok(retained_source_longitude(frame, &source))
                })?;
            let mut root = RootMetricState::default();
            let mut fraction = None;
            for _ in 0..2 {
                let actual = source_arc_ordinates(
                    &request,
                    || Ok(metric),
                    &mut root,
                    &mut fraction,
                    &mut Unmetered,
                )?;
                // The sphere's meridian speed is constant. For the oblique
                // curve, 100-digit incomplete elliptic integrals give L and
                // endpoint speed/L; the O(2^-55) relative tail correction is
                // below this allowance for quadrature/conversion roundoff.
                for (actual, expected) in [
                    (actual.z.value().unwrap(), expected_z),
                    (actual.m.value().unwrap(), expected_m),
                ] {
                    approx::assert_relative_eq!(
                        actual,
                        expected,
                        epsilon = 0.0,
                        max_relative = 32.0 * f64::EPSILON,
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn xy_occurrence_leaves_the_exact_request_fraction_for_later_eligible_axes() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let source_frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(85.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let longitude = retained_source_longitude(source_frame, &source);
            let parameter = ExactRational::from_f64(0.25);
            let xy_request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XY,
                &parameter,
                || Ok(longitude),
            )?;
            let eligible_request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &parameter,
                || Ok(longitude),
            )?;
            let mut root = RootMetricState::default();
            let mut fraction = None;
            let mut xy_work = Unmetered;
            let mut xy_metric_accesses = 0;
            crate::crs::reset_quadrature_test_progress();
            let xy = source_arc_ordinates(
                &xy_request,
                || {
                    xy_metric_accesses += 1;
                    Ok(metric)
                },
                &mut root,
                &mut fraction,
                &mut xy_work,
            )?;
            assert!(xy.z.value().is_none() && xy.m.value().is_none());
            assert_eq!(xy_metric_accesses, 0);
            assert!(fraction.is_none());
            assert!(root.edge.is_none() && root.total_length.is_none());
            assert_eq!(crate::crs::quadrature_test_progress().seeds, 0);

            let eligible = source_arc_ordinates(
                &eligible_request,
                || Ok(metric),
                &mut root,
                &mut fraction,
                &mut xy_work,
            )?;
            assert!(eligible.z.value().is_some() && eligible.m.value().is_some());
            assert!(fraction.is_some());
            assert!(root.edge.is_some() && root.total_length.is_some());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn exact_requests_reuse_root_total_without_collapsing_rounded_parameters() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let source_frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(85.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let longitude = retained_source_longitude(source_frame, &source);
            let quarter = ExactRational::from_f64(0.25);
            let epsilon = ExactRational::from_f64(f64::from_bits(0x3C30_0000_0000_0000));
            let nearby_quarter = quarter.try_add(&epsilon)?;
            assert_ne!(quarter, nearby_quarter);
            assert_eq!(quarter.round()?, nearby_quarter.round()?);
            assert_eq!(nearby_quarter.round()?, 0.25);
            let three_quarters = ExactRational::from_f64(0.75);

            let first_request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &quarter,
                || Ok(longitude),
            )?;
            let nearby_request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &nearby_quarter,
                || Ok(longitude),
            )?;
            let later_request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &three_quarters,
                || Ok(longitude),
            )?;

            let mut root = RootMetricState::default();
            let mut first_fraction = None;
            let mut first_work = Unmetered;
            let first = source_arc_ordinates(
                &first_request,
                || Ok(metric),
                &mut root,
                &mut first_fraction,
                &mut first_work,
            )?;
            let total_length = root
                .total_length
                .expect("first interior request measures total");
            assert!(root.edge.is_some());
            assert!(first_fraction.is_some());
            let root_edge_before_rejection = format!("{:?}", root.edge);

            let mut nearby_fraction = None;
            let mut rejected_work =
                EvaluationBudget::with_remaining_ticks_for_test("source_arc_test", 1, 0)?;
            let mut rejected_metric_accesses = 0;
            let rejected = source_arc_ordinates(
                &nearby_request,
                || {
                    rejected_metric_accesses += 1;
                    Ok(metric)
                },
                &mut root,
                &mut nearby_fraction,
                &mut rejected_work,
            );
            match rejected {
                Err(refusal)
                    if matches!(
                        refusal.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::ExactEmbeddingSearchLimit {
                                operation: "source_arc_test",
                                ..
                            }
                        )
                    ) => {},
                Err(_) => {
                    return Err(crate::crs::CrsError::invalid(
                        "distinct exact source request failed for a reason other than Work exhaustion",
                    ));
                },
                Ok(_) => {
                    return Err(crate::crs::CrsError::invalid(
                        "distinct exact source request reused another request's fraction",
                    ));
                },
            }
            assert_eq!(rejected_metric_accesses, 1);
            assert!(nearby_fraction.is_none());
            assert!(root.edge.is_some());
            assert_eq!(format!("{:?}", root.edge), root_edge_before_rejection);
            assert_eq!(
                root.total_length.map(f64::to_bits),
                Some(total_length.to_bits())
            );

            let mut rounding_work = CountingWork::default();
            let rounded_parameter = nearby_quarter.round_with_work(&mut rounding_work)?;
            assert!(rounding_work.ticks > 0);
            let edge = root.edge.expect("the first request retains its ChartEdge");
            let mut fraction_work = CountingWork::default();
            let expected_fraction = metric.chart_edge_arclength_fraction_with_work::<false, _>(
                &edge,
                rounded_parameter,
                Some(total_length),
                &mut fraction_work,
            )?;
            assert!(fraction_work.ticks > 0);
            let remaining_ticks = u128::from(rounding_work.ticks) + u128::from(fraction_work.ticks);
            let mut nearby_work = EvaluationBudget::with_remaining_ticks_for_test(
                "source_arc_test",
                1,
                remaining_ticks,
            )?;
            let nearby = match source_arc_ordinates(
                &nearby_request,
                || Ok(metric),
                &mut root,
                &mut nearby_fraction,
                &mut nearby_work,
            ) {
                Ok(nearby) => nearby,
                Err(error) => {
                    return Err(crate::crs::CrsError::invalid(format!(
                        "cached root total reuse exceeded fraction-only Work: {error}"
                    )));
                },
            };
            assert_eq!(
                first_fraction.map(from_start_fraction_bits),
                nearby_fraction.map(from_start_fraction_bits)
            );
            assert_eq!(
                nearby_fraction.map(from_start_fraction_bits),
                Some(expected_fraction.to_bits())
            );
            assert_eq!(
                root.total_length.map(f64::to_bits),
                Some(total_length.to_bits())
            );
            assert_eq!(
                first.z.value().map(f64::to_bits),
                nearby.z.value().map(f64::to_bits)
            );
            assert_eq!(
                first.m.value().map(f64::to_bits),
                nearby.m.value().map(f64::to_bits)
            );

            let mut duplicate_work =
                EvaluationBudget::with_remaining_ticks_for_test("source_arc_test", 1, 0)?;
            let mut duplicate_metric_accesses = 0;
            let duplicate = source_arc_ordinates(
                &nearby_request,
                || {
                    duplicate_metric_accesses += 1;
                    Ok(metric)
                },
                &mut root,
                &mut nearby_fraction,
                &mut duplicate_work,
            )?;
            assert_eq!(duplicate_metric_accesses, 1);
            assert_eq!(
                duplicate.z.value().map(f64::to_bits),
                nearby.z.value().map(f64::to_bits)
            );
            assert_eq!(
                duplicate.m.value().map(f64::to_bits),
                nearby.m.value().map(f64::to_bits)
            );

            let mut shared_root_work = Unmetered;
            let mut later_fraction = None;
            let shared_root_result = source_arc_ordinates(
                &later_request,
                || Ok(metric),
                &mut root,
                &mut later_fraction,
                &mut shared_root_work,
            )?;
            let mut fresh_root = RootMetricState::default();
            let mut fresh_fraction = None;
            let mut fresh_root_work = Unmetered;
            let fresh_root_result = source_arc_ordinates(
                &later_request,
                || Ok(metric),
                &mut fresh_root,
                &mut fresh_fraction,
                &mut fresh_root_work,
            )?;
            assert_eq!(
                shared_root_result.z.value().map(f64::to_bits),
                fresh_root_result.z.value().map(f64::to_bits)
            );
            assert_eq!(
                shared_root_result.m.value().map(f64::to_bits),
                fresh_root_result.m.value().map(f64::to_bits)
            );
            println!(
                "root_metric_request_reuse={{\"rounded_parameter_bits\":\"{:016x}\",\"rounding_work_ticks\":{},\"fraction_work_ticks\":{},\"fraction_only_allowance_ticks\":{},\"root_total_bits\":\"{:016x}\",\"fraction_bits\":\"{:016x}\",\"distinct_request_zero_work\":\"refused\",\"fraction_empty_after_refusal\":true,\"root_edge_unchanged\":true,\"root_total_unchanged\":true,\"rejected_metric_accesses\":{},\"duplicate_zero_work\":\"succeeded\",\"duplicate_metric_accesses\":{}}}",
                rounded_parameter.to_bits(),
                rounding_work.ticks,
                fraction_work.ticks,
                remaining_ticks,
                total_length.to_bits(),
                expected_fraction.to_bits(),
                rejected_metric_accesses,
                duplicate_metric_accesses,
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn cached_exact_request_fraction_still_requires_metric_authority() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let source_frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(85.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let longitude = retained_source_longitude(source_frame, &source);
            let parameter = ExactRational::from_f64(0.25);
            let request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &parameter,
                || Ok(longitude),
            )?;
            let mut root = RootMetricState::default();
            let mut fraction = None;
            let mut initial_work = Unmetered;
            let original = source_arc_ordinates(
                &request,
                || Ok(metric),
                &mut root,
                &mut fraction,
                &mut initial_work,
            )?;
            assert!(fraction.is_some());

            let mut metric_accesses = 0;
            let mut cached_work = Unmetered;
            crate::crs::reset_quadrature_test_progress();
            let duplicate = source_arc_ordinates(
                &request,
                || {
                    metric_accesses += 1;
                    Ok(metric)
                },
                &mut root,
                &mut fraction,
                &mut cached_work,
            )?;
            assert_eq!(metric_accesses, 1);
            assert_eq!(crate::crs::quadrature_test_progress().seeds, 0);
            assert_eq!(
                duplicate.z.value().map(f64::to_bits),
                original.z.value().map(f64::to_bits)
            );
            assert_eq!(
                duplicate.m.value().map(f64::to_bits),
                original.m.value().map(f64::to_bits)
            );

            let mut rejected_work =
                EvaluationBudget::with_remaining_ticks_for_test("source_arc_test", 1, 0)?;
            let Err(unavailable) = source_arc_ordinates(
                &request,
                || {
                    metric_accesses += 1;
                    if metric_accesses == 2 {
                        Err(crate::crs::CrsError::invalid(
                            "cached source fraction still requires metric authority",
                        ))
                    } else {
                        Ok(metric)
                    }
                },
                &mut root,
                &mut fraction,
                &mut rejected_work,
            ) else {
                return Err(crate::crs::CrsError::invalid(
                    "cached fraction must not bypass metric authority",
                ));
            };
            assert!(
                unavailable
                    .to_string()
                    .contains("cached source fraction still requires metric authority")
            );
            assert_eq!(metric_accesses, 2);
            assert_eq!(crate::crs::quadrature_test_progress().seeds, 0);
            assert!(fraction.is_some());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn exhausted_source_work_does_not_publish_a_fraction() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let runtime = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &runtime, |metric| {
            let source_frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(Some(101.0)))?,
                Point::new_axes(85.0, 70.0, ZOrdinate(Some(47.0)), MOrdinate(Some(701.0)))?,
            ];
            let longitude = retained_source_longitude(source_frame, &source);
            let parameter = ExactRational::from_f64(0.25);
            let request = SourceArcRequest::new(
                source_frame,
                &source,
                CoordinateAxes::XYZM,
                &parameter,
                || Ok(longitude),
            )?;
            let mut rounding_work = CountingWork::default();
            parameter.round_with_work(&mut rounding_work)?;
            assert!(rounding_work.ticks > 0);

            let mut budget = EvaluationBudget::with_remaining_ticks_for_test(
                "source_arc_test",
                1,
                u128::from(rounding_work.ticks),
            )?;
            let mut root = RootMetricState::default();
            let mut fraction = None;
            let resolution = source_arc_ordinates(
                &request,
                || Ok(metric),
                &mut root,
                &mut fraction,
                &mut budget,
            );
            match resolution {
                Err(refusal)
                    if matches!(
                        refusal.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::ExactEmbeddingSearchLimit {
                                operation: "source_arc_test",
                                ..
                            }
                        )
                    ) => {},
                Err(_) => {
                    return Err(crate::crs::CrsError::invalid(
                        "source arclength failed for a reason other than Work exhaustion",
                    ));
                },
                Ok(_) => {
                    return Err(crate::crs::CrsError::invalid(
                        "the exact-round allowance funded later source-edge work",
                    ));
                },
            }
            assert!(fraction.is_none());
            let recovered = source_arc_ordinates(
                &request,
                || Ok(metric),
                &mut root,
                &mut fraction,
                &mut Unmetered,
            )?;
            assert!(matches!(recovered.z.value(), Some(z) if (7.0..47.0).contains(&z)));
            assert!(matches!(recovered.m.value(), Some(m) if (101.0..701.0).contains(&m)));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn presentation_and_axis_ineligible_source_requests_do_not_acquire_a_metric() {
        const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let state = crate::crs::runtime_state_snapshot().unwrap();
        crate::crs::with_ellipsoid_metric_at(CRS, &[], &state, |metric| {
            let frame = metric.chart_frame();
            let source = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(None))?,
                Point::new_axes(0.0, 70.0, ZOrdinate(None), MOrdinate(None))?,
            ];
            let parameter = ExactRational::from_f64(0.25);
            let mut longitude_accesses = 0;
            let unavailable_request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XYZM, &parameter, || {
                    longitude_accesses += 1;
                    Ok(retained_source_longitude(frame, &source))
                })?;
            let mut metric_accesses = 0;
            let ordinate_less =
                source_arc_ordinates_unmetered(&SourceArcRequest::NoOrdinates, || {
                    metric_accesses += 1;
                    Ok(metric)
                })?;
            let unavailable = source_arc_ordinates_unmetered(&unavailable_request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;
            let xy_request =
                SourceArcRequest::new(frame, &source, CoordinateAxes::XY, &parameter, || {
                    longitude_accesses += 1;
                    Ok(retained_source_longitude(frame, &source))
                })?;
            let xy = source_arc_ordinates_unmetered(&xy_request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;

            assert_eq!(longitude_accesses, 0);
            assert_eq!(metric_accesses, 0);
            assert_eq!(ordinate_less.z.value(), None);
            assert_eq!(ordinate_less.m.value(), None);
            assert_eq!(unavailable.z.value(), None);
            assert_eq!(unavailable.m.value(), None);
            assert_eq!(xy.z.value(), None);
            assert_eq!(xy.m.value(), None);

            let subnormal = ExactRational::from_f64(f64::from_bits(1));
            let quarter = ExactRational::from_f64(0.25);
            let near_zero = subnormal.try_product(&quarter)?;
            let near_one = ExactRational::one().try_subtract(&near_zero)?;
            assert_eq!(near_zero.round()?, 0.0);
            assert_eq!(near_one.round()?, 1.0);
            let interior_start_missing = [
                Point::new_axes(0.0, -30.0, ZOrdinate(Some(7.0)), MOrdinate(None))?,
                Point::new_axes(0.0, 70.0, ZOrdinate(None), MOrdinate(None))?,
            ];
            let near_start_request = SourceArcRequest::new(
                frame,
                &interior_start_missing,
                CoordinateAxes::XYZM,
                &near_zero,
                || Ok(retained_source_longitude(frame, &interior_start_missing)),
            )?;
            let near_end_request = SourceArcRequest::new(
                frame,
                &interior_start_missing,
                CoordinateAxes::XYZM,
                &near_one,
                || Ok(retained_source_longitude(frame, &interior_start_missing)),
            )?;
            let near_start = source_arc_ordinates_unmetered(&near_start_request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;
            let near_end = source_arc_ordinates_unmetered(&near_end_request, || {
                metric_accesses += 1;
                Ok(metric)
            })?;
            assert_eq!(metric_accesses, 0);
            assert_eq!(near_start.z.value(), None);
            assert_eq!(near_end.z.value(), None);
            Ok(())
        })
        .unwrap();
    }
}
