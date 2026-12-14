use std::sync::OnceLock;

use super::operation::MetricOp;
use crate::DistanceUnit;
use crate::broadcast::resolve_selected_metric_at;
use crate::crs::frame::Crs;
use crate::crs::{self, MetricModel, ResolvedMetric};
use crate::geometry::space::{SmallerRegionAdmission, Space};
use crate::geometry::{FrameDependentCachePair, TopologyDomain};
#[cfg(test)]
use crate::test_support::binary_dispatch_counters::metric_context_acquisition;

/// CRS/metric resolution policy for a dispatched operation.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MetricResolver {
    /// Pure topology, IO, or coordinate-space ops — no CRS metric model.
    None,
    /// Antimeridian ops admit their CRS model before row execution; the row
    /// kernel enforces that projected frames have no antimeridian.
    Antimeridian,
    /// Distance/area/length/buffer, linear referencing, and other CRS-aware
    /// measure/constructive ops.
    Metric {
        op: MetricOp,
        unit: Option<DistanceUnit>,
        selection: crs::MetricSelection,
    },
    /// 3D Euclidean measures (`distance_3d`/`length_3d`). Same unit policy as
    /// [`Self::Metric`], but a geographic CRS is rejected rather than measured
    /// geodesically — see [`crate::broadcast::resolve_metric_3d`].
    Metric3d {
        op: MetricOp,
        unit: Option<DistanceUnit>,
    },
    /// Geographic topology borrows its CRS model and resolves the ellipsoid
    /// only after an attributed interior source arc is admitted.
    GeographicCarry,
}

impl MetricResolver {
    /// Attach a call-site ``unit=`` override to a resolver template from
    /// [`crate::dispatch::Operation::resolver`].
    pub(crate) const fn with_unit(self, unit: Option<DistanceUnit>) -> Self {
        match self {
            Self::Metric { op, selection, .. } => Self::Metric {
                op,
                unit,
                selection,
            },
            Self::Metric3d { op, .. } => Self::Metric3d { op, unit },
            Self::Antimeridian => Self::Antimeridian,
            Self::GeographicCarry => Self::GeographicCarry,
            other @ Self::None => other,
        }
    }

    /// Attach the explicit measuring-surface choice to a metric operation.
    pub(crate) const fn with_metric(self, selection: crs::MetricSelection) -> Self {
        match self {
            Self::Metric { op, unit, .. } => Self::Metric {
                op,
                unit,
                selection,
            },
            other @ (Self::None
            | Self::Antimeridian
            | Self::Metric3d { .. }
            | Self::GeographicCarry) => other,
        }
    }

    /// Resolve the metric model and retain its operation-local context.
    ///
    /// The physical metric is acquired lazily after a consumer admits the
    /// source rows that require it, and is shared by subsequent consumers.
    pub(crate) fn resolve_ctx<'a>(
        self,
        frame: &Space,
        scratch: &'a mut MetricScratch,
    ) -> crate::error::Result<MetricCtx<'a>> {
        if matches!(self, Self::GeographicCarry) {
            return self
                .resolve_topology_ctx(frame, scratch)
                .map(|(_, metric)| metric);
        }
        scratch.clear();
        self.resolve_ctx_in_scratch(frame, scratch, None)
    }

    /// Retain a paired operation's metric model under the provider snapshot
    /// used for coordinate agreement and per-operand topology products.
    pub(crate) fn resolve_ctx_at<'a>(
        self,
        frame: &Space,
        scratch: &'a mut MetricScratch,
        state: Option<&std::sync::Arc<crs::RuntimeState>>,
    ) -> crate::error::Result<MetricCtx<'a>> {
        scratch.clear();
        if matches!(self, Self::GeographicCarry) {
            let domain = crate::geometry::topology_domain_at(frame, state.map(AsRef::as_ref))?;
            if !domain.is_geographic() {
                return Ok(MetricCtx::None);
            }
            scratch.crs = frame.crs_owned();
            scratch.state = state.cloned();
            return Ok(MetricCtx::GeographicCarry { scratch });
        }
        self.resolve_ctx_in_scratch(frame, scratch, state.map(AsRef::as_ref))
    }

    fn resolve_ctx_in_scratch<'a>(
        self,
        frame: &Space,
        scratch: &'a mut MetricScratch,
        state: Option<&crs::RuntimeState>,
    ) -> crate::error::Result<MetricCtx<'a>> {
        let model = match self {
            Self::None => return Ok(MetricCtx::None),
            Self::Antimeridian => {
                #[cfg(test)]
                metric_context_acquisition();
                if let Some(state) = state {
                    crs::metric_model_at(frame.crs_str(), state)?;
                } else {
                    crs::metric_model(frame.crs_str())?;
                }
                return Ok(MetricCtx::Antimeridian);
            },
            Self::GeographicCarry => {
                let (_, metric) = self.resolve_topology_ctx(frame, scratch)?;
                return Ok(metric);
            },
            Self::Metric {
                op,
                unit,
                selection,
            } => resolve_selected_metric_at(frame, selection, unit, op, state)?,
            Self::Metric3d { op, unit } => {
                crate::broadcast::resolve_metric_3d(frame.crs_str(), unit, op, state)?
            },
        };
        if matches!(&model, MetricModel::Geodesic {
            sphere: Some(_),
            ..
        }) {
            let source_state = match &model {
                MetricModel::Geodesic { state, .. } => std::sync::Arc::clone(state),
                MetricModel::Planar { .. } => unreachable!("a sphere has a geographic model"),
            };
            scratch.state = Some(source_state);
            scratch.source_metric = Some(OnceLock::new());
        }
        let model = scratch.model.get_or_init(|| model);
        Ok(MetricCtx::Metric { model, scratch })
    }

    pub(crate) fn resolve_topology_ctx<'a>(
        self,
        frame: &Space,
        scratch: &'a mut MetricScratch,
    ) -> crate::error::Result<(TopologyDomain, MetricCtx<'a>)> {
        if matches!(self, Self::GeographicCarry) {
            scratch.clear();
            if frame.crs_str().is_none() {
                return Ok((TopologyDomain::Cartesian, MetricCtx::None));
            }
            // The WGS84 topology shortcut does not pin its PROJ ellipsoid.
            let state = crs::runtime_state_snapshot()?;
            let domain = crate::geometry::topology_domain_at(frame, Some(&state))?;
            if !domain.is_geographic() {
                return Ok((domain, MetricCtx::None));
            }
            scratch.crs = frame.crs_owned();
            scratch.state = Some(state);
            return Ok((domain, MetricCtx::GeographicCarry { scratch }));
        }
        if matches!(self, Self::None) {
            scratch.clear();
            return Ok((crate::geometry::topology_domain(frame)?, MetricCtx::None));
        }
        scratch.clear();
        let state = frame
            .crs_str()
            .map(|_| crs::runtime_state_snapshot())
            .transpose()?;
        let domain = crate::geometry::topology_domain_at(frame, state.as_deref())?;
        let metric = self.resolve_ctx_in_scratch(frame, scratch, state.as_deref())?;
        Ok((domain, metric))
    }
}

#[derive(Default)]
pub(crate) struct MetricScratch {
    model: OnceLock<MetricModel>,
    metric: OnceLock<ResolvedMetric>,
    /// Derived scale-normalized metric shared by rows in this operation.
    unit_metric: OnceLock<crate::crs::GeodesicMetric>,
    crs: Option<Crs>,
    state: Option<std::sync::Arc<crate::crs::RuntimeState>>,
    source_metric: Option<OnceLock<crate::crs::GeodesicMetric>>,
}

impl MetricScratch {
    /// Rank coordinate-only rings using the target frame and its own ellipsoid.
    /// Wire readers and explicit reinterpretation must make the same side choice.
    pub(crate) fn smaller_regions(
        &mut self,
        target: &Space,
    ) -> crate::error::Result<SmallerRegionAdmission<'_, crs::GeodesicMetric>> {
        let (domain, metric) =
            MetricResolver::GeographicCarry.resolve_topology_ctx(target, self)?;
        let frame = match domain {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian => {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "the smaller ring convention requires a geographic model",
                ));
            },
        };
        let metric = metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::geometry::GeometryErrorKind::message(
                "the smaller ring convention requires a geographic CRS metric",
            )
        })?;
        Ok(SmallerRegionAdmission::new(target.model(), frame, metric))
    }

    fn clear(&mut self) {
        self.metric.take();
        self.unit_metric.take();
        self.model.take();
        self.crs = None;
        self.state = None;
        self.source_metric = None;
    }

    fn metric_model(&self) -> crate::error::Result<&MetricModel> {
        self.model
            .get_or_try_init(|| match (self.crs.as_deref(), self.state.as_deref()) {
                (Some(crs), state) => crs::metric_model_at(
                    Some(crs),
                    state.expect("CRS-bearing GeographicCarry retains its operation snapshot"),
                ),
                (None, _) => Ok(MetricModel::COORDINATE),
            })
    }

    fn resolved_metric(&self) -> crate::error::Result<&ResolvedMetric> {
        let model = self.metric_model()?;
        self.metric
            .get_or_try_init(|| ResolvedMetric::from_model(model))
    }

    fn source_chart_metric(
        &self,
        source_crs: &str,
    ) -> crate::error::Result<&crate::crs::GeodesicMetric> {
        let source_metric = self
            .source_metric
            .as_ref()
            .expect("source metric access follows planar/geographic admission");
        let state = self
            .state
            .as_deref()
            .expect("source metric admission retains its operation runtime snapshot");
        source_metric.get_or_try_init(|| {
            let model = crs::metric_model_at(Some(source_crs), state)?;
            crate::crs::GeodesicMetric::from_model(&model)
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum MetricCtx<'a> {
    None,
    Antimeridian,
    GeographicCarry {
        scratch: &'a MetricScratch,
    },
    Metric {
        model: &'a MetricModel,
        scratch: &'a MetricScratch,
    },
}

impl<'a> MetricCtx<'a> {
    /// Operation snapshot retained during source topology admission.
    pub(crate) fn runtime_state(self) -> Option<&'a crs::RuntimeState> {
        match self {
            Self::Metric {
                model: MetricModel::Geodesic { state, .. },
                ..
            } => Some(state),
            Self::Metric { scratch, .. } | Self::GeographicCarry { scratch } => {
                scratch.state.as_deref()
            },
            Self::None | Self::Antimeridian => None,
        }
    }

    /// The metric model a metric-resolved kernel is entitled to — the ONE
    /// spelling of the "registry said this op resolves a metric" invariant
    /// (14 kernels used to hand-roll this match with per-op error strings).
    pub(crate) fn require_model(self, op: MetricOp) -> crate::error::Result<&'a MetricModel> {
        match self {
            Self::Metric { model, .. } => Ok(model),
            Self::GeographicCarry { scratch } => scratch.metric_model(),
            Self::None | Self::Antimeridian => Err(crate::crs::CrsError::invalid(format!(
                "internal dispatch error: {} missing metric context",
                op.name()
            ))),
        }
    }

    /// The resolved metric a metric-resolved kernel is entitled to; the
    /// measure-kernel sibling of [`Self::require_model`].
    pub(crate) fn require_resolved(self, op: MetricOp) -> crate::error::Result<&'a ResolvedMetric> {
        match self {
            Self::Metric { scratch, .. } | Self::GeographicCarry { scratch } => {
                scratch.resolved_metric()
            },
            Self::None | Self::Antimeridian => Err(crate::crs::CrsError::invalid(format!(
                "internal dispatch error: {} missing metric context",
                op.name()
            ))),
        }
    }

    pub(crate) fn geographic_chart_metric(
        self,
    ) -> crate::error::Result<Option<&'a crate::crs::GeodesicMetric>> {
        let resolved = match self {
            Self::Metric { scratch, .. } | Self::GeographicCarry { scratch } => {
                scratch.resolved_metric()?
            },
            Self::None | Self::Antimeridian => return Ok(None),
        };
        Ok(match resolved {
            ResolvedMetric::Geodesic(metric) => Some(metric),
            ResolvedMetric::Planar { .. } => None,
        })
    }

    /// Borrow the semi-major-normalized selected surface for scale-safe kernels.
    ///
    /// The operation scratch constructs it once, so packed/gathered row kernels
    /// reuse the same derived metric rather than rebuilding a geodesic per row.
    pub(crate) fn unit_geographic_chart_metric(
        self,
    ) -> crate::error::Result<Option<&'a crate::crs::GeodesicMetric>> {
        let scratch = match self {
            Self::Metric { scratch, .. } | Self::GeographicCarry { scratch } => scratch,
            Self::None | Self::Antimeridian => return Ok(None),
        };
        match scratch.resolved_metric()? {
            ResolvedMetric::Geodesic(metric) => Ok(Some(
                scratch.unit_metric.get_or_init(|| metric.unit_surface()),
            )),
            ResolvedMetric::Planar { .. } => Ok(None),
        }
    }

    /// Resolve the source CRS ellipsoid independently of a metric override.
    pub(crate) fn source_chart_metric(
        self,
        source_crs: Option<&str>,
    ) -> crate::error::Result<Option<&'a crate::crs::GeodesicMetric>> {
        match self {
            Self::Metric { scratch, .. } => match scratch.resolved_metric()? {
                ResolvedMetric::Geodesic(metric) if metric.sphere.is_some() => {
                    let source_crs = source_crs.expect("a spherical metric has a geographic CRS");
                    scratch.source_chart_metric(source_crs).map(Some)
                },
                ResolvedMetric::Geodesic(metric) => Ok(Some(metric)),
                ResolvedMetric::Planar { .. } => Ok(None),
            },
            Self::GeographicCarry { .. } => self.geographic_chart_metric(),
            Self::None | Self::Antimeridian => Ok(None),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Lane {
    Scalar,
    Array(usize),
}

impl Lane {
    pub(crate) const fn row(self) -> usize {
        match self {
            Self::Scalar => 0,
            Self::Array(row) => row,
        }
    }

    pub(crate) const fn is_array(self) -> bool {
        matches!(self, Self::Array(_))
    }
}

/// A unary kernel producing one `f64` per geometry — the shape every
/// CRS-aware measure (`area`, `length`, `length_3d`) shares.
pub(crate) type UnaryMeasureKernel =
    fn(&crate::geometry::PreparedPlan, &MetricRowContext<'_>) -> crate::error::Result<f64>;

/// Per-row metric and dispatch state.
pub(crate) struct MetricRowContext<'a> {
    pub frame: &'a Space,
    pub domain: TopologyDomain,
    pub metric: MetricCtx<'a>,
    pub lane: Lane,
    /// Present when this binary lane owns prepared operand sidecars.
    pub frame_caches: Option<&'a FrameDependentCachePair<'a>>,
}

impl MetricRowContext<'_> {
    pub(crate) fn with_source_arc_capture_for_axes<T>(
        &self,
        output_axes: crate::geometry::CoordinateAxes,
        publish: impl FnOnce(
            &crate::geometry::SourceArcCapture<'_, '_, crate::crs::GeodesicMetric>,
        ) -> crate::error::Result<T>,
    ) -> crate::error::Result<T> {
        if self.domain.is_geographic() && (output_axes.has_z() || output_axes.has_m()) {
            self.with_source_arc_context(|source_context| {
                let capture = crate::geometry::SourceArcCapture::with_context(source_context);
                publish(&capture)
            })
        } else {
            publish(&crate::geometry::SourceArcCapture::none())
        }
    }

    pub(crate) fn with_source_arc_context<T>(
        &self,
        publish: impl FnOnce(
            &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
        ) -> crate::error::Result<T>,
    ) -> crate::error::Result<T> {
        #[cfg(test)]
        crate::geometry::record_root_work(crate::geometry::RootWorkEvent::SourceContextSetup);
        if !self.domain.is_geographic() {
            return publish(&crate::geometry::SourceArcContext::cartesian());
        }
        let metric_access = || {
            self.metric
                .source_chart_metric(self.frame.crs_str())?
                .ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic source-ordinate samples require the operation's CRS metric",
                    )
                })
        };
        let source_context =
            crate::geometry::SourceArcContext::new(self.domain, Some(&metric_access));
        publish(&source_context)
    }
}

pub(crate) struct LinearReferenceRow<'a> {
    pub lane: Lane,
    /// Model and frame interpreting the source line's retained edges.
    pub domain: TopologyDomain,
    pub metric: &'a ResolvedMetric,
    pub cache: &'a crate::geometry::FrameDependentCaches,
}

/// Search a retained fixed target for distance or a threshold witness in the same units.
pub(crate) type SelectedSupportSearch<'a> = dyn Fn(
        crate::geometry::Point,
        Option<f64>,
    ) -> crate::error::Result<(Option<f64>, crate::geometry::DwithinOutcome)>
    + 'a;

pub(crate) struct GeodesicBinaryRow<'a> {
    pub metric: &'a crate::crs::GeodesicMetric,
    pub domain: TopologyDomain,
    pub left_cache: &'a crate::geometry::FrameDependentCaches,
    pub right_cache: &'a crate::geometry::FrameDependentCaches,
    /// Operation-local selected support for a fixed geographic target.
    pub selected_search: Option<&'a SelectedSupportSearch<'a>>,
}

#[cfg(test)]
mod tests {
    use super::{MetricCtx, MetricResolver, MetricScratch};
    use crate::crs::frame::Frame;
    use crate::crs::{MetricModel, ResolvedMetric};
    use crate::dispatch::MetricOp;
    use crate::geometry::TopologyDomain;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::test_support::binary_dispatch_counters;

    const NON_WGS84_CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";

    fn test_frame(crs: Option<&str>) -> Space {
        crs.map_or_else(Space::default, |crs| Space::planar(Frame::Crs(crs.into())))
    }

    fn chart_frame(crs: &str) -> Space {
        Space::restored(Frame::Crs(crs.into()), GeometryModel::Chart)
    }

    fn planar_offset_resolver() -> MetricResolver {
        MetricResolver::Metric {
            op: MetricOp::OffsetCurve,
            unit: None,
            selection: crate::crs::MetricSelection::Cartesian,
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_measurement_lazily_resolves_source_ellipsoid_at_admission_snapshot() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        binary_dispatch_counters::reset();
        let frame = chart_frame(NON_WGS84_CRS);
        let mut scratch = MetricScratch::default();
        let (domain, metric) = MetricResolver::Metric {
            op: MetricOp::OffsetCurve,
            unit: None,
            selection: crate::crs::MetricSelection::Sphere(Some(
                crate::crs::SphereRadius::new(1_000_000.0).unwrap(),
            )),
        }
        .resolve_topology_ctx(&frame, &mut scratch)
        .unwrap();
        let MetricCtx::Metric {
            scratch: context_scratch,
            ..
        } = metric
        else {
            panic!("spherical measurement receives its admitted metric context");
        };

        assert!(matches!(domain, TopologyDomain::Chart(_)));
        assert!(matches!(
            metric.require_model(MetricOp::OffsetCurve).unwrap(),
            MetricModel::Geodesic {
                sphere: Some(_),
                ..
            }
        ));
        assert!(context_scratch.metric.get().is_none());
        assert!(matches!(
            metric.require_resolved(MetricOp::OffsetCurve).unwrap(),
            ResolvedMetric::Geodesic(metric)
                if metric.geodesic.a.to_bits() == 1_000_000.0_f64.to_bits()
        ));
        assert!(
            context_scratch
                .source_metric
                .as_ref()
                .is_some_and(|slot| slot.get().is_none())
        );
        let state = context_scratch
            .state
            .as_deref()
            .expect("geographic source snapshot");
        let generation = state.generation;
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1
        );

        let source_metric = metric
            .source_chart_metric(frame.crs_str())
            .unwrap()
            .expect("eligible Native source metric");
        assert_eq!(source_metric.geodesic.a, 7_000_000.0);
        assert_eq!(source_metric.geodesic.f, 1.0 / 150.0);
        assert_eq!(source_metric.state.generation, generation);
        assert!(matches!(
            metric.require_model(MetricOp::OffsetCurve).unwrap(),
            MetricModel::Geodesic {
                sphere: Some(_),
                ..
            }
        ));
        assert!(matches!(
            metric.require_resolved(MetricOp::OffsetCurve).unwrap(),
            ResolvedMetric::Geodesic(metric)
                if metric.geodesic.a.to_bits() == 1_000_000.0_f64.to_bits()
        ));
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geodesic_operation_reuses_its_resolved_metric_for_source_carry() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        binary_dispatch_counters::reset();
        let frame = chart_frame(NON_WGS84_CRS);
        let mut scratch = MetricScratch::default();
        let (domain, metric) = MetricResolver::Metric {
            op: MetricOp::OffsetCurve,
            unit: None,
            selection: crate::crs::MetricSelection::Default,
        }
        .resolve_topology_ctx(&frame, &mut scratch)
        .unwrap();
        let MetricCtx::Metric {
            scratch: context_scratch,
            ..
        } = metric
        else {
            panic!("geographic offset receives its resolved metric context");
        };

        assert!(matches!(domain, TopologyDomain::Chart(_)));
        let ResolvedMetric::Geodesic(operation_metric) =
            metric.require_resolved(MetricOp::OffsetCurve).unwrap()
        else {
            panic!("geographic operation resolves its geodesic metric");
        };
        let source_metric = metric
            .source_chart_metric(frame.crs_str())
            .unwrap()
            .expect("source carry reuses the operation metric");

        assert!(std::ptr::eq(operation_metric, source_metric));
        assert!(context_scratch.source_metric.is_none());
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1
        );
    }

    #[test]
    fn planar_source_metric_is_absent_without_a_geographic_domain() {
        binary_dispatch_counters::reset();
        let frame = test_frame(None);
        let mut scratch = MetricScratch::default();
        let (domain, metric) = planar_offset_resolver()
            .resolve_topology_ctx(&frame, &mut scratch)
            .unwrap();
        let MetricCtx::Metric {
            scratch: context_scratch,
            ..
        } = metric
        else {
            panic!("CRS-free offset receives its planar metric context");
        };

        assert!(matches!(domain, TopologyDomain::Cartesian));
        assert!(context_scratch.source_metric.is_none());
        assert!(
            metric
                .source_chart_metric(frame.crs_str())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            0
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn projected_planar_source_metric_is_not_admitted() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        binary_dispatch_counters::reset();
        let frame = test_frame(Some("EPSG:3857"));
        let mut scratch = MetricScratch::default();
        let (domain, metric) = planar_offset_resolver()
            .resolve_topology_ctx(&frame, &mut scratch)
            .unwrap();
        let MetricCtx::Metric {
            scratch: context_scratch,
            ..
        } = metric
        else {
            panic!("projected offset receives its planar metric context");
        };

        assert!(matches!(domain, TopologyDomain::Cartesian));
        assert!(context_scratch.source_metric.is_none());
        assert!(
            metric
                .source_chart_metric(frame.crs_str())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1
        );
    }

    #[rstest::rstest]
    #[case::epsg_4326("EPSG:4326")]
    #[case::epsg_4979("EPSG:4979")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn wgs84_geographic_carry_captures_runtime_before_lazy_metric_resolution(
        #[case] code: &'static str,
    ) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();

        binary_dispatch_counters::reset();
        let frame = chart_frame(code);
        let mut scratch = MetricScratch::default();
        let (domain, metric) = MetricResolver::GeographicCarry
            .resolve_topology_ctx(&frame, &mut scratch)
            .unwrap();
        let MetricCtx::GeographicCarry {
            scratch: context_scratch,
        } = metric
        else {
            panic!("WGS84 carry retains its operation scratch");
        };

        assert!(matches!(domain, TopologyDomain::Chart(_)), "{code}");
        assert!(context_scratch.state.is_some(), "{code}");
        assert!(context_scratch.model.get().is_none(), "{code}");
        assert!(context_scratch.metric.get().is_none(), "{code}");
        assert!(context_scratch.source_metric.is_none(), "{code}");
        let generation = context_scratch.state.as_ref().unwrap().generation;
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1,
            "{code}"
        );

        let source_metric = metric
            .geographic_chart_metric()
            .unwrap()
            .expect("geographic carry metric");
        assert_eq!(source_metric.state.generation, generation, "{code}");
        assert_eq!(
            binary_dispatch_counters::snapshot().runtime_state_snapshots,
            1,
            "{code}"
        );
    }
}
