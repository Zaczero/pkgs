use std::sync::Arc;

use geographiclib_rs::Geodesic;

use crate::crs::geodesic::{
    AuthalicSeries, CrsError, CrsInfo, EllipsoidMetric, Result, ensure_geodesic_lonlat_crs_at,
    ensure_geographic_domain_in_frame, normalize, with_geodesic_cache_at,
    with_geodesic_chart_cache_at,
};
use crate::crs::{RuntimeState, info_with_state};
use crate::geographic::GeographicFrame;
use crate::geometry::Shape;
use crate::geometry::numerics::product::ExactSign;
#[cfg(test)]
use crate::test_support::linear_reference_counters;
use crate::text::str_contains_ignore_ascii_case;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct PositiveFiniteScale(f64);

impl PositiveFiniteScale {
    pub(crate) const ONE: Self = Self(1.0);

    fn try_new(unit: f64, error: impl FnOnce(&str) -> crate::error::Error) -> Result<Self> {
        if unit.is_finite() && unit > 0.0 {
            Ok(Self(unit))
        } else {
            Err(error(
                "axis linear-unit factor is not a positive finite value",
            ))
        }
    }

    pub(crate) const fn get(self) -> f64 {
        self.0
    }

    /// Restore a scale emitted by an already-admitted retained value.
    pub(crate) const fn from_retained(value: f64) -> Self {
        Self(value)
    }
}

fn ensure_positive_finite_linear_unit(
    unit: f64,
    error: impl FnOnce(&str) -> crate::error::Error,
) -> Result<PositiveFiniteScale> {
    PositiveFiniteScale::try_new(unit, error)
}

/// A selected measuring sphere before its radius has been resolved.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SelectedSphere {
    /// Derive the authalic radius from the original CRS ellipsoid.
    Authalic,
    /// Use the caller's positive finite radius in metres.
    Radius(crate::crs::SphereRadius),
}

impl SelectedSphere {
    /// Resolve the measuring radius using the captured CRS runtime state.
    pub(crate) fn resolve(
        self,
        crs: &str,
        state: &RuntimeState,
    ) -> Result<crate::crs::SphereRadius> {
        match self {
            Self::Radius(radius) => Ok(radius),
            Self::Authalic => {
                let info = info_with_state(crs, state)?;
                let ellipsoid = info.ellipsoid.as_ref().ok_or_else(|| {
                    CrsError::invalid(format!(
                        "{crs} does not expose an ellipsoid for authalic measurement"
                    ))
                })?;
                let radius =
                    authalic_radius(ellipsoid.semi_major_metre, ellipsoid.semi_minor_metre)?;
                crate::crs::SphereRadius::new(radius).ok_or_else(|| {
                    CrsError::invalid("the CRS authalic radius is not positive and finite")
                })
            },
        }
    }
}

/// Authalic radius from finite positive ellipsoid axes, without squared axes.
///
/// The oblate and prolate formulas are homogeneous in the axes. Near a
/// sphere their normalized eccentricity tends to zero and the ratio tends
/// to one; extreme axis ratios use logarithms or an axis geometric mean.
fn authalic_radius(a: f64, b: f64) -> Result<f64> {
    if !(a.is_finite() && a > 0.0 && b.is_finite() && b > 0.0) {
        return Err(CrsError::invalid(
            "authalic measurement requires finite positive ellipsoid axes",
        ));
    }
    if a.to_bits() == b.to_bits() {
        return Ok(a);
    }
    if b < a {
        let ratio = b / a;
        let eccentricity = ((1.0 - ratio) * (1.0 + ratio)).sqrt();
        let correction = if eccentricity.to_bits() == 0.0_f64.to_bits() {
            1.0
        } else if ratio.to_bits() == 0.0_f64.to_bits() {
            0.0
        } else {
            let inverse = if eccentricity < 1.0 {
                eccentricity.atanh() / eccentricity
            } else {
                std::f64::consts::LN_2 - ratio.ln()
            };
            ratio * ratio * inverse
        };
        return Ok(a * f64::midpoint(1.0, correction).sqrt());
    }
    let ratio = a / b;
    let eccentricity = ((1.0 - ratio) * (1.0 + ratio)).sqrt();
    let factor = if eccentricity.to_bits() == 0.0_f64.to_bits() {
        1.0
    } else {
        eccentricity.atan2(ratio) / eccentricity
    };
    let equatorial = a * std::f64::consts::FRAC_1_SQRT_2;
    let polar = (a.sqrt() * (factor * 0.5).sqrt()) * b.sqrt();
    Ok(equatorial.hypot(polar))
}

/// The single source of truth for CRS-aware metric selection: geographic
/// operations use their CRS ellipsoid, projected geometry uses native linear
/// units, CRS-free geometry uses raw coordinate units, and explicit meters use
/// the CRS linear factor. Shape measures and point-set distances retain their
/// distinct chart-edge and geodesic models.
#[derive(Debug, Clone)]
pub(crate) enum MetricModel {
    /// Planar/Cartesian. `to_metre` is the active metric scale: `1.0` when the
    /// public unit is native linear units, or the projected CRS's linear
    /// axis factor for explicit `unit='meters'` (e.g. `0.3048…` for a
    /// US-survey-foot CRS). Scale outputs by `to_metre` (`to_metre²` for area)
    /// and divide inputs in the active metric unit by `to_metre`.
    Planar { to_metre: PositiveFiniteScale },
    /// Geodesic on the named (normalized) CRS's ellipsoid; results in meters.
    Geodesic {
        #[expect(
            clippy::rc_buffer,
            reason = "Arc<str> has no fallible constructor; the CRS text is allocated fallibly and then shared"
        )]
        crs: Arc<String>,
        frame: GeographicFrame,
        state: Arc<crate::crs::RuntimeState>,
        /// A selected sphere, or None for the CRS ellipsoid.
        sphere: Option<SelectedSphere>,
    },
}

impl MetricModel {
    /// Raw coordinate units (CRS-free): a meter is one coordinate unit.
    pub(crate) const COORDINATE: Self = Self::Planar {
        to_metre: PositiveFiniteScale::ONE,
    };

    /// A meter-denominated `distance` expressed in active coordinate units, for the
    /// envelope/R-tree prefilters that walk coordinate space directly. `None`
    /// for a geodesic model, where a meter radius has no fixed coordinate-space
    /// size and the caller must fall back to a per-pair geodesic test.
    pub(crate) fn coordinate_radius(&self, distance: f64) -> Option<f64> {
        match self {
            Self::Planar { to_metre } => Some(distance / to_metre.get()),
            Self::Geodesic { .. } => None,
        }
    }

    /// Meters per coordinate unit for coordinate-ordered metrics (`1.0` for raw
    /// coordinate units or a geodesic model), so envelope bounds compare
    /// against metric distances.
    pub(crate) const fn coordinate_scale(&self) -> f64 {
        match self {
            Self::Geodesic { .. } => 1.0,
            Self::Planar { to_metre } => to_metre.get(),
        }
    }
}

/// Batch-resolved ellipsoid payload owned by [`ResolvedMetric`]. The geodesic
/// and its cached authalic series are resolved (CRS-kind check, thread-cache
/// refresh, normalization, geodesic-cache lookup) once and carried by value, so
/// a per-row/per-pair loop pays zero CRS-resolution cost. The payload is
/// trivially `Send`, sidestepping the thread-local cache borrow that a borrowed
/// metric would hold across a GIL-released loop.
#[derive(Clone)]
pub(crate) struct GeodesicMetric {
    #[expect(
        clippy::rc_buffer,
        reason = "Arc<str> has no fallible constructor; the CRS text is allocated fallibly and then shared"
    )]
    pub(crate) crs: Arc<String>,
    pub(crate) geodesic: Box<Geodesic>,
    pub(crate) authalic_series: AuthalicSeries,
    pub(crate) frame: GeographicFrame,
    pub(crate) state: Arc<crate::crs::RuntimeState>,
    /// Selected sphere; source ordinate interpolation still uses the CRS ellipsoid.
    pub(crate) sphere: Option<crate::crs::SphereRadius>,
}

impl GeodesicMetric {
    /// Same measuring surface and native frame with semi-major axis one.
    ///
    /// Length and area rankings are invariant under this common positive scale.
    /// Physical lengths are `a` times the returned metric's lengths. This is a
    /// measurement-only normalization, never a source-ordinate interpolation law.
    pub(crate) fn unit_surface(&self) -> Self {
        let geodesic = Box::new(Geodesic::new(1.0, self.geodesic.f));
        let authalic_series = AuthalicSeries::new(&geodesic);
        let sphere = self
            .sphere
            .map(|_| crate::crs::SphereRadius::new(1.0).expect("positive unit radius"));
        Self {
            crs: Arc::clone(&self.crs),
            geodesic,
            authalic_series,
            frame: self.frame,
            state: Arc::clone(&self.state),
            sphere,
        }
    }

    /// Use the same surface shape with a finite positive Circle search axis.
    ///
    /// Coordinate framing and the captured CRS runtime remain unchanged.
    /// Sphere selection remains explicit so source ordinates still use the
    /// original CRS ellipsoid rather than the measuring sphere.
    pub(crate) fn scaled_surface(&self, axis: f64) -> Self {
        debug_assert!(axis.is_finite() && axis > 0.0);
        let geodesic = Geodesic::new(axis, self.geodesic.f);
        let crs = Arc::clone(&self.crs);
        let authalic_series = AuthalicSeries::new(&geodesic);
        Self {
            crs,
            geodesic: Box::new(geodesic),
            authalic_series,
            frame: self.frame,
            state: Arc::clone(&self.state),
            sphere: self.sphere.map(|_| {
                crate::crs::SphereRadius::new(axis)
                    .expect("circle search axis is positive and finite")
            }),
        }
    }

    /// Restore an already-selected surface and angular frame from retained data.
    ///
    /// The stored axes were admitted before serialization and determine the
    /// geodesic; no CRS lookup or authalic selection is repeated. The runtime
    /// snapshot only owns later cache use.
    pub(crate) fn from_retained(
        crs: &str,
        frame: GeographicFrame,
        semi_major: f64,
        flattening: f64,
        sphere: Option<crate::crs::SphereRadius>,
    ) -> Result<Self> {
        let geodesic = Geodesic::new(semi_major, flattening);
        let crs = Arc::new(crs.to_owned());
        let authalic_series = AuthalicSeries::new(&geodesic);
        Ok(Self {
            crs,
            geodesic: Box::new(geodesic),
            authalic_series,
            frame,
            state: crate::crs::runtime_state_snapshot()?,
            sphere,
        })
    }

    /// Resolve a model whose ellipsoid is the selected measuring surface.
    pub(crate) fn from_selected_model(model: &MetricModel) -> Result<Self> {
        let metric = Self::from_model(model)?;
        metric.ensure_measuring_surface()?;
        Ok(metric)
    }

    /// Admit this resolved surface for physical measurement.
    ///
    /// Source-ordinate transport may use a CRS ellipsoid without selecting
    /// that ellipsoid as the measurement surface.
    pub(crate) fn ensure_measuring_surface(&self) -> Result<()> {
        ensure_measuring_geodesic(&self.geodesic)
    }

    /// Measuring radius when this metric's spheroid is spherical.
    pub(crate) fn spherical_radius(&self) -> Option<crate::crs::SphereRadius> {
        self.sphere
            .or_else(|| crate::crs::SphereRadius::from_geodesic(&self.geodesic))
    }

    /// Numerical policy for the point-distance kernel selected by this surface.
    ///
    /// The zero-flattening path uses wide native spherical positions whether
    /// the sphere was explicitly selected or came from the CRS.
    pub(crate) fn point_distance_policy(
        &self,
        distance: f64,
    ) -> crate::geometry::GeodesicNumericalPolicy {
        if crate::crs::SphereRadius::from_geodesic(&self.geodesic).is_some() {
            crate::geometry::GeodesicNumericalPolicy::local_sphere(distance)
        } else {
            crate::geometry::GeodesicNumericalPolicy::new(self.geodesic.a)
        }
    }

    /// Resolve the original CRS ellipsoid when this operation measures on a sphere.
    pub(crate) fn source_ordinate_metric(&self) -> Result<Option<Self>> {
        if self.sphere.is_none() {
            return Ok(None);
        }
        let source = MetricModel::Geodesic {
            crs: Arc::clone(&self.crs),
            frame: self.frame,
            state: Arc::clone(&self.state),
            sphere: None,
        };
        Self::from_model(&source).map(Some)
    }

    /// Lend the original CRS ellipsoid to source-field resolution.
    ///
    /// A selected sphere changes measurement but not source-curve ordinate
    /// interpolation. Its source ellipsoid is resolved only if requested.
    pub(crate) fn with_original_source_context<T>(
        &self,
        domain: crate::geometry::TopologyDomain,
        publish: impl FnOnce(&crate::geometry::SourceArcContext<'_, '_, Self>) -> T,
    ) -> T {
        let source = std::sync::OnceLock::new();
        let access = || {
            if self.sphere.is_none() {
                Ok(self)
            } else {
                source.get_or_try_init(|| {
                    Ok(self
                        .source_ordinate_metric()?
                        .expect("a selected sphere resolves its source ellipsoid"))
                })
            }
        };
        publish(&crate::geometry::SourceArcContext::new(
            domain,
            Some(&access),
        ))
    }

    pub(crate) fn from_model(model: &MetricModel) -> Result<Self> {
        let MetricModel::Geodesic {
            crs,
            frame,
            state,
            sphere,
        } = model
        else {
            return Err(CrsError::invalid("expected a geodesic metric model"));
        };
        ensure_geodesic_lonlat_crs_at(crs, state)?;
        let sphere = sphere
            .map(|sphere| sphere.resolve(crs, state))
            .transpose()?;
        let (geodesic, authalic_series) = if let Some(radius) = sphere {
            let geodesic = Geodesic::new(radius.get(), 0.0);
            let series = AuthalicSeries::new(&geodesic);
            (Box::new(geodesic), series)
        } else {
            with_geodesic_chart_cache_at(
                crs,
                state,
                |error| error,
                |geodesic, series| Ok((Box::new(*geodesic), *series)),
            )?
        };
        Ok(Self {
            crs: Arc::clone(crs),
            geodesic,
            authalic_series,
            frame: *frame,
            state: Arc::clone(state),
            sphere,
        })
    }

    /// Global bound on the ellipsoid's principal radii of curvature.
    ///
    /// Oblate surfaces attain the larger bound at the poles; prolate surfaces
    /// attain it at the equator. Geographic construction tolerances use this
    /// bound when converting an angular step into a physical displacement.
    pub(crate) fn maximum_principal_radius(&self) -> f64 {
        let semi_major = self.geodesic.a;
        let flattening = self.geodesic.f;
        if flattening >= 0.0 {
            semi_major / (1.0 - flattening)
        } else {
            let axis_ratio = 1.0 - flattening;
            semi_major * axis_ratio * axis_ratio
        }
    }

    /// Physical cover of a nonnegative normal-sphere angular displacement.
    ///
    /// The measuring surface has already been admitted as spherical or oblate.
    /// Scale the angle before the axis, so an overflowing curvature radius
    /// cannot spoil an otherwise finite displacement bound.
    pub(crate) fn normal_displacement_upper(&self, angle: f64) -> f64 {
        if angle == 0.0 {
            return 0.0;
        }
        let ratio = (1.0 - self.geodesic.f).next_down();
        let scaled_angle = (angle / ratio).next_up();
        (self.geodesic.a * scaled_angle).next_up()
    }

    /// Bound a nonnegative exact angular displacement after surface scaling.
    ///
    /// Sub-binary64 angles remain exact until scaling; ordinary angular
    /// magnitudes use the existing floating-point cover.
    pub(crate) fn exact_normal_displacement_upper(
        &self,
        angle: &crate::geometry::ExactRational,
    ) -> Result<f64> {
        use crate::geometry::ExactRational;

        if angle.sign() == ExactSign::Zero {
            return Ok(0.0);
        }
        let rounded_angle = angle.round()?;
        if rounded_angle.is_normal() {
            return Ok(self.normal_displacement_upper(rounded_angle.next_up()));
        }
        let ratio = (1.0 - self.geodesic.f).next_down();
        let physical = angle
            .try_product(&ExactRational::from_f64(self.geodesic.a))?
            .try_quotient(&ExactRational::from_f64(ratio))?;
        match physical.round() {
            Ok(value) if value.is_finite() => {
                let represented = ExactRational::from_f64(value);
                Ok(if represented.try_cmp(&physical)?.is_lt() {
                    value.next_up()
                } else {
                    value
                })
            },
            Ok(_) => Ok(f64::INFINITY),
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::ExactCoordinateOutOfRange
                    )
                ) =>
            {
                Ok(f64::INFINITY)
            },
            Err(error) => Err(error),
        }
    }

    /// Practical spherical allowance for publishing a geographic position.
    ///
    /// Compare the intended geographic point with its native-frame roundtrip,
    /// then scale an angular ULP budget before narrowing to a physical distance.
    pub(crate) fn spherical_roundtrip_allowance(
        &self,
        geographic: crate::geometry::Point,
        native: crate::geometry::Point,
    ) -> Result<f64> {
        use crate::geometry::ExactDyadic;

        let radius = self
            .spherical_radius()
            .expect("spherical allowance requires a spherical metric");
        let round_trip = self
            .frame
            .to_geodesic_point(native)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let displacement =
            if crate::geometry::same_topological_coordinate(geographic.x, round_trip.x)
                && crate::geometry::same_topological_coordinate(geographic.y, round_trip.y)
            {
                ExactDyadic::zero()
            } else {
                crate::crs::spherical_point_distance_wide(
                    GeographicFrame::crs84(),
                    radius,
                    geographic,
                    round_trip,
                )?
            };
        let ulp = |value: f64| {
            (value.next_up() - value)
                .abs()
                .max((value - value.next_down()).abs())
        };
        let angular = ExactDyadic::from_f64(ulp(geographic.x))
            .try_add(ExactDyadic::from_f64(ulp(geographic.y)))?
            .try_product(&ExactDyadic::from_f64(64.0 * std::f64::consts::PI / 180.0))?
            .try_product(&ExactDyadic::from_f64(radius.get()))?;
        let allowance =
            crate::geometry::round_nonnegative_distance(displacement.try_add(angular)?)?;
        Ok(if allowance.is_finite() {
            allowance.next_up()
        } else {
            allowance
        })
    }
}

/// Admit a geodesic only when it is selected as a physical measuring surface.
pub(crate) fn ensure_measuring_geodesic(geodesic: &Geodesic) -> Result<()> {
    if geodesic.f < 0.0 {
        return Err(CrsError::invalid(
            "physical measurements require a spherical or oblate ellipsoid",
        ));
    }
    Ok(())
}

pub(crate) fn with_geographic_metric_erased_at<T, E>(
    crs: &str,
    shapes: &[&Shape],
    state: &RuntimeState,
    map_err: impl Fn(crate::error::Error) -> E,
    f: impl FnOnce(&str, &EllipsoidMetric<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let frame = geographic_metric_frame_at(crs, state).map_err(&map_err)?;
    for shape in shapes {
        ensure_geographic_domain_in_frame(frame, shape).map_err(&map_err)?;
    }
    let crs = normalize(crs).map_err(&map_err)?;
    with_geodesic_cache_at(&crs, state, map_err, |geodesic| {
        let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, state.generation, frame);
        f(&crs, &metric)
    })
}

/// A [`MetricModel`] with its batch-invariant CRS resolution done once.
#[derive(Clone)]
pub(crate) enum ResolvedMetric {
    Planar { to_metre: PositiveFiniteScale },
    Geodesic(GeodesicMetric),
}

impl ResolvedMetric {
    /// Restore a retained planar scale without reinterpreting its CRS.
    pub(crate) const fn retained_planar(scale: f64) -> Self {
        Self::Planar {
            to_metre: PositiveFiniteScale::from_retained(scale),
        }
    }

    /// Resolve and admit a selected physical measuring model.
    pub(crate) fn from_selected_model(model: &MetricModel) -> Result<Self> {
        let metric = Self::from_model(model)?;
        if let Self::Geodesic(metric) = &metric {
            metric.ensure_measuring_surface()?;
        }
        Ok(metric)
    }

    /// Raw coordinate units for geometry-internal callers with an explicit grid.
    pub(crate) const COORDINATE: Self = Self::Planar {
        to_metre: PositiveFiniteScale::ONE,
    };

    /// Resolve a model once. The geodesic arm runs the batch-invariant CRS
    /// resolution a single time; per-shape lon/lat domain validation is NOT done
    /// here (the per-pair kernel validates each operand it actually measures).
    pub(crate) fn from_model(model: &MetricModel) -> Result<Self> {
        #[cfg(test)]
        linear_reference_counters::resolved_metric();
        Ok(match model {
            MetricModel::Planar { to_metre } => Self::Planar {
                to_metre: *to_metre,
            },
            MetricModel::Geodesic { .. } => Self::Geodesic(GeodesicMetric::from_model(model)?),
        })
    }
}

/// Resolve the default/native [`MetricModel`] for a CRS (a compound CRS
/// delegates to its horizontal component; `None` uses raw coordinate units).
///
/// Defaults are CRS-natural: geographic shape measures use the ellipsoid
/// along straight chart edges and point distances use geodesics; projected CRS
/// validate their horizontal axes and then report/accept their native linear
/// coordinate units; CRS-free geometries use raw coordinate units.
pub(crate) fn metric_model(crs: Option<&str>) -> Result<MetricModel> {
    let state = crate::crs::runtime_state_snapshot()?;
    metric_model_at(crs, &state)
}

pub(crate) fn metric_model_at(
    crs: Option<&str>,
    state: &crate::crs::RuntimeState,
) -> Result<MetricModel> {
    crs.map_or(Ok(MetricModel::COORDINATE), |crs| {
        metric_model_for_at(crs, state)
    })
}

/// The horizontal component a metric resolves against.
///
/// Both `metric_model_for` and `metric_model_meters` walk compound CRS to the
/// same horizontal component by the same rules; they differ only in what they
/// build once they arrive. Keeping the walk here means a fix to the compound
/// traversal cannot be applied to one and forgotten on the other — they were
/// previously verbatim copies diverging in two lines.
enum HorizontalComponent {
    /// A geographic CRS resolved against its own ellipsoid.
    Geodesic {
        #[expect(
            clippy::rc_buffer,
            reason = "Arc<str> has no fallible constructor; the CRS text is allocated fallibly and then shared"
        )]
        crs: Arc<String>,
        frame: GeographicFrame,
    },
    /// A projected/engineering CRS, with the info its axis validation needs.
    ///
    /// The CRS definition comes from `info.definition`, so the metric model
    /// retains the same normalized authored label used by the CRS object.
    Planar { info: std::sync::Arc<CrsInfo> },
}

fn horizontal_component(
    crs: &str,
    state: &crate::crs::RuntimeState,
) -> Result<HorizontalComponent> {
    let info = info_with_state(crs, state)?;
    // Bound geographic CRSs expose their source frame through the typed
    // metadata even though PROJ reports the root kind as `bound` and does not
    // list that source in `sub_crs`.
    if info.kind == "bound"
        && let Some(frame) = info.geographic_frame()
    {
        return Ok(HorizontalComponent::Geodesic {
            crs: Arc::new(info.definition.to_string()),
            frame,
        });
    }
    // Recursive geographic: compound horizontal components included.
    if info.is_geographic() {
        if info.kind.starts_with("geographic") {
            let frame = info.geographic_frame().ok_or_else(|| {
                CrsError::crs_create(crs, "geographic CRS has no typed native frame")
            })?;
            return Ok(HorizontalComponent::Geodesic {
                crs: Arc::new(info.definition.to_string()),
                frame,
            });
        }
        if let Some(sub) = info.sub_crs.iter().find(|sub| {
            sub.kind.starts_with("geographic") && (!sub.crs.is_empty() || sub.definition.is_some())
        }) {
            return horizontal_component(
                sub.definition.as_deref().unwrap_or(sub.crs.as_str()),
                state,
            );
        }
        if let Some(sub) = info
            .sub_crs
            .first()
            .filter(|sub| !sub.crs.is_empty() || sub.definition.is_some())
        {
            return horizontal_component(
                sub.definition.as_deref().unwrap_or(sub.crs.as_str()),
                state,
            );
        }
    }
    if info.kind == "compound"
        && let Some(sub) = info
            .sub_crs
            .first()
            .filter(|sub| !sub.crs.is_empty() || sub.definition.is_some())
    {
        return horizontal_component(sub.definition.as_deref().unwrap_or(sub.crs.as_str()), state);
    }
    Ok(HorizontalComponent::Planar { info })
}

pub(crate) fn metric_model_for_at(
    crs: &str,
    state: &crate::crs::RuntimeState,
) -> Result<MetricModel> {
    Ok(match horizontal_component(crs, state)? {
        HorizontalComponent::Geodesic { crs, frame } => MetricModel::Geodesic {
            crs,
            frame,
            state: Arc::new(state.clone()),
            sphere: None,
        },
        // Validate the axes, then discard the scale: the CRS-natural default
        // reports native linear units, not metres.
        HorizontalComponent::Planar { info } => {
            planar_to_metre(&info.definition, &info, state)?;
            MetricModel::COORDINATE
        },
    })
}

/// Resolve an explicit meter-denominated [`MetricModel`] for a CRS.
///
/// Geographic CRS stay geodesic in meters; projected/engineering CRS scale
/// native coordinates through their horizontal linear-axis factor. CRS-free
/// callers are rejected before reaching this helper because they have no meter
/// scale.
pub(crate) fn metric_model_meters(crs: &str) -> Result<MetricModel> {
    let state = crate::crs::runtime_state_snapshot()?;
    metric_model_meters_at(crs, &state)
}

pub(crate) fn metric_model_meters_at(
    crs: &str,
    state: &crate::crs::RuntimeState,
) -> Result<MetricModel> {
    Ok(match horizontal_component(crs, state)? {
        HorizontalComponent::Geodesic { crs, frame } => MetricModel::Geodesic {
            crs,
            frame,
            state: Arc::new(state.clone()),
            sphere: None,
        },
        // Same walk as the CRS-natural resolver; here the axis factor is kept
        // so outputs scale to SI metres.
        HorizontalComponent::Planar { info } => MetricModel::Planar {
            to_metre: planar_to_metre(&info.definition, &info, state)?,
        },
    })
}

/// Meters per coordinate unit for a projected/engineering CRS: its horizontal
/// linear axis factor. The X and Y axes must share one linear (length) unit;
/// angular or non-uniform axes are rejected so explicit meter metrics are
/// honestly SI.
#[expect(
    clippy::float_cmp,
    reason = "unit conversion factors are exact CRS declarations, not approximate measurements"
)]
pub(crate) fn planar_to_metre(
    crs: &str,
    info: &CrsInfo,
    state: &crate::crs::RuntimeState,
) -> Result<PositiveFiniteScale> {
    let fail = |message: &str| Err(CrsError::metric_units(crs, message));
    if info.axes.len() < 2 {
        return fail("planar metrics require two horizontal axes");
    }
    // The first two axes must actually be horizontal: a vertical or temporal
    // CRS also carries linear units, but its factor says nothing about X/Y.
    if info
        .axes
        .iter()
        .take(2)
        .any(|axis| !is_horizontal_direction(axis.direction.as_deref()))
    {
        return fail(
            "planar metrics require two horizontal axes, but an axis is vertical or temporal",
        );
    }
    let Some(factors) = metric_axis_factors_at(info, state)? else {
        return fail("planar metrics require linear (length) axis units, but the axes are angular");
    };
    let unit = ensure_positive_finite_linear_unit(factors.first, |message| {
        CrsError::metric_units(crs, message)
    })?;
    let unit_value = unit.get();
    // Axis factors are declarations, so approximate equality would silently
    // substitute the first axis's factor for a distinct one.
    if factors.second.is_some_and(|factor| factor != unit_value) {
        return fail("X and Y axes use different linear units; results would not be uniform");
    }
    Ok(unit)
}

pub(crate) fn geographic_metric_frame_at(
    crs: &str,
    state: &crate::crs::RuntimeState,
) -> Result<GeographicFrame> {
    let info = info_with_state(crs, state)?;
    info.geographic_frame().ok_or_else(|| {
        CrsError::invalid(format!(
            "{} geodesic geometry measurements require a geographic longitude-latitude CRS",
            info.definition
        ))
    })
}

/// Validate that 3D Euclidean metrics (`distance_3d`/`length_3d`) are
/// meaningful on `crs`.
///
/// Every axis must share one linear (length) unit, so the
/// Z ordinate can be combined with X/Y under a Euclidean norm. Geographic
/// (angular horizontal) CRS are rejected — degrees cannot mix with meter
/// heights — as is any meter-vs-foot axis-unit mix in a 3D/compound CRS. A
/// projected 2D CRS is accepted: its Z ordinate inherits the horizontal linear
/// unit. A CRS-free geometry (`crs` is `None`) is accepted, with ordinates in
/// raw coordinate units (caveat emptor).
pub(crate) fn ensure_3d_metric(crs: Option<&str>) -> Result<PositiveFiniteScale> {
    let Some(crs) = crs else {
        return Ok(PositiveFiniteScale::ONE);
    };
    let state = crate::crs::runtime_state_snapshot()?;
    ensure_3d_metric_at(Some(crs), &state)
}

pub(crate) fn ensure_3d_metric_at(
    crs: Option<&str>,
    state: &crate::crs::RuntimeState,
) -> Result<PositiveFiniteScale> {
    let Some(crs) = crs else {
        return Ok(PositiveFiniteScale::ONE);
    };
    let fail = |message: &str| CrsError::vertical_units(crs, message);
    let crs_info = info_with_state(crs, state)?;
    let Some(factors) = metric_axis_factors_at(&crs_info, state)? else {
        return Err(fail(
            "axes are angular (geographic); convert to a projected Space with to_space",
        ));
    };
    let unit = ensure_positive_finite_linear_unit(factors.first, fail)?;
    if !factors.uniform {
        return Err(fail(
            "axis units differ (e.g. meter vs foot); use one consistent linear unit",
        ));
    }
    // Meters per coordinate unit (`1.0` for a CRS-free or meter CRS, `0.3048…`
    // for feet). This is the factor an explicit `unit='meters'` scales by — it
    // is NOT applied by default. 3D metrics report the CRS's own linear unit,
    // exactly like their 2D siblings; scaling unconditionally used to make
    // `line.length_3d` come back in metres while `line.length` came back in
    // feet, for the very same line.
    Ok(unit)
}

#[derive(Debug)]
struct MetricAxisFactors {
    first: f64,
    second: Option<f64>,
    uniform: bool,
}

/// Summarize linear axis factors in declaration order, recursing into compound
/// CRSs. `Ok(None)` means an axis is angular or lacks a usable linear unit.
#[expect(
    clippy::float_cmp,
    reason = "unit conversion factors are exact CRS declarations, not approximate measurements"
)]
fn metric_axis_factors_at(
    crs_info: &CrsInfo,
    state: &crate::crs::RuntimeState,
) -> Result<Option<MetricAxisFactors>> {
    if crs_info.kind.starts_with("geographic") {
        return Ok(None);
    }
    if crs_info.kind == "compound" {
        let mut factors: Option<MetricAxisFactors> = None;
        for sub in &crs_info.sub_crs {
            let definition = sub.definition.as_deref().unwrap_or(sub.crs.as_str());
            if definition.is_empty() {
                return Ok(None);
            }
            let sub_info = info_with_state(definition, state)?;
            let Some(sub_factors) = metric_axis_factors_at(&sub_info, state)? else {
                return Ok(None);
            };
            if let Some(factors) = &mut factors {
                factors.second.get_or_insert(sub_factors.first);
                factors.uniform &= sub_factors.uniform && factors.first == sub_factors.first;
            } else {
                factors = Some(sub_factors);
            }
        }
        return Ok(factors);
    }
    for axis in &crs_info.axes {
        let Some(unit) = axis.unit_name.as_deref() else {
            return Ok(None);
        };
        if is_angular_unit(unit) || axis.unit_conversion_factor <= 0.0 {
            return Ok(None);
        }
    }
    Ok(crs_info.axes.split_first().map(|(first, rest)| {
        let first = first.unit_conversion_factor;
        MetricAxisFactors {
            first,
            second: rest.first().map(|axis| axis.unit_conversion_factor),
            uniform: rest.iter().all(|axis| axis.unit_conversion_factor == first),
        }
    }))
}

/// Whether an axis direction is horizontal (part of the X/Y plane). Unknown
/// directions count as horizontal — PROJ uses many compass spellings (e.g.
/// "South along 90°E" on polar grids) — so only the explicit vertical and
/// temporal directions are excluded.
pub(crate) const fn is_horizontal_direction(direction: Option<&str>) -> bool {
    let Some(direction) = direction else {
        return true;
    };
    !direction.eq_ignore_ascii_case("up")
        && !direction.eq_ignore_ascii_case("down")
        && !direction.eq_ignore_ascii_case("future")
        && !direction.eq_ignore_ascii_case("past")
        && !direction.eq_ignore_ascii_case("geocentricz")
}

pub(crate) fn is_angular_unit(unit: &str) -> bool {
    const ANGULAR: [&str; 6] = [
        "degree",
        "radian",
        "grad",
        "gon",
        "arc-second",
        "arc-minute",
    ];
    ANGULAR
        .iter()
        .any(|angular| str_contains_ignore_ascii_case(unit, angular))
}

#[cfg(test)]
mod tests {
    use super::{authalic_radius, metric_axis_factors_at};
    use crate::crs::{RUNTIME_STATE_TEST_LOCK, info_with_state, runtime_state_snapshot};
    use crate::error::{ErrorKind, Result};

    #[test]
    fn authalic_radius_preserves_axis_scale_and_prolate_geometry() {
        let b = 0.9_f64;
        let eccentricity = (1.0 - b * b).sqrt();
        let oblate = 1.0_f64
            .midpoint(b * b * eccentricity.atanh() / eccentricity)
            .sqrt();
        for scale in [1e-200, 1.0, 1e200] {
            let actual = authalic_radius(scale, b * scale).unwrap();
            assert!((actual / scale - oblate).abs() < 2e-15);
        }
        let prolate = 1.0_f64
            .midpoint(4.0 * std::f64::consts::PI / (3.0 * 3.0_f64.sqrt()))
            .sqrt();
        assert!((authalic_radius(1.0, 2.0).unwrap() - prolate).abs() < 2e-15);
        let narrow = authalic_radius(1e200, 1e-200).unwrap();
        assert!((narrow / 1e200 - std::f64::consts::FRAC_1_SQRT_2).abs() < 2e-15);
        let tall = authalic_radius(1e-200, 1e200).unwrap();
        assert!((tall - (std::f64::consts::PI / 4.0).sqrt()).abs() < 2e-15);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn authalic_sphere_does_not_require_ellipsoidal_inverse_domain() {
        let _guard = RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = runtime_state_snapshot().unwrap();
        let mut model =
            super::metric_model_at(Some("+proj=longlat +a=6378137 +f=0.1 +type=crs"), &state)
                .unwrap();
        let super::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("the geographic CRS must resolve to a geodesic model");
        };
        *sphere = Some(super::SelectedSphere::Authalic);
        let metric = super::GeodesicMetric::from_model(&model).unwrap();
        let expected = authalic_radius(6_378_137.0, 6_378_137.0 * 0.9).unwrap();
        let actual = metric.spherical_radius().unwrap().get();
        assert!((actual / expected - 1.0).abs() < 2e-15);
    }

    #[test]
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the test asserts allocation counts after fallible CRS fixture setup"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn metric_axis_factors_add_no_storage_to_cached_crs_lookups() -> Result<()> {
        let _guard = RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = runtime_state_snapshot()?;
        for crs in ["EPSG:3857", "EPSG:7405"] {
            let info = info_with_state(crs, &state)?;
            let _warm = metric_axis_factors_at(&info, &state)?;
            let (lookups, lookup_allocations) =
                crate::test_support::allocation_count(|| -> Result<()> {
                    for sub in &info.sub_crs {
                        let definition = sub.definition.as_deref().unwrap_or(sub.crs.as_str());
                        let _info = info_with_state(definition, &state)?;
                    }
                    Ok(())
                });
            lookups?;
            let (factors, allocations) =
                crate::test_support::allocation_count(|| metric_axis_factors_at(&info, &state));
            assert!(factors?.is_some());
            assert_eq!(allocations, lookup_allocations, "{crs}");
        }
        Ok(())
    }

    #[test]
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the test asserts declared axis factors after fallible CRS fixture setup"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compound_axis_factors_distinguish_horizontal_and_vertical_units() -> Result<()> {
        let _guard = RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = runtime_state_snapshot()?;
        let mut info = (*info_with_state("EPSG:7405", &state)?).clone();
        let [horizontal, vertical] = info.sub_crs.as_mut_slice() else {
            panic!("compound fixture has horizontal and vertical components");
        };
        horizontal.definition = Some("EPSG:2263".into());
        vertical.definition = Some("EPSG:5701".into());
        let factors = metric_axis_factors_at(&info, &state)?.expect("linear compound axes");
        let horizontal = info_with_state("EPSG:2263", &state)?;
        let first = horizontal
            .axes
            .first()
            .expect("horizontal axis")
            .unit_conversion_factor;
        assert_eq!(factors.first, first);
        assert_eq!(factors.second, Some(first));
        assert!(!factors.uniform);
        Ok(())
    }

    #[test]
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the test uses assertions to distinguish a failed child CRS from a nonmetric result"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compound_factor_lookup_does_not_hide_a_failed_child_crs() -> Result<()> {
        let _guard = RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = runtime_state_snapshot()?;
        let mut info = (*info_with_state("EPSG:7405", &state)?).clone();
        info.sub_crs[0].definition = None;
        info.sub_crs[0].crs = "EPSG:0".to_owned();
        let error = metric_axis_factors_at(&info, &state)
            .expect_err("a failed compound child must not become a nonmetric result");
        assert!(matches!(error.kind(), ErrorKind::Crs(_)));
        Ok(())
    }
}
