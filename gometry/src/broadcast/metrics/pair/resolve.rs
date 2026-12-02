use std::sync::OnceLock;

use super::{
    DistanceUnit, GeographicFrame, MetricOp, PreparedPlan, PyGeometry, PyResult, Shape,
    SourceArcContext, Space, TopologyDomain, crs, validate_lonlat_shape,
};
#[cfg(test)]
use crate::test_support::binary_dispatch_counters;

/// Monomorphized planar/geodesic dispatch for pre-resolved batch metrics.
pub(super) fn dispatch_resolved_metric<R>(
    metric: &crs::ResolvedMetric,
    planar: impl FnOnce(f64) -> crate::error::Result<R>,
    run_geodesic: impl FnOnce(&crs::GeodesicMetric) -> crate::error::Result<R>,
) -> crate::error::Result<R> {
    match metric {
        crs::ResolvedMetric::Planar { to_metre } => planar(to_metre.get()),
        crs::ResolvedMetric::Geodesic(metric) => run_geodesic(metric),
    }
}

/// Lend lazy source-ellipsoid access without changing the admitted source model.
///
/// Geographic attribute evaluation can need that ellipsoid even when the
/// operation measures in coordinate units; Cartesian source samples stay affine.
pub(crate) fn with_source_arc_context<T>(
    metric: &crs::ResolvedMetric,
    frame: &Space,
    domain: TopologyDomain,
    publish: impl FnOnce(&SourceArcContext<'_, '_, crs::GeodesicMetric>) -> T,
) -> T {
    if !domain.is_geographic() {
        return publish(&SourceArcContext::cartesian());
    }
    match metric {
        crs::ResolvedMetric::Geodesic(metric) => {
            metric.with_original_source_context(domain, publish)
        },
        crs::ResolvedMetric::Planar { .. } => {
            let metric = OnceLock::new();
            let metric_access = || {
                metric.get_or_try_init(|| {
                    let model = crs::metric_model(frame.crs_str())?;
                    crs::GeodesicMetric::from_model(&model)
                })
            };
            let source_context = SourceArcContext::new(domain, Some(&metric_access));
            publish(&source_context)
        },
    }
}

/// Shared geodesic-pair setup: domain validation plus ellipsoid parameters.
pub(super) fn prepare_geodesic_pair<'a>(
    geodesic: &'a geographiclib_rs::Geodesic,
    a: &PreparedPlan,
    b: &PreparedPlan,
    frame: GeographicFrame,
    runtime_generation: u64,
) -> crate::error::Result<(crs::EllipsoidMetric<'a>, f64, f64)> {
    ensure_geodesic_shape(frame, a.shape())?;
    ensure_geodesic_shape(frame, b.shape())?;
    let metric = crs::EllipsoidMetric::for_geodesic_at_frame(geodesic, runtime_generation, frame);
    let (semi_major, flattening) = metric.ellipsoid_parameters();
    Ok((metric, semi_major, flattening))
}

pub(crate) fn ensure_geodesic_shape(
    frame: GeographicFrame,
    shape: &Shape,
) -> crate::error::Result<()> {
    crs::ensure_geographic_domain_in_frame(frame, shape)
}

/// Resolve the [`crs::MetricModel`] a CRS-aware metric should use:
///
/// * `unit='meters'` → the CRS metric, or a hard error on a CRS-free geometry
///   (no meter scale exists — telling the caller, not silently degrading),
/// * `unit=None` (default) → the CRS-natural model (geodesic meters /
///   projected native linear units / CRS-free raw coordinate units).
///
/// The internal Planar variant is retained while remaining callers migrate to
/// the separate Cartesian metric selection; it is not a public unit token.
pub(crate) fn resolve_metric(
    crs: Option<&str>,
    unit: Option<DistanceUnit>,
    operation: MetricOp,
) -> crate::error::Result<crs::MetricModel> {
    resolve_metric_with_state(crs, unit, operation, None)
}

/// Resolve a metric against a snapshot already captured by the operation's
/// topology admission.
pub(crate) fn resolve_metric_at(
    crs: Option<&str>,
    unit: Option<DistanceUnit>,
    operation: MetricOp,
    state: &crs::RuntimeState,
) -> crate::error::Result<crs::MetricModel> {
    resolve_metric_with_state(crs, unit, operation, Some(state))
}

/// Resolve a measuring surface and output unit against one complete Space.
///
/// Sphere changes the metric only; the retained source frame remains the
/// authority for coordinate interpretation and source-ordinate carry.
pub(crate) fn resolve_selected_metric_at(
    space: &Space,
    selection: crs::MetricSelection,
    unit: Option<DistanceUnit>,
    operation: MetricOp,
    state: Option<&crs::RuntimeState>,
) -> crate::error::Result<crs::MetricModel> {
    use crate::geometry::space::GeometryModel;

    match selection {
        crs::MetricSelection::Default => {
            resolve_metric_with_state(space.crs_str(), unit, operation, state)
        },
        crs::MetricSelection::Cartesian => {
            if space.model() != GeometryModel::Planar {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "metric='cartesian' requires a planar Space",
                ));
            }
            match unit {
                None => Ok(crs::MetricModel::COORDINATE),
                Some(DistanceUnit::Meters) => {
                    let crs = space.crs_str().ok_or_else(|| {
                        crate::geometry::GeometryErrorKind::message(
                            "unit='meters' requires a CRS with compatible linear units",
                        )
                    })?;
                    let model = match state {
                        Some(state) => crs::metric_model_meters_at(crs, state)?,
                        None => crs::metric_model_meters(crs)?,
                    };
                    match model {
                        model @ crs::MetricModel::Planar { .. } => Ok(model),
                        crs::MetricModel::Geodesic { .. } => {
                            Err(crate::geometry::GeometryErrorKind::message(
                                "Cartesian angular coordinates cannot be converted to metres",
                            ))
                        },
                    }
                },
            }
        },
        crs::MetricSelection::Sphere(requested_radius) => {
            if space.crs_str().is_none() {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Sphere measurement requires a geographic CRS",
                ));
            }
            let snapshot = if state.is_none() {
                Some(crs::runtime_state_snapshot()?)
            } else {
                None
            };
            let state =
                state.unwrap_or_else(|| snapshot.as_deref().expect("snapshot was acquired"));
            let mut model = crs::metric_model_at(space.crs_str(), state)?;
            let crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Sphere measurement requires a geographic CRS",
                ));
            };
            *sphere = Some(
                requested_radius.map_or(crs::SelectedSphere::Authalic, crs::SelectedSphere::Radius),
            );
            Ok(model)
        },
    }
}

fn resolve_metric_with_state(
    crs: Option<&str>,
    unit: Option<DistanceUnit>,
    operation: MetricOp,
    state: Option<&crs::RuntimeState>,
) -> crate::error::Result<crs::MetricModel> {
    #[cfg(test)]
    binary_dispatch_counters::metric_context_acquisition();
    let operation = operation.name();
    match unit {
        Some(DistanceUnit::Meters) if crs.is_none() => {
            Err(crate::geometry::GeometryErrorKind::message(format!(
                "{operation} unit='meters' requires a CRS; CRS-free geometries have no meter scale — \
             omit unit for raw coordinate units, or set a CRS"
            )))
        },
        Some(DistanceUnit::Meters) => {
            let crs = crs.expect("checked above");
            Ok(match state {
                Some(state) => crs::metric_model_meters_at(crs, state)?,
                None => crs::metric_model_meters(crs)?,
            })
        },
        None if crs.is_none() => Ok(crs::MetricModel::COORDINATE),
        None => Ok(match state {
            Some(state) => crs::metric_model_at(crs, state)?,
            None => crs::metric_model(crs)?,
        }),
    }
}

/// [`resolve_metric`]'s 3D sibling, for `distance_3d`/`length_3d`.
///
/// The unit policy is identical: omitted reports native linear units for a
/// projected CRS and raw coordinate units without a CRS; `unit='meters'`
/// scales by the axis factor. A geographic CRS is ineligible for this
/// Euclidean 3D measurement because its horizontal angular coordinates and
/// metre heights do not share a linear unit.
pub(crate) fn resolve_metric_3d(
    crs: Option<&str>,
    unit: Option<DistanceUnit>,
    operation: MetricOp,
    state: Option<&crs::RuntimeState>,
) -> crate::error::Result<crs::MetricModel> {
    #[cfg(test)]
    binary_dispatch_counters::metric_context_acquisition();
    let operation = operation.name();
    // Validate 3D eligibility first, so an ineligible CRS reports the
    // dimensional problem rather than a unit one, whatever `unit=` says.
    let to_metre = match state {
        Some(state) => crs::ensure_3d_metric_at(crs, state)?,
        None => crs::ensure_3d_metric(crs)?,
    };
    match unit {
        None => Ok(crs::MetricModel::COORDINATE),
        Some(DistanceUnit::Meters) if crs.is_none() => {
            Err(crate::geometry::GeometryErrorKind::message(format!(
                "{operation} unit='meters' requires a CRS; CRS-free geometries have no meter scale — \
             omit unit for raw coordinate units, or set a CRS"
            )))
        },
        Some(DistanceUnit::Meters) => Ok(crs::MetricModel::Planar { to_metre }),
    }
}

/// Resolve a shape to validated WGS84 lon/lat under its frame: CRS-free and
/// WGS84 inputs borrow straight through, any other CRS reprojects. The
/// shape-level seam behind [`lonlat_shape`] — array lanes call it row by row
/// without materializing wrappers.
fn lonlat_shape_under<'a>(
    shape: &'a Shape,
    crs: Option<&str>,
) -> crate::error::Result<std::borrow::Cow<'a, Shape>> {
    let resolved = match crs.filter(|crs| !crs::is_wgs84_lonlat(crs)) {
        Some(crs) => std::borrow::Cow::Owned(crs::transform(shape, crs, "EPSG:4326")?),
        None => std::borrow::Cow::Borrowed(shape),
    };
    validate_lonlat_shape(&resolved)?;
    Ok(resolved)
}

pub(crate) fn lonlat_shape(geometry: &PyGeometry) -> PyResult<Shape> {
    Ok(lonlat_shape_under(geometry.shape.shape(), geometry.crs_str())?.into_owned())
}

#[cfg(test)]
mod lonlat_shape_under_tests {
    use super::lonlat_shape_under;
    use crate::crs::CrsError;
    use crate::error::ErrorKind;
    use crate::geometry::{GeometryErrorKind, Point, Shape};

    #[rstest::rstest]
    #[case::none(None)]
    #[case::some_epsg_4326(Some("EPSG:4326"))]
    fn domain_error_is_native_result(#[case] crs: Option<&'static str>) {
        let shape = Shape::Point(Point::new_raw_xy(0.0, 95.0));

        let error = lonlat_shape_under(&shape, crs).expect_err("out of domain");
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ));
        let message = error.to_string();
        assert!(
            message.contains("invalid longitude/latitude (0, 95)"),
            "{message}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn nad83_transform_error_precedes_lonlat_domain_validation() {
        let shape = Shape::Point(Point::new_raw_xy(0.0, 95.0));
        let direct_error = crate::crs::transform(&shape, "EPSG:4269", "EPSG:4326")
            .expect_err("transformation rejects the source latitude");
        let adapter_error = lonlat_shape_under(&shape, Some("EPSG:4269"))
            .expect_err("the adapter preserves the transformation failure");
        for error in [direct_error, adapter_error] {
            assert!(
                matches!(
                error.kind(),
                ErrorKind::Crs(CrsError::Transform {
                    from,
                    to,
                    message,
                    ..
                }) if from.as_ref() == "EPSG:4269"
                    && to.as_ref() == "EPSG:4326"
                    && message.as_ref() == "projection failed: latitude 9.5e1 is outside the geographic coordinate domain"
                ),
                "expected the original transform context and latitude cause, got {error}"
            );
        }
    }
}
