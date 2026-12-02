//! One source-conforming mesh and metric-aware concave-hull peeler.

use crate::geometry::overlay::{ExactSourceInventory, SelectedPlanarComplex};

mod mesh;
mod metric;
mod planar;
mod spherical;

use mesh::HullPeelPolicy;

/// Return a concave hull of the complete represented support.
///
/// The caller resolves the public metric and source-ordinate context once.
/// Each model builder retains the original source complex, then the shared
/// peeler selects faces from its source-conforming mesh.
pub(crate) fn source_concave_hull(
    model: &crate::crs::MetricModel,
    domain: crate::geometry::TopologyDomain,
    shape: &crate::geometry::Shape,
    concavity: f64,
    length_threshold: f64,
    allow_holes: bool,
    geodesic: Option<&crate::crs::GeodesicMetric>,
    unit_geodesic: Option<&crate::crs::GeodesicMetric>,
    source_context: &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> crate::error::Result<crate::geometry::Shape> {
    if matches!(domain, crate::geometry::TopologyDomain::Chart(_)) {
        return Err(crate::geometry::GeometryErrorKind::message(
            "concave_hull requires planar or spherical Space; use to_space(...) to convert the shape",
        ));
    }
    let mut metric = metric::SelectedHullMetric::new(model, domain, geodesic, unit_geodesic)?;
    let policy = HullPeelPolicy::new(concavity, length_threshold, allow_holes);
    if shape.is_empty() {
        return Ok(crate::geometry::Shape::empty_polygon());
    }
    match domain {
        crate::geometry::TopologyDomain::Cartesian => with_planar_source(shape, |source| {
            planar::concave_hull(source, shape.axes(), policy, &mut metric, source_context)
        }),
        crate::geometry::TopologyDomain::Spherical(frame) => {
            let geodesic =
                geodesic.expect("selected spherical metric admission retains its geodesic");
            spherical::concave_hull(
                shape,
                frame,
                shape.axes(),
                policy,
                geodesic,
                &mut metric,
                source_context,
            )
        },
        crate::geometry::TopologyDomain::Chart(_) => {
            unreachable!("Chart hulls are rejected before metric admission")
        },
    }
}

/// Internal coordinate-plane entry point used by `Shape`-owned callers.
pub(crate) fn planar_concave_hull_scaled(
    shape: &crate::geometry::Shape,
    concavity: f64,
    length_threshold: f64,
    scale: f64,
) -> crate::error::Result<crate::geometry::Shape> {
    let concavity = crate::NonNegative::try_new("concavity", concavity)?.get();
    let length_threshold = crate::NonNegative::try_new("length_threshold", length_threshold)?.get();
    if shape.is_empty() {
        return Ok(crate::geometry::Shape::empty_polygon());
    }
    let mut metric = metric::PlanarCoordinateMetric::new(scale);
    with_planar_source(shape, |source| {
        planar::concave_hull(
            source,
            shape.axes(),
            HullPeelPolicy::new(concavity, length_threshold, false),
            &mut metric,
            &crate::geometry::SourceArcContext::cartesian(),
        )
    })
}

/// Construct one canonical Planar source owner and lend it to its consumer.
///
/// The inventory outlives the retained complex; neither source incidence nor
/// source records are reconstructed from rounded output.
fn with_planar_source<T>(
    shape: &crate::geometry::Shape,
    operation: impl FnOnce(&SelectedPlanarComplex<'_>) -> crate::error::Result<T>,
) -> crate::error::Result<T> {
    let inventory = ExactSourceInventory::from_shapes(&[shape])?;
    let mut budget = crate::geometry::ExpansionBudget::new("concave_hull", "source partition");
    let source = crate::geometry::overlay::SelectedPlanarComplex::build(
        &inventory,
        "concave_hull",
        &mut budget,
    )?;
    operation(&source)
}
