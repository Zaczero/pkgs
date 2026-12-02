//! Shared finite metric-disk realization for buffers and retained circles.
//!
//! Numerical radius and selected metric remain the authority. Backends propose
//! complete model-native polygons; this owner selects cap/complement and charges
//! only accepted publication, using the caller's existing row account.

use geographiclib_rs::InverseGeodesic as _;

use crate::crs::{GeodesicMetric, ResolvedMetric};
use crate::error::Result;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::types::SurfaceRing;
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, Polygon, Shape,
};

mod affine_frame;
mod focus;
mod geographic_cap;
mod global;
mod intrinsic;
mod planar;
mod planar_batch;
mod polar_meridian;
mod poles;
mod quality;
mod radius;
mod spherical_extent;
mod tangent;
mod tiny;
mod travel;

pub(in crate::geometry::constructive) use focus::{SphericalFocus, SphericalFocusPhase};
pub(in crate::geometry::constructive) use geographic_cap::{
    CAP_OBSERVATION_SITES, CapProposalPurpose, propose as propose_geographic_cap,
};
pub(in crate::geometry::constructive) use planar::propose as propose_planar_disk;
pub(crate) use planar_batch::PreparedPlanarDisk;
pub(in crate::geometry::constructive) use poles::DiskPoleRelations;
pub(in crate::geometry::constructive) use quality::finer_target;
pub(crate) use quality::{DiskAccuracy, DiskPolicy};
pub(crate) use radius::DiskRadius;
pub(crate) use spherical_extent::physical_sphere_covers;
pub(in crate::geometry::constructive) use spherical_extent::{
    SphericalDiskExtent, antipodal_site, spherical_disks_cover_surface,
    spherical_pair_covers_surface,
};
pub(in crate::geometry::constructive) use travel::GeographicTravel;

/// Realize a retained finite disk in its complete target Space.
///
/// Geographic radii are normalized by the selected semimajor axis; plane radii
/// use native coordinates. The radius is never narrowed before physical/native
/// scaling. Positive values publish Polygon, true zero publishes Point, and a
/// sufficient spherical/oblate diameter publishes geographic Full. Required
/// one-sided geometry is separate from best-effort positional refinement.
/// A zero disk preserves its supplied center's ordinates; positive disk
/// boundaries synthesize XY coordinates.
pub(crate) fn realize_metric_disk(
    center: Point,
    radius: DiskRadius,
    metric: &ResolvedMetric,
    space: &Space,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    realize_disk(
        center, radius, None, metric, space, accuracy, policy, budget,
    )
}

/// Realize a physical-distance disk without discarding its antipodal residual.
pub(crate) fn realize_metric_disk_from_distance(
    center: Point,
    distance: f64,
    metric: &ResolvedMetric,
    space: &Space,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let axis = match metric {
        ResolvedMetric::Planar { to_metre } => to_metre.get(),
        ResolvedMetric::Geodesic(metric) => metric.geodesic.a,
    };
    let radius = DiskRadius::from_ratio(distance, axis, policy)?;
    realize_disk(
        center,
        radius,
        Some((distance, axis)),
        metric,
        space,
        accuracy,
        policy,
        budget,
    )
}

fn realize_disk(
    center: Point,
    radius: DiskRadius,
    physical: Option<(f64, f64)>,
    metric: &ResolvedMetric,
    space: &Space,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    if let ResolvedMetric::Planar { to_metre } = metric {
        if !matches!(space.model(), GeometryModel::Planar) {
            return Err(GeometryErrorKind::message(
                "Cartesian disk construction requires Planar Space; use to_space() first",
            ));
        }
        return planar::realize(center, radius, accuracy, to_metre.get(), policy, budget);
    }
    if radius.is_zero() {
        budget.add(1)?;
        return Ok(Shape::Point(center));
    }
    let ResolvedMetric::Geodesic(metric) = metric else {
        unreachable!("the plane metric was handled above");
    };
    let model = space.model();
    let (center, cap_radius, complement, maximum_travel) = if metric.spherical_radius().is_some() {
        match SphericalDiskExtent::new(center, radius, metric.frame, model, policy, physical)? {
            SphericalDiskExtent::Full => return geographic_full(model),
            SphericalDiskExtent::Cap {
                center,
                radius: cap_radius,
            } => (
                center,
                cap_radius,
                false,
                spherical_travel_limit(center, metric, model)?,
            ),
            SphericalDiskExtent::Complement {
                center,
                radius: cap_radius,
            } => (
                center,
                cap_radius,
                true,
                DiskRadius::from_parts(PI_UPPER, 0)?,
            ),
        }
    } else {
        let unit = metric.unit_surface();
        if !radius.compare(unit_surface_diameter_bound(&unit)?).is_lt() {
            return geographic_full(model);
        }
        let normal_limit = crate::crs::normal_radius_lower_bound(&unit.geodesic)
            .map(|limit| DiskRadius::from_parts(limit, 0))
            .transpose()?;
        let pole_limit = if matches!(model, GeometryModel::Planar) {
            let pole = Point::new_raw_xy(center.x, metric.frame.pole().copysign(center.y));
            let pole_distance = unit.segment_length(center, pole);
            let pole_distance = DiskRadius::from_parts(pole_distance, 0)?;
            if !radius.compare(pole_distance).is_lt() {
                return Err(GeometryErrorKind::message(
                    "physical disk reaches a pole outside its Planar longitude sheet; use to_space() to select geographic geometry",
                ));
            }
            Some(pole_distance)
        } else {
            None
        };
        if let Some(polygon) =
            tiny::try_propose(center, radius, metric, model, accuracy, policy, budget)
                .map_err(|error| planar_output_error(error, model))?
        {
            budget.add(
                polygon
                    .shell()
                    .expect("a finite disk has a boundary")
                    .coords()
                    .len(),
            )?;
            return Ok(Shape::Polygon(polygon));
        }
        let Some(mut maximum_travel) = normal_limit.filter(|limit| radius.compare(*limit).is_lt())
        else {
            return global::realize(center, radius, metric, model, accuracy, policy, budget)
                .map_err(|error| planar_output_error(error, model));
        };
        if let Some(pole) = pole_limit
            && pole.compare(maximum_travel).is_lt()
        {
            maximum_travel = pole;
        }
        (center, radius, false, maximum_travel)
    };
    let cap_policy = if complement {
        match policy {
            DiskPolicy::Inscribed => DiskPolicy::Enclosing,
            DiskPolicy::Enclosing => DiskPolicy::Inscribed,
        }
    } else {
        policy
    };
    // A complement's buffer target still scales with the requested disk,
    // whereas Circle automatic quality scales with its small boundary.
    let cap_accuracy = if complement && matches!(accuracy, DiskAccuracy::Buffer) {
        DiskAccuracy::Absolute(
            radius
                .product(1.0 - (std::f64::consts::PI / 32.0).cos())?
                .scaled(metric.geodesic.a)
                .min(f64::MAX),
        )
    } else {
        accuracy
    };
    let propose = || -> Result<Polygon> {
        if metric.spherical_radius().is_some()
            && let Some(polygon) = tiny::try_propose(
                center,
                cap_radius,
                metric,
                model,
                cap_accuracy,
                cap_policy,
                budget,
            )?
        {
            return Ok(polygon);
        }
        geographic_cap::propose(
            center,
            cap_radius,
            radius,
            maximum_travel,
            metric,
            model,
            cap_accuracy,
            cap_policy,
            geographic_cap::CapProposalPurpose::Publication,
            budget,
        )
        .map(geographic_cap::CapProposal::into_polygon)
    };
    let polygon = propose().map_err(|error| planar_output_error(error, model))?;
    let polygon = if complement {
        let side = polygon
            .ring_interior(0)
            .expect("a geographic cap has a selected side");
        Polygon::surface(
            SurfaceRing::new(
                polygon
                    .shell()
                    .expect("a proper cap has a boundary")
                    .clone(),
                side.reversed(),
            ),
            Vec::new(),
        )
    } else {
        polygon
    };
    budget.add(
        polygon
            .shell()
            .expect("a finite disk has a shell")
            .coords()
            .len(),
    )?;
    Ok(Shape::Polygon(polygon))
}

/// Working upper bound on selected-surface distance in semimajor-axis units.
///
/// `unit` is the caller's selected unit surface. Routes through the north and
/// south poles have combined length twice the pole-to-pole meridian, so the
/// shorter route bounds every pair. The existing backend floor expands that
/// numerical meridian value; no physical-axis product is narrowed here.
pub(in crate::geometry::constructive) fn unit_surface_diameter_bound(
    unit: &crate::crs::GeodesicMetric,
) -> Result<DiskRadius> {
    let diameter: f64 = unit.geodesic.inverse(90.0, 0.0, -90.0, 0.0);
    DiskRadius::from_parts(
        (diameter + unit.geodesic_numerical_policy().backend_floor()).next_up(),
        0,
    )
}

fn planar_output_error(error: crate::error::Error, model: GeometryModel) -> crate::error::Error {
    if matches!(model, GeometryModel::Planar)
        && matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
        )
    {
        GeometryErrorKind::message(
            "physical disk is unrepresentable on its Planar geographic branch; use to_space() to select geographic geometry",
        )
    } else {
        error
    }
}

fn geographic_full(model: GeometryModel) -> Result<Shape> {
    if matches!(model, GeometryModel::Planar) {
        return Err(GeometryErrorKind::message(
            "a full geographic disk cannot be represented in Planar Space; use to_space() to choose geographic geometry",
        ));
    }
    Ok(Shape::Polygon(Polygon::full()))
}

fn spherical_travel_limit(
    center: Point,
    metric: &GeodesicMetric,
    model: GeometryModel,
) -> Result<DiskRadius> {
    if matches!(model, GeometryModel::Planar) {
        DiskRadius::from_parts(metric.frame.pole() - center.y.abs(), 0)?
            .product(metric.frame.latitude_radians_per_unit())
    } else {
        DiskRadius::from_parts(PI_UPPER, 0)
    }
}
