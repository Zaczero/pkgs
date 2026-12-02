//! Whole-row spherical disk unions in their native quotient.
//!
//! The sole cap producer owns every metric boundary and one-sided policy.
//! Individual excluded-side and strict-pole values establish each primitive even
//! when no pole or common exterior survives the union.

use super::super::super::super::metric_disk::{
    SphericalDiskExtent, antipodal_site, spherical_disks_cover_surface,
};
use super::super::super::drawing::simple_cycles;
use super::super::super::region::{patch_faces_from_sources, select_surface};
use super::*;
use crate::geometry::topology::{DerivedChartTopology, ExactChartPoint};
use crate::geometry::types::SurfaceSide;

/// Whether the qualified geometric cap is occupied or excluded by this disk.
enum CapSelection {
    Inside,
    Outside,
}

impl CapSelection {
    const fn policy(&self) -> DiskPolicy {
        match self {
            Self::Inside => DiskPolicy::Inscribed,
            Self::Outside => DiskPolicy::Enclosing,
        }
    }

    const fn role(&self) -> PatchRole {
        match self {
            Self::Inside => PatchRole::Support,
            Self::Outside => PatchRole::ComplementSupport,
        }
    }
}

/// A boundary observation or source-issued geometric value.
#[derive(Clone, Copy)]
enum Binding {
    Boundary { ring: usize },
    Proof { ring: usize, value: i64 },
}

/// Buffer admitted point support without a local-radius or shared-pole assumption.
///
/// `radius` retains the composing row's magnitude in selected-semimajor-axis units.
pub(super) fn buffer(
    centers: Vec<Point>,
    metric: &GeodesicMetric,
    radius: DiskRadius,
    distance: f64,
    accuracy: DiskAccuracy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let Some(&first_point) = centers.first() else {
        return Ok(Shape::empty_polygon());
    };
    let (first_center, cap_radius, selection) = match SphericalDiskExtent::new(
        first_point,
        radius,
        metric.frame,
        GeometryModel::Chart,
        DiskPolicy::Inscribed,
        Some((distance, metric.geodesic.a)),
    )? {
        SphericalDiskExtent::Full => {
            return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
        },
        SphericalDiskExtent::Cap { center, radius } => (center, radius, CapSelection::Inside),
        SphericalDiskExtent::Complement { center, radius } => {
            (center, radius, CapSelection::Outside)
        },
    };
    let unit = metric.unit_surface();
    if spherical_disks_cover_surface(radius, &unit, &centers.iter().copied())? {
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    }
    let mut caps = Vec::with_capacity(centers.len());
    let target = accuracy.native_tolerance(radius, radius, metric.geodesic.a)?;
    for center in
        std::iter::once(Ok(first_center)).chain(centers.into_iter().skip(1).map(|center| {
            if matches!(selection, CapSelection::Outside) {
                antipodal_site(center, metric.frame)
            } else {
                Ok(center)
            }
        }))
    {
        caps.push(PendingDisk {
            center: center?,
            accuracy: DiskAccuracy::Absolute(target),
        });
    }
    let frame = metric.frame;
    let maximum = DiskRadius::from_parts(PI_UPPER, 0)?;
    let minimum = caps.len().saturating_mul(CAP_OBSERVATION_SITES);
    let mut refinement = CapacityRefinement::new(minimum);
    let roles: Vec<_> = std::iter::repeat_with(|| selection.role())
        .take(caps.len())
        .collect();
    let orientation = frame.orientation();
    let positive = orientation.longitude_east() == orientation.latitude_north();
    let sign = if positive { 1 } else { -1 };
    loop {
        let mut inputs = Vec::new();
        let mut observed = 0_usize;
        let mut optional = 0_usize;
        for (ring, cap) in caps.iter().enumerate() {
            let proposal = propose_geographic_cap(
                cap.center,
                cap_radius,
                radius,
                maximum,
                &unit,
                GeometryModel::Chart,
                cap.accuracy,
                selection.policy(),
                CapProposalPurpose::Comparison {
                    held: refinement.held().saturating_add(optional),
                },
                budget,
            )?;
            let coordinates = proposal.boundary();
            let count = coordinates.len().wrapping_sub(1);
            let observations = proposal.observations.max(CAP_OBSERVATION_SITES);
            observed = observed.saturating_add(observations);
            optional = optional.saturating_add(observations.saturating_sub(CAP_OBSERVATION_SITES));
            inputs.reserve(count.saturating_mul(2).saturating_add(3));
            for index in 0..count {
                let points = [
                    coordinates.nth_coord(index),
                    coordinates.nth_coord(index.wrapping_add(1)),
                ];
                let (first, second) = super::chart::proxy_pieces(frame, points)?;
                for piece in std::iter::once(first).chain(second) {
                    inputs.push((piece, Binding::Boundary { ring }));
                }
            }
            for (point, value) in std::iter::once((antipodal_site(cap.center, frame)?, 0))
                .chain(proposal.pole_values())
            {
                let point = ExactChartPoint::from_rationals(
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                );
                inputs.push(([point.clone(), point], Binding::Proof { ring, value }));
            }
        }
        let drawing = DerivedChartTopology::build(frame, inputs, budget.operation())?;
        let mut valid = simple_cycles(&drawing, caps.len(), |binding| match *binding {
            Binding::Boundary { ring } => Some(ring),
            Binding::Proof { .. } => None,
        });
        let selection = patch_faces_from_sources(
            &drawing,
            &roles,
            FaceComposition::Footprint,
            |binding| match *binding {
                Binding::Boundary { ring } => Some((ring, sign)),
                Binding::Proof { .. } => None,
            },
            |binding| match *binding {
                Binding::Proof { ring, value } => Some((ring, value)),
                Binding::Boundary { .. } => None,
            },
        );
        if let Some(selection) = &selection {
            for (valid, &positive) in valid.iter_mut().zip(&selection.valid) {
                *valid &= positive;
            }
        } else {
            valid.fill(false);
        }
        if let Some(selection) = selection
            && valid.iter().all(|&valid| valid)
        {
            let selected = select_surface(
                &drawing,
                selection.faces,
                if positive {
                    SurfaceSide::Left
                } else {
                    SurfaceSide::Right
                },
            );
            if !selected.is_empty() {
                let count = selected.coordinate_count();
                if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
                    continue;
                }
                return selected.publish(budget);
            }
            valid.fill(false);
        }
        let mut changed = false;
        for (cap, valid) in caps.iter_mut().zip(valid) {
            if !valid {
                changed |= cap.refine(cap_radius.scaled(1.0));
            }
        }
        if !changed {
            return Err(unrepresentable(budget.operation()));
        }
        refinement = CapacityRefinement::new(minimum);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sphere() -> GeodesicMetric {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("a geographic source");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        GeodesicMetric::from_model(&model).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn antipodal_pair_full_proof_needs_no_published_circle_credit() {
        let metric = sphere();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget.add(crate::geometry::GENERATED_ITEM_LIMIT).unwrap();
        let shape = buffer(
            vec![Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, 0.0)],
            &metric,
            DiskRadius::from_parts(100.0_f64.to_radians(), 0).unwrap(),
            100.0_f64.to_radians(),
            DiskAccuracy::Buffer,
            &mut budget,
        )
        .unwrap();
        assert!(matches!(shape, Shape::Polygon(polygon) if polygon.is_full()));
        assert_eq!(budget.remaining(), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn separate_polar_disks_use_individual_exterior_proofs() {
        let metric = sphere();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let shape = buffer(
            vec![Point::new_raw_xy(0.0, 90.0), Point::new_raw_xy(30.0, -90.0)],
            &metric,
            DiskRadius::from_parts(20.0_f64.to_radians(), 0).unwrap(),
            20.0_f64.to_radians(),
            DiskAccuracy::Absolute(0.001),
            &mut budget,
        )
        .unwrap();
        let source = crate::geometry::NativeChartSource::build(&shape, metric.frame).unwrap();
        let query = source.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.0, -90.0)).unwrap());
        assert!(!query.covers(Point::new_raw_xy(0.0, 0.0)).unwrap());
    }
}
