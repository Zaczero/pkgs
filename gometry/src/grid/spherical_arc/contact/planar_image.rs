//! Periodic affine contacts over one native H3 arc, without turn enumeration.
//!
//! A nonhorizontal source is inverted at the native arc's latitude. Contacts
//! occur when source longitude minus the arc's continuous longitude is an
//! integer period. Native arc refinement encloses that scalar phase family and
//! supplies an actual original-span parameter bracket to the image owner.

use super::super::vectors::{certified_vector_latitude, certified_vector_longitude};
use super::super::{ArcContact, Bound, H3FanPlan, OrderedMinorArc, PI_HI, PI_LO, Vec3Bound};
use crate::error::Result;
use crate::geometry::{
    PlanarImageActivity, PlanarImageContactRange, PlanarImageCurve, PlanarImageQuery,
};

/// Refine native target parameters, retaining integer source phases implicitly.
///
/// `active_only` asks for physical image interfaces; ordinary overlap may use
/// any already-selected source support. Native endpoint uncertainty is an
/// explicit unresolved result, never a geometric exclusion.
pub(in crate::grid) fn classify_planar_image_contact(
    query: &PlanarImageQuery<'_>,
    curve: &PlanarImageCurve<'_>,
    arc: &OrderedMinorArc,
    fan: &H3FanPlan,
    active_only: bool,
) -> Result<ArcContact> {
    if !fan.matches_cell(arc.supplier) {
        return Ok(ArcContact::Uncertain);
    }
    let mut stack = vec![Bound::new(0.0, 1.0).expect("native arc domain")];
    let mut unresolved = false;
    while let Some(domain) = stack.pop() {
        let Some(window) = window(arc, domain) else {
            let endpoints = [
                ray_window(arc, Bound::exact(domain.lo).expect("finite endpoint")),
                ray_window(arc, Bound::exact(domain.hi).expect("finite endpoint")),
            ];
            let middle = f64::midpoint(domain.lo, domain.hi);
            if let [Some(a), Some(b)] = endpoints
                && arc.longitude.is_some()
                && !overlapping_rays(a, b)
                && domain.lo < middle
                && middle < domain.hi
            {
                stack.push(Bound::new(middle, domain.hi).expect("native right interval"));
                stack.push(Bound::new(domain.lo, middle).expect("native left interval"));
            } else {
                unresolved = true;
            }
            continue;
        };
        let Some(range) = window.source_range(query, curve)? else {
            continue;
        };
        if !query.contact_has_phase(&range)? {
            continue;
        }
        let activity = if active_only {
            query.activity(curve, &range.parameter)?
        } else {
            PlanarImageActivity::AllActive
        };
        if activity == PlanarImageActivity::AllAbsorbed {
            continue;
        }
        let endpoints = [window_at(arc, domain.lo), window_at(arc, domain.hi)];
        if let [Some(a), Some(b)] = endpoints {
            let a_range = a.source_range(query, curve)?;
            let b_range = b.source_range(query, curve)?;
            if let (Some(a_range), Some(b_range)) = (a_range, b_range)
                && activity == PlanarImageActivity::AllActive
                && range.source_interior
                && query.crosses_phase(&a_range, &b_range)?
            {
                return Ok(ArcContact::Open);
            }
            if overlapping_rays(a.ray, b.ray) {
                // Both endpoints are already inside the same native supplier
                // uncertainty. Splitting their parameter cannot establish the
                // missing geometric distinction from this preparation.
                unresolved = true;
                continue;
            }
        }
        let middle = f64::midpoint(domain.lo, domain.hi);
        if middle <= domain.lo || middle >= domain.hi {
            unresolved = true;
            continue;
        }
        stack.push(Bound::new(middle, domain.hi).expect("native right arc interval"));
        stack.push(Bound::new(domain.lo, middle).expect("native left arc interval"));
    }
    Ok(if unresolved {
        ArcContact::Uncertain
    } else {
        ArcContact::None
    })
}

/// Native ray and one continuous branch of its outward angular window.
struct Window {
    ray: Vec3Bound,
    longitude: Bound,
    latitude: Bound,
}

impl Window {
    /// Bind this native angular enclosure to the original selected source span.
    fn source_range(
        &self,
        query: &PlanarImageQuery<'_>,
        curve: &PlanarImageCurve<'_>,
    ) -> Result<Option<PlanarImageContactRange>> {
        query.contact_range(curve, [self.longitude.lo, self.longitude.hi], [
            self.latitude.lo,
            self.latitude.hi,
        ])
    }
}

fn window_at(arc: &OrderedMinorArc, parameter: f64) -> Option<Window> {
    window(arc, Bound::exact(parameter)?)
}

fn window(arc: &OrderedMinorArc, parameter: Bound) -> Option<Window> {
    let ray = ray_window(arc, parameter)?;
    let native_branch = arc.longitude?.envelope()?;
    let native_branch = Bound::new(native_branch.lower.lo, native_branch.upper.hi)?;
    let longitude = continuous_longitude(ray, native_branch)?;
    let degrees = |radians: Bound| {
        radians
            .mul(Bound::exact(180.0)?)?
            .div(Bound::new(PI_LO, PI_HI)?)
    };
    Some(Window {
        ray,
        longitude: degrees(longitude)?,
        latitude: degrees(certified_vector_latitude(ray)?)?,
    })
}

fn ray_window(arc: &OrderedMinorArc, parameter: Bound) -> Option<Vec3Bound> {
    arc.start
        .scale(Bound::exact(1.0)?.sub(parameter)?)?
        .add(arc.end.scale(parameter)?)?
        .normalized()
}

/// Reuse the native inverse in either horizontal half-turn frame. The rotated
/// frame keeps an antimeridian contact away from atan2's branch cut; the native
/// directed branch, not a rounded point, chooses the physical longitude lift.
fn continuous_longitude(ray: Vec3Bound, native_branch: Bound) -> Option<Bound> {
    let pi = Bound::new(PI_LO, PI_HI)?;
    let turn = Bound::new(PI_LO, PI_HI)?.mul(Bound::exact(2.0)?)?;
    for (rotated, offset) in [
        (ray, Bound::exact(0.0)?),
        (
            Vec3Bound {
                x: ray.x.neg(),
                y: ray.y.neg(),
                z: ray.z,
            },
            pi,
        ),
    ] {
        let Some(longitude) =
            certified_vector_longitude(rotated).and_then(|value| value.add(offset))
        else {
            continue;
        };
        let mut continuous = None::<Bound>;
        for shift in [-1.0, 0.0, 1.0] {
            if let Some(candidate) = longitude
                .add(turn.mul(Bound::exact(shift)?)?)?
                .intersection(native_branch)
            {
                continuous = Some(continuous.map_or(candidate, |previous| {
                    Bound::new(previous.lo.min(candidate.lo), previous.hi.max(candidate.hi))
                        .expect("finite native longitude hull")
                }));
            }
        }
        if continuous.is_some() {
            return continuous;
        }
    }
    None
}

const fn overlapping_rays(a: Vec3Bound, b: Vec3Bound) -> bool {
    a.x.intersection(b.x).is_some()
        && a.y.intersection(b.y).is_some()
        && a.z.intersection(b.z).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::PlanarImageSource;
    use crate::grid::spherical_arc::h3_fan::h3_cell_plan;

    #[test]
    fn equator_crossing_native_cell_window_retains_an_open_contact() {
        let cell = h3o::CellIndex::try_from(583_334_899_000_279_039_u64).unwrap();
        let plan = h3_cell_plan(cell, cell.resolution());
        let fan = plan.fan();
        let arcs = plan.arcs().unwrap();
        let arc = arcs
            .iter()
            .next()
            .expect("captured cell has its first boundary arc");
        let domain = Bound::new(0.289_062_5, 0.296_875).unwrap();
        let window = window(arc, domain).expect("equator-crossing window is enclosed");
        assert!(window.latitude.lo < 0.0 && window.latitude.hi > 0.0);
        assert!(window.latitude.hi - window.latitude.lo < 0.1);

        let shape = crate::io::parse_wkt("LINESTRING(90 0,95 0)").unwrap();
        let source = PlanarImageSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        let curve = query.curves().next().expect("original equatorial span");
        assert_eq!(
            classify_planar_image_contact(&query, &curve, arc, &fan, false).unwrap(),
            ArcContact::Open
        );
    }

    #[test]
    fn a_wide_source_phase_family_finds_a_native_contact_without_expanding_turns() {
        let shape = crate::io::parse_wkt(
            "POLYGON((-60000000 -60,-59999999 -60,60000001 60,60000000 60,-60000000 -60))",
        )
        .unwrap();
        let source = PlanarImageSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        let cell = h3o::LatLng::new(0.0, 0.0)
            .unwrap()
            .to_cell(h3o::Resolution::Zero);
        let plan = h3_cell_plan(cell, cell.resolution());
        let fan = plan.fan();
        assert!(matches!(fan, H3FanPlan::Certified(_)));
        let mut found = false;
        for curve in query.curves() {
            let [a, b] = curve.points().unwrap();
            if a[1] == b[1] {
                continue;
            }
            for arc in plan.arcs().unwrap().iter() {
                found |= classify_planar_image_contact(&query, &curve, arc, &fan, true).unwrap()
                    == ArcContact::Open;
                if found {
                    break;
                }
            }
            if found {
                break;
            }
        }
        assert!(found);
    }
}
