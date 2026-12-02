//! Carried spherical clipping lines and their first local normal contacts.
//!
//! The cap equation in the corner's Exp chart is convex. Its descending root
//! selects the contact continuous with an ordinary flat Euclidean miter clip.

use super::super::metric_disk::{DiskRadius, GeographicTravel};
use super::joins::half_turn;
use crate::error::Result;
use crate::geometry::{ExactDyadic, ExactRational, GeometryErrorKind, Point};

/// One canonical outside bisector, expressed in its incoming physical frame.
///
/// The incoming tangent is followed by its right normal. Half-turn coefficients
/// remain scaled: a subnormal turn can otherwise disappear on halving.
#[derive(Clone, Copy)]
pub(super) struct ClipLine {
    incoming: [f64; 2],
    half: [DiskRadius; 2],
}

/// Symmetric local contacts with the two actual incident normal curves.
#[derive(Clone, Copy, Debug)]
pub(super) struct ClipContact {
    /// Backwards incoming and forwards outgoing source-foot displacement.
    pub(super) trim: DiskRadius,
    /// Positive distance along the clip from its bisector midpoint.
    pub(super) along: DiskRadius,
}

impl ClipLine {
    /// Canonical left turn, whose outside normals lie on its right side.
    pub(super) fn new(incoming: [f64; 2], outgoing: [f64; 2]) -> Result<Self> {
        let length = incoming[0].hypot(incoming[1]);
        Ok(Self {
            incoming: incoming.map(|component| component / length),
            half: half_turn(incoming, outgoing)?,
        })
    }

    /// Whether this same carried frame consumes the incident normal ends.
    pub(super) fn consumes(self, limit: f64) -> bool {
        limit < self.half[1].scaled(1.0)
    }

    /// Euclidean source-foot distance per unit radius for this consuming clip.
    pub(super) fn euclidean_trim_factor(self, limit: f64) -> Result<DiskRadius> {
        debug_assert!(self.consumes(limit));
        let difference = self.half[1]
            .temporary_dyadic()
            .try_subtract(ExactDyadic::from_f64(limit))?;
        DiskRadius::from_dyadic_magnitude(difference)?.quotient_radius(self.half[0])
    }

    /// Map the actual carried line, retaining transverse and orientation scale.
    pub(super) fn sample(
        self,
        travel: &GeographicTravel<'_>,
        center: Point,
        offset: DiskRadius,
        along: &ExactDyadic,
    ) -> Result<Point> {
        travel.at_retained_components(center, self.components(&offset.temporary_dyadic(), along)?)
    }

    /// Height and along-line coordinates of one physical EN vector.
    ///
    /// Invert the SAME retained carrier used by sampling. Its rounded unit-frame
    /// coefficients need not have exactly unit squared norm.
    pub(super) fn coordinates(self, direction: [f64; 2]) -> Result<[ExactRational; 2]> {
        let basis = [
            self.components(&ExactDyadic::one(), &ExactDyadic::zero())?,
            self.components(&ExactDyadic::zero(), &ExactDyadic::one())?,
        ];
        let norm = ExactDyadic::try_add_refs(
            &basis[0][0].try_product(&basis[0][0])?,
            &basis[0][1].try_product(&basis[0][1])?,
        )?;
        let project = |axis: &[ExactDyadic; 2]| -> Result<ExactRational> {
            ExactRational::new(
                ExactDyadic::try_add_refs(
                    &axis[0].try_product(&ExactDyadic::from_f64(direction[0]))?,
                    &axis[1].try_product(&ExactDyadic::from_f64(direction[1]))?,
                )?,
                norm.clone(),
            )
        };
        Ok([project(&basis[0])?, project(&basis[1])?])
    }

    /// Physical length of one unit carrier coordinate, before selected-axis scaling.
    pub(super) fn physical_scale(self) -> f64 {
        self.incoming[0].hypot(self.incoming[1])
            * self.half[0].scaled(1.0).hypot(self.half[1].scaled(1.0))
    }

    /// Retain both physical components before direct-geodesic heading reduction.
    fn components(self, offset: &ExactDyadic, along: &ExactDyadic) -> Result<[ExactDyadic; 2]> {
        let [sine, cosine] = self.half.map(DiskRadius::temporary_dyadic);
        let forward = offset
            .try_product(&sine)?
            .try_subtract(along.try_product(&cosine)?)?;
        let right =
            ExactDyadic::try_add_refs(&offset.try_product(&cosine)?, &along.try_product(&sine)?)?;
        let [east, north] = self.incoming;
        Ok([
            ExactDyadic::try_add_refs(
                &forward.try_product(&ExactDyadic::from_f64(east))?,
                &right.try_product(&ExactDyadic::from_f64(north))?,
            )?,
            forward
                .try_product(&ExactDyadic::from_f64(north))?
                .try_subtract(right.try_product(&ExactDyadic::from_f64(east))?)?,
        ])
    }

    /// First contact in the local quarter-turn source continuation domain.
    ///
    /// With `h=limit*r`, `l=hypot(h,u)`, the incoming circle requires
    /// `G(u)=sin(r)*l/sin(l)-h*cos(half)-u*sin(half)=0`.
    /// `l/sin(l)` is increasing and strictly convex below pi/2, hence G has
    /// one minimum and at most two roots. Only its descending root is local.
    pub(super) fn contact(self, radius: DiskRadius, limit: f64) -> Result<ClipContact> {
        let h = radius.product(limit)?;
        let sine_radius = sine(radius)?;
        let [sine_half, cosine_half] = self.half;
        debug_assert!(
            DiskRadius::from_parts(limit, 0)?
                .compare(cosine_half)
                .is_lt()
        );
        let quarter = std::f64::consts::FRAC_PI_2;
        let height = h.scaled(1.0);
        let horizon = DiskRadius::from_parts(((quarter - height) * (quarter + height)).sqrt(), 0)?;
        let zero = DiskRadius::from_parts(0.0, 0)?;
        let values = |u| -> Result<[DiskRadius; 2]> {
            let angle = norm(h, u)?.scaled(1.0);
            let factor = if angle < f64::EPSILON.sqrt() {
                1.0
            } else {
                angle / angle.sin()
            };
            Ok([
                sine_radius.product(factor)?,
                sum(h.product_radius(cosine_half)?, u.product_radius(sine_half)?)?,
            ])
        };
        let derivative = |u: DiskRadius| -> Result<std::cmp::Ordering> {
            let angle = norm(h, u)?.scaled(1.0);
            // Derivative of (x/sin(x)), divided by x. The small-angle
            // expansion avoids subtracting two nearly equal trigonometric terms.
            // Differentiate x/sin(x)=1+x²/6+7x⁴/360+31x⁶/15120+...
            let q = if angle < 0.01 {
                let x = angle * angle;
                1.0 / 3.0 + x * (7.0 / 90.0 + x * (31.0 / 2520.0 + x * (127.0 / 75600.0)))
            } else {
                let (sine, cosine) = angle.sin_cos();
                (sine - angle * cosine) / (angle * sine * sine)
            };
            Ok(sine_radius
                .product_radius(u)?
                .product(q)?
                .compare(sine_half))
        };
        let mut upper = horizon;
        let [lhs, rhs] = values(upper)?;
        if !lhs.compare(rhs).is_lt() {
            // If G(horizon)>=0, h<r*cos(half)<pi/2*cos(half)
            // implies G'(horizon)>0. The unique minimum is already local;
            // continuing beyond the horizon cannot reveal an earlier root.
            let mut lower = zero;
            loop {
                let middle = midpoint(lower, upper)?;
                if middle == lower || middle == upper {
                    break;
                }
                match derivative(middle)? {
                    std::cmp::Ordering::Less => lower = middle,
                    std::cmp::Ordering::Equal => {
                        lower = middle;
                        upper = middle;
                    },
                    std::cmp::Ordering::Greater => upper = middle,
                }
            }
            upper = midpoint(lower, upper)?;
            let [lhs, rhs] = values(upper)?;
            let band = 64.0 * f64::EPSILON;
            if lhs.compare(rhs.product(1.0 + band)?).is_gt() {
                return Err(GeometryErrorKind::message(
                    "offset_curve: carried miter clip has no admissible local normal contact",
                ));
            }
            if !lhs.compare(rhs.product(1.0 - band)?).is_lt() {
                return Err(GeometryErrorKind::message(
                    "offset_curve: carried miter contact is unresolved at working precision",
                ));
            }
        }
        let mut lower = zero;
        loop {
            let middle = midpoint(lower, upper)?;
            if middle == lower || middle == upper {
                break;
            }
            let [lhs, rhs] = values(middle)?;
            match lhs.compare(rhs) {
                std::cmp::Ordering::Less => upper = middle,
                std::cmp::Ordering::Equal => {
                    lower = middle;
                    upper = middle;
                },
                std::cmp::Ordering::Greater => lower = middle,
            }
        }
        let along = midpoint(lower, upper)?;
        let angle = norm(h, along)?.scaled(1.0);
        let forward = along
            .product_radius(cosine_half)?
            .temporary_dyadic()
            .try_subtract(h.product_radius(sine_half)?.temporary_dyadic())?;
        if !forward.cmp(&ExactDyadic::zero()).is_gt() {
            return Err(GeometryErrorKind::message(
                "offset_curve: carried miter contact has no resolved local source foot",
            ));
        }
        let numerator = DiskRadius::from_dyadic_magnitude(forward)?.product(
            if angle < f64::EPSILON.sqrt() {
                1.0
            } else {
                angle.sin() / angle
            },
        )?;
        let tangent = numerator.quotient(angle.cos())?;
        let rounded = tangent.scaled(1.0);
        let trim = if rounded < f64::EPSILON.sqrt() {
            tangent
        } else {
            DiskRadius::from_parts(rounded.atan(), 0)?
        };
        Ok(ClipContact { trim, along })
    }
}

fn sine(angle: DiskRadius) -> Result<DiskRadius> {
    let rounded = angle.scaled(1.0);
    if rounded < f64::EPSILON.sqrt() {
        Ok(angle)
    } else {
        angle.product(rounded.sin() / rounded)
    }
}

fn sum(first: DiskRadius, second: DiskRadius) -> Result<DiskRadius> {
    let (large, small) = if first.compare(second).is_lt() {
        (second, first)
    } else {
        (first, second)
    };
    if large.is_zero() {
        Ok(large)
    } else {
        large.product(1.0 + small.ratio(large))
    }
}

fn midpoint(first: DiskRadius, second: DiskRadius) -> Result<DiskRadius> {
    sum(first, second)?.product(0.5)
}

/// Norm of two retained carrier coordinates in their common selected-axis units.
pub(super) fn norm(first: DiskRadius, second: DiskRadius) -> Result<DiskRadius> {
    let (large, small) = if first.compare(second).is_lt() {
        (second, first)
    } else {
        (first, second)
    };
    if large.is_zero() {
        Ok(large)
    } else {
        large.product(1.0_f64.hypot(small.ratio(large)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consuming_clip_uses_the_actual_spherical_normal_contact() {
        let r = 0.1;
        let limit = 0.1;
        let contact = ClipLine::new([1.0, 0.0], [0.0, 1.0])
            .unwrap()
            .contact(DiskRadius::from_parts(r, 0).unwrap(), limit)
            .unwrap();
        let delta = contact.trim.scaled(1.0);
        // Independent sphere point on the incoming normal: (cos(r)cos(d),
        // -cos(r)sin(d), -sin(r)). Its spherical Log meets (east-south)/sqrt(2).
        let longitude_component = -r.cos() * delta.sin();
        let north_component = -r.sin();
        let angle = (r.cos() * delta.cos()).acos();
        let projection = (longitude_component - north_component) * angle / angle.sin()
            * std::f64::consts::FRAC_1_SQRT_2;
        assert!((projection - limit * r).abs() < 64.0 * f64::EPSILON * r);
        assert!((delta - (r - std::f64::consts::SQRT_2 * limit * r)).abs() > 1e-5);
        assert!(delta > 0.0 && delta < std::f64::consts::FRAC_PI_2);
    }

    #[test]
    fn tiny_radius_retains_both_the_clip_span_and_its_source_trim() {
        let radius = DiskRadius::from_parts(1.0, -2100).unwrap();
        let contact = ClipLine::new([1.0, 0.0], [0.0, 1.0])
            .unwrap()
            .contact(radius, 0.1)
            .unwrap();
        let expected = 1.0 - std::f64::consts::SQRT_2 * 0.1;
        assert!((contact.trim.ratio(radius) - expected).abs() < 64.0 * f64::EPSILON);
        assert!(!contact.along.is_zero());
        assert_eq!(contact.along.scaled(1.0), 0.0);
    }

    #[test]
    fn narrow_turn_can_have_no_local_clip_contact_despite_admitted_normals() {
        let line = ClipLine::new([1.0, 0.0], [0.1_f64.cos(), 0.1_f64.sin()]).unwrap();
        // In the local hemisphere, w_n >= sin(1), |w_t| <= pi/2.
        // Thus the bisector projection is at least
        // cos(.05)*sin(1)-sin(.05)*pi/2 > .7, strictly beyond h=.1.
        let error = line
            .contact(DiskRadius::from_parts(1.0, 0).unwrap(), 0.1)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no admissible local normal contact")
        );
    }

    #[test]
    fn local_contact_uses_first_root_when_both_hemisphere_ends_are_outside() {
        let r = 1.4_f64;
        let foot = 0.8_f64;
        let x = r.cos() * foot.cos();
        let east = -r.cos() * foot.sin();
        let north = -r.sin();
        let angle = x.acos();
        // Choose the clipping height through this explicit point on the normal
        // circle. A second contact exists after the projection minimum.
        let height = (east - north) * angle / angle.sin() / std::f64::consts::SQRT_2;
        let horizon = (std::f64::consts::FRAC_PI_2.powi(2) - height * height).sqrt();
        assert!(
            r.sin() * std::f64::consts::FRAC_PI_2 > (height + horizon) / std::f64::consts::SQRT_2
        );
        let contact = ClipLine::new([1.0, 0.0], [0.0, 1.0])
            .unwrap()
            .contact(DiskRadius::from_parts(r, 0).unwrap(), height / r)
            .unwrap();
        assert!((contact.trim.scaled(1.0) - foot).abs() < 256.0 * f64::EPSILON);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn clip_keeps_a_subnormal_half_turn_and_transverse_native_component() {
        use crate::crs::{GeodesicMetric, MetricModel, SelectedSphere, SphereRadius};
        use crate::geometry::space::GeometryModel;

        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!()
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let line = ClipLine::new([1.0, 0.0], [1.0, f64::from_bits(1)]).unwrap();
        let radius = DiskRadius::from_parts(1.0, -1075).unwrap();
        let point = line
            .sample(
                &travel,
                Point::new_raw_xy(0.0, 0.0),
                radius.product(0.5).unwrap(),
                &ExactDyadic::from_f64(0.5),
            )
            .unwrap();
        let expected = -radius.scaled((0.5_f64.sin() / 0.5) * (180.0 / std::f64::consts::PI));
        assert!(point.y < 0.0);
        assert!((point.y - expected).abs() <= f64::from_bits(1));
        assert!((point.x + 0.5_f64.to_degrees()).abs() < 64.0 * f64::EPSILON * 180.0);
    }
}
