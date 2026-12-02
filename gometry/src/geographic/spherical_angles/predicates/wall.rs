//! Exact directions where an original carrier meets a prescribed wall.
//!
//! A parallel is not a great-circle plane. Retain its selected quadratic
//! branch for incidence and ordering, without re-admitting angular samples.

use super::{
    Direction, ExactRational, ExactSign, Fixed, Interval, OriginalDirection,
    OriginalSphericalAngle, Predicates, Result, Scalar, SourceAngles, Unmetered, Work, cross,
    cross_filter, dot, dot_filter, exact_quarter, filter_sign, original_components, trigonometric,
    trigonometric_filter_with_work,
};

/// Positive homogeneous direction `base + coefficient * sqrt(discriminant)`.
/// Its Cartesian scale is the horizontal squared norm of the carrier normal.
#[derive(Clone)]
pub(crate) struct WallDirection {
    base: [Scalar; 3],
    coefficient: [Scalar; 3],
    discriminant: Scalar,
    scale: Scalar,
    /// Prescribed physical latitude, when issued by a parallel equation.
    latitude: Option<OriginalSphericalAngle>,
    /// Prescribed physical longitude of a nonpolar forward meridian contact.
    longitude: Option<OriginalSphericalAngle>,
}

/// One nominated carrier clock: an optional strict bracket and its exact sign test.
pub(crate) struct PreparedWallProbes<Compare> {
    /// Outward limits when fast enclosures locate the contact inside the carrier.
    pub(crate) bracket: Option<[ExactRational; 2]>,
    /// Exact comparison with that same contact at any nominated rational probe.
    pub(crate) compare: Compare,
}

impl Predicates {
    /// Exact signs of the two equatorial components of a direction.
    pub(crate) fn equatorial_signs(&self, direction: Direction<'_>) -> Result<[ExactSign; 2]> {
        let [x, y, _] = direction.components()?;
        Ok([x.sign(&self.angles)?, y.sign(&self.angles)?])
    }

    pub(crate) fn parallel_wall_contacts(
        &self,
        endpoints: [Direction<'_>; 2],
        latitude: &OriginalSphericalAngle,
    ) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
        self.parallel_wall_contacts_with_work(endpoints, latitude, &mut Unmetered)
    }

    pub(crate) fn parallel_wall_contacts_with_work(
        &self,
        endpoints: [Direction<'_>; 2],
        latitude: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
        work.charge_into_error(1)?;
        parallel_arc_contacts(&self.angles, endpoints, latitude, work)
    }

    pub(crate) fn meridian_wall_contacts(
        &self,
        endpoints: [Direction<'_>; 2],
        equatorial: &OriginalDirection,
    ) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
        self.meridian_wall_contacts_with_work(endpoints, equatorial, &mut Unmetered)
    }

    pub(crate) fn meridian_wall_contacts_with_work(
        &self,
        endpoints: [Direction<'_>; 2],
        equatorial: &OriginalDirection,
        work: &mut impl Work,
    ) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
        work.charge_into_error(1)?;
        meridian_arc_contact(&self.angles, endpoints, equatorial, work)
    }

    /// Compare a strict contact to a probe in its carrier's homogeneous
    /// clock. The contact remains authoritative when the probe is rounded.
    pub(crate) fn compare_wall_probe(
        &self,
        endpoints: [Direction<'_>; 2],
        contact: &WallDirection,
        probe: &ExactRational,
    ) -> Result<ExactSign> {
        if let Some(sign) = CarrierClock::filter(endpoints, contact, probe)? {
            return Ok(sign);
        }
        CarrierClock::new(endpoints)?.compare(contact, probe, &self.angles)
    }

    /// Prepare repeated exact comparisons and an optional outward enclosure
    /// for one strict contact on its carrier's projective clock.
    pub(crate) fn prepare_wall_probes<'a>(
        &'a self,
        endpoints: [Direction<'_>; 2],
        contact: &'a WallDirection,
    ) -> Result<PreparedWallProbes<impl Fn(&ExactRational) -> Result<ExactSign> + 'a>> {
        let clock = CarrierClock::new(endpoints)?;
        // The probe plane is affine. Dot its endpoints with the retained
        // radical terms once, before any probe multiplies their coefficients.
        let terms = |plane: &[Scalar; 3]| -> Result<[Scalar; 2]> {
            Ok([
                dot(plane, &contact.base)?,
                dot(plane, &contact.coefficient)?,
            ])
        };
        let first = terms(&clock.first)?;
        let last = terms(&clock.last)?;
        let radical = contact.discriminant.enclosure().sqrt();
        let enclose = |[base, coefficient]: &[Scalar; 2]| {
            base.enclosure().add(coefficient.enclosure().mul(radical))
        };
        let a = enclose(&first);
        let b = enclose(&last);
        let bracket = if a.lower() > 0.0 && b.upper() < 0.0 {
            // The root increases with the positive first evaluation and
            // decreases with the magnitude of the negative last evaluation.
            // Keep the numerator's value correlated with its denominator.
            let root = |positive, negative| {
                let positive = Interval::exact(positive);
                positive.div(positive.add(Interval::exact(negative)))
            };
            let lower = root(a.lower(), -b.lower()).lower();
            let upper = root(a.upper(), -b.upper()).upper();
            (0.0 < lower && lower < upper && upper < 1.0)
                .then(|| [lower, upper].map(ExactRational::from_f64))
        } else {
            None
        };
        // Reuse outward bounds of the same two affine endpoints on every
        // ambiguous probe. Only the weights change during nomination.
        let fixed_terms = std::cell::OnceCell::new();
        let compare = move |probe: &ExactRational| -> Result<ExactSign> {
            let from_weight = ExactRational::one().try_subtract(probe)?;
            let from = Scalar::rational(&from_weight)?;
            let to = Scalar::rational(probe)?;
            if let Some(sign) = filter_sign(a.mul(from.enclosure()).add(b.mul(to.enclosure()))) {
                return Ok(sign);
            }
            let (
                fixed,
                [base_first, coefficient_first],
                [base_last, coefficient_last],
                discriminant,
            ) = fixed_terms.get_or_try_init(|| -> Result<_> {
                // The same endpoint bounds must discriminate probes roughly a
                // binary64 significand apart even after carrier cancellation.
                // Pay for these guard bits once, not fresh symbolic products on
                // each late bisection. Unresolved signs remain exact below.
                let fixed = Fixed::new(192, &self.angles)?;
                let first = [
                    first[0].fixed_bounds(&fixed)?,
                    first[1].fixed_bounds(&fixed)?,
                ];
                let last = [last[0].fixed_bounds(&fixed)?, last[1].fixed_bounds(&fixed)?];
                let discriminant = contact.discriminant.fixed_bounds(&fixed)?;
                Ok((fixed, first, last, discriminant))
            })?;
            let fixed_from = fixed.rational(&from_weight)?;
            let fixed_to = fixed.rational(probe)?;
            let fixed_affine = |first, last| {
                fixed.add(
                    &fixed.multiply(first, &fixed_from)?,
                    &fixed.multiply(last, &fixed_to)?,
                )
            };
            if let Some(sign) = fixed.radical_sign(
                &fixed_affine(base_first, base_last)?,
                &fixed_affine(coefficient_first, coefficient_last)?,
                discriminant,
            )? {
                return Ok(sign);
            }
            let [first_base, first_coefficient] = &first;
            let [last_base, last_coefficient] = &last;
            let affine =
                |first: &Scalar, last: &Scalar| first.product(&from)?.add(&last.product(&to)?);
            radical_sign(
                &affine(first_base, last_base)?,
                &affine(first_coefficient, last_coefficient)?,
                &contact.discriminant,
                &self.angles,
            )
        };
        Ok(PreparedWallProbes { bracket, compare })
    }

    /// Compare contact directions in the order of a common admitted minor
    /// carrier. The first endpoint's projection on a unit contact decreases
    /// strictly along this arc, irrespective of either contact's scale.
    pub(crate) fn compare_wall_stations(
        &self,
        [start, end]: [Direction<'_>; 2],
        left: &WallDirection,
        right: &WallDirection,
    ) -> Result<std::cmp::Ordering> {
        if let (Direction::Original(first), Direction::Original(last)) = (start, end)
            && let (Some(a), Some(b)) = (&left.latitude, &right.latitude)
            && self.angles.sign(
                &first
                    .site()
                    .longitude()
                    .try_subtract(last.site().longitude())?,
            )? == ExactSign::Zero
        {
            // Both ends have the same physical longitude, so the admitted
            // minor arc follows the forward meridian with monotone latitude.
            // Use the wall equations directly, even for adjacent latitudes.
            let traversal = self.angles.sign(
                &last
                    .site()
                    .latitude()
                    .try_subtract(first.site().latitude())?,
            )?;
            if traversal != ExactSign::Zero {
                let difference = self.angles.sign(&a.try_subtract(b)?)?;
                return Ok(match difference {
                    ExactSign::Zero => std::cmp::Ordering::Equal,
                    sign if sign == traversal => std::cmp::Ordering::Greater,
                    ExactSign::Positive | ExactSign::Negative => std::cmp::Ordering::Less,
                });
            }
        }
        if let (Direction::Original(first), Direction::Original(last)) = (start, end)
            && let (Some(a), Some(b)) = (&left.longitude, &right.longitude)
            && first.site().latitude().is_zero()
            && last.site().latitude().is_zero()
        {
            // On the equator the physical longitude is monotone along the
            // admitted minor arc. Lift all three differences from the same
            // start, so this also works on either side of the periodic seam.
            let start = first.site().longitude();
            let lift = |angle: &OriginalSphericalAngle| {
                angle.try_subtract(start)?.minor_lift(&self.angles)
            };
            if let (Some(end), Some(a), Some(b)) =
                (lift(last.site().longitude())?, lift(a)?, lift(b)?)
            {
                let traversal = self.angles.sign(&end)?;
                if traversal != ExactSign::Zero {
                    let difference = self.angles.sign(&a.try_subtract(&b)?)?;
                    return Ok(match difference {
                        ExactSign::Zero => std::cmp::Ordering::Equal,
                        sign if sign == traversal => std::cmp::Ordering::Greater,
                        ExactSign::Positive | ExactSign::Negative => std::cmp::Ordering::Less,
                    });
                }
            }
        }
        Ok(
            match left.compare_projection(
                right,
                &start.components()?,
                &self.angles,
                &mut Unmetered,
            )? {
                ExactSign::Positive => std::cmp::Ordering::Less,
                ExactSign::Zero => std::cmp::Ordering::Equal,
                ExactSign::Negative => std::cmp::Ordering::Greater,
            },
        )
    }

    /// Place an already settled direction on a wall-comparison unit scale.
    /// This involves no angular nomination or dyadic conversion.
    pub(crate) fn wall_direction(&self, direction: Direction<'_>) -> Result<WallDirection> {
        let ray = direction.components()?;
        let squared = dot(&ray, &ray)?;
        Ok(WallDirection::from_nonzero_ray(ray, squared))
    }

    /// Exact direction of a rational station, retaining the relative scales
    /// of the two homogeneous endpoints.
    pub(crate) fn wall_carrier_station(
        &self,
        [first, last]: [Direction<'_>; 2],
        parameter: &ExactRational,
    ) -> Result<WallDirection> {
        let first = first.components()?;
        let last = last.components()?;
        let b = Scalar::rational(parameter)?;
        let a = Scalar::constant(1.0).subtract(&b)?;
        let ray = affine_components(&first, &last, |first, last| {
            first.product(&a)?.add(&last.product(&b)?)
        })?;
        let squared = dot(&ray, &ray)?;
        Ok(WallDirection::from_nonzero_ray(ray, squared))
    }

    /// Exact order of two retained wall rays on one admitted directed arc.
    pub(crate) fn wall_order_with_work(
        &self,
        start: Direction<'_>,
        left: &WallDirection,
        right: &WallDirection,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        work.charge_into_error(1)?;
        Ok(
            match left.compare_projection(right, &start.components()?, &self.angles, work)? {
                ExactSign::Positive => std::cmp::Ordering::Less,
                ExactSign::Zero => std::cmp::Ordering::Equal,
                ExactSign::Negative => std::cmp::Ordering::Greater,
            },
        )
    }

    pub(crate) fn wall_compare_probe_with_work(
        &self,
        endpoints: [Direction<'_>; 2],
        contact: &WallDirection,
        probe: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        work.charge_into_error(1)?;
        CarrierClock::new(endpoints)?.compare_with_work(contact, probe, &self.angles, work)
    }

    pub(crate) fn wall_angular_fraction_with_work(
        &self,
        endpoints: [Direction<'_>; 2],
        wall: &WallDirection,
        work: &mut impl Work,
    ) -> Result<f64> {
        // This fraction is for fields only: exact direction/order travel separately.
        work.charge_into_error(1)?;
        let start = endpoints[0]
            .enclosure()
            .map(|i| i.lower().midpoint(i.upper()));
        let end = endpoints[1]
            .enclosure()
            .map(|i| i.lower().midpoint(i.upper()));
        let dir = wall.direction_enclosure();
        let at = dir.map(|i| i.lower().midpoint(i.upper()));
        let angle = |a: [f64; 3], b: [f64; 3]| {
            let cross = [
                a[1] * b[2] - a[2] * b[1],
                a[2] * b[0] - a[0] * b[2],
                a[0] * b[1] - a[1] * b[0],
            ];
            cross[0]
                .hypot(cross[1])
                .hypot(cross[2])
                .atan2(a.into_iter().zip(b).map(|(a, b)| a * b).sum())
        };
        Ok(angle(start, at) / angle(start, end))
    }

    pub(crate) fn wall_latitude_sign_with_work(
        &self,
        contact: &WallDirection,
        latitude: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        let [sine, _] = trigonometric(latitude)?;
        radical_sign_with_work(
            &contact.base[2].subtract(&metered_product(&sine, &contact.scale, work)?)?,
            &contact.coefficient[2],
            &contact.discriminant,
            &self.angles,
            work,
        )
    }

    pub(crate) fn wall_longitude_band_with_work(
        &self,
        contact: &WallDirection,
        ends: [&OriginalDirection; 2],
        work: &mut impl Work,
    ) -> Result<Option<[bool; 2]>> {
        contact.meridian_sides(ends, false, &self.angles, work)
    }

    pub(crate) fn wall_carrier_probe_with_work(
        &self,
        [first, last]: [Direction<'_>; 2],
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<WallDirection> {
        work.charge_into_error(1)?;
        let first = first.components()?;
        let last = last.components()?;
        let b = Scalar::rational(parameter)?;
        let a = Scalar::rational(&ExactRational::one().try_subtract_with_work(parameter, work)?)?;
        let ray = affine_components(&first, &last, |first, last| {
            metered_product(first, &a, work)?.add(&metered_product(last, &b, work)?)
        })?;
        let squared = metered_dot(&ray, &ray, work)?;
        Ok(WallDirection::from_nonzero_ray(ray, squared))
    }

    /// Compare a contact's unit height with an original physical latitude.
    pub(crate) fn compare_wall_latitude(
        &self,
        contact: &WallDirection,
        latitude: &OriginalSphericalAngle,
    ) -> Result<ExactSign> {
        let [sine, _] = trigonometric(latitude)?;
        let [_, _, base] = &contact.base;
        let [_, _, coefficient] = &contact.coefficient;
        radical_sign(
            &base.subtract(&sine.product(&contact.scale)?)?,
            coefficient,
            &contact.discriminant,
            &self.angles,
        )
    }

    /// Clip a parallel contact to one forward longitude band and identify
    /// its coincident meridian ends before coordinate nomination.
    pub(crate) fn wall_longitude_sides(
        &self,
        contact: &WallDirection,
        ends: [&OriginalDirection; 2],
        singleton: bool,
    ) -> Result<Option<[bool; 2]>> {
        if let Some(longitude) = &contact.longitude {
            match self.original_short_band_sides(longitude, ends, singleton)? {
                ShortBandMembership::Inside(sides) => return Ok(Some(sides)),
                ShortBandMembership::Outside => return Ok(None),
                ShortBandMembership::Unsupported => {},
            }
        }
        contact.meridian_sides(ends, singleton, &self.angles, &mut Unmetered)
    }

    /// Original latitude order needs no trigonometry or direction normalization.
    pub(crate) fn original_latitude_side(
        &self,
        first: &OriginalSphericalAngle,
        last: &OriginalSphericalAngle,
    ) -> Result<ExactSign> {
        self.angles.sign(&first.try_subtract(last)?)
    }

    /// Compare authored longitudes on a certified short band using their
    /// original angle expressions. An unsupported width leaves the plane test
    /// responsible, including the forward branch at half a turn.
    pub(crate) fn original_short_band_sides(
        &self,
        longitude: &OriginalSphericalAngle,
        [west, east]: [&OriginalDirection; 2],
        singleton: bool,
    ) -> Result<ShortBandMembership> {
        let west = west.site().longitude();
        let east = east.site().longitude();
        let width = east.try_subtract(west)?;
        let sign = self.angles.sign(&width)?;
        let half = OriginalSphericalAngle::from_quarters(ExactRational::from_f64(2.0));
        if (sign != ExactSign::Positive && !(singleton && sign == ExactSign::Zero))
            || self.angles.sign(&width.try_subtract(&half)?)? != ExactSign::Negative
        {
            return Ok(ShortBandMembership::Unsupported);
        }
        let side = |bound| -> Result<Option<ExactSign>> {
            longitude
                .try_subtract(bound)?
                .minor_lift(&self.angles)?
                .map(|delta| self.angles.sign(&delta))
                .transpose()
        };
        let (Some(west), Some(east)) = (side(west)?, side(east)?) else {
            return Ok(ShortBandMembership::Unsupported);
        };
        Ok(
            if west != ExactSign::Negative && east != ExactSign::Positive {
                ShortBandMembership::Inside([west == ExactSign::Zero, east == ExactSign::Zero])
            } else {
                ShortBandMembership::Outside
            },
        )
    }
}

/// Exact original-angle classification when the forward short band is admitted.
pub(crate) enum ShortBandMembership {
    /// Closed membership; the two flags identify contact at the west and east ends.
    Inside([bool; 2]),
    Outside,
    /// Leave the band to the general meridian-plane predicate.
    Unsupported,
}

/// A complete intersection of a nondegenerate carrier with a nonpolar wall.
#[expect(
    clippy::large_enum_variant,
    reason = "one local result hands off at most two roots and allocates only for contacts that survive arc classification"
)]
enum ParallelIntersections {
    Coincident,
    Disjoint,
    Tangent(WallDirection),
    Crossing([WallDirection; 2]),
}

/// Closed minor-arc membership, classified before naming a numerical station.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ArcContact {
    Outside,
    First,
    Interior,
    Last,
}

/// Projective clock of a canonical directed carrier. The two derivative
/// planes keep the endpoints' actual homogeneous scales.
struct CarrierClock {
    first: [Scalar; 3],
    last: [Scalar; 3],
}

impl CarrierClock {
    fn new([first, last]: [Direction<'_>; 2]) -> Result<Self> {
        let first = first.components()?;
        let last = last.components()?;
        let normal = cross(&first, &last)?;
        Ok(Self {
            first: cross(&normal, &first)?,
            last: cross(&normal, &last)?,
        })
    }

    /// Compare the exact same affine plane as `compare` using outward bounds.
    /// Only strict separation can dispense with the symbolic carrier clock.
    fn filter(
        endpoints: [Direction<'_>; 2],
        contact: &WallDirection,
        probe: &ExactRational,
    ) -> Result<Option<ExactSign>> {
        let [first, last] = endpoints.map(Direction::filter);
        let normal = cross_filter(first, last);
        let first = cross_filter(normal, first);
        let last = cross_filter(normal, last);
        let rounded = probe.round()?;
        if !rounded.is_finite() {
            return Ok(None);
        }
        let to = Interval::from_bounds(rounded.next_down(), rounded.next_up());
        let from = Interval::exact(1.0).sub(to);
        let [ax, ay, az] = first;
        let [bx, by, bz] = last;
        let plane = [(ax, bx), (ay, by), (az, bz)].map(|(a, b)| a.mul(from).add(b.mul(to)));
        Ok(filter_sign(contact.plane_enclosure(plane)))
    }

    /// Compare a finite contact to a rational probe in this carrier's clock.
    /// For a minor arc, `(A × B) × ((1−t)A+tB)` points forward at the
    /// probe, so its dot sign gives the order even on arcs longer than 90°.
    fn compare(
        &self,
        contact: &WallDirection,
        probe: &ExactRational,
        angles: &SourceAngles,
    ) -> Result<ExactSign> {
        self.compare_with_work(contact, probe, angles, &mut Unmetered)
    }

    fn compare_with_work(
        &self,
        contact: &WallDirection,
        probe: &ExactRational,
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        let from = Scalar::rational(&ExactRational::one().try_subtract(probe)?)?;
        let to = Scalar::rational(probe)?;
        let plane = affine_components(&self.first, &self.last, |first, last| {
            metered_product(first, &from, work)?.add(&metered_product(last, &to, work)?)
        })?;
        contact.plane_side(&plane, angles, work)
    }

    /// Shrink a closed enclosure of the contact without casting its probe to
    /// binary64. Equal roots must be grouped before separating their brackets.
    #[cfg(test)]
    fn refine(
        &self,
        contact: &WallDirection,
        bracket: &mut [ExactRational; 2],
        angles: &SourceAngles,
    ) -> Result<()> {
        let midpoint = bracket[0].try_midpoint(&bracket[1])?;
        match self.compare(contact, &midpoint, angles)? {
            ExactSign::Negative => bracket[1] = midpoint,
            ExactSign::Zero => *bracket = [midpoint.clone(), midpoint],
            ExactSign::Positive => bracket[0] = midpoint,
        }
        Ok(())
    }
}

impl WallDirection {
    /// Represent a linear intersection on the same unit scale used by
    /// latitude contacts: `ray / sqrt(ray · ray)`.
    fn from_nonzero_ray(ray: [Scalar; 3], squared: Scalar) -> Self {
        Self {
            base: [0.0; 3].map(Scalar::constant),
            coefficient: ray,
            discriminant: squared.clone(),
            scale: squared,
            latitude: None,
            longitude: None,
        }
    }
    fn direction_enclosure(&self) -> [Interval; 3] {
        let root = self.discriminant.enclosure().sqrt();
        let [ax, ay, az] = &self.base;
        let [bx, by, bz] = &self.coefficient;
        [(ax, bx), (ay, by), (az, bz)]
            .map(|(base, coefficient)| base.enclosure().add(coefficient.enclosure().mul(root)))
    }

    /// Outward bound on the homogeneous plane evaluation, before any exact
    /// products. The contact's positive scale cannot change its sign.
    fn plane_enclosure(&self, plane: [Interval; 3]) -> Interval {
        dot_filter(plane, self.base.each_ref().map(Scalar::enclosure)).add(
            dot_filter(plane, self.coefficient.each_ref().map(Scalar::enclosure))
                .mul(self.discriminant.enclosure().sqrt()),
        )
    }

    /// Classify one homogeneous plane through the origin against the contact.
    fn plane_side(
        &self,
        plane: &[Scalar; 3],
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        radical_sign_with_work(
            &metered_dot(plane, &self.base, work)?,
            &metered_dot(plane, &self.coefficient, work)?,
            &self.discriminant,
            angles,
            work,
        )
    }

    fn arc_contact(
        &self,
        inward: &[[Scalar; 3]; 2],
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<ArcContact> {
        let first = self.plane_side(&inward[0], angles, work)?;
        let last = self.plane_side(&inward[1], angles, work)?;
        Ok(match (first, last) {
            (ExactSign::Negative, _) | (_, ExactSign::Negative) => ArcContact::Outside,
            (ExactSign::Zero, _) => ArcContact::First,
            (_, ExactSign::Zero) => ArcContact::Last,
            (ExactSign::Positive, ExactSign::Positive) => ArcContact::Interior,
        })
    }

    /// Clip a nonpolar contact to a closed longitude band of width at most
    /// half a turn. Endpoints are equatorial directions, west then east.
    /// At half a turn, both boundary planes vanish at either end: the
    /// forward branch test still assigns the contact to the correct wall.
    fn meridian_sides(
        &self,
        [west, east]: [&OriginalDirection; 2],
        singleton: bool,
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<Option<[bool; 2]>> {
        let [west_bound, east_bound] = [original_components(west)?, original_components(east)?];
        let north = [0.0, 0.0, 1.0].map(Scalar::constant);
        let signs = [
            self.plane_side(&metered_cross(&north, &west_bound, work)?, angles, work)?,
            self.plane_side(&metered_cross(&east_bound, &north, work)?, angles, work)?,
        ];
        if signs.contains(&ExactSign::Negative) {
            return Ok(None);
        }
        let [west_sign, east_sign] = signs;
        let mut forward = |sign, bound: &[Scalar; 3]| -> Result<bool> {
            Ok(sign == ExactSign::Zero
                && self.plane_side(bound, angles, work)? == ExactSign::Positive)
        };
        let west = forward(west_sign, &west_bound)?;
        let east = forward(east_sign, &east_bound)?;
        Ok((!singleton || west && east).then_some([west, east]))
    }

    /// Compare the unit directions along a shared linear functional.
    ///
    /// The functional must be monotone on the relevant carrier or wall
    /// section to establish traversal order. Positive scales cancel.
    fn compare_projection(
        &self,
        other: &Self,
        axis: &[Scalar; 3],
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        // Compare the whole difference before building symbolic products.
        // The positive homogeneous scales need not be divided out.
        let axis_bounds = axis.each_ref().map(Scalar::enclosure);
        if let Some(sign) = filter_sign(
            self.plane_enclosure(axis_bounds)
                .mul(other.scale.enclosure())
                .sub(
                    other
                        .plane_enclosure(axis_bounds)
                        .mul(self.scale.enclosure()),
                ),
        ) {
            return Ok(sign);
        }
        let lhs = metered_product(&metered_dot(axis, &self.base, work)?, &other.scale, work)?;
        let rhs = metered_product(&metered_dot(axis, &other.base, work)?, &self.scale, work)?;
        let base = lhs.subtract(&rhs)?;
        let b = metered_product(
            &metered_dot(axis, &self.coefficient, work)?,
            &other.scale,
            work,
        )?;
        let coefficient = metered_dot(axis, &other.coefficient, work)?;
        let c = metered_product(
            &metered_product(&Scalar::constant(-1.), &coefficient, work)?,
            &self.scale,
            work,
        )?;
        let first_sign = radical_sign_with_work(&base, &b, &self.discriminant, angles, work)?;
        let last_sign = if other.discriminant.sign_with_work(angles, work)? == ExactSign::Zero {
            ExactSign::Zero
        } else {
            c.sign_with_work(angles, work)?
        };
        if first_sign == ExactSign::Zero {
            return Ok(last_sign);
        }
        if last_sign == ExactSign::Zero || first_sign == last_sign {
            return Ok(first_sign);
        }
        // With opposite signs, compare (a+b√d)² against c²e. The square
        // eliminates the second radical without losing the sign condition.
        let lhs = metered_product(&metered_product(&b, &b, work)?, &self.discriminant, work)?;
        let rhs = metered_product(&metered_product(&c, &c, work)?, &other.discriminant, work)?;
        let difference = metered_product(&base, &base, work)?
            .add(&lhs)?
            .subtract(&rhs)?;
        let middle = metered_product(
            &metered_product(&Scalar::constant(2.), &base, work)?,
            &b,
            work,
        )?;
        Ok(
            match radical_sign_with_work(&difference, &middle, &self.discriminant, angles, work)? {
                ExactSign::Positive => first_sign,
                ExactSign::Negative => last_sign,
                ExactSign::Zero => ExactSign::Zero,
            },
        )
    }
}

/// Combine corresponding homogeneous components in X/Y/Z order, stopping
/// at the first failed component. The caller owns its scalar work charges.
fn affine_components(
    [ax, ay, az]: &[Scalar; 3],
    [bx, by, bz]: &[Scalar; 3],
    mut combine: impl FnMut(&Scalar, &Scalar) -> Result<Scalar>,
) -> Result<[Scalar; 3]> {
    Ok([combine(ax, bx)?, combine(ay, by)?, combine(az, bz)?])
}

/// A meridian names a forward half of a plane. Poles lie on both
/// halves; the longitude branch test keeps them for latitude clipping.
fn metered_product(a: &Scalar, b: &Scalar, work: &mut impl Work) -> Result<Scalar> {
    a.charge_product(b, work)?;
    a.product(b)
}

fn metered_dot(a: &[Scalar; 3], b: &[Scalar; 3], work: &mut impl Work) -> Result<Scalar> {
    a.iter()
        .zip(b)
        .try_fold(Scalar::constant(0.), |sum, (a, b)| {
            sum.add(&metered_product(a, b, work)?)
        })
}

fn metered_cross(
    [ax, ay, az]: &[Scalar; 3],
    [bx, by, bz]: &[Scalar; 3],
    work: &mut impl Work,
) -> Result<[Scalar; 3]> {
    let mut component = |[a, b]: [&Scalar; 2], [c, d]: [&Scalar; 2]| -> Result<Scalar> {
        metered_product(a, d, work)?.subtract(&metered_product(b, c, work)?)
    };
    Ok([
        component([ay, az], [by, bz])?,
        component([az, ax], [bz, bx])?,
        component([ax, ay], [bx, by])?,
    ])
}

fn meridian_arc_contact(
    angles: &SourceAngles,
    [first, last]: [Direction<'_>; 2],
    meridian: &OriginalDirection,
    work: &mut impl Work,
) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
    use ExactSign::{Negative, Positive, Zero};

    let first = first.components()?;
    let last = last.components()?;
    let forward = original_components(meridian)?;
    let north = [0.0, 0.0, 1.0].map(Scalar::constant);
    let wall = metered_cross(&north, &forward, work)?;
    let a = metered_dot(&wall, &first, work)?;
    let b = metered_dot(&wall, &last, work)?;
    // Positive homogeneous combinations trace exactly the finite minor arc.
    // Opposite strict signs give its unique plane crossing at |b| A + |a| B;
    // no intersection with the infinite carrier or its antipode is needed.
    let (ray, role) = match (
        a.sign_with_work(angles, work)?,
        b.sign_with_work(angles, work)?,
    ) {
        (Zero, Zero) => return Ok(None),
        (Positive, Positive) | (Negative, Negative) => return Ok(Some(Vec::new())),
        (Zero, _) => (first, ArcContact::First),
        (_, Zero) => (last, ArcContact::Last),
        (side, _) => {
            let [ax, ay, az] = &first;
            let [bx, by, bz] = &last;
            let mut component = |first, last| {
                let x = metered_product(last, &a, work)?;
                let y = metered_product(first, &b, work)?;
                if side == Positive {
                    x.subtract(&y)
                } else {
                    y.subtract(&x)
                }
            };
            (
                [component(ax, bx)?, component(ay, by)?, component(az, bz)?],
                ArcContact::Interior,
            )
        },
    };
    let hemisphere = metered_dot(&ray, &forward, work)?.sign_with_work(angles, work)?;
    if hemisphere == Negative {
        return Ok(Some(Vec::new()));
    }
    let squared = metered_dot(&ray, &ray, work)?;
    let mut contact = WallDirection::from_nonzero_ray(ray, squared);
    if hemisphere == Positive {
        contact.longitude = Some(meridian.site().longitude().clone());
    }
    Ok(Some(vec![(contact, role)]))
}

/// Compare absolute magnitudes only when the terms have opposite signs.
/// The discriminant belongs to an already admitted nonnegative branch.
fn radical_sign(
    base: &Scalar,
    coefficient: &Scalar,
    discriminant: &Scalar,
    angles: &SourceAngles,
) -> Result<ExactSign> {
    radical_sign_with_work(base, coefficient, discriminant, angles, &mut Unmetered)
}

fn radical_sign_with_work(
    base: &Scalar,
    coefficient: &Scalar,
    discriminant: &Scalar,
    angles: &SourceAngles,
    work: &mut impl Work,
) -> Result<ExactSign> {
    // A strict enclosure of the whole expression also settles the result
    // when one addend is near zero but cannot change the other one's sign.
    work.charge_into_error(1)?;
    if let Some(sign) = filter_sign(
        base.enclosure()
            .add(coefficient.enclosure().mul(discriminant.enclosure().sqrt())),
    ) {
        return Ok(sign);
    }
    let fixed = Fixed::new_with_work(96, angles, work)?;
    if let Some(sign) = fixed.radical_sign(
        &base.fixed_bounds_with_work(&fixed, work)?,
        &coefficient.fixed_bounds_with_work(&fixed, work)?,
        &discriminant.fixed_bounds_with_work(&fixed, work)?,
    )? {
        return Ok(sign);
    }
    let base_sign = base.sign_with_work(angles, work)?;
    if discriminant.sign_with_work(angles, work)? == ExactSign::Zero {
        return Ok(base_sign);
    }
    let radical_sign = coefficient.sign_with_work(angles, work)?;
    if base_sign == ExactSign::Zero {
        return Ok(radical_sign);
    }
    if radical_sign == ExactSign::Zero || base_sign == radical_sign {
        return Ok(base_sign);
    }
    base.charge_product(base, work)?;
    coefficient.charge_product(coefficient, work)?;
    let squared_base = base.product(base)?;
    let squared_coefficient = coefficient.product(coefficient)?;
    squared_coefficient.charge_product(discriminant, work)?;
    let squared_radical = squared_coefficient.product(discriminant)?;
    Ok(
        match squared_base
            .subtract(&squared_radical)?
            .sign_with_work(angles, work)?
        {
            ExactSign::Positive => base_sign,
            ExactSign::Negative => radical_sign,
            ExactSign::Zero => ExactSign::Zero,
        },
    )
}

fn parallel_intersections(
    angles: &SourceAngles,
    normal: [Scalar; 3],
    latitude: &OriginalSphericalAngle,
    work: &mut impl Work,
) -> Result<ParallelIntersections> {
    let [nx, ny, nz] = normal;
    let [mut sine, mut cosine] = trigonometric(latitude)?;
    [sine.filter, cosine.filter] = trigonometric_filter_with_work(latitude, angles, work)?;
    let horizontal = metered_product(&nx, &nx, work)?.add(&metered_product(&ny, &ny, work)?)?;
    if horizontal.sign_with_work(angles, work)? == ExactSign::Zero {
        return Ok(if sine.sign_with_work(angles, work)? == ExactSign::Zero {
            ParallelIntersections::Coincident
        } else {
            ParallelIntersections::Disjoint
        });
    }
    // The latitude circle lies in z=sin(latitude) on the unit sphere.
    // Its required horizontal dot product with (nx, ny) is -nz*z.
    let minus = Scalar::constant(-1.0);
    let offset = metered_product(&metered_product(&minus, &nz, work)?, &sine, work)?;
    let discriminant =
        metered_product(&horizontal, &metered_product(&cosine, &cosine, work)?, work)?
            .subtract(&metered_product(&offset, &offset, work)?)?;
    let sign = discriminant.sign_with_work(angles, work)?;
    if sign == ExactSign::Negative {
        return Ok(ParallelIntersections::Disjoint);
    }
    let base = [
        metered_product(&nx, &offset, work)?,
        metered_product(&ny, &offset, work)?,
        metered_product(&horizontal, &sine, work)?,
    ];
    if sign == ExactSign::Zero {
        return Ok(ParallelIntersections::Tangent(WallDirection {
            base,
            coefficient: std::array::from_fn(|_| Scalar::constant(0.0)),
            discriminant,
            scale: horizontal,
            latitude: Some(latitude.clone()),
            longitude: None,
        }));
    }
    Ok(ParallelIntersections::Crossing([
        WallDirection {
            base: base.clone(),
            coefficient: [
                ny.clone(),
                metered_product(&minus, &nx, work)?,
                Scalar::constant(0.0),
            ],
            discriminant: discriminant.clone(),
            scale: horizontal.clone(),
            latitude: Some(latitude.clone()),
            longitude: None,
        },
        WallDirection {
            base,
            coefficient: [
                metered_product(&minus, &ny, work)?,
                nx,
                Scalar::constant(0.0),
            ],
            discriminant,
            scale: horizontal,
            latitude: Some(latitude.clone()),
            longitude: None,
        },
    ]))
}

/// Contacts on the finite directed minor arc, distinct from the wall's
/// intersections with the unbounded great-circle carrier.
fn parallel_arc_contacts(
    angles: &SourceAngles,
    endpoints: [Direction<'_>; 2],
    latitude: &OriginalSphericalAngle,
    work: &mut impl Work,
) -> Result<Option<Vec<(WallDirection, ArcContact)>>> {
    if let [Direction::Original(first), Direction::Original(last)] = endpoints {
        let [a, b] = [first.site(), last.site()];
        let longitude = a.longitude();
        let is_pole = |latitude| {
            exact_quarter(latitude).map(|quarter| {
                quarter.is_some_and(|[sine, _]| sine.abs().to_bits() == 1.0_f64.to_bits())
            })
        };
        if !is_pole(a.latitude())?
            && !is_pole(b.latitude())?
            && let Some(delta) = b
                .longitude()
                .try_subtract(longitude)?
                .minor_lift_with_work(angles, work)?
            && delta.is_zero()
        {
            // Two nonpolar endpoints on the same forward meridian have
            // monotone physical latitude on their complete minor arc.
            let first_side = angles.sign_with_work(&latitude.try_subtract(a.latitude())?, work)?;
            let last_side = angles.sign_with_work(&latitude.try_subtract(b.latitude())?, work)?;
            let role = match (first_side, last_side) {
                (ExactSign::Zero, _) => ArcContact::First,
                (_, ExactSign::Zero) => ArcContact::Last,
                (ExactSign::Negative, ExactSign::Positive)
                | (ExactSign::Positive, ExactSign::Negative) => ArcContact::Interior,
                _ => return Ok(Some(Vec::new())),
            };
            let [mut sin_lon, mut cos_lon] = trigonometric(longitude)?;
            let [mut sin_lat, mut cos_lat] = trigonometric(latitude)?;
            [sin_lon.filter, cos_lon.filter] =
                trigonometric_filter_with_work(longitude, angles, work)?;
            [sin_lat.filter, cos_lat.filter] =
                trigonometric_filter_with_work(latitude, angles, work)?;
            let direction = WallDirection {
                base: [
                    cos_lat.product(&cos_lon)?,
                    cos_lat.product(&sin_lon)?,
                    sin_lat,
                ],
                coefficient: [0.0; 3].map(Scalar::constant),
                discriminant: Scalar::constant(0.0),
                scale: Scalar::constant(1.0),
                latitude: Some(latitude.clone()),
                longitude: Some(longitude.clone()),
            };
            return Ok(Some(vec![(direction, role)]));
        }
    }
    let [first, last] = endpoints;
    let first = first.components()?;
    let last = last.components()?;
    let normal = metered_cross(&first, &last, work)?;
    let roots = parallel_intersections(angles, normal.clone(), latitude, work)?;
    let mut contacts = Vec::new();
    if matches!(roots, ParallelIntersections::Coincident) {
        return Ok(None);
    }
    let inward = [
        metered_cross(&normal, &first, work)?,
        metered_cross(&last, &normal, work)?,
    ];
    let mut visit = |root: WallDirection| -> Result<()> {
        let contact = root.arc_contact(&inward, angles, work)?;
        if contact != ArcContact::Outside {
            contacts.push((root, contact));
        }
        Ok(())
    };
    match roots {
        ParallelIntersections::Coincident => unreachable!("handled before finite contacts"),
        ParallelIntersections::Disjoint => {},
        ParallelIntersections::Tangent(root) => visit(root)?,
        ParallelIntersections::Crossing([first, last]) => {
            visit(first)?;
            visit(last)?;
        },
    }
    // On a minor arc, the projection of a unit contact onto the first
    // endpoint decreases strictly with angular distance from that endpoint.
    // The endpoint's own homogeneous scale is fixed and need not be removed.
    if let [west, east] = contacts.as_slice()
        && west.0.compare_projection(&east.0, &first, angles, work)? == ExactSign::Negative
    {
        contacts.swap(0, 1);
    }
    Ok(Some(contacts))
}

impl crate::HeapSize for WallDirection {
    fn heap_bytes(&self) -> usize {
        self.base
            .heap_bytes()
            .saturating_add(self.coefficient.heap_bytes())
            .saturating_add(self.discriminant.heap_bytes())
            .saturating_add(self.scale.heap_bytes())
            .saturating_add(self.latitude.heap_bytes())
            .saturating_add(self.longitude.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::Point;

    #[test]
    fn parallel_arc_distinguishes_authored_endpoint_and_adjacent_latitudes() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let first = point(0.0, 30.0);
        let last = point(0.0, 70.0);
        let arc = [Direction::Original(&first), Direction::Original(&last)];
        for (latitude, expected) in [
            (30.0_f64.next_down(), None),
            (30.0, Some(ArcContact::First)),
            (30.0_f64.next_up(), Some(ArcContact::Interior)),
        ] {
            let wall = point(0.0, latitude);
            let roots = parallel_arc_contacts(
                &predicates.angles,
                arc,
                wall.site().latitude(),
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert_eq!(roots.len(), usize::from(expected.is_some()));
            assert_eq!(
                roots.into_iter().next().map(|(_, contact)| contact),
                expected
            );
        }
    }

    #[test]
    fn parallel_wall_compares_contacts_from_independent_carriers() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let wall = point(0.0, 45.0);
        let root = |lon, start, end| {
            let first = point(lon, start);
            let last = point(lon, end);
            let arc = [Direction::Original(&first), Direction::Original(&last)];
            let mut roots = parallel_arc_contacts(
                &predicates.angles,
                arc,
                wall.site().latitude(),
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert_eq!(roots.len(), 1);
            roots.pop().unwrap().0
        };
        let west = root(30.0, 20.0, 60.0);
        let east = root(31.0, 20.0, 60.0);
        let same = root(30.0, 75.0, 10.0);
        let y = [0.0, 1.0, 0.0].map(Scalar::constant);
        assert_eq!(
            west.compare_projection(&east, &y, &predicates.angles, &mut Unmetered)
                .unwrap(),
            ExactSign::Negative
        );
        assert_eq!(
            west.compare_projection(&same, &y, &predicates.angles, &mut Unmetered)
                .unwrap(),
            ExactSign::Zero
        );
    }

    #[test]
    fn cube_wall_parallel_contacts_distinguish_extremum_from_adjacent_latitudes() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let west = point(-90.0, 0.0);
        let east = point(90.0, 0.0);
        for (extremum, inside, outside) in [
            (45.0, 45.0_f64.next_down(), 45.0_f64.next_up()),
            (-45.0, (-45.0_f64).next_up(), (-45.0_f64).next_down()),
        ] {
            // These halves lie on z = ±x. Their common meridian has the
            // exact latitude extremum, strictly between the arc endpoints.
            let middle = point(0.0, extremum);
            let ends = [
                Direction::Half([&west, &middle]),
                Direction::Half([&middle, &east]),
            ];
            for arc in [ends, [ends[1], ends[0]]] {
                for (latitude, count) in [(inside, 2), (extremum, 1), (outside, 0)] {
                    let wall = point(0.0, latitude);
                    let roots = parallel_arc_contacts(
                        &predicates.angles,
                        arc,
                        wall.site().latitude(),
                        &mut Unmetered,
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(roots.len(), count, "latitude {latitude:?}");
                    assert!(roots.iter().all(|(_, role)| *role == ArcContact::Interior));
                }
            }
        }
    }

    #[test]
    fn parallel_crossings_follow_directed_arc_order() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let west = point(-60.0, 30.0);
        let east = point(60.0, 30.0);
        let wall = point(0.0, 40.0);
        let meridian = [0.0, 1.0, 0.0].map(Scalar::constant);
        for (ends, signs) in [
            ([&west, &east], [ExactSign::Negative, ExactSign::Positive]),
            ([&east, &west], [ExactSign::Positive, ExactSign::Negative]),
        ] {
            let directions = ends.map(Direction::Original);
            let roots = parallel_arc_contacts(
                &predicates.angles,
                directions,
                wall.site().latitude(),
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            let [(first, _), (last, _)] = roots.as_slice() else {
                panic!("the parallel crosses both halves of the arc");
            };
            let clock = CarrierClock::new(directions).unwrap();
            let mut lower = [ExactRational::zero(), ExactRational::one()];
            let mut upper = lower.clone();
            for _ in 0..2 {
                clock.refine(first, &mut lower, &predicates.angles).unwrap();
                clock.refine(last, &mut upper, &predicates.angles).unwrap();
            }
            assert!(lower[1].try_cmp(&upper[0]).unwrap().is_lt());
            for ((root, contact), expected) in roots.iter().zip(signs) {
                assert_eq!(*contact, ArcContact::Interior);
                let PreparedWallProbes {
                    bracket,
                    compare: prepared,
                } = predicates.prepare_wall_probes(directions, root).unwrap();
                assert_eq!(
                    prepared(&ExactRational::zero()).unwrap(),
                    ExactSign::Positive
                );
                assert_eq!(
                    prepared(&ExactRational::one()).unwrap(),
                    ExactSign::Negative
                );
                if let Some([low, high]) = bracket {
                    assert_ne!(
                        clock.compare(root, &low, &predicates.angles).unwrap(),
                        ExactSign::Negative
                    );
                    assert_ne!(
                        clock.compare(root, &high, &predicates.angles).unwrap(),
                        ExactSign::Positive
                    );
                }
                assert_eq!(
                    root.plane_side(&meridian, &predicates.angles, &mut Unmetered)
                        .unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn meridian_contact_collapses_bracket_at_exact_projective_midpoint() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let north = |lat| {
            predicates
                .original(frame, Point::new_raw_xy(0.0, lat))
                .unwrap()
        };
        let first = north(0.0);
        let last = north(60.0);
        let wall = north(30.0);
        let directions = [&first, &last].map(Direction::Original);
        let roots = parallel_arc_contacts(
            &predicates.angles,
            directions,
            wall.site().latitude(),
            &mut Unmetered,
        )
        .unwrap()
        .unwrap();
        let [(contact, ArcContact::Interior)] = roots.as_slice() else {
            panic!("the 30° parallel crosses the open meridian");
        };
        // A homogeneous midpoint is exact here, in either traversal. A probe
        // one binary64 step away is not a tie, even when the filter overlaps.
        for directions in [directions, [directions[1], directions[0]]] {
            for (probe, expected, strict) in [
                (0.25, ExactSign::Positive, true),
                (0.5_f64.next_down(), ExactSign::Positive, false),
                (0.5, ExactSign::Zero, false),
                (0.5_f64.next_up(), ExactSign::Negative, false),
                (0.75, ExactSign::Negative, true),
            ] {
                let probe = ExactRational::from_f64(probe);
                let filtered = CarrierClock::filter(directions, contact, &probe).unwrap();
                assert_eq!(filtered, strict.then_some(expected));
                assert_eq!(
                    predicates
                        .compare_wall_probe(directions, contact, &probe)
                        .unwrap(),
                    expected
                );
                assert_eq!(
                    CarrierClock::new(directions)
                        .unwrap()
                        .compare(contact, &probe, &predicates.angles)
                        .unwrap(),
                    expected
                );
            }
        }
        let prepared = predicates
            .prepare_wall_probes(directions, contact)
            .unwrap()
            .compare;
        assert_eq!(
            prepared(&ExactRational::from_f64(0.5)).unwrap(),
            ExactSign::Zero
        );
        let mut bracket = [ExactRational::zero(), ExactRational::one()];
        CarrierClock::new(directions)
            .unwrap()
            .refine(contact, &mut bracket, &predicates.angles)
            .unwrap();
        assert_eq!(bracket, [
            ExactRational::from_f64(0.5),
            ExactRational::from_f64(0.5)
        ]);
    }

    #[test]
    fn parallel_contacts_assign_only_the_forward_meridian_wall() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let wall = point(0.0, 20.0);
        let [west, east] = [point(0.0, 0.0), point(180.0, 0.0)];
        for (longitude, on_half, on_singleton) in [
            (0.0, Some([true, false]), Some([true, true])),
            (180.0, Some([false, true]), None),
            (90.0, Some([false, false]), None),
            (-90.0, None, None),
        ] {
            let [first, last] = [point(longitude, 10.0), point(longitude, 30.0)];
            let mut roots = parallel_arc_contacts(
                &predicates.angles,
                [&first, &last].map(Direction::Original),
                wall.site().latitude(),
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            let (contact, incidence) = roots.pop().unwrap();
            assert_eq!(incidence, ArcContact::Interior);
            assert!(roots.is_empty());
            assert_eq!(
                contact
                    .meridian_sides([&west, &east], false, &predicates.angles, &mut Unmetered)
                    .unwrap(),
                on_half
            );
            assert_eq!(
                contact
                    .meridian_sides([&west; 2], true, &predicates.angles, &mut Unmetered)
                    .unwrap(),
                on_singleton
            );
        }
    }

    #[test]
    fn meridian_and_parallel_identify_the_same_original_corner() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let point = |lon, lat| {
            predicates
                .original(frame, Point::new_raw_xy(lon, lat))
                .unwrap()
        };
        let [first, last] = [point(30.0, 40.0), point(60.0, 30.0)];
        let meridian = point(30.0, 0.0);
        let arc = [&first, &last].map(Direction::Original);
        let mut linear = meridian_arc_contact(&predicates.angles, arc, &meridian, &mut Unmetered)
            .unwrap()
            .unwrap();
        let (corner, incidence) = linear.pop().unwrap();
        assert!(linear.is_empty());
        assert_eq!(incidence, ArcContact::First);
        let parallel = parallel_arc_contacts(
            &predicates.angles,
            arc,
            first.site().latitude(),
            &mut Unmetered,
        )
        .unwrap()
        .unwrap();
        let (lat_corner, _) = parallel
            .iter()
            .find(|(_, incidence)| *incidence == ArcContact::First)
            .unwrap();
        let axis = original_components(&first).unwrap();
        assert_eq!(
            corner
                .compare_projection(lat_corner, &axis, &predicates.angles, &mut Unmetered)
                .unwrap(),
            ExactSign::Zero
        );
    }

    #[test]
    fn carrier_execution_retains_unequal_homogeneous_endpoint_scales() {
        let predicates = Predicates::new().unwrap();
        let fixed = Fixed::new(80, &predicates.angles).unwrap();
        let [x, y, z] = fixed
            .carrier_nomination(
                [
                    Direction::Native([2.0, 0.0, 0.0]),
                    Direction::Native([0.0, 0.0, 4.0]),
                ],
                &ExactRational::from_f64(0.5),
                [false; 3],
            )
            .unwrap()
            .unwrap();
        assert!(y.is_zero());
        assert_eq!(
            ExactRational::new(z, x).unwrap(),
            ExactRational::from_f64(2.0)
        );
    }
}
