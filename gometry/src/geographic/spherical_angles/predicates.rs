//! Original and actual-native spherical directional predicates.
//!
//! Prepared original sites retain their source angles and outward first filters.
//! Uncertain predicates expand only their finite angular expression, recognize
//! exact cancellation, and refine strict bounds. Native rays, unnormalized
//! original halves and signed carrier intersections use the same predicates
//! without coordinate decoding.

/// Evaluate the signed Laplace terms along the first two rows of
/// [uw, vw, u²+v², w²]. Expand the fixed column pairs at each call site so
/// the interval, fixed-point and exact evaluators share one formula without
/// runtime row/column decoding. Pass `?` to stop at the first term error.
macro_rules! circle_terms {
    ($rows:expr, $term:expr $(, $fallible:tt)?) => {{
        let [a, b, c, d] = $rows;
        let mut term = $term;
        term([&a[0], &a[1], &b[0], &b[1]], [&c[2], &c[3], &d[2], &d[3]], true)$($fallible)?;
        term([&a[0], &a[2], &b[0], &b[2]], [&c[1], &c[3], &d[1], &d[3]], false)$($fallible)?;
        term([&a[0], &a[3], &b[0], &b[3]], [&c[1], &c[2], &d[1], &d[2]], true)$($fallible)?;
        term([&a[1], &a[2], &b[1], &b[2]], [&c[0], &c[3], &d[0], &d[3]], true)$($fallible)?;
        term([&a[1], &a[3], &b[1], &b[3]], [&c[0], &c[2], &d[0], &d[2]], false)$($fallible)?;
        term([&a[2], &a[3], &b[2], &b[3]], [&c[0], &c[1], &d[0], &d[1]], true)$($fallible)?;
    }};
}

mod bounds;
mod scalar;
mod wall;
use bounds::Fixed;
use scalar::{Scalar, filter_sign};
pub(crate) use wall::{ArcContact, ShortBandMembership, WallDirection};

use super::{OriginalSphericalAngle, OriginalSphericalSite, SourceAngles};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::cube_basis::{CubeBasis, SignedAxis};
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExactRational, Point};
use crate::work::{Unmetered, Work};

/// Operation-local original angles and their first directional enclosure.
pub(crate) struct OriginalDirection {
    site: OriginalSphericalSite,
    filter: [Interval; 3],
}

impl OriginalDirection {
    /// Outward bounds on the original unit direction, not a rounded ray.
    pub(crate) const fn enclosure(&self) -> [Interval; 3] {
        self.filter
    }

    /// Original physical angles, before native trigonometry or publication.
    pub(crate) const fn site(&self) -> &OriginalSphericalSite {
        &self.site
    }
}

/// Finite directional recipes used by original settlement and ring transport.
#[derive(Clone, Copy)]
pub(crate) enum Direction<'original> {
    Original(&'original OriginalDirection),
    /// Actual binary64 components consumed by native predicates.
    Native([f64; 3]),
    /// Homogeneous direction A+B of one admitted original angular half.
    /// Its endpoints must be non-antipodal original unit directions.
    Half([&'original OriginalDirection; 2]),
    /// One signed intersection of two original carrier planes. The producer
    /// certifies the minor-arc branch before retaining this recipe.
    Crossing {
        supports: [[&'original OriginalDirection; 2]; 2],
        negative: bool,
    },
    /// Intersection of one original carrier plane with a fixed finite plane.
    /// Cube subdivision certifies branch and finite-wall membership separately.
    FixedPlaneCut {
        support: [&'original OriginalDirection; 2],
        plane: [f64; 3],
        negative: bool,
    },
}

/// A strict-order certificate for sorting and looking up projective directions.
/// Overlap is inconclusive, including when both intervals are singletons.
pub(crate) struct ProjectiveOrder {
    pivot: (usize, bool),
    next: Interval,
}

impl ProjectiveOrder {
    fn from_bounds(components: [Interval; 3]) -> Option<Self> {
        for (axis, &component) in components.iter().enumerate() {
            if component == Interval::exact(0.0) {
                continue;
            }
            let negative = filter_sign(component)? == ExactSign::Negative;
            let divisor = if negative { component.neg() } else { component };
            let next = components
                .get(axis.wrapping_add(1))
                .map_or(Interval::exact(0.0), |&numerator| numerator.div(divisor));
            return Some(Self {
                pivot: (axis, negative),
                next,
            });
        }
        None
    }

    fn separated_order(&self, other: &Self) -> Option<std::cmp::Ordering> {
        use std::cmp::Ordering;
        let order = self.pivot.cmp(&other.pivot);
        if order != Ordering::Equal {
            return Some(order);
        }
        if self.pivot.0 == 2 {
            return None;
        }
        if self.next.upper() < other.next.lower() {
            Some(Ordering::Less)
        } else if other.next.upper() < self.next.lower() {
            Some(Ordering::Greater)
        } else {
            None
        }
    }
}

impl<'original> Direction<'original> {
    /// Longitude of a source meridian plane containing this ray by construction.
    /// The ray need not be an endpoint or even on the same half-meridian.
    fn meridian_plane(self) -> Option<&'original OriginalSphericalAngle> {
        let shared = |[a, b]: [&'original OriginalDirection; 2]| {
            let longitude = a.site.longitude();
            (longitude.components() == b.site.longitude().components()).then_some(longitude)
        };
        match self {
            Self::Original(a) => Some(a.site.longitude()),
            Self::Half(pair) | Self::FixedPlaneCut { support: pair, .. } => shared(pair),
            Self::Crossing { supports, .. } => supports.into_iter().find_map(shared),
            Self::Native(_) => None,
        }
    }

    /// Prepare enclosures only after certifying the exact comparator's pivot.
    pub(crate) fn projective_order(self) -> Option<ProjectiveOrder> {
        ProjectiveOrder::from_bounds(self.filter())
    }

    /// Enclose a direction already admitted to a closed cube chart.
    /// Its positive projective denominator bounds both projected axes by one.
    pub(crate) fn cube_bounds(self, axes: CubeBasis) -> [[f64; 2]; 2] {
        let filter = self.filter();
        let [u, v, w] = axes.axes().map(|axis| {
            let value = *axis.select(&filter);
            if axis.is_negative() {
                value.neg()
            } else {
                value
            }
        });
        let bounds = [u, v].map(|axis| axis.div(w));
        [
            bounds.map(|axis| axis.lower().max(-1.0)),
            bounds.map(|axis| axis.upper().min(1.0)),
        ]
    }

    /// Bounds the actual recipe, not the inverse of a rounded native record.
    pub(crate) fn enclosure(self) -> [Interval; 3] {
        self.filter()
    }

    fn filter(self) -> [Interval; 3] {
        match self {
            Self::Original(original) => original.filter,
            Self::Native(ray) => ray.map(Interval::exact),
            Self::Half([first, last]) => {
                let [ax, ay, az] = first.filter;
                let [bx, by, bz] = last.filter;
                [ax.add(bx), ay.add(by), az.add(bz)]
            },
            Self::Crossing { supports, negative } => {
                let normals = supports.map(|[a, b]| cross_filter(a.filter, b.filter));
                let ray = cross_filter(normals[0], normals[1]);
                ray.map(|component| {
                    if negative {
                        Interval::exact(0.0).sub(component)
                    } else {
                        component
                    }
                })
            },
            Self::FixedPlaneCut {
                support: [a, b],
                plane,
                negative,
            } => {
                let ray =
                    cross_filter(cross_filter(a.filter, b.filter), plane.map(Interval::exact));
                ray.map(|component| {
                    if negative {
                        Interval::exact(0.0).sub(component)
                    } else {
                        component
                    }
                })
            },
        }
    }

    fn components(self) -> Result<[Scalar; 3]> {
        match self {
            Self::Original(original) => original_components(original),
            Self::Native(ray) => Ok(ray.map(Scalar::constant)),
            Self::Half([first, last]) => {
                let first = original_components(first)?;
                let last = original_components(last)?;
                Ok([
                    first[0].add(&last[0])?,
                    first[1].add(&last[1])?,
                    first[2].add(&last[2])?,
                ])
            },
            Self::Crossing { supports, negative } => {
                let normal = |[a, b]: [&OriginalDirection; 2]| {
                    cross(&original_components(a)?, &original_components(b)?)
                };
                let ray = cross(&normal(supports[0])?, &normal(supports[1])?)?;
                if negative {
                    let [x, y, z] = ray;
                    let minus = Scalar::constant(-1.0);
                    Ok([x.product(&minus)?, y.product(&minus)?, z.product(&minus)?])
                } else {
                    Ok(ray)
                }
            },
            Self::FixedPlaneCut {
                support: [a, b],
                plane,
                negative,
            } => {
                let normal = cross(&original_components(a)?, &original_components(b)?)?;
                let ray = cross(&normal, &plane.map(Scalar::constant))?;
                if negative {
                    let [x, y, z] = ray;
                    let minus = Scalar::constant(-1.0);
                    Ok([x.product(&minus)?, y.product(&minus)?, z.product(&minus)?])
                } else {
                    Ok(ray)
                }
            },
        }
    }
}

/// Shared angular preparation for one original construction or validity query.
///
/// This owner contains no source records, native executor, retained geometry,
/// graph identity or mutable policy. Its results are geometric predicates only.
pub(crate) struct Predicates {
    angles: SourceAngles,
}

// Even two ordinary crossings on almost coincident carriers can produce a
// determinant below 2^-264: each ray contributes its tiny homogeneous scale,
// then the three directions can be nearly collinear. Keep another limb for
// cancellation. This trial precision never determines equality.
const CROSSING_ORIENTATION_BITS: i64 = 320;

impl Predicates {
    /// Common-scale outward endpoint bounds for an original carrier.
    pub(crate) fn carrier_component_bounds(
        &self,
        endpoints: [Direction<'_>; 2],
    ) -> Result<Option<[[Interval; 3]; 2]>> {
        Fixed::new(80, &self.angles)?.carrier_component_bounds(endpoints, &mut Unmetered)
    }

    /// Near-parallel carriers can lose even the pivot sign in a binary64
    /// cross product. Allow a limb for cancellation and another to resolve
    /// binary64 bounds before expanding symbolic products. Common positive
    /// scaling preserves dot signs, chart coordinates and projective order.
    fn crossing_pair_bounds(
        &self,
        pair: [Direction<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Option<[[Interval; 3]; 2]>> {
        if pair.iter().any(|d| matches!(d, Direction::Crossing { .. })) {
            Fixed::new_with_work(128, &self.angles, work)?.carrier_component_bounds(pair, work)
        } else {
            Ok(None)
        }
    }

    /// Prepare metric endpoints of an already settled nonconstant minor span.
    /// Resolve its cross direction before rounding either endpoint.
    pub(crate) fn minor_span_nomination(
        &self,
        endpoints: [Direction<'_>; 2],
    ) -> Result<[[crate::geometry::ExactDyadic; 3]; 2]> {
        let mut bits = 80_i64;
        loop {
            if let Some(rays) = Fixed::new(bits, &self.angles)?.span_nomination(endpoints)? {
                return Ok(rays);
            }
            bits = bits
                .checked_mul(2)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
        }
    }

    /// Working Cartesian nomination for an admitted nonzero direction.
    /// Use the recipe before angular publication; this value cannot identify a
    /// source event, establish incidence, or define its exact carrier station.
    pub(crate) fn approximate_direction(&self, direction: Direction<'_>) -> Result<[f64; 3]> {
        if let Direction::Native(ray) = direction {
            return Ok(ray);
        }
        let middle = self.direction_nomination(direction)?;
        let largest = middle
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three components");
        let scale = if largest.sign() == ExactSign::Negative {
            largest.clone().neg()
        } else {
            largest.clone()
        };
        let [x, y, z] = middle;
        let round = |axis| crate::geometry::ExactRational::new(axis, scale.clone())?.round();
        Ok([round(x)?, round(y)?, round(z)?])
    }

    /// Homogeneous working direction for numerical source inverses.
    /// The common scale is arbitrary; no component is narrowed to binary64.
    pub(crate) fn direction_nomination(
        &self,
        direction: Direction<'_>,
    ) -> Result<[crate::geometry::ExactDyadic; 3]> {
        if let Direction::Native(ray) = direction {
            return Ok(ray.map(crate::geometry::ExactDyadic::from_f64));
        }
        let mut bits = 80_i64;
        loop {
            if let Some(ray) = Fixed::new(bits, &self.angles)?.direction_nomination(direction)? {
                return Ok(ray);
            }
            bits = bits
                .checked_mul(2)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
        }
    }

    /// Execute a projective station with one shared fixed grid for both
    /// endpoint recipes. The nominated direction carries no incidence proof.
    pub(crate) fn carrier_nomination(
        &self,
        endpoints: [Direction<'_>; 2],
        parameter: &crate::geometry::ExactRational,
    ) -> Result<[crate::geometry::ExactDyadic; 3]> {
        let mut bits = 80_i64;
        let mut zero = [false; 3];
        loop {
            if let Some(direction) =
                Fixed::new(bits, &self.angles)?.carrier_nomination(endpoints, parameter, zero)?
            {
                return Ok(direction);
            }
            if bits == 80 {
                // Exact cancellation of equal angular phases can otherwise
                // force repeated fixed-grid refinement of a zero component.
                let [a, b] = endpoints.map(Direction::components);
                let [a, b] = [a?, b?];
                let first = Scalar::rational(
                    &crate::geometry::ExactRational::one().try_subtract(parameter)?,
                )?;
                let last = Scalar::rational(parameter)?;
                for ((zero, a), b) in zero.iter_mut().zip(a).zip(b) {
                    *zero = a.product(&first)?.add(&b.product(&last)?)?.has_no_terms();
                }
            }
            bits = bits
                .checked_mul(2)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
        }
    }

    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            angles: SourceAngles::new()?,
        })
    }

    /// One bounded-precision attempt to separate an original direction from
    /// a meridian wall. Containing zero, including exact equality, is undecided.
    pub(crate) fn strict_meridian_side(
        &self,
        wall: &OriginalDirection,
        ray: Direction<'_>,
        work: &mut impl crate::work::Work,
    ) -> Result<Option<ExactSign>> {
        // One fixed precision block, not the adaptive sign/equality resolver.
        work.charge_into_error(1)?;
        Fixed::new_with_work(128, &self.angles, work)?.orientation_with_work(
            Direction::Native([0.0, 0.0, 1.0]),
            Direction::Original(wall),
            ray,
            work,
        )
    }

    /// Nominate a field direction at one fixed precision, without a search loop.
    pub(crate) fn fixed_event_nomination(
        &self,
        ray: Direction<'_>,
        work: &mut impl crate::work::Work,
    ) -> Result<Option<[crate::geometry::ExactDyadic; 3]>> {
        work.charge_into_error(1)?;
        Fixed::new_with_work(128, &self.angles, work)?.direction_nomination_with_work(ray, work)
    }

    /// Compare correlated angles before enclosing their remaining pi term.
    pub(crate) fn compare_angles(
        &self,
        first: &OriginalSphericalAngle,
        last: &OriginalSphericalAngle,
    ) -> Result<std::cmp::Ordering> {
        self.compare_angles_with_work(first, last, &mut Unmetered)
    }

    /// Debit the correlated subtraction and every exact sign refinement.
    pub(crate) fn compare_angles_with_work(
        &self,
        first: &OriginalSphericalAngle,
        last: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        let difference = first.try_subtract_with_work(last, work)?;
        Ok(match self.angles.sign_with_work(&difference, work)? {
            ExactSign::Negative => std::cmp::Ordering::Less,
            ExactSign::Zero => std::cmp::Ordering::Equal,
            ExactSign::Positive => std::cmp::Ordering::Greater,
        })
    }

    /// Select a minor longitude lift while retaining both correlated source terms.
    pub(crate) fn minor_angle_with_work(
        &self,
        angle: &OriginalSphericalAngle,
        work: &mut impl Work,
    ) -> Result<Option<OriginalSphericalAngle>> {
        angle.minor_lift_with_work(&self.angles, work)
    }

    /// Prepare a finite point whose latitude has passed this frame's admission.
    ///
    /// The frame must be the one that admitted the source records. This operation
    /// preserves their physical angular meaning; it does not admit raw records.
    pub(crate) fn original(
        &self,
        frame: GeographicFrame,
        point: Point,
    ) -> Result<OriginalDirection> {
        self.original_with_work(frame, point, &mut Unmetered)
    }

    /// Prepare the original source expression and certify its first filter on the caller's account.
    pub(crate) fn original_with_work(
        &self,
        frame: GeographicFrame,
        point: Point,
        work: &mut impl Work,
    ) -> Result<OriginalDirection> {
        let site = OriginalSphericalSite::from_admitted_with_work(frame, point, work)?;
        if frame == GeographicFrame::crs84() && point.x.abs() <= 180.0 && point.y.abs() <= 90.0 {
            return Ok(OriginalDirection {
                site,
                filter: crs84_direction_enclosure(point, work)?,
            });
        }
        self.enclose_original_site(site, work)
    }

    /// Prepare an exact affine wall direction in its supported frame.
    pub(crate) fn native_wall_direction_with_work(
        &self,
        frame: GeographicFrame,
        point: [&ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<OriginalDirection> {
        let site = OriginalSphericalSite::from_native_rational_with_work(frame, point, work)?;
        self.enclose_original_site(site, work)
    }

    fn enclose_original_site(
        &self,
        site: OriginalSphericalSite,
        work: &mut impl Work,
    ) -> Result<OriginalDirection> {
        let [sine_longitude, cosine_longitude] =
            trigonometric_filter_with_work(site.longitude(), &self.angles, work)?;
        let [sine_latitude, cosine_latitude] =
            trigonometric_filter_with_work(site.latitude(), &self.angles, work)?;
        Ok(OriginalDirection {
            site,
            filter: [
                cosine_latitude.mul(cosine_longitude),
                cosine_latitude.mul(sine_longitude),
                sine_latitude,
            ],
        })
    }

    /// Sign of the homogeneous scalar triple product of the actual directions.
    pub(crate) fn orientation(
        &self,
        first: Direction<'_>,
        middle: Direction<'_>,
        last: Direction<'_>,
    ) -> Result<ExactSign> {
        self.orientation_with_work(first, middle, last, &mut Unmetered)
    }

    pub(crate) fn orientation_with_work(
        &self,
        first: Direction<'_>,
        middle: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        if let Some(sign) = filter_sign(dot_filter(
            first.filter(),
            cross_filter(middle.filter(), last.filter()),
        )) {
            return Ok(sign);
        }
        if original_circle([first, middle, last]).is_some() {
            return Ok(ExactSign::Zero);
        }
        // Nearly parallel carriers produce tiny homogeneous crossing rays.
        // Evaluate their factored determinant directly before expanding the
        // Fourier products. Inconclusive bounds still need the exact resolver.
        let directions = [first, middle, last];
        let bits = if directions
            .iter()
            .any(|d| matches!(d, Direction::Crossing { .. }))
        {
            Some(CROSSING_ORIENTATION_BITS)
        } else {
            let native = directions.map(|d| matches!(d, Direction::Native(_)));
            (native.contains(&true) && native.contains(&false)).then_some(128)
        };
        if let Some(bits) = bits
            && let Some(sign) = Fixed::new_with_work(bits, &self.angles, work)?
                .orientation_with_work(first, middle, last, work)?
        {
            return Ok(sign);
        }
        work.charge_into_error(1)?;
        let first = first.components()?;
        let middle = middle.components()?;
        let last = last.components()?;
        dot(&first, &cross(&middle, &last)?)?.sign_with_work(&self.angles, work)
    }

    pub(crate) fn dot(&self, first: Direction<'_>, last: Direction<'_>) -> Result<ExactSign> {
        self.dot_with_work(first, last, &mut Unmetered)
    }

    pub(crate) fn dot_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        if let Some(sign) = filter_sign(dot_filter(first.filter(), last.filter())) {
            return Ok(sign);
        }
        if let Some([a, b]) = self.crossing_pair_bounds([first, last], work)?
            && let Some(sign) = filter_sign(dot_filter(a, b))
        {
            return Ok(sign);
        }
        work.charge_into_error(1)?;
        dot(&first.components()?, &last.components()?)?.sign_with_work(&self.angles, work)
    }

    /// Compare central angles from `site` to two nonzero physical directions.
    /// Positive homogeneous scaling does not change the result. Exact ties
    /// compare equal; callers may order tied directions independently.
    pub(crate) fn compare_central_angles_with_work(
        &self,
        site: Direction<'_>,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        work.charge_into_error(1)?;
        let [s, a, b] = [site, first, last].map(Direction::filter);
        // The signed projection is |s| cos(angle), even for an unnormalized
        // crossing. Only strict separation can choose the nearer direction;
        // overlapping enclosures (including an unresolved norm) fall through.
        let projection = |ray| dot_filter(s, ray).div(dot_filter(ray, ray).sqrt());
        if let Some(sign) = filter_sign(projection(b).sub(projection(a))) {
            return Ok(sign_order(sign));
        }
        let [s, a, b] = [site.components()?, first.components()?, last.components()?];
        let da = dot(&s, &a)?;
        let db = dot(&s, &b)?;
        let sa = da.sign_with_work(&self.angles, work)?;
        let sb = db.sign_with_work(&self.angles, work)?;
        let rank = |sign| match sign {
            ExactSign::Negative => 0,
            ExactSign::Zero => 1,
            ExactSign::Positive => 2,
        };
        match rank(sa).cmp(&rank(sb)) {
            Ordering::Less => return Ok(Ordering::Greater),
            Ordering::Greater => return Ok(Ordering::Less),
            Ordering::Equal => {},
        }
        if sa == ExactSign::Zero {
            return Ok(Ordering::Equal);
        }
        // Compare squared cosines after clearing the positive direction norms.
        // For negative cosines the squared ordering is reversed again.
        let sign = da
            .product(&da)?
            .product(&dot(&b, &b)?)?
            .subtract(&db.product(&db)?.product(&dot(&a, &a)?)?)?
            .sign_with_work(&self.angles, work)?;
        let order = sign_order(sign);
        Ok(if sa == ExactSign::Positive {
            order.reverse()
        } else {
            order
        })
    }

    /// Whether the two directions have no nonzero containing-plane normal.
    /// Antipodal and coincident pairs both have zero cross product.
    pub(crate) fn plane_is_zero(&self, first: Direction<'_>, last: Direction<'_>) -> Result<bool> {
        self.plane_is_zero_with_work(first, last, &mut Unmetered)
    }

    pub(crate) fn plane_is_zero_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<bool> {
        if cross_filter(first.filter(), last.filter())
            .into_iter()
            .any(|component| filter_sign(component).is_some())
        {
            return Ok(false);
        }
        work.charge_into_error(1)?;
        for component in cross(&first.components()?, &last.components()?)? {
            if !component.is_zero_with_work(work)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn same_direction(&self, first: Direction<'_>, last: Direction<'_>) -> Result<bool> {
        self.same_direction_with_work(first, last, &mut Unmetered)
    }

    pub(crate) fn same_direction_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<bool> {
        let first_filter = first.filter();
        let last_filter = last.filter();
        if cross_filter(first_filter, last_filter)
            .into_iter()
            .any(|component| filter_sign(component).is_some())
        {
            return Ok(false);
        }
        work.charge_into_error(1)?;
        let first_terms = first.components()?;
        let last_terms = last.components()?;
        // Identical exact components with a certified nonzero coordinate
        // give the same positive ray without expanding their cross product.
        if first_filter
            .into_iter()
            .any(|part| filter_sign(part).is_some())
        {
            let [a, b, c] = &first_terms;
            let [x, y, z] = &last_terms;
            if a.same_expression(x, work)?
                && b.same_expression(y, work)?
                && c.same_expression(z, work)?
            {
                return Ok(true);
            }
        }
        for component in cross(&first_terms, &last_terms)? {
            if !component.is_zero_with_work(work)? {
                return Ok(false);
            }
        }
        self.dot_with_work(first, last, work)
            .map(|sign| sign == ExactSign::Positive)
    }

    /// Construct a fixed-plane intersection from the original nonconstant
    /// support, never from generated endpoint images. A coincident plane has no
    /// unique cut and returns `None`. The caller selects the minor-arc branch.
    pub(crate) fn fixed_plane_cut<'a>(
        &self,
        support: [&'a OriginalDirection; 2],
        plane: [f64; 3],
        negative: bool,
    ) -> Result<Option<Direction<'a>>> {
        self.fixed_plane_cut_with_work(support, plane, negative, &mut Unmetered)
    }

    pub(crate) fn fixed_plane_cut_with_work<'a>(
        &self,
        support: [&'a OriginalDirection; 2],
        plane: [f64; 3],
        negative: bool,
        work: &mut impl Work,
    ) -> Result<Option<Direction<'a>>> {
        let direction = Direction::FixedPlaneCut {
            support,
            plane,
            negative,
        };
        if direction
            .filter()
            .into_iter()
            .any(|component| filter_sign(component).is_some())
        {
            return Ok(Some(direction));
        }
        work.charge_into_error(1)?;
        for component in direction.components()? {
            if !component.is_zero_with_work(work)? {
                return Ok(Some(direction));
            }
        }
        Ok(None)
    }

    /// Compare one chart numerator/positive-denominator coordinate. Signed axes
    /// are the cube basis; both points have already passed that chart's cone
    /// admission. Positive rescaling of either direction preserves the answer.
    pub(crate) fn compare_projected_axis(
        &self,
        axes: CubeBasis,
        axis: usize,
        first: Direction<'_>,
        last: Direction<'_>,
    ) -> Result<std::cmp::Ordering> {
        self.compare_projected_axis_with_work(axes, axis, first, last, &mut Unmetered)
    }

    pub(crate) fn compare_projected_axis_with_work(
        &self,
        axes: CubeBasis,
        axis: usize,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        work.charge_into_error(1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "chart clients supply an admitted chart axis ordinal"
        )]
        let numerator = axes.axes()[axis];
        let depth = axes.depth();
        let filter_component = |point: [Interval; 3], axis: SignedAxis| {
            let value = *axis.select(&point);
            if axis.is_negative() {
                Interval::exact(0.0).sub(value)
            } else {
                value
            }
        };
        let filtered_sign = |[a, b]: [[Interval; 3]; 2]| {
            filter_sign(
                filter_component(a, numerator)
                    .mul(filter_component(b, depth))
                    .sub(filter_component(b, numerator).mul(filter_component(a, depth))),
            )
        };
        if let Some(sign) = filtered_sign([first.filter(), last.filter()]) {
            return Ok(sign_order(sign));
        }
        if let Some(sign) = self
            .crossing_pair_bounds([first, last], work)?
            .and_then(filtered_sign)
        {
            return Ok(sign_order(sign));
        }
        if let (Direction::Original(first), Direction::Original(last)) = (first, last)
            && !depth.is_vertical()
            && first.site.longitude().components() == last.site.longitude().components()
        {
            // With positive horizontal depth, the common meridian factors
            // cancel. A horizontal ratio is constant; the vertical ratio is
            // a positive multiple of tan(latitude), with the axis sign.
            if !numerator.is_vertical() {
                return Ok(std::cmp::Ordering::Equal);
            }
            let (a_quarters, a_radians) = first.site.latitude().components();
            let (b_quarters, b_radians) = last.site.latitude().components();
            // Restrict the monotone comparison to one tangent branch.
            // Custom unit factors need not place the native pole exactly at
            // a mathematical quarter turn in the unanchored expressions.
            let unit = ExactRational::one();
            let negative_unit = ExactRational::from_f64(-1.0);
            let inside = |angle: &ExactRational, work: &mut _| -> Result<bool> {
                Ok(angle.try_cmp_with_work(&negative_unit, work)?.is_gt()
                    && angle.try_cmp_with_work(&unit, work)?.is_lt())
            };
            let order = if a_radians.is_zero()
                && b_radians.is_zero()
                && inside(a_quarters, work)?
                && inside(b_quarters, work)?
            {
                Some(a_quarters.try_cmp_with_work(b_quarters, work)?)
            } else if a_quarters.is_zero()
                && b_quarters.is_zero()
                && inside(a_radians, work)?
                && inside(b_radians, work)?
            {
                Some(a_radians.try_cmp_with_work(b_radians, work)?)
            } else {
                None
            };
            if let Some(order) = order {
                return Ok(if numerator.is_negative() {
                    order.reverse()
                } else {
                    order
                });
            }
        }
        let [a, b] = [first.components()?, last.components()?];
        let component = |point: &[Scalar; 3], axis: SignedAxis| {
            axis.select(point)
                .product(&Scalar::constant(if axis.is_negative() {
                    -1.0
                } else {
                    1.0
                }))
        };
        Ok(sign_order(
            component(&a, numerator)?
                .product(&component(&b, depth)?)?
                .subtract(&component(&b, numerator)?.product(&component(&a, depth)?)?)?
                .sign_with_work(&self.angles, work)?,
        ))
    }

    /// Compare chart X and Y ranges between their respective ordered extrema.
    /// All four denominators are positive after chart admission, so clearing
    /// them preserves both the sign and exact ties.
    pub(crate) fn compare_projected_spans(
        &self,
        axes: CubeBasis,
        x: [Direction<'_>; 2],
        y: [Direction<'_>; 2],
    ) -> Result<std::cmp::Ordering> {
        let [u, v, depth] = axes.axes();
        let estimate = |[first, last]: [Direction<'_>; 2], axis: SignedAxis| {
            let project = |point: Direction<'_>| {
                let components = point.filter();
                let component = |axis: SignedAxis| {
                    let value = *axis.select(&components);
                    if axis.is_negative() {
                        value.neg()
                    } else {
                        value
                    }
                };
                component(axis).div(component(depth))
            };
            project(last).sub(project(first))
        };
        if let Some(sign) = filter_sign(estimate(x, u).sub(estimate(y, v))) {
            return Ok(sign_order(sign));
        }
        let span = |[first, last]: [Direction<'_>; 2], axis: SignedAxis| -> Result<[Scalar; 2]> {
            let project = |point: Direction<'_>| -> Result<[Scalar; 2]> {
                let components = point.components()?;
                let component = |axis: SignedAxis| {
                    let value = axis.select(&components);
                    if axis.is_negative() {
                        Scalar::constant(0.0).subtract(value)
                    } else {
                        Ok(value.clone())
                    }
                };
                Ok([component(axis)?, component(depth)?])
            };
            let [a, wa] = project(first)?;
            let [b, wb] = project(last)?;
            Ok([
                b.product(&wa)?.subtract(&a.product(&wb)?)?,
                wa.product(&wb)?,
            ])
        };
        let [dx, wx] = span(x, u)?;
        let [dy, wy] = span(y, v)?;
        Ok(sign_order(
            dx.product(&wy)?
                .subtract(&dy.product(&wx)?)?
                .sign(&self.angles)?,
        ))
    }

    /// In-circle sign in an admitted cube chart. Positive denotes the interior
    /// of the circle through a counterclockwise first triple.
    pub(crate) fn projected_incircle(
        &self,
        axes: CubeBasis,
        points: [Direction<'_>; 4],
    ) -> Result<ExactSign> {
        let filtered = points.map(|point| {
            let components = point.filter();
            let [u, v, w] = axes.axes().map(|axis| {
                let value = *axis.select(&components);
                if axis.is_negative() {
                    value.neg()
                } else {
                    value
                }
            });
            [u.mul(w), v.mul(w), u.mul(u).add(v.mul(v)), w.mul(w)]
        });
        let minor = |[&a, &b, &c, &d]: [&Interval; 4]| a.mul(d).sub(b.mul(c));
        let mut estimate = Interval::exact(0.0);
        circle_terms!(&filtered, |left, right, positive| {
            let product = minor(left).mul(minor(right));
            estimate = if positive {
                estimate.add(product)
            } else {
                estimate.sub(product)
            };
        });
        if let Some(sign) = filter_sign(estimate) {
            return Ok(sign);
        }
        // A strict fixed-point enclosure can resolve near-cocircular inputs
        // without expanding their Fourier determinant. Zero, uncertainty and
        // unrepresentable intermediate bounds retain the exact evaluator.
        if let Ok(Some(sign)) =
            Fixed::new(128, &self.angles).and_then(|fixed| fixed.projected_circle(axes, points))
        {
            return Ok(sign);
        }
        let row = |point: Direction<'_>| {
            let components = point.components()?;
            let component = |axis: SignedAxis| {
                let value = axis.select(&components);
                if axis.is_negative() {
                    Scalar::constant(0.0).subtract(value)
                } else {
                    Ok(value.clone())
                }
            };
            let [u_axis, v_axis, depth] = axes.axes();
            let [u, v, w] = [component(u_axis)?, component(v_axis)?, component(depth)?];
            Ok::<_, crate::error::Error>([
                u.product(&w)?,
                v.product(&w)?,
                u.product(&u)?.add(&v.product(&v)?)?,
                w.product(&w)?,
            ])
        };
        let [a, b, c, d] = points;
        let rows = [row(a)?, row(b)?, row(c)?, row(d)?];
        let minor = |[a, b, c, d]: [&Scalar; 4]| a.product(d)?.subtract(&b.product(c)?);
        let mut determinant = Scalar::constant(0.0);
        circle_terms!(&rows, |left, right, positive| -> Result<()> {
            let product = minor(left)?.product(&minor(right)?)?;
            determinant = if positive { determinant.add(&product)? } else { determinant.subtract(&product)? };
            Ok(())
        }, ?);
        determinant.sign(&self.angles)
    }

    /// Compare prepared directions for an ordinary, unmetered geometry query.
    pub(crate) fn compare_projective_order(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        bounds: [Option<&ProjectiveOrder>; 2],
    ) -> Result<std::cmp::Ordering> {
        self.compare_projective_order_with_work(first, last, bounds, &mut Unmetered)
    }

    /// Use a prepared strict order when it separates the two directions.
    pub(crate) fn compare_projective_order_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        bounds: [Option<&ProjectiveOrder>; 2],
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        if let [Some(a), Some(b)] = bounds {
            if let Some(order) = a.separated_order(b) {
                return Ok(order);
            }
            if a.pivot.0 == 0
                && a.pivot == b.pivot
                && let (Some(left), Some(right)) = (first.meridian_plane(), last.meridian_plane())
                && left.components() == right.components()
            {
                // In this meridian plane Y/X is constant. Equal nonzero X
                // signs therefore certify the second projective coordinate
                // equal even for constructed crossings. Compare Z/|X| next.
                let height = |ray: Direction<'_>| {
                    let [x, _, z] = ray.enclosure();
                    z.div(if a.pivot.1 { x.neg() } else { x })
                };
                let (u, v) = (height(first), height(last));
                if u.upper() < v.lower() {
                    return Ok(std::cmp::Ordering::Less);
                }
                if v.upper() < u.lower() {
                    return Ok(std::cmp::Ordering::Greater);
                }
            }
            if a.pivot.0 < 2
                && let (Direction::Original(left), Direction::Original(right)) = (first, last)
                && left.site.longitude().components() == right.site.longitude().components()
            {
                // Equal horizontal pivots exclude poles. On the same meridian
                // both horizontal ratios are constant and Z/|pivot| increases
                // strictly with the original north-positive latitude.
                return self.compare_angles_with_work(
                    left.site.latitude(),
                    right.site.latitude(),
                    work,
                );
            }
        }
        self.compare_directions_with_work(first, last, work)
    }

    /// Total projective order of nonzero directions, identifying positive
    /// scaling only. Neither a rounded ray nor its normalization enters equality.
    pub(crate) fn compare_directions(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
    ) -> Result<std::cmp::Ordering> {
        self.compare_directions_with_work(first, last, &mut Unmetered)
    }

    pub(crate) fn compare_directions_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        work.charge_into_error(1)?;
        if let Some(bounds) = self.crossing_pair_bounds([first, last], work)?
            && let [Some(a), Some(b)] = bounds.map(ProjectiveOrder::from_bounds)
            && let Some(order) = a.separated_order(&b)
        {
            return Ok(order);
        }
        let [a, b] = [first.components()?, last.components()?];
        let (pa, a_pivot) = self.projective_pivot(&a, work)?;
        let (pb, b_pivot) = self.projective_pivot(&b, work)?;
        let order = pa.cmp(&pb);
        if order != Ordering::Equal {
            return Ok(order);
        }
        let scale = Scalar::constant(if pa.1 { -1.0 } else { 1.0 });
        let ap = a_pivot.product(&scale)?;
        let bp = b_pivot.product(&scale)?;
        // Earlier components are exactly zero. The two pivot components,
        // after division by their absolute values, have the same certified sign.
        for (a, b) in a.iter().zip(&b).skip(pa.0.wrapping_add(1)) {
            let sign = a
                .product(&bp)?
                .subtract(&b.product(&ap)?)?
                .sign_with_work(&self.angles, work)?;
            if sign != ExactSign::Zero {
                return Ok(sign_order(sign));
            }
        }
        Ok(Ordering::Equal)
    }

    /// Identify and lend the first nonzero component of an exact ray, in XYZ order.
    fn projective_pivot<'a>(
        &self,
        components: &'a [Scalar; 3],
        work: &mut impl Work,
    ) -> Result<((usize, bool), &'a Scalar)> {
        for (axis, component) in components.iter().enumerate() {
            match component.sign_with_work(&self.angles, work)? {
                ExactSign::Negative => return Ok(((axis, true), component)),
                ExactSign::Positive => return Ok(((axis, false), component)),
                ExactSign::Zero => {},
            }
        }
        Err(crate::geometry::GeometryErrorKind::message(
            "an original event direction is zero",
        ))
    }

    /// Order certified positions on one nonconstant original minor carrier.
    ///
    /// Positions on the closed minor arc have nonnegative homogeneous
    /// coordinates in its endpoint basis. For P=αA+βB and Q=γA+δB,
    /// P×Q=(αδ−βγ)(A×B), so one nonzero component of A×B orients the
    /// comparison without constructing or multiplying the endpoint weights.
    /// This orders projective stations, not angular or field clocks.
    pub(crate) fn compare_carrier_positions(
        &self,
        endpoints: [Direction<'_>; 2],
        first: Direction<'_>,
        last: Direction<'_>,
    ) -> Result<std::cmp::Ordering> {
        self.compare_carrier_positions_with_work(endpoints, first, last, &mut Unmetered)
    }

    pub(crate) fn compare_carrier_positions_with_work(
        &self,
        endpoints: [Direction<'_>; 2],
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        let axes = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]];
        let normal = cross_filter(endpoints[0].filter(), endpoints[1].filter());
        if let Some((axis, sign)) = axes
            .into_iter()
            .zip(normal)
            .find_map(|(axis, component)| filter_sign(component).map(|sign| (axis, sign)))
        {
            return self.order_on_oriented_plane_with_work(axis, sign, first, last, work);
        }
        for axis in axes {
            let sign = self.orientation_with_work(
                Direction::Native(axis),
                endpoints[0],
                endpoints[1],
                work,
            )?;
            if sign != ExactSign::Zero {
                return self.order_on_oriented_plane_with_work(axis, sign, first, last, work);
            }
        }
        unreachable!("certified nonconstant minor carrier")
    }

    fn order_on_oriented_plane_with_work(
        &self,
        axis: [f64; 3],
        sign: ExactSign,
        first: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        let order =
            sign_order(self.orientation_with_work(Direction::Native(axis), first, last, work)?);
        Ok(if sign == ExactSign::Positive {
            order.reverse()
        } else {
            order
        })
    }

    /// Original incidence on a closed, admitted non-antipodal minor arc.
    ///
    /// A constant pair represents its one position. A zero normal alone is not
    /// evidence that an antipodal pair has an interpreted path.
    pub(crate) fn on_minor_arc(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        point: Direction<'_>,
    ) -> Result<bool> {
        self.on_minor_arc_with_work(first, last, point, &mut Unmetered)
    }

    pub(crate) fn on_minor_arc_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        point: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<bool> {
        if outside_short_arc(first.filter(), last.filter(), point.filter()) {
            return Ok(false);
        }
        if let Some(angles) = original_circle([first, last, point])
            && let Some(position) = self.circle_position(angles)?
        {
            return Ok(position);
        }
        if self.orientation_with_work(first, last, point, work)? != ExactSign::Zero {
            return Ok(false);
        }
        if self.plane_is_zero_with_work(first, last, work)? {
            return self.same_direction_with_work(first, point, work);
        }
        Ok(
            self.cross_dot_with_work(first, point, first, last, work)? != ExactSign::Negative
                && self.cross_dot_with_work(point, last, first, last, work)? != ExactSign::Negative,
        )
    }

    /// Compare positions on one original coordinate great circle.
    ///
    /// Angular differences retain the original quarter/radian terms. An
    /// antipodal endpoint pair still supplies no path and uses ordinary
    /// admission; neither equal latitude nor rounded rays establishes a circle.
    fn circle_position(
        &self,
        [first, last, point]: [&OriginalSphericalAngle; 3],
    ) -> Result<Option<bool>> {
        let (Some(extent), Some(position)) = (
            last.try_subtract(first)?.minor_lift(&self.angles)?,
            point.try_subtract(first)?.minor_lift(&self.angles)?,
        ) else {
            return Ok(None);
        };
        for half in [-2.0, 2.0] {
            if self
                .compare_angles(
                    &extent,
                    &OriginalSphericalAngle::from_quarters(ExactRational::from_f64(half)),
                )?
                .is_eq()
            {
                return Ok(None);
            }
        }
        let origin = self.angles.sign(&position)?;
        let relative = self.angles.sign(&position.try_subtract(&extent)?)?;
        Ok(Some(match self.angles.sign(&extent)? {
            ExactSign::Positive => origin != ExactSign::Negative && relative != ExactSign::Positive,
            ExactSign::Negative => origin != ExactSign::Positive && relative != ExactSign::Negative,
            ExactSign::Zero => origin == ExactSign::Zero,
        }))
    }

    /// Proper crossing current from `first→last` across `a→b`.
    ///
    /// Zero includes endpoint/through-vertex incidence; the caller handles those
    /// original germs separately rather than perturbing source directions.
    pub(crate) fn proper_crossing(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        a: Direction<'_>,
        b: Direction<'_>,
    ) -> Result<i64> {
        self.proper_crossing_with_work(first, last, a, b, &mut Unmetered)
    }

    pub(crate) fn proper_crossing_with_work(
        &self,
        first: Direction<'_>,
        last: Direction<'_>,
        a: Direction<'_>,
        b: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<i64> {
        // A proper crossing must alternate sides in the same cyclic order.
        // Stop on the first contradiction rather than resolving unrelated
        // orientations (especially exact collinearities) for a rejected pair.
        let side = self.orientation_with_work(first, last, a, work)?;
        let (opposite, crossing) = match side {
            ExactSign::Zero => return Ok(0),
            ExactSign::Positive => (ExactSign::Negative, 1),
            ExactSign::Negative => (ExactSign::Positive, -1),
        };
        if self.orientation_with_work(first, last, b, work)? != opposite
            || self.orientation_with_work(a, b, first, work)? != opposite
            || self.orientation_with_work(a, b, last, work)? != side
        {
            return Ok(0);
        }
        Ok(crossing)
    }

    /// Sign of `(a×b)·(c×d)` without normalizing an original half.
    pub(crate) fn cross_dot(
        &self,
        a: Direction<'_>,
        b: Direction<'_>,
        c: Direction<'_>,
        d: Direction<'_>,
    ) -> Result<ExactSign> {
        self.cross_dot_with_work(a, b, c, d, &mut Unmetered)
    }

    pub(crate) fn cross_dot_with_work(
        &self,
        a: Direction<'_>,
        b: Direction<'_>,
        c: Direction<'_>,
        d: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        if let Some(sign) = filter_sign(dot_filter(
            cross_filter(a.filter(), b.filter()),
            cross_filter(c.filter(), d.filter()),
        )) {
            return Ok(sign);
        }
        work.charge_into_error(1)?;
        dot(
            &cross(&a.components()?, &b.components()?)?,
            &cross(&c.components()?, &d.components()?)?,
        )?
        .sign_with_work(&self.angles, work)
    }
}

/// Original equators and equal-longitude meridians need no Fourier expansion.
///
/// A nonzero-latitude parallel is not a great circle. Constructed directions keep
/// their own representation and are deliberately outside this source identity.
fn original_circle(directions: [Direction<'_>; 3]) -> Option<[&OriginalSphericalAngle; 3]> {
    let [
        Direction::Original(first),
        Direction::Original(middle),
        Direction::Original(last),
    ] = directions
    else {
        return None;
    };
    let sites = [first, middle, last].map(|original| &original.site);
    if sites.iter().all(|site| site.latitude().is_zero()) {
        Some(sites.map(OriginalSphericalSite::longitude))
    } else if sites
        .iter()
        .all(|site| site.longitude().components() == sites[0].longitude().components())
    {
        Some(sites.map(OriginalSphericalSite::latitude))
    } else {
        None
    }
}

const fn sign_order(sign: ExactSign) -> std::cmp::Ordering {
    match sign {
        ExactSign::Negative => std::cmp::Ordering::Less,
        ExactSign::Zero => std::cmp::Ordering::Equal,
        ExactSign::Positive => std::cmp::Ordering::Greater,
    }
}

pub(crate) fn dot_filter(first: [Interval; 3], last: [Interval; 3]) -> Interval {
    first
        .into_iter()
        .zip(last)
        .fold(Interval::exact(0.0), |sum, (a, b)| sum.add(a.mul(b)))
}

pub(crate) fn cross_filter(
    [ax, ay, az]: [Interval; 3],
    [bx, by, bz]: [Interval; 3],
) -> [Interval; 3] {
    [
        ay.mul(bz).sub(az.mul(by)),
        az.mul(bx).sub(ax.mul(bz)),
        ax.mul(by).sub(ay.mul(bx)),
    ]
}

/// Reject a point farther from A than B when AB lies inside a hemisphere.
///
/// Comparing squared normalized dot products avoids resolving a microscopic
/// connector's plane merely to exclude a distant reference.
fn outside_short_arc(a: [Interval; 3], b: [Interval; 3], point: [Interval; 3]) -> bool {
    let ab = dot_filter(a, b);
    if ab.lower() <= 0.0 {
        return false;
    }
    let ap = dot_filter(a, point);
    if ap.upper() < 0.0 {
        return true;
    }
    ap.lower() >= 0.0
        && ap.mul(ap).mul(dot_filter(b, b)).upper()
            < ab.mul(ab).mul(dot_filter(point, point)).lower()
}

fn dot(first: &[Scalar; 3], last: &[Scalar; 3]) -> Result<Scalar> {
    first
        .iter()
        .zip(last)
        .try_fold(Scalar::constant(0.0), |sum, (a, b)| sum.add(&a.product(b)?))
}

fn cross([ax, ay, az]: &[Scalar; 3], [bx, by, bz]: &[Scalar; 3]) -> Result<[Scalar; 3]> {
    let component = |low: &Scalar, high: &Scalar, other_low: &Scalar, other_high: &Scalar| {
        low.product(other_high)?.subtract(&high.product(other_low)?)
    };
    Ok([
        component(ay, az, by, bz)?,
        component(az, ax, bz, bx)?,
        component(ax, ay, bx, by)?,
    ])
}

fn original_components(original: &OriginalDirection) -> Result<[Scalar; 3]> {
    let [sine_longitude, cosine_longitude] = trigonometric(original.site.longitude())?;
    let [sine_latitude, cosine_latitude] = trigonometric(original.site.latitude())?;
    let mut components = [
        cosine_latitude.product(&cosine_longitude)?,
        cosine_latitude.product(&sine_longitude)?,
        sine_latitude,
    ];
    // Preparation already enclosed these exact three expressions. Expansion
    // needs their symbolic terms, not repeated pi reduction and Taylor filters
    // for each occurrence in an uncertain predicate.
    for (component, filter) in components.iter_mut().zip(original.filter) {
        component.filter = filter;
    }
    Ok(components)
}

fn trigonometric(angle: &OriginalSphericalAngle) -> Result<[Scalar; 2]> {
    if let Some(values) = exact_quarter(angle)? {
        return Ok(values.map(Scalar::constant));
    }
    let all = Interval::from_bounds(-1.0, 1.0);
    Ok([
        Scalar::trigonometric(angle, true, all)?,
        Scalar::trigonometric(angle, false, all)?,
    ])
}

fn exact_quarter(angle: &OriginalSphericalAngle) -> Result<Option<[f64; 2]>> {
    exact_quarter_with_work(angle, &mut Unmetered)
}

fn exact_quarter_with_work(
    angle: &OriginalSphericalAngle,
    work: &mut impl Work,
) -> Result<Option<[f64; 2]>> {
    let (quarters, radians) = angle.components();
    if !radians.is_zero() || !quarters.is_integer() {
        return Ok(None);
    }
    let residue = quarters
        .try_product_with_work(&ExactRational::from_f64(0.25), work)?
        .fractional_with_work(work)?
        .try_product_with_work(&ExactRational::from_f64(4.0), work)?
        .round_with_work(work)?;
    Ok(Some(match residue as u8 {
        0 => [0.0, 1.0],
        1 => [1.0, 0.0],
        2 => [0.0, -1.0],
        3 => [-1.0, 0.0],
        _ => unreachable!("an integral quarter residue lies in 0..4"),
    }))
}

/// Enclose an already admitted CRS84 site on the bounded native sheet,
/// without evaluating a symbolic angle or reducing by a large integer quotient.
pub(crate) fn crs84_direction_enclosure(
    point: Point,
    work: &mut impl Work,
) -> Result<[Interval; 3]> {
    bounded_direction_enclosure::<9>(point, work)
}

/// Coarser certified ray for open-face nomination. Intervals touching a wall,
/// site or competing crossing decline to the full original locator; they
/// never choose between overlapping results.
pub(crate) fn crs84_open_face_enclosure(point: Point) -> Result<[Interval; 3]> {
    bounded_direction_enclosure::<5>(point, &mut Unmetered)
}

/// Outward Cartesian enclosure for a finite CRS84 point on the principal sheet.
/// The alternating-series length sets only the filter cost and width.
pub(crate) fn bounded_direction_enclosure<const TERMS: usize>(
    point: Point,
    work: &mut impl Work,
) -> Result<[Interval; 3]> {
    debug_assert!(point.x.abs() <= 180.0 && point.y.abs() <= 90.0);
    let mut native = |degrees: f64| -> Result<[Interval; 2]> {
        work.charge_into_error(1)?;
        let absolute = degrees.abs();
        let magnitude: i32 = if absolute < 45.0 {
            0
        } else if absolute < 135.0 {
            1
        } else {
            2
        };
        let quadrant = if degrees.is_sign_negative() {
            magnitude.wrapping_neg()
        } else {
            magnitude
        };
        // The nonzero axis is within a factor of two of the source, so
        // Sterbenz subtraction retains the exact written gap to that axis.
        let gap = degrees - 90.0 * f64::from(quadrant);
        let [sine, cosine] = if gap == 0.0 {
            [Interval::exact(0.0), Interval::exact(1.0)]
        } else {
            work.charge_into_error(TERMS as u64)?;
            bounded_sin_cos::<TERMS>(gap)
        };
        Ok(match quadrant.rem_euclid(4) {
            0 => [sine, cosine],
            1 => [cosine, sine.neg()],
            2 => [sine.neg(), cosine.neg()],
            _ => [cosine.neg(), sine],
        })
    };
    let [sl, cl] = native(point.x)?;
    let [sp, cp] = native(point.y)?;
    Ok([cp.mul(cl), cp.mul(sl), sp])
}

/// Evaluate the alternating sine and cosine series for an exact signed gap
/// of at most 45°. Integrate the first omitted term into the innermost
/// coefficient: the true value lies between the adjacent partial sums.
fn bounded_sin_cos<const TERMS: usize>(degrees: f64) -> [Interval; 2] {
    use crate::geometry::interval::{HALF_PI_LOWER, HALF_PI_UPPER};

    const RADIANS_LOWER: f64 = (HALF_PI_LOWER / 90.0).next_down();
    const RADIANS_UPPER: f64 = (HALF_PI_UPPER / 90.0).next_up();
    let (included, omitted) = &const {
        assert!(TERMS > 0 && TERMS <= 9);
        let mut coefficients = [[Interval::exact(0.0); 2]; TERMS];
        let mut even = 2.0;
        let mut factorial = 1.0;
        let mut remaining = coefficients.as_mut_slice();
        while let Some((coefficient, rest)) = remaining.split_first_mut() {
            (*coefficient, factorial) = trig_coefficient_pair(factorial, even);
            even += 2.0;
            remaining = rest;
        }
        (coefficients, trig_coefficient_pair(factorial, even).0)
    };
    debug_assert!(degrees.abs() <= 45.0);
    let magnitude = degrees.abs();
    let argument = Interval::from_bounds(
        (magnitude * RADIANS_LOWER).next_down().max(0.0),
        (magnitude * RADIANS_UPPER).next_up(),
    );
    let square = Interval::from_bounds(
        (argument.lower() * argument.lower()).next_down().max(0.0),
        (argument.upper() * argument.upper()).next_up(),
    );
    let tail = Interval::from_bounds(0.0, square.upper());
    let (last, prefix) = included.split_last().expect("nonzero term count");
    let [mut sine, mut cosine] = [
        last[0].sub(tail.mul(omitted[0])),
        last[1].sub(tail.mul(omitted[1])),
    ];
    for &[next_sine, next_cosine] in prefix.iter().rev() {
        sine = next_sine.sub(square.mul(sine));
        cosine = next_cosine.sub(square.mul(cosine));
    }
    let one = Interval::exact(1.0);
    let sine = argument.mul(one.sub(square.mul(sine)));
    let cosine = one.sub(square.mul(cosine));
    [
        if degrees.is_sign_negative() {
            sine.neg()
        } else {
            sine
        },
        cosine,
    ]
}

/// Outward sine/cosine coefficients and the next odd factorial.
const fn trig_coefficient_pair(odd_factorial: f64, next_even: f64) -> ([Interval; 2], f64) {
    const fn inverse(factorial: f64) -> Interval {
        let reciprocal = 1.0 / factorial;
        Interval::from_bounds(reciprocal.next_down(), reciprocal.next_up())
    }
    // Every factorial through 21! has at most 48 significant bits after
    // trailing zeros, so each of these products is exact in binary64.
    let even_factorial = odd_factorial * next_even;
    let next_odd_factorial = even_factorial * (next_even + 1.0);
    (
        [inverse(next_odd_factorial), inverse(even_factorial)],
        next_odd_factorial,
    )
}

/// Outward Taylor first filters; scalar transcendental library error is unused.
fn trigonometric_filter_with_work(
    angle: &OriginalSphericalAngle,
    angles: &SourceAngles,
    work: &mut impl Work,
) -> Result<[Interval; 2]> {
    if let Some(values) = exact_quarter_with_work(angle, work)? {
        return Ok(values.map(Interval::exact));
    }
    let all = Interval::from_bounds(-1.0, 1.0);
    let Some(reduced) = angle.minor_lift_with_work(angles, work)? else {
        return Ok([all; 2]);
    };
    let [lower, upper] = angles.bounds_with_work(&reduced, work)?;
    let argument = Interval::from_bounds(
        lower.round_with_work(work)?.next_down(),
        upper.round_with_work(work)?.next_up(),
    );
    if argument.abs_upper() > 4.0 {
        return Ok([all; 2]);
    }
    taylor_filter::<16>(argument, work)
}

/// Outward sine and cosine on an argument interval contained in [-4, 4].
fn taylor_filter<const TERMS: u32>(
    argument: Interval,
    work: &mut impl Work,
) -> Result<[Interval; 2]> {
    debug_assert!(argument.abs_upper() <= 4.0);
    work.charge_into_error(u64::from(TERMS))?;
    let square = argument.mul(argument);
    let mut sine = argument;
    let mut sine_term = argument;
    let mut cosine = Interval::exact(1.0);
    let mut cosine_term = cosine;
    for index in 1..=TERMS {
        let even = index.wrapping_mul(2);
        cosine_term = cosine_term.mul(square).div(Interval::exact(f64::from(
            even.wrapping_sub(1).wrapping_mul(even),
        )));
        sine_term = sine_term.mul(square).div(Interval::exact(f64::from(
            even.wrapping_mul(even.wrapping_add(1)),
        )));
        if index.is_multiple_of(2) {
            sine = sine.add(sine_term);
            cosine = cosine.add(cosine_term);
        } else {
            sine = sine.sub(sine_term);
            cosine = cosine.sub(cosine_term);
        }
    }
    // At |x|<=4 all subsequent Taylor terms decrease. The alternating
    // remainder is smaller than the last included absolute term.
    let enclose = |sum: Interval, term: Interval| {
        let radius = term.max_abs_upper();
        let padded = sum.add(Interval::from_bounds(-radius, radius));
        Interval::from_bounds(padded.lower().max(-1.0), padded.upper().min(1.0))
    };
    Ok([enclose(sine, sine_term), enclose(cosine, cosine_term)])
}

crate::heapless!(ProjectiveOrder);

impl crate::HeapSize for OriginalDirection {
    fn heap_bytes(&self) -> usize {
        self.site.heap_bytes()
    }
}

impl crate::HeapSize for Predicates {
    fn heap_bytes(&self) -> usize {
        self.angles.heap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_crs84_filter_encloses_known_values_and_keeps_exact_axes() {
        for degrees in [-30.0_f64, 30.0] {
            let [_, y, _] =
                crs84_direction_enclosure(Point::new_raw_xy(degrees, 0.0), &mut Unmetered).unwrap();
            let target = 0.5 * degrees.signum();
            assert!(y.lower() <= target && target <= y.upper());
        }
        for longitude in [-180.0, 0.0, 180.0] {
            let [x, y, z] =
                crs84_direction_enclosure(Point::new_raw_xy(longitude, 90.0), &mut Unmetered)
                    .unwrap();
            assert_eq!([x.lower(), x.upper(), y.lower(), y.upper()], [0.0; 4]);
            assert_eq!([z.lower(), z.upper()], [1.0; 2]);
        }
    }

    #[test]
    fn identical_expressions_only_certify_nonzero_positive_rays() {
        let predicates = Predicates::new().unwrap();
        let native = Direction::Native;
        for (a, b, same) in [
            ([1.0, 1.0, 0.0], [1.0, 1.0, 0.0], true),
            ([1.0, 1.0, 0.0], [2.0, 2.0, 0.0], true),
            ([1.0, 1.0, 0.0], [-1.0, -1.0, 0.0], false),
            ([1.0, 1.0, 0.0], [1.0, 1.0_f64.next_up(), 0.0], false),
            ([0.0; 3], [0.0; 3], false),
        ] {
            assert_eq!(
                predicates.same_direction(native(a), native(b)).unwrap(),
                same
            );
        }
    }

    #[test]
    fn projective_certificates_preserve_exact_order_at_boundaries() {
        use std::cmp::Ordering::{Equal, Less};

        let predicates = Predicates::new().unwrap();
        let cases = [
            ([1.0, 1.0, 0.0], [1.0, 2.0, 0.0], Less),
            ([-1.0, -2.0, 0.0], [-1.0, -1.0, 0.0], Less),
            ([0.0, 1.0, 1.0], [0.0, 1.0, 2.0], Less),
            ([0.0, 0.0, 1.0], [0.0, 0.0, 2.0], Equal),
            ([0.0, 0.0, 1.0], [0.0, 0.0, -1.0], Less),
            ([1.0, 1.0, 0.0], [1.0, 1.0, 1.0], Less),
            (
                [1.0, 1.0, 0.0],
                [1.0, f64::from_bits(1.0_f64.to_bits() + 1), 0.0],
                Less,
            ),
        ];
        for (a, b, expected) in cases {
            let [a, b] = [a, b].map(Direction::Native);
            let [ca, cb] = [a, b].map(|direction| direction.projective_order().unwrap());
            for (first, last, first_bound, last_bound, order) in [
                (a, b, &ca, &cb, expected),
                (b, a, &cb, &ca, expected.reverse()),
            ] {
                assert_eq!(
                    predicates
                        .compare_projective_order(first, last, [
                            Some(first_bound),
                            Some(last_bound)
                        ])
                        .unwrap(),
                    order
                );
                assert_eq!(
                    predicates
                        .compare_projective_order(first, last, [None, None])
                        .unwrap(),
                    order
                );
            }
        }
        // A singleton overlap cannot justify skipping to a later coordinate.
        let singleton = ProjectiveOrder {
            pivot: (0, false),
            next: Interval::exact(1.0),
        };
        assert_eq!(singleton.separated_order(&singleton), None);
        let last = ProjectiveOrder {
            pivot: (2, false),
            next: Interval::exact(0.0),
        };
        assert_eq!(last.separated_order(&last), None);
    }

    #[test]
    fn adjacent_polar_arcs_keep_two_close_crossings_in_order() {
        use std::cmp::Ordering;

        // The middle vertices of two independent segmentizations of the
        // 85 N arc have identical latitudes but distinct longitudes. Their
        // crossing rays have scale ~4e-18 and differ in Y/X by ~1.55e-14.
        let predicates = Predicates::new().unwrap();
        let site = |x, y| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        };
        let left = site(0.0, 85.0);
        let a = site(30.000_000_000_007_518, 85.667_126_047_928_46);
        let west = site(13.905_214_658_897_8, 85.491_082_952_825_48);
        let b = site(29.999_999_999_992_482, 85.667_126_047_928_46);
        let east = site(46.094_785_341_102_19, 85.491_082_952_825_48);
        let first = Direction::Crossing {
            supports: [[&left, &a], [&west, &b]],
            negative: true,
        };
        let last = Direction::Crossing {
            supports: [[&left, &a], [&b, &east]],
            negative: false,
        };
        let [Some(u), Some(v)] = predicates
            .crossing_pair_bounds([first, last], &mut Unmetered)
            .unwrap()
            .unwrap()
            .map(ProjectiveOrder::from_bounds)
        else {
            panic!("both pivots are positive X")
        };
        assert_eq!(u.separated_order(&v), Some(Ordering::Less));
        assert_eq!(
            predicates.compare_directions(first, last).unwrap(),
            Ordering::Less
        );
        assert_eq!(
            predicates.compare_directions(first, first).unwrap(),
            Ordering::Equal
        );
        let axes = CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z);
        assert_eq!(
            predicates
                .compare_projected_axis(axes, 0, first, last)
                .unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            predicates
                .dot(first, Direction::Native([1.0, 0.0, -1.0]))
                .unwrap(),
            ExactSign::Negative
        );
        let fixed = Fixed::new(CROSSING_ORIENTATION_BITS, &predicates.angles).unwrap();
        assert_eq!(
            fixed
                .orientation(first, last, Direction::Original(&b))
                .unwrap(),
            Some(ExactSign::Negative)
        );
    }

    #[test]
    fn projected_meridian_keeps_subnormal_height_order_and_horizontal_tie() {
        use std::cmp::Ordering;

        use SignedAxis::{NegX, NegY, NegZ, X, Y, Z};

        let predicates = Predicates::new().unwrap();
        for (longitude, axes, vertical) in [
            (45.0, CubeBasis::new(Y, Z, X), 1),
            (-135.0, CubeBasis::new(NegZ, NegY, NegX), 0),
        ] {
            let [south, north] = [-1e-322, 1e-322].map(|latitude| {
                predicates
                    .original(
                        GeographicFrame::crs84(),
                        Point::new_raw_xy(longitude, latitude),
                    )
                    .unwrap()
            });
            let [south, north] = [&south, &north].map(Direction::Original);
            let order = if axes.axes()[vertical].is_negative() {
                Ordering::Greater
            } else {
                Ordering::Less
            };
            assert_eq!(
                predicates
                    .compare_projected_axis(axes, vertical, south, north)
                    .unwrap(),
                order
            );
            assert_eq!(
                predicates
                    .compare_projected_axis(axes, vertical, north, south)
                    .unwrap(),
                order.reverse()
            );
            assert_eq!(
                predicates
                    .compare_projected_axis(axes, 1 - vertical, south, north)
                    .unwrap(),
                Ordering::Equal
            );
        }
    }

    #[test]
    fn projected_spans_distinguish_polar_axis_ties_from_adjacent_latitudes() {
        use std::cmp::Ordering;

        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let original = |x, y| predicates.original(frame, Point::new_raw_xy(x, y)).unwrap();
        let [west, east, south] = [180.0, 0.0, -90.0].map(|x| original(x, 61.0));
        let x = [&west, &east].map(Direction::Original);
        for (latitude, expected) in [
            (61.0_f64.next_down(), Ordering::Less),
            (61.0, Ordering::Equal),
            (61.0_f64.next_up(), Ordering::Greater),
        ] {
            let north = original(90.0, latitude);
            let y = [&south, &north].map(Direction::Original);
            assert_eq!(
                predicates
                    .compare_projected_spans(
                        CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z),
                        x,
                        y
                    )
                    .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn projected_circle_resolves_original_polar_ring_and_its_neighbors() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let site = |x, y| predicates.original(frame, Point::new_raw_xy(x, y)).unwrap();
        let latitude = 61.0_f64;
        let [a, b, c] = [0.0, 90.0, 180.0].map(|x| site(x, latitude));
        for (y, expected) in [
            (latitude.next_down(), ExactSign::Negative),
            (latitude, ExactSign::Zero),
            (latitude.next_up(), ExactSign::Positive),
        ] {
            let d = site(-90.0, y);
            let points = [&a, &b, &c, &d].map(Direction::Original);
            let fixed = Fixed::new(128, &predicates.angles).unwrap();
            let filtered = fixed
                .projected_circle(
                    CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z),
                    points,
                )
                .unwrap();
            let expected_filter = (expected != ExactSign::Zero).then_some(expected);
            assert_eq!(filtered, expected_filter);
            let reverse = fixed
                .projected_circle(
                    CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z),
                    [points[1], points[0], points[2], points[3]],
                )
                .unwrap();
            assert_eq!(reverse, match expected {
                ExactSign::Negative => Some(ExactSign::Positive),
                ExactSign::Positive => Some(ExactSign::Negative),
                ExactSign::Zero => None,
            });
            assert_eq!(
                predicates
                    .projected_incircle(
                        CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z),
                        points
                    )
                    .unwrap(),
                expected,
            );
        }
    }

    #[rstest::rstest]
    #[case::meridian([[37.0, 10.0], [37.0, 20.0], [37.0, 15.0]], true)]
    #[case::meridian_outside([[37.0, 10.0], [37.0, 20.0], [37.0, 25.0]], false)]
    #[case::reversed_meridian([[37.0, 20.0], [37.0, 10.0], [37.0, 15.0]], true)]
    #[case::equator([[190.0, 0.0], [200.0, 0.0], [195.0, 0.0]], true)]
    #[case::equator_outside([[190.0, 0.0], [200.0, 0.0], [205.0, 0.0]], false)]
    #[case::circuit([[0.0, 0.0], [120.0, 0.0], [240.0, 0.0]], false)]
    #[case::alias([[0.0, 0.0], [360.0, 0.0], [0.0, 0.0]], true)]
    fn original_circle_positions_keep_directed_minor_arcs(
        #[case] coordinates: [[f64; 2]; 3],
        #[case] expected: bool,
    ) {
        let predicates = Predicates::new().unwrap();
        let points = coordinates.map(|[x, y]| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        });
        let directions = points.each_ref().map(Direction::Original);
        let circle = original_circle(directions).expect("coordinate great circle");
        assert_eq!(predicates.circle_position(circle).unwrap(), Some(expected));
        assert_eq!(
            predicates
                .on_minor_arc(directions[0], directions[1], directions[2])
                .unwrap(),
            expected,
        );
    }

    #[test]
    fn original_circle_identity_declines_parallels_and_antipodal_paths() {
        let predicates = Predicates::new().unwrap();
        let points = [[10.0, 10.0], [30.0, 10.0], [20.0, 10.0]].map(|[x, y]| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        });
        let directions = points.each_ref().map(Direction::Original);
        assert!(original_circle(directions).is_none());
        assert!(
            !predicates
                .on_minor_arc(directions[0], directions[1], directions[2])
                .unwrap()
        );
        let points = [[0.0, 0.0], [180.0, 0.0], [60.0, 0.0]].map(|[x, y]| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        });
        let circle = original_circle(points.each_ref().map(Direction::Original)).unwrap();
        assert_eq!(predicates.circle_position(circle).unwrap(), None);
    }

    #[test]
    fn original_predicates_distinguish_erased_rays_and_conditioned_halves() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let tiny = 1e-322;
        let points = [[0.0, 0.0], [tiny, 0.0], [0.0, tiny]]
            .map(|[x, y]| predicates.original(frame, Point::new_raw_xy(x, y)).unwrap());
        let [a, b, c] = points.each_ref().map(Direction::Original);
        assert_eq!(
            predicates.orientation(a, b, c).unwrap(),
            ExactSign::Positive
        );
        assert_eq!(
            predicates.orientation(a, c, b).unwrap(),
            ExactSign::Negative
        );
        assert!(!predicates.same_direction(a, b).unwrap());
        assert!(
            predicates
                .same_direction(a, Direction::Native([1.0, 0.0, 0.0]))
                .unwrap()
        );
        let first = predicates
            .original(frame, Point::new_raw_xy(0.0, tiny))
            .unwrap();
        let last = predicates
            .original(frame, Point::new_raw_xy(180.0, -tiny / 2.0))
            .unwrap();
        let half = Direction::Half([&first, &last]);
        assert_eq!(
            predicates
                .orientation(
                    Direction::Original(&first),
                    half,
                    Direction::Native([0.0, 1.0, 0.0])
                )
                .unwrap(),
            ExactSign::Negative,
        );
        assert_eq!(
            predicates
                .orientation(
                    Direction::Original(&first),
                    half,
                    Direction::Native([1.0, 0.0, 0.0])
                )
                .unwrap(),
            ExactSign::Zero,
        );
    }

    #[test]
    fn carrier_order_and_event_equality_ignore_positive_event_scaling() {
        use std::cmp::Ordering;
        let predicates = Predicates::new().unwrap();
        let endpoints = [[0.0, 0.0], [90.0, 0.0]].map(|[x, y]| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        });
        let endpoints = endpoints.each_ref().map(Direction::Original);
        let p = Direction::Native([2.0, 1.0, 0.0]);
        let scaled_p = Direction::Native([16.0, 8.0, 0.0]);
        let q = Direction::Native([1.0, 2.0, 0.0]);
        assert_eq!(
            predicates.compare_directions(p, scaled_p).unwrap(),
            Ordering::Equal
        );
        assert_ne!(
            predicates
                .compare_directions(p, Direction::Native([-2.0, -1.0, 0.0]))
                .unwrap(),
            Ordering::Equal,
        );
        assert_eq!(
            predicates
                .compare_carrier_positions(endpoints, p, scaled_p)
                .unwrap(),
            Ordering::Equal
        );
        for p in [p, scaled_p] {
            assert_eq!(
                predicates
                    .compare_carrier_positions(endpoints, p, q)
                    .unwrap(),
                Ordering::Less
            );
            assert_eq!(
                predicates
                    .compare_carrier_positions([endpoints[1], endpoints[0]], p, q)
                    .unwrap(),
                Ordering::Greater
            );
        }
    }
}
