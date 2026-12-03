//! Exact finite wall sweep for a nonpolar short longitude lift. An open-sheet
//! equatorial arc has one exact affine latitude row; only longitude walls
//! can partition its source interval. Other equatorial branches stay unsupported.

use std::cmp::Ordering;

#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) enum VisitLimit<'a> {
    Probe(f64),
    Direction(Direction<'a>),
    Wall(&'a ExactStation),
    Retained(&'a WallDirection),
}

use super::{
    Arc, ArcSlots, Axis, Carrier, Direction, EventCell, ExactRational, GeographicFrame, Interval,
    Lattice, Point, Predicates, Result, SlotStep, Visit, Work, native_window_axes,
    open_native_sites, point,
};
use crate::geographic::spherical_angles::predicates::{OriginalDirection, WallDirection};
use crate::geometry::constructive::CellWall;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::util::{same_topological_coordinate, topology_coordinate_bits};

impl VisitLimit<'_> {
    fn retain(
        self,
        p: &Predicates,
        arc: [Direction<'_>; 2],
        work: &mut impl Work,
    ) -> Result<WallDirection> {
        work.charge_into_error(1)?;
        match self {
            Self::Probe(t) => {
                p.wall_carrier_probe_with_work(arc, &ExactRational::from_f64(t), work)
            },
            Self::Direction(ray) => p.wall_direction(ray),
            Self::Wall(station) => Ok((*station.ray).clone()),
            Self::Retained(ray) => Ok(ray.clone()),
        }
    }
}

/// Original-ray certificate. The angular fraction is a field projection,
/// not evidence of membership or a key by which to order these stations.
#[derive(Clone)]
pub(in crate::geometry::topology::spherical) struct ExactStation {
    pub(super) ray: Arc<WallDirection>,
    pub(in crate::geometry::topology::spherical) fraction: f64,
}

impl ExactStation {
    /// Tests whether two live bounds carry the very same retained proof.
    /// This is not station equivalence or a key for search/replay choices.
    pub(in crate::geometry::topology::spherical) fn same_retained_ray(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ray, &other.ray)
    }
}

impl std::fmt::Debug for ExactStation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExactStation")
            .field("field_fraction", &self.fraction)
            .finish_non_exhaustive()
    }
}

/// Certify the actual affine walls, not the rounded frame's storage bounds.
/// Symmetric physical limits are invariant under either axis sign. Width is
/// taken before the common prime-meridian rotation, which cancels exactly.
fn held_open_walls(
    p: &Predicates,
    frame: GeographicFrame,
    x: [&ExactRational; 2],
    y: [&ExactRational; 2],
    work: &mut impl Work,
) -> Result<bool> {
    use crate::geographic::spherical_angles::OriginalSphericalAngle as Angle;
    let turns = |q| Angle::from_quarters(ExactRational::from_f64(q));
    for (walls, unit, limit) in [
        (x, frame.longitude().unit(), 2.),
        (y, frame.latitude_unit(), 1.),
    ] {
        for wall in walls {
            let angle = Angle::native_exact_with_work(unit, wall, work)?;
            if !p
                .compare_angles_with_work(&turns(-limit), &angle, work)?
                .is_lt()
                || !p
                    .compare_angles_with_work(&angle, &turns(limit), work)?
                    .is_lt()
            {
                return Ok(false);
            }
        }
    }
    // The retained source-angle constructor intentionally anchors a stored
    // pole spelling. It must not anchor a rational affine wall to that pole.
    let pole = frame.pole();
    if y.into_iter().any(|wall| {
        *wall == ExactRational::from_f64(pole) || *wall == ExactRational::from_f64(-pole)
    }) {
        return Ok(false);
    }
    let width = x[1].try_subtract_with_work(x[0], work)?;
    let width = Angle::native_exact_with_work(frame.longitude().unit(), &width, work)?;
    Ok(p.compare_angles_with_work(&width, &turns(2.), work)?
        .is_lt())
}

/// A longitude wall in the current ordered angular sheet.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LongitudeWall {
    West,
    East,
}

impl LongitudeWall {
    const ORDERED: [Self; 2] = [Self::West, Self::East];

    const fn select<T: Copy>(self, [west, east]: [T; 2]) -> T {
        match self {
            Self::West => west,
            Self::East => east,
        }
    }

    const fn reverse(self) -> Self {
        match self {
            Self::West => Self::East,
            Self::East => Self::West,
        }
    }
}

/// Physically ordered rational-cell walls. The same ownership predicate
/// serves a retained event and every ray inspected by a directed sweep.
struct ExactCellSides<'a> {
    meridians: Option<[&'a OriginalDirection; 2]>,
    parallels: Option<&'a [OriginalDirection; 2]>,
    longitude_closed: [bool; 2],
    latitude_closed: [bool; 2],
    cut: Option<(LongitudeWall, bool)>,
}

impl ExactCellSides<'_> {
    /// Returns ordinary owned membership and a separately owned cut ray.
    fn membership(
        &self,
        p: &Predicates,
        ray: &WallDirection,
        work: &mut impl Work,
    ) -> Result<(bool, bool)> {
        let sides = if let Some(meridians) = self.meridians {
            let Some(sides) = p.wall_longitude_band_with_work(ray, meridians, work)? else {
                return Ok((false, false));
            };
            if sides
                .into_iter()
                .zip(self.longitude_closed)
                .zip(LongitudeWall::ORDERED)
                .any(|((touch, closed), wall)| {
                    touch && !closed && self.cut.is_none_or(|(cut, _)| wall != cut)
                })
            {
                return Ok((false, false));
            }
            sides
        } else {
            [false; 2]
        };
        if let Some([south, north]) = self.parallels {
            let signs = [
                p.wall_latitude_sign_with_work(ray, south.site().latitude(), work)?,
                p.wall_latitude_sign_with_work(ray, north.site().latitude(), work)?,
            ];
            if signs
                .into_iter()
                .zip([ExactSign::Positive, ExactSign::Negative])
                .zip(self.latitude_closed)
                .any(|((sign, inside), closed)| {
                    sign != inside && !(sign == ExactSign::Zero && closed)
                })
            {
                return Ok((false, false));
            }
        }
        Ok((
            !self.cut.is_some_and(|(wall, _)| wall.select(sides)),
            self.cut
                .is_some_and(|(wall, owns)| owns && wall.select(sides)),
        ))
    }
}

impl Lattice {
    /// A rounded proposal may land on either side of an exact affine tie.
    /// Only the original ray and the owned rational walls certify an image.
    pub(in crate::geometry::topology::spherical) fn open_event_longitude_image(
        &self,
        p: &Predicates,
        event: Direction<'_>,
        lift: [f64; 2],
        site: Point,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        if self.held_event_cell(p, event, lift, site, work)? == EventCell::Certified {
            return Ok(Some(site));
        }
        for increasing in [false, true] {
            let Some(x) =
                self.x
                    .grid
                    .axis_neighbor_with_work(self.x.index, site.x, increasing, work)?
            else {
                continue;
            };
            let image = site.with_xy_raw(x, site.y);
            if self.held_event_cell(p, event, lift, image, work)? == EventCell::Certified {
                return Ok(Some(image));
            }
        }
        Ok(None)
    }

    /// Prove a single original event against the same exact open affine
    /// walls as a visit. The short common lift is supplied by its original
    /// incident carriers, not by the rounded event nomination.
    pub(in crate::geometry::topology::spherical) fn held_event_cell(
        &self,
        p: &Predicates,
        event: Direction<'_>,
        [west, east]: [f64; 2],
        site: Point,
        work: &mut impl Work,
    ) -> Result<EventCell> {
        if west > east
            || !open_native_sites(self.frame, &[point(west, 0.), point(east, 0.)], work)?
            || !open_native_sites(self.frame, &[site], work)?
            || event.enclosure().into_iter().all(Interval::contains_zero)
        {
            return Ok(EventCell::Unresolved);
        }
        let (Some(mut x), Some(mut y)) = (
            self.x
                .grid
                .literal_axis_walls_with_work(self.x.index, site.x, work)?,
            self.y
                .grid
                .literal_axis_walls_with_work(self.y.index, site.y, work)?,
        ) else {
            return Ok(EventCell::Excluded);
        };
        if !held_open_walls(
            p,
            self.frame,
            x.each_ref().map(|w| &w.value),
            y.each_ref().map(|w| &w.value),
            work,
        )? {
            return Ok(EventCell::Unresolved);
        }
        if self.frame.longitude_orientation_sign() < 0. {
            x.swap(0, 1);
        }
        if self.frame.latitude_orientation_sign() < 0. {
            y.swap(0, 1);
        }
        let zero = ExactRational::zero();
        let west = p.native_wall_direction_with_work(self.frame, [&x[0].value, &zero], work)?;
        let east = p.native_wall_direction_with_work(self.frame, [&x[1].value, &zero], work)?;
        let parallels = [
            p.native_wall_direction_with_work(self.frame, [&zero, &y[0].value], work)?,
            p.native_wall_direction_with_work(self.frame, [&zero, &y[1].value], work)?,
        ];
        let sides = ExactCellSides {
            meridians: Some([&west, &east]),
            parallels: Some(&parallels),
            longitude_closed: x.map(|wall| wall.closed),
            latitude_closed: y.map(|wall| wall.closed),
            cut: None,
        };
        work.charge_into_error(1)?;
        let ray = p.wall_direction(event)?;
        Ok(if sides.membership(p, &ray, work)?.0 {
            EventCell::Certified
        } else {
            EventCell::Excluded
        })
    }
}

impl Carrier {
    /// Prove that all visits to a longitude column lie strictly above (or
    /// below) the limiting row's outer wall. Include both longitude ties:
    /// this is a bound on the entire eligible source, not a visit nomination.
    pub(in crate::geometry::topology::spherical) fn column_visits_beyond_row(
        &self,
        grid: &Lattice,
        site: Point,
        above: bool,
        work: &mut impl Work,
    ) -> Result<bool> {
        if self.frame != grid.frame || self.wraps() || !self.exact_short_lift() {
            return Ok(false);
        }
        let (Some(x), Some(y)) = (
            grid.x.grid.literal_axis_walls_with_work(0, site.x, work)?,
            grid.y.grid.literal_axis_walls_with_work(1, site.y, work)?,
        ) else {
            return Ok(false);
        };
        let [lower, upper] = &y;
        let y = if above { &upper.value } else { &lower.value };
        let p = Predicates::new()?;
        if !held_open_walls(
            &p,
            self.frame,
            x.each_ref().map(|w| &w.value),
            [&ExactRational::zero(), y],
            work,
        )? {
            return Ok(false);
        }
        let zero = ExactRational::zero();
        let mut walls = [
            p.native_wall_direction_with_work(self.frame, [&x[0].value, &zero], work)?,
            p.native_wall_direction_with_work(self.frame, [&x[1].value, &zero], work)?,
        ];
        if self.frame.longitude_orientation_sign() < 0. {
            walls.reverse();
        }
        let parallel = p.native_wall_direction_with_work(self.frame, [&zero, y], work)?;
        let latitude = parallel.site().latitude();
        let [a, b] = self.endpoints;
        let a = p.original_with_work(self.frame, a, work)?;
        let b = p.original_with_work(self.frame, b, work)?;
        let arc = [&a, &b].map(Direction::Original);
        let in_band = |ray: &WallDirection, work: &mut _| {
            p.wall_longitude_band_with_work(ray, [&walls[0], &walls[1]], work)
        };
        let Some(crossings) = p.parallel_wall_contacts_with_work(arc, latitude, work)? else {
            return Ok(false);
        };
        for (ray, _) in crossings {
            if in_band(&ray, work)?.is_some() {
                return Ok(false);
            }
        }
        let positive = above == (self.frame.latitude_orientation_sign() > 0.);
        let expected = if positive {
            ExactSign::Positive
        } else {
            ExactSign::Negative
        };
        for end in arc {
            let ray = p.wall_direction(end)?;
            if in_band(&ray, work)?.is_some()
                && p.wall_latitude_sign_with_work(&ray, latitude, work)? != expected
            {
                return Ok(false);
            }
        }
        for wall in &walls {
            let Some(contacts) = p.meridian_wall_contacts_with_work(arc, wall, work)? else {
                return Ok(false);
            };
            for (ray, _) in contacts {
                if p.wall_latitude_sign_with_work(&ray, latitude, work)? != expected {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Sample a mandatory native knot at its latitude on a fixed original
    /// meridian. The original ray must lie strictly inside the supplied
    /// directed bracket and forward to the exact requested literal. A
    /// refusal is not a proof that the rest of the inverse cell is empty.
    pub(in crate::geometry::topology::spherical) fn meridian_knot_sample(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactStation>> {
        let Some(x) = self.fixed_meridian() else {
            return Ok(None);
        };
        if self.frame != grid.frame || !grid.ordinary_area_pin(site) {
            return Ok(None);
        }
        let point = Point::new_raw_xy(x, site.y);
        let latitude = self.endpoints.map(|p| p.y);
        if !(latitude[0].min(latitude[1]) < point.y
            && point.y < latitude[0].max(latitude[1])
            && crate::geometry::same_point(grid.snap(point, work)?, site))
        {
            return Ok(None);
        }
        self.exact_carrier_knot(point, bounds, work)
    }

    /// Sample a forced equatorial drawing knot on its original carrier.
    /// A displaced carrier must supply an exact meridian contact inside
    /// the live source bracket and the owned latitude row.
    pub(in crate::geometry::topology::spherical) fn equatorial_knot_sample(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactStation>> {
        if self.frame != grid.frame || site.y != 0. || !grid.ordinary_area_pin(site) {
            return Ok(None);
        }
        if self.open_equator() {
            return self.exact_carrier_knot(site, bounds, work);
        }
        if !self.exact_short_lift() || self.wraps() || !native_window_axes(self.frame) {
            return Ok(None);
        }
        let p = Predicates::new()?;
        let [a, b] = self.endpoints;
        let a = p.original_with_work(self.frame, a, work)?;
        let b = p.original_with_work(self.frame, b, work)?;
        let arc = [&a, &b].map(Direction::Original);
        let zero = ExactRational::zero();
        let meridian = p.native_wall_direction_with_work(
            self.frame,
            [&ExactRational::from_f64(site.x), &zero],
            work,
        )?;
        let Some(contacts) = p.meridian_wall_contacts_with_work(arc, &meridian, work)? else {
            return Ok(None);
        };
        let [(ray, _)] = contacts.as_slice() else {
            return Ok(None);
        };
        let Some(walls) = grid.y.grid.literal_axis_walls_with_work(1, site.y, work)? else {
            return Ok(None);
        };
        let expected = if self.frame.latitude_orientation_sign() > 0. {
            [ExactSign::Positive, ExactSign::Negative]
        } else {
            [ExactSign::Negative, ExactSign::Positive]
        };
        for (wall, inside) in walls.iter().zip(expected) {
            let parallel =
                p.native_wall_direction_with_work(self.frame, [&zero, &wall.value], work)?;
            let sign = p.wall_latitude_sign_with_work(ray, parallel.site().latitude(), work)?;
            if sign != inside && !(sign == ExactSign::Zero && wall.closed) {
                return Ok(None);
            }
        }
        let [lo, hi] = bounds;
        let lo = lo.retain(&p, arc, work)?;
        let hi = hi.retain(&p, arc, work)?;
        if !p.wall_order_with_work(arc[0], &lo, ray, work)?.is_lt()
            || !p.wall_order_with_work(arc[0], ray, &hi, work)?.is_lt()
        {
            return Ok(None);
        }
        Ok(Some(certify(&p, arc, ray, work)?))
    }

    fn exact_carrier_knot(
        &self,
        point: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactStation>> {
        let p = Predicates::new()?;
        let [a, b] = self.endpoints;
        let [a, b] = [
            p.original_with_work(self.frame, a, work)?,
            p.original_with_work(self.frame, b, work)?,
        ];
        let arc = [&a, &b].map(Direction::Original);
        let original = p.original_with_work(self.frame, point, work)?;
        let ray = p.wall_direction(Direction::Original(&original))?;
        let [lo, hi] = bounds;
        let lo = lo.retain(&p, arc, work)?;
        let hi = hi.retain(&p, arc, work)?;
        if !p.wall_order_with_work(arc[0], &lo, &ray, work)?.is_lt()
            || !p.wall_order_with_work(arc[0], &ray, &hi, work)?.is_lt()
        {
            return Ok(None);
        }
        Ok(Some(certify(&p, arc, &ray, work)?))
    }

    pub(in crate::geometry::topology::spherical) fn exact_visit(
        &self,
        grid: &Lattice,
        site: Point,
        range: [f64; 2],
        work: &mut impl Work,
    ) -> Result<Visit> {
        self.exact_visit_between(grid, site, range.map(VisitLimit::Probe), work)
    }

    pub(in crate::geometry::topology::spherical) fn exact_visit_between(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Visit> {
        Ok(
            match self.exact_components(grid, site, bounds, true, work)? {
                Some(mut visits) if !visits.is_empty() => {
                    Visit::Exact(visits.pop().expect("first-only sweep"))
                },
                Some(_) => Visit::Excluded,
                None => Visit::Unresolved,
            },
        )
    }

    /// Find one owned visit strictly inside a live source interval, using
    /// the same signed fibre and cut rules as exact retry enumeration.
    pub(in crate::geometry::topology::spherical) fn exact_interior_visit(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Visit> {
        Ok(self
            .sweep_components(grid, site, bounds, true, true, work)?
            .map_or(Visit::Unresolved, |mut components| {
                components.pop().map_or(Visit::Excluded, Visit::Exact)
            }))
    }

    /// On this short lift, both native coordinates vary monotonically and the
    /// literal's affine walls are interior to the ordinary chart. This proves
    /// neither that a given ray owns the cell nor that two rays are ordered.
    pub(in crate::geometry::topology::spherical) fn monotone_cell_walls(
        &self,
        grid: &Lattice,
        site: Point,
        work: &mut impl Work,
    ) -> Result<Option<[[CellWall; 2]; 2]>> {
        if self.frame != GeographicFrame::crs84()
            || self.frame != grid.frame
            || self.wraps()
            || self.frame.is_literal_seam(site.x)
            || !self.exact_short_lift()
        {
            return Ok(None);
        }
        work.charge_into_error(1)?;
        // On the open equator latitude is constant, so a zero derivative
        // is known, not inconclusive.
        if !self.open_equator() {
            // On r(t) = (1-t)a + tb, latitude is atan(z / |xy|).
            // The derivative numerator z'|xy|² - z(xy·xy') is affine in t.
            // Strict matching signs in the outward endpoint boxes exclude a turn.
            let [a, b] = self.direction;
            let dot = |a: [Interval; 3], b: [Interval; 3]| a[0].mul(b[0]).add(a[1].mul(b[1]));
            let xy = dot(a, b);
            let lo = b[2].mul(dot(a, a)).sub(a[2].mul(xy));
            let hi = b[2].mul(xy).sub(a[2].mul(dot(b, b)));
            if !(lo.lower() > 0. && hi.lower() > 0. || lo.upper() < 0. && hi.upper() < 0.) {
                return Ok(None);
            }
        }
        let (Some(x), Some(y)) = (
            grid.x.grid.literal_axis_walls_with_work(0, site.x, work)?,
            grid.y.grid.literal_axis_walls_with_work(1, site.y, work)?,
        ) else {
            return Ok(None);
        };
        for (pair, axis) in [(&x, &grid.x), (&y, &grid.y)] {
            let [lower, upper] = pair;
            let [min, max] = axis.domain;
            for (wall, limit, inward) in [
                (lower, min, std::cmp::Ordering::Greater),
                (upper, max, std::cmp::Ordering::Less),
            ] {
                let order = wall
                    .value
                    .try_cmp_with_work(&ExactRational::from_f64(limit), work)?;
                if order != inward {
                    return Ok(None);
                }
            }
        }
        if !x[1]
            .value
            .try_subtract_with_work(&x[0].value, work)?
            .try_cmp_with_work(&ExactRational::from_f64(180.), work)?
            .is_lt()
        {
            return Ok(None);
        }
        Ok(Some([x, y]))
    }

    /// Certify a bounded interval without isolating wall crossings or sampling
    /// its field clock. False leaves the full sweep authoritative.
    pub(in crate::geometry::topology::spherical) fn monotone_interval_owned(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let Some([x, y]) = self.monotone_cell_walls(grid, site, work)? else {
            return Ok(false);
        };
        let p = Predicates::new()?;
        let zero = ExactRational::zero();
        let [a, b] = self.endpoints;
        let a = p.original_with_work(self.frame, a, work)?;
        let b = p.original_with_work(self.frame, b, work)?;
        let arc = [&a, &b].map(Direction::Original);
        let west = p.native_wall_direction_with_work(self.frame, [&x[0].value, &zero], work)?;
        let east = p.native_wall_direction_with_work(self.frame, [&x[1].value, &zero], work)?;
        let parallels = [
            p.native_wall_direction_with_work(self.frame, [&zero, &y[0].value], work)?,
            p.native_wall_direction_with_work(self.frame, [&zero, &y[1].value], work)?,
        ];
        let sides = ExactCellSides {
            meridians: Some([&west, &east]),
            parallels: Some(&parallels),
            longitude_closed: x.map(|w| w.closed),
            latitude_closed: y.map(|w| w.closed),
            cut: None,
        };
        // Longitude is monotone on the admitted minor-arc lift. Together
        // with monotone latitude, exact ownership at each ordered bound
        // proves ownership everywhere, including any owned wall equality.
        let [lo, hi] = bounds;
        let lo = lo.retain(&p, arc, work)?;
        let hi = hi.retain(&p, arc, work)?;
        Ok(!p.wall_order_with_work(arc[0], &lo, &hi, work)?.is_gt()
            && sides.membership(&p, &lo, work)?.0
            && sides.membership(&p, &hi, work)?.0)
    }

    /// Enumerate one deterministic representative for each connected visit.
    /// Equal wall roots are one position. An open root separates the gaps on
    /// either side; an owned root joins them. Exact order survives reversal.
    pub(in crate::geometry::topology::spherical) fn exact_components(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        first_only: bool,
        work: &mut impl Work,
    ) -> Result<Option<Vec<ExactStation>>> {
        if self.wraps() && !self.frame.is_literal_seam(site.x) {
            // A closed trial probe is part of cheap nomination. Ordinary
            // wrapped fibres are settled by ExactVisits on live bounds.
            return Ok(None);
        }
        self.sweep_components(grid, site, bounds, first_only, false, work)
    }

    // CRS84 owns the signed cut. On held axes only the open lift can
    // enter; the sweep separately certifies the actual affine walls.
    pub(in crate::geometry::topology::spherical) fn exact_short_lift(&self) -> bool {
        (!self.wraps() || self.frame == GeographicFrame::crs84())
            && self.pole_end().is_none()
            && self.through_pole().is_none()
            && self.fixed_meridian().is_none()
            && (!self.endpoints.iter().all(|p| p.y == 0.) || self.open_equator())
    }

    /// Optional seam components are clipped strictly to live source bounds.
    pub(in crate::geometry::topology::spherical) fn exact_seam_visits(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        work: &mut impl Work,
    ) -> Result<Option<Vec<ExactStation>>> {
        if !self.frame.is_literal_seam(site.x) {
            return Ok(None);
        }
        self.sweep_components(grid, site, bounds, false, true, work)
    }

    fn sweep_components<W: Work>(
        &self,
        grid: &Lattice,
        site: Point,
        bounds: [VisitLimit<'_>; 2],
        first_only: bool,
        interior: bool,
        work: &mut W,
    ) -> Result<Option<Vec<ExactStation>>> {
        let seam = self.frame.is_literal_seam(site.x);
        if !self.exact_short_lift() || seam && !self.wraps() {
            return Ok(None);
        }
        let walls = |axis: &Axis, literal, work: &mut _| {
            axis.grid
                .literal_axis_walls_with_work(axis.index, literal, work)
        };
        let held = !native_window_axes(self.frame);
        let x_domain = grid.x.domain.map(ExactRational::from_f64);
        let y_domain = grid.y.domain.map(ExactRational::from_f64);
        let equatorial = self.open_equator();
        if equatorial
            && !same_topological_coordinate(
                grid.y
                    .grid
                    .axis_literal_with_work(1, &ExactRational::zero(), work)?,
                site.y,
            )
        {
            return Ok(Some(Vec::new()));
        }
        let Some(mut y) = walls(&grid.y, site.y, work)? else {
            return Ok(Some(Vec::new()));
        };
        let mut cut = None;
        let mut x = if seam {
            if held {
                return Ok(None);
            }
            if !grid.has_signed_seam_slots(site.y, work)? {
                return Ok(None);
            }
            let half = self.frame.longitude().half_period();
            let (Some([west, _]), Some([_, east])) =
                (walls(&grid.x, half, work)?, walls(&grid.x, -half, work)?)
            else {
                return Ok(None);
            };
            // On the two existing closed sheets the physical seam is owned
            // by both actual spellings. With the same latitude fibre, the
            // union changes membership only at its two outer meridians or a
            // latitude wall. No separate sweep or station at the cut.
            if !west.value.try_cmp_with_work(&x_domain[1], work)?.is_lt()
                || !east.value.try_cmp_with_work(&x_domain[0], work)?.is_gt()
            {
                return Ok(None);
            }
            [west, east]
        } else {
            let Some(mut x) = walls(&grid.x, site.x, work)? else {
                return Ok(Some(Vec::new()));
            };
            for (side, (wall, domain)) in LongitudeWall::ORDERED
                .into_iter()
                .zip(x.iter_mut().zip(&x_domain))
                .filter(|_| !held)
            {
                let order = wall.value.try_cmp_with_work(domain, work)?;
                let inside = side.select([order.is_gt(), order.is_lt()]);
                if inside {
                    continue;
                }
                // An ordinary literal belongs to only one open signed sheet.
                // At the physical cut the distinct ordinary spellings have
                // no automatic node quotient. Retain whether the original
                // affine cell would own that ray on its closed spelling.
                if !self.wraps() || side.select([site.x >= 0., site.x <= 0.]) {
                    return Ok(None);
                }
                cut = Some((side, !order.is_eq() || wall.closed));
                wall.value = domain.try_clone_with_work(work)?;
                wall.closed = false;
            }
            x
        };
        let p = Predicates::new()?;
        if held {
            if !held_open_walls(
                &p,
                self.frame,
                x.each_ref().map(|w| &w.value),
                y.each_ref().map(|w| &w.value),
                work,
            )? {
                return Ok(None);
            }
        } else {
            for w in &y {
                if !equatorial
                    && (!w.value.try_cmp_with_work(&y_domain[0], work)?.is_gt()
                        || !w.value.try_cmp_with_work(&y_domain[1], work)?.is_lt())
                {
                    return Ok(None);
                }
            }
            let width = x[1].value.try_subtract_with_work(&x[0].value, work)?;
            let width = if seam {
                width.try_add_with_work(
                    &x_domain[1].try_subtract_with_work(&x_domain[0], work)?,
                    work,
                )?
            } else {
                width
            };
            if !width
                .try_cmp_with_work(
                    &ExactRational::from_f64(self.frame.longitude().half_period()),
                    work,
                )?
                .is_lt()
            {
                return Ok(None);
            }
        }
        // On a nonwrapping, nonpolar short arc, native longitude stays
        // between its endpoints. Strict affine containment eliminates both
        // meridian root families and all subsequent longitude tests.
        let contained = if held && !self.wraps() && !seam {
            let [west, east] = self.longitude();
            ExactRational::from_f64(west)
                .try_cmp_with_work(&x[0].value, work)?
                .is_gt()
                && ExactRational::from_f64(east)
                    .try_cmp_with_work(&x[1].value, work)?
                    .is_lt()
        } else {
            false
        };
        if self.frame.longitude_orientation_sign() < 0. {
            x.swap(0, 1);
            cut = cut.map(|(side, owns)| (side.reverse(), owns));
        }
        if self.frame.latitude_orientation_sign() < 0. {
            y.swap(0, 1);
        }
        let [a, b] = self.endpoints;
        let [a, b] = [
            p.original_with_work(self.frame, a, work)?,
            p.original_with_work(self.frame, b, work)?,
        ];
        let arc = [&a, &b].map(Direction::Original);
        let zero = ExactRational::zero();
        let mut wall_dir =
            |lon, lat| p.native_wall_direction_with_work(self.frame, [lon, lat], work);
        let meridians = if contained {
            None
        } else {
            Some([wall_dir(&x[0].value, &zero)?, wall_dir(&x[1].value, &zero)?])
        };
        // The equator has no latitude roots to isolate; the exact affine
        // row above already resolved even a coincident owned latitude wall.
        let parallels = if equatorial {
            None
        } else {
            Some([wall_dir(&zero, &y[0].value)?, wall_dir(&zero, &y[1].value)?])
        };
        let sides = ExactCellSides {
            meridians: meridians.as_ref().map(|[west, east]| [west, east]),
            parallels: parallels.as_ref(),
            longitude_closed: x.map(|wall| wall.closed),
            latitude_closed: y.map(|wall| wall.closed),
            cut,
        };
        let [lo, hi] = bounds;
        let same_probe = matches!((lo, hi), (VisitLimit::Probe(a), VisitLimit::Probe(b)) if a.partial_cmp(&b).is_some_and(std::cmp::Ordering::is_eq));
        let lo = lo.retain(&p, arc, work)?;
        let singleton = |work: &mut W| -> Result<Option<Vec<ExactStation>>> {
            Ok(Some(if !interior && sides.membership(&p, &lo, work)?.0 {
                vec![certify(&p, arc, &lo, work)?]
            } else {
                Vec::new()
            }))
        };
        // Identical probes are the same original ray by construction; a
        // radical comparison against itself only spends the source budget.
        if held && same_probe {
            return singleton(work);
        }
        let hi = hi.retain(&p, arc, work)?;
        let order = p.wall_order_with_work(arc[0], &lo, &hi, work)?;
        if order.is_gt() {
            return Ok(None);
        }
        if held && order.is_eq() {
            return singleton(work);
        }
        let mut roots = vec![lo.clone()];
        let latitude_contacts = |wall: Option<&OriginalDirection>, work: &mut W| {
            wall.map_or_else(
                || Ok(Some(Vec::new())),
                |wall| p.parallel_wall_contacts_with_work(arc, wall.site().latitude(), work),
            )
        };
        let longitude_contacts = |wall: Option<&OriginalDirection>, work: &mut W| {
            wall.map_or_else(
                || Ok(Some(Vec::new())),
                |wall| p.meridian_wall_contacts_with_work(arc, wall, work),
            )
        };
        let [west, east] = meridians
            .as_ref()
            .map_or([None; 2], |[west, east]| [Some(west), Some(east)]);
        let [south, north] = parallels
            .as_ref()
            .map_or([None; 2], |[south, north]| [Some(south), Some(north)]);
        for family in [
            longitude_contacts(west, work)?,
            longitude_contacts(east, work)?,
            latitude_contacts(south, work)?,
            latitude_contacts(north, work)?,
        ] {
            let Some(family) = family else {
                return Ok(None);
            };
            for (root, _) in family {
                work.charge_into_error(1)?;
                if p.wall_order_with_work(arc[0], &lo, &root, work)?.is_lt()
                    && p.wall_order_with_work(arc[0], &root, &hi, work)?.is_lt()
                {
                    roots.push(root);
                }
            }
        }
        roots.push(hi);
        try_sort_by_with_work(&mut roots, work, |a, b, work| {
            p.wall_order_with_work(arc[0], a, b, work)
        })?;
        // Coalesce coincident walls (including the two sides of a corner)
        // before walking visits; a zero-length gap is not a component.
        let mut distinct = Vec::with_capacity(roots.len());
        for root in roots {
            if let Some(previous) = distinct.last()
                && p.wall_order_with_work(arc[0], previous, &root, work)?
                    .is_eq()
            {
                continue;
            }
            work.charge_into_error(1)?;
            distinct.push(root);
        }
        let mut visits = Vec::new();
        let mut previous_gap = false;
        for (i, root) in distinct.iter().enumerate() {
            let following = i.wrapping_add(1);
            let admitted = !interior || (i > 0 && following < distinct.len());
            let (owned, cut_only) = if admitted {
                sides.membership(&p, root, work)?
            } else {
                (false, false)
            };
            let preceding_inside = previous_gap;
            if owned && !previous_gap {
                visits.push(certify(&p, arc, root, work)?);
                if first_only {
                    return Ok(Some(visits));
                }
            }
            let Some(next) = distinct.get(following) else {
                if cut_only && !preceding_inside {
                    return Ok(None);
                }
                break;
            };
            let mut lower = ExactRational::zero();
            let mut upper = ExactRational::one();
            previous_gap = loop {
                work.charge_into_error(1)?;
                let mid = lower.try_midpoint_with_work(&upper, work)?;
                if p.wall_compare_probe_with_work(arc, root, &mid, work)? != ExactSign::Negative {
                    lower = mid;
                } else if p.wall_compare_probe_with_work(arc, next, &mid, work)?
                    != ExactSign::Positive
                {
                    upper = mid;
                } else {
                    let ray = p.wall_carrier_probe_with_work(arc, &mid, work)?;
                    let (inside, _) = sides.membership(&p, &ray, work)?;
                    if inside && !owned {
                        visits.push(certify(&p, arc, &ray, work)?);
                        if first_only {
                            return Ok(Some(visits));
                        }
                    }
                    break inside;
                }
            };
            if cut_only && !preceding_inside && !previous_gap {
                return Ok(None);
            }
        }
        Ok(Some(visits))
    }
}

/// A charged cursor over literal fibres of one exact source interval.
pub(in crate::geometry::topology::spherical) struct ExactVisits {
    bounds: Option<[WallDirection; 2]>,
    slots: Option<ArcSlots>,
    unsupported: bool,
    seam_latitudes: std::collections::BTreeSet<u64>,
}

pub(in crate::geometry::topology::spherical) enum ExactVisitStep {
    Components(Point, Vec<ExactStation>),
    Complete,
    Unsupported,
}

impl ExactVisits {
    pub(in crate::geometry::topology::spherical) fn new(
        carrier: &Carrier,
        grid: &Lattice,
        bounds: [VisitLimit<'_>; 2],
        focus: Point,
        work: &mut impl Work,
    ) -> Result<Self> {
        // A probe is already an original projective ray. An event or wall
        // uses the full conservative hull, never its rounded field clock.
        let [lo, hi] = bounds;
        let clock = [
            if let VisitLimit::Probe(t) = lo { t } else { 0. },
            if let VisitLimit::Probe(t) = hi { t } else { 1. },
        ];
        // Wrapped carriers seed both signed longitude windows from the
        // original endpoints. A retained ray may conservatively keep its
        // entire sheet in the hull; the sweep clips it before any visit.
        let slots = if carrier.exact_short_lift() {
            Some(carrier.arc_slots(grid, focus, clock, work)?)
        } else {
            None
        };
        let retained = if slots.is_some() {
            let p = Predicates::new()?;
            let [a, b] = carrier.endpoints;
            let a = p.original_with_work(carrier.frame, a, work)?;
            let b = p.original_with_work(carrier.frame, b, work)?;
            let arc = [&a, &b].map(Direction::Original);
            Some([lo.retain(&p, arc, work)?, hi.retain(&p, arc, work)?])
        } else {
            None
        };
        let unsupported = slots.is_none();
        Ok(Self {
            bounds: retained,
            slots,
            unsupported,
            seam_latitudes: std::collections::BTreeSet::new(),
        })
    }

    pub(in crate::geometry::topology::spherical) fn next(
        &mut self,
        carrier: &Carrier,
        grid: &Lattice,
        mut eligible: impl FnMut(Point) -> bool,
        work: &mut impl Work,
    ) -> Result<ExactVisitStep> {
        while let Some(slots) = &mut self.slots {
            match slots.next(carrier, grid, work)? {
                SlotStep::Literal(mut site) => {
                    let seam = carrier.wraps() && carrier.frame.is_literal_seam(site.x);
                    if seam {
                        // The canonical key does not prove either spelling
                        // exists. The wall sweep checks both before settling it.
                        site = carrier
                            .frame
                            .canonical_computed_point(site)
                            .map_err(|error| {
                                crate::geometry::GeometryErrorKind::message(error.to_string())
                            })?;
                    }
                    if !eligible(site) {
                        continue;
                    }
                    if seam {
                        charge_lookup(self.seam_latitudes.len(), work)?;
                        let latitude = topology_coordinate_bits(site.y);
                        if !self.seam_latitudes.insert(latitude) {
                            continue;
                        }
                    }

                    let limits = self
                        .bounds
                        .as_ref()
                        .expect("active source interval")
                        .each_ref()
                        .map(VisitLimit::Retained);
                    match carrier.sweep_components(grid, site, limits, false, true, work)? {
                        Some(components) if !components.is_empty() => {
                            return Ok(ExactVisitStep::Components(site, components));
                        },
                        Some(_) => {},
                        None => self.unsupported = true,
                    }
                },
                SlotStep::Yield => {},
                SlotStep::Unresolved => {
                    self.unsupported = true;
                    self.slots = None;
                },
                SlotStep::Exhausted => self.slots = None,
            }
        }
        Ok(if self.unsupported {
            ExactVisitStep::Unsupported
        } else {
            ExactVisitStep::Complete
        })
    }
}

impl Carrier {
    /// Retain a settled original event without choosing a new inverse visit.
    /// The caller owns incidence and the event's position on this carrier.
    pub(in crate::geometry::topology::spherical) fn original_station(
        &self,
        ray: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<ExactStation> {
        let p = Predicates::new()?;
        let [first, last] = self.endpoints;
        let first = p.original_with_work(self.frame, first, work)?;
        let last = p.original_with_work(self.frame, last, work)?;
        let ray = p.wall_direction(ray)?;
        certify(&p, [&first, &last].map(Direction::Original), &ray, work)
    }

    /// Lift an already certified dyadic visit onto the exact comparison scale.
    pub(in crate::geometry::topology::spherical) fn exact_probe(
        &self,
        t: f64,
        fraction: f64,
        work: &mut impl Work,
    ) -> Result<ExactStation> {
        let p = Predicates::new()?;
        let [a, b] = self.endpoints;
        let a = p.original_with_work(self.frame, a, work)?;
        let b = p.original_with_work(self.frame, b, work)?;
        let ray = p.wall_carrier_probe_with_work(
            [&a, &b].map(Direction::Original),
            &ExactRational::from_f64(t),
            work,
        )?;
        Ok(ExactStation {
            ray: Arc::new(ray),
            fraction,
        })
    }

    /// Reproject an already certified ray on another occurrence of the same
    /// original atom. The caller proves common support and checks the receiving
    /// directed interval; the inverse cell is a property of the ray itself.
    pub(in crate::geometry::topology::spherical) fn shared_station(
        &self,
        original: &ExactStation,
        work: &mut impl Work,
    ) -> Result<ExactStation> {
        let p = Predicates::new()?;
        let [first, last] = self.endpoints;
        let first = p.original_with_work(self.frame, first, work)?;
        let last = p.original_with_work(self.frame, last, work)?;
        let fraction = p.wall_angular_fraction_with_work(
            [&first, &last].map(Direction::Original),
            &original.ray,
            work,
        )?;
        Ok(ExactStation {
            ray: std::sync::Arc::clone(&original.ray),
            fraction,
        })
    }

    pub(in crate::geometry::topology::spherical) fn wall_to_wall(
        &self,
        a: &ExactStation,
        b: &ExactStation,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        let p = Predicates::new()?;
        let start = p.original_with_work(self.frame, self.endpoints[0], work)?;
        p.wall_order_with_work(Direction::Original(&start), &a.ray, &b.ray, work)
    }

    pub(in crate::geometry::topology::spherical) fn wall_to_probe(
        &self,
        a: &ExactStation,
        t: f64,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        let p = Predicates::new()?;
        let [first, last] = self.endpoints;
        let first = p.original_with_work(self.frame, first, work)?;
        let last = p.original_with_work(self.frame, last, work)?;
        let span = [&first, &last].map(Direction::Original);
        Ok(
            match p.wall_compare_probe_with_work(span, &a.ray, &ExactRational::from_f64(t), work)? {
                ExactSign::Negative => Ordering::Less,
                ExactSign::Zero => Ordering::Equal,
                ExactSign::Positive => Ordering::Greater,
            },
        )
    }

    pub(in crate::geometry::topology::spherical) fn wall_to_direction(
        &self,
        a: &ExactStation,
        b: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        let p = Predicates::new()?;
        let start = p.original_with_work(self.frame, self.endpoints[0], work)?;
        work.charge_into_error(1)?;
        let b = p.wall_direction(b)?;
        p.wall_order_with_work(Direction::Original(&start), &a.ray, &b, work)
    }
}

fn certify(
    p: &Predicates,
    arc: [Direction<'_>; 2],
    ray: &WallDirection,
    work: &mut impl Work,
) -> Result<ExactStation> {
    work.charge_into_error(1)?;
    let fraction = p.wall_angular_fraction_with_work(arc, ray, work)?;
    Ok(ExactStation {
        ray: Arc::new(ray.clone()),
        fraction,
    })
}

#[test]
fn exact_itinerary_keeps_ordered_repeats_and_owned_wall_ties() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((140., 10.), (0., 0.)).unwrap();
    let point = Point::new_raw_xy;
    let mut work = GridWork::new("exact visit order", 1_000_000);
    for ends in [[point(-60., 30.), point(60., 30.)], [
        point(60., 30.),
        point(-60., 30.),
    ]] {
        let carrier = Carrier::in_frame(frame, ends, &mut work).unwrap().unwrap();
        let predicates = Predicates::new().unwrap();
        let a = predicates
            .original_with_work(frame, ends[0], &mut work)
            .unwrap();
        let b = predicates
            .original_with_work(frame, ends[1], &mut work)
            .unwrap();
        let bounds = [&a, &b].map(|ray| VisitLimit::Direction(Direction::Original(ray)));
        let mut cursor =
            ExactVisits::new(&carrier, &grid, bounds, point(0., 40.), &mut work).unwrap();
        let mut choices = Vec::new();
        loop {
            match cursor.next(&carrier, &grid, |_| true, &mut work).unwrap() {
                ExactVisitStep::Components(site, stations) => {
                    choices.extend(stations.into_iter().map(|station| (site, station)));
                },
                ExactVisitStep::Complete => break,
                ExactVisitStep::Unsupported => panic!("expected complete short-lift domain"),
            }
        }
        try_sort_by_with_work(&mut choices, &mut work, |a, b, w| {
            carrier.wall_to_wall(&a.1, &b.1, w)
        })
        .unwrap();
        let word = choices.iter().map(|(p, _)| (p.x, p.y)).collect::<Vec<_>>();
        assert_eq!(word, [
            (0., 30.),
            (0., 40.),
            (0., 50.),
            (0., 40.),
            (0., 30.)
        ]);
        let tied = Lattice::new((120., 10.), (60., 0.)).unwrap();
        let crest = VisitLimit::Direction(Direction::Half([&a, &b]));
        assert_eq!(
            carrier
                .exact_components(&tied, point(-60., 50.), [crest; 2], false, &mut work)
                .unwrap()
                .unwrap()
                .len(),
            1
        );
        assert!(
            carrier
                .exact_components(&tied, point(60., 50.), [crest; 2], false, &mut work)
                .unwrap()
                .unwrap()
                .is_empty()
        );
        let mut short = GridWork::new("exact visit order", 0);
        assert!(
            matches!(ExactVisits::new(&carrier,&grid,bounds,point(0.,40.),&mut short),Err(err) if matches!(err.kind(), crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. })))
        );
    }
}

#[test]
fn signed_seam_fibres_share_one_owned_physical_visit() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((10., 10.), (0., 0.)).unwrap();
    let one_spelling = Lattice::new((14., 10.), (180., 0.)).unwrap();
    let point = Point::new_raw_xy;
    for ends in [[point(170., 20.), point(-170., 20.)], [
        point(-170., 20.),
        point(170., 20.),
    ]] {
        let mut work = GridWork::new("signed seam fibre", 1_000_000);
        let carrier = Carrier::in_frame(frame, ends, &mut work).unwrap().unwrap();
        let p = Predicates::new().unwrap();
        let a = p.original_with_work(frame, ends[0], &mut work).unwrap();
        let b = p.original_with_work(frame, ends[1], &mut work).unwrap();
        let [lo, hi] = [&a, &b].map(|r| VisitLimit::Direction(Direction::Original(r)));
        let cut = VisitLimit::Direction(Direction::Half([&a, &b]));
        let [positive, negative] = [180., -180.].map(|x| {
            let site = point(x, 20.);
            let visits = carrier
                .sweep_components(&grid, site, [lo, hi], false, true, &mut work)
                .unwrap()
                .unwrap();
            assert_eq!(visits.len(), 1);
            assert_eq!(
                carrier
                    .sweep_components(&grid, site, [lo, cut], false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                carrier
                    .sweep_components(&grid, site, [cut, hi], false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .len(),
                1
            );
            assert!(
                carrier
                    .sweep_components(&grid, site, [cut; 2], false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                carrier
                    .exact_components(&grid, site, [cut; 2], false, &mut work)
                    .unwrap()
                    .unwrap()
                    .len(),
                1
            );
            assert!(
                carrier
                    .sweep_components(&grid, point(x, 30.), [lo, hi], false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .is_empty()
            );
            assert!(
                carrier
                    .sweep_components(&one_spelling, site, [lo, hi], false, true, &mut work)
                    .unwrap()
                    .is_none()
            );
            visits.into_iter().next().unwrap()
        });
        assert!(
            carrier
                .wall_to_wall(&positive, &negative, &mut work)
                .unwrap()
                .is_eq()
        );
        let mut short = GridWork::new("signed seam fibre", 0);
        assert!(
            matches!(carrier.sweep_components(&grid,point(180.,20.),[lo,hi],false,true,&mut short),Err(err) if matches!(err.kind(), crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::GeographicGridWorkLimit{ .. })))
        );
    }
}

#[test]
fn wrapped_exact_hull_distinguishes_completion_from_an_unowned_seam() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = GeographicFrame::crs84();
    let point = Point::new_raw_xy;
    let mut work = GridWork::new("wrapped hull completion", 1_000_000);
    let carrier = Carrier::in_frame(frame, [point(170., 20.), point(-170., 20.)], &mut work)
        .unwrap()
        .unwrap();
    let paired = Lattice::new((5., 10.), (0., 0.)).unwrap();
    let one_spelling = Lattice::new((14., 10.), (180., 0.)).unwrap();
    let bounds = [0., 1.].map(VisitLimit::Probe);
    for (grid, complete) in [(&paired, true), (&one_spelling, false)] {
        let mut visits =
            ExactVisits::new(&carrier, grid, bounds, point(180., 20.), &mut work).unwrap();
        loop {
            match visits.next(&carrier, grid, |_| true, &mut work).unwrap() {
                ExactVisitStep::Components(site, _) => {
                    assert_eq!(site.y, 20.);
                },
                ExactVisitStep::Complete => {
                    assert!(complete);
                    break;
                },
                ExactVisitStep::Unsupported => {
                    assert!(!complete);
                    break;
                },
            }
        }
    }
}

#[test]
fn cut_clipped_ordinary_cells_use_only_their_signed_source_side() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((7., 10.), (178., 0.)).unwrap();
    let point = Point::new_raw_xy;
    for reverse in [false, true] {
        let mut work = GridWork::new("clipped signed fibre", 1_000_000);
        let mut raw = [point(170., 20.), point(-170., 20.)];
        let mut literals = [point(178., 20.), point(-179., 20.)];
        if reverse {
            raw.reverse();
            literals.reverse();
        }
        let carrier = Carrier::in_frame(frame, raw, &mut work).unwrap().unwrap();
        let p = Predicates::new().unwrap();
        let a = p.original_with_work(frame, raw[0], &mut work).unwrap();
        let b = p.original_with_work(frame, raw[1], &mut work).unwrap();
        let cut = VisitLimit::Direction(Direction::Half([&a, &b]));
        let halves = [[VisitLimit::Direction(Direction::Original(&a)), cut], [
            cut,
            VisitLimit::Direction(Direction::Original(&b)),
        ]];
        for (site, opposite, bounds) in [
            (literals[0], literals[1], halves[0]),
            (literals[1], literals[0], halves[1]),
        ] {
            let visits = carrier
                .sweep_components(&grid, site, bounds, false, true, &mut work)
                .unwrap()
                .unwrap();
            assert_eq!(visits.len(), 1);
            assert!(
                carrier
                    .sweep_components(&grid, opposite, bounds, false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .is_empty()
            );
            assert!(
                carrier
                    .sweep_components(&grid, point(site.x, 30.), bounds, false, true, &mut work)
                    .unwrap()
                    .unwrap()
                    .is_empty()
            );
        }
        let mut cursor = ExactVisits::new(
            &carrier,
            &grid,
            [halves[0][0], halves[1][1]],
            literals[0],
            &mut work,
        )
        .unwrap();
        let mut clipped = 0;
        loop {
            match cursor.next(&carrier, &grid, |_| true, &mut work).unwrap() {
                ExactVisitStep::Components(site, _)
                    if literals
                        .iter()
                        .any(|p| crate::geometry::same_point(*p, site)) =>
                {
                    clipped += 1;
                },
                ExactVisitStep::Components(..) => {},
                ExactVisitStep::Complete => break,
                ExactVisitStep::Unsupported => panic!("proved signed interval was not complete"),
            }
        }
        assert_eq!(clipped, 2);
    }
    // At the equator the shifted latitude grid gives the closed tie to -5.
    // The negative longitude sheet approaches the cut only from y>0, so
    // its ordinary literal would own the lone cut ray, not an open visit.
    let mut work = GridWork::new("cut-only ordinary ray", 1_000_000);
    let grid = Lattice::new((7., 10.), (178., 5.)).unwrap();
    let carrier = Carrier::in_frame(frame, [point(170., -20.), point(-170., 20.)], &mut work)
        .unwrap()
        .unwrap();
    let site = point(-179., -5.);
    assert!(crate::geometry::same_point(
        grid.snap(point(-180., 0.), &mut work).unwrap(),
        site
    ));
    assert!(
        carrier
            .sweep_components(
                &grid,
                site,
                [0., 1.].map(VisitLimit::Probe),
                false,
                true,
                &mut work
            )
            .unwrap()
            .is_none()
    );
}

#[test]
fn column_band_exclusion_uses_the_clipped_original_arc() {
    use super::super::grid_recovery::GridWork;
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let mut work = GridWork::new("clipped original column band", 1_000_000);
    for east in [8., 6.] {
        let mut ends = [Point::new_raw_xy(5.3, 3.), Point::new_raw_xy(east, -3.)];
        for _ in 0..2 {
            let carrier = Carrier::in_frame(frame, ends, &mut work).unwrap().unwrap();
            assert_eq!(
                carrier
                    .column_visits_beyond_row(&grid, Point::new_raw_xy(5., 2.), true, &mut work)
                    .unwrap(),
                crate::geometry::same_topological_coordinate(east, 8.0)
            );
            ends.reverse();
        }
    }
}

impl crate::HeapSize for ExactStation {
    fn heap_bytes(&self) -> usize {
        self.ray.heap_bytes()
    }
}
