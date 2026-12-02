//! Certified source-cell visit nomination on retained spherical minor arcs.
//!
//! A positive result owns a source parameter, not a detour or field value. A
//! negative needs complete exclusion against outward quantizer cells. Work
//! refusal, degenerate lifts and unresolved boundary predicates are not negatives.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

mod exact_visits;
pub(super) use exact_visits::{ExactStation, ExactVisitStep, ExactVisits, VisitLimit};

use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::{
    Direction, Predicates, crs84_direction_enclosure,
};
use crate::geometry::constructive::{PlanarGrid, snap_point_to_grid_with_work};
use crate::geometry::interval::Interval;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::{ExactRational, Point, same_topological_coordinate};
use crate::work::Work;

/// A projective source fraction: the direction is `(1-t) A + t B` for the
/// original unit directions. A field consumer must not treat this as angular t.
#[derive(Debug)]
pub(super) enum Visit {
    Witness(f64),
    Exact(ExactStation),
    Excluded,
    Unresolved,
}

#[cfg(test)]
#[track_caller]
pub(super) fn assert_visit(actual: &Visit, expected: &Visit) {
    match (actual, expected) {
        (Visit::Witness(a), Visit::Witness(b)) => assert_eq!(a, b, "exact witness clock"),
        (Visit::Excluded, Visit::Excluded) | (Visit::Unresolved, Visit::Unresolved) => {},
        _ => panic!("expected {expected:?}, got {actual:?}"),
    }
}

/// An endpoint of a certified component, not a rounded wall clock.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum VisitBoundary {
    /// The exact query endpoint is owned by the literal.
    Owned(f64),
    /// An exact authored endpoint is an unowned cell wall.
    Open(f64),
    /// The wall lies between this outside point and an inside point.
    /// The wall's actual clock and ownership have not been settled.
    Bracket { outside: f64, inside: f64 },
    /// Bounds do not determine ownership at this end.
    Unresolved,
}

/// One component has one original projective witness and two bounds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct VisitComponent {
    pub(super) witness: f64,
    pub(super) bounds: [VisitBoundary; 2],
}

/// Cursor completion is separate from uncertified wall equality.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum ComponentStep {
    Visit(VisitComponent),
    Exhausted,
    Unresolved,
}

/// A disjoint cover of at most two certified monotone latitude branches.
/// Wrapped/polar fibers still use the existing witnesses, not this cover.
pub(super) struct VisitComponents {
    site: Point,
    ranges: std::array::IntoIter<Option<[f64; 2]>, 2>,
    uncertain: bool,
    pub(super) needs_exact: bool,
}

impl VisitComponents {
    pub(super) fn next(
        &mut self,
        carrier: &Carrier,
        grid: &Lattice,
        work: &mut impl Work,
    ) -> Result<ComponentStep> {
        for range in self.ranges.by_ref().flatten() {
            work.charge_into_error(1)?;
            match carrier.visit_in(grid, self.site, range, work)? {
                Visit::Witness(witness) => {
                    let mut bounds = [VisitBoundary::Unresolved; 2];
                    for (bound, endpoint) in bounds.iter_mut().zip(range) {
                        if let Some(stored) = carrier.authored_endpoint(endpoint)
                            && grid.on_open_wall(self.site, stored, work)?
                        {
                            *bound = VisitBoundary::Open(endpoint);
                            continue;
                        }
                        *bound = match carrier.visit_in(grid, self.site, [endpoint; 2], work)? {
                            Visit::Witness(_) => VisitBoundary::Owned(endpoint),
                            Visit::Excluded => {
                                let (mut outside, mut inside) = (endpoint, witness);
                                // Tighten without turning a rounded bracket into a station.
                                for _ in 0..4 {
                                    let mid = outside.midpoint(inside);
                                    if same_topological_coordinate(mid, outside)
                                        || same_topological_coordinate(mid, inside)
                                    {
                                        break;
                                    }
                                    match carrier.visit_in(grid, self.site, [mid; 2], work)? {
                                        Visit::Witness(_) | Visit::Exact(_) => inside = mid,
                                        Visit::Excluded => outside = mid,
                                        Visit::Unresolved => break,
                                    }
                                }
                                VisitBoundary::Bracket { outside, inside }
                            },
                            Visit::Exact(_) | Visit::Unresolved => VisitBoundary::Unresolved,
                        };
                    }
                    self.uncertain |= bounds.iter().any(|bound| {
                        matches!(
                            bound,
                            VisitBoundary::Unresolved | VisitBoundary::Bracket { .. }
                        )
                    });
                    return Ok(ComponentStep::Visit(VisitComponent { witness, bounds }));
                },
                Visit::Exact(_) | Visit::Unresolved => {
                    self.uncertain = true;
                    self.needs_exact = true;
                },
                Visit::Excluded => {},
            }
        }
        Ok(if self.uncertain {
            ComponentStep::Unresolved
        } else {
            ComponentStep::Exhausted
        })
    }
}

/// A lazy inventory of possible published literals on one original clock
/// window. Rectangles advance by whole alias blocks and may be excluded by
/// physical angular walls; a leaf still needs an inverse-visit witness.
pub(super) struct ArcSlots {
    queue: BTreeMap<(u64, usize), [[f64; 2]; 2]>,
    serial: usize,
    focus: Point,
    clock: [f64; 2],
    incomplete: bool,
}

pub(super) enum SlotStep {
    Literal(Point),
    Yield,
    Exhausted,
    Unresolved,
}

impl ArcSlots {
    fn push(&mut self, slots: [[f64; 2]; 2], grid: &Lattice, work: &mut impl Work) -> Result<()> {
        charge_lookup(self.queue.len(), work)?;
        let distance = |p: f64, [a, b]: [f64; 2]| (a - p).max(p - b).max(0.);
        // The key chooses search order only; it excludes no literal.
        let cost = distance(self.focus.x, slots[0]) / grid.size.0
            + distance(self.focus.y, slots[1]) / grid.size.1;
        let serial = self.serial;
        self.serial = serial.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        self.queue.insert((cost.to_bits(), serial), slots);
        Ok(())
    }

    pub(super) fn next(
        &mut self,
        carrier: &Carrier,
        grid: &Lattice,
        work: &mut impl Work,
    ) -> Result<SlotStep> {
        charge_lookup(self.queue.len(), work)?;
        let Some((_, slots)) = self.queue.pop_first() else {
            return Ok(if self.incomplete {
                SlotStep::Unresolved
            } else {
                SlotStep::Exhausted
            });
        };
        if grid.excludes_slot_box(carrier.ray(self.clock), slots, work)? {
            return Ok(SlotStep::Yield);
        }
        let [longitude @ [west, east], latitude @ [south, north]] = slots;
        let split_latitude = (north - south) / grid.size.1 > (east - west) / grid.size.0;
        let [first, last] = if split_latitude { latitude } else { longitude };
        if same_topological_coordinate(first, last) {
            let site = point(west, south);
            // A signed leaf is only a nomination; its clock and both
            // publication spellings are checked by the route consumer.
            return Ok(
                if grid.admits_closed_nonpolar_pin(site)
                    && (!carrier.frame.is_literal_seam(site.x) || carrier.wraps())
                {
                    SlotStep::Literal(site)
                } else {
                    self.incomplete = true;
                    SlotStep::Yield
                },
            );
        }
        let Some([lower, upper]) = grid.x.grid.split_literal_axis_with_work(
            usize::from(split_latitude),
            [first, last],
            work,
        )?
        else {
            self.incomplete = true;
            return Ok(SlotStep::Yield);
        };
        let child = |limits| {
            if split_latitude {
                [longitude, limits]
            } else {
                [limits, latitude]
            }
        };
        self.push(child([first, lower]), grid, work)?;
        self.push(child([upper, last]), grid, work)?;
        Ok(SlotStep::Yield)
    }
}

/// Claim about one proposed literal site for a settled original event.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum EventCell {
    Certified,
    Excluded,
    Unresolved,
}

/// Order the unsigned native separation against a physical half-turn on
/// the recognized-unit principal window. Prime meridian and axis sign cancel.
/// Strict rounded results are decisive; equality can conceal a dyadic residual.
pub(super) fn longitude_half_turn_order(
    frame: GeographicFrame,
    a: f64,
    b: f64,
    work: &mut impl Work,
) -> Result<std::cmp::Ordering> {
    if frame.longitude().unit().recognized_period().is_none() {
        use crate::geographic::spherical_angles::OriginalSphericalAngle;
        work.charge_into_error(1)?;
        if same_topological_coordinate(a, b) {
            return Ok(std::cmp::Ordering::Less);
        }
        // This compares a magnitude, so the axis sign and shared prime
        // meridian cancel before any trigonometric direction is needed.
        let distance = ExactRational::from_f64(a.max(b))
            .try_subtract_with_work(&ExactRational::from_f64(a.min(b)), work)?;
        let span = OriginalSphericalAngle::native_exact_with_work(
            frame.longitude().unit(),
            &distance,
            work,
        )?;
        return Predicates::new()?.compare_angles_with_work(
            &span,
            &OriginalSphericalAngle::from_quarters(ExactRational::from_f64(2.)),
            work,
        );
    }
    let half = frame.longitude().half_period();
    let rounded = (a - b).abs().total_cmp(&half);
    if !rounded.is_eq() {
        return Ok(rounded);
    }
    ExactRational::from_f64(a.max(b))
        .try_subtract_with_work(&ExactRational::from_f64(a.min(b)), work)?
        .try_cmp_with_work(&ExactRational::from_f64(half), work)
}

/// Prepared angular direction brackets in the original longitude lift.
pub(super) struct Carrier {
    frame: GeographicFrame,
    endpoints: [Point; 2],
    direction: [[Interval; 3]; 2],
    through_pole: Option<f64>,
    wrapped: bool,
}

impl Carrier {
    /// The original endpoint spellings in this carrier's directed clock order.
    pub(super) const fn source_endpoints(&self) -> [Point; 2] {
        self.endpoints
    }

    /// A nonpolar minor arc has a monotone longitude along the shorter cone.
    /// A wrapped arc uses two principal longitude windows but one global clock.
    #[cfg(test)]
    pub(super) fn new(endpoints: [Point; 2], work: &mut impl Work) -> Result<Option<Self>> {
        Self::in_frame(GeographicFrame::crs84(), endpoints, work)
    }

    pub(super) fn in_frame(
        frame: GeographicFrame,
        endpoints: [Point; 2],
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        if endpoints.iter().any(|p| frame.is_pole_latitude(p.y)) {
            return Ok(None);
        }
        Ok(Self::for_line(frame, endpoints, work)?.filter(|c| c.through_pole.is_none()))
    }

    /// Cheap dispatch only: a rounded half-turn does not prove a pole visit.
    pub(super) fn needs_polar_branch(frame: GeographicFrame, [a, b]: [Point; 2]) -> bool {
        frame.is_pole_latitude(a.y)
            || frame.is_pole_latitude(b.y)
            || (a.x - b.x).abs().to_bits() == frame.longitude().half_period().to_bits()
    }

    /// Ringless lines can retain an authored pole endpoint or an exactly
    /// proved passage through a pole. Other consumers use `in_frame`.
    pub(super) fn for_line(
        frame: GeographicFrame,
        endpoints: [Point; 2],
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let half = frame.longitude().half_period();
        let [first, last] = endpoints;
        let poles = endpoints.map(|p| frame.is_pole_latitude(p.y));
        let difference = (first.x - last.x).abs().to_bits();
        // A pair of opposite seam spellings still needs its own germ proof.
        // A pole's stored longitude is not a meridian.
        let unsettled_sheet =
            poles == [false; 2] && difference == frame.longitude().period().to_bits();
        if !native_window_axes(frame) && !open_native_sites(frame, &endpoints, work)?
            || poles == [true; 2]
            || unsettled_sheet
            || !endpoints
                .iter()
                .all(|p| p.x.abs() <= half && p.y.abs() <= frame.pole())
        {
            return Ok(None);
        }
        let order = longitude_half_turn_order(frame, first.x, last.x, work)?;
        let through_pole = if poles == [false; 2] && order.is_eq() {
            let Some(pole) = Self::minor_arc_pole(frame, endpoints, work)? else {
                return Ok(None);
            };
            Some(pole)
        } else {
            None
        };
        work.charge_into_error(2)?;
        let direction = [
            direction_enclosure(frame, first, work)?,
            direction_enclosure(frame, last, work)?,
        ];
        Ok(Some(Self {
            frame,
            endpoints,
            direction,
            through_pole,
            wrapped: poles == [false; 2]
                && order.is_gt()
                && !frame.is_literal_seam(first.x)
                && !frame.is_literal_seam(last.x),
        }))
    }

    /// Exact incidence, not a longitude-difference or rounded-ray test.
    /// Coincident and antipodal directions do not define a through branch.
    pub(super) fn minor_arc_pole(
        frame: GeographicFrame,
        [a, b]: [Point; 2],
        work: &mut impl Work,
    ) -> Result<Option<f64>> {
        if a.y.abs() >= frame.pole() || b.y.abs() >= frame.pole() {
            return Ok(None);
        }
        work.charge_into_error(1)?;
        let p = Predicates::new()?;
        let a = p.original_with_work(frame, a, work)?;
        let b = p.original_with_work(frame, b, work)?;
        let [a, b] = [&a, &b].map(Direction::Original);
        if p.plane_is_zero_with_work(a, b, work)? {
            return Ok(None);
        }
        for y in [frame.pole(), -frame.pole()] {
            let pole = p.original_with_work(frame, point(0., y), work)?;
            if p.on_minor_arc_with_work(a, b, Direction::Original(&pole), work)? {
                return Ok(Some(y));
            }
        }
        Ok(None)
    }

    pub(super) const fn through_pole(&self) -> Option<f64> {
        self.through_pole
    }

    /// Both outer ports already prove the same through-pole branch as the
    /// source. On each side, latitude orders positions towards or away from
    /// that pole; a switch of ports may only advance across the fold.
    pub(super) fn admits_through_subspan(&self, [a, b]: [Point; 2], ports: [Point; 2]) -> bool {
        let Some(pole) = self.through_pole else {
            return false;
        };
        let [first, last] = ports;
        let position = |p: Point| {
            if same_topological_coordinate(p.y, pole) {
                Some((1, 0.0))
            } else if p.y.abs() >= self.frame.pole() {
                None
            } else if same_topological_coordinate(p.x, first.x) {
                Some((0, p.y * pole.signum()))
            } else if same_topological_coordinate(p.x, last.x) {
                Some((2, -p.y * pole.signum()))
            } else {
                None
            }
        };
        matches!((position(a), position(b)), (Some(a), Some(b)) if a < b)
    }

    /// Stored source record only at the two exact projective endpoints.
    #[expect(
        clippy::float_cmp,
        reason = "interior clocks cannot claim stored endpoints"
    )]
    const fn authored_endpoint(&self, clock: f64) -> Option<Point> {
        let [first, last] = self.endpoints;
        if clock == 0.0 {
            Some(first)
        } else if clock == 1.0 {
            Some(last)
        } else {
            None
        }
    }

    /// The source meridian comes from the nonpolar endpoint, not the
    /// stored longitude of the pole. Keep the written endpoint for fields.
    pub(super) fn pole_end(&self) -> Option<usize> {
        self.endpoints
            .iter()
            .position(|p| self.frame.is_pole_latitude(p.y))
    }

    /// An endpoint at the cut has the closed-sheet spelling of its adjacent
    /// germ. Do not change the stored record used for snapping or fields.
    fn closed_endpoints(&self) -> [f64; 2] {
        let [a, b] = self.endpoints.map(|p| p.x);
        if let Some(index) = self.pole_end() {
            return [if index == 0 { b } else { a }; 2];
        }
        match (self.frame.is_literal_seam(a), self.frame.is_literal_seam(b)) {
            (true, false) => [a.abs().copysign(b), b],
            (false, true) => [a, b.abs().copysign(a)],
            _ => [a, b],
        }
    }

    pub(super) const fn wraps(&self) -> bool {
        self.wrapped
    }

    /// An equatorial minor arc confined to the open signed sheet. Its
    /// latitude is identically zero and native longitude is monotone.
    fn open_equator(&self) -> bool {
        let [a, b] = self.endpoints;
        !self.wraps()
            && !same_topological_coordinate(a.x, b.x)
            && self
                .endpoints
                .iter()
                .all(|p| p.y == 0. && p.x.abs() < self.frame.longitude().half_period())
    }

    fn longitude(&self) -> [f64; 2] {
        let [a, b] = self.closed_endpoints();
        [a.min(b), a.max(b)]
    }

    /// The original nonpolar longitude window on the sheet nominated by an
    /// ordinary literal. A wrapped source covers two windows, not one long span.
    pub(super) fn window_for(&self, x: f64) -> [f64; 2] {
        let [low, high] = self.longitude();
        let half = self.frame.longitude().half_period();
        if !self.wraps() {
            [low, high]
        } else if x < 0.0 {
            [-half, low]
        } else {
            [high, half]
        }
    }

    /// A certified station word may subdivide a one-pole minor arc without
    /// changing its drawn meridian. `port` is the settled nonpolar endpoint;
    /// the pole's canonical longitude is not part of this branch predicate.
    pub(super) fn admits_polar_subspan(&self, [a, b]: [Point; 2], port: Point) -> bool {
        let Some(index) = self.pole_end() else {
            return false;
        };
        let [first, last] = self.endpoints;
        let pole = if index == 0 { first.y } else { last.y };
        let direction = |a: f64, b: f64| a.partial_cmp(&b);
        port.y.abs() < self.frame.pole()
            && direction(a.y, b.y) == direction(first.y, last.y)
            && [a, b].into_iter().all(|p| {
                same_topological_coordinate(p.y, pole)
                    || (p.y.abs() < self.frame.pole() && same_topological_coordinate(p.x, port.x))
            })
    }

    /// A trial link must follow the same minor-arc sheet as the source word.
    /// Wrapped order may advance on one sheet or across the cut. A split
    /// whose two sublinks each pass this check cannot add a second crossing
    /// of the cut. A canonical seam record stands for its adjacent germ.
    pub(super) fn admits_link(&self, [a, b]: [Point; 2], work: &mut impl Work) -> Result<bool> {
        if self.pole_end().is_some()
            || self.through_pole.is_some()
            || [a, b]
                .iter()
                .any(|point| self.frame.is_pole_latitude(point.y))
        {
            return Ok(false);
        }
        let [a, b] = [a.x, b.x];
        let closed = self.closed_endpoints();
        let seam = closed.into_iter().find(|&x| self.frame.is_literal_seam(x));
        if closed.into_iter().all(|x| self.frame.is_literal_seam(x)) {
            return Ok(self.frame.is_literal_seam(a) && self.frame.is_literal_seam(b));
        }
        let order = |a, b, work: &mut _| longitude_half_turn_order(self.frame, a, b, work);
        if self.wraps() {
            let sheet = |x: f64| (x < 0.0, x);
            if sheet(a).partial_cmp(&sheet(b)) != sheet(closed[0]).partial_cmp(&sheet(closed[1])) {
                return Ok(false);
            }
            return Ok(
                match (self.frame.is_literal_seam(a), self.frame.is_literal_seam(b)) {
                    (true, true) => false,
                    (true, false) => b != 0.0,
                    (false, true) => a != 0.0,
                    (false, false) if (a < 0.0) != (b < 0.0) => order(a, b, work)?.is_gt(),
                    (false, false) => order(a, b, work)?.is_lt(),
                },
            );
        }
        let lift = |x| {
            if self.frame.is_literal_seam(x) {
                seam
            } else {
                Some(x)
            }
        };
        match (lift(a), lift(b)) {
            (Some(x), Some(y)) => Ok(order(x, y, work)?.is_lt()),
            _ => Ok(false),
        }
    }

    /// An affine box over a source interval: each component reaches its bound
    /// at an endpoint. Do not mix independently varying weights over the interval.
    fn ray(&self, range: [f64; 2]) -> [Interval; 3] {
        let [[ax, ay, az], [bx, by, bz]] = self.direction;
        let evaluate = |t| {
            let t = Interval::exact(t);
            let complement = Interval::exact(1.0).sub(t);
            [(ax, bx), (ay, by), (az, bz)].map(|(a, b)| a.mul(complement).add(b.mul(t)))
        };
        let [[ax, ay, az], [bx, by, bz]] = range.map(evaluate);
        [(ax, bx), (ay, by), (az, bz)]
            .map(|(a, b)| Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper())))
    }

    /// One ordinary meridian has a constant native longitude and strictly
    /// monotone latitude (unless it is a constant carrier). Its physical
    /// longitude is independent of the frame's rotation and east/west sign.
    pub(super) fn fixed_meridian(&self) -> Option<f64> {
        Self::native_meridian(self.frame, self.endpoints)
    }

    fn native_meridian(frame: GeographicFrame, [a, b]: [Point; 2]) -> Option<f64> {
        (same_topological_coordinate(a.x, b.x)
            && a.x.abs() < frame.longitude().half_period()
            && a.y.abs() < frame.pole()
            && b.y.abs() < frame.pole())
        .then_some(a.x)
    }

    /// Isolate separate inverse visits without caller-supplied crest brackets.
    /// On one nonpolar sheet, longitude and each latitude branch are
    /// monotone, hence their rectangular cell preimage is an interval.
    pub(super) fn visit_components(
        &self,
        grid: &Lattice,
        site: Point,
        clock: [f64; 2],
        work: &mut impl Work,
    ) -> Result<VisitComponents> {
        let cursor = |ranges: [Option<[f64; 2]>; 2], uncertain| VisitComponents {
            site,
            ranges: ranges.into_iter(),
            uncertain,
            needs_exact: uncertain,
        };
        let unknown = || cursor([None, None], true);
        if self.frame != grid.frame
            || !grid.admits_closed_nonpolar_pin(site)
            || !(0. <= clock[0] && clock[0] <= clock[1] && clock[1] <= 1.)
        {
            return Ok(unknown());
        }
        // A nonseam literal on one signed sheet has one longitude interval
        // on the source's monotone lift. It can use the same latitude turn
        // isolation as an unwrapped arc. A cell reaching both signed sheets
        // (or a seam alias) still needs a different component cover.
        if self.wraps() {
            let Some(x) = grid.x.cell(site.x, work)? else {
                return Ok(unknown());
            };
            if self.frame.is_literal_seam(site.x) || !(x.outer[0] > 0. || x.outer[1] < 0.) {
                return Ok(unknown());
            }
        }
        if self.fixed_meridian().is_some() || self.endpoints.iter().all(|p| p.y == 0.) {
            return Ok(cursor([Some(clock), None], false));
        }
        // If the latitude band contains this whole interval, the turn
        // cannot split a cell visit. Longitude alone is monotone here.
        // A single enclosure suffices; do not start containment search.
        if self.pole_end().is_none()
            && self.through_pole().is_none()
            && let Some(y) = grid.y.cell(site.y, work)?
            && y.inner[0] <= y.inner[1]
            && Window::new(self.frame, None, Some(y.inner), work)?
                .sides(self.ray(clock))
                .into_iter()
                .all(|side| side.lower() >= 0.)
        {
            return Ok(cursor([Some(clock), None], false));
        }
        // For v=(1-t)A+tB, the sign of d(v.z/|v|)/dt has a
        // linear numerator with endpoint values B.z-c A.z and c B.z-A.z,
        // where c=A·B and A and B are unit directions.
        work.charge_into_error(1)?;
        let [a, b] = self.direction;
        let dot = a
            .into_iter()
            .zip(b)
            .fold(Interval::exact(0.), |sum, (a, b)| sum.add(a.mul(b)));
        let first = b[2].sub(dot.mul(a[2]));
        let last = dot.mul(b[2]).sub(a[2]);
        let slope = last.sub(first);
        let at = |t| first.add(slope.mul(Interval::exact(t)));
        let [lo, hi] = clock.map(at);
        if lo.lower() > 0. && hi.lower() > 0. || lo.upper() < 0. && hi.upper() < 0. {
            return Ok(cursor([Some(clock), None], false));
        }
        if !((lo.lower() > 0. && hi.upper() < 0.) || (lo.upper() < 0. && hi.lower() > 0.)) {
            return Ok(unknown());
        }
        let turn = first.neg().div(slope);
        let [left, right] = [turn.lower(), turn.upper()];
        if !(clock[0] < left && left <= right && right < clock[1]) {
            return Ok(unknown());
        }
        // Without a certified empty collar, two witnesses could belong to
        // the same component or a tangent could be the only visit.
        if !matches!(
            self.visit_in(grid, site, [left, right], work)?,
            Visit::Excluded
        ) {
            return Ok(unknown());
        }
        Ok(cursor(
            [Some([clock[0], left]), Some([right, clock[1]])],
            false,
        ))
    }

    /// Positive nominations only; a marked assignment needs the witness,
    /// not the component cursor's boundary brackets. Missing nominations
    /// leave the exact sweep responsible for the fibre.
    pub(super) fn nominate_visit_probes(
        &self,
        grid: &Lattice,
        site: Point,
        work: &mut impl Work,
    ) -> Result<[Option<f64>; 2]> {
        let mut probes = [None; 2];
        let cover = self.visit_components(grid, site, [0., 1.], work)?;
        for (range, probe) in cover.ranges.flatten().zip(&mut probes) {
            if let Visit::Witness(t) = self.visit_in(grid, site, range, work)? {
                *probe = Some(t);
            }
        }
        Ok(probes)
    }

    /// Seed slot domains from the source's signed cover, not from a drawn
    /// chord. Longitude bounds retain the physical source endpoint lift.
    pub(super) fn arc_slots(
        &self,
        grid: &Lattice,
        focus: Point,
        clock: [f64; 2],
        work: &mut impl Work,
    ) -> Result<ArcSlots> {
        let mut cursor = ArcSlots {
            queue: BTreeMap::new(),
            serial: 0,
            focus,
            clock,
            incomplete: false,
        };
        if self.frame != grid.frame || !(0. <= clock[0] && clock[0] <= clock[1] && clock[1] <= 1.) {
            cursor.incomplete = true;
            return Ok(cursor);
        }
        let windows = if self.wraps() {
            [Some(self.window_for(-1.)), Some(self.window_for(1.))]
        } else {
            [Some(self.longitude()), None]
        };
        let pole = self.frame.pole();
        let latitude = if self.open_equator() {
            [0.; 2]
        } else {
            [-pole, pole]
        };
        for longitude in windows.into_iter().flatten() {
            // On this sheet the affine quantizer is monotone, including
            // owned ties and IEEE publication aliases. Rounding the closed
            // endpoint range therefore encloses every possible literal.
            let mut literals = |axis, [first, last]: [f64; 2]| -> Result<[f64; 2]> {
                let grid = grid.x.grid;
                Ok([
                    grid.axis_literal_with_work(axis, &ExactRational::from_f64(first), work)?,
                    grid.axis_literal_with_work(axis, &ExactRational::from_f64(last), work)?,
                ])
            };
            let slots = [literals(0, longitude)?, literals(1, latitude)?];
            cursor.push(slots, grid, work)?;
        }
        Ok(cursor)
    }

    pub(super) fn visit(&self, grid: &Lattice, site: Point, work: &mut impl Work) -> Result<Visit> {
        self.visit_in(grid, site, [0., 1.], work)
    }

    /// Find a certified visit in one closed projective-clock bracket. A
    /// witness need not be at the cell boundary and holes in the proof do
    /// not imply absence. Adjacent brackets are queried independently.
    pub(super) fn visit_in(
        &self,
        grid: &Lattice,
        site: Point,
        range: [f64; 2],
        work: &mut impl Work,
    ) -> Result<Visit> {
        if !(0. <= range[0] && range[0] <= range[1] && range[1] <= 1.) {
            return Ok(Visit::Unresolved);
        }
        let polar = self.frame.is_pole_latitude(site.y);
        if self.frame != grid.frame
            || !polar
                && !grid.admits_closed_nonpolar_pin(site)
                && self.frame != GeographicFrame::crs84()
        {
            return Ok(Visit::Unresolved);
        }
        for (endpoint, t) in self.endpoints.into_iter().zip([0.0, 1.0]) {
            if t < range[0] || t > range[1] {
                continue;
            }
            work.charge_into_error(1)?;
            let q = grid.snap(endpoint, work)?;
            if same_topological_coordinate(q.y, site.y)
                && (polar || same_topological_coordinate(q.x, site.x))
            {
                return Ok(Visit::Witness(t));
            }
        }
        if !native_window_axes(self.frame) {
            // Do not let a rounded cut or pole qualify a held-angle cell.
            // The exact sweep owns physical wall admission and all contacts.
            return self.exact_visit(grid, site, range, work);
        }
        let bounds = self.longitude();
        if polar {
            return self.visit_window(grid, site, None, bounds, true, range, work);
        }
        let Some(cell) = grid.x.cell(site.x, work)? else {
            return Ok(Visit::Excluded);
        };
        if let Some(longitude) = self.fixed_meridian() {
            if !grid.x.owns_native(site.x, &cell, longitude, work)? {
                return Ok(Visit::Excluded);
            }
            // The whole arc lies on this longitude. Treat a closed tie as
            // ownership, not as a zero-width angular window to subdivide.
            let latitudes @ [first, last] = self.endpoints.map(|p| p.y);
            if !same_topological_coordinate(first, last)
                && grid
                    .y
                    .excludes_meridian_latitudes(site.y, latitudes, work)?
            {
                // Exact endpoint forwarding above already handled a closed
                // singleton inside the query; any remaining such singleton
                // is outside its directed clock interval.
                return Ok(Visit::Excluded);
            }
            return self.visit_window(grid, site, None, bounds, true, range, work);
        }
        if !self.wraps() {
            let visit = self.visit_window(grid, site, Some(&cell), bounds, true, range, work)?;
            if matches!(visit, Visit::Unresolved) {
                return self.exact_visit(grid, site, range, work);
            }
            return Ok(visit);
        }
        // Test both parts of the principal-chart cover against the same full
        // source ray intervals. A boundary cut never becomes a route station.
        let mut excluded = true;
        for bounds in [self.window_for(-1.0), self.window_for(1.0)] {
            work.charge_into_error(1)?;
            match self.visit_window(grid, site, Some(&cell), bounds, false, range, work)? {
                witness @ (Visit::Witness(_) | Visit::Exact(_)) => return Ok(witness),
                Visit::Excluded => {},
                Visit::Unresolved => excluded = false,
            }
        }
        Ok(if excluded {
            Visit::Excluded
        } else {
            Visit::Unresolved
        })
    }

    fn visit_window(
        &self,
        grid: &Lattice,
        site: Point,
        cell: Option<&Cell>,
        [xmin, xmax]: [f64; 2],
        whole_source: bool,
        clock: [f64; 2],
        work: &mut impl Work,
    ) -> Result<Visit> {
        let x = if let Some(cell) = cell {
            if cell.outer[1] < xmin || cell.outer[0] > xmax {
                return Ok(Visit::Excluded);
            }
            // A single part of a wrapped cover can never replace longitude
            // walls: the ray interval may lie entirely on the other part.
            if whole_source && cell.inner[0] <= xmin && xmax <= cell.inner[1] {
                None
            } else {
                Some(cell)
            }
        } else {
            None
        };
        let Some(y) = grid.y.cell(site.y, work)? else {
            return Ok(Visit::Excluded);
        };
        let equatorial = self.endpoints.iter().all(|p| p.y == 0.0);
        if equatorial && !grid.y.owns_native(site.y, &y, 0., work)? {
            return Ok(Visit::Excluded);
        }
        if y.inner[0] > y.inner[1] && !equatorial {
            return Ok(Visit::Unresolved);
        }
        let (inner_x, outer_x) = if let Some(x) = x {
            let clipped = |[lo, hi]: [f64; 2]| [lo.max(xmin), hi.min(xmax)];
            let inner = clipped(x.inner);
            let outer = clipped(x.outer);
            if inner[0] >= inner[1] || outer[0] >= outer[1] {
                // An empty inner window cannot certify a visit. The outer
                // window can still prove exclusion on a cover of the source.
                // A bounded first split keeps true wall cases undecided.
                let window = Window::new(
                    self.frame,
                    (outer[0] < outer[1]).then_some(outer),
                    (!equatorial).then_some(y.outer),
                    work,
                )?;
                let mut excluded = true;
                let mid = clock[0].midpoint(clock[1]);
                for interval in [[clock[0], mid], [mid, clock[1]]] {
                    work.charge_into_error(1)?;
                    if !window
                        .sides(self.ray(interval))
                        .into_iter()
                        .any(|side| side.upper() < 0.0)
                    {
                        excluded = false;
                        break;
                    }
                }
                if excluded {
                    return Ok(Visit::Excluded);
                }
                return Ok(Visit::Unresolved);
            }
            (Some(inner), Some(outer))
        } else {
            (None, None)
        };
        // First try the center of the complete source span. An inner witness
        // needs no outer walls; only the exclusion search needs both windows.
        let inner = Window::new(self.frame, inner_x, (!equatorial).then_some(y.inner), work)?;
        work.charge_into_error(1)?;
        let center = clock[0].midpoint(clock[1]);
        if inner
            .sides(self.ray([center; 2]))
            .into_iter()
            .all(|side| side.lower() >= 0.0)
        {
            return Ok(Visit::Witness(center));
        }
        let outer = Window::new(self.frame, outer_x, (!equatorial).then_some(y.outer), work)?;
        let mut unresolved = false;
        let mut pending = VecDeque::new();
        work.charge_into_error(1)?;
        pending.push_back(clock);
        while let Some(range) = pending.pop_front() {
            work.charge_into_error(1)?;
            if outer
                .sides(self.ray(range))
                .into_iter()
                .any(|side| side.upper() < 0.0)
            {
                continue;
            }
            let mid = range[0].midpoint(range[1]);
            let ray = self.ray([mid; 2]);
            if !same_topological_coordinate(mid, center)
                && inner.sides(ray).into_iter().all(|side| side.lower() >= 0.0)
            {
                return Ok(Visit::Witness(mid));
            }
            if mid <= range[0] || mid >= range[1] {
                unresolved = true;
                continue;
            }
            // Charge before either generated interval can enter the frontier.
            work.charge_into_error(2)?;
            pending.extend([[range[0], mid], [mid, range[1]]]);
        }
        Ok(if unresolved {
            Visit::Unresolved
        } else {
            Visit::Excluded
        })
    }

    /// A proposal only. Its cell must be verified against the exact source bracket.
    pub(super) fn midpoint_proposal(&self) -> Result<Point> {
        let ray = self
            .ray([0.5; 2])
            .map(|axis| axis.lower().midpoint(axis.upper()));
        self.frame.point_from_spherical_direction(ray)
    }

    /// A bounded positive nomination on an open-sheet retry fibre. The
    /// inward affine bounds can only lose witnesses, never add one. The
    /// caller still compares the probe against its retained live endpoints.
    pub(super) fn strict_inner_probe(
        &self,
        grid: &Lattice,
        site: Point,
        range: [f64; 2],
        work: &mut impl Work,
    ) -> Result<Option<f64>> {
        if self.frame != grid.frame || self.wraps() || !grid.ordinary_area_pin(site) {
            return Ok(None);
        }
        let (Some(x), Some(y)) = (grid.x.cell(site.x, work)?, grid.y.cell(site.y, work)?) else {
            return Ok(None);
        };
        if x.inner[0] >= x.inner[1]
            || y.inner[0] >= y.inner[1]
            || !open_native_sites(
                self.frame,
                &[point(x.inner[0], y.inner[0]), point(x.inner[1], y.inner[1])],
                work,
            )?
        {
            return Ok(None);
        }
        let window = Window::new(self.frame, Some(x.inner), Some(y.inner), work)?;
        for fraction in [0.5, 0.4375, 0.5625, 0.375, 0.625, 0.25, 0.75, 0.125, 0.875] {
            work.charge_into_error(1)?;
            let t = (range[1] - range[0]).mul_add(fraction, range[0]);
            if range[0] < t
                && t < range[1]
                && window
                    .sides(self.ray([t; 2]))
                    .iter()
                    .all(|s| s.lower() > 0.)
            {
                return Ok(Some(t));
            }
        }
        Ok(None)
    }

    /// Prove that every position on this nonwrapping minor arc rounds to
    /// one literal. Longitude stays between the original endpoint longitudes;
    /// latitude may have an interior extremum and needs a whole-arc bound.
    pub(super) fn confined_to_site(
        &self,
        grid: &Lattice,
        site: Point,
        work: &mut impl Work,
    ) -> Result<bool> {
        work.charge_into_error(1)?;
        if self.frame != grid.frame || self.wraps() {
            return Ok(false);
        }
        let [west, east] = self.longitude();
        let Some(x) = grid.x.cell(site.x, work)? else {
            return Ok(false);
        };
        let Some(y) = grid.y.cell(site.y, work)? else {
            return Ok(false);
        };
        if west < x.inner[0] || east > x.inner[1] || y.inner[0] > y.inner[1] {
            return Ok(false);
        }
        self.inside_latitudes(y.inner, work)
    }

    /// Certify that every source-backed position selects one principal
    /// meridian. A minor arc with no polar or wrapped branch is monotone
    /// in longitude; the cell's inner bounds are contained in its preimage.
    pub(super) fn confined_to_meridian(
        &self,
        grid: &Lattice,
        longitude: f64,
        work: &mut impl Work,
    ) -> Result<bool> {
        work.charge_into_error(1)?;
        if self.frame != grid.frame
            || self.wraps()
            || self.pole_end().is_some()
            || self.through_pole().is_some()
        {
            return Ok(false);
        }
        let Some(cell) = grid.x.cell(longitude, work)? else {
            return Ok(false);
        };
        let [lower, upper] = cell.outer;
        let [west, east] = self.longitude();
        let half = grid.frame.longitude().half_period();
        Ok(-half < lower
            && upper < half
            && upper - lower < half
            && west >= cell.inner[0]
            && east <= cell.inner[1])
    }

    /// A short open-sheet carrier and its current drawing stay on one side
    /// of the query's meridian, including every eligible future knot. A
    /// detached host cannot change across such a deformation: paths in the
    /// closed hemisphere can push their interiors off the query meridian,
    /// fixing their common endpoints without touching the detached point.
    pub(super) fn refinement_stays_on_one_side_of_meridian(
        &self,
        grid: &Lattice,
        drawn: [Point; 2],
        site: Point,
        work: &mut impl Work,
    ) -> Result<bool> {
        let half = self.frame.longitude().half_period();
        if self.frame != grid.frame
            || self.wraps()
            || self.pole_end().is_some()
            || self.through_pole().is_some()
            || self
                .endpoints
                .into_iter()
                .chain(drawn)
                .chain([site])
                .any(|p| p.x.abs() >= half || p.y.abs() >= self.frame.pole())
        {
            return Ok(false);
        }
        let [a, b] = [
            grid.snap(self.endpoints[0], work)?,
            grid.snap(self.endpoints[1], work)?,
        ];
        // On a nonpolar short sheet longitude and exact grid rounding are
        // monotone. The snapped endpoint extrema cover the whole inverse
        // visit inventory, not only the sites tried by the fast planner.
        let mut lo = site.x;
        let mut hi = site.x;
        for p in [a, b, drawn[0], drawn[1]] {
            work.charge_into_error(1)?;
            if p.x.abs() >= half {
                return Ok(false);
            }
            lo = lo.min(p.x);
            hi = hi.max(p.x);
        }
        Ok(
            (same_topological_coordinate(site.x, lo) || same_topological_coordinate(site.x, hi))
                && longitude_half_turn_order(self.frame, lo, hi, work)?.is_lt(),
        )
    }

    /// A whole ordinary carrier whose original endpoint pins are equatorial
    /// and whose arc is strictly inside the equatorial latitude fibre can
    /// only subdivide their existing native equator span. Longitude rounding
    /// on this single source sheet is monotone.
    pub(super) fn fixed_equatorial_support(
        &self,
        grid: &Lattice,
        pins: [Point; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let half = self.frame.longitude().half_period();
        let [first, last] = pins;
        if self.frame != grid.frame
            || self.wraps()
            || self.pole_end().is_some()
            || self.through_pole().is_some()
            || pins.iter().any(|p| p.y != 0. || p.x.abs() >= half)
            || same_topological_coordinate(first.x, last.x)
            || !longitude_half_turn_order(self.frame, first.x, last.x, work)?.is_lt()
        {
            return Ok(false);
        }
        for (raw, pin) in self.endpoints.into_iter().zip(pins) {
            if !crate::geometry::same_point(grid.snap(raw, work)?, pin) {
                return Ok(false);
            }
        }
        let Some(cell) = grid.y.cell(0., work)? else {
            return Ok(false);
        };
        if cell.inner[0] > cell.inner[1] {
            return Ok(false);
        }
        Ok(Window::new(self.frame, None, Some(cell.inner), work)?
            .box_sides(self.ray([0., 1.]))
            .into_iter()
            .all(|side| side.lower() >= 0.))
    }

    /// A directed interval of a fixed original meridian can only draw the
    /// meridian between its two certified event images. The affine longitude
    /// is constant and monotone latitude admits only subdivisions of that run.
    /// The caller owns the original order and cell membership of both pins.
    pub(super) fn fixed_meridian_support(
        &self,
        grid: &Lattice,
        [a, b]: [Point; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let [first, last] = self.endpoints;
        if self.frame != grid.frame
            || !same_topological_coordinate(a.x, b.x)
            || same_topological_coordinate(a.y, b.y)
            || ![a, b].into_iter().all(|site| grid.ordinary_area_pin(site))
            || (a.y < b.y) != (first.y < last.y)
        {
            return Ok(false);
        }
        let Some(x) = self.fixed_meridian() else {
            return Ok(false);
        };
        let literal = grid
            .x
            .grid
            .axis_literal_with_work(0, &ExactRational::from_f64(x), work)?;
        Ok(same_topological_coordinate(literal, a.x))
    }

    /// Both pinned X indices exhaust the longitude range and one Y bin contains
    /// the whole source. The caller still owns the obstruction test on the link.
    pub(super) fn has_only_pinned_sites(
        &self,
        grid: &Lattice,
        a: Point,
        b: Point,
        work: &mut impl Work,
    ) -> Result<bool> {
        work.charge_into_error(1)?;
        if self.wraps()
            || same_topological_coordinate(a.x, b.x)
            || !same_topological_coordinate(a.y, b.y)
            || !grid.x.at_most_two_sites(self.longitude(), work)?
        {
            return Ok(false);
        }
        let Some(y) = grid.y.cell(a.y, work)? else {
            return Ok(false);
        };
        if y.inner[0] > y.inner[1] {
            return Ok(false);
        }
        self.inside_latitudes(y.inner, work)
    }

    /// Certify an equatorial span forced by a complete original carrier.
    /// Every eligible knot lies on the same short equatorial interval;
    /// fixed opposite end pins force coverage even with intermediate knots.
    pub(super) fn forces_equatorial_span(
        &self,
        grid: &Lattice,
        [a, b]: [Point; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        work.charge_into_error(1)?;
        if self.frame != grid.frame
            || !native_window_axes(self.frame)
            || self.wraps()
            || self.pole_end().is_some()
            || self.through_pole().is_some()
            || a.y != 0.
            || b.y != 0.
            || same_topological_coordinate(a.x, b.x)
            || !longitude_half_turn_order(self.frame, a.x, b.x, work)?.is_lt()
        {
            return Ok(false);
        }
        let [west, east] = self.longitude();
        let Some(left) = grid.x.cell(a.x.min(b.x), work)? else {
            return Ok(false);
        };
        let Some(right) = grid.x.cell(a.x.max(b.x), work)? else {
            return Ok(false);
        };
        let Some(row) = grid.y.cell(0., work)? else {
            return Ok(false);
        };
        if west < left.inner[0] || east > right.inner[1] || row.inner[0] > row.inner[1] {
            return Ok(false);
        }
        self.inside_latitudes(row.inner, work)
    }

    /// Certify complete latitude containment. The first unqualified interval
    /// at the supplied numerical resolution is not evidence of containment.
    pub(super) fn inside_latitudes(&self, band: [f64; 2], work: &mut impl Work) -> Result<bool> {
        work.charge_into_error(2)?;
        let window = Window::new(self.frame, None, Some(band), work)?;
        let mut pending = VecDeque::new();
        work.charge_into_error(1)?;
        pending.push_back([0.0_f64, 1.0]);
        while let Some(range) = pending.pop_front() {
            work.charge_into_error(1)?;
            if window
                .sides(self.ray(range))
                .into_iter()
                .all(|side| side.lower() >= 0.0)
            {
                continue;
            }
            let mid = range[0].midpoint(range[1]);
            if mid <= range[0]
                || mid >= range[1]
                || window
                    .sides(self.ray([mid; 2]))
                    .into_iter()
                    .any(|side| side.upper() < 0.0)
            {
                return Ok(false);
            }
            work.charge_into_error(2)?;
            pending.extend([[range[0], mid], [mid, range[1]]]);
        }
        Ok(true)
    }
}

struct Axis {
    grid: PlanarGrid,
    index: usize,
    domain: [f64; 2],
}
struct Cell {
    inner: [f64; 2],
    outer: [f64; 2],
}
impl Axis {
    fn cell(&self, site: f64, work: &mut impl Work) -> Result<Option<Cell>> {
        work.charge_into_error(1)?;
        let Some([lo, hi]) = self
            .grid
            .proof_axis_bounds_with_work(self.index, site, work)?
        else {
            return Ok(None);
        };
        let lo = lo.round_with_work(work)?;
        let hi = hi.round_with_work(work)?;
        let inner = [
            lo.next_up().max(self.domain[0]),
            hi.next_down().min(self.domain[1]),
        ];
        Ok(Some(Cell {
            inner,
            outer: [
                lo.next_down().max(self.domain[0]),
                hi.next_up().min(self.domain[1]),
            ],
        }))
    }
    /// Exact affine membership for a native coordinate fixed by source geometry.
    fn owns_native(
        &self,
        site: f64,
        cell: &Cell,
        value: f64,
        work: &mut impl Work,
    ) -> Result<bool> {
        if cell.inner[0] <= value && value <= cell.inner[1] {
            return Ok(true);
        }
        if cell.outer[1] < value || cell.outer[0] > value {
            return Ok(false);
        }
        let Some([lo, hi]) = self
            .grid
            .literal_axis_walls_with_work(self.index, site, work)?
        else {
            return Ok(false);
        };
        let value = ExactRational::from_f64(value);
        let lower = lo.value.try_cmp_with_work(&value, work)?;
        let upper = hi.value.try_cmp_with_work(&value, work)?;
        Ok((lower.is_lt() || lower.is_eq() && lo.closed)
            && (upper.is_gt() || upper.is_eq() && hi.closed))
    }

    /// No strict latitude overlap with the original meridian's endpoint
    /// range. At equality the only possible visit is an authored endpoint;
    /// callers must first settle those endpoints in their directed query.
    fn excludes_meridian_latitudes(
        &self,
        site: f64,
        [a, b]: [f64; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let Some(cell) = self.cell(site, work)? else {
            return Ok(true);
        };
        let low = a.min(b);
        let high = a.max(b);
        if high < cell.outer[0] || low > cell.outer[1] {
            return Ok(true);
        }
        if high > cell.inner[0] && low < cell.inner[1] {
            return Ok(false);
        }
        let Some([lo, hi]) = self
            .grid
            .literal_axis_walls_with_work(self.index, site, work)?
        else {
            return Ok(true);
        };
        Ok(!ExactRational::from_f64(high)
            .try_cmp_with_work(&lo.value, work)?
            .is_gt()
            || !ExactRational::from_f64(low)
                .try_cmp_with_work(&hi.value, work)?
                .is_lt())
    }

    fn at_most_two_sites(&self, bounds: [f64; 2], work: &mut impl Work) -> Result<bool> {
        work.charge_into_error(2)?;
        let [lo, hi] = bounds.map(ExactRational::from_f64);
        let [a, b] = [
            self.grid.axis_literal_with_work(self.index, &lo, work)?,
            self.grid.axis_literal_with_work(self.index, &hi, work)?,
        ];
        Ok(same_topological_coordinate(a, b)
            || self
                .grid
                .axis_neighbor_with_work(self.index, a, true, work)?
                == Some(b))
    }
}

pub(super) struct Lattice {
    frame: GeographicFrame,
    size: (f64, f64),
    origin: (f64, f64),
    x: Axis,
    y: Axis,
}

impl Lattice {
    pub(super) const fn frame(&self) -> GeographicFrame {
        self.frame
    }

    /// Certify that source and image need no native seam or pole aliases.
    /// Equal image pins still require a separate original-interval proof.
    pub(super) fn certifies_open_native_link(
        &self,
        original: [Point; 2],
        routed: [Point; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        Ok(!crate::geometry::same_point(original[0], original[1])
            && open_native_sites(self.frame, &original, work)?
            && open_native_sites(self.frame, &routed, work)?)
    }

    #[cfg(test)]
    pub(super) fn new(size: (f64, f64), origin: (f64, f64)) -> Option<Self> {
        Self::in_frame(GeographicFrame::crs84(), size, origin)
    }

    pub(super) fn in_frame(
        frame: GeographicFrame,
        size: (f64, f64),
        origin: (f64, f64),
    ) -> Option<Self> {
        if <[f64; 2]>::from(size)
            .into_iter()
            .any(|s| !s.is_finite() || s <= 0.0)
            || !origin.0.is_finite()
            || !origin.1.is_finite()
        {
            return None;
        }
        let half = frame.longitude().half_period();
        let pole = frame.pole();
        Some(Self {
            frame,
            size,
            origin,
            x: Axis {
                grid: PlanarGrid::new(size, origin),
                index: 0,
                domain: [-half, half],
            },
            y: Axis {
                grid: PlanarGrid::new(size, origin),
                index: 1,
                domain: [-pole, pole],
            },
        })
    }

    /// Enclose a literal's inverse cell in one proper open longitude/latitude
    /// chart rectangle, separating it from the seam and both poles.
    pub(super) fn open_cell_outer_bounds(
        &self,
        site: Point,
        work: &mut impl Work,
    ) -> Result<Option<[[f64; 2]; 2]>> {
        let [Some(x), Some(y)] = [self.x.cell(site.x, work)?, self.y.cell(site.y, work)?] else {
            return Ok(None);
        };
        let inside = |outer: [f64; 2], [lo, hi]: [f64; 2]| {
            lo < outer[0] && outer[0] <= outer[1] && outer[1] < hi
        };
        Ok(
            (inside(x.outer, self.x.domain) && inside(y.outer, self.y.domain))
                .then_some([x.outer, y.outer]),
        )
    }

    /// Test the principal nonpolar direction of an ordinary area pin.
    /// In native chart units; optional fields do not alter direction.
    pub(super) fn ordinary_area_pin(&self, point: Point) -> bool {
        point.x.abs() < self.frame.longitude().half_period() && point.y.abs() < self.frame.pole()
    }

    /// Non-CRS84 crossing words currently use only principal, nonwrapping spans.
    pub(super) fn admits_crossing_span(&self, [a, b]: [Point; 2]) -> bool {
        self.frame == GeographicFrame::crs84()
            || self
                .frame
                .longitude_bounds_certify_no_seam(a.x.min(b.x), a.x.max(b.x))
    }

    /// Ringless recovery beyond CRS84 is confined to the open native sheet.
    /// Existing CRS84 signed aliases and pole obligations stay with their owners.
    pub(super) fn admits_ringless_pin(&self, p: Point) -> bool {
        self.frame == GeographicFrame::crs84()
            || (p.x.abs() < self.frame.longitude().half_period() && p.y.abs() < self.frame.pole())
    }

    /// A closed signed longitude sheet; poles need independent authority.
    pub(super) fn admits_closed_nonpolar_pin(&self, p: Point) -> bool {
        p.x.abs() <= self.frame.longitude().half_period() && p.y.abs() < self.frame.pole()
    }

    /// One deterministic in-grid spelling for physical polar incidence.
    /// Spherical meridian departure is carried by the other endpoint; this
    /// representative does not supply an authored clock or Chart gauge.
    pub(super) fn pole_literal(
        &self,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        if !same_topological_coordinate(
            self.y.grid.stored_latitude_with_work(latitude, work)?,
            latitude,
        ) {
            return Ok(None);
        }
        self.pole_literal_at_grid_latitude(latitude, work)
    }

    /// Choose the deterministic pole spelling once its latitude slot is known.
    pub(super) fn pole_literal_at_grid_latitude(
        &self,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        let site = self
            .x
            .grid
            .point_with_grid_latitude(point(0., latitude), latitude, work)?;
        Ok((site.x.abs() < self.frame.longitude().half_period()).then_some(site))
    }

    /// Check each authored signed spelling on the native lattice before
    /// identifying their common physical meridian in a drawing.
    pub(super) fn has_signed_seam_slots(
        &self,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<bool> {
        if latitude.abs() >= self.frame.pole() {
            return Ok(false);
        }
        let half = self.frame.longitude().half_period();
        for x in [-half, half] {
            let spelling = point(x, latitude);
            if !crate::geometry::same_point(self.snap(spelling, work)?, spelling) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) const fn frame_pole(&self, p: Point) -> bool {
        self.frame.is_pole_latitude(p.y)
    }

    /// A floating direction only nominates a literal; event-cell certification
    /// must still use the original physical ray and exact native affine bounds.
    pub(super) fn nominate_event_site(
        &self,
        ray: Direction<'_>,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        work.charge_into_error(1)?;
        let proposal = ray
            .enclosure()
            .map(|axis| axis.lower().midpoint(axis.upper()));
        if proposal.into_iter().all(|component| component == 0.0) {
            return Ok(None);
        }
        self.snap(self.frame.point_from_spherical_direction(proposal)?, work)
            .map(Some)
    }

    /// Settle an ordinary equator/meridian crossing at an affine wall.
    /// Incident coordinates nominate the site; exact original minor-arc
    /// membership on both crossing supports proves the selected branch.
    pub(super) fn axis_crossing_site(
        &self,
        predicates: &Predicates,
        event: Direction<'_>,
        edges: impl IntoIterator<Item = [Point; 2]>,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        let Direction::Crossing { supports, .. } = event else {
            return Ok(None);
        };
        let mut longitude = None;
        let mut equator = false;
        for edge in edges {
            work.charge_into_error(1)?;
            if let Some(x) = Carrier::native_meridian(self.frame, edge) {
                if longitude.is_some_and(|previous| !same_topological_coordinate(x, previous)) {
                    return Ok(None);
                }
                longitude = Some(x);
            }
            equator |= edge.iter().all(|point| point.y == 0.);
        }
        let Some(x) = longitude.filter(|_| equator) else {
            return Ok(None);
        };
        let actual = point(x, 0.);
        let direction = predicates.original_with_work(self.frame, actual, work)?;
        for [a, b] in supports {
            if !predicates.on_minor_arc_with_work(
                Direction::Original(a),
                Direction::Original(b),
                Direction::Original(&direction),
                work,
            )? {
                return Ok(None);
            }
        }
        // A settled proper crossing has exactly one common minor-arc ray.
        // Certifying the original angular site above, rather than snapping a
        // rounded cross product, makes the affine wall's ownership decisive.
        let site = self.snap(actual, work)?;
        Ok(self.ordinary_area_pin(site).then_some(site))
    }

    /// Finish a point site whose mandatory latitude was already admitted.
    pub(super) fn snap_point_longitude(
        &self,
        point: Point,
        latitude: Option<f64>,
        work: &mut impl Work,
    ) -> Result<Point> {
        self.x.grid.point_with_grid_latitude(
            point,
            latitude.expect("spherical point roots are independently authored"),
            work,
        )
    }

    pub(super) fn snap(&self, point: Point, work: &mut impl Work) -> Result<Point> {
        snap_point_to_grid_with_work(point, self.size, self.origin, work)
    }

    /// Exclude a contiguous product of literal blocks using their closed
    /// outward cover. This is never a positive visit or tie proof.
    fn excludes_slot_box(
        &self,
        ray: [Interval; 3],
        slots: [[f64; 2]; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let mut native = [[0.; 2]; 2];
        for ((interval, axis), [a, b]) in native.iter_mut().zip([&self.x, &self.y]).zip(slots) {
            let [Some(lo), Some(hi)] = [axis.cell(a, work)?, axis.cell(b, work)?] else {
                return Ok(false);
            };
            *interval = [lo.outer[0], hi.outer[1]];
        }
        let [x, y] = native;
        if y[0] > y[1] || x[0] > x[1] {
            return Ok(true);
        }
        let meridian =
            (x[0] < x[1] && x[1] - x[0] < self.frame.longitude().half_period()).then_some(x);
        work.charge_into_error(4)?;
        Ok(Window::new(self.frame, meridian, Some(y), work)?
            .box_sides(ray)
            .into_iter()
            .any(|side| side.upper() < 0.))
    }

    fn on_open_wall(&self, site: Point, raw: Point, work: &mut impl Work) -> Result<bool> {
        let mut open = false;
        for (axis, site, raw) in [(&self.x, site.x, raw.x), (&self.y, site.y, raw.y)] {
            let Some([lo, hi]) = axis
                .grid
                .literal_axis_walls_with_work(axis.index, site, work)?
            else {
                return Ok(false);
            };
            let raw = ExactRational::from_f64(raw);
            let low = raw.try_cmp_with_work(&lo.value, work)?;
            let high = raw.try_cmp_with_work(&hi.value, work)?;
            if low.is_lt() || high.is_gt() {
                return Ok(false);
            }
            open |= low.is_eq() && !lo.closed || high.is_eq() && !hi.closed;
        }
        Ok(open)
    }

    /// Certify the event recipe itself, not the arcs' independent visit words.
    /// The caller supplies a non-wrapping lift containing the event; exactly
    /// touching a boundary that the bounded filters cannot settle is unresolved.
    pub(super) fn event_cell(
        &self,
        predicates: &Predicates,
        event: Direction<'_>,
        lift: [f64; 2],
        site: Point,
        work: &mut impl Work,
    ) -> Result<EventCell> {
        use crate::geometry::numerics::product::ExactSign;
        let [west, east] = lift;
        let half = self.frame.longitude().half_period();
        if !native_window_axes(self.frame)
            || west < -half
            || east > half
            || west > east
            || !longitude_half_turn_order(self.frame, west, east, work)?.is_lt()
            || site.x.abs() >= half
            || site.y.abs() >= self.frame.pole()
        {
            return Ok(EventCell::Unresolved);
        }
        let Some(cell_x) = self.x.cell(site.x, work)? else {
            return Ok(EventCell::Excluded);
        };
        let Some(cell_y) = self.y.cell(site.y, work)? else {
            return Ok(EventCell::Excluded);
        };
        if cell_x.outer[1] < west || cell_x.outer[0] > east {
            return Ok(EventCell::Excluded);
        }
        let ray = event.enclosure();
        let equatorial = ray[2] == Interval::exact(0.0);
        if equatorial && !self.y.owns_native(site.y, &cell_y, 0., work)? {
            return Ok(EventCell::Excluded);
        }
        // Avoid certifying any case for which the homogeneous origin is not excluded.
        if ray.into_iter().all(Interval::contains_zero) {
            return Ok(EventCell::Unresolved);
        }
        let bounds = |x: [f64; 2],
                      y: [f64; 2],
                      work: &mut _|
         -> Result<Option<[Option<ExactSign>; 4]>> {
            if y[0] > y[1] && !equatorial {
                return Ok(None);
            }
            let clipped = [x[0].max(west), x[1].min(east)];
            let forced = x[0] <= west && east <= x[1];
            if !forced && clipped[0] >= clipped[1] {
                return Ok(None);
            }
            Work::charge_into_error(work, if forced { 3 } else { 5 })?;
            let wall = Window::new(
                self.frame,
                (!forced).then_some(clipped),
                (!equatorial).then_some(y),
                work,
            )?;
            let mut signs = wall.sides(ray).map(|side| {
                if side.upper() < 0.0 {
                    Some(ExactSign::Negative)
                } else if side.lower() >= 0.0 {
                    Some(ExactSign::Positive)
                } else {
                    None
                }
            });
            // Latitude still uses the bounded interval filter. Only try strict
            // meridian separation here; never hide adaptive exact work behind a debit.
            if !forced && !signs.contains(&Some(ExactSign::Negative)) {
                for (index, (slot, longitude)) in signs.iter_mut().zip(clipped).enumerate() {
                    if slot.is_none() {
                        Work::charge_into_error(work, 1)?;
                        let direction = predicates.original_with_work(
                            self.frame,
                            point(longitude, 0.0),
                            work,
                        )?;
                        let sign = predicates.strict_meridian_side(&direction, event, work)?;
                        *slot = if (index == 0) == (self.frame.longitude_orientation_sign() > 0.0) {
                            sign
                        } else {
                            sign.map(|sign| match sign {
                                ExactSign::Negative => ExactSign::Positive,
                                ExactSign::Positive => ExactSign::Negative,
                                ExactSign::Zero => ExactSign::Zero,
                            })
                        };
                    }
                }
            }
            Ok(Some(signs))
        };
        if bounds(cell_x.outer, cell_y.outer, work)?
            .is_some_and(|s| s.contains(&Some(ExactSign::Negative)))
        {
            return Ok(EventCell::Excluded);
        }
        if bounds(cell_x.inner, cell_y.inner, work)?
            .is_some_and(|s| s.iter().all(|s| *s == Some(ExactSign::Positive)))
        {
            return Ok(EventCell::Certified);
        }
        Ok(EventCell::Unresolved)
    }

    /// Positive certificate for one original event in the union of the two
    /// literal seam cells. Their common cut is not a wall of this union.
    pub(super) fn certifies_seam_event(
        &self,
        event: Direction<'_>,
        site: Point,
        work: &mut impl Work,
    ) -> Result<bool> {
        if !native_window_axes(self.frame) || !self.has_signed_seam_slots(site.y, work)? {
            return Ok(false);
        }
        let half = self.frame.longitude().half_period();
        let quarter = half / 2.0;
        let (Some(west), Some(east), Some(y)) = (
            self.x.cell(half, work)?,
            self.x.cell(-half, work)?,
            self.y.cell(site.y, work)?,
        ) else {
            return Ok(false);
        };
        // Use a strict subwindow narrower than a hemisphere. Both cells
        // include their exact seam longitude by the forward check above.
        let x = [
            west.inner[0].max(quarter.next_up()),
            east.inner[1].min((-quarter).next_down()),
        ];
        let ray = event.enclosure();
        if x[0] >= half
            || x[1] <= -half
            || y.inner[0] > y.inner[1]
            || ray.into_iter().all(Interval::contains_zero)
        {
            return Ok(false);
        }
        work.charge_into_error(5)?;
        let window = Window::new(self.frame, Some(x), Some(y.inner), work)?;
        Ok(window.sides(ray).into_iter().all(|side| side.lower() > 0.0))
    }

    /// Nonseam neighbors of the two signed endpoint blocks, for proposing
    /// optional detours without probing a seam station we cannot publish.
    pub(super) fn seam_interior_neighbors(
        &self,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<[Option<Point>; 2]> {
        let half = self.frame.longitude().half_period();
        let negative = self
            .x
            .grid
            .axis_neighbor_with_work(self.x.index, -half, true, work)?;
        let positive = self
            .x
            .grid
            .axis_neighbor_with_work(self.x.index, half, false, work)?;
        Ok([
            negative
                .filter(|&x| -half < x && x < 0.)
                .map(|x| point(x, latitude)),
            positive
                .filter(|&x| 0. < x && x < half)
                .map(|x| point(x, latitude)),
        ])
    }

    /// A constant-size nomination around a stationary conflict's lifted cell.
    /// Its two latitude neighbors are candidates, not a complete detour set.
    pub(super) fn latitude_neighbors(
        &self,
        conflict: Point,
        work: &mut impl Work,
    ) -> Result<[Option<Point>; 2]> {
        work.charge_into_error(1)?;
        Ok(self
            .y
            .grid
            .axis_neighbors_with_work(self.y.index, conflict.y, work)?
            .map_or([None; 2], |neighbors| {
                neighbors.map(|y| (y.abs() <= self.frame.pole()).then(|| point(conflict.x, y)))
            }))
    }
}

/// Convert a native angular record into an enclosure of its physical ray.
/// Never use a rounded Greenwich-degree coordinate as a wall witness.
fn direction_enclosure(
    frame: GeographicFrame,
    point: Point,
    work: &mut impl Work,
) -> Result<[Interval; 3]> {
    if frame == GeographicFrame::crs84() {
        crs84_direction_enclosure(point, work)
    } else {
        Ok(Predicates::new()?
            .original_with_work(frame, point, work)?
            .enclosure())
    }
}

// A conventional angular factor supplies exact quarter turns in its native
// units, so the principal branch, half-turn and pole limits used here agree
// with the physical ray representation.
pub(super) fn native_window_axes(frame: GeographicFrame) -> bool {
    frame.longitude().unit().recognized_period().is_some()
        && frame.latitude_unit().recognized_period().is_some()
}

/// Exact physical open-sheet admission for a native point or endpoint pair.
/// Native relative angles cancel the correlated prime meridian. The
/// endpoints and their full signed longitude span must avoid the cut and
/// poles; no numerical period is used as an identity.
pub(super) fn open_native_sites(
    frame: GeographicFrame,
    sites: &[Point],
    work: &mut impl Work,
) -> Result<bool> {
    use crate::geographic::spherical_angles::OriginalSphericalAngle;
    let predicates = Predicates::new()?;
    let [half, quarter] =
        [2., 1.].map(|q| OriginalSphericalAngle::from_quarters(ExactRational::from_f64(q)));
    for &site in sites {
        work.charge_into_error(1)?;
        // Keep nominal equality vetoes for chart ingress, not as proof.
        if !site.x.is_finite()
            || !site.y.is_finite()
            || site.x.abs() >= frame.longitude().half_period()
            || site.y.abs() >= frame.pole()
        {
            return Ok(false);
        }
        // Absolute bounds remove the axis sign; native offsets never include
        // the prime meridian. No direction needs constructing here.
        for (value, unit, bound) in [
            (site.x.abs(), frame.longitude().unit(), &half),
            (site.y.abs(), frame.latitude_unit(), &quarter),
        ] {
            let angle = OriginalSphericalAngle::native_exact_with_work(
                unit,
                &ExactRational::from_f64(value),
                work,
            )?;
            if !predicates
                .compare_angles_with_work(&angle, bound, work)?
                .is_lt()
            {
                return Ok(false);
            }
        }
    }
    if let &[a, b] = sites
        && !longitude_half_turn_order(frame, a.x, b.x, work)?.is_lt()
    {
        return Ok(false);
    }
    Ok(true)
}

/// Inside inequalities for a box narrower than a half-turn on one lifted sheet.
struct Window {
    meridian: Option<[[Interval; 3]; 2]>,
    latitude: Option<[[Interval; 2]; 2]>,
    west_positive: bool,
}

impl Window {
    fn new(
        frame: GeographicFrame,
        x: Option<[f64; 2]>,
        y: Option<[f64; 2]>,
        work: &mut impl Work,
    ) -> Result<Self> {
        let mut enclose = |x, y| direction_enclosure(frame, Point::new_raw_xy(x, y), work);
        let meridian = match x {
            Some([a, b]) => Some([enclose(a, 0.0)?, enclose(b, 0.0)?]),
            None => None,
        };
        // Latitude walls are polar cones, not rotated meridian rays.
        // Orient their bottom/top physically, then use the horizontal norm
        // (not a Greenwich Cartesian component) as cos(latitude).
        let latitude = if let Some(mut y) = y {
            if frame.latitude_orientation_sign() < 0.0 {
                y.swap(0, 1);
            }
            let mut bound = |latitude| -> Result<[Interval; 2]> {
                let [x, y, z] = enclose(0., latitude)?;
                let horizontal = if frame == GeographicFrame::crs84() {
                    x
                } else {
                    x.mul(x).add(y.mul(y)).sqrt()
                };
                Ok([horizontal, z])
            };
            Some([bound(y[0])?, bound(y[1])?])
        } else {
            None
        };
        Ok(Self {
            meridian,
            latitude,
            west_positive: frame.longitude_orientation_sign() < 0.0,
        })
    }

    fn sides(&self, ray: [Interval; 3]) -> [Interval; 4] {
        self.sides_with(ray, |v| v.mul(v))
    }

    fn box_sides(&self, ray: [Interval; 3]) -> [Interval; 4] {
        // A component spanning zero contributes a nonnegative square. The
        // independent interval product would lose the other component's
        // positive horizontal lower bound and keep unrelated polar cells.
        self.sides_with(ray, |v| {
            let lo = v.lower();
            let hi = v.upper();
            let lower = if lo <= 0. && hi >= 0. {
                0.
            } else {
                lo.abs().min(hi.abs())
            };
            let abs = Interval::from_bounds(lower, lo.abs().max(hi.abs()));
            abs.mul(abs)
        })
    }

    fn sides_with(
        &self,
        [x, y, z]: [Interval; 3],
        square: impl Fn(Interval) -> Interval,
    ) -> [Interval; 4] {
        let [left, right] =
            self.meridian
                .map_or([Interval::exact(0.0); 2], |[[wx, wy, _], [ex, ey, _]]| {
                    let sides = [wx.mul(y).sub(wy.mul(x)), ey.mul(x).sub(ex.mul(y))];
                    if self.west_positive {
                        sides.map(Interval::neg)
                    } else {
                        sides
                    }
                });
        let [bottom, top] =
            self.latitude
                .map_or([Interval::exact(0.0); 2], |[[bc, bs], [tc, ts]]| {
                    let horizontal = square(x).add(square(y)).sqrt();
                    [
                        z.mul(bc).sub(horizontal.mul(bs)),
                        horizontal.mul(ts).sub(z.mul(tc)),
                    ]
                });
        [left, right, bottom, top]
    }
}

const fn point(x: f64, y: f64) -> Point {
    Point::new_raw_xy(x, y)
}

#[test]
fn native_windows_distinguish_inner_proof_outer_exclusion_and_wall_ties() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let mut work = crate::work::Unmetered;
    let predicates = Predicates::new().unwrap();
    let grid = Lattice::in_frame(frame, (1.0, 1.0), (0.25, 0.25)).unwrap();
    let site = point(175.25, 4.25);
    for (native, expected) in [
        (point(175.0, 4.5), EventCell::Certified),
        (point(174.5, 4.5), EventCell::Excluded),
        (point(176.0, 4.5), EventCell::Excluded),
        (point(175.0, 5.0), EventCell::Excluded),
        (point(174.75, 4.5), EventCell::Unresolved),
        (point(175.0, 4.75), EventCell::Unresolved),
    ] {
        let original = predicates
            .original_with_work(frame, native, &mut work)
            .unwrap();
        let ray = Direction::Original(&original);
        assert_eq!(
            grid.event_cell(&predicates, ray, [174., 177.], site, &mut work)
                .unwrap(),
            expected
        );
    }
    let wide = Lattice::in_frame(frame, (200., 1.), (0., 0.)).unwrap();
    for (native_lat, confined) in [(0.10, true), (0.4, false)] {
        let carrier = Carrier::in_frame(
            frame,
            [point(-65., native_lat), point(65., native_lat)],
            &mut work,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            carrier
                .confined_to_site(&wide, point(0., 0.), &mut work)
                .unwrap(),
            confined
        );
    }
}

#[test]
fn original_direction_preparation_spends_before_producing_an_enclosure() {
    use super::grid_recovery::GridWork;
    use crate::geographic::spherical_angles::predicates::OriginalDirection;
    use crate::geometry::GeometryErrorKind;
    let predicates = Predicates::new().unwrap();
    let frame = GeographicFrame::crs84();
    let point = Point::new_raw_xy(-25.25, f64::from_bits(1));
    let mut low = GridWork::new("direction", 8);
    let Err(error) = predicates.original_with_work(frame, point, &mut low) else {
        panic!("underfunded source preparation must not produce a direction");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut enough = GridWork::new("direction", 100_000);
    let bits = |direction: OriginalDirection| {
        direction
            .enclosure()
            .map(|bound| [bound.lower().to_bits(), bound.upper().to_bits()])
    };
    assert_eq!(
        bits(
            predicates
                .original_with_work(frame, point, &mut enough)
                .unwrap()
        ),
        bits(predicates.original(frame, point).unwrap())
    );
}

#[test]
fn aliased_literal_slots_charge_forward_and_inverse_exact_work() {
    use super::grid_recovery::GridWork;
    use crate::error::ErrorKind;
    use crate::geometry::GeometryErrorKind;
    let grid = Lattice::new((f64::from_bits(1), 1.0), (0.0, 0.0)).unwrap();
    let site = point(1.0, 0.0);
    let refusal = |error: crate::error::Error| {
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    };
    let mut low = GridWork::new("exact literal slot", 2);
    refusal(grid.snap(site, &mut low).unwrap_err());
    let mut low = GridWork::new("exact literal cell", 2);
    let Err(error) = grid.x.cell(site.x, &mut low) else {
        panic!("underfunded inversion must not certify a cell");
    };
    refusal(error);

    let mut funded = GridWork::new("exact literal slot and cell", 100_000);
    assert_eq!(grid.snap(site, &mut funded).unwrap(), site);
    let bounds = grid
        .x
        .grid
        .proof_axis_bounds_with_work(0, site.x, &mut funded)
        .unwrap()
        .unwrap();
    assert_eq!(
        bounds,
        grid.x.grid.proof_axis_bounds(0, site.x).unwrap().unwrap()
    );
    assert!(bounds[0].try_cmp(&ExactRational::one()).unwrap().is_lt());
    assert!(bounds[1].try_cmp(&ExactRational::one()).unwrap().is_gt());
    assert_eq!(
        grid.x
            .grid
            .axis_neighbors_with_work(0, site.x, &mut funded)
            .unwrap(),
        Some([site.x.next_down(), site.x.next_up()]),
    );
}

#[test]
fn meridian_wall_visits_own_only_the_closed_slot_and_restricted_endpoint() {
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let mut work = crate::work::Unmetered;
    let mut ends = [point(-0.5, -3.5), point(-0.5, 3.5)];
    for reverse in [false, true] {
        if reverse {
            ends.reverse();
        }
        let carrier = Carrier::new(ends, &mut work).unwrap().unwrap();
        let [owned, open] = [point(-1., 0.), point(0., 0.)];
        assert_visit(
            &carrier.visit(&grid, owned, &mut work).unwrap(),
            &Visit::Witness(0.5),
        );
        assert_visit(
            &carrier.visit(&grid, open, &mut work).unwrap(),
            &Visit::Excluded,
        );
        let mut components = carrier
            .visit_components(&grid, owned, [0.49, 0.51], &mut work)
            .unwrap();
        assert!(matches!(
            components.next(&carrier, &grid, &mut work).unwrap(),
            ComponentStep::Visit(_)
        ));
        assert_eq!(
            components.next(&carrier, &grid, &mut work).unwrap(),
            ComponentStep::Exhausted
        );
        assert_eq!(grid.snap(point(-0.5, 0.), &mut work).unwrap(), owned);
        let endpoint_cell = point(-1., -4.);
        assert_visit(
            &carrier.visit(&grid, endpoint_cell, &mut work).unwrap(),
            &Visit::Witness(if reverse { 1. } else { 0. }),
        );
        assert_visit(
            &carrier
                .visit_in(&grid, endpoint_cell, [0.01, 0.99], &mut work)
                .unwrap(),
            &Visit::Excluded,
        );
        assert_visit(
            &carrier.visit(&grid, point(-1., 4.), &mut work).unwrap(),
            &Visit::Witness(if reverse { 0. } else { 1. }),
        );
    }
}

#[test]
fn strict_latitude_exclusion_survives_an_exact_longitude_wall() {
    use super::grid_recovery::GridWork;
    let mut work = GridWork::new("longitude wall exclusion", 100_000);
    let grid = Lattice::new((1.0, 1.0), (0.5, 0.0)).unwrap();
    let carrier = Carrier::new([point(0.0, 0.0), point(2.0, 2.0)], &mut work)
        .unwrap()
        .unwrap();
    for latitude in [-1.0, 3.0] {
        assert_visit(
            &carrier
                .visit(&grid, point(-0.5, latitude), &mut work)
                .unwrap(),
            &Visit::Excluded,
        );
    }
    // Longitude enters the outer cell only at the far end, where the
    // latitude is no longer near zero. Independent whole-arc bounds overlap.
    assert_visit(
        &carrier.visit(&grid, point(2.5, 0.0), &mut work).unwrap(),
        &Visit::Excluded,
    );
    assert_visit(
        &carrier.visit(&grid, point(-0.5, 0.0), &mut work).unwrap(),
        &Visit::Witness(0.0),
    );
}

#[test]
fn sparse_cell_classification_distinguishes_bulging_and_actual_visits() {
    use crate::geometry::embedding_search::account::EvaluationBudget;

    let mut work = crate::work::Unmetered;
    let grid = Lattice::new((1.0, 1.0), (0.0, 0.0)).unwrap();
    for (latitude, expected) in [(0.4, Visit::Excluded), (0.2, Visit::Witness(0.5))] {
        let carrier = Carrier::new([point(-60.0, latitude), point(60.0, latitude)], &mut work)
            .unwrap()
            .unwrap();
        assert_visit(
            &carrier.visit(&grid, point(0.0, 0.0), &mut work).unwrap(),
            &expected,
        );
    }
    let grid = Lattice::new((2.0_f64.powi(-40), 2.0_f64.powi(-40)), (0.0, 0.0)).unwrap();
    let carrier = Carrier::new([point(0.0, 0.0), point(1.0, 0.0)], &mut work)
        .unwrap()
        .unwrap();
    let budget = EvaluationBudget::with_remaining_ticks_for_test("sparse visit", 0, 300).unwrap();
    assert_visit(
        &carrier
            .visit(&grid, point(0.5, 0.0), &mut { budget })
            .unwrap(),
        &Visit::Witness(0.5),
    );
}

#[test]
fn restricted_inverse_visits_keep_both_components_and_exclude_the_gap() {
    let mut work = crate::work::Unmetered;
    let grid = Lattice::new((100., 1.), (0., 0.125)).unwrap();
    let mut endpoints = [point(-65., 0.4), point(65., 0.4)];
    for reverse in [false, true] {
        if reverse {
            endpoints.reverse();
        }
        let carrier = Carrier::new(endpoints, &mut work).unwrap().unwrap();
        let site = point(0., 0.125);
        // Longitude ±49.5 is in the central longitude cell and below the
        // upper wall 0.625; the crest is above it. These are not one visit.
        for range in [[0.226, 0.229], [0.771, 0.774]] {
            let Visit::Witness(t) = carrier.visit_in(&grid, site, range, &mut work).unwrap() else {
                panic!("the clock bracket intersects one visit component");
            };
            assert!(range[0] <= t && t <= range[1]);
        }
        assert_visit(
            &carrier
                .visit_in(&grid, site, [0.49, 0.51], &mut work)
                .unwrap(),
            &Visit::Excluded,
        );
    }
}

#[test]
fn polar_inverse_band_visits_a_near_half_turn_without_pole_incidence() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let mut work = crate::work::Unmetered;
    for x in [(-64.0_f64).next_up(), (-64.0_f64).next_down()] {
        let source = [point(x, 70.), point(136., 80.)];
        let grid = Lattice::in_frame(frame, (1., 1.), (x + 64., 0.)).unwrap();
        assert_eq!(grid.snap(source[0], &mut work).unwrap(), source[0]);
        assert_eq!(grid.snap(source[1], &mut work).unwrap(), source[1]);
        assert_eq!(
            Carrier::minor_arc_pole(frame, source, &mut work).unwrap(),
            None
        );
        let pole = grid.pole_literal(100., &mut work).unwrap().unwrap();
        let carrier = Carrier::for_line(frame, source, &mut work)
            .unwrap()
            .unwrap();
        assert!(matches!(
            carrier.visit(&grid, pole, &mut work).unwrap(),
            Visit::Witness(_)
        ));
    }
}

#[test]
fn two_site_pole_obstruction() {
    use crate::geographic::spherical_angles::predicates::Direction;

    let mut work = crate::work::Unmetered;
    let grid = Lattice::new((180.0, 10.0), (0.0, 0.0)).unwrap();
    let carrier = Carrier::new([point(60.0, 10.0), point(120.0, 10.0)], &mut work)
        .unwrap()
        .unwrap();
    assert!(
        grid.x
            .at_most_two_sites(carrier.longitude(), &mut work)
            .unwrap()
    );
    let latitude = grid.y.cell(10.0, &mut work).unwrap().unwrap();
    assert!(carrier.inside_latitudes(latitude.inner, &mut work).unwrap());
    let pole = point(0.0, 90.0);
    assert_visit(
        &carrier.visit(&grid, pole, &mut work).unwrap(),
        &Visit::Excluded,
    );
    let [a, b] = carrier
        .endpoints
        .map(|point| crate::geometry::snap_point_to_grid(point, grid.size, grid.origin).unwrap());
    assert_eq!([a.x, a.y, b.x, b.y], [0.0, 10.0, 180.0, 10.0]);
    let predicates = Predicates::new().unwrap();
    let [a, b, pole] = [a, b, pole].map(|point| {
        predicates
            .original(GeographicFrame::crs84(), point)
            .unwrap()
    });
    let [a, b, pole] = [&a, &b, &pole].map(Direction::Original);
    assert!(predicates.on_minor_arc(a, b, pole).unwrap());
}

#[test]
fn conflict_window_nominates_a_witness_without_supplied_stations() {
    use crate::geometry::embedding_search::account::EvaluationBudget;
    let mut work =
        EvaluationBudget::with_remaining_ticks_for_test("conflict visit", 0, 1000).unwrap();
    let grid = Lattice::new((1.0, 1.0), (0.0, 0.0)).unwrap();
    let carrier = Carrier::new([point(-60.0, 0.4), point(60.0, 0.4)], &mut work)
        .unwrap()
        .unwrap();
    let [south, north] = grid.latitude_neighbors(point(0.0, 0.0), &mut work).unwrap();
    assert_visit(
        &carrier.visit(&grid, south.unwrap(), &mut work).unwrap(),
        &Visit::Excluded,
    );
    assert_visit(
        &carrier.visit(&grid, north.unwrap(), &mut work).unwrap(),
        &Visit::Witness(0.5),
    );
}

#[test]
fn small_allowance_refuses_candidate_processing_instead_of_proving_absence() {
    use crate::geometry::embedding_search::account::EvaluationBudget;
    let grid = Lattice::new((1.0, 1.0), (0.0, 0.0)).unwrap();
    let carrier = Carrier::new(
        [point(-60.0, 0.4), point(60.0, 0.4)],
        &mut crate::work::Unmetered,
    )
    .unwrap()
    .unwrap();
    let mut small =
        EvaluationBudget::with_remaining_ticks_for_test("unfunded cell", 0, 32).unwrap();
    let error = carrier
        .visit(&grid, point(0.0, 0.0), &mut small)
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::ExactEmbeddingSearchLimit { .. }
        )
    ));
    let mut funded = EvaluationBudget::new("unfunded cell", 0).unwrap();
    assert_visit(
        &carrier.visit(&grid, point(0.0, 0.0), &mut funded).unwrap(),
        &Visit::Excluded,
    );
}
