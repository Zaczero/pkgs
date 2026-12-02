//! Exact source-clock preimages of the shared nearest-slot grid rule.

use std::cmp::Ordering;

use super::AffineSnapAxis;
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::contact::point_on_segment;
use crate::geometry::{ExactDyadic, ExactRational};
use crate::work::{Unmetered, Work};

#[derive(Clone)]
pub(in crate::geometry) struct CellWall {
    pub(in crate::geometry) value: ExactRational,
    pub(in crate::geometry) closed: bool,
}

impl AffineSnapAxis {
    // One published binary64 value may alias many contiguous mathematical slots.
    // Invert its nearest-even publication interval first, then the endpoint
    // slots' half-away selection walls. Neither stage enumerates intervening slots.
    fn cell(self, site: f64) -> Result<Option<[CellWall; 2]>> {
        self.cell_with_work(site, &mut Unmetered)
    }

    fn cell_with_work(self, site: f64, work: &mut impl Work) -> Result<Option<[CellWall; 2]>> {
        let Some([lo, hi]) = self.slot_block(site, work)? else {
            return Ok(None);
        };
        let scale = ExactDyadic::from_f64(self.size);
        let origin = ExactDyadic::from_f64(self.origin);
        let axis_wall = |slot: ExactDyadic, upper, work: &mut _| -> Result<CellWall> {
            let closed = if upper {
                slot.sign() == ExactSign::Negative
            } else {
                slot.sign() == ExactSign::Positive
            };
            let offset = ExactDyadic::from_f64(if upper { 0.5 } else { -0.5 });
            let value = origin.try_clone_with_work(work)?.try_add_with_work(
                slot.try_add_with_work(offset, work)?
                    .try_product_with_work(&scale, work)?,
                work,
            )?;
            Ok(CellWall {
                value: ExactRational::from_dyadic(value),
                closed,
            })
        };
        Ok(Some([
            axis_wall(lo, false, work)?,
            axis_wall(hi, true, work)?,
        ]))
    }

    /// Inclusive mathematical slot bounds for one published literal.
    #[expect(
        clippy::float_cmp,
        reason = "exact binary64 equality on EFT-certified affine slot proves zero residual"
    )]
    fn slot_block(self, site: f64, work: &mut impl Work) -> Result<Option<[ExactDyadic; 2]>> {
        // EFT-certified single-slot fast path: when `size > 4 * ulp(site)`, at
        // most one mathematical slot can publish to `site`. If `origin + k * size`
        // evaluates via exact error-free transforms to `site` with residual
        // strictly inside the quarter-ULP interior of `site`'s nearest-even bin,
        // then `[k, k]` is proven to be the exact slot block without exact division.
        let prev = site.next_down();
        let next = site.next_up();
        if site.is_finite() && prev.is_finite() && next.is_finite() {
            let ulp_lo = site - prev;
            let ulp_hi = next - site;
            let ulp_max = ulp_lo.max(ulp_hi);
            let ulp_min = ulp_lo.min(ulp_hi);
            if self.size > 4.0 * ulp_max && ulp_min > 0.0 {
                let q = (site - self.origin) / self.size;
                let k_f = q.round();
                if k_f.is_finite() && k_f.abs() < super::FILTER_MAX_QUOTIENT {
                    use crate::geometry::numerics::product::{two_product, two_sum};
                    let (p_hi, p_lo) = two_product(k_f, self.size);
                    // Ensure `two_product` did not underflow its residual.
                    let product_exact = p_hi == 0.0 || p_hi.abs() >= 1e-290;
                    if product_exact && p_hi.is_finite() && p_lo.is_finite() {
                        let (s_hi, s_lo) = two_sum(self.origin, p_hi);
                        if s_hi == site && s_lo.abs() < 0.1 * ulp_min && p_lo.abs() < 0.1 * ulp_min
                        {
                            work.charge_into_error(1)?;
                            let k = ExactDyadic::from_f64(k_f);
                            return Ok(Some([k.clone(), k]));
                        }
                    }
                }
            }
        }
        let literal = ExactDyadic::from_f64(site);
        let scale = ExactDyadic::from_f64(self.size);
        let origin = ExactDyadic::from_f64(self.origin);
        let closed = site.to_bits() & 1 == 0;
        let publication_wall = |upper: bool, work: &mut _| -> Result<ExactDyadic> {
            let neighbor = if upper {
                site.next_up()
            } else {
                site.next_down()
            };
            if neighbor.is_finite() {
                literal
                    .try_clone_with_work(work)?
                    .try_add_with_work(ExactDyadic::from_f64(neighbor), work)?
                    .try_product_with_work(&ExactDyadic::from_f64(0.5), work)
            } else {
                literal.try_clone_with_work(work)?.try_add_with_work(
                    ExactDyadic::from_f64(f64::from_bits(
                        (1993_u64 << 52) | if upper { 0 } else { 1_u64 << 63 },
                    )),
                    work,
                )
            }
        };
        let bound = |upper, work: &mut _| -> Result<ExactDyadic> {
            let wall = publication_wall(upper, work)?.try_subtract_ref_with_work(&origin, work)?;
            let k = wall.nearest_integer_quotient_ties_away_with_work(&scale, work)?;
            let compare = k
                .try_product_with_work(&scale, work)?
                .cmp_with_work(&wall, work)?;
            if upper && (compare.is_gt() || (compare.is_eq() && !closed)) {
                k.try_subtract_with_work(ExactDyadic::one(), work)
            } else if !upper && (compare.is_lt() || (compare.is_eq() && !closed)) {
                k.try_add_with_work(ExactDyadic::one(), work)
            } else {
                Ok(k)
            }
        };
        let lo = bound(false, work)?;
        let hi = bound(true, work)?;
        if lo.cmp_with_work(&hi, work)?.is_gt() {
            return Ok(None);
        }
        Ok(Some([lo, hi]))
    }

    fn beyond_block(self, slot: ExactDyadic, higher: bool, work: &mut impl Work) -> Result<f64> {
        let step = ExactDyadic::from_i64(if higher { 1 } else { -1 });
        self.publish_slot_with_work(&slot.try_add_with_work(step, work)?, work)
    }
}

/// One held Cartesian grid with exact affine preimages and literal sites.
#[derive(Clone, Copy)]
pub(crate) struct PlanarGrid {
    origin: (f64, f64),
    size: (f64, f64),
}

#[cfg(test)]
pub(in crate::geometry) enum PlanarCellContact {
    Absent,
    Witness(ExactRational),
}

impl PlanarGrid {
    /// Build a lattice from already validated coordinate spacing and origin.
    pub(crate) const fn from_admitted(
        [sx, sy]: [crate::Positive; 2],
        [ox, oy]: [crate::Finite; 2],
    ) -> Self {
        Self::new((sx.get(), sy.get()), (ox.get(), oy.get()))
    }

    /// Stored-coordinate spacing and origin for the geographic reconstruction owner.
    pub(in crate::geometry) const fn parameters(self) -> ((f64, f64), (f64, f64)) {
        (self.size, self.origin)
    }

    /// Construct with the caller's admitted positive finite spacing and origin.
    pub(in crate::geometry) const fn new(size: (f64, f64), origin: (f64, f64)) -> Self {
        Self { origin, size }
    }

    pub(in crate::geometry) fn stored_site(
        self,
        p: crate::geometry::XY,
    ) -> Result<crate::geometry::XY> {
        Ok(crate::geometry::XY::new(
            AffineSnapAxis::new(self.origin.0, self.size.0).snap(p.x)?,
            AffineSnapAxis::new(self.origin.1, self.size.1).snap(p.y)?,
        ))
    }

    /// Quantize a stored site on the calling operation's account.
    pub(in crate::geometry) fn stored_site_with_work(
        self,
        p: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<crate::geometry::XY> {
        Ok(crate::geometry::XY::new(
            self.axis(0).snap_with_work(p.x, work)?,
            self.axis(1).snap_with_work(p.y, work)?,
        ))
    }

    pub(super) const fn axis(self, axis: usize) -> AffineSnapAxis {
        if axis == 0 {
            AffineSnapAxis::new(self.origin.0, self.size.0)
        } else {
            AffineSnapAxis::new(self.origin.1, self.size.1)
        }
    }

    /// Publish a mandatory stored native latitude.
    /// `None` proves that its nearest slot is outside geographic admission;
    /// this does not decide longitude spelling, pole identity, or routing.
    pub(in crate::geometry) fn geographic_stored_latitude_with_work(
        self,
        frame: crate::geographic::GeographicFrame,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<Option<f64>> {
        let literal = self.stored_latitude_with_work(latitude, work)?;
        Ok(crate::geographic::Latitude::try_new(frame, literal)
            .is_ok()
            .then_some(literal))
    }

    /// Publish a stored latitude without checking its geographic admissibility.
    pub(in crate::geometry) fn stored_latitude_with_work(
        self,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<f64> {
        self.axis(1).snap_with_work(latitude, work)
    }

    /// Snap stored longitude and reuse an already published latitude of this grid.
    pub(in crate::geometry) fn point_with_grid_latitude(
        self,
        point: crate::geometry::Point,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<crate::geometry::Point> {
        Ok(point.with_xy_raw(self.axis(0).snap_with_work(point.x, work)?, latitude))
    }

    pub(in crate::geometry) fn axis_literal_with_work(
        self,
        axis: usize,
        value: &ExactRational,
        work: &mut impl Work,
    ) -> Result<f64> {
        let axis = self.axis(axis);
        let (num, den) = value.parts();
        let origin = ExactDyadic::from_f64(axis.origin);
        let step = ExactDyadic::from_f64(axis.size);
        let numerator =
            num.try_subtract_ref_with_work(&origin.try_product_with_work(den, work)?, work)?;
        let denominator = step.try_product_with_work(den, work)?;
        axis.publish_slot_with_work(
            &numerator.nearest_integer_quotient_ties_away_with_work(&denominator, work)?,
            work,
        )
    }

    /// Neighbor publication after the whole literal alias block, not after a machine slot.
    pub(in crate::geometry) fn axis_neighbor_with_work(
        self,
        index: usize,
        site: f64,
        higher: bool,
        work: &mut impl Work,
    ) -> Result<Option<f64>> {
        let axis = self.axis(index);
        let Some([lo, hi]) = axis.slot_block(site, work)? else {
            return Ok(None);
        };
        axis.beyond_block(if higher { hi } else { lo }, higher, work)
            .map(Some)
    }

    /// Divide a run of published literals into two nonempty runs without
    /// stepping individual mathematical slots or splitting an alias block.
    pub(in crate::geometry) fn split_literal_axis_with_work(
        self,
        index: usize,
        [first, last]: [f64; 2],
        work: &mut impl Work,
    ) -> Result<Option<[f64; 2]>> {
        if first >= last {
            return Ok(None);
        }
        let midpoint = ExactRational::from_f64(first.midpoint(last));
        let pivot = self.axis_literal_with_work(index, &midpoint, work)?;
        let lower = if pivot >= last {
            first
        } else {
            pivot.max(first)
        };
        let Some(upper) = self.axis_neighbor_with_work(index, lower, true, work)? else {
            return Ok(None);
        };
        Ok((lower < upper && upper <= last).then_some([lower, upper]))
    }

    /// Both neighbors share one inversion and need no reconstruction of source walls.
    pub(in crate::geometry) fn axis_neighbors_with_work(
        self,
        index: usize,
        site: f64,
        work: &mut impl Work,
    ) -> Result<Option<[f64; 2]>> {
        let axis = self.axis(index);
        let Some([lo, hi]) = axis.slot_block(site, work)? else {
            return Ok(None);
        };
        Ok(Some([
            axis.beyond_block(lo, false, work)?,
            axis.beyond_block(hi, true, work)?,
        ]))
    }

    /// Exact source ownership, including ties, for a published axis literal.
    /// The affine axis coalesces the entire nearest-even slot block first.
    pub(in crate::geometry) fn literal_axis_walls_with_work(
        self,
        axis: usize,
        site: f64,
        work: &mut impl Work,
    ) -> Result<Option<[CellWall; 2]>> {
        self.axis(axis).cell_with_work(site, work)
    }

    /// Closed literal cell bounds, for proof transport only (not visit admission).
    pub(in crate::geometry) fn proof_axis_bounds(
        self,
        axis: usize,
        site: f64,
    ) -> Result<Option<[ExactRational; 2]>> {
        self.proof_axis_bounds_with_work(axis, site, &mut Unmetered)
    }

    pub(in crate::geometry) fn proof_axis_bounds_with_work(
        self,
        axis: usize,
        site: f64,
        work: &mut impl Work,
    ) -> Result<Option<[ExactRational; 2]>> {
        Ok(self
            .literal_axis_walls_with_work(axis, site, work)?
            .map(|walls| walls.map(|wall| wall.value)))
    }

    /// Test the closure of a literal cell only for proof attachment. A wall
    /// belongs to both closed cells here; source nomination still uses the
    /// authored half-away membership in `contact`.
    pub(in crate::geometry) fn proof_cell_contains(
        self,
        site: crate::geometry::XY,
        exact: &[ExactRational; 2],
    ) -> Result<bool> {
        for ((literal, origin, size), value) in [
            (site.x, self.origin.0, self.size.0),
            (site.y, self.origin.1, self.size.1),
        ]
        .into_iter()
        .zip(exact)
        {
            let Some([lo, hi]) = AffineSnapAxis::new(origin, size).cell(literal)? else {
                return Ok(false);
            };
            if value.try_cmp(&lo.value)?.is_lt() || value.try_cmp(&hi.value)?.is_gt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(in crate::geometry) fn exact_site(
        self,
        [x, y]: [&ExactRational; 2],
    ) -> Result<(crate::geometry::XY, [ExactDyadic; 2])> {
        self.oriented_site([x, y], [0.0, 0.0], &mut Unmetered)
    }

    fn oriented_site(
        self,
        [x, y]: [&ExactRational; 2],
        [dx, dy]: [f64; 2],
        work: &mut impl Work,
    ) -> Result<(crate::geometry::XY, [ExactDyadic; 2])> {
        let select = |value: &ExactRational,
                      origin,
                      size,
                      toward: f64,
                      work: &mut _|
         -> Result<(f64, ExactDyadic)> {
            let axis = AffineSnapAxis::new(origin, size);
            let origin = ExactDyadic::from_f64(axis.origin);
            let size = ExactDyadic::from_f64(axis.size);
            let (num, den) = value.parts();
            let numerator =
                num.try_subtract_ref_with_work(&origin.try_product_with_work(den, work)?, work)?;
            let denominator = size.try_product_with_work(den, work)?;
            let mut k =
                numerator.nearest_integer_quotient_ties_away_with_work(&denominator, work)?;
            if toward != 0.0 {
                let half = ExactDyadic::from_f64(0.5_f64.copysign(toward));
                let wall = k
                    .try_clone_with_work(work)?
                    .try_add_with_work(half, work)?
                    .try_product_with_work(&denominator, work)?;
                if wall.cmp_with_work(&numerator, work)?.is_eq() {
                    k =
                        k.try_add_with_work(ExactDyadic::from_f64(1.0_f64.copysign(toward)), work)?;
                }
            }
            let snapped = axis.publish_slot_with_work(&k, work)?;
            Ok((snapped, k))
        };
        let (x, kx) = select(x, self.origin.0, self.size.0, dx, work)?;
        let (y, ky) = select(y, self.origin.1, self.size.1, dy, work)?;
        Ok((crate::geometry::XY::new(x, y), [kx, ky]))
    }

    /// Read the exact source clock, or its one-sided site immediately after it.
    pub(in crate::geometry) fn source_site(
        self,
        edge: crate::geometry::Segment,
        t: &ExactRational,
        after: bool,
    ) -> Result<(crate::geometry::XY, [ExactDyadic; 2])> {
        self.source_site_with_work(
            edge,
            t,
            if after {
                Ordering::Greater
            } else {
                Ordering::Equal
            },
            &mut Unmetered,
        )
    }

    fn source_site_with_work(
        self,
        edge: crate::geometry::Segment,
        t: &ExactRational,
        direction: Ordering,
        work: &mut impl Work,
    ) -> Result<(crate::geometry::XY, [ExactDyadic; 2])> {
        let ordinate = |a, b, work: &mut _| -> Result<ExactRational> {
            let a = ExactRational::from_f64(a);
            a.try_add_with_work(
                &ExactRational::from_f64(b)
                    .try_subtract_with_work(&a, work)?
                    .try_product_with_work(t, work)?,
                work,
            )
        };
        let (a, b) = (edge.start, edge.end);
        let toward = match direction {
            Ordering::Greater => [b.x - a.x, b.y - a.y],
            Ordering::Less => [a.x - b.x, a.y - b.y],
            Ordering::Equal => [0.0, 0.0],
        };
        let x = ordinate(a.x, b.x, work)?;
        let y = ordinate(a.y, b.y, work)?;
        self.oriented_site([&x, &y], toward, work)
    }

    /// Exact inverse of a published literal along the admitted carrier.
    pub(in crate::geometry) fn literal_interval(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
    ) -> Result<Option<[CellWall; 2]>> {
        self.literal_interval_with_work(edge, limits, site, &mut Unmetered)
    }

    /// Exact directed literal interval, charging inversion before arithmetic.
    pub(in crate::geometry) fn literal_interval_with_work(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<Option<[CellWall; 2]>> {
        // Sound conservative binary64 reject filter: when both grid spacings
        // exceed 4*ulp(site) and all values lie inside the overflow/underflow-
        // free normal band, every point (x, y) in cell(site) satisfies
        // |x - site.x| <= 0.75 * sx and |y - site.y| <= 0.75 * sy. If the
        // line's cross product at `site` exceeds the box support plus rounding
        // slack, the exact preimage is provably empty.
        let (ax_f, ay_f, bx_f, by_f) = (edge.start.x, edge.start.y, edge.end.x, edge.end.y);
        let (sx, sy) = (self.axis(0).size, self.axis(1).size);
        let (ox, oy) = (self.axis(0).origin, self.axis(1).origin);
        let max_coord = ax_f
            .abs()
            .max(ay_f.abs())
            .max(bx_f.abs())
            .max(by_f.abs())
            .max(site.x.abs())
            .max(site.y.abs())
            .max(ox.abs())
            .max(oy.abs());
        if max_coord <= 1e100 && (1e-100..=1e100).contains(&sx) && (1e-100..=1e100).contains(&sy) {
            let ulp_x = (site.x.next_up() - site.x).max(site.x - site.x.next_down());
            let ulp_y = (site.y.next_up() - site.y).max(site.y - site.y.next_down());
            if sx > 4.0 * ulp_x && sy > 4.0 * ulp_y {
                let hx = 0.75 * sx;
                let hy = 0.75 * sy;
                let dx = bx_f - ax_f;
                let dy = by_f - ay_f;
                let px = site.x - ax_f;
                let py = site.y - ay_f;
                let cross = (px * dy - py * dx).abs();
                let bound = hx * dy.abs()
                    + hy * dx.abs()
                    + 1e-12 * (px.abs() * dy.abs() + py.abs() * dx.abs());
                if cross > bound {
                    work.charge_into_error(1)?;
                    return Ok(None);
                }
            }
        }
        let [ax, ay, bx, by] = [ax_f, ay_f, bx_f, by_f].map(ExactRational::from_f64);
        let x = ax_f.partial_cmp(&bx_f).expect("admitted carrier");
        let y = ay_f.partial_cmp(&by_f).expect("admitted carrier");
        self.preimage_on_axes([(&ax, &bx, x), (&ay, &by, y)], limits, site, work)
    }

    /// Advance by literal publication, without choosing any representative clock.
    pub(in crate::geometry) fn next_literal(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        self.next_literal_with_work(edge, limits, site, &mut Unmetered)
    }

    /// Advance one visited literal and return its exact inverse interval.
    pub(in crate::geometry) fn next_literal_with_work(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        self.step_source_literal(edge, limits, site, true, work)
    }

    /// Retreat one visited literal, returning its inverse in original clock order.
    pub(in crate::geometry) fn previous_literal(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        self.step_source_literal(edge, limits, site, false, &mut Unmetered)
    }

    fn step_source_literal(
        self,
        edge: crate::geometry::Segment,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        forward: bool,
        work: &mut impl Work,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        self.advance_literal(
            limits,
            site,
            forward,
            |site, work| self.literal_interval_with_work(edge, limits, site, work),
            |t, beyond, work| {
                let direction = match (beyond, forward) {
                    (false, _) => Ordering::Equal,
                    (true, true) => Ordering::Greater,
                    (true, false) => Ordering::Less,
                };
                self.source_site_with_work(edge, t, direction, work)
                    .map(|(site, _)| site)
            },
            work,
        )
    }

    /// Advance within one exact signed affine sheet. Sheet transitions
    /// are owned by the caller, never by quantization.
    pub(in crate::geometry) fn next_literal_on_exact_carrier(
        self,
        carrier: [[&ExactRational; 2]; 2],
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        self.advance_literal(
            limits,
            site,
            true,
            |site, work| self.literal_interval_on_exact_carrier(carrier, limits, site, work),
            |t, after, work| self.literal_at_exact_carrier(carrier, t, after, work),
            work,
        )
    }

    /// Seed a signed sheet at an exact clock, either at the wall or in its
    /// forward one-sided germ. This does not install a route station.
    pub(in crate::geometry) fn literal_at_exact_carrier(
        self,
        [[ax, ay], [bx, by]]: [[&ExactRational; 2]; 2],
        t: &ExactRational,
        after: bool,
        work: &mut impl Work,
    ) -> Result<crate::geometry::XY> {
        let evaluate = |a: &ExactRational, b: &ExactRational, work: &mut _| -> Result<_> {
            let delta = b.try_subtract_with_work(a, work)?;
            let sign = if after {
                match delta.try_cmp_with_work(&ExactRational::zero(), work)? {
                    Ordering::Less => -1.0,
                    Ordering::Equal => 0.0,
                    Ordering::Greater => 1.0,
                }
            } else {
                0.0
            };
            Ok((
                a.try_add_with_work(&delta.try_product_with_work(t, work)?, work)?,
                sign,
            ))
        };
        let (x, dx) = evaluate(ax, bx, work)?;
        let (y, dy) = evaluate(ay, by, work)?;
        self.oriented_site([&x, &y], [dx, dy], work)
            .map(|(site, _)| site)
    }

    fn advance_literal<W: Work>(
        self,
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        forward: bool,
        inverse: impl Fn(crate::geometry::XY, &mut W) -> Result<Option<[CellWall; 2]>>,
        site_at: impl Fn(&ExactRational, bool, &mut W) -> Result<crate::geometry::XY>,
        work: &mut W,
    ) -> Result<Option<(crate::geometry::XY, [CellWall; 2])>> {
        work.charge_into_error(1)?;
        let Some([lo, hi]) = inverse(site, work)? else {
            return Ok(None);
        };
        let (exit, end) = if forward {
            let end = hi.value.try_cmp_with_work(limits[1], work)?;
            (hi, end)
        } else {
            let end = limits[0].try_cmp_with_work(&lo.value, work)?;
            (lo, end)
        };
        if end.is_gt() || (end.is_eq() && exit.closed) {
            return Ok(None);
        }
        let next = site_at(&exit.value, exit.closed, work)?;
        let Some(walls) = inverse(next, work)? else {
            return Ok(None);
        };
        if next == site {
            return Err(crate::geometry::GeometryErrorKind::message(
                "literal cursor did not advance",
            ));
        }
        Ok(Some((next, walls)))
    }

    /// Invert the actual quantizer along an original affine carrier, in the
    /// supplied closed source-clock interval. This operates on continuous
    /// exact source positions, not their rounded binary64 projections.
    #[cfg(test)]
    pub(in crate::geometry) fn contact(
        self,
        edge: crate::geometry::Segment,
        [lo, hi]: [&ExactRational; 2],
        site: crate::geometry::XY,
    ) -> Result<PlanarCellContact> {
        use PlanarCellContact::{Absent, Witness};
        Ok(
            match self.literal_interval_with_work(edge, [lo, hi], site, &mut Unmetered)? {
                None => Absent,
                Some([lower, upper]) => {
                    if lower.value.try_cmp(&upper.value)?.is_eq() {
                        Witness(lower.value)
                    } else {
                        Witness(
                            lower.value.try_midpoint_with_work(
                                &upper.value,
                                &mut crate::work::Unmetered,
                            )?,
                        )
                    }
                },
            },
        )
    }

    /// Identical (or reflected) axis maps on a matching source carrier
    /// publish identical (or reflected) coordinates, including at ties.
    pub(in crate::geometry) fn synchronizes_axes(self, edge: crate::geometry::Segment) -> bool {
        use crate::geometry::same_topological_coordinate as same;
        same(self.size.0, self.size.1)
            && [1.0, -1.0].into_iter().any(|sign| {
                same(self.origin.0, sign * self.origin.1)
                    && same(edge.start.x, sign * edge.start.y)
                    && same(edge.end.x, sign * edge.end.y)
            })
    }

    /// Prove an interval has no way to leave the literal chord. For an axial
    /// chord, monotonicity keeps the fixed published ordinate constant and
    /// permits arbitrarily many intermediate sites on the chord. Synchronized
    /// axes and adjacent preimages also admit compact proofs. For other shared
    /// candidates consult exact literal transitions only until an off-chord
    /// witness is found or the interval closes.
    pub(in crate::geometry) fn forces_link(
        self,
        edge: crate::geometry::Segment,
        mut limits: [&ExactRational; 2],
        mut sites: [crate::geometry::XY; 2],
    ) -> Result<bool> {
        use crate::geometry::same_topological_coordinate as same;

        if sites[0] == sites[1] {
            return Ok(false);
        }
        if limits[0].try_cmp(limits[1])?.is_gt() {
            limits.swap(0, 1);
            sites.swap(0, 1);
        }
        if self.source_site(edge, limits[0], false)?.0 != sites[0]
            || self.source_site(edge, limits[1], false)?.0 != sites[1]
        {
            return Ok(false);
        }
        if same(sites[0].x, sites[1].x) || same(sites[0].y, sites[1].y) {
            return Ok(true);
        }
        if self.synchronizes_axes(edge) {
            return Ok(true);
        }
        if let Some([_, left]) =
            self.literal_interval_with_work(edge, limits, sites[0], &mut Unmetered)?
            && let Some([right, _]) =
                self.literal_interval_with_work(edge, limits, sites[1], &mut Unmetered)?
            && left.value.try_cmp(&right.value)?.is_eq()
            && (left.closed || right.closed)
        {
            return Ok(true);
        }
        let mut site = sites[0];
        while let Some((next, _)) = self.next_literal(edge, limits, site)? {
            if !point_on_segment(next, sites[0], sites[1]) {
                return Ok(false);
            }
            site = next;
        }
        Ok(true)
    }

    /// Invert the literal along an exact affine carrier. Periodic chart
    /// callers supply endpoint aliases and restrict the original clock to
    /// the corresponding sheet, without rounding the translated endpoints.
    pub(in crate::geometry) fn literal_interval_on_exact_carrier(
        self,
        [[ax, ay], [bx, by]]: [[&ExactRational; 2]; 2],
        limits: [&ExactRational; 2],
        site: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<Option<[CellWall; 2]>> {
        let x = ax.try_cmp_with_work(bx, work)?;
        let y = ay.try_cmp_with_work(by, work)?;
        self.preimage_on_axes([(ax, bx, x), (ay, by, y)], limits, site, work)
    }

    fn preimage_on_axes(
        self,
        axes: [(&ExactRational, &ExactRational, std::cmp::Ordering); 2],
        [lo, hi]: [&ExactRational; 2],
        site: crate::geometry::XY,
        work: &mut impl Work,
    ) -> Result<Option<[CellWall; 2]>> {
        work.charge_into_error(1)?;
        let mut lower = CellWall {
            value: lo.try_clone_with_work(work)?,
            closed: true,
        };
        let mut upper = CellWall {
            value: hi.try_clone_with_work(work)?,
            closed: true,
        };
        for (axis, ((a, b, order), q)) in axes.into_iter().zip([site.x, site.y]).enumerate() {
            work.charge_into_error(1)?;
            let Some(mut walls) = self.axis(axis).cell_with_work(q, work)? else {
                return Ok(None);
            };
            if order.is_eq() {
                let lo = a.try_cmp_with_work(&walls[0].value, work)?;
                let hi = a.try_cmp_with_work(&walls[1].value, work)?;
                if lo.is_lt()
                    || hi.is_gt()
                    || (lo.is_eq() && !walls[0].closed)
                    || (hi.is_eq() && !walls[1].closed)
                {
                    return Ok(None);
                }
                continue;
            }
            if order.is_gt() {
                walls.swap(0, 1);
            }
            let delta = b.try_subtract_with_work(a, work)?;
            let [mut start, mut end] = walls;
            start.value = start
                .value
                .try_subtract_with_work(a, work)?
                .try_quotient_with_work(&delta, work)?;
            end.value = end
                .value
                .try_subtract_with_work(a, work)?
                .try_quotient_with_work(&delta, work)?;
            match start.value.try_cmp_with_work(&lower.value, work)? {
                Ordering::Greater => lower = start,
                Ordering::Equal => lower.closed &= start.closed,
                Ordering::Less => {},
            }
            match end.value.try_cmp_with_work(&upper.value, work)? {
                Ordering::Less => upper = end,
                Ordering::Equal => upper.closed &= end.closed,
                Ordering::Greater => {},
            }
        }
        Ok(match lower.value.try_cmp_with_work(&upper.value, work)? {
            Ordering::Less => Some([lower, upper]),
            Ordering::Equal if lower.closed && upper.closed => Some([lower, upper]),
            Ordering::Greater | Ordering::Equal => None,
        })
    }
}

#[test]
fn shifted_wall_is_the_exact_authored_tie() {
    let axis = AffineSnapAxis::new(-1.0, 1.0);
    let [_, inf] = axis.cell(1.0).unwrap().unwrap();
    let [sup, _] = axis.cell(2.0).unwrap().unwrap();
    assert_eq!(inf.value, ExactRational::from_f64(1.5));
    assert_eq!(sup.value, inf.value);
    assert!(!inf.closed && sup.closed);
}

#[test]
fn literal_cell_can_alias_more_than_one_slot() {
    let tiny = f64::from_bits(1);
    let axis = AffineSnapAxis::new(0.0, tiny);
    let [lo, hi] = axis.cell(f64::MAX).unwrap().unwrap();
    let literal = ExactRational::from_f64(f64::MAX);
    assert!(lo.value.try_cmp(&literal).unwrap().is_lt());
    assert!(hi.value.try_cmp(&literal).unwrap().is_gt());
    assert_eq!(axis.snap(f64::MAX).unwrap(), f64::MAX);
}

#[test]
fn opposite_exact_ties_make_a_singleton_third_site() {
    use crate::geometry::{Segment, XY};
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let ends = [XY::new(0.0, 1.0), XY::new(1.0, 0.0)];
    let edge = Segment {
        start: ends[0],
        end: ends[1],
    };
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    let PlanarCellContact::Witness(t) = grid
        .contact(edge, [&zero, &one], XY::new(1.0, 1.0))
        .unwrap()
    else {
        panic!("tie site missing");
    };
    assert_eq!(t, ExactRational::from_f64(0.5));
    assert!(!grid.forces_link(edge, [&zero, &one], ends).unwrap());
}

#[test]
fn planner_retains_the_integrated_quantizers_literal_and_preimage() {
    let tiny = f64::from_bits(1);
    for (origin, spacing) in [(0.0, tiny), (-0.75, 0.5), (0.75, 0.5), (f64::MAX, f64::MAX)] {
        let axis = AffineSnapAxis::new(origin, spacing);
        let grid = PlanarGrid::new((spacing, spacing), (origin, origin));
        for x in [
            -f64::MAX,
            -1.0,
            (-0.5_f64).next_up(),
            -0.5,
            -tiny,
            0.0,
            tiny,
            0.5,
            0.5_f64.next_up(),
            1.0,
            f64::MAX,
        ] {
            let p = crate::geometry::XY::new(x, x);
            let exact = ExactRational::from_f64(x);
            match (axis.snap(x), grid.exact_site([&exact, &exact])) {
                (Ok(scalar), Ok((literal, _))) => {
                    assert!(crate::geometry::same_topological_coordinate(
                        scalar, literal.x
                    ));
                    let edge = crate::geometry::Segment { start: p, end: p };
                    assert!(matches!(
                        grid.contact(
                            edge,
                            [&ExactRational::zero(), &ExactRational::one()],
                            literal
                        )
                        .unwrap(),
                        PlanarCellContact::Witness(_)
                    ));
                },
                (Err(scalar), Err(planner)) => {
                    assert!(matches!(
                        scalar.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableGridCoordinate
                        )
                    ));
                    assert!(matches!(
                        planner.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableGridCoordinate
                        )
                    ));
                },
                outcome => panic!("mismatched scalar and planner publication: {outcome:?}"),
            }
        }
    }
}

#[test]
fn literal_cursor_reverses_an_owned_singleton() {
    use crate::geometry::constructive::PlanarGrid;
    use crate::geometry::{Segment, XY};

    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let a = XY::new(-1.0, 0.0);
    let b = XY::new(0.0, 1.0);
    let edge = Segment { start: a, end: b };
    let lo = ExactRational::zero();
    let hi = ExactRational::one();
    let limits = [&lo, &hi];
    let (before, left) = grid.next_literal(edge, limits, a).unwrap().unwrap();
    let (after, right) = grid.previous_literal(edge, limits, b).unwrap().unwrap();
    // At t=1/2, x still belongs to the preceding column and y already
    // belongs to the following row. The singleton is visited both ways.
    assert_eq!(before, XY::new(-1.0, 1.0));
    assert_eq!(after, before);
    for wall in left.into_iter().chain(right) {
        assert!(wall.closed);
        assert!(
            wall.value
                .try_cmp(&ExactRational::from_f64(0.5))
                .unwrap()
                .is_eq()
        );
    }
    assert_eq!(
        grid.next_literal(edge, limits, before).unwrap().unwrap().0,
        b
    );
    assert_eq!(
        grid.previous_literal(edge, limits, after)
            .unwrap()
            .unwrap()
            .0,
        a
    );
    assert!(grid.previous_literal(edge, limits, a).unwrap().is_none());
}
