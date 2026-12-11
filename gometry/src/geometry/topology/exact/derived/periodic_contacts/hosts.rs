//! Host-conflict retries over a fixed, prepared periodic Chart drawing.
//!
//! Ordinary siblings and shared schedules run before same-host continuations.
//! Each candidate retains its certified prefix and original source clocks.

mod cap;

use std::collections::VecDeque;
use std::rc::Rc;

use super::super::{AnchoredGridCursor, ChartGridStation, RetryFrontier, WrappedGridCursor};
use super::{
    CompoundSharedConflict, ExactChartPoint, ExactGeographicChartInventory, ExactQuotientKey,
    ExactRational, InitialShared, JointGridCursor, NodedExactChart, PeriodicGap,
    PeriodicMovedSource, PeriodicStation, PeriodicStationKind, PeriodicVisit, PeriodicVisits,
    QuotientNodeId, Result, Review, SourceEdgeId, compare_quotient_keys_with_work,
    quotient_key_with_work, source_chart_point,
};
use crate::collections::try_partition_point;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::segments::ordering;
use crate::geometry::{Point, Segment, XY};
use crate::work::Work;

/// One new visit in an implicated original edge's directed station word.
struct PeriodicHostChoice {
    source: SourceEdgeId,
    at: usize,
    wrapped: bool,
    parent: Rc<PeriodicVisits>,
    conflict: Option<usize>,
    shared: Option<Rc<CompoundSharedConflict>>,
    cap: Option<cap::CapHost>,
    cursor: JointGridCursor,
}

/// Source-backed descendants retained until the operation drains its strict
/// routes. Each entry keeps the seed that identifies the immutable bundles.
#[derive(Default)]
pub(in crate::geometry::topology) struct DeferredPeriodicHosts(VecDeque<DeferredHost>);

/// Same-host continuation preserved behind the strict retry frontier.
struct DeferredHost {
    /// A cap-side mismatch cannot advance, but only native review may authorize a second bend.
    needs_review: bool,
    seed: Rc<PeriodicVisits>,
    visits: Rc<PeriodicVisits>,
    ordinal: usize,
    source: SourceEdgeId,
}

/// The carrier roster that authorizes a retry on the prepared drawing.
pub(in crate::geometry::topology) enum PeriodicRetryStart<'a> {
    /// Explicit carriers, with an optional first host whose original location changed.
    Carriers {
        first_conflict: Option<usize>,
        targets: &'a [SourceEdgeId],
    },
    /// A shared interval conflict names its own complete carrier roster.
    Compound(CompoundSharedConflict),
}

/// Native review may attribute a retry to the first isolated host change.
pub(in crate::geometry::topology) enum PeriodicHostReview<T> {
    Accepted(T),
    Changed {
        ordinal: usize,
        targets: Vec<SourceEdgeId>,
    },
    Declined,
}

impl ExactGeographicChartInventory {
    /// Explore repairs that preserve the already certified prefix of point
    /// hosts. Unresolved coupled repairs requiring regressions within that
    /// prefix are not evidence of incompatibility.
    pub(in crate::geometry::topology) fn retry_signed_grid_route<T, W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        first_conflict: Option<usize>,
        targets: &[SourceEdgeId],
        grid: PlanarGrid,
        allow_shared: bool,
        mut certify: impl FnMut(
            &NodedExactChart,
            &[Option<QuotientNodeId>],
            &mut W,
        ) -> Result<PeriodicHostReview<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, Vec<bool>, T)>> {
        let mut deferred = DeferredPeriodicHosts::default();
        let result = self.retry_signed_grid_route_from(
            prepared,
            &[],
            PeriodicRetryStart::Carriers {
                first_conflict,
                targets,
            },
            grid,
            allow_shared,
            &mut deferred,
            &mut certify,
            work,
        )?;
        if result.is_some() {
            return Ok(result);
        }
        self.resume_signed_grid_hosts(
            prepared,
            grid,
            allow_shared,
            deferred,
            |chart, mapping, _, work| certify(chart, mapping, work),
            work,
        )
    }

    /// Continue with an already certified shared-visit prefix. Hosts may
    /// still differ, but no retry may discard the supplied visits.
    pub(in crate::geometry::topology) fn retry_signed_grid_route_from<T, W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        seed: &[Rc<PeriodicVisit>],
        start: PeriodicRetryStart<'_>,
        grid: PlanarGrid,
        allow_shared: bool,
        deferred: &mut DeferredPeriodicHosts,
        certify: impl FnMut(
            &NodedExactChart,
            &[Option<QuotientNodeId>],
            &mut W,
        ) -> Result<PeriodicHostReview<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, Vec<bool>, T)>> {
        work.charge_product_into_error(seed.len(), 1)?;
        let seed = Rc::new(seed.to_vec());
        let retry = HostRetry {
            inventory: self,
            prepared,
            grid,
            allow_shared,
        };
        let mut frontier = RetryFrontier::new();
        match start {
            PeriodicRetryStart::Carriers {
                first_conflict,
                targets,
            } => {
                retry.queue(&seed, first_conflict, None, targets, &mut frontier, work)?;
            },
            PeriodicRetryStart::Compound(conflict) => {
                let shared = Rc::new(conflict);
                retry.queue(
                    &seed,
                    None,
                    Some(&shared),
                    &shared.targets,
                    &mut frontier,
                    work,
                )?;
            },
        }
        retry.run(&seed, &mut frontier, deferred, certify, work)
    }

    /// Resume the operation's lazy FIFO only after sibling shared schedules
    /// and all strict ordinary candidates have had their chance.
    pub(in crate::geometry::topology) fn resume_signed_grid_hosts<T, W: Work>(
        &self,
        prepared: &PeriodicMovedSource,
        grid: PlanarGrid,
        allow_shared: bool,
        mut deferred: DeferredPeriodicHosts,
        mut certify: impl FnMut(
            &NodedExactChart,
            &[Option<QuotientNodeId>],
            bool,
            &mut W,
        ) -> Result<PeriodicHostReview<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, Vec<bool>, T)>> {
        let retry = HostRetry {
            inventory: self,
            prepared,
            grid,
            allow_shared,
        };
        while let Some(DeferredHost {
            needs_review,
            seed,
            visits,
            ordinal,
            source,
        }) = deferred.0.pop_front()
        {
            work.charge_into_error(1)?;
            if needs_review {
                let Some(drawing) = self.realize_periodic_move(
                    prepared,
                    &visits,
                    grid,
                    None,
                    allow_shared,
                    false,
                    work,
                )?
                else {
                    continue;
                };
                let PeriodicHostReview::Changed {
                    ordinal: changed,
                    targets,
                } = certify(&drawing.chart, &drawing.stations, !seed.is_empty(), work)?
                else {
                    continue;
                };
                work.charge_product_into_error(targets.len(), 1)?;
                if changed != ordinal || !targets.contains(&source) {
                    continue;
                }
            }
            let mut frontier = RetryFrontier::new();
            retry.queue(&visits, Some(ordinal), None, &[source], &mut frontier, work)?;
            let result = retry.run(
                &seed,
                &mut frontier,
                &mut deferred,
                |chart, mapping, work| certify(chart, mapping, !seed.is_empty(), work),
                work,
            )?;
            if result.is_some() {
                return Ok(result);
            }
        }
        Ok(None)
    }
}

/// One retry operation's immutable source and realization policy.
struct HostRetry<'a> {
    inventory: &'a ExactGeographicChartInventory,
    prepared: &'a PeriodicMovedSource,
    grid: PlanarGrid,
    allow_shared: bool,
}

impl HostRetry<'_> {
    /// Realize and certify candidates in the shared retry frontier's order.
    fn run<T, W: Work>(
        &self,
        seed: &Rc<PeriodicVisits>,
        frontier: &mut RetryFrontier<PeriodicHostChoice>,
        deferred: &mut DeferredPeriodicHosts,
        mut certify: impl FnMut(
            &NodedExactChart,
            &[Option<QuotientNodeId>],
            &mut W,
        ) -> Result<PeriodicHostReview<T>>,
        work: &mut W,
    ) -> Result<Option<(NodedExactChart, Vec<bool>, T)>> {
        let Self {
            inventory,
            prepared,
            grid,
            allow_shared,
        } = *self;
        let west = ExactRational::zero();
        let turn = ExactRational::from_f64(inventory.frame.longitude().period());
        frontier.resolve(
            work,
            |choice, work| match &mut choice.cursor {
                JointGridCursor::Principal(cursor) => cursor.step(grid, work),
                JointGridCursor::Wrapped(cursor) => cursor.step(grid, &west, work),
            },
            |choice| {
                (
                    choice.source,
                    choice.at,
                    choice.wrapped,
                    Rc::clone(&choice.parent),
                    choice.conflict,
                    choice.shared.clone(),
                    choice.cap,
                )
            },
            |((source, at, wrapped, parent, conflict, shared, cap), knot), frontier, work| {
                let source_index = source.0 as usize;
                let gap = PeriodicGap {
                    source: source_index,
                    at,
                };
                // The bundled atom word is fixed in a continuation. A
                // unilateral knot inside one of its edited links is not a
                // candidate for preserving that bundle.
                for visit in seed.iter() {
                    work.charge_into_error(1)?;
                    if visit.gap == gap {
                        return Ok(Review::Decline);
                    }
                }
                let mut site = source_chart_point(inventory.frame, knot.point);
                let key = quotient_key_with_work(inventory.frame, &site, work)?;
                if !matches!(key, ExactQuotientKey::Coordinate(_)) {
                    return Ok(Review::Decline);
                }
                let lo = try_partition_point(&prepared.images, |(existing, _)| {
                    Ok(compare_quotient_keys_with_work(existing, &key, work)?.is_lt())
                })?;
                if let Some((existing, _)) = prepared.images.get(lo)
                    && compare_quotient_keys_with_work(existing, &key, work)?.is_eq()
                {
                    return Ok(Review::Decline);
                }
                let mut duplicate = false;
                for prior in parent.iter() {
                    work.charge_into_error(1)?;
                    if compare_quotient_keys_with_work(&prior.key, &key, work)?.is_eq() {
                        duplicate = true;
                        break;
                    }
                }
                if duplicate {
                    return Ok(Review::Decline);
                }
                if wrapped {
                    let x = knot.point.x;
                    let [start, _] = prepared.geometry.edge_endpoints(source_index);
                    let start = start.x.round_with_work(work)?;
                    if start > 0. && x < 0. {
                        site.x = site.x.try_add_with_work(&turn, work)?;
                    }
                    if start < 0. && x > 0. {
                        site.x = site.x.try_subtract_with_work(&turn, work)?;
                    }
                }
                let mark = PeriodicStation {
                    site,
                    clock: knot.clock,
                    kind: PeriodicStationKind::Retained { roots: 0 },
                };
                // One new visit, plus all retained visits in the Vec.
                work.charge_product_into_error(parent.len().wrapping_add(1), 3)?;
                let mut visits = parent.as_ref().clone();
                visits.push(Rc::new(PeriodicVisit {
                    gap,
                    mark,
                    key,
                    contact: None,
                }));
                ordering::try_sort_by_with_work(&mut visits, work, |a, b, work| {
                    let by_link = a.gap.cmp(&b.gap);
                    if by_link.is_eq() {
                        a.mark.clock.try_cmp_with_work(&b.mark.clock, work)
                    } else {
                        Ok(by_link)
                    }
                })?;
                if let (Some(cap), Some(ordinal)) = (cap, conflict)
                    && cap.misses(prepared, source_index, ordinal, &visits, work)?
                {
                    work.charge_into_error(1)?;
                    deferred.0.push_back(DeferredHost {
                        needs_review: true,
                        seed: Rc::clone(seed),
                        visits: Rc::new(visits),
                        ordinal,
                        source,
                    });
                    return Ok(Review::Decline);
                }
                let mut intermediate = InitialShared::None;
                let ledger = shared.as_ref().map(|_| &mut intermediate);
                let Some(super::RealizedPeriodicMove {
                    chart,
                    synthetic,
                    stations: mapping,
                }) = inventory.realize_periodic_move(
                    prepared,
                    &visits,
                    grid,
                    ledger,
                    allow_shared,
                    false,
                    work,
                )?
                else {
                    if let (Some(previous), InitialShared::Compound(next)) = (shared, intermediate)
                        && next.strictly_reduces(&previous, work)?
                    {
                        let next = Rc::new(next);
                        self.queue(
                            &Rc::new(visits),
                            None,
                            Some(&next),
                            &next.targets,
                            frontier,
                            work,
                        )?;
                    }
                    return Ok(Review::Decline);
                };
                match certify(&chart, &mapping, work)? {
                    PeriodicHostReview::Accepted(native) => {
                        return Ok(Review::Accept((chart, synthetic, native)));
                    },
                    PeriodicHostReview::Changed { ordinal, targets }
                        if conflict.is_none_or(|prior| ordinal > prior) =>
                    {
                        self.queue(
                            &Rc::new(visits),
                            Some(ordinal),
                            None,
                            &targets,
                            frontier,
                            work,
                        )?;
                    },
                    PeriodicHostReview::Changed { ordinal, targets }
                        if conflict == Some(ordinal) =>
                    {
                        // A source-backed visit can prepare a second bend
                        // while preserving the protected prefix. Retain only
                        // continuations on this still-implicated carrier.
                        // A shared leaf must yield to sibling schedules
                        // before exploring non-progressing descendants.
                        work.charge_product_into_error(targets.len(), 1)?;
                        if targets.contains(&source) {
                            work.charge_into_error(1)?;
                            deferred.0.push_back(DeferredHost {
                                needs_review: false,
                                seed: Rc::clone(seed),
                                visits: Rc::new(visits),
                                ordinal,
                                source,
                            });
                        }
                    },
                    PeriodicHostReview::Changed { .. } | PeriodicHostReview::Declined => {},
                }
                Ok(Review::Decline)
            },
        )
    }

    /// Queue visits only within the target edges and their remaining clock gaps.
    fn queue<W: Work>(
        &self,
        parent: &Rc<PeriodicVisits>,
        conflict: Option<usize>,
        shared: Option<&Rc<CompoundSharedConflict>>,
        targets: &[SourceEdgeId],
        frontier: &mut RetryFrontier<PeriodicHostChoice>,
        work: &mut W,
    ) -> Result<()> {
        let Self {
            inventory,
            prepared,
            grid,
            ..
        } = *self;
        let west = ExactRational::zero();
        let period = inventory.frame.longitude().period();
        let half = inventory.frame.longitude().half_period();
        let turn = ExactRational::from_f64(period);
        for &edge in targets {
            let i = edge.0 as usize;
            let [start, end] = prepared.edges.signed_endpoints(edge);
            let piece = prepared.edges.base_piece(edge);
            let [signed_a, signed_b] = prepared.geometry.edge_endpoints(i);
            let wrapped = !signed_b.x.try_eq_with_work(&piece.end.x, work)?;
            let cap = if !wrapped
                && targets.len() == 1
                && let Some(ordinal) = conflict
            {
                cap::CapHost::for_source(self, edge, ordinal, work)?
            } else {
                None
            };
            let mut p = start.try_clone_with_work(work)?;
            let mut q = end.try_clone_with_work(work)?;
            if wrapped {
                if end.x.try_cmp_with_work(&start.x, work)?.is_lt() {
                    q.x = q.x.try_add_with_work(&turn, work)?;
                } else {
                    p.x = p.x.try_add_with_work(&turn, work)?;
                }
            }
            let carriers = [p, q];
            let mark = |p: &ExactChartPoint,
                        clock: &ExactRational,
                        work: &mut W|
             -> Result<ChartGridStation> {
                let mut x = p.x.round_with_work(work)?;
                if x > half {
                    x -= period;
                } else if x < -half {
                    x += period;
                }
                Ok(ChartGridStation {
                    point: Point::new_raw_xy(x, p.y.round_with_work(work)?),
                    clock: clock.try_clone_with_work(work)?,
                })
            };
            let zero = ExactRational::zero();
            let one = ExactRational::one();
            let mut prev = mark(signed_a, &zero, work)?;
            for (at, next) in prepared
                .edges
                .required_stations(edge)
                .iter()
                .map(|s| (&s.site, &s.clock))
                .chain(std::iter::once((signed_b, &one)))
                .enumerate()
            {
                work.charge_into_error(1)?;
                let next = mark(next.0, next.1, work)?;
                let search_levels = parent.len().wrapping_add(1).bit_width() as usize;
                work.charge_product_into_error(search_levels, 2)?;
                let gap = PeriodicGap { source: i, at };
                let first_visit = parent.partition_point(|visit| visit.gap < gap);
                let past_visits = parent.partition_point(|visit| visit.gap <= gap);
                // Active knots divide the original clock range, not the
                // drawn chord. Every descendant resumes the same carrier.
                let visits = parent
                    .get(first_visit..past_visits)
                    .expect("both monotone partitions count the same sorted visit roster");
                work.charge_product_into_error(visits.len(), 1)?;
                let intervening = visits
                    .iter()
                    .map(|v| mark(&v.mark.site, &v.mark.clock, work))
                    .collect::<Result<Vec<_>>>()?;
                for next in intervening.into_iter().chain(std::iter::once(next)) {
                    // Retain the stable initial ordering. After an earlier
                    // repair, start a wrapped sublink on the sheet of the
                    // next mismatched host; the opposite sheet is still
                    // in the same cursor and has not been pruned.
                    let stable = (prev.point.x, prev.point.y) > (next.point.x, next.point.y);
                    let reversed = if wrapped
                        && !parent.is_empty()
                        && prev.point.x.is_sign_negative() != next.point.x.is_sign_negative()
                        && let Some(ordinal) = conflict
                    {
                        let host = inventory
                            .source_catalog
                            .admitted_point_record(ordinal)
                            .point;
                        host.x.is_sign_negative() == next.point.x.is_sign_negative()
                    } else {
                        stable
                    };
                    let cursor = if wrapped {
                        JointGridCursor::Wrapped(WrappedGridCursor::new(
                            grid,
                            &carriers,
                            [&prev, &next],
                            reversed,
                            &west,
                            inventory.frame,
                            work,
                        )?)
                    } else {
                        JointGridCursor::Principal(AnchoredGridCursor::new(
                            Segment {
                                start: XY::new(
                                    start.x.round_with_work(work)?,
                                    start.y.round_with_work(work)?,
                                ),
                                end: XY::new(
                                    end.x.round_with_work(work)?,
                                    end.y.round_with_work(work)?,
                                ),
                            },
                            [&prev, &next],
                            reversed,
                            work,
                        )?)
                    };
                    frontier.push(
                        PeriodicHostChoice {
                            source: edge,
                            at,
                            wrapped,
                            parent: Rc::clone(parent),
                            conflict,
                            shared: shared.cloned(),
                            cap,
                            cursor,
                        },
                        work,
                    )?;
                    prev = next;
                }
            }
        }
        Ok(())
    }
}
