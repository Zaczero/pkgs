//! One objective-ordered frontier over model-owned continuous source covers.
//!
//! Selected probes own attained estimates and provenance. Queue priorities
//! encode upper bounds for maxima and negative lower bounds for minima;
//! discarded uncertainty is retained separately until covered by an incumbent.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use super::{
    ClearanceAccuracy, ClearanceAttainment, ClearanceBounds, ClearanceGoal, ClearanceObjective,
    ClearanceResult, ClearanceSample, ClearanceSource, ClearanceWitness,
};
use crate::error::Result;
use crate::geometry::ExpansionBudget;

struct PendingPatch<P> {
    patch: P,
    /// Upper bound for maximum; negative lower bound for minimum.
    priority: f64,
    sequence: usize,
}

impl<P> PartialEq for PendingPatch<P> {
    fn eq(&self, other: &Self) -> bool {
        self.priority.total_cmp(&other.priority).is_eq() && self.sequence == other.sequence
    }
}
impl<P> Eq for PendingPatch<P> {}
impl<P> PartialOrd for PendingPatch<P> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<P> Ord for PendingPatch<P> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority
            .total_cmp(&other.priority)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

impl ClearanceGoal {
    const fn minimum(self) -> bool {
        matches!(self, Self::Minimum | Self::Within(_))
    }

    /// Encode a bound as heap priority, or decode it. Negation is its own
    /// inverse, so the same operation handles the minimum in both directions.
    fn priority(self, bound: f64) -> f64 {
        if self.minimum() { -bound } else { bound }
    }

    fn include<S, T>(
        self,
        result: &mut ClearanceResult<S, T>,
        source: ClearanceWitness<S>,
        sample: ClearanceSample<T>,
    ) {
        if self.minimum() {
            result.bounds.upper = result.bounds.upper.min(sample.bounds.upper);
        } else {
            result.bounds.lower = result.bounds.lower.max(sample.bounds.lower);
        }
        let replace = result.estimate().is_none_or(|old| {
            if self.minimum() {
                sample.bounds.estimate < old
            } else {
                sample.bounds.estimate > old
            }
        });
        if replace {
            result.attained = Some(ClearanceAttainment { source, sample });
        }
    }

    fn update_bounds<S, T>(
        self,
        result: &mut ClearanceResult<S, T>,
        priority: f64,
        domain: ClearanceBounds,
    ) {
        if self.minimum() {
            result.bounds.lower = (-priority).max(domain.lower).min(result.bounds.upper);
        } else {
            result.bounds.upper = priority.min(domain.upper).max(result.bounds.lower);
        }
    }

    fn prunable<S, T>(self, bound: f64, result: &ClearanceResult<S, T>, gap: f64) -> bool {
        if self.minimum() {
            result
                .attained
                .as_ref()
                .is_some_and(|attained| bound >= attained.sample.bounds.upper - gap)
        } else {
            let attained = result
                .attained
                .as_ref()
                .map(|attained| attained.sample.bounds.lower);
            let incumbent = match self {
                Self::MaximumWithIncumbent(value) => Some(value),
                Self::Maximum | Self::Minimum | Self::Within(_) | Self::Above(_) => None,
            };
            attained
                .into_iter()
                .chain(incumbent)
                .any(|lower| bound <= lower + gap)
        }
    }

    /// A complete bound is useful for witness publication only when the
    /// retained attained probe itself is within the requested objective gap.
    fn within_accuracy<S, T>(self, result: &ClearanceResult<S, T>, gap: f64) -> bool {
        if let Self::MaximumWithIncumbent(lower) = self
            && result.bounds.upper <= lower + gap
        {
            return true;
        }
        let Some(attained) = &result.attained else {
            return false;
        };
        if self.minimum() {
            attained.sample.bounds.upper - result.bounds.lower <= gap
        } else {
            result.bounds.upper - attained.sample.bounds.lower <= gap
        }
    }
}

/// Optimize a one-Lipschitz objective over a complete selected source.
///
/// `domain` independently bounds the whole objective; `UNKNOWN` is valid.
/// Input-sized initial covers are uncharged. Refinement spends the caller's
/// existing operation-local account. Minimum uses `max(0, L-radius)` without
/// assuming a smooth contributor envelope; flat/analytic closures belong to the
/// source adapter's bound hooks. Limits retain the incumbent and every unfinished
/// bound. Unqualified accuracy invokes the ordinary objective policy, never infinity.
/// Independent whole-objective bounds may close an attained seed before cover work.
pub(crate) fn search_clearance<T: ClearanceObjective, S: ClearanceSource<T>>(
    source: &mut S,
    target: &mut T,
    accuracy: ClearanceAccuracy,
    domain: ClearanceBounds,
    goal: ClearanceGoal,
    work: &mut ExpansionBudget,
) -> Result<ClearanceResult<S::Witness, T::Witness>> {
    let mut result = ClearanceResult {
        attained: None,
        bounds: domain,
    };
    // A whole-domain threshold proof needs neither a seed nor a source cover.
    if goal.proved(&result) {
        return Ok(finish(result));
    }
    let mut frontier = BinaryHeap::new();
    let mut sequence = 0_usize;
    let accuracy_scale = |result: &ClearanceResult<S::Witness, T::Witness>| {
        let attained = result.accuracy_scale();
        if let ClearanceGoal::MaximumWithIncumbent(value) = goal {
            Some(attained.map_or(value, |current| current.max(value)))
        } else {
            attained
        }
    };
    source.visit_witnesses(|witness| {
        if goal.proved(&result) {
            return Ok(());
        }
        #[cfg(test)]
        count_source_probe()?;
        let request = accuracy.query_error(accuracy_scale(&result));
        let mut sample = target.evaluate(witness.point, request, work)?;
        // Relative accuracy has no scale before the first useful estimate.
        // Qualify this same attained point once it supplies that scale: later
        // probes cannot replace an unbounded incumbent if their estimates are
        // worse, even after the complete frontier has otherwise closed.
        if goal.minimum()
            && request.is_none()
            && !sample.bounds.upper.is_finite()
            && let Some(error) = accuracy.query_error(Some(sample.bounds.estimate))
        {
            let refined = target.evaluate(witness.point, Some(error), work)?;
            if refined.bounds.estimate.is_finite() && refined.bounds.upper.is_finite() {
                sample = refined;
            }
        }
        goal.include(&mut result, witness, sample);
        Ok(())
    })?;
    // The independent whole-objective bound can already close a source seed.
    // Do not construct/evaluate an optional cover after that result is attained.
    if goal.proved(&result)
        || goal.within_accuracy(
            &result,
            accuracy.target(accuracy_scale(&result).unwrap_or(0.0)),
        )
    {
        return Ok(finish(result));
    }
    for patch in source.initial_patches()? {
        let request = accuracy.query_error(accuracy_scale(&result));
        if let Some(priority) = evaluate(
            source,
            target,
            &patch,
            request,
            domain,
            goal,
            &mut result,
            work,
        )? {
            // Only the independent whole-domain bound can close unvisited
            // initial patches. Patch priorities do not update that bound until
            // the complete initial frontier has been assembled.
            if goal.proved(&result)
                || goal.within_accuracy(
                    &result,
                    accuracy.target(accuracy_scale(&result).unwrap_or(0.0)),
                )
            {
                return Ok(finish(result));
            }
            frontier.push(PendingPatch {
                patch,
                priority,
                sequence,
            });
            sequence = sequence.wrapping_add(1);
        }
    }
    // A completed split replaces its parent's uncertainty. A pruned or
    // unrefinable patch retains its priority, including unknown infinite bounds.
    let mut unresolved = if goal.minimum() {
        f64::NEG_INFINITY
    } else {
        0.0
    };
    loop {
        let priority = frontier
            .peek()
            .map_or(unresolved, |patch| unresolved.max(patch.priority));
        goal.update_bounds(&mut result, priority, domain);
        let gap = accuracy.target(accuracy_scale(&result).unwrap_or(0.0));
        if goal.proved(&result) || !gap.is_finite() {
            break;
        }
        if goal.within_accuracy(&result, gap) {
            break;
        }
        let Some(parent) = frontier.pop() else { break };
        if goal.prunable(goal.priority(parent.priority), &result, gap) {
            unresolved = unresolved.max(parent.priority);
            continue;
        }
        let Some(children) = source.split(&parent.patch)? else {
            unresolved = unresolved.max(parent.priority);
            continue;
        };
        if children.len() > work.remaining() {
            frontier.push(parent);
            break;
        }
        work.add(children.len())?;
        let request = accuracy.query_error(accuracy_scale(&result));
        for child in children {
            if let Some(priority) = evaluate(
                source,
                target,
                &child,
                request,
                domain,
                goal,
                &mut result,
                work,
            )? {
                if goal.prunable(goal.priority(priority), &result, 0.0) {
                    unresolved = unresolved.max(priority);
                } else {
                    frontier.push(PendingPatch {
                        patch: child,
                        priority,
                        sequence,
                    });
                    sequence = sequence.wrapping_add(1);
                }
            }
        }
    }
    let priority = frontier
        .peek()
        .map_or(unresolved, |patch| unresolved.max(patch.priority));
    goal.update_bounds(&mut result, priority, domain);
    Ok(finish(result))
}

fn finish<S, T>(mut result: ClearanceResult<S, T>) -> ClearanceResult<S, T> {
    if let Some(estimate) = result.estimate() {
        result.bounds.lower = result.bounds.lower.min(estimate);
        result.bounds.upper = result.bounds.upper.max(estimate);
    }
    result
}

fn evaluate<T: ClearanceObjective, S: ClearanceSource<T>>(
    source: &mut S,
    target: &mut T,
    patch: &S::Patch,
    request: Option<f64>,
    domain: ClearanceBounds,
    goal: ClearanceGoal,
    result: &mut ClearanceResult<S::Witness, T::Witness>,
    work: &mut ExpansionBudget,
) -> Result<Option<f64>> {
    let Some(probe) = source.probe(patch)? else {
        return Ok(None);
    };
    #[cfg(test)]
    count_source_probe()?;
    let mut sample = target.evaluate(probe.center, request, work)?;
    if !goal.minimum() && probe.selected.is_none() && source.patch_nonempty(patch) {
        let lower = sample.bounds.lower - probe.radius;
        if !lower.is_nan() {
            result.bounds.lower = result.bounds.lower.max(lower.next_down().max(0.0));
        }
    }
    let bound = if goal.minimum() {
        let lower = sample.bounds.lower - probe.radius;
        let lower = if lower.is_nan() {
            0.0
        } else {
            lower.next_down().max(0.0)
        };
        source
            .additional_lower(patch, target, request)?
            .map_or(lower, |extra| lower.max(extra))
            .max(domain.lower)
    } else {
        let upper = sample.bounds.upper + probe.radius;
        let upper = if upper.is_nan() {
            f64::INFINITY
        } else {
            upper.next_up()
        };
        source
            .additional_upper(patch, target, request)?
            .map_or(upper, |extra| upper.min(extra))
            .min(domain.upper)
    };
    if let Some(locator) = probe.selected {
        if probe.witness_error > 0.0 {
            sample.bounds.lower = (sample.bounds.lower - probe.witness_error)
                .next_down()
                .max(0.0);
            sample.bounds.upper = (sample.bounds.upper + probe.witness_error).next_up();
        }
        goal.include(
            result,
            ClearanceWitness {
                point: probe.center,
                locator,
            },
            sample,
        );
    }
    Ok(Some(goal.priority(bound)))
}

#[cfg(test)]
fn count_source_probe() -> Result<()> {
    if !super::counters::source_evaluation() {
        return Err(crate::geometry::GeometryErrorKind::message(
            "clearance test source-evaluation limit exceeded",
        ));
    }
    Ok(())
}
