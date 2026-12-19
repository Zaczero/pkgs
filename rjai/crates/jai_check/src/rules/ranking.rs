//! Pareto ranking of argument conversions, with isolated worker-local trials.

use std::cmp::Ordering;

use smallvec::SmallVec;

use super::conversions::{ConversionRank, FloatLiteralFit, MatchClass, NumericFit};
use crate::DefId;

#[derive(Default, Debug)]
pub struct MatchScore {
    /// User argument order, not candidate parameter order.
    pub arguments: SmallVec<[ConversionRank; 8]>,
    pub generic: bool,
    pub variadic: bool,
    pub any_prefix: AnyPrefix,
    pub defaults: usize,
    pub visibility: crate::LookupRank,
}

/// Supplied arguments preceding a heterogeneous pack, in caller order.
#[derive(Default, Debug, Clone, Copy)]
pub enum AnyPrefix {
    #[default]
    Other,
    Exact {
        count: u32,
    },
    Inferred {
        first: u32,
    },
}

fn argument_cmp(lhs: ConversionRank, rhs: ConversionRank) -> Ordering {
    lhs.class
        .cmp(&rhs.class)
        .then(lhs.cost.cmp(&rhs.cost))
        // A conversion safe for the whole source range is stronger than
        // one relying on this particular constant fitting the target.
        .then(rhs.fit.is_widening().cmp(&lhs.fit.is_widening()))
        .then_with(|| {
            if let (NumericFit::IntegerLiteral(a), NumericFit::IntegerLiteral(b)) =
                (lhs.fit, rhs.fit)
            {
                return a.bits().cmp(&b.bits()).then(b.signed.cmp(&a.signed));
            }
            if let (NumericFit::Widening(from_a, to_a), NumericFit::Widening(from_b, to_b)) =
                (lhs.fit, rhs.fit)
                && from_a == from_b
            {
                return to_b.widens_to(to_a).cmp(&to_a.widens_to(to_b));
            }
            Ordering::Equal
        })
}

fn combine(a: Ordering, b: Ordering) -> Option<Ordering> {
    (a.is_eq() || b.is_eq() || a == b).then_some(a.then(b))
}

/// `None` represents incomparable argument tradeoffs. Declaration priority
/// can resolve only equal vectors, not conversion tradeoffs.
pub fn compare(left: &MatchScore, right: &MatchScore) -> Option<Ordering> {
    compare_from(left, right, Ordering::Equal)
}

fn compare_from(
    left: &MatchScore,
    right: &MatchScore,
    mut preference: Ordering,
) -> Option<Ordering> {
    #[cfg(test)]
    tests::COMPARISONS.with(|count| count.set(count.get() + 1));
    if left.arguments.len() != right.arguments.len() {
        return None;
    }
    let mut widening = Some(Ordering::Equal);
    let mut rounding = Some(Ordering::Equal);
    let mut width = Some(Ordering::Equal);
    let mut supplies_context = false;
    for (&a, &b) in left.arguments.iter().zip(&right.arguments) {
        let next = argument_cmp(a, b);
        if next == Ordering::Equal {
            // A typed peer can already determine the width. Otherwise avoid
            // losing precision before preferring the narrower equal value:
            // pow(1.0, 0.1) must not create crossed preferences.
            if let (NumericFit::FloatLiteral(x), NumericFit::FloatLiteral(y)) = (a.fit, b.fit) {
                let rounded = |fit| fit == FloatLiteralFit::Rounded32;
                let wide = |fit| fit == FloatLiteralFit::Wide64;
                rounding = rounding.and_then(|prior| combine(prior, rounded(x).cmp(&rounded(y))));
                width = width.and_then(|prior| combine(prior, wide(x).cmp(&wide(y))));
            }
            continue;
        }
        let (better, worse) = if next.is_lt() { (a, b) } else { (b, a) };
        // Keep exact vs widening and widening vs widening in one tier.
        // Otherwise adding a third, intermediate extension can turn a
        // decisive contextual fit into an ambiguity.
        if worse.fit.is_widening()
            && (better.class == MatchClass::ExactOrContextualFit || better.fit.is_widening())
        {
            widening = widening.and_then(|prior| combine(prior, next));
        } else {
            preference = combine(preference, next)?;
            supplies_context |= better.class == MatchClass::ExactOrContextualFit
                && matches!(better.fit, NumericFit::IntegerLiteral(_))
                && worse.class >= MatchClass::LiteralDefaulting;
        }
    }
    if !supplies_context {
        preference = combine(preference, widening?)?;
    }
    if preference.is_eq() {
        preference = rounding?;
    }
    if preference.is_eq() {
        preference = width?;
    }
    let preference = preference
        .then(left.generic.cmp(&right.generic))
        .then(left.variadic.cmp(&right.variadic))
        .then(left.defaults.cmp(&right.defaults))
        .then(left.visibility.cmp(&right.visibility));
    if !preference.is_eq() {
        return Some(preference);
    }
    // Break ties between equivalent candidates, not an already decisive
    // preference (e.g. a concrete float64 formal over a generic fallback).
    let contextual_wide = |fit| fit == NumericFit::ContextualFloat64Arithmetic;
    left.arguments
        .iter()
        .zip(&right.arguments)
        .try_fold(Ordering::Equal, |prior, (a, b)| {
            combine(prior, contextual_wide(a.fit).cmp(&contextual_wide(b.fit)))
        })
}

pub struct Ranked<T> {
    pub declaration: DefId,
    pub reversed: bool,
    pub score: MatchScore,
    pub result: T,
}

/// Return all undominated indices. Equal ranks from distinct declarations
/// remain ambiguous. Equivalent authored and reversed trials of one symmetric
/// declaration denote one candidate.
pub fn best<T>(candidates: &[Ranked<T>]) -> SmallVec<[usize; 2]> {
    let exact = exact_prefix(candidates, |_| false).expect("no conditional candidates");
    let shadowed = |c: &Ranked<T>| c.shadowed(exact);
    (0..candidates.len())
        .filter(|&i| {
            !shadowed(&candidates[i]) && dominators(candidates, i, &shadowed).next().is_none()
        })
        .collect()
}

fn exact_prefix<T>(
    candidates: &[Ranked<T>],
    conditional: impl Fn(&T) -> bool,
) -> Result<u32, usize> {
    // Resolve competing ..Any prefixes before comparing conversions. A
    // trailing named argument may still invalidate an exact prefix.
    let mut exact = 0;
    let mut pending = None;
    for (i, c) in candidates.iter().enumerate() {
        if let AnyPrefix::Exact { count } = c.score.any_prefix {
            if conditional(&c.result) {
                pending = pending.max(Some((count, i)));
            } else {
                exact = exact.max(count);
            }
        }
    }
    if let Some((count, i)) = pending
        && candidates.iter().any(|c| matches!(c.score.any_prefix, AnyPrefix::Inferred { first } if exact <= first && first < count))
    {
        return Err(i);
    }
    Ok(exact)
}

impl<T> Ranked<T> {
    fn shadowed(&self, exact: u32) -> bool {
        matches!(self.score.any_prefix, AnyPrefix::Inferred { first } if first < exact)
    }

    fn dominates(&self, other: &Self) -> bool {
        // After prefix filtering a covered inferred row can compete only
        // by losing identity somewhere in the covered prefix. Every such
        // borrow loses an ordinary comparison against this exact prefix.
        // Count that direction once, regardless of which or how many slots
        // change. It precedes float width and declaration tie breakers, but
        // an opposing argument can still make the rows incomparable. Other
        // peers need not cover those slots: never discard the entire row.
        let prefix = match (self.score.any_prefix, other.score.any_prefix) {
            (AnyPrefix::Exact { count }, AnyPrefix::Inferred { first }) if first < count => {
                Ordering::Less
            },
            (AnyPrefix::Inferred { first }, AnyPrefix::Exact { count }) if first < count => {
                Ordering::Greater
            },
            _ => Ordering::Equal,
        };
        match compare_from(&self.score, &other.score, prefix) {
            Some(Ordering::Less) => true,
            Some(Ordering::Equal) => {
                other.reversed && !self.reversed && self.declaration == other.declaration
            },
            _ => false,
        }
    }
}

fn dominators<'a, T>(
    candidates: &'a [Ranked<T>],
    i: usize,
    shadowed: &'a impl Fn(&Ranked<T>) -> bool,
) -> impl Iterator<Item = usize> + 'a {
    (0..candidates.len()).filter(move |&j| {
        i != j && !shadowed(&candidates[j]) && candidates[j].dominates(&candidates[i])
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FitState {
    Ready,
    Conditional,
    /// The earliest written argument whose descriptor may become a slice borrow.
    Shape {
        first: u32,
    },
}

/// Start with exact descriptors. A successful check clears the pending fits
/// and, for Shape only, updates the supplied score (including its ..Any prefix).
/// Only descriptor-to-borrow downgrades are supported. A peer beating the
/// descriptor must tie its exact slot (or have an ignored numeric widening);
/// either way that peer strictly wins the slot against the borrow.
/// A rejected trial is removed, preserving lookup order.
pub(crate) fn best_with_fits<T, A: smallvec::Array<Item = Ranked<T>>, E>(
    candidates: &mut SmallVec<A>,
    state: impl Fn(&T) -> FitState,
    mut verify: impl FnMut(&mut T, DefId, bool, Option<&mut MatchScore>) -> Result<bool, E>,
) -> Result<SmallVec<[usize; 2]>, E> {
    let conditional = |result: &T| state(result) != FitState::Ready;
    if !candidates.iter().any(|c| conditional(&c.result)) {
        return Ok(best(candidates));
    }
    let mut check = |trial: &mut Ranked<T>| {
        let score =
            matches!(state(&trial.result), FitState::Shape { .. }).then_some(&mut trial.score);
        verify(&mut trial.result, trial.declaration, trial.reversed, score)
    };
    // Resolve every exact prefix that could affect a surviving trial. A
    // descriptor becoming a borrow can lose, but never gain, an exact prefix.
    let exact = loop {
        match exact_prefix(candidates, conditional) {
            Ok(count) => break count,
            Err(i) => {
                if !check(&mut candidates[i])? {
                    candidates.remove(i);
                }
            },
        }
    };

    let shadowed = |c: &Ranked<T>| {
        // A borrow at or before the first inferred slot breaks the prefix.
        // Keep this row in play until its check settles which shape survived.
        c.shadowed(exact)
            && !matches!(
                (c.score.any_prefix, state(&c.result)),
                (AnyPrefix::Inferred { first }, FitState::Shape { first: index }) if index <= first
            )
    };
    // None means permanently beaten. Count conditional dominators rather
    // than storing every pair or repeating the entire scan after each fit.
    // Even a beaten trial can dominate another: preference isn't transitive.
    let blockers_for = |rows: &[Ranked<T>], i: usize| {
        if shadowed(&rows[i]) {
            return None;
        }
        dominators(rows, i, &shadowed)
            .try_fold(0, |n, j| conditional(&rows[j].result).then_some(n + 1))
    };
    let mut blockers: SmallVec<[Option<usize>; 4]> = (0..candidates.len())
        .map(|i| blockers_for(candidates, i))
        .collect();
    loop {
        // First optimistic winner, otherwise the first uncertain pair in
        // lookup order. Only that one pair needs a fresh dominator search.
        let mut blocked = None;
        let mut next = None;
        for (i, &count) in blockers.iter().enumerate() {
            match count {
                None => {},
                Some(0) if conditional(&candidates[i].result) => {
                    next = Some(i);
                    break;
                },
                Some(0) => {},
                Some(_) => {
                    blocked.get_or_insert(i);
                },
            }
        }
        let Some(j) = next.or_else(|| {
            blocked.map(|i| {
                dominators(candidates, i, &shadowed)
                    .next()
                    .expect("positive blocker count")
            })
        }) else {
            return Ok(blockers
                .iter()
                .enumerate()
                .filter_map(|(i, count)| (*count == Some(0)).then_some(i))
                .collect());
        };
        // A shape check replaces one row. Withdraw its optimistic wins
        // before changing its score, then compare only the replacement's
        // incoming and outgoing edges. This can temporarily leave a count
        // of zero even for a row the replacement beats. Ordinary checks
        // need only one scan, and cannot affect zero counts.
        let shape = matches!(state(&candidates[j].result), FitState::Shape { .. });
        let mut settle = |rows: &[Ranked<T>], permanent: bool| {
            for (i, count) in blockers.iter_mut().enumerate() {
                if let Some(n) = *count
                    && (n != 0 || (shape && permanent))
                    && i != j
                    && rows[j].dominates(&rows[i])
                {
                    *count = if permanent { None } else { Some(n - 1) };
                }
            }
        };
        if shape {
            settle(candidates, false);
        }
        let accepted = check(&mut candidates[j])?;
        if !shape || (accepted && !shadowed(&candidates[j])) {
            settle(candidates, accepted);
        }
        if !accepted {
            candidates.remove(j);
            blockers.remove(j);
        } else if shape {
            blockers[j] = blockers_for(candidates, j);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        pub(super) static COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn tied_fits_share_one_dominance_pass_and_skip_the_loser() {
        let mut candidates = SmallVec::<[_; 4]>::new();
        for id in 0..9 {
            candidates.push(row(id, FitState::Conditional, usize::from(id == 0)));
        }
        let mut checked = Vec::new();
        COMPARISONS.with(|count| count.set(0));
        let winners = best_with_fits(
            &mut candidates,
            |&state| state,
            |state, decl, _, score| {
                assert!(score.is_none());
                checked.push(decl.to_u32());
                *state = FitState::Ready;
                Ok::<_, ()>(decl != DefId::from_u32(1))
            },
        )
        .unwrap();
        assert_eq!(checked, [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(winners.as_slice(), &[1, 2, 3, 4, 5, 6, 7]);
        COMPARISONS.with(|count| assert!(count.get() <= 2 * 9 * 8));
    }

    const EXACT: ConversionRank = ConversionRank::new(MatchClass::ExactOrContextualFit, 0);
    const BORROW: ConversionRank =
        ConversionRank::new(MatchClass::CrossCategoryOrNominalConversion, 1);

    fn row(id: u32, result: FitState, defaults: usize) -> Ranked<FitState> {
        Ranked {
            declaration: DefId::from_u32(id),
            reversed: false,
            score: MatchScore {
                arguments: smallvec::smallvec![EXACT],
                defaults,
                ..MatchScore::default()
            },
            result,
        }
    }

    #[test]
    fn descriptor_can_lose_its_lead_but_never_needs_to_prove_a_loss() {
        for (extra, actual, winner, checks) in
            [(0, BORROW, 1, 1), (0, EXACT, 0, 1), (1, BORROW, 1, 0)]
        {
            let mut rows = SmallVec::<[_; 2]>::from_buf([
                row(0, FitState::Shape { first: 0 }, extra),
                row(1, FitState::Ready, 1 - extra),
            ]);
            let mut calls = 0;
            let winners = best_with_fits(
                &mut rows,
                |&state| state,
                |state, _, _, score| {
                    calls += 1;
                    score.unwrap().arguments[0] = actual;
                    *state = FitState::Ready;
                    Ok::<_, ()>(true)
                },
            )
            .unwrap();
            assert_eq!(calls, checks);
            assert_eq!(winners.as_slice(), &[winner]);
        }
    }

    #[test]
    fn each_replacement_settles_only_its_own_comparisons() {
        let mut rows = SmallVec::<[_; 4]>::new();
        for id in 0..9 {
            rows.push(row(id, FitState::Shape { first: 0 }, id as usize));
        }
        let mut checked = Vec::new();
        COMPARISONS.with(|count| count.set(0));
        let winners = best_with_fits(
            &mut rows,
            |&state| state,
            |state, decl, _, score| {
                checked.push(decl.to_u32());
                score.unwrap().arguments[0] = BORROW;
                *state = FitState::Ready;
                Ok::<_, ()>(true)
            },
        )
        .unwrap();
        assert_eq!(checked, [0, 1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(winners.as_slice(), &[0]);
        COMPARISONS.with(|count| assert!(count.get() <= 4 * 9 * 8));
    }

    #[test]
    fn only_a_borrow_in_the_inferred_prefix_can_escape_shadowing() {
        for (first, actual, expected) in [(0, BORROW, 2), (0, EXACT, 1), (1, BORROW, 1)] {
            let mut exact = row(0, FitState::Ready, 0);
            exact.score.any_prefix = AnyPrefix::Exact { count: 1 };
            exact
                .score
                .arguments
                .push(ConversionRank::new(MatchClass::ImplicitConversion, 8));
            let mut inferred = row(1, FitState::Shape { first }, 0);
            inferred.score.generic = true;
            inferred.score.any_prefix = AnyPrefix::Inferred { first: 0 };
            inferred.score.arguments.push(EXACT);
            let mut rows = SmallVec::<[_; 2]>::from_buf([exact, inferred]);
            let winners = best_with_fits(
                &mut rows,
                |&state| state,
                |state, _, _, score| {
                    assert_eq!(first, 0);
                    let score = score.unwrap();
                    score.arguments[0] = actual;
                    if actual == BORROW {
                        score.any_prefix = AnyPrefix::Other;
                    }
                    *state = FitState::Ready;
                    Ok::<_, ()>(true)
                },
            )
            .unwrap();
            assert_eq!(winners.len(), expected);
            assert_eq!(winners[0], 0);
        }
    }

    #[test]
    fn escaping_a_covering_prefix_costs_more_than_a_float_width_tie_break() {
        let float = |fit| ConversionRank {
            fit: NumericFit::FloatLiteral(fit),
            ..EXACT
        };
        // One or two open descriptors precede the inferred argument. The
        // nearby case gives the inferred row an ordinary win on a later
        // argument: a borrow can then turn shadowing into ambiguity.
        for (pairs, tradeoff) in [(1, false), (2, false), (2, true)] {
            let mut exact = row(0, FitState::Ready, 0);
            let mut inferred = row(1, FitState::Shape { first: 0 }, 0);
            exact.score.variadic = true;
            inferred.score.variadic = true;
            inferred.score.generic = true;
            exact.score.any_prefix = AnyPrefix::Exact { count: pairs + 1 };
            inferred.score.any_prefix = AnyPrefix::Inferred { first: pairs };
            for _ in 0..pairs {
                exact.score.arguments.push(EXACT);
                inferred.score.arguments.push(EXACT);
            }
            exact.score.arguments.push(float(FloatLiteralFit::Wide64));
            inferred
                .score
                .arguments
                .push(float(FloatLiteralFit::Single32));
            if tradeoff {
                exact
                    .score
                    .arguments
                    .push(ConversionRank::new(MatchClass::ImplicitConversion, 1));
                inferred.score.arguments.push(EXACT);
            }
            assert_eq!(compare(&inferred.score, &exact.score), Some(Ordering::Less));
            let mut rows = SmallVec::<[_; 2]>::from_buf([exact, inferred]);
            let mut calls = 0;
            let winners = best_with_fits(
                &mut rows,
                |&state| state,
                |state, _, _, score| {
                    calls += 1;
                    let score = score.unwrap();
                    score.arguments[pairs as usize - 1] = BORROW;
                    score.any_prefix = AnyPrefix::Other;
                    *state = FitState::Ready;
                    Ok::<_, ()>(true)
                },
            )
            .unwrap();
            assert_eq!(calls, usize::from(tradeoff));
            assert_eq!(winners.len(), 1 + usize::from(tradeoff));
            assert_eq!(winners[0], 0);
        }
    }

    #[test]
    fn provisional_descriptor_must_prove_its_exact_prefix() {
        for (valid, exact, winner) in [(true, true, 0), (true, false, 1), (false, true, 1)] {
            let mut prefix = row(0, FitState::Shape { first: 0 }, 0);
            prefix.score.any_prefix = AnyPrefix::Exact { count: 1 };
            let mut inferred = row(1, FitState::Ready, 0);
            inferred.score.generic = true;
            inferred.score.any_prefix = AnyPrefix::Inferred { first: 0 };
            let mut rows = SmallVec::<[_; 2]>::from_buf([prefix, inferred]);
            let winners = best_with_fits(
                &mut rows,
                |&state| state,
                |state, _, _, score| {
                    let score = score.unwrap();
                    if !exact {
                        score.arguments[0] = BORROW;
                        score.any_prefix = AnyPrefix::Other;
                    }
                    *state = FitState::Ready;
                    Ok::<_, ()>(valid)
                },
            )
            .unwrap();
            assert_eq!(winners.len(), 1);
            assert_eq!(rows[winners[0]].declaration, DefId::from_u32(winner));
        }
    }

    #[test]
    fn crossed_preferences_remain_ambiguous() {
        let exact = ConversionRank::new(MatchClass::ExactOrContextualFit, 0);
        let convert = ConversionRank::new(MatchClass::ImplicitConversion, 1);
        let a = MatchScore {
            arguments: smallvec::smallvec![exact, convert],
            ..MatchScore::default()
        };
        let b = MatchScore {
            arguments: smallvec::smallvec![convert, exact],
            ..MatchScore::default()
        };
        assert_eq!(compare(&a, &b), None);
    }
}
