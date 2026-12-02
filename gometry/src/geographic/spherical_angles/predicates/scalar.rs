//! Finite Fourier expressions of original spherical directions.
//!
//! The only generators are source-angle sine/cosine and actual native dyadics.
//! Directional predicates use finite sums and products of these generators;
//! no expression node, precision state or source identity survives a predicate.

use std::cmp::Ordering;

use super::bounds::{Bounds, Fixed};
use super::{ExactSign, OriginalSphericalAngle, SourceAngles};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{ExactDyadic, ExactRational};
use crate::work::{Unmetered, Work};

/// One exponential phase `radians + turns * mathematical tau`.
#[derive(Clone, Eq, PartialEq)]
pub(super) struct Phase {
    pub(super) radians: ExactRational,
    pub(super) turns: ExactRational,
}

impl Ord for Phase {
    fn cmp(&self, other: &Self) -> Ordering {
        // Phases are bounded-degree expressions of finite source coordinates
        // and factors. Their exponents and limb counts fit the exact owner's
        // structural indices; unmetered comparison has no remaining failure.
        self.radians
            .try_cmp(&other.radians)
            .expect("finite source-phase comparison")
            .then_with(|| {
                self.turns
                    .try_cmp(&other.turns)
                    .expect("finite source-phase comparison")
            })
    }
}

impl PartialOrd for Phase {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A rational coefficient of one original angular exponential.
#[derive(Clone)]
struct Term {
    phase: Phase,
    coefficient: ExactRational,
}

/// A real finite expression, with an outward binary64 first filter.
///
/// Exponential terms retain the original phase correlations. The filter can
/// establish a sign; containing zero never establishes an angular identity.
#[derive(Clone)]
pub(super) struct Scalar {
    terms: Vec<Term>,
    pub(super) filter: Interval,
}

impl Scalar {
    pub(super) fn constant(value: f64) -> Self {
        let terms = if value == 0.0 {
            Vec::new()
        } else {
            vec![Term {
                phase: Phase {
                    radians: ExactRational::zero(),
                    turns: ExactRational::zero(),
                },
                coefficient: ExactRational::from_f64(value),
            }]
        };
        Self {
            terms,
            filter: Interval::exact(value),
        }
    }

    pub(super) fn rational(value: &ExactRational) -> Result<Self> {
        let rounded = value.round()?;
        if &ExactRational::from_f64(rounded) == value {
            return Ok(Self::constant(rounded));
        }
        Ok(Self {
            terms: vec![Term {
                phase: Phase {
                    radians: ExactRational::zero(),
                    turns: ExactRational::zero(),
                },
                coefficient: value.clone(),
            }],
            filter: Interval::from_bounds(rounded.next_down(), rounded.next_up()),
        })
    }

    pub(super) fn trigonometric(
        angle: &OriginalSphericalAngle,
        sine: bool,
        filter: Interval,
    ) -> Result<Self> {
        let (quarters, radians) = angle.components();
        let quarter = ExactRational::from_f64(0.25);
        let turns = quarters.try_product(&quarter)?;
        let offset = if sine { quarter } else { ExactRational::zero() };
        let phase = Phase {
            radians: radians.clone(),
            turns: turns.try_subtract(&offset)?.fractional()?,
        };
        let opposite = Phase {
            radians: negate(radians)?,
            turns: negate(&turns)?.try_subtract(&offset)?.fractional()?,
        };
        Self::normalized(
            vec![
                Term {
                    phase,
                    coefficient: ExactRational::from_f64(0.5),
                },
                Term {
                    phase: opposite,
                    coefficient: ExactRational::from_f64(if sine { -0.5 } else { 0.5 }),
                },
            ],
            filter,
        )
    }

    fn normalized(mut terms: Vec<Term>, filter: Interval) -> Result<Self> {
        terms.sort_unstable_by(|left, right| left.phase.cmp(&right.phase));
        let mut combined: Vec<Term> = Vec::with_capacity(terms.len());
        for term in terms {
            if let Some(previous) = combined.last_mut()
                && previous.phase == term.phase
            {
                previous.coefficient = previous.coefficient.try_add(&term.coefficient)?;
            } else {
                combined.push(term);
            }
        }
        combined.retain(|term| !term.coefficient.is_zero());
        Ok(Self {
            terms: combined,
            filter,
        })
    }

    /// Sufficient exact equality: the normalized Fourier terms match.
    /// A mismatch does not exclude equality through another angular identity.
    pub(super) fn same_expression(&self, other: &Self, work: &mut impl Work) -> Result<bool> {
        if self.terms.len() != other.terms.len() {
            return Ok(false);
        }
        for (a, b) in self.terms.iter().zip(&other.terms) {
            if !a.phase.radians.try_eq_with_work(&b.phase.radians, work)?
                || !a.phase.turns.try_eq_with_work(&b.phase.turns, work)?
                || !a.coefficient.try_eq_with_work(&b.coefficient, work)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn add(&self, other: &Self) -> Result<Self> {
        let mut terms = Vec::with_capacity(self.terms.len().wrapping_add(other.terms.len()));
        terms.extend_from_slice(&self.terms);
        terms.extend_from_slice(&other.terms);
        Self::normalized(terms, self.filter.add(other.filter))
    }

    pub(super) fn subtract(&self, other: &Self) -> Result<Self> {
        let mut terms = Vec::with_capacity(self.terms.len().wrapping_add(other.terms.len()));
        terms.extend_from_slice(&self.terms);
        for term in &other.terms {
            terms.push(Term {
                phase: term.phase.clone(),
                coefficient: negate(&term.coefficient)?,
            });
        }
        Self::normalized(terms, self.filter.sub(other.filter))
    }

    /// Reserve the symbolic term pairs before materializing a bounded wall
    /// product; adaptive evaluation is charged separately by `sign_with_work`.
    pub(super) fn charge_product(&self, other: &Self, work: &mut impl Work) -> Result<()> {
        work.charge_product_into_error(self.terms.len(), other.terms.len())
    }

    pub(super) fn product(&self, other: &Self) -> Result<Self> {
        let mut terms = Vec::with_capacity(self.terms.len().wrapping_mul(other.terms.len()));
        for first in &self.terms {
            for last in &other.terms {
                terms.push(Term {
                    phase: Phase {
                        radians: first.phase.radians.try_add(&last.phase.radians)?,
                        turns: first.phase.turns.try_add(&last.phase.turns)?.fractional()?,
                    },
                    coefficient: first.coefficient.try_product(&last.coefficient)?,
                });
            }
        }
        Self::normalized(terms, self.filter.mul(other.filter))
    }

    pub(super) const fn enclosure(&self) -> Interval {
        self.filter
    }

    pub(super) fn sign(&self, angles: &SourceAngles) -> Result<ExactSign> {
        self.sign_with_work(angles, &mut Unmetered)
    }

    pub(super) fn sign_with_work(
        &self,
        angles: &SourceAngles,
        work: &mut impl Work,
    ) -> Result<ExactSign> {
        work.charge_into_error(1)?;
        if let Some(sign) = filter_sign(self.filter) {
            return Ok(sign);
        }
        if self.is_zero_with_work(work)? {
            return Ok(ExactSign::Zero);
        }
        let mut bits = 64_i64;
        loop {
            let arithmetic = Fixed::new_with_work(bits, angles, work)?;
            let sum = self.fixed_bounds_with_work(&arithmetic, work)?;
            if let Some(sign) = arithmetic.sign(&sum) {
                return Ok(sign);
            }
            bits = bits
                .checked_mul(2)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
        }
    }

    /// Evaluate an outward enclosure without resolving cancellation first.
    pub(super) fn fixed_bounds(&self, arithmetic: &Fixed) -> Result<Bounds> {
        self.fixed_bounds_with_work(arithmetic, &mut Unmetered)
    }

    pub(super) fn fixed_bounds_with_work(
        &self,
        arithmetic: &Fixed,
        work: &mut impl Work,
    ) -> Result<Bounds> {
        let mut sum = arithmetic.zero();
        for term in &self.terms {
            arithmetic.charge_block(work)?;
            sum = arithmetic.add(
                &sum,
                &arithmetic.multiply(
                    &arithmetic.rational(&term.coefficient)?,
                    &arithmetic.cosine_with_work(&term.phase, work)?,
                )?,
            )?;
        }
        Ok(sum)
    }

    #[cfg(test)]
    pub(super) fn is_zero(&self) -> Result<bool> {
        self.is_zero_with_work(&mut Unmetered)
    }

    pub(super) fn is_zero_with_work(&self, work: &mut impl Work) -> Result<bool> {
        if filter_sign(self.filter).is_some() {
            return Ok(false);
        }
        work.charge_product_into_error(self.terms.len(), 1)?;
        for group in self
            .terms
            .chunk_by(|first, last| first.phase.radians == last.phase.radians)
        {
            // Lindemann–Weierstrass separates distinct rational-radian
            // exponentials over algebraic coefficients. Each remaining group
            // is a rational relation between roots of unity.
            if !roots_zero(group, work)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Equal phases cancelled without any roots-of-unity reduction.
    pub(super) const fn has_no_terms(&self) -> bool {
        self.terms.is_empty()
    }
}

pub(super) fn filter_sign(value: Interval) -> Option<ExactSign> {
    if value.lower() > 0.0 {
        Some(ExactSign::Positive)
    } else if value.upper() < 0.0 {
        Some(ExactSign::Negative)
    } else {
        None
    }
}

fn negate(value: &ExactRational) -> Result<ExactRational> {
    value.try_product(&ExactRational::from_f64(-1.0))
}

/// One integer exponent and rational coefficient in a sparse cyclotomic relation.
#[derive(Clone)]
struct RootTerm {
    exponent: ExactDyadic,
    coefficient: ExactRational,
}

fn normalized_roots(mut terms: Vec<RootTerm>, work: &mut impl Work) -> Result<Vec<RootTerm>> {
    let levels = terms.len().bit_width();
    work.charge_product_into_error(terms.len(), levels as usize + 1)?;
    terms.sort_unstable_by(|left, right| left.exponent.cmp(&right.exponent));
    let mut result: Vec<RootTerm> = Vec::with_capacity(terms.len());
    for term in terms {
        if let Some(previous) = result.last_mut()
            && previous.exponent == term.exponent
        {
            previous.coefficient = previous
                .coefficient
                .try_add_with_work(&term.coefficient, work)?;
        } else {
            result.push(term);
        }
    }
    result.retain(|term| !term.coefficient.is_zero());
    Ok(result)
}

/// Partition into Mann cosets before recursing over a squarefree order.
///
/// A minimal rational relation of at most k terms has quotient orders dividing
/// the product of primes through k (Mann's theorem). Large source denominators
/// therefore never require constructing their dense cyclotomic field.
fn roots_zero(terms: &[Term], work: &mut impl Work) -> Result<bool> {
    if terms.len() == 1 {
        return Ok(false);
    }
    let mut primes = Vec::new();
    for candidate in 2..=terms.len() {
        work.charge_into_error(1)?;
        let mut prime = true;
        for divisor in 2..=candidate.isqrt() {
            work.charge_into_error(1)?;
            if candidate.is_multiple_of(divisor) {
                prime = false;
                break;
            }
        }
        if prime {
            primes.push(candidate);
        }
    }
    let mut order = ExactDyadic::one();
    for &prime in &primes {
        work.charge_into_error(1)?;
        order = order.try_product(&ExactDyadic::from_i64(
            i64::try_from(prime).expect("a finite directional expression fits i64"),
        ))?;
    }
    let order_ratio = ExactRational::from_dyadic(order.clone());
    let mut cosets = Vec::<(ExactRational, ExactRational, Vec<RootTerm>)>::new();
    for term in terms {
        work.charge_product_into_error(cosets.len().saturating_add(1), 1)?;
        let scaled = term.phase.turns.try_product_with_work(&order_ratio, work)?;
        let coset = scaled.fractional_with_work(work)?;
        let mut matched = None;
        for (key, anchor, group) in &mut cosets {
            if key.try_eq_with_work(&coset, work)? {
                matched = Some((anchor, group));
                break;
            }
        }
        if let Some((anchor, group)) = matched {
            let exponent = term
                .phase
                .turns
                .try_subtract_with_work(anchor, work)?
                .fractional_with_work(work)?
                .try_product_with_work(&order_ratio, work)?;
            let (numerator, denominator) = exponent.components();
            group.push(RootTerm {
                exponent: numerator.try_exact_quotient_with_work(denominator, work)?,
                coefficient: term.coefficient.try_clone_with_work(work)?,
            });
        } else {
            cosets.push((coset, term.phase.turns.try_clone_with_work(work)?, vec![
                RootTerm {
                    exponent: ExactDyadic::zero(),
                    coefficient: term.coefficient.try_clone_with_work(work)?,
                },
            ]));
        }
    }
    for (_, _, group) in cosets {
        let mut group = normalized_roots(group, work)?;
        if group.is_empty() {
            continue;
        }
        if group.len() == 1 {
            return Ok(false);
        }
        // A common phase is nonzero, so it does not affect the zero test.
        // The gcd of the exponent differences removes every prime from the
        // Mann bound that this coset does not actually use.
        let anchor = group
            .first()
            .expect("nonempty coset")
            .exponent
            .try_clone_with_work(work)?;
        work.charge_product_into_error(group.len(), 2)?;
        let mut divisor = order.try_clone_with_work(work)?;
        for term in &mut group {
            term.exponent = term.exponent.try_subtract_ref_with_work(&anchor, work)?;
            if !divisor.is_one() {
                divisor = divisor.gcd_with_work(&term.exponent, work)?;
            }
        }
        let conductor = order.try_exact_quotient_with_work(&divisor, work)?;
        for term in &mut group {
            term.exponent = term.exponent.try_exact_quotient_with_work(&divisor, work)?;
        }
        let mut remaining = conductor.try_clone_with_work(work)?;
        let mut active = Vec::new();
        for &prime in &primes {
            work.charge_into_error(1)?;
            if remaining.is_one() {
                break;
            }
            let p = ExactDyadic::from_i64(
                i64::try_from(prime).expect("a finite directional expression fits i64"),
            );
            if remainder(&remaining, &p, work)?.is_zero() {
                active.push(prime);
                remaining = remaining.try_exact_quotient_with_work(&p, work)?;
            }
        }
        debug_assert!(remaining.is_one());
        if !squarefree_zero(group, conductor, &active, work)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn remainder(
    value: &ExactDyadic,
    modulus: &ExactDyadic,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    let quotient = value.nearest_integer_quotient_ties_to_zero_with_work(modulus, work)?;
    let mut result =
        value.try_subtract_ref_with_work(&quotient.try_product_with_work(modulus, work)?, work)?;
    if result.sign() == ExactSign::Negative {
        result = result.try_add_with_work(modulus.try_clone_with_work(work)?, work)?;
    }
    Ok(result)
}

/// Test sparse coefficients over coprime prime factors. Pending sibling
/// groups live on the heap rather than growing the native call stack.
fn squarefree_zero(
    terms: Vec<RootTerm>,
    order: ExactDyadic,
    primes: &[usize],
    work: &mut impl Work,
) -> Result<bool> {
    work.charge_into_error(1)?;
    let mut pending = vec![(terms, order, primes)];
    while let Some((terms, order, primes)) = pending.pop() {
        work.charge_into_error(1)?;
        if terms.is_empty() {
            continue;
        }
        if terms.len() == 1 {
            return Ok(false);
        }
        let Some((&prime, rest)) = primes.split_last() else {
            work.charge_product_into_error(terms.len(), 1)?;
            let sum = terms.iter().try_fold(ExactRational::zero(), |sum, term| {
                sum.try_add_with_work(&term.coefficient, work)
            })?;
            if !sum.is_zero() {
                return Ok(false);
            }
            continue;
        };
        let (other, mut groups) = split_prime(terms, &order, prime, work)?;
        if groups.iter().all(|group| !group.is_empty()) {
            // Over the coprime field the only relation among the prime's
            // powers is their complete sum. All coefficients must agree.
            let anchor = groups
                .iter()
                .enumerate()
                .min_by_key(|(_, group)| group.len())
                .map(|(index, _)| index)
                .expect("a prime has groups");
            let mut anchor = groups.swap_remove(anchor);
            for term in &mut anchor {
                term.coefficient = negate(&term.coefficient)?;
            }
            for group in &mut groups {
                work.charge_product_into_error(anchor.len(), 1)?;
                group.extend(anchor.iter().map(|term| RootTerm {
                    exponent: term.exponent.clone(),
                    coefficient: term.coefficient.clone(),
                }));
            }
            groups = groups
                .into_iter()
                .map(|group| normalized_roots(group, work))
                .collect::<Result<_>>()?;
        }
        work.charge_product_into_error(groups.len(), 1)?;
        pending.extend(
            groups
                .into_iter()
                .rev()
                .filter(|group| !group.is_empty())
                .map(|group| (group, other.clone(), rest)),
        );
    }
    Ok(true)
}

fn split_prime(
    terms: Vec<RootTerm>,
    order: &ExactDyadic,
    prime: usize,
    work: &mut impl Work,
) -> Result<(ExactDyadic, Vec<Vec<RootTerm>>)> {
    work.charge_product_into_error(prime, 2)?;
    work.charge_product_into_error(terms.len(), 1)?;
    let p = ExactDyadic::from_i64(
        i64::try_from(prime).expect("a finite directional expression fits i64"),
    );
    let other = order.try_exact_quotient_with_work(&p, work)?;
    let residue = remainder(&other, &p, work)?
        .to_usize()
        .expect("prime residue fits its native prime");
    let inverse = (1..prime)
        .find(|&candidate| {
            candidate.checked_mul(residue).map_or_else(
                || {
                    (candidate as u128)
                        .wrapping_mul(residue as u128)
                        .checked_rem(prime as u128)
                        == Some(1)
                },
                |product| product.checked_rem(prime) == Some(1),
            )
        })
        .expect("squarefree cofactor is invertible modulo its prime");
    let inverse_other = ExactDyadic::from_i64(
        i64::try_from(inverse).expect("a finite directional expression fits i64"),
    );
    let inverse_prime = other
        .try_product(&ExactDyadic::from_i64(
            i64::try_from(prime.wrapping_sub(inverse))
                .expect("a finite directional expression fits i64"),
        ))?
        .try_add(ExactDyadic::one())?
        .try_exact_quotient(&p)?;
    let mut groups = vec![Vec::new(); prime];
    for term in terms {
        let index = remainder(
            &term.exponent.try_product_with_work(&inverse_other, work)?,
            &p,
            work,
        )?
        .to_usize()
        .expect("prime residue fits its native prime");
        groups
            .get_mut(index)
            .expect("prime residue is in range")
            .push(RootTerm {
                exponent: remainder(
                    &term.exponent.try_product_with_work(&inverse_prime, work)?,
                    &other,
                    work,
                )?,
                coefficient: term.coefficient,
            });
    }
    let groups = groups
        .into_iter()
        .map(|group| normalized_roots(group, work))
        .collect::<Result<Vec<_>>>()?;
    Ok((other, groups))
}

impl crate::HeapSize for Phase {
    fn heap_bytes(&self) -> usize {
        self.radians
            .heap_bytes()
            .saturating_add(self.turns.heap_bytes())
    }
}

impl crate::HeapSize for Term {
    fn heap_bytes(&self) -> usize {
        self.phase
            .heap_bytes()
            .saturating_add(self.coefficient.heap_bytes())
    }
}

impl crate::HeapSize for Scalar {
    fn heap_bytes(&self) -> usize {
        self.terms.heap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A deterministic allowance used only to discriminate exact and refined phases.
    struct Allowance(u64);
    impl Work for Allowance {
        type Error = crate::error::Error;
        fn charge(&mut self, ticks: u64) -> Result<()> {
            self.0 = self
                .0
                .checked_sub(ticks)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            Ok(())
        }
        fn charge_product(&mut self, count: usize, ticks: usize) -> Result<()> {
            self.charge(crate::work::work_product_ticks(count, ticks)?)
        }
    }

    #[test]
    fn exact_zero_and_growing_precision_have_independent_debits() {
        let coefficient = ExactRational::one();
        let terms = [0.0, 0.5].map(|turns| Term {
            phase: Phase {
                radians: ExactRational::zero(),
                turns: ExactRational::from_f64(turns),
            },
            coefficient: coefficient.clone(),
        });
        // Fail in coset preparation, then resolve the exact cancellation.
        roots_zero(&terms, &mut Allowance(1)).unwrap_err();
        assert!(roots_zero(&terms, &mut Allowance(100_000)).unwrap());
        let angles = SourceAngles::new().unwrap();
        let tiny = OriginalSphericalAngle::from_radians(ExactRational::from_f64(1e-80));
        let sine = Scalar::trigonometric(&tiny, true, Interval::from_bounds(-1.0, 1.0)).unwrap();
        assert!(!sine.is_zero_with_work(&mut Allowance(100)).unwrap());
        sine.sign_with_work(&angles, &mut Allowance(100))
            .unwrap_err();
        assert_eq!(
            sine.sign_with_work(&angles, &mut Allowance(1_000_000))
                .unwrap(),
            ExactSign::Positive
        );
    }

    #[test]
    fn sparse_zero_retains_large_denominator_cosets_and_distinct_radians() {
        let mut denominator = ExactDyadic::one();
        denominator.exponent = 1100;
        let tiny = ExactRational::new(ExactDyadic::one(), denominator).unwrap();
        let term = |turns: ExactRational| Term {
            phase: Phase {
                radians: ExactRational::zero(),
                turns,
            },
            coefficient: ExactRational::one(),
        };
        let pair = [
            term(tiny.clone()),
            term(tiny.try_add(&ExactRational::from_f64(0.5)).unwrap()),
        ];
        assert!(roots_zero(&pair, &mut Unmetered).unwrap());
        let thirds = [
            term(ExactRational::zero()),
            term(
                ExactRational::one()
                    .try_quotient(&ExactRational::from_f64(3.0))
                    .unwrap(),
            ),
            term(
                ExactRational::from_f64(2.0)
                    .try_quotient(&ExactRational::from_f64(3.0))
                    .unwrap(),
            ),
        ];
        assert!(roots_zero(&thirds, &mut Unmetered).unwrap());
        assert!(!roots_zero(&thirds[..2], &mut Unmetered).unwrap());
        let mut shifted = pair.to_vec();
        shifted[1].phase.radians = tiny;
        let uncertain = Scalar::normalized(shifted, Interval::from_bounds(-2.0, 2.0)).unwrap();
        assert!(!uncertain.is_zero().unwrap());
    }

    #[test]
    fn sparse_zero_preserves_a_shifted_relation_using_both_prime_factors() {
        // 1 - ζ + ζ² = 0 for the primitive sixth root ζ.
        let terms = [1, -1, 1]
            .into_iter()
            .enumerate()
            .map(|(index, coefficient)| {
                let numerator = 1 + 7 * index as i64;
                Term {
                    phase: Phase {
                        radians: ExactRational::zero(),
                        turns: ExactRational::new(
                            ExactDyadic::from_i64(numerator),
                            ExactDyadic::from_i64(42),
                        )
                        .unwrap(),
                    },
                    coefficient: ExactRational::from_f64(f64::from(coefficient)),
                }
            })
            .collect::<Vec<_>>();
        assert!(roots_zero(&terms, &mut Unmetered).unwrap());
        assert!(!roots_zero(&terms[..2], &mut Unmetered).unwrap());
    }

    #[rstest::rstest]
    #[case::tiny(1e-322)]
    #[case::huge(1e308)]
    fn strict_radian_sign_refines_without_a_library_transcendental_error(#[case] radians: f64) {
        let angle = OriginalSphericalAngle::from_radians(ExactRational::from_f64(radians));
        let context = SourceAngles::new().unwrap();
        let cosine =
            Scalar::trigonometric(&angle, false, Interval::from_bounds(-1.0, 1.0)).unwrap();
        // A nonzero rational radian is not an odd multiple of mathematical pi.
        assert_eq!(
            cosine
                .add(&Scalar::constant(1.0))
                .unwrap()
                .sign(&context)
                .unwrap(),
            ExactSign::Positive,
        );
    }
}
