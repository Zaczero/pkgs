//! Shared bounds for operations whose small control parameters can amplify a
//! geometry into millions of generated items.

use crate::error::Result;
use crate::geometry::GeometryErrorKind;

/// Practical ceiling for one operation's generated coordinates/cells/work
/// items. Input-sized ingestion is deliberately not charged here. Batched
/// geometry operations charge each row's expansion, not a single allowance
/// shared by unrelated rows. This is not a process memory or time limit.
pub(crate) const GENERATED_ITEM_LIMIT: usize = 16_000_000;

/// Ceiling for the *pairwise* work a generated item count implies, when an
/// operation is quadratic in it. Two orders above [`GENERATED_ITEM_LIMIT`]
/// because a cell here is one compare rather than one stored coordinate: the
/// discrete Fréchet DP runs about 6·10⁸ cells per second, so this is roughly a
/// second and a half of work. Charged only against a caller-supplied
/// amplification parameter, never against the operand's own vertex count —
/// input size is the caller's business, `densify=1e-6` on a two-vertex line is
/// not.
pub(crate) const PAIRWISE_WORK_LIMIT: usize = 1_000_000_000;

/// Checked cumulative counter used before allocation or iterative expansion.
#[derive(Clone, Debug)]
pub(crate) struct ExpansionBudget {
    operation: &'static str,
    parameter: &'static str,
    used: usize,
    limit: usize,
}

/// Read-only capacity for a pending construction, borrowing its original account.
///
/// Input-proportional or already charged observations and temporary sites are
/// not publication. This view admits them without granting spend or input
/// credit; optional samples and final publication still use the original row.
#[derive(Clone, Copy)]
pub(crate) struct ProposalCapacity<'budget> {
    budget: &'budget ExpansionBudget,
    observations: usize,
    held: usize,
}

impl ProposalCapacity<'_> {
    /// Available observations, including mandatory and already charged sites.
    pub(crate) const fn remaining(self) -> usize {
        self.budget
            .remaining()
            .saturating_add(self.observations)
            .saturating_sub(self.held)
    }

    /// Admit prospective observations without spending the original account.
    pub(crate) fn check_additional(self, count: usize) -> Result<()> {
        if count > self.remaining() {
            let requested = self
                .held
                .checked_add(count)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            self.budget
                .check_additional(requested.saturating_sub(self.observations))?;
        }
        Ok(())
    }

    /// Hold already proposed or later mandatory sites inside this view.
    pub(crate) fn reserve(self, count: usize) -> Result<Self> {
        self.check_additional(count)?;
        Ok(Self {
            held: self.held.wrapping_add(count),
            ..self
        })
    }

    /// Lend sites that belong only to a temporary representation of this image.
    ///
    /// For example, an open disk observation uses a closed-ring proposer and
    /// immediately removes its closing occurrence. The original account never
    /// changes, and no capacity loan can escape into a publication operation.
    pub(crate) const fn with_temporary_capacity(self, count: usize) -> Self {
        Self {
            observations: self.observations.saturating_add(count),
            ..self
        }
    }
}

/// A scoped holdback for mandatory publication after optional generated work.
struct ReservedExpansion<'budget> {
    budget: &'budget mut ExpansionBudget,
    reserved: usize,
}

impl Drop for ReservedExpansion<'_> {
    fn drop(&mut self) {
        // Input baselines admitted inside the scope keep their credit. A cap
        // beyond usize already covers every representable generated count.
        self.budget.limit = self.budget.limit.saturating_add(self.reserved);
    }
}

impl ExpansionBudget {
    pub(crate) const fn new(operation: &'static str, parameter: &'static str) -> Self {
        Self {
            operation,
            parameter,
            used: 0,
            limit: GENERATED_ITEM_LIMIT,
        }
    }

    /// Input-proportional publication is bounded by representable storage,
    /// rather than by the small-control-parameter amplification ceiling.
    pub(crate) const fn for_input(operation: &'static str, parameter: &'static str) -> Self {
        Self {
            operation,
            parameter,
            used: 0,
            limit: usize::MAX,
        }
    }

    /// Continue charged preparation for a consumer, preserving spend and limit.
    ///
    /// Prepared inputs may serve independent operations. Each continuation
    /// starts from the same immutable preparation state, rather than resetting
    /// its counter or accumulating work from another consumer. Iterative work
    /// keeps its live mutable account across stages instead of forking per step.
    pub(crate) fn continue_for(&self, operation: &'static str, parameter: &'static str) -> Self {
        Self {
            operation,
            parameter,
            ..self.clone()
        }
    }

    pub(crate) const fn operation(&self) -> &'static str {
        self.operation
    }

    /// Remaining generated work available to a best-effort construction.
    pub(crate) const fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.used)
    }

    /// Borrow sampling capacity for mandatory or already charged observations.
    ///
    /// `observations` counts mandatory input-proportional comparison sites or
    /// retained sites whose generation was already charged, not fresh optional
    /// refinement or hypothetical output. Numerical work and accepted output
    /// continue to spend this account after the read-only sampling phase ends.
    pub(crate) const fn proposal_capacity(&self, observations: usize) -> ProposalCapacity<'_> {
        ProposalCapacity {
            budget: self,
            observations,
            held: 0,
        }
    }

    /// Withhold mandatory output while optional refinement spends this account.
    ///
    /// The closure receives the same account, including all prior spend.
    /// Releasing the holdback restores availability, never work credit. Spend
    /// and genuine input-baseline credits survive errors and unwinding.
    pub(crate) fn with_reserved<T>(
        &mut self,
        amount: usize,
        run: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.check_additional(amount)?;
        self.limit = self.limit.wrapping_sub(amount);
        let reservation = ReservedExpansion {
            budget: self,
            reserved: amount,
        };
        run(&mut *reservation.budget)
    }

    /// The quadratic sibling of [`Self::product`]: `left * right` against
    /// [`PAIRWISE_WORK_LIMIT`], for an operation whose cost is the product of
    /// two generated counts rather than their sum.
    pub(crate) fn pairwise(
        operation: &'static str,
        parameter: &'static str,
        left: usize,
        right: usize,
    ) -> Result<()> {
        let produced = left.saturating_mul(right);
        if produced > PAIRWISE_WORK_LIMIT {
            return Err(GeometryErrorKind::GeneratedOutputTooLarge {
                operation,
                parameter,
                produced,
                limit: PAIRWISE_WORK_LIMIT,
            }
            .into());
        }
        Ok(())
    }

    /// Charge only pairwise work added by parameter-driven expansion.
    pub(crate) fn pairwise_growth(
        operation: &'static str,
        parameter: &'static str,
        original: [usize; 2],
        expanded: [usize; 2],
    ) -> Result<()> {
        let [original_left, original_right] = original;
        let [expanded_left, expanded_right] = expanded;
        // Supported pointer widths fit twice in u128, so these products do
        // not overflow even when a pair count does not fit in usize.
        let baseline = (original_left as u128).wrapping_mul(original_right as u128);
        let total = (expanded_left as u128).wrapping_mul(expanded_right as u128);
        let produced = total.saturating_sub(baseline);
        Self::pairwise(
            operation,
            parameter,
            usize::try_from(produced).unwrap_or(usize::MAX),
            1,
        )
    }

    pub(crate) fn check(
        operation: &'static str,
        parameter: &'static str,
        produced: usize,
    ) -> Result<usize> {
        if produced > GENERATED_ITEM_LIMIT {
            return Err(GeometryErrorKind::GeneratedOutputTooLarge {
                operation,
                parameter,
                produced,
                limit: GENERATED_ITEM_LIMIT,
            }
            .into());
        }
        Ok(produced)
    }

    pub(crate) fn add(&mut self, amount: usize) -> Result<usize> {
        self.used = self.check_additional(amount)?;
        Ok(self.used)
    }

    /// Account input-proportional mandatory publication without spending the
    /// optional amplification allowance.
    ///
    /// Callers establish the linear relationship to admitted input: stored
    /// records and their required incident cut/pole ports qualify, whereas
    /// nonlinear construction and positional refinement do not. Both counters
    /// advance atomically; unrepresentable accounting leaves the budget intact.
    pub(crate) fn add_input_baseline(&mut self, amount: usize) -> Result<usize> {
        let used = self
            .used
            .checked_add(amount)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let limit = self
            .limit
            .checked_add(amount)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        self.used = used;
        self.limit = limit;
        Ok(used)
    }

    /// Validate prospective work without committing it. Count-only emitters
    /// call this for every distinct coordinate, so a preflight cannot spend
    /// billions of iterations before discovering it exceeds the budget.
    pub(crate) fn check_additional(&self, amount: usize) -> Result<usize> {
        let produced = match self.used.checked_add(amount) {
            Some(produced) => produced,
            None if self.limit != usize::MAX => usize::MAX,
            None => return Err(crate::error::ResourceError::SizeOverflow.into()),
        };
        if produced > self.limit {
            return Err(GeometryErrorKind::GeneratedOutputTooLarge {
                operation: self.operation,
                parameter: self.parameter,
                produced,
                limit: self.limit,
            }
            .into());
        }
        Ok(produced)
    }

    /// Charged work already committed by a prepared source.
    pub(crate) const fn used(&self) -> usize {
        self.used
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_work_cannot_consume_reserved_publication() {
        let mut budget = ExpansionBudget::new("test", "count");
        budget
            .with_reserved(5, |work| {
                work.add(work.remaining())?;
                work.add(1).unwrap_err();
                Ok(())
            })
            .unwrap();
        assert_eq!(budget.remaining(), 5);
        budget.add(5).unwrap();
        assert_eq!(budget.remaining(), 0);
    }

    #[test]
    fn reservation_error_preserves_spend_and_input_credit() {
        let mut budget = ExpansionBudget::new("test", "count");
        let initial = budget.remaining();
        let result: Result<()> = budget.with_reserved(7, |work| {
            work.add_input_baseline(3)?;
            work.add(2)?;
            Err(GeometryErrorKind::message("deliberate refinement failure"))
        });
        assert!(result.is_err());
        assert_eq!(budget.used(), 5);
        assert_eq!(budget.remaining(), initial - 2);
    }

    #[test]
    fn exact_limit_is_allowed_and_limit_plus_one_is_rejected() {
        let mut budget = ExpansionBudget::new("test", "count");
        assert_eq!(
            budget.add(GENERATED_ITEM_LIMIT).unwrap(),
            GENERATED_ITEM_LIMIT
        );
        budget.add(1).unwrap_err();
    }

    #[test]
    fn cumulative_addition_overflow_saturates_into_the_budget_error() {
        let mut budget = ExpansionBudget::new("test", "count");
        budget.add(GENERATED_ITEM_LIMIT).unwrap();
        let error = budget.check_additional(usize::MAX).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge {
                produced: usize::MAX,
                ..
            })
        ));
    }

    #[test]
    fn input_proportional_publication_has_no_parameter_amplification_limit() {
        let mut budget = ExpansionBudget::for_input("line_merge", "source edges");
        assert_eq!(
            budget.add(GENERATED_ITEM_LIMIT.wrapping_add(1)).unwrap(),
            GENERATED_ITEM_LIMIT.wrapping_add(1),
        );
        assert!(matches!(
            budget.check_additional(usize::MAX).unwrap_err().kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow),
        ));
    }

    #[test]
    fn input_baseline_preserves_optional_allowance_after_refinement() {
        let mut budget = ExpansionBudget::new("to_space", "generated records");
        budget.add(7).unwrap();
        let remaining = budget.remaining();
        budget
            .add_input_baseline(GENERATED_ITEM_LIMIT.wrapping_add(3))
            .unwrap();
        assert_eq!(budget.used(), GENERATED_ITEM_LIMIT.wrapping_add(10));
        assert_eq!(budget.remaining(), remaining);
        budget.add(remaining).unwrap();
        assert_eq!(budget.remaining(), 0);
        budget.add_input_baseline(2).unwrap();
        assert_eq!(budget.remaining(), 0);
        assert!(matches!(
            budget.add(1).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge { .. }),
        ));
    }

    #[test]
    fn proposal_observations_and_holdbacks_preserve_the_original_account() {
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(4)).unwrap();
        let before = budget.used();
        {
            let capacity = budget.proposal_capacity(7);
            assert_eq!(capacity.remaining(), 11);
            let optional = capacity.reserve(7).unwrap();
            optional.check_additional(4).unwrap();
            assert!(optional.check_additional(5).is_err());
            let closed = optional.with_temporary_capacity(1);
            closed.check_additional(5).unwrap();
            assert!(closed.check_additional(6).is_err());
            assert_eq!(budget.used(), before);
            assert_eq!(budget.remaining(), 4);
        }
        assert!(
            budget.add(5).is_err(),
            "proof sites grant no publication credit"
        );
        assert_eq!(budget.used(), before);
        budget.add(4).unwrap();
        assert_eq!(budget.remaining(), 0);
        budget.proposal_capacity(7).check_additional(7).unwrap();
        budget.add(1).unwrap_err();
    }

    #[test]
    fn proposal_reservations_reject_unrepresentable_observation_totals() {
        let budget = ExpansionBudget::for_input("buffer", "source observations");
        let capacity = budget.proposal_capacity(7).reserve(1).unwrap();
        assert!(matches!(
            capacity.check_additional(usize::MAX).unwrap_err().kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow),
        ));
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn input_baseline_overflow_is_atomic_and_structural() {
        let mut budget = ExpansionBudget::new("to_space", "generated records");
        budget.add(7).unwrap();
        let used = budget.used();
        let remaining = budget.remaining();
        assert!(matches!(
            budget.add_input_baseline(usize::MAX).unwrap_err().kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow),
        ));
        assert_eq!(budget.used(), used);
        assert_eq!(budget.remaining(), remaining);
        // Limit overflow must also leave `used` unchanged when adding the
        // corresponding input count itself would still be representable.
        assert!(matches!(
            budget
                .add_input_baseline(usize::MAX.wrapping_sub(7))
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow),
        ));
        assert_eq!(budget.used(), used);
        assert_eq!(budget.remaining(), remaining);
    }

    #[test]
    fn pairwise_limit_is_independent_of_generated_output_limit() {
        ExpansionBudget::pairwise("frechet_distance", "densify", 1_000_000, 1_000).unwrap();
        assert!(
            ExpansionBudget::pairwise("frechet_distance", "densify", 1_000_000, 1_001).is_err()
        );
    }

    #[test]
    fn pairwise_growth_does_not_cap_original_work() {
        ExpansionBudget::pairwise_growth("frechet_distance", "densify", [1_000_000, 1_000], [
            1_000_000, 1_000,
        ])
        .unwrap();
        assert!(
            ExpansionBudget::pairwise_growth("frechet_distance", "densify", [1_000_000, 1_000], [
                2_000_001, 1_000
            ],)
            .is_err()
        );
    }
}
