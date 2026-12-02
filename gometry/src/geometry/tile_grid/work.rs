//! Cumulative generated-grid work before periodic image materialization.

use crate::error::{ResourceError, Result};
use crate::geometry::{ExactDyadic, ExpansionBudget};

/// Actual logical-feature accounts behind a shared grid input directory.
///
/// One ordinary feature can have several native recipient rows. Pooled coverage
/// instead supplies its logical-row directory; missing slots have no account.
pub(in crate::geometry) enum GridFeatureBudgets<'work> {
    /// Standalone fixtures lend their one actual feature account to the shared router.
    #[cfg(test)]
    Feature(&'work mut ExpansionBudget),
    /// Input rows already name the pooled original logical-feature directory.
    Rows(&'work mut [Option<ExpansionBudget>]),
}

impl GridFeatureBudgets<'_> {
    /// Lend the admitted original feature's cumulative query account.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted paths retain original row IDs in this same feature account directory"
    )]
    pub(super) const fn feature(&mut self, row: usize) -> &mut ExpansionBudget {
        match self {
            #[cfg(test)]
            Self::Feature(budget) => budget,
            Self::Rows(rows) => rows[row]
                .as_mut()
                .expect("admitted grid paths belong to a present logical feature"),
        }
    }
}

/// Admit a periodic range before visiting copies, retaining required input ports.
///
/// The caller already accounts the actual input ports. Additional images spend
/// the SAME feature allowance; exact range arithmetic cannot round a huge count
/// into an admissible native count. Empty ranges allocate and spend nothing.
pub(super) fn charge_image_copies(
    first: &ExactDyadic,
    last: &ExactDyadic,
    input_images: usize,
    budget: &mut ExpansionBudget,
) -> Result<usize> {
    let required = image_count(first, last)?;
    let baseline = ExactDyadic::try_from_u128(
        false,
        u128::try_from(input_images).expect("native counts fit the dyadic constructor"),
        0,
    )?;
    charge_counts(&required, &baseline, 1, budget)
}

/// Charge only path copies introduced by the caller's buffer.
///
/// The unbuffered range already includes mandatory native periodic images and
/// the router's working halo. Each additional copy materializes every supplied
/// path point; all pieces and retries spend the same feature account.
pub(super) fn charge_image_growth(
    first: &ExactDyadic,
    last: &ExactDyadic,
    baseline: Option<&[ExactDyadic; 2]>,
    points: usize,
    budget: &mut ExpansionBudget,
) -> Result<usize> {
    let required = image_count(first, last)?;
    let baseline = baseline.map_or_else(
        || Ok(ExactDyadic::zero()),
        |[first, last]| image_count(first, last),
    )?;
    charge_counts(&required, &baseline, points, budget)
}

/// Count a closed integer range without narrowing its possibly huge ordinals.
fn image_count(first: &ExactDyadic, last: &ExactDyadic) -> Result<ExactDyadic> {
    if first.cmp(last).is_gt() {
        Ok(ExactDyadic::zero())
    } else {
        last.try_subtract_ref(first)?.try_add(ExactDyadic::one())
    }
}

/// Admit complete copy/storage counts before enumeration or publication.
fn charge_counts(
    required: &ExactDyadic,
    baseline: &ExactDyadic,
    points: usize,
    budget: &mut ExpansionBudget,
) -> Result<usize> {
    let copies = if required.cmp(baseline).is_gt() {
        required.try_subtract_ref(baseline)?
    } else {
        ExactDyadic::zero()
    };
    let points = ExactDyadic::try_from_u128(
        false,
        u128::try_from(points).expect("native counts fit the dyadic constructor"),
        0,
    )?;
    let generated = copies.try_product(&points)?;
    let remaining = budget.remaining();
    let allowance = ExactDyadic::try_from_u128(
        false,
        u128::try_from(remaining).expect("native counts fit the dyadic constructor"),
        0,
    )?;
    if generated.cmp(&allowance).is_gt() {
        let excess = remaining
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        return Err(budget
            .check_additional(excess)
            .expect_err("the exact copied-item count exceeds this feature's remaining allowance"));
    }
    let generated = generated
        .to_usize()
        .expect("the admitted copied-item count fits its native allowance");
    let total = required.to_usize().ok_or(ResourceError::SizeOverflow)?;
    budget.add(generated)?;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::GeometryErrorKind;

    #[test]
    fn buffer_growth_counts_points_before_narrowing_huge_image_ordinals() {
        let first = ExactDyadic::try_from_u128(false, 1, 2000).unwrap();
        let last = ExactDyadic::try_add_refs(&first, &ExactDyadic::from_i64(2)).unwrap();
        for remaining in [5, 6] {
            let mut budget = ExpansionBudget::new("MVT", "buffer");
            budget
                .add(budget.remaining().checked_sub(remaining).unwrap())
                .unwrap();
            let result = charge_image_growth(
                &first,
                &last,
                Some(&[first.clone(), first.clone()]),
                3,
                &mut budget,
            );
            if remaining == 6 {
                assert_eq!(result.unwrap(), 3);
                assert_eq!(budget.remaining(), 0);
            } else {
                assert!(matches!(
                    result.unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    ),
                ));
                assert_eq!(
                    budget.remaining(),
                    5,
                    "rejection precedes copying any prefix"
                );
            }
        }
    }

    #[test]
    fn exact_image_count_uses_the_difference_of_unrepresentable_ordinals() {
        let first = ExactDyadic::try_from_u128(false, 1, 2000).unwrap();
        let last = ExactDyadic::try_add_refs(&first, &ExactDyadic::from_i64(2)).unwrap();
        for remaining in [1, 2] {
            let mut budget = ExpansionBudget::new("MVT", "buffer");
            budget
                .add(budget.remaining().checked_sub(remaining).unwrap())
                .unwrap();
            let result = charge_image_copies(&first, &last, 1, &mut budget);
            if remaining == 2 {
                assert_eq!(result.unwrap(), 3);
                assert_eq!(budget.remaining(), 0);
            } else {
                assert!(matches!(
                    result.unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    ),
                ));
                assert_eq!(
                    budget.remaining(),
                    1,
                    "rejected copies must not spend an admitted prefix"
                );
            }
        }
    }
}
