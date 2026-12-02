//! Attribute resolution over original record identities and logical multiplicities.
//!
//! Geometry-specific binders identify eligible original vertices or events before
//! entering this owner. Subdivision, native graph incidences and publication sites
//! are not additional records. Z uses a weighted mean; M requires one common
//! resolution interval after each evaluated sample's allowance is applied.

use super::EvaluatedSourceMeasure;
use crate::error::Result;
use crate::geometry::{CoordinateAxes, ExactDyadic, ExactRational, MOrdinate, Point, ZOrdinate};

/// An original record's attribute location, independent of its constructed image.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry) enum OriginalValueSite {
    /// Nonclosing vertex ordinal in the original path; ring closure names zero.
    Vertex(usize),
    /// One generated sample on an original source edge, including a projected
    /// endpoint without an original endpoint-image binding.
    Interior { source: usize },
}

/// Identity used to collapse repeated bindings without collapsing original records.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct OriginalValueId {
    /// Stable record identity in the shared source catalog.
    pub(in crate::geometry) record: usize,
    /// Original vertex or edge identity within that record.
    pub(in crate::geometry) site: OriginalValueSite,
}

/// One eligible original record's values, before cross-record resolution.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct SourceValue {
    /// Original record and retained source location used to deduplicate it.
    pub(in crate::geometry) id: OriginalValueId,
    /// Stored or interpolated Z before occurrence-weighted averaging.
    pub(in crate::geometry) z: Option<f64>,
    /// Stored or evaluated M with its additional source-accuracy allowance.
    pub(in crate::geometry) m: Option<EvaluatedSourceMeasure>,
}

impl SourceValue {
    pub(in crate::geometry) fn vertex(record: usize, vertex: usize, point: Point) -> Self {
        Self {
            id: OriginalValueId {
                record,
                site: OriginalValueSite::Vertex(vertex),
            },
            z: point.z(),
            m: point.m().map(EvaluatedSourceMeasure::exact),
        }
    }
}

/// Common inclusive candidate interval and preferred M representative.
#[derive(Default)]
enum MeasureResolution {
    /// No eligible source measure has contributed.
    #[default]
    Empty,
    /// Candidates share the inclusive range so far; a sole candidate may be unqualified.
    Agreed {
        /// Greatest candidate lower endpoint seen.
        lower: f64,
        /// Least candidate upper endpoint seen.
        upper: f64,
        /// Whether all contributing source identities have qualified intervals.
        qualified: bool,
        /// Preferred candidate's returned binary64 value.
        value: f64,
        /// Preferred candidate's additional evaluator allowance.
        allowance: f64,
        /// Whether the preferred candidate is a stored original vertex.
        literal: bool,
    },
    /// Eligible source intervals do not admit one common M value.
    Conflict,
}

impl MeasureResolution {
    fn observe(&mut self, candidate: Option<MeasureGroup>, literal: bool) {
        let Some(candidate) = candidate else { return };
        match self {
            Self::Empty => {
                *self = Self::Agreed {
                    lower: candidate.lower,
                    upper: candidate.upper,
                    qualified: candidate.qualified,
                    value: candidate.preferred.value,
                    allowance: candidate.preferred.absolute_allowance,
                    literal,
                };
            },
            Self::Agreed {
                lower: common_lower,
                upper: common_upper,
                qualified,
                value,
                allowance,
                literal: preferred_literal,
            } => {
                if !candidate.qualified || !*qualified {
                    *self = Self::Conflict;
                    return;
                }
                *common_lower = common_lower.max(candidate.lower);
                *common_upper = common_upper.min(candidate.upper);
                if *common_lower > *common_upper {
                    *self = Self::Conflict;
                } else if (literal && !*preferred_literal)
                    || (literal == *preferred_literal
                        && measure_precedes(candidate.preferred, EvaluatedSourceMeasure {
                            value: *value,
                            absolute_allowance: *allowance,
                        }))
                {
                    *value = candidate.preferred.value;
                    *allowance = candidate.preferred.absolute_allowance;
                    *preferred_literal = literal;
                }
            },
            Self::Conflict => {},
        }
    }

    const fn value(&self) -> Option<f64> {
        match self {
            Self::Agreed { value, .. } => Some(*value),
            Self::Empty | Self::Conflict => None,
        }
    }
}

// M tie-breaking keeps the numeric minimum and positive zero.
fn measure_precedes(candidate: EvaluatedSourceMeasure, incumbent: EvaluatedSourceMeasure) -> bool {
    let allowance = candidate
        .absolute_allowance
        .total_cmp(&incumbent.absolute_allowance);
    allowance.is_lt()
        || (allowance.is_eq()
            && (candidate.value < incumbent.value
                || (candidate.value == 0.0
                    && incumbent.value == 0.0
                    && candidate.value.is_sign_positive())))
}

/// Enclose one evaluated M candidate's binary64 resolution interval plus its
/// source evaluator's practical absolute allowance. Infinite allowance is
/// retained for a sole candidate but cannot establish agreement with another.
// Zero allowance preserves the exact adjacent-binary64 interval.
fn candidate_interval(candidate: EvaluatedSourceMeasure) -> (f64, f64) {
    let lower = candidate.value.next_down();
    let upper = candidate.value.next_up();
    if candidate.absolute_allowance == 0.0 {
        (lower, upper)
    } else {
        (
            (lower - candidate.absolute_allowance).next_down(),
            (upper + candidate.absolute_allowance).next_up(),
        )
    }
}

/// Treat repeated identities as one source sample while checking that multiple
/// evaluations of that sample have a common qualified M range.
struct MeasureGroup {
    /// Candidate selected by allowance and deterministic value order.
    preferred: EvaluatedSourceMeasure,
    /// Maximum lower bound across all evaluations of this identity.
    lower: f64,
    /// Minimum upper bound across all evaluations of this identity.
    upper: f64,
    /// False when any evaluation is unqualified or their bounds are disjoint.
    qualified: bool,
}

fn resolve_duplicate_measure(values: &[SourceValue]) -> Option<MeasureGroup> {
    let mut preferred = None;
    let mut lower = f64::NEG_INFINITY;
    let mut upper = f64::INFINITY;
    let mut unqualified = false;
    for record in values {
        let Some(candidate) = record.m else {
            continue;
        };
        if preferred.is_none_or(|incumbent| measure_precedes(candidate, incumbent)) {
            preferred = Some(candidate);
        }
        if !candidate.absolute_allowance.is_finite() {
            unqualified = true;
            continue;
        }
        let (candidate_lower, candidate_upper) = candidate_interval(candidate);
        lower = lower.max(candidate_lower);
        upper = upper.min(candidate_upper);
    }
    let preferred = preferred?;
    let qualified = !unqualified && lower <= upper;
    Some(MeasureGroup {
        preferred: if qualified {
            preferred
        } else {
            EvaluatedSourceMeasure::unqualified(preferred.value)
        },
        lower: if qualified { lower } else { f64::NEG_INFINITY },
        upper: if qualified { upper } else { f64::INFINITY },
        qualified,
    })
}

/// Resolve a site's eligible original records through one shared field policy.
///
/// Repeated identities contribute one Z record. Repeated M evaluations are
/// qualified as one source sample only when their intervals share a value.
/// `weight` supplies an optional positive exact integer count of original
/// logical occurrences, not native fragments or incidences; absent weights
/// mean one occurrence. Missing values do not contribute a count.
/// The caller retains and reuses the staging vector across publication sites.
pub(in crate::geometry) fn resolve_original_values<'a>(
    values: &mut Vec<SourceValue>,
    axes: CoordinateAxes,
    mut weight: impl FnMut(usize) -> Option<&'a ExactDyadic>,
) -> Result<(ZOrdinate, MOrdinate)> {
    values.sort_unstable_by_key(|record| record.id);
    let mut m = MeasureResolution::default();
    if axes.has_m() {
        let mut start = 0;
        while start < values.len() {
            let id = values
                .get(start)
                .expect("source-value group starts within its sorted vector")
                .id;
            let mut end = start.wrapping_add(1);
            while values.get(end).is_some_and(|candidate| candidate.id == id) {
                end = end.wrapping_add(1);
            }
            let group = values
                .get(start..end)
                .expect("source-value group is a sorted vector range");
            m.observe(
                resolve_duplicate_measure(group),
                matches!(id.site, OriginalValueSite::Vertex(_)),
            );
            start = end;
        }
    }
    values.dedup_by_key(|record| record.id);
    let unit_weight = ExactDyadic::one();
    if !axes.has_z() {
        return Ok((ZOrdinate(None), MOrdinate(m.value())));
    }
    let mut weighted = values.iter().filter_map(|record| {
        record
            .z
            .map(|value| (value, weight(record.id.record).unwrap_or(&unit_weight)))
    });
    let Some((first, first_weight)) = weighted.next() else {
        return Ok((ZOrdinate(None), MOrdinate(m.value())));
    };
    let Some((second, second_weight)) = weighted.next() else {
        let value = if first_weight.is_one() {
            first
        } else {
            first + 0.0
        };
        return Ok((ZOrdinate(Some(value)), MOrdinate(m.value())));
    };
    // Keep the sum and count in their own range: a finite mean can survive a
    // nonrepresentable f64 sum, and compact DAG weights can exceed machine words.
    let mut numerator = ExactDyadic::from_f64(first)
        .try_product(first_weight)?
        .try_add(ExactDyadic::from_f64(second).try_product(second_weight)?)?;
    let mut denominator = ExactDyadic::try_add_refs(first_weight, second_weight)?;
    for (value, weight) in weighted {
        numerator = numerator.try_add(ExactDyadic::from_f64(value).try_product(weight)?)?;
        denominator = ExactDyadic::try_add_refs(&denominator, weight)?;
    }
    let z = ExactRational::new(numerator, denominator)?.round()?;
    Ok((ZOrdinate(Some(z)), MOrdinate(m.value())))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(record: usize, site: OriginalValueSite, m: EvaluatedSourceMeasure) -> SourceValue {
        SourceValue {
            id: OriginalValueId { record, site },
            z: None,
            m: Some(m),
        }
    }

    fn resolve_m(values: &mut Vec<SourceValue>) -> Option<f64> {
        resolve_original_values(values, CoordinateAxes::XYM, |_| None)
            .unwrap()
            .1
            .0
    }

    #[test]
    fn sole_unqualified_measure_preserves_its_value_and_signed_zero() {
        let identity = OriginalValueSite::Interior { source: 0 };
        let mut values = vec![
            value(0, identity, EvaluatedSourceMeasure::unqualified(-0.0)),
            value(0, identity, EvaluatedSourceMeasure::unqualified(-0.0)),
        ];

        assert_eq!(
            resolve_m(&mut values).unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
    }

    #[test]
    fn unqualified_candidate_cannot_establish_multi_source_agreement() {
        let mut values = vec![
            value(
                0,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(4.0),
            ),
            value(
                1,
                OriginalValueSite::Interior { source: 1 },
                EvaluatedSourceMeasure::unqualified(4.0),
            ),
        ];

        assert_eq!(resolve_m(&mut values), None);
    }

    #[test]
    fn literal_value_wins_over_a_lower_evaluated_value() {
        let mut values = vec![
            value(
                0,
                OriginalValueSite::Interior { source: 0 },
                EvaluatedSourceMeasure {
                    value: 100.0,
                    absolute_allowance: 0.1,
                },
            ),
            value(
                1,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(100.05),
            ),
        ];

        assert_eq!(resolve_m(&mut values), Some(100.05));
    }

    #[test]
    fn duplicate_identity_keeps_its_full_intersection_for_other_sources() {
        let identity = OriginalValueSite::Interior { source: 4 };
        let mut values = vec![
            value(0, identity, EvaluatedSourceMeasure {
                value: 0.0,
                absolute_allowance: 10.0,
            }),
            value(0, identity, EvaluatedSourceMeasure {
                value: 10.0,
                absolute_allowance: 1.0,
            }),
            value(
                1,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(11.0),
            ),
        ];

        assert_eq!(resolve_m(&mut values), None);
    }

    #[test]
    fn evaluated_ties_choose_smallest_allowance_then_smallest_value() {
        let mut values = vec![
            value(
                0,
                OriginalValueSite::Interior { source: 0 },
                EvaluatedSourceMeasure {
                    value: 100.0,
                    absolute_allowance: 0.02,
                },
            ),
            value(
                1,
                OriginalValueSite::Interior { source: 1 },
                EvaluatedSourceMeasure {
                    value: 100.01,
                    absolute_allowance: 0.01,
                },
            ),
            value(
                2,
                OriginalValueSite::Interior { source: 2 },
                EvaluatedSourceMeasure {
                    value: 99.99,
                    absolute_allowance: 0.01,
                },
            ),
        ];

        assert_eq!(resolve_m(&mut values), Some(99.99));

        let mut zeroes = vec![
            value(
                0,
                OriginalValueSite::Interior { source: 0 },
                EvaluatedSourceMeasure::exact(-0.0),
            ),
            value(
                1,
                OriginalValueSite::Interior { source: 1 },
                EvaluatedSourceMeasure::exact(0.0),
            ),
        ];
        assert_eq!(resolve_m(&mut zeroes).unwrap().to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn large_absolute_allowances_compare_near_cancellation_values() {
        let mut values = vec![
            value(
                0,
                OriginalValueSite::Interior { source: 0 },
                EvaluatedSourceMeasure {
                    value: 0.0,
                    absolute_allowance: 1e285,
                },
            ),
            value(
                1,
                OriginalValueSite::Interior { source: 1 },
                EvaluatedSourceMeasure {
                    value: 5e284,
                    absolute_allowance: 1e285,
                },
            ),
        ];

        assert_eq!(resolve_m(&mut values), Some(0.0));
    }

    #[test]
    fn affine_cancellation_allowance_keeps_a_common_zero_candidate() {
        let source = [
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(-1e300))),
            Point::new_raw_axes(1.0, 0.0, ZOrdinate(None), MOrdinate(Some(1e300))),
        ];
        let center = ExactRational::from_f64(0.5);
        let rounded = ExactRational::from_f64(0.5_f64.next_up());
        let radius = 0.5_f64.next_up() - 0.5;
        let mut work = crate::work::Unmetered;
        let centered =
            super::super::affine_source_measure_estimate(&source, &center, 0.0, &mut work)
                .unwrap()
                .unwrap();
        let neighboring =
            super::super::affine_source_measure_estimate(&source, &rounded, radius, &mut work)
                .unwrap()
                .unwrap();
        assert!(neighboring.absolute_allowance >= neighboring.value.abs());
        let mut values = vec![
            value(0, OriginalValueSite::Interior { source: 0 }, centered),
            value(1, OriginalValueSite::Interior { source: 1 }, neighboring),
        ];

        assert_eq!(resolve_m(&mut values), Some(0.0));
    }

    #[test]
    fn common_interval_rejects_a_pairwise_agreement_chain() {
        let first = 1.0_f64;
        let second = first.next_up();
        let third = second.next_up();
        let fourth = third.next_up();
        let mut values = vec![
            value(
                0,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(first),
            ),
            value(
                1,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(second),
            ),
            value(
                2,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(third),
            ),
            value(
                3,
                OriginalValueSite::Vertex(0),
                EvaluatedSourceMeasure::exact(fourth),
            ),
        ];

        assert_eq!(resolve_m(&mut values), None);
        values.reverse();
        assert_eq!(resolve_m(&mut values), None);
    }
}
