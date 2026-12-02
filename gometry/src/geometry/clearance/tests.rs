//! Exact axis-aligned source models exercise the shared frontier's guarantees.

use super::*;
use crate::geometry::ExpansionBudget;

/// These tokens deliberately carry no Clone/Copy requirement.
#[derive(Debug, PartialEq)]
enum AxisLocation {
    KnownSeed,
    Parameter(f64),
}

/// A closed x-axis interval, with an attained seed in that interval.
struct AxisSource {
    interval: [f64; 2],
    seed: f64,
}

impl<T: ClearanceObjective> ClearanceSource<T> for AxisSource {
    type Patch = [f64; 2];
    type Witness = AxisLocation;

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        Ok(vec![self.interval])
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<AxisLocation>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        visit(ClearanceWitness {
            point: Point::new_raw_xy(self.seed, 0.0),
            locator: AxisLocation::KnownSeed,
        })
    }

    fn probe(&mut self, &[low, high]: &[f64; 2]) -> Result<Option<ClearanceProbe<AxisLocation>>> {
        let middle = f64::midpoint(low, high);
        let [start, end] = self.interval;
        let parameter = if end > start {
            (middle - start) / (end - start)
        } else {
            0.0
        };
        Ok(Some(ClearanceProbe {
            center: Point::new_raw_xy(middle, 0.0),
            selected: Some(AxisLocation::Parameter(parameter)),
            witness_error: 0.0,
            radius: (middle - low).max(high - middle),
        }))
    }

    fn split(&self, &[low, high]: &[f64; 2]) -> Result<Option<[[f64; 2]; 2]>> {
        let middle = f64::midpoint(low, high);
        Ok((middle > low && middle < high).then_some([[low, middle], [middle, high]]))
    }
}

/// Nearest distance to finite x-axis sites, in the same metre frame.
struct AxisSites<const N: usize>([f64; N]);

impl<const N: usize> ClearanceObjective for AxisSites<N> {
    type Witness = usize;

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<usize>> {
        assert!(error.is_none_or(|error| error.is_finite() && error >= 0.0));
        let (index, distance) = self
            .0
            .iter()
            .enumerate()
            .map(|(index, site)| (index, (point.x - site).abs()))
            .min_by(|left, right| left.1.total_cmp(&right.1))
            .expect("the control target is nonempty");
        Ok(ClearanceSample {
            bounds: ClearanceSampleBounds {
                estimate: distance,
                lower: distance,
                upper: distance,
            },
            witness: index,
        })
    }
}

/// Farthest distance to the two endpoints of the unit interval.
struct FarthestEndpoints;

impl ClearanceObjective for FarthestEndpoints {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        _: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let distance = point.x.abs().max((point.x - 1.0).abs());
        Ok(ClearanceSample {
            bounds: ClearanceSampleBounds {
                estimate: distance,
                lower: distance,
                upper: distance,
            },
            witness: (),
        })
    }
}

#[test]
fn minimum_can_optimize_a_farthest_distance_objective() {
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 0.0,
        },
        &mut FarthestEndpoints,
        ClearanceAccuracy::new(Some(1e-6), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("circle", "tolerance"),
    )
    .unwrap();
    let attained = result.attained.unwrap();
    assert_eq!(attained.source.point.x, 0.5);
    assert_eq!(attained.sample.bounds.estimate, 0.5);
    assert!(result.bounds.lower <= 0.5 && result.bounds.upper >= 0.5);
}

#[test]
fn independent_global_bound_closes_a_seed_before_cover_evaluation() {
    counters::reset();
    counters::set_source_evaluation_limit(1);
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 0.500_000_25,
        },
        &mut FarthestEndpoints,
        ClearanceAccuracy::new(Some(1e-6), 0.0),
        ClearanceBounds {
            lower: 0.5,
            upper: f64::INFINITY,
        },
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("circle", "tolerance"),
    );
    let evaluations = counters::source_evaluations();
    counters::reset();
    let result = result.unwrap();
    assert_eq!(evaluations, 1);
    assert!(result.attained.is_some());
    assert!(result.bounds.lower <= 0.5 && result.bounds.upper >= 0.5);
    assert!(result.bounds.upper - result.bounds.lower <= 1e-6);
}

#[test]
fn continuous_maximum_has_an_attained_center() {
    let maximum = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 0.0,
        },
        &mut AxisSites([0.0, 1.0]),
        ClearanceAccuracy::new(Some(1e-5), 0.0),
        ClearanceBounds {
            lower: 0.0,
            upper: 1.0,
        },
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    // The nearest endpoint is at most half a unit away everywhere, and the
    // midpoint attains that bound. This checks both extremum directions.
    let center = maximum
        .attained
        .as_ref()
        .map(|value| value.source.point)
        .expect("nonempty source has an attained center");
    assert_eq!(center, Point::new_raw_xy(0.5, 0.0));
    assert_eq!(maximum.estimate(), Some(0.5));
    assert!(maximum.bounds.lower <= 0.5 && maximum.bounds.upper >= 0.5);
    assert!(maximum.bounds.upper - maximum.bounds.lower <= 1e-5);
}

#[rstest::rstest]
#[case::dominated(0.75)]
#[case::reverse_wins(0.25)]
fn incumbent_prunes_only_the_combined_maximum(#[case] incumbent: f64) {
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 0.0,
        },
        &mut AxisSites([0.0, 1.0]),
        ClearanceAccuracy::new(Some(1e-6), 0.0),
        ClearanceBounds {
            lower: 0.0,
            upper: 1.0,
        },
        ClearanceGoal::MaximumWithIncumbent(incumbent),
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    assert!(result.bounds.lower <= 0.5 && result.bounds.upper >= 0.5);
    let combined = result.estimate().unwrap_or(0.0).max(incumbent);
    assert!((combined - 0.5_f64.max(incumbent)).abs() <= 1e-6);
    assert!(result.bounds.upper <= combined + 1e-6);
}

/// An unqualified nearest provider still has a useful attained estimate.
struct UnqualifiedSite;

impl ClearanceObjective for UnqualifiedSite {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        assert!(error.is_none_or(|error| error.is_finite() && error >= 0.0));
        Ok(NearestDistanceBounds::unknown(point.x.abs()).into())
    }
}

#[test]
fn first_attained_minimum_is_qualified_after_its_scale_is_known() {
    struct RequestedBounds {
        calls: Vec<(f64, Option<f64>)>,
    }
    impl ClearanceObjective for RequestedBounds {
        type Witness = f64;

        fn evaluate(
            &mut self,
            point: Point,
            error: Option<f64>,
            _: &mut ExpansionBudget,
        ) -> Result<ClearanceSample<f64>> {
            self.calls.push((point.x, error));
            let distance = 2.0 - point.x;
            let bounds = if error.is_some() {
                ClearanceSampleBounds {
                    estimate: distance,
                    lower: distance,
                    upper: distance,
                }
            } else {
                NearestDistanceBounds::unknown(distance).into()
            };
            Ok(ClearanceSample {
                bounds,
                witness: point.x,
            })
        }
    }

    // The first source witness is already the true minimum. Later source
    // probes have worse estimates and cannot qualify that earlier witness.
    let mut target = RequestedBounds { calls: Vec::new() };
    counters::reset();
    counters::set_source_evaluation_limit(4);
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 1.0,
        },
        &mut target,
        ClearanceAccuracy::relative(1e-8, 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("distance", "refinement"),
    );
    let source_evaluations = counters::source_evaluations();
    counters::reset();
    let result = result.unwrap();
    let attained = result.attained.expect("the seed is attained");
    assert_eq!(attained.source.point.x, 1.0);
    assert_eq!(attained.sample.witness, 1.0);
    assert_eq!(attained.sample.bounds.estimate, 1.0);
    assert_eq!(attained.sample.bounds.upper, 1.0);
    assert!(result.bounds.lower <= 1.0);
    assert_eq!(result.bounds.upper, 1.0);
    assert!(result.bounds.upper - result.bounds.lower <= 1e-8);
    assert_eq!(target.calls[0].0, 1.0);
    assert!(target.calls[0].1.is_none());
    assert_eq!(target.calls[1].0, 1.0);
    assert!(target.calls[1].1.is_some());
    // One source seed and its complete midpoint cover suffice.
    assert_eq!(source_evaluations, 2);
}

#[test]
fn first_seed_stays_unresolved_when_requested_bounds_are_unavailable() {
    let result = search_clearance(
        &mut AxisSource {
            interval: [1.0, 1.0],
            seed: 1.0,
        },
        &mut UnqualifiedSite,
        ClearanceAccuracy::relative(1e-8, 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("distance", "refinement"),
    )
    .unwrap();
    let attained = result.attained.expect("the seed is attained");
    assert_eq!(attained.source.point.x, 1.0);
    assert_eq!(attained.sample.bounds.estimate, 1.0);
    assert!(attained.sample.bounds.upper.is_infinite());
    assert_eq!(result.bounds.lower, 0.0);
    assert!(result.bounds.upper.is_infinite());
}

#[test]
fn nonempty_cover_bounds_a_maximum_without_inventing_a_witness() {
    struct NonemptyCover;
    impl ClearanceSource<AxisSites<1>> for NonemptyCover {
        type Patch = ();
        type Witness = ();

        fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
            Ok(vec![()])
        }

        fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
            &mut self,
            _: Visitor,
        ) -> Result<()> {
            Ok(())
        }

        fn probe(&mut self, (): &()) -> Result<Option<ClearanceProbe<()>>> {
            Ok(Some(ClearanceProbe {
                center: Point::new_raw_xy(1.0, 0.0),
                selected: None,
                witness_error: 0.0,
                radius: 0.25,
            }))
        }

        fn split(&self, (): &()) -> Result<Option<[(); 2]>> {
            Ok(None)
        }

        fn patch_nonempty(&self, (): &()) -> bool {
            true
        }
    }

    let result = search_clearance(
        &mut NonemptyCover,
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(None, 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "tolerance"),
    )
    .unwrap();
    assert!(result.attained.is_none());
    assert!(result.bounds.lower <= 0.75 && result.bounds.lower > 0.74);
    assert!(result.bounds.upper >= 1.25);
}

#[test]
fn nonattained_cover_does_not_finish_or_prune_an_inferior_witness() {
    struct CoveredMaximum;
    impl ClearanceSource<AxisSites<1>> for CoveredMaximum {
        type Patch = u8;
        type Witness = ();

        fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
            Ok(vec![0])
        }

        fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
            &mut self,
            mut visit: Visitor,
        ) -> Result<()> {
            visit(ClearanceWitness {
                point: Point::new_raw_xy(0.0, 0.0),
                locator: (),
            })
        }

        fn probe(&mut self, patch: &u8) -> Result<Option<ClearanceProbe<()>>> {
            let (x, radius, selected) = match patch {
                0 => (10.0, 1.0, None),
                1 => (9.5, 0.0, Some(())),
                _ => (10.5, 0.0, Some(())),
            };
            Ok(Some(ClearanceProbe {
                center: Point::new_raw_xy(x, 0.0),
                selected,
                witness_error: 0.0,
                radius,
            }))
        }

        fn split(&self, patch: &u8) -> Result<Option<[u8; 2]>> {
            Ok((*patch == 0).then_some([1, 2]))
        }

        fn patch_nonempty(&self, _: &u8) -> bool {
            true
        }
    }

    for goal in [ClearanceGoal::Maximum, ClearanceGoal::Above(5.0)] {
        let result = search_clearance(
            &mut CoveredMaximum,
            &mut AxisSites([0.0]),
            ClearanceAccuracy::new(Some(3.0), 0.0),
            ClearanceBounds::UNKNOWN,
            goal,
            &mut ExpansionBudget::new("clearance", "tolerance"),
        )
        .unwrap();
        let attained = result.attained.expect("the source has a selected witness");
        assert!(attained.sample.bounds.lower > 5.0);
        assert!(attained.source.point.x >= 9.5);
    }
}

#[test]
fn independent_minimum_bound_does_not_prune_an_inferior_witness() {
    struct CoveredMinimum;
    impl ClearanceSource<AxisSites<1>> for CoveredMinimum {
        type Patch = u8;
        type Witness = ();

        fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
            Ok(vec![0])
        }

        fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
            &mut self,
            mut visit: Visitor,
        ) -> Result<()> {
            visit(ClearanceWitness {
                point: Point::new_raw_xy(10.0, 0.0),
                locator: (),
            })
        }

        fn probe(&mut self, patch: &u8) -> Result<Option<ClearanceProbe<()>>> {
            let (x, radius, selected) = match patch {
                0 => (1.0, 0.25, None),
                1 => (0.75, 0.0, Some(())),
                _ => (1.25, 0.0, Some(())),
            };
            Ok(Some(ClearanceProbe {
                center: Point::new_raw_xy(x, 0.0),
                selected,
                witness_error: 0.0,
                radius,
            }))
        }

        fn split(&self, patch: &u8) -> Result<Option<[u8; 2]>> {
            Ok((*patch == 0).then_some([1, 2]))
        }

        fn patch_nonempty(&self, _: &u8) -> bool {
            true
        }
    }

    let result = search_clearance(
        &mut CoveredMinimum,
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(Some(0.5), 0.0),
        ClearanceBounds {
            lower: 0.0,
            upper: 1.0,
        },
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("clearance", "tolerance"),
    )
    .unwrap();
    let attained = result.attained.expect("the source has a selected witness");
    assert_eq!(attained.source.point.x, 0.75);
    assert_eq!(attained.sample.bounds.estimate, 0.75);
}

#[test]
fn numerical_source_witness_carries_its_placement_error() {
    struct RoundedWitness;
    impl ClearanceSource<AxisSites<1>> for RoundedWitness {
        type Patch = ();
        type Witness = ();

        fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
            Ok(vec![()])
        }

        fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
            &mut self,
            _: Visitor,
        ) -> Result<()> {
            Ok(())
        }

        fn probe(&mut self, (): &()) -> Result<Option<ClearanceProbe<()>>> {
            Ok(Some(ClearanceProbe {
                center: Point::new_raw_xy(1.0, 0.0),
                selected: Some(()),
                witness_error: 0.25,
                radius: 0.25,
            }))
        }

        fn split(&self, (): &()) -> Result<Option<[(); 2]>> {
            Ok(None)
        }
    }

    let result = search_clearance(
        &mut RoundedWitness,
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(None, 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "tolerance"),
    )
    .unwrap();
    let attained = result
        .attained
        .expect("the numerical witness remains available");
    assert!(attained.sample.bounds.lower <= 0.75);
    assert!(attained.sample.bounds.upper >= 1.25);
}

#[rstest::rstest]
#[case::maximum(ClearanceGoal::Maximum)]
#[case::minimum(ClearanceGoal::Minimum)]
#[case::within(ClearanceGoal::Within(0.25))]
fn unrefinable_unknown_bound_is_not_completed_by_a_finite_estimate(#[case] goal: ClearanceGoal) {
    let maximum = search_clearance(
        &mut AxisSource {
            interval: [0.5, 0.5],
            seed: 0.5,
        },
        &mut UnqualifiedSite,
        ClearanceAccuracy::new(Some(0.0), 0.0),
        ClearanceBounds::UNKNOWN,
        goal,
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    assert_eq!(
        maximum.attained.as_ref().unwrap().source.point,
        Point::new_raw_xy(0.5, 0.0)
    );
    assert_eq!(maximum.estimate(), Some(0.5));
    assert_eq!(maximum.bounds.lower, 0.0);
    assert_eq!(maximum.bounds.upper, f64::INFINITY);
    assert_eq!(
        maximum.attained.unwrap().source.locator,
        AxisLocation::KnownSeed
    );
}

#[test]
fn exhausted_work_retains_the_incumbent_and_complete_source_upper() {
    let mut work = ExpansionBudget::new("clearance", "max_error");
    // Model preparation having spent the operation's actual account, without
    // allocating millions of patches or adding a test-only budget setter.
    work.add(work.remaining()).unwrap();
    let maximum = search_clearance(
        &mut AxisSource {
            interval: [0.0, 1.0],
            seed: 0.0,
        },
        &mut AxisSites([0.0, 1.0]),
        ClearanceAccuracy::new(Some(1e-5), 0.0),
        ClearanceBounds {
            lower: 0.0,
            upper: 1.0,
        },
        ClearanceGoal::Maximum,
        &mut work,
    )
    .unwrap();
    assert_eq!(
        maximum.attained.as_ref().unwrap().source.point,
        Point::new_raw_xy(0.5, 0.0)
    );
    assert_eq!(maximum.estimate(), Some(0.5));
    assert_eq!(maximum.bounds.lower, 0.5);
    assert_eq!(maximum.bounds.upper, 1.0);
    assert_eq!(work.remaining(), 0);
}

#[test]
fn above_limit_proof_preserves_unvisited_whole_domain_uncertainty() {
    let maximum = search_clearance(
        &mut AxisSource {
            interval: [0.0, 2.0],
            seed: 1.0,
        },
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(Some(1e-5), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Above(0.5),
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    // The seed proves the limit exceeded, but the unvisited endpoint at x=2
    // is farther away. Its uncertainty must not collapse to the seed's value.
    assert_eq!(
        maximum.attained.as_ref().unwrap().source.point,
        Point::new_raw_xy(1.0, 0.0)
    );
    assert_eq!(maximum.estimate(), Some(1.0));
    assert_eq!(maximum.bounds.lower, 1.0);
    assert_eq!(maximum.bounds.upper, f64::INFINITY);
}

#[test]
fn maximum_limit_stops_at_a_complete_upper_without_locating_the_maximum() {
    let mut work = ExpansionBudget::new("clearance", "max_error");
    let remaining = work.remaining();
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 2.0],
            seed: 1.0,
        },
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(Some(0.0), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Above(3.0),
        &mut work,
    )
    .unwrap();
    // The midpoint cover already bounds the entire interval by two metres.
    // Settling the threshold must not refine toward the unsampled maximizer.
    assert_eq!(result.estimate(), Some(1.0));
    assert_eq!(result.bounds.lower, 1.0);
    assert!(result.bounds.upper >= 2.0);
    assert!(result.bounds.upper <= 2.0_f64.next_up());
    assert_eq!(work.remaining(), remaining);
}

#[test]
fn minimum_crosses_the_nearest_contributor_switch_and_retains_both_locators() {
    let minimum = search_clearance(
        &mut AxisSource {
            interval: [-2.0, 2.0],
            seed: 0.0,
        },
        &mut AxisSites([-1.0, 1.0]),
        ClearanceAccuracy::new(Some(1e-6), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    // At x=0 the lower envelope switches contributors and has a stationary
    // cusp maximum, not a pair minimum. Each target site is in the source.
    assert_eq!(minimum.estimate(), Some(0.0));
    assert_eq!(minimum.bounds.lower, 0.0);
    assert_eq!(minimum.bounds.upper, 0.0);
    let attained = minimum.attained.unwrap();
    assert_eq!(attained.source.point, Point::new_raw_xy(-1.0, 0.0));
    assert_eq!(attained.source.locator, AxisLocation::Parameter(0.25));
    assert_eq!(attained.sample.witness, 0);
}

#[test]
fn within_limit_stops_at_an_attained_upper_without_claiming_the_minimum() {
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 2.0],
            seed: 1.0,
        },
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(Some(0.0), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Within(1.0),
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    // The seed attains the inclusive threshold, while the unsampled endpoint
    // x=0 has a smaller distance. A threshold decision need not locate it.
    assert_eq!(result.estimate(), Some(1.0));
    assert_eq!(result.bounds.lower, 0.0);
    assert_eq!(result.bounds.upper, 1.0);
    assert_eq!(
        result.attained.unwrap().source.locator,
        AxisLocation::KnownSeed
    );
}

#[test]
fn within_limit_stops_at_a_complete_source_lower_bound() {
    let result = search_clearance(
        &mut AxisSource {
            interval: [1.0, 2.0],
            seed: 1.5,
        },
        &mut AxisSites([0.0]),
        ClearanceAccuracy::new(Some(0.0), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Within(0.5),
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    // Every source point is at least one metre away. The midpoint cover
    // settles the threshold without refining toward the unsampled endpoint.
    assert_eq!(result.estimate(), Some(1.5));
    assert!(result.bounds.lower > 0.5 && result.bounds.lower <= 1.0);
    assert_eq!(result.bounds.upper, 1.5);
}

#[test]
fn exhausted_minimum_keeps_the_unsampled_endpoint_in_its_interval() {
    let mut work = ExpansionBudget::new("clearance", "max_error");
    work.add(work.remaining()).unwrap();
    let minimum = search_clearance(
        &mut AxisSource {
            interval: [0.0, 2.0],
            seed: 1.0,
        },
        &mut AxisSites([3.0]),
        ClearanceAccuracy::new(Some(1e-6), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut work,
    )
    .unwrap();
    // The unvisited endpoint x=2 attains the true minimum 1. The sampled
    // midpoint has distance 2 and cannot replace that unfinished lower bound.
    assert_eq!(minimum.estimate(), Some(2.0));
    assert!(minimum.bounds.lower <= 1.0 && minimum.bounds.lower >= 1.0 - f64::EPSILON);
    assert_eq!(minimum.bounds.upper, 2.0);
    assert_eq!(
        minimum.attained.unwrap().source.locator,
        AxisLocation::KnownSeed
    );
}

/// Like a native bounds provider, requested errors must be finite. Ordinary
/// evaluation has an estimate but makes no requested-gap qualification.
struct PolicySite;

impl ClearanceObjective for PolicySite {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let estimate = point.x.abs();
        let bounds = error.map_or_else(
            || NearestDistanceBounds::unknown(estimate),
            |error| {
                assert!(
                    error.is_finite() && error >= 0.0,
                    "requested gaps must be admitted"
                );
                NearestDistanceBounds {
                    estimate,
                    lower: estimate,
                    upper: estimate,
                }
            },
        );
        Ok(bounds.into())
    }
}

#[test]
fn automatic_initial_query_does_not_turn_absence_into_zero_accuracy() {
    struct RecordingSite(Vec<Option<f64>>);
    impl ClearanceObjective for RecordingSite {
        type Witness = ();

        fn evaluate(
            &mut self,
            point: Point,
            error: Option<f64>,
            _: &mut ExpansionBudget,
        ) -> Result<ClearanceSample<()>> {
            self.0.push(error);
            let value = point.x.abs();
            Ok(NearestDistanceBounds {
                estimate: value,
                lower: value,
                upper: value,
            }
            .into())
        }
    }

    for (accuracy, expected) in [
        (ClearanceAccuracy::relative(0.002, 0.0), None),
        (ClearanceAccuracy::new(Some(0.0), 0.0), Some(0.0)),
    ] {
        let mut target = RecordingSite(Vec::new());
        search_clearance(
            &mut AxisSource {
                interval: [0.5, 0.5],
                seed: 0.5,
            },
            &mut target,
            accuracy,
            ClearanceBounds::UNKNOWN,
            ClearanceGoal::Maximum,
            &mut ExpansionBudget::new("clearance", "tolerance"),
        )
        .unwrap();
        assert_eq!(target.0.first().copied(), Some(expected));
    }

    let mut target = RecordingSite(Vec::new());
    search_clearance(
        &mut AxisSource {
            interval: [0.5, 0.5],
            seed: 0.5,
        },
        &mut target,
        ClearanceAccuracy::relative(0.002, 0.0),
        ClearanceBounds {
            lower: 0.25,
            upper: f64::INFINITY,
        },
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "tolerance"),
    )
    .unwrap();
    assert_eq!(target.0.first().copied(), Some(Some(0.002 * 0.25 * 0.25)));

    let mut target = RecordingSite(Vec::new());
    search_clearance(
        &mut AxisSource {
            interval: [0.0, 0.0],
            seed: 0.0,
        },
        &mut target,
        ClearanceAccuracy::relative(0.002, 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "tolerance"),
    )
    .unwrap();
    assert!(target.0.iter().all(Option::is_none));
}

#[rstest::rstest]
#[case::maximum(ClearanceGoal::Maximum)]
#[case::minimum(ClearanceGoal::Minimum)]
#[case::above(ClearanceGoal::Above(0.25))]
#[case::within(ClearanceGoal::Within(0.25))]
fn infinite_numerical_floor_uses_ordinary_queries_and_preserves_unknown_bounds(
    #[case] goal: ClearanceGoal,
) {
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.5, 0.5],
            seed: 0.5,
        },
        &mut PolicySite,
        ClearanceAccuracy::new(Some(0.0), f64::INFINITY),
        ClearanceBounds::UNKNOWN,
        goal,
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    assert_eq!(result.estimate(), Some(0.5));
    assert_eq!(result.bounds.lower, 0.0);
    assert_eq!(result.bounds.upper, f64::INFINITY);
    assert_eq!(
        result.attained.unwrap().source.locator,
        AxisLocation::KnownSeed
    );
}

/// Distance to sites -1 and 4, with the seed's closest contributor unresolved.
struct PartlyQualifiedSite;

impl ClearanceObjective for PartlyQualifiedSite {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        assert!(error.is_none_or(|error| error.is_finite() && error >= 0.0));
        let bounds = if point.x == 0.0 {
            NearestDistanceBounds {
                estimate: 4.0,
                lower: 0.0,
                upper: 4.0,
            }
        } else {
            let estimate = (point.x + 1.0).abs().min((point.x - 4.0).abs());
            NearestDistanceBounds {
                estimate,
                lower: estimate,
                upper: estimate,
            }
        };
        Ok(bounds.into())
    }
}

#[test]
fn maximum_center_keeps_its_own_nearest_bounds_not_another_probes_lower() {
    let result = search_clearance(
        &mut AxisSource {
            interval: [0.0, 4.0],
            seed: 0.0,
        },
        &mut PartlyQualifiedSite,
        ClearanceAccuracy::new(Some(10.0), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("clearance", "max_error"),
    )
    .unwrap();
    assert_eq!(result.bounds.lower, 2.0);
    let attained = result.attained.unwrap();
    assert_eq!(attained.source.point, Point::new_raw_xy(0.0, 0.0));
    assert_eq!(attained.sample.bounds.estimate, 4.0);
    assert_eq!(attained.sample.bounds.lower, 0.0);
    assert_eq!(attained.sample.bounds.upper, 4.0);
    // The selected seed is only one metre from the target site at -1.
    // Reusing the other probe's global lower bound 2 as its radius is unsafe.
    assert!(attained.sample.bounds.lower <= 1.0);
}

/// The matching target segment lies one metre above [0,1] on the x-axis.
struct ParallelTarget;

impl ClearanceObjective for ParallelTarget {
    type Witness = f64;

    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<f64>> {
        assert!(error.is_none_or(|error| error.is_finite() && error >= 0.0));
        Ok(ClearanceSample {
            bounds: ClearanceSampleBounds {
                estimate: 1.0,
                lower: 1.0,
                upper: 1.0,
            },
            witness: point.x,
        })
    }
}

/// The primitive pair's y-axis separation closes its flat minimum.
struct ParallelSource(AxisSource);

impl ClearanceSource<ParallelTarget> for ParallelSource {
    type Patch = [f64; 2];
    type Witness = AxisLocation;

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        <AxisSource as ClearanceSource<ParallelTarget>>::initial_patches(&self.0)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<AxisLocation>) -> Result<()>>(
        &mut self,
        visit: Visitor,
    ) -> Result<()> {
        <AxisSource as ClearanceSource<ParallelTarget>>::visit_witnesses(&mut self.0, visit)
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<AxisLocation>>> {
        <AxisSource as ClearanceSource<ParallelTarget>>::probe(&mut self.0, patch)
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        <AxisSource as ClearanceSource<ParallelTarget>>::split(&self.0, patch)
    }

    fn additional_lower(
        &self,
        _patch: &Self::Patch,
        _target: &mut ParallelTarget,
        _error: Option<f64>,
    ) -> Result<Option<f64>> {
        Ok(Some(1.0))
    }
}

#[test]
fn primitive_lower_bound_closes_a_flat_minimum_without_generated_refinement() {
    let mut work = ExpansionBudget::new("clearance", "max_error");
    work.add(work.remaining()).unwrap();
    let result = search_clearance(
        &mut ParallelSource(AxisSource {
            interval: [0.0, 1.0],
            seed: 0.0,
        }),
        &mut ParallelTarget,
        ClearanceAccuracy::new(Some(0.0), 0.0),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Minimum,
        &mut work,
    )
    .unwrap();
    assert_eq!(result.estimate(), Some(1.0));
    assert_eq!(result.bounds.lower, 1.0);
    assert_eq!(result.bounds.upper, 1.0);
    let attained = result.attained.unwrap();
    assert_eq!(attained.source.point, Point::new_raw_xy(0.0, 0.0));
    assert_eq!(attained.sample.witness, 0.0);
}
