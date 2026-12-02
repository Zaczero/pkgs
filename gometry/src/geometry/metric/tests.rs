use super::*;

#[cfg(test)]
mod dwithin_outcome_tests {
    use super::DwithinOutcome;

    #[test]
    fn witnessed_within_dominates_an_earlier_unresolved_edge() {
        assert_eq!(
            DwithinOutcome::Unresolved.combine(DwithinOutcome::Within),
            DwithinOutcome::Within
        );
        assert_eq!(
            DwithinOutcome::Outside.combine(DwithinOutcome::Unresolved),
            DwithinOutcome::Unresolved
        );
        assert_eq!(
            DwithinOutcome::Outside.combine(DwithinOutcome::Outside),
            DwithinOutcome::Outside
        );
    }

    #[test]
    fn unresolved_is_an_error_only_at_the_boolean_boundary() {
        let error = DwithinOutcome::Unresolved
            .into_bool()
            .expect_err("a bool cannot encode an unresolved threshold");
        assert!(error.to_string().contains(
            "geodesic dwithin could not certify the threshold within its evaluation work limit"
        ));
    }
}

#[test]
fn nearest_bounds_union_retains_unknown_contributors() {
    let known = NearestDistanceBounds {
        estimate: 3.0,
        lower: 2.5,
        upper: 3.5,
    };
    let mut combined = known;
    combined.include(NearestDistanceBounds::unknown(2.0));
    assert_eq!(combined.estimate, 2.0);
    assert_eq!(combined.lower, 0.0);
    assert_eq!(combined.upper, 3.5);
    let mut empty = NearestDistanceBounds::EMPTY;
    empty.include(known);
    assert_eq!((empty.estimate, empty.lower, empty.upper), (3.0, 2.5, 3.5));
}
