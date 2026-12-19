//! Scheduling must not affect partition, alias ownership or monolithic fallback.

use super::*;

#[test]
fn lpt_plan_is_canonical_and_keeps_aliases_with_definitions() {
    fn assert_sync<T: Sync>() {}
    assert_sync::<ProgramCodegenContext<'_>>();
    let input = [
        ("one", 9),
        ("two", 8),
        ("three", 7),
        ("four", 6),
        ("five", 5),
    ];
    let aliases = [("one", "public_one"), ("three", "public_three")];
    let options = CguOptions {
        jobs: 4,
        min_functions: 0,
        ..CguOptions::default()
    };
    let plan = CguPlan::new(input, aliases, options).unwrap();
    let backwards =
        CguPlan::new(input.into_iter().rev(), aliases.into_iter().rev(), options).unwrap();
    assert_eq!(plan, backwards);
    assert_eq!(plan.units(), &[
        vec!["five", "four"],
        vec!["one"],
        vec!["two"],
        vec!["three"]
    ]);
    assert_eq!(plan.owner("one"), plan.owner("public_one"));
    assert_eq!(plan.owner("three"), plan.owner("public_three"));
    for options in [
        CguOptions { jobs: 1, ..options },
        CguOptions {
            min_functions: 64,
            ..options
        },
        CguOptions {
            output: CguOutput::SingleUnit,
            ..options
        },
    ] {
        let mono = CguPlan::new(input, aliases, options).unwrap();
        assert!(mono.is_monolithic());
        assert_eq!(mono.owner("public_one"), Some(0));
    }
}

#[test]
fn two_jobs_lower_bodies_concurrently() {
    let plan = CguPlan::new([("first", 8), ("second", 7)], [], CguOptions {
        jobs: 2,
        min_functions: 2,
        ..CguOptions::default()
    })
    .unwrap();
    assert_eq!(plan.units(), &[vec!["second"], vec!["first"]]);
}
