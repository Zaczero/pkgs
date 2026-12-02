#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the recorder assertions pin point-contact progress and refusal before the next probe"
)]
fn native_point_contact_sweep_pays_no_survivor_probes() -> Result<()> {
    const OPERATION: &str = "native_point_contact_sweep";
    reset_cross_pair_probe_progress();
    let (result, charges) = {
        let mut budget = EvaluationBudget::new(OPERATION, 1)?;
        let mut work = SweepRecordingWork::new(&mut budget);
        let result = isolated_contact_result(&mut work)?;
        (result, work.charges)
    };
    assert!(result);
    assert_eq!(cross_pair_probe_progress(), CrossPairProbeProgress {
        attempted: 4,
        completed: 4,
    });
    let target = charges
        .into_iter()
        .find(|event| {
            event.progress
                == CrossPairProbeProgress {
                    attempted: 2,
                    completed: 1,
                }
        })
        .expect("the paid sweep charges a rejected point-edge probe");

    reset_cross_pair_probe_progress();
    let mut budget = budget_refusing_before(OPERATION, &target);
    let error = {
        let mut work = SweepRecordingWork::new(&mut budget);
        let error = isolated_contact_result(&mut work)
            .expect_err("the no-survivor sweep refuses before its second probe");
        assert_eq!(
            work.refused.map(|event| event.progress),
            Some(target.progress)
        );
        error
    };
    assert_sweep_limit(&error, OPERATION);
    assert_eq!(cross_pair_probe_progress(), target.progress);

    reset_cross_pair_probe_progress();
    assert!(isolated_contact_result(&mut Unmetered)?);
    let mut ordinary_budget = EvaluationBudget::new(OPERATION, 1)?;
    let ordinary_spend = ordinary_budget.spent_ticks_for_test();
    {
        let mut work = EvaluationOnly::new(&mut ordinary_budget);
        assert!(isolated_contact_result(&mut work)?);
    }
    assert_eq!(ordinary_budget.spent_ticks_for_test(), ordinary_spend);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the recorder assertions pin edge-contact progress and refusal before the next probe"
)]
fn native_edge_contact_sweep_pays_no_survivor_probes() -> Result<()> {
    const OPERATION: &str = "native_edge_contact_sweep";
    let coordinates = [(0.0, 0.0), (1.0, 0.0), (10.0, 0.0), (11.0, 0.0)];
    let edges = [[0, 1], [2, 3]];
    reset_cross_pair_probe_progress();
    let (result, charges) = {
        let mut budget = EvaluationBudget::new(OPERATION, 1)?;
        let mut work = SweepRecordingWork::new(&mut budget);
        let result = edge_contact_result(&coordinates, &edges, &mut work)?;
        (result, work.charges)
    };
    assert!(result);
    assert_eq!(cross_pair_probe_progress(), CrossPairProbeProgress {
        attempted: 4,
        completed: 4,
    });
    let target = charges
        .into_iter()
        .find(|event| {
            event.progress
                == CrossPairProbeProgress {
                    attempted: 2,
                    completed: 1,
                }
        })
        .expect("the paid self-sweep charges a rejected edge pair");

    reset_cross_pair_probe_progress();
    let mut budget = budget_refusing_before(OPERATION, &target);
    let error = {
        let mut work = SweepRecordingWork::new(&mut budget);
        let error = edge_contact_result(&coordinates, &edges, &mut work)
            .expect_err("the no-survivor self-sweep refuses before its second probe");
        assert_eq!(
            work.refused.map(|event| event.progress),
            Some(target.progress)
        );
        error
    };
    assert_sweep_limit(&error, OPERATION);
    assert_eq!(cross_pair_probe_progress(), target.progress);

    reset_cross_pair_probe_progress();
    assert!(edge_contact_result(&coordinates, &edges, &mut Unmetered)?);
    let mut ordinary_budget = EvaluationBudget::new(OPERATION, 1)?;
    let ordinary_spend = ordinary_budget.spent_ticks_for_test();
    {
        let mut work = EvaluationOnly::new(&mut ordinary_budget);
        assert!(edge_contact_result(&coordinates, &edges, &mut work)?);
    }
    assert_eq!(ordinary_budget.spent_ticks_for_test(), ordinary_spend);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the recorder assertions pin exact shared-contact work before a later-pair refusal"
)]
fn native_edge_contact_sweep_preserves_exact_charges_before_refusal() -> Result<()> {
    const OPERATION: &str = "native_edge_contact_exact";
    let coordinates = [(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)];
    let edges = [[0, 1], [1, 2]];
    reset_cross_pair_probe_progress();
    let (result, charges) = {
        let mut budget = EvaluationBudget::new(OPERATION, 1)?;
        let mut work = SweepRecordingWork::new(&mut budget);
        let result = edge_contact_result(&coordinates, &edges, &mut work)?;
        (result, work.charges)
    };
    assert!(result);
    assert!(
        charges.iter().any(|event| {
            event.progress
                == CrossPairProbeProgress {
                    attempted: 2,
                    completed: 2,
                }
        }),
        "the shared-endpoint survivor runs its exact contact predicate"
    );
    let target = charges
        .into_iter()
        .find(|event| {
            event.progress
                == CrossPairProbeProgress {
                    attempted: 3,
                    completed: 2,
                }
        })
        .expect("the paid sweep charges the later rejected edge pair");

    reset_cross_pair_probe_progress();
    let mut budget = budget_refusing_before(OPERATION, &target);
    let error = {
        let mut work = SweepRecordingWork::new(&mut budget);
        let error = edge_contact_result(&coordinates, &edges, &mut work)
            .expect_err("later sweep probe refuses after the exact contact");
        assert_eq!(
            work.refused.map(|event| event.progress),
            Some(target.progress)
        );
        error
    };
    assert_sweep_limit(&error, OPERATION);
    assert_eq!(cross_pair_probe_progress(), target.progress);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the recorder assertions pin rational bounds work and refuse before bounds publication"
)]
fn native_contact_bounds_refuse_before_returning_bounds() -> Result<()> {
    const OPERATION: &str = "native_contact_bounds";
    let point = near_one_exact_chart_point();
    super::contacts::reset_contact_check_progress();
    let (expected, charges) = {
        let mut budget = EvaluationBudget::new(OPERATION, 1)?;
        let mut work = SweepRecordingWork::new(&mut budget);
        let expected = super::contacts::outward_bounds(&point, &mut work)?;
        (expected, work.charges)
    };
    assert_eq!(
        super::contacts::contact_check_progress().bounds_attempted,
        super::contacts::contact_check_progress().bounds_completed
    );
    let target = charges
        .into_iter()
        .find(|event| {
            event.contact_progress.bounds_attempted == 1
                && event.contact_progress.bounds_completed == 0
        })
        .expect("contact bounds forward rational rounding work");

    super::contacts::reset_contact_check_progress();
    let mut budget = budget_refusing_before(OPERATION, &target);
    let error = {
        let mut work = SweepRecordingWork::new(&mut budget);
        let error = super::contacts::outward_bounds(&point, &mut work)
            .expect_err("failed exact rounding cannot publish outward bounds");
        assert_eq!(
            work.refused.map(|event| event.contact_progress),
            Some(target.contact_progress)
        );
        error
    };
    assert_sweep_limit(&error, OPERATION);
    assert_eq!(
        super::contacts::contact_check_progress(),
        target.contact_progress
    );

    let expected = [
        expected.minx().to_bits(),
        expected.miny().to_bits(),
        expected.maxx().to_bits(),
        expected.maxy().to_bits(),
    ];
    let ordinary = point.outward_bounds()?;
    assert_eq!(ordinary.map(f64::to_bits), expected);
    let mut ordinary_budget = EvaluationBudget::new(OPERATION, 1)?;
    let ordinary_spend = ordinary_budget.spent_ticks_for_test();
    {
        let mut work = EvaluationOnly::new(&mut ordinary_budget);
        let bounds = super::contacts::outward_bounds(&point, &mut work)?;
        assert_eq!(
            [
                bounds.minx().to_bits(),
                bounds.miny().to_bits(),
                bounds.maxx().to_bits(),
                bounds.maxy().to_bits(),
            ],
            expected
        );
    }
    assert_eq!(ordinary_budget.spent_ticks_for_test(), ordinary_spend);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the recorder assertions pin endpoint identity work before returning the degenerate-edge result"
)]
fn native_contact_endpoint_identity_refuses_inside_exact_equality() -> Result<()> {
    const OPERATION: &str = "native_contact_identity";
    let point = near_one_exact_chart_point();
    let exact = exact_points(&[(point.x.clone(), point.y.clone()), (point.x, point.y)]);
    let edges = [[0, 1]];
    super::contacts::reset_contact_check_progress();
    let (result, charges) = {
        let mut budget = EvaluationBudget::new(OPERATION, 1)?;
        let mut work = SweepRecordingWork::new(&mut budget);
        let result = first_unrepresented_edge_contact(&exact.exact, &edges, &mut work)?;
        (result, work.charges)
    };
    assert_eq!(result, Some([0, 0]));
    let target = charges
        .into_iter()
        .find(|event| {
            event.contact_progress.identity_attempted == 1
                && event.contact_progress.identity_completed == 0
        })
        .expect("degenerate endpoint identity uses metered rational equality");

    super::contacts::reset_contact_check_progress();
    let mut budget = budget_refusing_before(OPERATION, &target);
    let error = {
        let mut work = SweepRecordingWork::new(&mut budget);
        let error = first_unrepresented_edge_contact(&exact.exact, &edges, &mut work)
            .expect_err("endpoint equality refuses before the degenerate-edge result");
        assert_eq!(
            work.refused.map(|event| event.contact_progress),
            Some(target.contact_progress)
        );
        error
    };
    assert_sweep_limit(&error, OPERATION);
    assert_eq!(
        super::contacts::contact_check_progress(),
        target.contact_progress
    );

    assert_eq!(
        first_unrepresented_edge_contact(&exact.exact, &edges, &mut Unmetered)?,
        Some([0, 0])
    );
    let mut ordinary_budget = EvaluationBudget::new(OPERATION, 1)?;
    let ordinary_spend = ordinary_budget.spent_ticks_for_test();
    {
        let mut work = EvaluationOnly::new(&mut ordinary_budget);
        assert_eq!(
            first_unrepresented_edge_contact(&exact.exact, &edges, &mut work)?,
            Some([0, 0])
        );
    }
    assert_eq!(ordinary_budget.spent_ticks_for_test(), ordinary_spend);
    Ok(())
}
