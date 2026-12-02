//! Policy receipts observe the same native executor without owning its choices.

use super::*;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn local_policy_receipt_survives_short_request_borrows() {
    let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
    plan.with_request(|request| {
        let held = std::cell::RefCell::new(request);
        assert!(matches!(&held.borrow().backend, RequestBackend::Local(_)));
        let policy = held.borrow().selection_policy_receipt();
        assert!(!policy.effective_filter);
        assert_eq!(
            held.borrow_mut()
                .visit_stages(ProjDirection::Forward, |_| Ok(()))?,
            InspectionOutcome::LocalExecutor,
        );
        let mut x = [3.0];
        let mut y = [0.0];
        held.borrow_mut().execute(&mut x, &mut y, crate::Zt::None)?;
        assert_eq!(x, [3.0]);
        assert_eq!(y, [0.0]);
        assert_eq!(policy, held.borrow().selection_policy_receipt());
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn default_adaptive_policy_can_settle_inside_the_same_held_request() {
    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::crs::clear_cache();
    // Reuse the real missing-best-grid operation and coordinates owned by
    // cache::tests::reusable_degraded_plan_reprobes_after_each_diagnostic.
    // A missing-best-grid diagnostic is the transition witness. Consuming it
    // need not change the final numeric result for these coordinates.
    let mut plan = TransformPlan::new("EPSG:4267", "EPSG:4326").unwrap();
    plan.operation = TransformOperation::Proj {
        source: "EPSG:4267".into(),
        target: "EPSG:4326".into(),
        options: TransformOptions::default(),
    };
    plan.with_request(|request| {
        let held = std::cell::RefCell::new(request);
        let before = held.borrow().selection_policy_receipt();
        let readers = held.borrow().grid_revision();
        let diagnostics = plan.execution.diagnostic_count();
        let mut adaptive = false;
        held.borrow_mut()
            .visit_stages(ProjDirection::Forward, |stage| {
                adaptive |= stage.family() == StageFamily::AdaptiveSelection;
                Ok(())
            })?;
        assert!(adaptive, "the control requires the actual adaptive root");
        for _ in 0..3 {
            assert_eq!(before, held.borrow().selection_policy_receipt());
        }
        assert_eq!(diagnostics, plan.execution.diagnostic_count());
        assert_eq!(readers, held.borrow().grid_revision());

        let first =
            held.borrow_mut()
                .execute_observed(&mut [-104.0], &mut [40.0], crate::Zt::None)?;
        assert!(first.selected_candidate().is_some());
        assert!(plan.execution.diagnostic_count() > diagnostics);
        let settled = held.borrow().selection_policy_receipt();
        assert_ne!(before, settled);
        assert_eq!(readers, held.borrow().grid_revision());

        // Reading metadata and running another coordinate on this same PJ do
        // not turn a one-way policy receipt into a per-invocation generation.
        held.borrow_mut()
            .visit_stages(ProjDirection::Forward, |_| Ok(()))?;
        assert_eq!(settled, held.borrow().selection_policy_receipt());
        held.borrow_mut()
            .execute(&mut [-100.0], &mut [55.0], crate::Zt::None)?;
        assert_eq!(settled, held.borrow().selection_policy_receipt());
        assert_eq!(
            held.borrow_mut().transform_geometry_z(-104.0, 40.0, 23.0)?,
            23.0,
        );
        assert_eq!(settled, held.borrow().selection_policy_receipt());
        assert_eq!(readers, held.borrow().grid_revision());
        // Successful closure completion despite before != settled also guards
        // against an entry-to-exit policy rejection in with_request.
        Ok(())
    })
    .unwrap();
}
