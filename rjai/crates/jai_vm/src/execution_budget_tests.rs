use super::{
    VmExecutionBudget, VmExecutionBudgetError, VmExecutionCancellation, VmExecutionMetrics,
};

#[test]
fn clones_share_work_limits_and_idempotent_cancellation_across_threads() {
    let budget = VmExecutionBudget::with_instruction_limit(27);
    let identity = budget.identity();
    let successful = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let worker = budget.clone();
                scope.spawn(move || {
                    assert_eq!(worker.identity(), identity);
                    worker.record_frame();
                    worker.record_branch_transition();
                    worker.record_branch_transition();
                    let mut successful = 0;
                    for _ in 0..8 {
                        match worker.record_instruction() {
                            Ok(()) => successful += 1,
                            Err(error) => {
                                assert_eq!(error, VmExecutionBudgetError::InstructionLimitExceeded)
                            },
                        }
                    }
                    successful
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().expect("budget worker returns"))
            .sum::<u64>()
    });
    assert_eq!(successful, 27);
    assert_eq!(budget.metrics(), VmExecutionMetrics {
        instructions: 32,
        frames: 4,
        branch_transitions: 8,
        cancellations: 0,
    });

    std::thread::scope(|scope| {
        for _ in 0..2 {
            let worker = budget.clone();
            scope.spawn(move || worker.cancel());
        }
    });
    assert_eq!(budget.identity(), identity);
    assert_eq!(budget.metrics().cancellations, 1);
    assert_eq!(
        budget.record_instruction(),
        Err(VmExecutionBudgetError::Cancelled)
    );
    assert_eq!(budget.metrics().instructions, 32);
}

#[test]
fn compilation_cancellation_preserves_independent_counters_and_local_retirement() {
    let cancellation = VmExecutionCancellation::default();
    let budget = || VmExecutionBudget::with_cancellation(Some(2), None, Some(cancellation.clone()));
    let first = budget();
    let second = budget();
    assert_ne!(first.identity(), second.identity());
    first.record_instruction().unwrap();
    first.record_instruction().unwrap();
    assert_eq!(
        first.record_instruction(),
        Err(VmExecutionBudgetError::InstructionLimitExceeded)
    );
    first.cancel();
    second.record_instruction().unwrap();
    assert_eq!(second.metrics().instructions, 1);
    assert!(!cancellation.is_cancelled());
    std::thread::scope(|scope| {
        let cancellation = cancellation.clone();
        scope.spawn(move || cancellation.cancel()).join().unwrap();
    });
    for execution in [first, second, budget()] {
        let before = execution.metrics().instructions;
        assert_eq!(
            execution.record_instruction(),
            Err(VmExecutionBudgetError::Cancelled)
        );
        assert_eq!(execution.metrics().instructions, before);
        assert_eq!(execution.metrics().cancellations, 1);
    }
}

#[test]
fn unmetered_session_budgets_poll_without_charging_work() {
    let policy = crate::CompilationExecutionPolicy::for_session(Default::default());
    let existing = policy.budget();
    existing.record_instruction().unwrap();
    existing.record_frame();
    existing.record_branch_transition();
    let mut batch = super::InstructionBatch::new(&existing);
    for _ in 0..256 {
        batch.record_instruction().unwrap();
    }
    batch.branches = 1;
    policy.configure(crate::CompileTimeExecutionOptions {
        max_instructions: Some(0),
        deadline: None,
    });
    let limited = policy.budget();
    assert_eq!(
        limited.record_instruction(),
        Err(VmExecutionBudgetError::InstructionLimitExceeded)
    );
    assert_eq!(limited.metrics().instructions, 1);
    existing.cancel();
    assert_eq!(
        batch.record_instruction(),
        Err(VmExecutionBudgetError::Cancelled)
    );
    assert_eq!(existing.metrics(), VmExecutionMetrics {
        cancellations: 1,
        ..Default::default()
    });
}

#[test]
fn bytecode_batches_flush_at_cancellation_and_segment_exit() {
    let budget = VmExecutionBudget::unlimited();
    let mut batch = super::InstructionBatch::new(&budget);
    for _ in 0..256 {
        batch.record_instruction().unwrap();
    }
    budget.cancel();
    assert_eq!(
        batch.record_instruction(),
        Err(VmExecutionBudgetError::Cancelled)
    );
    assert_eq!(budget.metrics().instructions, 256);
    let budget = VmExecutionBudget::unlimited();
    let mut batch = super::InstructionBatch::new(&budget);
    batch.record_instruction().unwrap();
    drop(batch);
    assert_eq!(budget.metrics().instructions, 1);
}
