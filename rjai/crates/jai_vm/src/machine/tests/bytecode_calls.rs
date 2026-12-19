//! Call-boundary parity checks and a paired timing harness for both VM tiers.
use jai_comptime_protocol::{HostEffectRequest, HostEffectResult};
use jai_engine::RuntimeCheckMode;
use jai_jir::ValueClass;

use super::*;
use crate::{VmExecutionBudget, VmExecutionMetrics};

fn mutual_counter(
    fixture: &mut Fixture,
    overflow: bool,
    effect: bool,
    context: Option<TypeId>,
) -> Bodies {
    let ty = fixture.primitive(PrimitiveType::S32);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut shape = signature(vec![ty], vec![ty]);
    shape.context_type = context;
    let mut bodies = Bodies::default();
    for (this, other, symbol) in [(1, 2, "second"), (2, 1, "first")] {
        let mut b = FunctionBuilder::new(SignatureId(this), shape.clone());
        b.register_signature(SignatureId(other), shape.clone());
        b.set_runtime(false);
        let entry = b.create_block();
        let recurse = b.create_block();
        let base = b.create_block();
        let done = b.create_block();
        let n = b
            .add_block_parameter(entry, ty, ValueClass::Runtime)
            .unwrap();
        let zero = b
            .append_constant(entry, ty, fixture.integer(0), None)
            .unwrap();
        let one = b
            .append_constant(entry, ty, fixture.integer(1), None)
            .unwrap();
        let seed = b
            .append_constant(
                entry,
                ty,
                fixture.integer(if overflow { i64::from(i32::MAX) } else { 23 }),
                None,
            )
            .unwrap();
        let is_zero = b
            .append_compare(entry, boolean, n, zero, CompareOp::Equal, None)
            .unwrap();
        b.set_terminator(
            entry,
            Terminator::ConditionalBranch {
                condition: is_zero,
                then_target: base,
                then_arguments: Vec::new(),
                else_target: recurse,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
        let next = b
            .append_binary(
                recurse,
                ty,
                n,
                one,
                BinaryOp::Sub,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        let call = b
            .append_call(
                recurse,
                Callee::Direct {
                    symbol: symbol.into(),
                    signature: SignatureId(other),
                },
                vec![next],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        let &[count] = call.as_slice() else {
            panic!("one call result")
        };
        let result = b
            .append_binary(
                recurse,
                ty,
                count,
                one,
                BinaryOp::Add,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        b.set_terminator(
            recurse,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
        let preserved = b
            .append_binary(
                base,
                ty,
                seed,
                n,
                BinaryOp::Add,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        if effect && this == 2 {
            b.set_terminator(
                base,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::Output {
                        bytes: b"base".to_vec(),
                        error: false,
                    },
                    arguments: Vec::new(),
                    result: None,
                    additional_results: Vec::new(),
                    resume: done,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
        } else {
            b.set_terminator(
                base,
                Terminator::Branch {
                    target: done,
                    arguments: Vec::new(),
                },
                None,
            )
            .unwrap();
        }
        b.set_terminator(
            done,
            Terminator::Return {
                values: vec![preserved],
            },
            None,
        )
        .unwrap();
        let function = b.finish().unwrap();
        let site = function
            .instructions
            .iter()
            .find(|inst| matches!(inst.kind, jai_jir::InstructionKind::Call { .. }))
            .unwrap()
            .id;
        bodies
            .calls
            .insert((key(this), site), DirectCallTarget::Body(key(other)));
        bodies.functions.insert(key(this), function);
    }
    bodies
}

fn execute_pair(
    fixture: &Fixture,
    bodies: &Bodies,
    fast: bool,
    budget: &VmExecutionBudget,
) -> Result<(i32, VmExecutionMetrics), super::super::Fault> {
    let mut machine = Machine::new().unwrap();
    let inputs = bodies.execution_inputs(&fixture.image());
    // Resolve both bodies before the run; an undecoded target belongs to
    // the original load/service boundary, not the warmed direct call path.
    for id in [1, 2] {
        let function = machine.function_id(&inputs, &key(id)).unwrap();
        let code = machine
            .load(&mut super::super::Registers::default(), function)
            .unwrap();
        if !fast {
            disable_bytecode(&code);
        }
    }
    let arg = super::super::ExecutionArgument::scalar(&9_i32.to_le_bytes()).unwrap();
    let function = &bodies.functions[&key(1)];
    let context = function.signatures[&function.signature].context_type;
    let mut outcome = if let Some(ty) = context {
        let allocation = machine.new_context(&fixture.image(), ty)?;
        machine.run_with_context(
            Rc::clone(&inputs),
            &key(1),
            &allocation,
            &[arg],
            Some(budget),
            RuntimeCheckMode::FATAL,
        )?
    } else {
        machine.run(
            Rc::clone(&inputs),
            &key(1),
            &[arg],
            Some(budget),
            RuntimeCheckMode::FATAL,
        )?
    };
    if let super::super::Outcome::Effect { request, run } = outcome {
        assert_eq!(*request, HostEffectRequest::Output {
            bytes: b"base".to_vec(),
            error: false
        });
        {
            let resident = machine.resident_run(&run).unwrap();
            let frames = &resident.core().frames;
            assert_eq!(frames.len(), 10);
            assert!(!frames[0].uses_local_stack_cursor());
            assert!(
                frames[1..]
                    .iter()
                    .all(|frame| frame.uses_local_stack_cursor() == fast)
            );
            let stores = resident.core().values.materialized_depths();
            if fast && context.is_none() {
                // The root and the suspended effect alone own stores.
                assert!(stores.eq([1, 10]));
            } else {
                assert!(stores.eq(1..=10));
            }
        }
        outcome = machine
            .resume_effect(
                inputs.as_ref(),
                run,
                HostEffectResult::Output { bytes_written: 4 },
                Some(budget),
            )
            .map_err(|error| match error {
                super::super::ResumeFailure::Fault(fault) => fault,
                super::super::ResumeFailure::Refused(_) => panic!("valid effect reply refused"),
            })?;
    }
    let super::super::Outcome::Returned(values) = outcome else {
        panic!("counter returns")
    };
    Ok((
        i32::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap()),
        budget.metrics(),
    ))
}

#[test]
fn narrow_mutual_calls_materialize_only_the_effecting_frame_and_resume() {
    let mut fixture = Fixture::new();
    let bodies = mutual_counter(&mut fixture, false, true, None);
    let slow = execute_pair(&fixture, &bodies, false, &VmExecutionBudget::unlimited()).unwrap();
    let fast = execute_pair(&fixture, &bodies, true, &VmExecutionBudget::unlimited()).unwrap();
    assert_eq!(fast, slow);
    assert_eq!(fast.0, 32);
    assert_eq!(fast.1.frames, 10);
}

#[test]
fn contextful_mutual_calls_use_direct_frames_through_a_suspension() {
    let mut fixture = Fixture::new();
    let pointee = fixture.primitive(PrimitiveType::S32);
    let context = fixture.types.intern(Type::Pointer {
        pointee,
        typed: true,
    });
    let bodies = mutual_counter(&mut fixture, false, true, Some(context));
    let slow = execute_pair(&fixture, &bodies, false, &VmExecutionBudget::unlimited()).unwrap();
    let fast = execute_pair(&fixture, &bodies, true, &VmExecutionBudget::unlimited()).unwrap();
    assert_eq!(fast, slow);
}

#[test]
fn direct_calls_preserve_nested_fault_sites_and_exact_budget_charges() {
    let mut fixture = Fixture::new();
    let bodies = mutual_counter(&mut fixture, true, false, None);
    let sites = |fault: &super::super::Fault| {
        fault
            .trace
            .iter()
            .map(|site| (site.body().clone(), site.site()))
            .collect::<Vec<_>>()
    };
    // Six operations precede the first call. Nine recursive frames each
    // charge seven operations, then the base case runs seven before returning.
    for limit in [None, Some(1), Some(6), Some(25), Some(30), Some(10 * 7)] {
        let slow_budget = VmExecutionBudget::new(limit);
        let fast_budget = VmExecutionBudget::new(limit);
        let slow = execute_pair(&fixture, &bodies, false, &slow_budget).unwrap_err();
        let fast = execute_pair(&fixture, &bodies, true, &fast_budget).unwrap_err();
        assert_eq!(fast.message, slow.message);
        assert_eq!(sites(&fast), sites(&slow));
        assert_eq!(fast_budget.metrics(), slow_budget.metrics());
        if limit.is_none() {
            assert!(fast.message.contains("does not fit in `s32`"));
            assert_eq!(fast.trace.len(), 9);
        } else {
            assert_eq!(
                fast.message,
                "compile-time execution exceeded the configured instruction limit"
            );
        }
    }
}

#[test]
#[ignore = "manual release microbenchmark; no wall-clock assertion"]
fn bytecode_tier2_vs_tier1_microbenchmark() {
    use std::time::Instant;

    use super::super::{ExecutionArgument, Outcome};

    let mut fixture = Fixture::new();
    let fib_arg = ExecutionArgument::scalar(&26_i64.to_le_bytes()).unwrap();
    let cases = [
        (
            "cyclic_scalar_loop_2m",
            benchmark_loop(&mut fixture, 2_000_000, false),
            &[][..],
            6_000_000_i64,
        ),
        (
            "fib_26",
            fibonacci(&mut fixture),
            std::slice::from_ref(&fib_arg),
            121_393,
        ),
        (
            "private_byte_scan_500k",
            benchmark_loop(&mut fixture, 500_000, true),
            &[][..],
            2,
        ),
    ];
    for (name, bodies, arguments, expected) in cases {
        let entry = key(1);
        let inputs = bodies.execution_inputs(&fixture.image());
        let prepare = |fast| {
            let mut machine = Machine::new().unwrap();
            let id = machine.function_id(&inputs, &entry).unwrap();
            let code = machine
                .load(&mut super::super::Registers::default(), id)
                .unwrap();
            if fast {
                assert!(code.compiled_bytecode().is_some());
                assert!(code.private_frame);
            } else {
                disable_bytecode(&code);
            }
            machine
        };
        let mut machines = [prepare(false), prepare(true)];
        let measure = |machine: &mut Machine| {
            let budget = VmExecutionBudget::unlimited();
            let start = Instant::now();
            let outcome = machine
                .run(
                    Rc::clone(&inputs),
                    &entry,
                    std::hint::black_box(arguments),
                    Some(&budget),
                    RuntimeCheckMode::FATAL,
                )
                .unwrap();
            let elapsed = start.elapsed();
            let Outcome::Returned(values) = outcome else {
                panic!("{name} did not return")
            };
            let bits = i64::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap());
            assert_eq!(bits, expected, "{name}");
            (elapsed, (bits, budget.metrics()))
        };
        let (_, oracle) = measure(&mut machines[0]);
        assert_eq!(measure(&mut machines[1]).1, oracle, "{name}");
        if !arguments.is_empty() {
            assert_eq!(oracle.1.frames, 392_835, "fib executes the full call tree");
        }
        let mut time = [[std::time::Duration::ZERO; 3]; 2];
        for sample in 0..3 {
            for i in [sample % 2, 1 - sample % 2] {
                let (elapsed, result) = measure(&mut machines[i]);
                assert_eq!(result, oracle, "{name}");
                time[i][sample] = elapsed;
            }
        }
        let [tier1_ms, tier2_ms] = time.map(|mut samples| {
            samples.sort_unstable();
            samples[1].as_secs_f64() * 1_000.0
        });
        eprintln!(
            "{name}: tier1_ms={tier1_ms:.3} tier2_ms={tier2_ms:.3} speedup={:.2}x instructions={} frames={}",
            tier1_ms / tier2_ms,
            oracle.1.instructions,
            oracle.1.frames
        );
    }
}

// The control uses the same decoded bodies, but caches the ordinary non-bytecode
// outcome in each body's dispatch selector before running it.
fn disable_bytecode(code: &super::super::decode::Code) {
    assert!(code.bytecode.set(None).is_ok());
}

fn benchmark_loop(fixture: &mut Fixture, rounds: i64, scan: bool) -> Bodies {
    let word = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![word]));
    b.set_runtime(false);
    let entry = b.create_block();
    let body = b.create_block();
    let done = b.create_block();
    let i = b
        .add_block_parameter(body, word, ValueClass::Runtime)
        .unwrap();
    let count = b
        .add_block_parameter(body, word, ValueClass::Runtime)
        .unwrap();
    let zero = b
        .append_constant(entry, word, fixture.integer(0), None)
        .unwrap();
    let one = b
        .append_constant(entry, word, fixture.integer(1), None)
        .unwrap();
    let two = b
        .append_constant(entry, word, fixture.integer(2), None)
        .unwrap();
    let limit = b
        .append_constant(entry, word, fixture.integer(rounds), None)
        .unwrap();
    let mut initial = vec![zero, zero];
    let (amount, rotation) = if scan {
        let byte = fixture.primitive(PrimitiveType::U8);
        let array = fixture.types.intern(Type::FixedArray {
            element: byte,
            length: rounds as u64,
        });
        let place = b.add_stack_place(array, 1);
        b.append_alloc_stack(entry, place, None).unwrap();
        let needle = b
            .append_constant(entry, byte, fixture.integer(127), None)
            .unwrap();
        // Clear initializes the entire array. Only these two positions match.
        for index in [
            two,
            b.append_constant(entry, word, fixture.integer(rounds - 1), None)
                .unwrap(),
        ] {
            let cell = b
                .append_project_index_at(entry, place, index, byte, 1, false, None)
                .unwrap();
            b.append_store(entry, cell, needle, None).unwrap();
        }
        let cell = b
            .append_project_index_at(body, place, i, byte, 1, false, None)
            .unwrap();
        let loaded = b.append_load(body, cell, None).unwrap();
        let found = b
            .append_compare(body, boolean, loaded, needle, CompareOp::Equal, None)
            .unwrap();
        (
            b.append_select(body, word, found, one, zero, None).unwrap(),
            Vec::new(),
        )
    } else {
        let a = b
            .add_block_parameter(body, word, ValueClass::Runtime)
            .unwrap();
        let c = b
            .add_block_parameter(body, word, ValueClass::Runtime)
            .unwrap();
        initial.extend([
            two,
            b.append_constant(entry, word, fixture.integer(4), None)
                .unwrap(),
        ]);
        // Both values are used and exchanged each iteration: a real move cycle.
        (a, vec![c, a])
    };
    b.set_terminator(
        entry,
        Terminator::Branch {
            target: body,
            arguments: initial,
        },
        None,
    )
    .unwrap();
    let sum = b
        .append_binary(
            body,
            word,
            count,
            amount,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let next = b
        .append_binary(
            body,
            word,
            i,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let more = b
        .append_compare(body, boolean, next, limit, CompareOp::Less, None)
        .unwrap();
    let mut backedge = vec![next, sum];
    backedge.extend(rotation);
    b.set_terminator(
        body,
        Terminator::ConditionalBranch {
            condition: more,
            then_target: body,
            then_arguments: backedge,
            else_target: done,
            else_arguments: Vec::new(),
        },
        None,
    )
    .unwrap();
    b.set_terminator(done, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());
    bodies
}

fn fibonacci(fixture: &mut Fixture) -> Bodies {
    let word = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![word], vec![word]));
    b.set_runtime(false);
    let entry = b.create_block();
    let base = b.create_block();
    let recurse = b.create_block();
    let n = b
        .add_block_parameter(entry, word, ValueClass::Runtime)
        .unwrap();
    let one = b
        .append_constant(entry, word, fixture.integer(1), None)
        .unwrap();
    let two = b
        .append_constant(entry, word, fixture.integer(2), None)
        .unwrap();
    let small = b
        .append_compare(entry, boolean, n, two, CompareOp::Less, None)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::ConditionalBranch {
            condition: small,
            then_target: base,
            then_arguments: Vec::new(),
            else_target: recurse,
            else_arguments: Vec::new(),
        },
        None,
    )
    .unwrap();
    b.set_terminator(base, Terminator::Return { values: vec![n] }, None)
        .unwrap();
    let mut descend = |by| {
        let smaller = b
            .append_binary(
                recurse,
                word,
                n,
                by,
                BinaryOp::Sub,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        b.append_call(
            recurse,
            Callee::Direct {
                symbol: "fib".into(),
                signature: SignatureId(1),
            },
            vec![smaller],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0]
    };
    let left = descend(one);
    let right = descend(two);
    let sum = b
        .append_binary(
            recurse,
            word,
            left,
            right,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    b.set_terminator(recurse, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let function = b.finish().unwrap();
    let mut bodies = Bodies::default();
    for site in function
        .instructions
        .iter()
        .filter(|inst| matches!(inst.kind, jai_jir::InstructionKind::Call { .. }))
    {
        bodies
            .calls
            .insert((key(1), site.id), DirectCallTarget::Body(key(1)));
    }
    bodies.functions.insert(key(1), function);
    bodies
}
