//! Exercise the public Machine entry and resume seam with the same decoded
//! program in both interpreters. The input combines scalar register cycles,
//! private indexed memory, and an effect that must not replay its prefix.
use jai_comptime_protocol::{HostEffectRequest, HostEffectResult};
use jai_engine::RuntimeCheckMode;
use jai_jir::ValueClass;

use super::*;
use crate::{VmExecutionBudget, VmExecutionMetrics};

#[test]
fn bool_load_and_reinterpret_leave_the_byte_view_intact_in_both_interpreters() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut pointer = |pointee| {
        fixture.types.intern(Type::Pointer {
            pointee,
            typed: true,
        })
    };
    let raw_pointer = pointer(byte);
    let bool_pointer = pointer(boolean);
    let mut b = FunctionBuilder::new(
        SignatureId(1),
        signature(vec![], vec![boolean, boolean, byte]),
    );
    b.set_runtime(false);
    let entry = b.create_block();
    let raw = b.add_stack_place(byte, 1);
    b.append_alloc_stack(entry, raw, None).unwrap();
    let two = b
        .append_constant(entry, byte, fixture.integer(2), None)
        .unwrap();
    b.append_store(entry, raw, two, None).unwrap();
    let address = b.append_address_of(entry, raw_pointer, raw, None).unwrap();
    let view = b
        .append_cast(entry, bool_pointer, address, CastKind::Explicit, None)
        .unwrap();
    b.append_check(
        entry,
        jai_jir::CheckKind::Null(jai_jir::NullCheckSite::Dereference),
        view,
        None,
    )
    .unwrap();
    let alias = b
        .append_project_dereference(entry, view, boolean, 1, None)
        .unwrap();
    let loaded = b.append_load(entry, alias, None).unwrap();
    let original = b.append_load(entry, raw, None).unwrap();
    let forced = b
        .append_cast(entry, boolean, original, CastKind::Reinterpret, None)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![loaded, forced, original],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    for fast in [false, true] {
        let mut machine = Machine::new().unwrap();
        let function = machine.function_id(&inputs, &key(1)).unwrap();
        let code = machine
            .load(&mut super::super::Registers::default(), function)
            .unwrap();
        if !fast {
            assert!(code.bytecode.set(None).is_ok());
        }
        let super::super::Outcome::Returned(values) = machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                RuntimeCheckMode::FATAL,
            )
            .unwrap()
        else {
            panic!("expected a return");
        };
        assert_eq!(values.bytes(0).unwrap(), &[1]);
        assert_eq!(values.bytes(1).unwrap(), &[1]);
        assert_eq!(values.bytes(2).unwrap(), &[2]);
        if fast {
            let compiled = code.bytecode.get().unwrap().as_ref().unwrap();
            for (pc, op) in code.ops.iter().enumerate() {
                if matches!(
                    op,
                    super::super::decode::Op::Load { .. }
                        | super::super::decode::Op::ReinterpretBool { .. }
                ) {
                    assert!(compiled.starts_at(pc as u32));
                }
            }
        }
    }
}

#[test]
fn pointer_mask_preserves_the_tracked_allocation_in_both_interpreters() {
    use crate::machine::decode::Op;
    use crate::machine::{ExecutionArgument, Outcome, Registers};

    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let word = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![word], vec![byte]));
    b.set_runtime(false);
    let block = b.create_block();
    let mask = b
        .add_block_parameter(block, word, ValueClass::Runtime)
        .unwrap();
    let cell = b.add_stack_place(byte, 8);
    b.append_alloc_stack(block, cell, None).unwrap();
    let seed = b
        .append_constant(block, byte, fixture.integer(37), None)
        .unwrap();
    b.append_store(block, cell, seed, None).unwrap();
    let base = b.append_address_of(block, pointer, cell, None).unwrap();
    let one = b
        .append_constant(block, word, fixture.integer(1), None)
        .unwrap();
    let next = b
        .append_pointer_offset(block, pointer, base, one, false, None)
        .unwrap();
    let masked = b
        .append_pointer_mask(block, pointer, next, mask, None)
        .unwrap();
    let place = b
        .append_project_dereference(block, masked, byte, 1, None)
        .unwrap();
    let loaded = b.append_load(block, place, None).unwrap();
    b.set_terminator(
        block,
        Terminator::Return {
            values: vec![loaded],
        },
        None,
    )
    .unwrap();

    let mut bodies = Bodies::default();
    let entry = key(1);
    bodies.functions.insert(entry.clone(), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let arg = ExecutionArgument::scalar(&(!7_u64).to_le_bytes()).unwrap();
    for fast in [false, true] {
        let mut machine = Machine::new().unwrap();
        let id = machine.function_id(&inputs, &entry).unwrap();
        let code = machine.load(&mut Registers::default(), id).unwrap();
        let pc = code
            .ops
            .iter()
            .position(|op| matches!(op, Op::PointerMask { .. }))
            .unwrap();
        if !fast {
            assert!(code.bytecode.set(None).is_ok());
        }
        let Outcome::Returned(values) = machine
            .run(
                Rc::clone(&inputs),
                &entry,
                std::slice::from_ref(&arg),
                None,
                RuntimeCheckMode::FATAL,
            )
            .unwrap()
        else {
            panic!("expected a return");
        };
        assert_eq!(values.bytes(0).unwrap(), &[37]);
        if fast {
            assert!(
                code.bytecode
                    .get()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .starts_at(pc as u32)
            );
        }
    }
}

#[test]
fn integer_address_arithmetic_preserves_only_opaque_addresses_in_both_interpreters() {
    use jai_memory::ReferenceObservation::{Absent, Complete};

    use crate::machine::decode::Op;
    use crate::machine::{ExecutionArgument, Outcome, ReferenceInterpretation, Registers};

    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: word,
        typed: true,
    });
    let mut b = FunctionBuilder::new(
        SignatureId(1),
        signature(vec![word], vec![pointer, word, word, word, word]),
    );
    b.set_runtime(false);
    let block = b.create_block();
    let mask = b
        .add_block_parameter(block, word, ValueClass::Runtime)
        .unwrap();
    let cell = b.add_stack_place(word, 8);
    b.append_alloc_stack(block, cell, None).unwrap();
    let base = b.append_address_of(block, pointer, cell, None).unwrap();
    let original = b
        .append_cast(block, word, base, CastKind::Pointer, None)
        .unwrap();
    let one = b
        .append_constant(block, word, fixture.integer(1), None)
        .unwrap();
    let seven = b
        .append_constant(block, word, fixture.integer(7), None)
        .unwrap();
    let mut binary = |lhs, rhs, op| {
        b.append_binary(block, word, lhs, rhs, op, OverflowMode::Wrapping, None)
            .unwrap()
    };
    let displaced = binary(one, original, BinaryOp::Add);
    let aligned = binary(displaced, mask, BinaryOp::And);
    let distance = binary(aligned, original, BinaryOp::Sub);
    let residue = binary(displaced, seven, BinaryOp::And);
    b.set_terminator(
        block,
        Terminator::Return {
            values: vec![base, displaced, aligned, distance, residue],
        },
        None,
    )
    .unwrap();

    let mut bodies = Bodies::default();
    let entry = key(1);
    bodies.functions.insert(entry.clone(), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let arg = ExecutionArgument::scalar(&(!7_u64).to_le_bytes()).unwrap();
    for fast in [false, true] {
        let mut machine = Machine::new().unwrap();
        let id = machine.function_id(&inputs, &entry).unwrap();
        let code = machine.load(&mut Registers::default(), id).unwrap();
        if !fast {
            assert!(code.bytecode.set(None).is_ok());
        }
        let Outcome::Returned(values) = machine
            .run(
                Rc::clone(&inputs),
                &entry,
                std::slice::from_ref(&arg),
                None,
                RuntimeCheckMode::FATAL,
            )
            .unwrap()
        else {
            panic!("expected a return");
        };
        let compiled = code.bytecode.get().unwrap().as_ref();
        let mut count = 0;
        for (pc, op) in code.ops.iter().enumerate() {
            if matches!(op, Op::Int { .. }) {
                assert_eq!(compiled.is_some_and(|c| c.starts_at(pc as u32)), fast);
                count += 1;
            }
        }
        assert_eq!(count, 4);
        let address = u64::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap());
        let origin = |index: usize| values.image.values[index].reference(0..8).unwrap();
        assert!(matches!(
            origin(0),
            Complete(ReferenceInterpretation::Storage(_))
        ));
        for (index, expected) in [(1, address + 1), (2, address)] {
            assert_eq!(values.bytes(index).unwrap(), &expected.to_le_bytes());
            assert!(
                matches!(
                    origin(index),
                    Complete(ReferenceInterpretation::OpaqueAddress)
                ),
                "result {index}, fast={fast}"
            );
        }
        for (index, expected) in [(3, 0_u64), (4, 1)] {
            assert_eq!(values.bytes(index).unwrap(), &expected.to_le_bytes());
            assert!(
                matches!(origin(index), Absent),
                "result {index}, fast={fast}"
            );
        }
    }
}

#[test]
fn taking_one_element_address_keeps_neighboring_scalars_and_arrays_private() {
    let mut fixture = Fixture::new();
    let int = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: int,
        typed: true,
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![int]));
    let entry = b.create_block();
    let private = b.add_stack_place(int, 8);
    let pair = fixture.types.intern(Type::FixedArray {
        element: int,
        length: 2,
    });
    let local = b.add_stack_place(pair, 8);
    let escaped = b.add_stack_place(pair, 8);
    for place in [private, local, escaped] {
        b.append_alloc_stack(entry, place, None).unwrap();
    }
    let original = b
        .append_constant(entry, int, fixture.integer(17), None)
        .unwrap();
    let replacement = b
        .append_constant(entry, int, fixture.integer(25), None)
        .unwrap();
    b.append_store(entry, private, original, None).unwrap();
    let index = b
        .append_constant(entry, int, fixture.integer(1), None)
        .unwrap();
    let local_cell = b
        .append_project_index_at(entry, local, index, int, 8, true, None)
        .unwrap();
    let escaped_cell = b
        .append_project_index_at(entry, escaped, index, int, 8, true, None)
        .unwrap();
    let initial = b.append_load(entry, private, None).unwrap();
    b.append_store(entry, local_cell, initial, None).unwrap();
    let address = b
        .append_address_of(entry, pointer, escaped_cell, None)
        .unwrap();
    b.append_check(
        entry,
        jai_jir::CheckKind::Null(jai_jir::NullCheckSite::Dereference),
        address,
        None,
    )
    .unwrap();
    let alias = b
        .append_project_dereference(entry, address, int, 8, None)
        .unwrap();
    b.append_store(entry, alias, replacement, None).unwrap();
    let lhs = b.append_load(entry, local_cell, None).unwrap();
    let rhs = b.append_load(entry, escaped_cell, None).unwrap();
    let answer = b
        .append_binary(
            entry,
            int,
            lhs,
            rhs,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![answer],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let function = machine.function_id(&inputs, &key(1)).unwrap();
    let code = machine
        .load(&mut super::super::Registers::default(), function)
        .unwrap();
    assert_eq!((code.private_bytes, code.shared_bytes), (24, 16));
    assert_eq!(super::run(&fixture, &bodies, &key(1)), Ok(42));
}

#[derive(Clone, Copy)]
enum Backing {
    Private,
    Mixed,
}

struct Counter {
    body: Function,
    backing: Backing,
}

fn counter(fixture: &mut Fixture, rounds: i64, fused: bool, backing: Backing) -> Counter {
    let integer = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let array = fixture.types.intern(Type::FixedArray {
        element: integer,
        length: 2,
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![integer]));
    b.set_runtime(false);
    let entry = b.create_block();
    let body = b.create_block();
    let effect = b.create_block();
    let resume = b.create_block();
    let counter = b
        .add_block_parameter(body, integer, ValueClass::Runtime)
        .unwrap();
    let lhs = b
        .add_block_parameter(body, integer, ValueClass::Runtime)
        .unwrap();
    let rhs = b
        .add_block_parameter(body, integer, ValueClass::Runtime)
        .unwrap();
    let returned = b
        .add_block_parameter(resume, integer, ValueClass::Runtime)
        .unwrap();
    // Distinguish the forwarded total from the effect's trailing reply.
    let written = b
        .add_block_parameter(resume, integer, ValueClass::Runtime)
        .unwrap();
    let array = b.add_stack_place(array, 8);
    b.append_alloc_stack(entry, array, None).unwrap();
    let mut constant = |n| {
        b.append_constant(entry, integer, fixture.integer(n), None)
            .unwrap()
    };
    let zero = constant(0);
    let one = constant(1);
    let rounds = constant(rounds);
    let address = match backing {
        Backing::Private => None,
        Backing::Mixed => {
            let pointer = fixture.types.intern(Type::Pointer {
                pointee: integer,
                typed: true,
            });
            let sibling = b.add_stack_place(integer, 8);
            b.append_alloc_stack(entry, sibling, None).unwrap();
            let address = b.append_address_of(entry, pointer, sibling, None).unwrap();
            let marker = b
                .append_constant(entry, integer, fixture.integer(7), None)
                .unwrap();
            b.append_store(entry, sibling, marker, None).unwrap();
            Some(address)
        },
    };
    b.set_terminator(
        entry,
        Terminator::Branch {
            target: body,
            arguments: vec![zero, zero, one],
        },
        None,
    )
    .unwrap();
    let parity = b
        .append_binary(
            body,
            integer,
            counter,
            one,
            BinaryOp::And,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let cell = b
        .append_project_index_at(body, array, parity, integer, 8, true, None)
        .unwrap();
    let loaded = b.append_load(body, cell, None).unwrap();
    let incremented = b
        .append_binary(
            body,
            integer,
            loaded,
            rhs,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    if fused {
        b.append_store(body, cell, incremented, None).unwrap();
    }
    let next = b
        .append_binary(
            body,
            integer,
            counter,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let condition = b
        .append_compare(body, boolean, next, rounds, CompareOp::Less, None)
        .unwrap();
    // A real indexed store between compare and branch prevents fusion without
    // changing the loop's values or edge arguments.
    if !fused {
        b.append_store(body, cell, incremented, None).unwrap();
    }
    b.set_terminator(
        body,
        Terminator::ConditionalBranch {
            condition,
            then_target: body,
            then_arguments: vec![next, rhs, lhs],
            else_target: effect,
            else_arguments: Vec::new(),
        },
        None,
    )
    .unwrap();
    let cell = b
        .append_project_index_at(effect, array, zero, integer, 8, false, None)
        .unwrap();
    let total = b.append_load(effect, cell, None).unwrap();
    b.set_terminator(
        effect,
        Terminator::HostEffect(Box::new(jai_jir::HostEffect {
            request: HostEffectRequest::Output {
                bytes: b"counter complete".to_vec(),
                error: false,
            },
            arguments: Vec::new(),
            result: Some(written),
            additional_results: Vec::new(),
            resume,
            resume_arguments: vec![total],
        })),
        None,
    )
    .unwrap();
    // Observe both parities: the even cell alone accepts a sequential copy
    // that overwrites lhs with rhs before reading lhs for the second move.
    let odd_cell = b
        .append_project_index_at(resume, array, one, integer, 8, false, None)
        .unwrap();
    let observed = b.append_load(resume, odd_cell, None).unwrap();
    let sum = b
        .append_binary(
            resume,
            integer,
            returned,
            observed,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    // The odd cell remains zero. Also reread the nonzero even cell and
    // dereference the sibling's pre-effect address after resumption.
    let mut result = sum;
    if let Some(address) = address {
        b.append_check(
            resume,
            jai_jir::CheckKind::Null(jai_jir::NullCheckSite::Dereference),
            address,
            None,
        )
        .unwrap();
        let alias = b
            .append_project_dereference(resume, address, integer, 8, None)
            .unwrap();
        let even_cell = b
            .append_project_index_at(resume, array, zero, integer, 8, true, None)
            .unwrap();
        for place in [alias, even_cell] {
            let value = b.append_load(resume, place, None).unwrap();
            result = b
                .append_binary(
                    resume,
                    integer,
                    result,
                    value,
                    BinaryOp::Add,
                    OverflowMode::Checked,
                    None,
                )
                .unwrap();
        }
    }
    b.set_terminator(
        resume,
        Terminator::Return {
            values: vec![result],
        },
        None,
    )
    .unwrap();
    Counter {
        body: b.finish().unwrap(),
        backing,
    }
}

fn run(
    fixture: &Fixture,
    counter: &Counter,
    bytecode_fused: Option<bool>,
    budget: &VmExecutionBudget,
) -> Result<(i64, VmExecutionMetrics), super::super::Fault> {
    let entry = key(1);
    let mut bodies = Bodies::default();
    bodies.functions.insert(entry.clone(), counter.body.clone());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let function = machine.function_id(&inputs, &entry).unwrap();
    let code = machine
        .load(&mut super::super::Registers::default(), function)
        .unwrap();
    match counter.backing {
        Backing::Private => assert!(code.private_frame),
        Backing::Mixed => {
            assert!(!code.private_frame);
            assert_eq!((code.private_bytes, code.shared_bytes), (16, 8));
        },
    }
    if bytecode_fused.is_none() {
        assert!(code.bytecode.set(None).is_ok());
    }
    let super::super::Outcome::Effect { request, run } = machine.run(
        Rc::clone(&inputs),
        &entry,
        &[],
        Some(budget),
        RuntimeCheckMode::FATAL,
    )?
    else {
        panic!("the loop reaches its host effect");
    };
    if let Some(fused) = bytecode_fused {
        let compiled = code.bytecode.get().unwrap().as_ref().unwrap();
        let check = code
            .ops
            .iter()
            .position(|op| matches!(op, super::super::decode::Op::CheckIndex { .. }))
            .unwrap();
        assert!(compiled.starts_at(check as u32));
        let branch = code
            .ops
            .iter()
            .position(|op| matches!(op, super::super::decode::Op::Branch { .. }))
            .unwrap();
        let standalone = compiled.branch_edges_at(branch).expect("standalone branch");
        assert!(compiled.starts_at((branch - 1) as u32));
        assert_eq!(
            compiled.branch_edges_at(branch - 1),
            fused.then_some(standalone)
        );
    }
    assert_eq!(*request, HostEffectRequest::Output {
        bytes: b"counter complete".to_vec(),
        error: false
    });
    let super::super::Outcome::Returned(values) = machine
        .resume_effect(
            inputs.as_ref(),
            run,
            HostEffectResult::Output { bytes_written: 16 },
            Some(budget),
        )
        .map_err(|error| match error {
            super::super::ResumeFailure::Fault(fault) => fault,
            super::super::ResumeFailure::Refused(_) => panic!("valid effect reply refused"),
        })?
    else {
        panic!("the host effect resumes at the following load and add");
    };
    Ok((
        i64::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap()),
        budget.metrics(),
    ))
}

#[test]
fn flat_bytecode_preserves_cyclic_edges_indexed_locals_effects_and_budget() {
    check_counter(Backing::Private, 100_000, 50_000);
}

#[test]
fn mixed_frame_preserves_indexed_locals_and_alias_across_effect_and_budget() {
    // Forwarded 32 + odd 0 + sibling 7 + reread 32.
    check_counter(Backing::Mixed, 64, 71);
}

fn check_counter(backing: Backing, rounds: i64, expected: i64) {
    let mut fixture = Fixture::new();
    let body = counter(&mut fixture, rounds, true, backing);
    let slow = run(&fixture, &body, None, &VmExecutionBudget::unlimited()).unwrap();
    let fast = run(&fixture, &body, Some(true), &VmExecutionBudget::unlimited()).unwrap();
    assert_eq!(fast, slow);
    assert_eq!(fast.0, expected);
    assert_eq!(fast.1.branch_transitions, rounds as u64 + 1);
    let after_resume = matches!(backing, Backing::Mixed).then_some(fast.1.instructions - 1);
    for limit in [1, 200, 201].into_iter().chain(after_resume) {
        let slow_budget = VmExecutionBudget::with_instruction_limit(limit);
        let fast_budget = VmExecutionBudget::with_instruction_limit(limit);
        let slow = run(&fixture, &body, None, &slow_budget).unwrap_err();
        let fast = run(&fixture, &body, Some(true), &fast_budget).unwrap_err();
        assert_eq!(fast.message, slow.message);
        assert_eq!(
            fast.trace.last().and_then(|frame| frame.site()),
            slow.trace.last().and_then(|frame| frame.site())
        );
        assert_eq!(fast_budget.metrics(), slow_budget.metrics());
    }
}

#[test]
fn instruction_budget_fault_names_the_taken_return_block() {
    use crate::machine::{ExecutionLimit, ExecutionTermination, FaultKind, FaultSite, Registers};

    let mut fixture = Fixture::new();
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![]));
    b.set_runtime(false);
    let entry = b.create_block();
    let taken = b.create_block();
    let untaken = b.create_block();
    let no = fixture.constants.intern(ConstantValue::Bool(false));
    let condition = b.append_constant(entry, boolean, no, None).unwrap();
    // The true edge is emitted first, so the false edge skips over the
    // untaken return despite having a smaller original block ID.
    b.set_terminator(
        entry,
        Terminator::ConditionalBranch {
            condition,
            then_target: untaken,
            then_arguments: vec![],
            else_target: taken,
            else_arguments: vec![],
        },
        None,
    )
    .unwrap();
    for block in [taken, untaken] {
        b.set_terminator(block, Terminator::Return { values: vec![] }, None)
            .unwrap();
    }
    let key = key(1);
    let mut bodies = Bodies::default();
    bodies.functions.insert(key.clone(), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    for fast in [false, true] {
        let mut machine = Machine::new().unwrap();
        let function = machine.function_id(&inputs, &key).unwrap();
        let code = machine.load(&mut Registers::default(), function).unwrap();
        if fast {
            assert!(
                code.compiled_bytecode()
                    .unwrap()
                    .branch_edges_at(1)
                    .is_some()
            );
        } else {
            assert!(code.bytecode.set(None).is_ok());
        }
        // Admit the constant and the branch, but not the return.
        let budget = VmExecutionBudget::with_instruction_limit(2);
        let fault = machine
            .run(
                Rc::clone(&inputs),
                &key,
                &[],
                Some(&budget),
                RuntimeCheckMode::FATAL,
            )
            .err()
            .expect("the return attempt must exceed the instruction budget");
        assert_eq!(
            fault.kind,
            FaultKind::Terminated(ExecutionTermination::ResourceLimit {
                kind: ExecutionLimit::InstructionBudget,
            })
        );
        assert_eq!(budget.metrics().branch_transitions, 1);
        assert_eq!(
            fault.trace.last().and_then(|frame| frame.site()),
            Some(FaultSite::Terminator(taken)),
            "bytecode={fast}"
        );
    }
}

#[test]
fn standalone_bytecode_branch_preserves_cyclic_edges() {
    let mut fixture = Fixture::new();
    let body = counter(&mut fixture, 4, false, Backing::Private);
    // rhs contributes 1, 0, 1, 0, not 1, 1, 1, 1 or 1, 0, 0, 0.
    let (sum, _) = run(
        &fixture,
        &body,
        Some(false),
        &VmExecutionBudget::unlimited(),
    )
    .unwrap();
    assert_eq!(sum, 2);
}

#[test]
#[ignore = "manual scalar CTFE microbenchmark; no unstable wall-clock assertion"]
fn bytecode_scalar_loop_microbenchmark() {
    let mut fixture = Fixture::new();
    let body = counter(&mut fixture, 1_000_000, true, Backing::Private);
    for fast in [false, true] {
        let start = std::time::Instant::now();
        let (result, metrics) = run(
            &fixture,
            &body,
            fast.then_some(true),
            &VmExecutionBudget::unlimited(),
        )
        .unwrap();
        assert_eq!(result, 500_000);
        eprintln!(
            "bytecode={fast}: {} instructions in {:?}",
            metrics.instructions,
            start.elapsed()
        );
    }
}

#[test]
fn a_checked_bytecode_overflow_reaches_the_same_faulting_instruction() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let block = builder.create_block();
    let max = builder
        .append_constant(block, s64, fixture.integer(i64::MAX), None)
        .unwrap();
    let one = builder
        .append_constant(block, s64, fixture.integer(1), None)
        .unwrap();
    let sum = builder
        .append_binary(
            block,
            s64,
            max,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    let entry = key(1);
    bodies
        .functions
        .insert(entry.clone(), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let fault = |fast| {
        let mut machine = Machine::new().unwrap();
        let function = machine.function_id(&inputs, &entry).unwrap();
        let code = machine
            .load(&mut super::super::Registers::default(), function)
            .unwrap();
        if !fast {
            assert!(code.bytecode.set(None).is_ok());
        }
        let budget = VmExecutionBudget::unlimited();
        let fault = machine
            .run(
                Rc::clone(&inputs),
                &entry,
                &[],
                Some(&budget),
                RuntimeCheckMode::FATAL,
            )
            .err()
            .unwrap();
        assert!(
            fault
                .message
                .contains("9223372036854775807 + 1 does not fit in `s64`")
        );
        let fault = fault.into_detail();
        (
            fault.message,
            fault.trace.last().and_then(|frame| frame.site()),
            budget.metrics(),
        )
    };
    assert_eq!(fault(true), fault(false));
}

#[test]
fn complement_preserves_full_width_and_unnamed_signed_flag_bits() {
    use jai_jir::{JirCapabilitySet, TypedConstantEnvironment};
    use jai_semantic_model::{
        AggregateKey, AggregateKind, EnumMemberBuilder, EnumMemberPublication, MemberProductBuilder,
    };
    use num_bigint::BigInt;

    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U64);
    let wide = fixture.primitive(PrimitiveType::U128);
    let signed = fixture.primitive(PrimitiveType::S8);
    let definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::EnumFlags,
        qualified_name: "Signed_Flags".into(),
        source_fingerprint: 1,
    });
    let mut members = EnumMemberBuilder::new();
    let low = fixture.integer(2);
    members
        .push(compiler_owned_enum_member(definition, 0, "LOW", low))
        .unwrap();
    let flags = fixture.aggregates.get_mut(definition).unwrap();
    flags.underlying = Some(signed);
    flags.source_complete = true;
    flags.set_associated_declarations(MemberProductBuilder::new().finish());
    flags.interface_requirements = jai_semantic_model::InterfaceMemberPublication::Complete(
        MemberProductBuilder::new().finish(),
    );
    flags.enum_members = EnumMemberPublication::complete(members);
    let flags = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });

    for (ty, backing, input, mask, expected, bytecode) in [
        (
            word,
            word,
            BigInt::from(0x0001_0000_0000_0001u64),
            BigInt::from(u64::MAX),
            0xFFFE_FFFF_FFFF_FFFEu64.to_le_bytes().to_vec(),
            true,
        ),
        (
            wide,
            wide,
            BigInt::from(0x8000_0000_0000_0001_0000_0000_0000_0001u128),
            BigInt::from(u128::MAX),
            0x7FFF_FFFF_FFFF_FFFE_FFFF_FFFF_FFFF_FFFEu128
                .to_le_bytes()
                .to_vec(),
            false,
        ),
        (flags, signed, 18.into(), (-1).into(), vec![0xED], true),
    ] {
        // JIR has no unary complement: lowering uses a width-matched XOR,
        // casting nominal flags to and from their backing type.
        let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![ty]));
        b.set_runtime(false);
        let block = b.create_block();
        let input = fixture.constants.intern(ConstantValue::Integer(input));
        let mask = fixture.constants.intern(ConstantValue::Integer(mask));
        let mut value = b.append_constant(block, ty, input, None).unwrap();
        if ty != backing {
            value = b
                .append_cast(block, backing, value, CastKind::Distinct, None)
                .unwrap();
        }
        let ones = b.append_constant(block, backing, mask, None).unwrap();
        value = b
            .append_binary(
                block,
                backing,
                ones,
                value,
                BinaryOp::Xor,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        if ty != backing {
            value = b
                .append_cast(block, ty, value, CastKind::Distinct, None)
                .unwrap();
        }
        b.set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
        let function = b.finish().unwrap();
        TypedConstantEnvironment::new(
            &fixture.constants,
            &fixture.types,
            &fixture.aggregates,
            &fixture.target,
            None,
        )
        .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
        .unwrap();
        let mut bodies = Bodies::default();
        let entry = key(1);
        bodies.functions.insert(entry.clone(), function);
        let inputs = bodies.execution_inputs(&fixture.image());
        // The current bytecode ALU accepts at most 64 bits. Run the u128
        // witness once with bytecode disabled, rather than counting a fallback
        // at the u128 XOR as coverage of that tier.
        for fast in [false, true].into_iter().filter(|fast| !fast || bytecode) {
            let mut machine = Machine::new().unwrap();
            let id = machine.function_id(&inputs, &entry).unwrap();
            let code = machine
                .load(&mut super::super::Registers::default(), id)
                .unwrap();
            if !fast {
                assert!(code.bytecode.set(None).is_ok());
            }
            let super::super::Outcome::Returned(values) = machine
                .run(
                    Rc::clone(&inputs),
                    &entry,
                    &[],
                    None,
                    RuntimeCheckMode::FATAL,
                )
                .unwrap()
            else {
                panic!("expected a return");
            };
            assert_eq!(
                values.bytes(0).unwrap(),
                expected.as_slice(),
                "{ty:?}, bytecode={fast}"
            );
            if fast {
                let compiled = code.bytecode.get().unwrap().as_ref().unwrap();
                // Every op in these straight-line scalar controls is handled;
                // the XOR's inputs are plain slots written within the run.
                for pc in 0..code.ops.len() {
                    assert!(compiled.starts_at(pc as u32), "{ty:?}, PC {pc}");
                }
            }
        }
    }
}

#[test]
fn effect_backedge_forwards_the_previous_reply() {
    let mut fixture = Fixture::new();
    let integer = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut b = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![integer]));
    b.set_runtime(false);
    let entry = b.create_block();
    let head = b.create_block();
    let issue = b.create_block();
    let done = b.create_block();
    let previous = b
        .add_block_parameter(head, integer, ValueClass::Runtime)
        .unwrap();
    let last = b
        .add_block_parameter(head, integer, ValueClass::Runtime)
        .unwrap();
    let zero = b
        .append_constant(entry, integer, fixture.integer(0), None)
        .unwrap();
    let seed = b
        .append_constant(entry, integer, fixture.integer(3), None)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Branch {
            target: head,
            arguments: vec![zero, seed],
        },
        None,
    )
    .unwrap();
    let first = b
        .append_compare(head, boolean, last, seed, CompareOp::Equal, None)
        .unwrap();
    b.set_terminator(
        head,
        Terminator::ConditionalBranch {
            condition: first,
            then_target: issue,
            then_arguments: Vec::new(),
            else_target: done,
            else_arguments: Vec::new(),
        },
        None,
    )
    .unwrap();
    let output = HostEffectRequest::Output {
        bytes: vec![b'x'],
        error: false,
    };
    b.set_terminator(
        issue,
        Terminator::HostEffect(Box::new(jai_jir::HostEffect {
            request: output.clone(),
            arguments: Vec::new(),
            result: Some(last),
            additional_results: Vec::new(),
            resume: head,
            resume_arguments: vec![last],
        })),
        None,
    )
    .unwrap();
    b.set_terminator(
        done,
        Terminator::Return {
            values: vec![previous],
        },
        None,
    )
    .unwrap();
    let body = b.finish().unwrap();
    body.verify_with_types(&fixture.types).unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body);
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Effect { request, run } = machine
        .run(
            Rc::clone(&inputs),
            &key(1),
            &[],
            None,
            RuntimeCheckMode::FATAL,
        )
        .unwrap()
    else {
        panic!("the first iteration issues the output");
    };
    assert_eq!(*request, output);
    let super::super::Outcome::Returned(values) = machine
        .resume_effect(
            inputs.as_ref(),
            run,
            HostEffectResult::Output { bytes_written: 1 },
            None,
        )
        .unwrap()
    else {
        panic!("the reply terminates the loop");
    };
    // The edge binds (previous, last) = (3, 1), not (1, 1).
    assert_eq!(values.bytes(0).unwrap(), &3i64.to_le_bytes());
}
