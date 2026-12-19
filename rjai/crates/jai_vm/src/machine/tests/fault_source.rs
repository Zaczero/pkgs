use super::*;

fn divided_by_zero(callee_file: Option<jai_base::FileId>) -> super::super::Fault {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let (one, zero) = (fixture.integer(1), fixture.integer(0));
    let caller_span = jai_jir::SourceSpan {
        file: jai_base::FileId(81),
        range: jai_base::TextRange::new(4, 9),
    };
    let callee_span = jai_jir::SourceSpan {
        file: callee_file.unwrap_or(caller_span.file),
        range: caller_span.range,
    };
    let signature = signature(Vec::new(), vec![s64]);
    let mut callee = FunctionBuilder::new(SignatureId(2), signature.clone());
    let block = callee.create_block();
    let one = callee.append_constant(block, s64, one, None).unwrap();
    let zero = callee.append_constant(block, s64, zero, None).unwrap();
    let result = callee
        .append_binary(
            block,
            s64,
            one,
            zero,
            BinaryOp::Div,
            OverflowMode::Checked,
            callee_file.map(|_| debug_test_position(callee_span)),
        )
        .unwrap();
    callee
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut callee = callee.finish().unwrap();
    if callee_file.is_none() {
        // Legacy emitted anchor with no retained source allocation. Its loose
        // coordinates happen to be identical to the caller's retained site.
        callee
            .instruction_metadata_mut(callee.instructions.last().unwrap().id)
            .source = Some(callee_span);
    }
    let mut caller = FunctionBuilder::new(SignatureId(1), signature.clone());
    caller.register_signature(SignatureId(2), signature);
    let block = caller.create_block();
    let values = caller
        .append_call(
            block,
            Callee::Direct {
                symbol: "divide".into(),
                signature: SignatureId(2),
            },
            vec![],
            Some(debug_test_position(caller_span)),
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller
        .set_terminator(
            block,
            Terminator::Return {
                values: values.to_vec(),
            },
            None,
        )
        .unwrap();
    let caller = caller.finish().unwrap();
    let site = caller.instructions.last().unwrap().id;
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), caller);
    bodies.functions.insert(key(2), callee);
    bodies
        .calls
        .insert((key(1), site), DirectCallTarget::Body(key(2)));
    let mut machine = Machine::new().unwrap();
    match machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(1),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) {
        Err(fault) => fault,
        Ok(_) => panic!("the nested integer divide must fail"),
    }
}

#[test]
fn nested_fault_keeps_the_callee_site_and_never_promotes_a_same_range_caller() {
    let located = divided_by_zero(Some(jai_base::FileId(82)));
    assert_eq!(located.trace.len(), 2);
    assert!(located.location.is_none(), "no explicit resource blame");
    let halt = located.halt_location().expect("actual cross-file halt");
    assert_eq!(halt.source().source.path, "standalone/82");
    assert_eq!(Some(halt.clone()), located.trace[1].diagnostic_source());

    let unlocated = divided_by_zero(None);
    assert_eq!(unlocated.trace.len(), 2);
    assert_eq!(
        unlocated.trace[0].source_span(),
        unlocated.halt_source_span()
    );
    assert_eq!(
        unlocated.trace[1].source_span(),
        unlocated.halt_source_span()
    );
    assert!(unlocated.trace[0].diagnostic_source().is_some());
    assert!(unlocated.trace[1].diagnostic_source().is_none());
    assert!(unlocated.location.is_none());
    assert!(unlocated.halt_location().is_none());
}

#[test]
fn checked_index_fault_precedes_the_rhs_without_accessing_the_element() {
    // Never access an invalid backing address, even with the logical check
    // disabled: the view is empty but its data points at one live element.
    for checked in [true, false] {
        let mut fixture = Fixture::new();
        let int = fixture.primitive(PrimitiveType::S64);
        let array = fixture.types.intern(Type::FixedArray {
            element: int,
            length: 1,
        });
        let view = fixture.types.intern(Type::ArrayView { element: int });
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: int,
            typed: true,
        });
        let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![int]));
        let block = builder.create_block();
        let backing = builder.add_stack_place(array, 8);
        builder.append_alloc_stack(block, backing, None).unwrap();
        let data = builder
            .append_array_data(block, pointer, backing, None)
            .unwrap();
        let zero = builder
            .append_constant(block, int, fixture.integer(0), None)
            .unwrap();
        let empty = builder
            .append_array_view_from_data(block, view, data, zero, None)
            .unwrap();
        let descriptor = builder.add_stack_place(view, 8);
        builder.append_alloc_stack(block, descriptor, None).unwrap();
        builder
            .append_store(block, descriptor, empty, None)
            .unwrap();
        let index_site = jai_jir::SourceSpan {
            file: jai_base::FileId(83),
            range: jai_base::TextRange::new(1, 7),
        };
        let rhs_site = jai_jir::SourceSpan {
            file: jai_base::FileId(84),
            range: jai_base::TextRange::new(3, 5),
        };
        let selected = builder
            .append_project_index_at(
                block,
                descriptor,
                zero,
                int,
                8,
                checked,
                Some(debug_test_position(index_site)),
            )
            .unwrap();
        let rhs = builder
            .append_binary(
                block,
                int,
                zero,
                zero,
                BinaryOp::Div,
                OverflowMode::Checked,
                Some(debug_test_position(rhs_site)),
            )
            .unwrap();
        builder.append_store(block, selected, rhs, None).unwrap();
        builder
            .set_terminator(block, Terminator::Return { values: vec![rhs] }, None)
            .unwrap();
        let mut bodies = Bodies::default();
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let mut machine = Machine::new().unwrap();
        let Err(fault) = machine.run(
            bodies.execution_inputs(&fixture.image()),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        ) else {
            panic!("the logical bounds check or the RHS must fault");
        };
        use crate::machine::{FaultKind, ProgramBehaviorKind};
        let (kind, message, site) = if checked {
            (
                ProgramBehaviorKind::ArrayBounds,
                "array index 0 is out of bounds (count 0)",
                index_site,
            )
        } else {
            (
                ProgramBehaviorKind::Arithmetic,
                "integer division by zero",
                rhs_site,
            )
        };
        assert_eq!(fault.kind, FaultKind::ProgramBehavior(kind));
        assert_eq!(fault.message, message);
        assert_eq!(fault.halt_source_span(), Some(site));
    }
}
