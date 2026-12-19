//! Backend-owned native code: inline assembly regions and raw bytes.

use jai_asm_x64::InlineAsmRegisterClass;

use super::*;

fn no_argument_no_result_signature() -> jai_semantic_model::ExecutableSignature {
    jai_semantic_model::ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        ..signature()
    }
}

#[derive(Clone, Copy)]
enum TestAsmDestination {
    None,
    Place,
    SourcePlace,
}

#[derive(Clone, Copy)]
struct TestVectorBinding {
    name: &'static str,
    value_extent: Option<u8>,
    storage_extent: Option<u8>,
    source_parameter: Option<usize>,
}

fn inline_asm_source_function(
    signature_id: u32,
    parameter_types: &[TypeId],
    bindings: &[(&str, Option<usize>, TestAsmDestination)],
    input_indices: &[usize],
    body: &str,
    mnemonic: &str,
    operands: &[&str],
) -> Result<Function, Vec<VerifyError>> {
    let mut signature = no_argument_no_result_signature();
    signature.parameters = parameter_types.to_vec();
    let mut builder = FunctionBuilder::new(SignatureId(signature_id), signature);
    let entry = builder.create_block();
    let parameters = parameter_types
        .iter()
        .map(|&ty| {
            builder
                .add_block_parameter(entry, ty, ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let range = TextRange::new(0, body.len());
    let bindings = bindings
        .iter()
        .map(|(name, source_parameter, destination)| InlineAsmBinding {
            name: (*name).into(),
            class: InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
            storage_extent: None,
            source_value: source_parameter.map(|index| parameters[index]),
            destination: match destination {
                TestAsmDestination::None => InlineAsmBindingDestination::None,
                TestAsmDestination::Place => {
                    let ty = source_parameter
                        .map(|index| parameter_types[index])
                        .unwrap_or(TypeId(1));
                    InlineAsmBindingDestination::Place(builder.add_stack_place(ty, 8))
                },
                TestAsmDestination::SourcePlace => {
                    let ty = source_parameter
                        .map(|index| parameter_types[index])
                        .unwrap_or(TypeId(1));
                    InlineAsmBindingDestination::SourcePlace(builder.add_stack_place(ty, 8))
                },
            },
            range,
        })
        .collect::<Vec<_>>();
    let plan_bindings = bindings
        .iter()
        .map(|binding| (&*binding.name, binding.class, binding.fixed_register))
        .collect::<Vec<_>>();
    let plan = inline_asm_test_plan(mnemonic, operands, &plan_bindings);
    let output_types = bindings
        .iter()
        .filter(|binding| binding.destination.writes_back())
        .map(|_| TypeId(1))
        .collect();
    let region = InlineAsmRegion {
        body_range: range,
        feature_range: None,
        body: body.into(),
        bindings,
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range,
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(plan),
        }],
    };
    builder
        .append_inline_asm(
            entry,
            region,
            input_indices
                .iter()
                .map(|&index| parameters[index])
                .collect(),
            output_types,
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish()
}

fn inline_asm_vector_source_function(
    signature_id: u32,
    bindings: &[TestVectorBinding],
    body: &str,
    mnemonic: &str,
    operands: &[&str],
) -> Result<Function, Vec<VerifyError>> {
    let parameter_count = bindings
        .iter()
        .filter_map(|binding| binding.source_parameter)
        .max()
        .map_or(0, |index| index + 1);
    let mut signature = no_argument_no_result_signature();
    signature.parameters = vec![TypeId(1); parameter_count];
    let mut builder = FunctionBuilder::new(SignatureId(signature_id), signature);
    let entry = builder.create_block();
    let parameters = (0..parameter_count)
        .map(|_| {
            builder
                .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let range = TextRange::new(0, body.len());
    let region_bindings = bindings
        .iter()
        .map(|binding| InlineAsmBinding {
            name: binding.name.into(),
            class: InlineAsmRegisterClass::Vec,
            fixed_register: None,
            value_extent: binding.value_extent,
            storage_extent: binding.storage_extent,
            source_value: binding.source_parameter.map(|index| parameters[index]),
            destination: InlineAsmBindingDestination::None,
            range,
        })
        .collect::<Vec<_>>();
    let plan_bindings = region_bindings
        .iter()
        .enumerate()
        .map(|(slot, binding)| jai_asm_x64::InlineAsmPlanBinding {
            slot: slot as u32,
            name: binding.name.clone(),
            class: binding.class,
            fixed_register: binding.fixed_register,
            value_extent: None,
        })
        .collect::<Vec<_>>();
    let plan = jai_asm_x64::select_inline_asm_plan(mnemonic, operands, &plan_bindings).unwrap();
    let inputs = bindings
        .iter()
        .filter_map(|binding| binding.source_parameter.map(|index| parameters[index]))
        .collect();
    let region = InlineAsmRegion {
        body_range: range,
        feature_range: None,
        body: body.into(),
        bindings: region_bindings,
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range,
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(plan),
        }],
    };
    builder
        .append_inline_asm(entry, region, inputs, Vec::new(), Vec::new(), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish()
}

#[test]
fn wide_vector_storage_requires_avx_transport() {
    let region = InlineAsmRegion {
        body_range: TextRange::new(0, 0),
        feature_range: None,
        body: String::new(),
        bindings: vec![InlineAsmBinding {
            name: "value".into(),
            class: InlineAsmRegisterClass::Vec,
            fixed_register: None,
            value_extent: None,
            storage_extent: Some(32),
            source_value: None,
            destination: InlineAsmBindingDestination::None,
            range: TextRange::new(0, 0),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: Vec::new(),
    };

    assert_eq!(region.required_features(), [
        jai_asm_x64::InlineAsmFeature::Avx
    ]);
}

#[test]
fn verifier_rejects_written_source_places_with_or_without_an_input_value() {
    for (signature, parameter_types, input_indices) in [
        (8137, vec![TypeId(1)], vec![0]),
        (8138, Vec::new(), Vec::new()),
    ] {
        let function = inline_asm_source_function(
            signature,
            &parameter_types,
            &[(
                "value",
                (!parameter_types.is_empty()).then_some(0),
                TestAsmDestination::SourcePlace,
            )],
            &input_indices,
            "value: gpr; mov.q value, 1;",
            "mov.q",
            &["value", "1"],
        );
        let errors = function.unwrap_err();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(matches!(
            errors[0].kind,
            VerifyErrorKind::InlineAsm {
                name: Some(ref name),
                reason: VerifyInlineAsmReason::SourceBindingMissingWriteback,
                ..
            } if name == "value"
        ));
    }

    for (signature, body, mnemonic, operands, parameter_types, bindings, input_indices) in [
        (
            8146,
            "value: gpr; mov.b value, 0xAA;",
            "mov.b",
            &["value", "0xAA"][..],
            vec![TypeId(1)],
            vec![("value", Some(0), TestAsmDestination::SourcePlace)],
            vec![0],
        ),
        (
            8147,
            "value: gpr; other: gpr; cmovne.d value, other;",
            "cmovne.d",
            &["value", "other"][..],
            vec![TypeId(1), TypeId(1)],
            vec![
                ("value", Some(0), TestAsmDestination::SourcePlace),
                ("other", Some(1), TestAsmDestination::None),
            ],
            vec![0, 1],
        ),
    ] {
        let errors = inline_asm_source_function(
            signature,
            &parameter_types,
            &bindings,
            &input_indices,
            body,
            mnemonic,
            operands,
        )
        .unwrap_err();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(matches!(
            errors[0].kind,
            VerifyErrorKind::InlineAsm {
                name: Some(ref name),
                reason: VerifyInlineAsmReason::SourceBindingMissingWriteback,
                ..
            } if name == "value"
        ));
    }
}

#[test]
fn verifier_accepts_a_read_only_source_place() {
    let register_read = inline_asm_source_function(
        8139,
        &[TypeId(1)],
        &[("value", Some(0), TestAsmDestination::SourcePlace)],
        &[0],
        "value: gpr; mov.q rax, value;",
        "mov.q",
        &["rax", "value"],
    );
    register_read.unwrap();

    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u64_ty,
        typed: true,
    });
    let memory_write = inline_asm_source_function(
        8144,
        &[pointer_ty],
        &[("pointer", Some(0), TestAsmDestination::SourcePlace)],
        &[0],
        "pointer: gpr; mov.q [pointer], rax;",
        "mov.q",
        &["[pointer]", "rax"],
    );
    memory_write.unwrap();
}

#[test]
fn verifier_accepts_a_written_source_binding_with_a_place_result() {
    let function = inline_asm_source_function(
        8145,
        &[TypeId(1)],
        &[("value", Some(0), TestAsmDestination::Place)],
        &[0],
        "value: gpr; mov.q value, 1;",
        "mov.q",
        &["value", "1"],
    )
    .unwrap();
    let instruction = &function.instructions[0];
    let InstructionKind::InlineAsm { region, .. } = &instruction.kind else {
        panic!("expected the inline assembly instruction");
    };
    assert_eq!(
        region.bindings[0].destination,
        InlineAsmBindingDestination::Place(PlaceId(0))
    );
    assert_eq!(instruction.results.len(), 1);
}

#[test]
fn verifier_requires_inline_asm_inputs_to_match_the_ordered_binding_values() {
    let cases = [
        inline_asm_source_function(
            8140,
            &[TypeId(1), TypeId(1)],
            &[("value", Some(0), TestAsmDestination::None)],
            &[1],
            "value: gpr; mov.q rax, value;",
            "mov.q",
            &["rax", "value"],
        ),
        inline_asm_source_function(
            8141,
            &[TypeId(1), TypeId(1)],
            &[
                ("left", Some(0), TestAsmDestination::None),
                ("right", Some(1), TestAsmDestination::None),
            ],
            &[1, 0],
            "left: gpr; right: gpr; add.q left, right;",
            "add.q",
            &["left", "right"],
        ),
        inline_asm_source_function(
            8142,
            &[TypeId(1)],
            &[("value", Some(0), TestAsmDestination::None)],
            &[],
            "value: gpr; mov.q rax, value;",
            "mov.q",
            &["rax", "value"],
        ),
        inline_asm_source_function(
            8143,
            &[TypeId(1)],
            &[("value", None, TestAsmDestination::None)],
            &[0],
            "value: gpr; mov.q value, 1;",
            "mov.q",
            &["value", "1"],
        ),
    ];
    let expected_names = [Some("value"), Some("left"), Some("value"), None];
    for (function, expected_name) in cases.into_iter().zip(expected_names) {
        let errors = function.unwrap_err();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(matches!(
            &errors[0].kind,
            VerifyErrorKind::InlineAsm {
                name,
                reason: VerifyInlineAsmReason::BindingInputMismatch,
                ..
            } if name.as_deref() == expected_name
        ));
    }
}

fn assert_inline_asm_binding_extent_error(errors: Vec<VerifyError>, name: &str) {
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(matches!(
        errors[0].kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref actual_name),
            reason: VerifyInlineAsmReason::BindingExtent,
            ..
        } if actual_name == name
    ));
}

#[test]
fn verifier_rejects_vector_views_wider_than_the_typed_value() {
    for (signature, value_extent) in [(8148, 4), (8149, 8), (8150, 16)] {
        let errors = inline_asm_vector_source_function(
            signature,
            &[TestVectorBinding {
                name: "value",
                value_extent: Some(value_extent),
                storage_extent: None,
                source_parameter: Some(0),
            }],
            "value: vec; pxor.y value, value;",
            "pxor.y",
            &["value", "value"],
        )
        .unwrap_err();
        assert_inline_asm_binding_extent_error(errors, "value");
    }
}

#[test]
fn verifier_does_not_let_wide_storage_mask_a_narrow_typed_vector_value() {
    for (signature, value_extent) in [(8151, 4), (8152, 16)] {
        let errors = inline_asm_vector_source_function(
            signature,
            &[TestVectorBinding {
                name: "value",
                value_extent: Some(value_extent),
                storage_extent: Some(32),
                source_parameter: Some(0),
            }],
            "value: vec; pxor.y value, value;",
            "pxor.y",
            &["value", "value"],
        )
        .unwrap_err();
        assert_inline_asm_binding_extent_error(errors, "value");
    }
}

#[test]
fn verifier_checks_every_view_of_a_reused_vector_binding() {
    let errors = inline_asm_vector_source_function(
        8153,
        &[TestVectorBinding {
            name: "value",
            value_extent: Some(16),
            storage_extent: Some(32),
            source_parameter: Some(0),
        }],
        "value: vec; extracti128.y value, value, 0;",
        "extracti128.y",
        &["value", "value", "0"],
    )
    .unwrap_err();
    assert_inline_asm_binding_extent_error(errors, "value");
}

#[test]
fn verifier_accepts_narrow_xmm_and_mixed_ymm_views() {
    for (signature, value_extent, mnemonic, operands, body) in [
        (
            8154,
            4,
            "movss",
            &["value", "xmm1"][..],
            "value: vec; movss value, xmm1;",
        ),
        (
            8155,
            8,
            "movsd",
            &["value", "xmm1"][..],
            "value: vec; movsd value, xmm1;",
        ),
        (
            8156,
            16,
            "pxor.x",
            &["value", "value"][..],
            "value: vec; pxor.x value, value;",
        ),
        (
            8157,
            32,
            "pxor.y",
            &["value", "value"][..],
            "value: vec; pxor.y value, value;",
        ),
    ] {
        inline_asm_vector_source_function(
            signature,
            &[TestVectorBinding {
                name: "value",
                value_extent: Some(value_extent),
                storage_extent: None,
                source_parameter: Some(0),
            }],
            body,
            mnemonic,
            operands,
        )
        .unwrap();
    }

    inline_asm_vector_source_function(
        8158,
        &[TestVectorBinding {
            name: "value",
            value_extent: None,
            storage_extent: Some(32),
            source_parameter: Some(0),
        }],
        "value: vec; pxor.y value, value;",
        "pxor.y",
        &["value", "value"],
    )
    .unwrap();

    inline_asm_vector_source_function(
        8159,
        &[
            TestVectorBinding {
                name: "unused_narrow",
                value_extent: Some(4),
                storage_extent: None,
                source_parameter: None,
            },
            TestVectorBinding {
                name: "wide",
                value_extent: Some(32),
                storage_extent: None,
                source_parameter: Some(0),
            },
        ],
        "unused_narrow: vec; wide: vec; pxor.y wide, wide;",
        "pxor.y",
        &["wide", "wide"],
    )
    .unwrap();

    inline_asm_vector_source_function(
        8161,
        &[
            TestVectorBinding {
                name: "narrow",
                value_extent: Some(16),
                storage_extent: None,
                source_parameter: Some(0),
            },
            TestVectorBinding {
                name: "wide",
                value_extent: Some(32),
                storage_extent: None,
                source_parameter: Some(1),
            },
        ],
        "narrow: vec; wide: vec; extracti128.y narrow, wide, 0;",
        "extracti128.y",
        &["narrow", "wide", "0"],
    )
    .unwrap();

    inline_asm_vector_source_function(
        8162,
        &[
            TestVectorBinding {
                name: "wide",
                value_extent: Some(32),
                storage_extent: None,
                source_parameter: Some(0),
            },
            TestVectorBinding {
                name: "scalar",
                value_extent: Some(4),
                storage_extent: None,
                source_parameter: Some(1),
            },
        ],
        "wide: vec; scalar: vec; broadcastss.y wide, scalar;",
        "broadcastss.y",
        &["wide", "scalar"],
    )
    .unwrap();
}

#[test]
fn inline_asm_binding_boundary_tracks_selected_byte_demands() {
    use jai_asm_x64::InlineAsmByteRanges;

    let value_binding = InlineAsmBinding {
        name: "value".into(),
        class: InlineAsmRegisterClass::Gpr,
        fixed_register: None,
        value_extent: None,
        storage_extent: None,
        source_value: None,
        destination: InlineAsmBindingDestination::None,
        range: TextRange::new(0, 0),
    };
    let output_binding = InlineAsmBinding {
        name: "output".into(),
        ..value_binding.clone()
    };
    let statement = |plan| InlineAsmStatement {
        kind: InlineAsmStatementKind::Instruction,
        range: TextRange::new(0, 0),
        mnemonic: None,
        width: None,
        operands: Vec::new(),
        plan: Some(plan),
    };
    let define = inline_asm_test_plan("mov.q", &["value", "7"], &[(
        "value",
        InlineAsmRegisterClass::Gpr,
        None,
    )]);
    let read_write = inline_asm_test_plan("add.q", &["value", "1"], &[(
        "value",
        InlineAsmRegisterClass::Gpr,
        None,
    )]);
    let defined_then_read = InlineAsmRegion {
        body_range: TextRange::new(0, 0),
        feature_range: None,
        body: String::new(),
        bindings: vec![value_binding.clone()],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![statement(define.clone()), statement(read_write.clone())],
    };
    let read_before_definition = InlineAsmRegion {
        bindings: vec![value_binding.clone()],
        statements: vec![statement(read_write)],
        ..defined_then_read.clone()
    };
    let partial_then_read = InlineAsmRegion {
        bindings: vec![value_binding, output_binding],
        statements: vec![
            statement(inline_asm_test_plan("mov.b", &["value", "0xAA"], &[(
                "value",
                InlineAsmRegisterClass::Gpr,
                None,
            )])),
            statement(inline_asm_test_plan("mov.q", &["output", "value"], &[
                ("value", InlineAsmRegisterClass::Gpr, None),
                ("output", InlineAsmRegisterClass::Gpr, None),
            ])),
        ],
        ..defined_then_read.clone()
    };
    let passthrough = InlineAsmRegion {
        statements: Vec::new(),
        ..defined_then_read.clone()
    };

    let output = InlineAsmByteRanges::prefix(8);
    assert_eq!(
        defined_then_read
            .binding_boundary(0, 8, &output)
            .unwrap()
            .incoming,
        InlineAsmByteRanges::empty()
    );
    assert_eq!(
        read_before_definition
            .binding_boundary(0, 8, &InlineAsmByteRanges::empty())
            .unwrap()
            .incoming,
        output
    );
    assert_eq!(
        partial_then_read
            .binding_boundary(0, 8, &InlineAsmByteRanges::empty())
            .unwrap()
            .incoming,
        InlineAsmByteRanges::from_range(1..8)
    );
    assert_eq!(
        passthrough
            .binding_boundary(0, 8, &output)
            .unwrap()
            .incoming,
        output
    );
}

#[test]
fn builds_and_verifies_native_backend_owned_inline_assembly() {
    let mut builder = FunctionBuilder::new(SignatureId(8), signature());
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let body = "value: gpr; mov value, value;";
    let instruction_start = body.find("mov").unwrap();
    let plan = inline_asm_test_plan("mov", &["value", "value"], &[(
        "value",
        InlineAsmRegisterClass::Gpr,
        None,
    )]);
    let statement = InlineAsmStatement {
        kind: InlineAsmStatementKind::Instruction,
        range: TextRange::new(instruction_start, body.len()),
        mnemonic: Some(TextRange::new(instruction_start, instruction_start + 3)),
        width: None,
        operands: Vec::new(),
        plan: Some(plan),
    };
    let region = InlineAsmRegion {
        body_range: TextRange::new(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![InlineAsmBinding {
            name: "value".into(),
            class: InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
            storage_extent: None,
            source_value: Some(input),
            destination: InlineAsmBindingDestination::Result,
            range: TextRange::new(0, instruction_start),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![statement],
    };
    let outputs = builder
        .append_inline_asm(
            entry,
            region,
            vec![input],
            vec![TypeId(1)],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: outputs.clone(),
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.verify().is_ok());
    assert!(
        matches!(&function.instructions[0].kind, InstructionKind::InlineAsm { inputs, .. } if inputs == &vec![input])
    );
    assert!(function.print().contains("InlineAsm"));
}

fn source_less_asm_function(
    signature_id: u32,
    body: &str,
    instructions: &[(&str, &[&str])],
    destination: InlineAsmBindingDestination,
    output_types: Vec<TypeId>,
) -> Result<Function, Vec<VerifyError>> {
    let mut builder =
        FunctionBuilder::new(SignatureId(signature_id), no_argument_no_result_signature());
    let entry = builder.create_block();
    let binding_start = body.find("value").unwrap();
    let first_instruction_start = body.find(instructions[0].0).unwrap();
    let mut cursor = 0;
    let statements = instructions
        .iter()
        .map(|&(mnemonic, operands)| {
            let instruction_start = cursor + body[cursor..].find(mnemonic).unwrap();
            let instruction_end = instruction_start
                + body[instruction_start..]
                    .find(';')
                    .map_or(body.len() - instruction_start, |end| end + 1);
            cursor = instruction_end;
            InlineAsmStatement {
                kind: InlineAsmStatementKind::Instruction,
                range: TextRange::new(instruction_start, instruction_end),
                mnemonic: Some(TextRange::new(
                    instruction_start,
                    instruction_start + mnemonic.len(),
                )),
                width: None,
                operands: Vec::new(),
                plan: Some(inline_asm_test_plan(mnemonic, operands, &[(
                    "value",
                    InlineAsmRegisterClass::Gpr,
                    None,
                )])),
            }
        })
        .collect();
    builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: vec![InlineAsmBinding {
                    name: "value".into(),
                    class: InlineAsmRegisterClass::Gpr,
                    fixed_register: None,
                    value_extent: None,
                    storage_extent: None,
                    source_value: None,
                    destination,
                    range: TextRange::new(binding_start, first_instruction_start),
                }],
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements,
            },
            Vec::new(),
            output_types,
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish()
}

#[test]
fn verifier_rejects_source_less_scratch_that_the_selected_plan_reads() {
    let errors = source_less_asm_function(
        8130,
        "value: gpr; add.q value, value;",
        &[("add.q", &["value", "value"])],
        InlineAsmBindingDestination::None,
        Vec::new(),
    )
    .unwrap_err();

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref name),
            reason: VerifyInlineAsmReason::BindingMissingIncoming,
            ..
        } if name == "value"
    )));
}

#[test]
fn verifier_rejects_source_less_partial_definition_with_a_later_full_read() {
    let errors = source_less_asm_function(
        8134,
        "value: gpr; mov.b value, 0xAA; mov.q value, value;",
        &[
            ("mov.b", &["value", "0xAA"]),
            ("mov.q", &["value", "value"]),
        ],
        InlineAsmBindingDestination::None,
        Vec::new(),
    )
    .unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref name),
            reason: VerifyInlineAsmReason::BindingMissingIncoming,
            ..
        } if name == "value"
    )));
}

#[test]
fn typed_jir_rejects_source_less_conditional_definition_export() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let function = source_less_asm_function(
        8135,
        "value: gpr; cmovne.q value, rax;",
        &[("cmovne.q", &["value", "rax"])],
        InlineAsmBindingDestination::Result,
        vec![u64_ty],
    )
    .unwrap();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let errors = verify_typed(&function, &constants, &types, &aggregates, &target).unwrap_err();

    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref name),
            reason: VerifyInlineAsmReason::BindingMissingIncoming,
            ..
        } if name == "value"
    )));
}

#[test]
fn typed_inline_asm_retains_output_layout_failure() {
    let mut types = TypeInterner::new();
    let word = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let oversized = types.intern(Type::FixedArray {
        element: word,
        length: u64::MAX,
    });
    let function = source_less_asm_function(
        8138,
        "value: gpr; mov.q value, 7;",
        &[("mov.q", &["value", "7"])],
        InlineAsmBindingDestination::Result,
        vec![oversized],
    )
    .unwrap();
    let errors = verify_typed(
        &function,
        &ConstantInterner::new(),
        &types,
        &AggregateStore::new(),
        &TargetSpec::linux_x86_64(),
    )
    .unwrap_err();

    assert!(
        errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::Layout(failure)
                if matches!(failure.cause, jai_semantic_model::LayoutFailureCause::ArrayTooLarge { .. })
        )),
        "layout cause was not retained: {errors:?}"
    );
}

#[test]
fn verifier_accepts_source_less_scratch_that_the_selected_plan_only_defines() {
    if let Err(errors) = source_less_asm_function(
        8131,
        "value: gpr; mov.q value, 7;",
        &[("mov.q", &["value", "7"])],
        InlineAsmBindingDestination::None,
        Vec::new(),
    ) {
        panic!("source-less pure definition failed JIR admission: {errors:#?}");
    }
}

#[test]
fn verifier_rejects_inline_asm_result_that_disagrees_with_its_place() {
    let mut types = TypeInterner::new();
    let place_type = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let byte_type = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let result_type = types.intern(Type::FixedArray {
        element: byte_type,
        length: 256,
    });
    let mut function = source_less_asm_function(
        8137,
        "value: gpr; mov.q value, 7;",
        &[("mov.q", &["value", "7"])],
        InlineAsmBindingDestination::Result,
        vec![place_type],
    )
    .unwrap();
    let place = PlaceId(0);
    function.places.push(Place {
        id: place,
        storage_root: place,
        ty: place_type,
        declared_alignment: 8,
        alignment: 8,
        declaration_name: None,
        address_space: AddressSpace::Stack,
        initialization: PlaceInitialization::Tracked,
        root: PlaceRoot::Stack,
        projections: Vec::new(),
    });
    let instruction = &mut function.instructions[0];
    let InstructionKind::InlineAsm { region, .. } = &mut instruction.kind else {
        panic!("expected inline assembly");
    };
    region.bindings[0].destination = InlineAsmBindingDestination::Place(place);
    let result = instruction.results[0];
    assert!(function.verify_with_types(&types).is_ok());

    function.values[result.0 as usize].ty = result_type;
    let errors = function.verify_with_types(&types).unwrap_err();
    assert!(
        errors.iter().any(|error| matches!(
            error.kind,
            VerifyErrorKind::TypeMismatch {
                label: "inline assembly writeback result",
                expected: Some(expected),
                actual: Some(actual),
                ..
            } if expected == place_type && actual == result_type
        )),
        "{errors:?}"
    );
}

#[test]
fn verifier_accepts_source_less_scratch_read_after_an_in_region_definition() {
    let function = source_less_asm_function(
        8132,
        "value: gpr; mov.q value, 7; add.q value, 1;",
        &[("mov.q", &["value", "7"]), ("add.q", &["value", "1"])],
        InlineAsmBindingDestination::None,
        Vec::new(),
    );
    if let Err(errors) = function {
        panic!("in-region definition did not satisfy the later read: {errors:#?}");
    }
}

#[test]
fn typed_jir_rejects_source_less_partial_definition_export() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let function = source_less_asm_function(
        8133,
        "value: gpr; mov.b value, 0xAA;",
        &[("mov.b", &["value", "0xAA"])],
        InlineAsmBindingDestination::Result,
        vec![u64_ty],
    )
    .unwrap();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let errors = verify_typed(&function, &constants, &types, &aggregates, &target).unwrap_err();

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref name),
            reason: VerifyInlineAsmReason::BindingMissingIncoming,
            ..
        } if name == "value"
    )));
}

#[test]
fn typed_jir_accepts_dword_zero_extension_as_a_full_gpr_definition() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U64));
    let function = source_less_asm_function(
        8136,
        "value: gpr; mov.d value, 0x12345678;",
        &[("mov.d", &["value", "0x12345678"])],
        InlineAsmBindingDestination::Result,
        vec![u64_ty],
    )
    .unwrap();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    assert!(
        verify_typed(&function, &constants, &types, &aggregates, &target).is_ok(),
        "a dword GPR write defines its zero-extended qword result"
    );
}

#[test]
fn verifier_rejects_an_inline_asm_instruction_without_a_selected_plan() {
    let mut builder = FunctionBuilder::new(SignatureId(8123), no_argument_no_result_signature());
    let entry = builder.create_block();
    builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, 3),
                feature_range: None,
                body: "nop".into(),
                bindings: Vec::new(),
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: TextRange::new(0, 3),
                    mnemonic: Some(TextRange::new(0, 3)),
                    width: None,
                    operands: Vec::new(),
                    plan: None,
                }],
            },
            Vec::new(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();

    let errors = builder.finish().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::InlineAsm {
                reason: VerifyInlineAsmReason::MissingInstructionPlan,
                ..
            })),
        "{errors:?}"
    );
}

#[test]
fn verifier_rejects_a_plan_binding_slot_outside_the_region() {
    let mut builder = FunctionBuilder::new(SignatureId(8126), no_argument_no_result_signature());
    let entry = builder.create_block();
    let body = "mov value, value;";
    builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: Vec::new(),
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: TextRange::new(0, body.len()),
                    mnemonic: Some(TextRange::new(0, 3)),
                    width: None,
                    operands: vec![
                        InlineAsmOperand {
                            kind: InlineAsmOperandKind::Name,
                            range: TextRange::new(4, 9),
                            pin: None,
                        },
                        InlineAsmOperand {
                            kind: InlineAsmOperandKind::Name,
                            range: TextRange::new(11, 16),
                            pin: None,
                        },
                    ],
                    plan: Some(inline_asm_test_plan("mov", &["value", "value"], &[(
                        "value",
                        InlineAsmRegisterClass::Gpr,
                        None,
                    )])),
                }],
            },
            Vec::new(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();

    let errors = builder.finish().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::InlineAsm {
                reason: VerifyInlineAsmReason::PlanBindingSlot,
                ..
            }))
    );
}

#[test]
fn verifier_rejects_a_vector_instruction_wider_than_its_storage() {
    let mut builder = FunctionBuilder::new(SignatureId(8128), signature());
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let body = "pxor.y value, value;";
    let output = builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: vec![InlineAsmBinding {
                    name: "value".into(),
                    class: InlineAsmRegisterClass::Vec,
                    fixed_register: None,
                    value_extent: Some(16),
                    storage_extent: None,
                    source_value: Some(input),
                    destination: InlineAsmBindingDestination::Result,
                    range: TextRange::new(0, 6),
                }],
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: TextRange::new(0, body.len()),
                    mnemonic: Some(TextRange::new(0, 6)),
                    width: Some(TextRange::new(5, 6)),
                    operands: vec![
                        InlineAsmOperand {
                            kind: InlineAsmOperandKind::Name,
                            range: TextRange::new(7, 12),
                            pin: None,
                        },
                        InlineAsmOperand {
                            kind: InlineAsmOperandKind::Name,
                            range: TextRange::new(14, 19),
                            pin: None,
                        },
                    ],
                    plan: Some(inline_asm_test_plan("pxor.y", &["value", "value"], &[(
                        "value",
                        InlineAsmRegisterClass::Vec,
                        None,
                    )])),
                }],
            },
            vec![input],
            vec![TypeId(1)],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: output }, None)
        .unwrap();

    let errors = builder.finish().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::InlineAsm {
            name: Some(ref name),
            reason: VerifyInlineAsmReason::BindingExtent,
            ..
        } if name == "value"
    )));
}

#[test]
fn verifier_rejects_inline_asm_binding_extent_from_another_register_class() {
    let mut builder = FunctionBuilder::new(SignatureId(8127), no_argument_no_result_signature());
    let entry = builder.create_block();
    let body = "nop";
    builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: vec![InlineAsmBinding {
                    name: "value".into(),
                    class: InlineAsmRegisterClass::Gpr,
                    fixed_register: None,
                    value_extent: Some(16),
                    storage_extent: None,
                    source_value: None,
                    destination: InlineAsmBindingDestination::None,
                    range: TextRange::new(0, 0),
                }],
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: TextRange::new(0, body.len()),
                    mnemonic: Some(TextRange::new(0, body.len())),
                    width: None,
                    operands: Vec::new(),
                    plan: Some(inline_asm_test_plan("nop", &[], &[])),
                }],
            },
            Vec::new(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();

    let errors = builder.finish().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::InlineAsm {
                reason: VerifyInlineAsmReason::BindingExtent,
                ..
            }))
    );
}

#[test]
fn verifier_accepts_inline_asm_result_writeback_without_source_place() {
    let mut builder = FunctionBuilder::new(SignatureId(8124), signature());
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let body = "value: gpr; add value, value;";
    let instruction_start = body.find("add").unwrap();
    let region = InlineAsmRegion {
        body_range: TextRange::new(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![InlineAsmBinding {
            name: "value".into(),
            class: InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
            storage_extent: None,
            source_value: Some(input),
            destination: InlineAsmBindingDestination::Result,
            range: TextRange::new(0, instruction_start),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range: TextRange::new(instruction_start, body.len()),
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(inline_asm_test_plan("add", &["value", "value"], &[(
                "value",
                InlineAsmRegisterClass::Gpr,
                None,
            )])),
        }],
    };
    let output = builder
        .append_inline_asm(
            entry,
            region,
            vec![input],
            vec![TypeId(1)],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: output }, None)
        .unwrap();
    builder.finish().unwrap();
}

#[test]
fn verifier_rejects_inline_asm_result_writeback_count_mismatch() {
    let mut builder = FunctionBuilder::new(SignatureId(8125), ExecutableSignature {
        parameters: vec![TypeId(1)],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let body = "value: gpr; add value, value;";
    let instruction_start = body.find("add").unwrap();
    let region = InlineAsmRegion {
        body_range: TextRange::new(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![InlineAsmBinding {
            name: "value".into(),
            class: InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
            storage_extent: None,
            source_value: Some(input),
            destination: InlineAsmBindingDestination::Result,
            range: TextRange::new(0, instruction_start),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![InlineAsmStatement {
            kind: InlineAsmStatementKind::Instruction,
            range: TextRange::new(instruction_start, body.len()),
            mnemonic: None,
            width: None,
            operands: Vec::new(),
            plan: Some(inline_asm_test_plan("add", &["value", "value"], &[(
                "value",
                InlineAsmRegisterClass::Gpr,
                None,
            )])),
        }],
    };
    builder
        .append_inline_asm(entry, region, vec![input], Vec::new(), Vec::new(), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();

    let errors = builder
        .finish()
        .expect_err("a result writeback count mismatch must be rejected");
    assert!(
        errors
            .iter()
            .any(|error| matches!(&error.kind, VerifyErrorKind::InlineAsm {
                instruction: InstId(0),
                name: None,
                reason: VerifyInlineAsmReason::WritebackResultCount,
            })),
        "errors: {errors:?}"
    );
}

#[test]
fn builds_and_verifies_native_raw_bytes() {
    let mut builder = FunctionBuilder::new(SignatureId(9), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder
        .append_raw_bytes(entry, vec![0x90, 0xCC], None)
        .unwrap();
    assert!(matches!(
        builder.append_raw_bytes(entry, Vec::new(), None),
        Err(BuildError::EmptyRawBytes)
    ));
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.verify().is_ok());
    assert!(
        matches!(&function.instructions[0].kind, InstructionKind::RawBytes { bytes } if bytes == &[0x90, 0xcc])
    );
}
