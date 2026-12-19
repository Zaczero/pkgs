use jai_jir::{
    DirectCallTarget, ExecutableBodyKey, ExecutableInstructionSite, InstId, JirRootKind,
    SignatureId,
};

use super::*;
use crate::body::LlvmEmissionFunction;
use crate::ir_module::ModuleFunctions;

pub(in crate::tests) fn value_fixture(
    stores: &jai_semantic_model::SemanticStoreOwner,
    root: impl FnOnce(ExecutableBodyKey) -> JirRootKind,
    debug: Option<&jai_base::DiagnosticSourceSpan>,
    sections: &[&str],
) -> jai_jir::CertifiedJirProgram {
    value_fixture_with_inline(
        stores,
        root,
        debug,
        sections,
        false,
        jai_semantic_model::Target::LinuxX64,
    )
}

fn value_fixture_with_inline(
    stores: &jai_semantic_model::SemanticStoreOwner,
    root: impl FnOnce(ExecutableBodyKey) -> JirRootKind,
    debug: Option<&jai_base::DiagnosticSourceSpan>,
    sections: &[&str],
    inline: bool,
    target: jai_semantic_model::Target,
) -> jai_jir::CertifiedJirProgram {
    use jai_base::Inlining::{Always, Automatic, Never};
    let universe = stores.universe_id();
    let (s32, pointer, seventeen, twenty_nine) = {
        let mut construction = stores.construction();
        let s32 = construction.intern_type(Type::Primitive(PrimitiveType::S32));
        let pointer = construction.intern_type(Type::Pointer {
            pointee: s32,
            typed: false,
        });
        let seventeen = construction.intern_constant(ConstantValue::Integer(17.into()));
        let twenty_nine = construction.intern_constant(ConstantValue::Integer(29.into()));
        (s32, pointer, seventeen, twenty_nine)
    };
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let key = |slot| test_body_key(universe, slot, jai_jir::ExecutableStage::Runtime);

    let mut functions = BTreeMap::new();

    let mut names = BTreeMap::new();

    let mut direct = BTreeMap::new();

    let mut references = BTreeMap::new();
    for (slot, name, constant) in [(0, "first", seventeen), (1, "second", twenty_nine)] {
        let mut builder = FunctionBuilder::new(SignatureId(7), signature.clone());
        builder.set_runtime(true);
        if inline {
            builder.set_policy(jai_base::ProcedurePolicy::Ordinary(if slot == 0 {
                Always
            } else {
                Never
            }));
        }
        let entry = builder.create_block();
        let mut result = builder.append_constant(entry, s32, constant, None).unwrap();
        if inline && slot == 1 {
            // Callers that force `second` must import `first` transitively.
            builder
                .append_call(
                    entry,
                    Callee::Direct {
                        symbol: "first".into(),
                        signature: SignatureId(7),
                    },
                    Vec::new(),
                    None,
                    Automatic,
                )
                .unwrap();
            direct.insert(
                ExecutableInstructionSite::new(key(slot), InstId(1)),
                DirectCallTarget::Body(key(0)),
            );
        }
        if let Some(debug) = debug {
            let position = jai_jir::DebugSourcePosition::source(debug.clone());
            builder.set_debug_name(name);
            builder.set_debug_definition(position.clone());
            builder.set_debug_location(jai_jir::DebugLocationOverride::At(
                jai_jir::DebugSourceLocation {
                    position: position.clone(),
                    scope: None,
                    owner: jai_jir::DebugSourceOwner::Authored,
                },
            ));
            let global = builder.add_global_place(
                s32,
                4,
                jai_jir::GlobalKey::new(UnitId(1), jai_jir::GlobalDeclarationId(1)),
                "cgu_shared_counter",
            );
            builder.append_store(entry, global, result, None).unwrap();
            result = builder.append_load(entry, global, None).unwrap();
            builder.add_debug_global(jai_jir::DebugGlobal {
                name: "shared_counter".into(),
                ty: s32,
                declared_at: position,
                symbol: "cgu_shared_counter".into(),
                is_definition: true,
            });
        }
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        functions.insert(key(slot), builder.finish().unwrap());
        names.insert(key(slot), name.to_owned());
    }
    for (slot, target, name, indirect) in [
        (2, 0, "direct_first", false),
        (3, 1, "direct_second", false),
        (4, 0, "indirect_first", true),
        (5, 1, "indirect_second", true),
    ]
    .into_iter()
    .chain(inline.then_some((10, 1, "constant_second", true)))
    {
        let mut builder = FunctionBuilder::new(SignatureId(7), signature.clone());
        builder.set_runtime(true);
        let entry = builder.create_block();
        let callee = if slot == 10 {
            // A discovery label can name another body in a different partition.
            // Only the selected identity makes `second` visible for inlining.
            let address = stores
                .construction()
                .intern_constant(ConstantValue::ProcedureAddress {
                    symbol: "first".into(),
                    callable: key(target).callable_identity().unwrap(),
                    ty: pointer,
                    callable_signature: None,
                });
            Callee::Indirect {
                value: builder
                    .append_constant(entry, pointer, address, None)
                    .unwrap(),
                signature: SignatureId(7),
            }
        } else if indirect {
            let value = builder
                .append_function_ref(
                    entry,
                    pointer,
                    names[&key(target)].clone(),
                    SignatureId(7),
                    None,
                    None,
                )
                .unwrap();
            references.insert(
                ExecutableInstructionSite::new(key(slot), InstId(0)),
                DirectCallTarget::Body(key(target)),
            );
            Callee::Indirect {
                value,
                signature: SignatureId(7),
            }
        } else {
            Callee::Direct {
                symbol: names[&key(target)].clone(),
                signature: SignatureId(7),
            }
        };
        let results = builder
            .append_call(entry, callee, Vec::new(), None, match (inline, slot) {
                (true, 3 | 5 | 10) => Always,
                (true, 4) => Never,
                _ => Automatic,
            })
            .unwrap();
        if !indirect {
            direct.insert(
                ExecutableInstructionSite::new(key(slot), InstId(0)),
                DirectCallTarget::Body(key(target)),
            );
        }
        if debug.is_some() && slot == 2 {
            // `first` and `second` have the same weight and land in separate
            // units. This caller needs both, regardless of its own unit.
            builder
                .append_call(
                    entry,
                    Callee::Direct {
                        symbol: "second".into(),
                        signature: SignatureId(7),
                    },
                    Vec::new(),
                    None,
                    jai_base::Inlining::Automatic,
                )
                .unwrap();
            direct.insert(
                ExecutableInstructionSite::new(key(slot), InstId(1)),
                DirectCallTarget::Body(key(1)),
            );
        }
        builder
            .set_terminator(entry, Terminator::Return { values: results }, None)
            .unwrap();
        functions.insert(key(slot), builder.finish().unwrap());
        names.insert(key(slot), name.to_owned());
    }
    for (slot, name, external, variadic, tail) in [
        (6, "external_forward", "external_value", false, false),
        (7, "variadic_fixed", "external_fixed", true, false),
        (8, "variadic_tail", "external_tail", true, true),
    ] {
        let mut builder = FunctionBuilder::new(SignatureId(7), signature.clone());
        builder.set_runtime(true);
        let external_signature = ExecutableSignature {
            calling_convention: ExecutableCallingConvention::C,
            parameters: if variadic { vec![s32] } else { vec![] },
            variadic,
            ..signature.clone()
        };
        builder.register_signature(SignatureId(8), external_signature);
        let entry = builder.create_block();
        let mut arguments = Vec::new();
        if variadic {
            arguments.push(
                builder
                    .append_constant(entry, s32, seventeen, None)
                    .unwrap(),
            );
        }
        if tail {
            arguments.push(
                builder
                    .append_constant(entry, s32, twenty_nine, None)
                    .unwrap(),
            );
        }
        let instruction = InstId(arguments.len() as u32);
        let results = builder
            .append_call(
                entry,
                Callee::Direct {
                    symbol: external.into(),
                    signature: SignatureId(8),
                },
                arguments,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        direct.insert(
            ExecutableInstructionSite::new(key(slot), instruction),
            DirectCallTarget::External,
        );
        builder
            .set_terminator(entry, Terminator::Return { values: results }, None)
            .unwrap();
        functions.insert(key(slot), builder.finish().unwrap());
        names.insert(key(slot), name.to_owned());
    }
    let mut builder = FunctionBuilder::new(SignatureId(9), ExecutableSignature {
        parameters: vec![pointer],
        ..signature.clone()
    });
    builder.set_runtime(true);
    builder.register_signature(SignatureId(8), ExecutableSignature {
        calling_convention: ExecutableCallingConvention::C,
        ..signature
    });
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let results = builder
        .append_call(
            entry,
            Callee::Indirect {
                value,
                signature: SignatureId(8),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: results }, None)
        .unwrap();
    functions.insert(key(9), builder.finish().unwrap());
    names.insert(key(9), "dynamic_forward".into());
    let execution_owner = jai_semantic_model::MetadataOwnerId(1);
    let image = jai_jir::FrozenSemanticImage::from_functions(
        stores.snapshot(),
        TargetSpec::of(target),
        execution_owner,
        std::iter::empty(),
        std::iter::empty(),
        functions.values(),
    )
    .unwrap();
    let graph = jai_jir::ExecutableGraph::new(
        functions,
        direct,
        references,
        BTreeSet::from([key(0), key(1)]),
    )
    .unwrap();
    use jai_semantic_model::{
        NativeCompilerGlobal, NativeDataFlags, NativeDataPlacement, NativeSection,
    };
    let mode = NativeSection::ZeroFill(NativeDataFlags::Writable);
    let zeroes = sections
        .iter()
        .enumerate()
        .map(|(index, name)| {
            (format!("cgu_zero_{index}"), NativeCompilerGlobal {
                source: None,
                logical_size: 33,
                alignment: 16,
                bytes: Vec::new(),
                relocations: Vec::new(),
                placement: NativeDataPlacement::Segment {
                    name: (*name).into(),
                    section: mode,
                },
            })
        })
        .collect();
    let body_order = names.keys().rev().cloned().collect();
    let native_inputs = jai_jir::NativeEmissionInputs::new(
        None,
        zeroes,
        names,
        body_order,
        vec![
            jai_jir::NativeProcedureExport {
                body: key(0),
                exported_symbol: "export_first".into(),
            },
            jai_jir::NativeProcedureExport {
                body: key(1),
                exported_symbol: "export_second".into(),
            },
        ],
        BTreeMap::new(),
        jai_semantic_model::OutputProjectionBuilder::new(&jai_semantic_model::FrozenTarget::of(
            target,
        ))
        .finish(),
    )
    .with_compiler_sections(sections.iter().map(|name| ((*name).into(), mode)).collect());
    jai_jir::CertifiedJirProgram::seal(
        graph,
        image,
        root(key(0)),
        jai_jir::JirCertificationIdentity {
            universe,
            target: TargetSpec::of(target),
            execution_owner,
        },
        JirCapabilitySet::llvm(),
        Some(native_inputs),
    )
    .unwrap()
}

fn value_program(stores: &jai_semantic_model::SemanticStoreOwner) -> jai_jir::CertifiedJirProgram {
    value_fixture(stores, |entry| JirRootKind::Program { entry }, None, &[])
}

fn program_entry(program: &jai_jir::CertifiedJirProgram) -> &jai_jir::ExecutableBodyKey {
    match program.root_kind() {
        jai_jir::JirRootKind::Program { entry } => entry,
        jai_jir::JirRootKind::Artifact => unreachable!("value fixture is a Program"),
    }
}

#[test]
fn certified_llvm_emission_rejects_another_program_with_the_same_body_keys() {
    jai_base::run_on_compiler_stack(|| {
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        let first = value_program(&stores);
        let second = value_program(&stores);
        let entry = program_entry(&first).clone();
        assert_eq!(
            first.root_kind(),
            second.root_kind(),
            "same source request should retain its exact selected entry"
        );
        let image = first.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_frozen_image(image);
        let rows = [("entry", second.certified_function(&entry).unwrap())];
        let environment = TypedConstantEnvironment::from_frozen(image);
        assert!(matches!(
            emitter.emit_module_with_typed_environment_impl(
                ModuleFunctions::Certified { program: &first, functions: &rows, debug: None },
                Some(&environment),
            ),
            Err(CodegenError::InvalidFunction(message))
                if message == "emitted function does not belong to this module's certified program"
        ));
    });
}

#[test]
fn certified_llvm_emission_executes_distinct_same_signature_bodies_and_call_forms() {
    jai_base::run_on_compiler_stack(|| {
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        // The C harness is independently linked and calls the artifact's
        // wire symbols directly, in addition to the explicit Jai aliases.
        let program = value_fixture_with_inline(
            &stores,
            |_| JirRootKind::Artifact,
            None,
            &[],
            false,
            jai_semantic_model::Target::HOST,
        );
        let image = program.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_program_exports([("first".into(), "standalone_first".into())]);
        let ir = emitter
            .certified_fixture(&program, &Default::default())
            .unwrap();
        let definitions = ir
            .lines()
            .filter(|line| line.starts_with("define "))
            .collect::<Vec<_>>();
        let dynamic = definitions
            .iter()
            .position(|line| line.contains("@dynamic_forward("))
            .unwrap();
        let first = definitions
            .iter()
            .position(|line| line.contains("@first("))
            .unwrap();
        assert!(
            dynamic < first,
            "LLVM follows the certified selection order"
        );
        let storage = if target.physical() == jai_semantic_model::Target::WindowsX64 {
            "dllexport "
        } else {
            ""
        };
        assert_eq!(
            ir.lines()
                .filter(|line| line.contains(" alias "))
                .collect::<Vec<_>>(),
            [
                format!("@export_first = {storage}alias void (ptr), ptr @first"),
                format!("@export_second = {storage}alias void (ptr), ptr @second"),
            ],
            "alias order is independent of certified body order",
        );
        crate::tests::sysv_aggregate_abi::assert_c_checks(
            &ir,
            r#"
#include <stdarg.h>
#include <stdint.h>
#define SCALAR_WIRE(name) \
    extern void name(int32_t *); \
    static int32_t wire_##name(void) { int32_t out = -991; name(&out); return out; }
SCALAR_WIRE(first)
SCALAR_WIRE(second)
SCALAR_WIRE(direct_first)
SCALAR_WIRE(direct_second)
SCALAR_WIRE(indirect_first)
SCALAR_WIRE(indirect_second)
SCALAR_WIRE(export_first)
SCALAR_WIRE(export_second)
SCALAR_WIRE(external_forward)
SCALAR_WIRE(variadic_fixed)
SCALAR_WIRE(variadic_tail)
extern void dynamic_forward(int (*callback)(void), int32_t *);
static int32_t wire_dynamic_forward(int (*callback)(void)) {
    int32_t out = -997;
    dynamic_forward(callback, &out);
    return out;
}
int external_value(void) { return 41; }
int external_fixed(int value, ...) { return value; }
int external_tail(int value, ...) {
    va_list ap;
    va_start(ap, value);
    int tail = va_arg(ap, int);
    va_end(ap);
    return tail;
}
"#,
            &[
                "wire_first() == 17",
                "wire_second() == 29",
                "wire_direct_first() == 17",
                "wire_direct_second() == 29",
                "wire_indirect_first() == 17",
                "wire_indirect_second() == 29",
                "wire_export_first() == 17",
                "wire_export_second() == 29",
                "wire_external_forward() == 41",
                "wire_dynamic_forward(external_value) == 41",
                "wire_variadic_fixed() == 17",
                "wire_variadic_tail() == 29",
            ],
        );
        emitter.emit_executable_graph(&program).unwrap();
        // The public standalone operation keeps its own admission mode on a reused emitter.
        let key = |slot| {
            test_body_key(
                stores.universe_id(),
                slot,
                jai_jir::ExecutableStage::Runtime,
            )
        };
        let standalone = emitter
            .emit_module(&[
                ("first", program.graph().function(&key(0)).unwrap()),
                ("second", program.graph().function(&key(1)).unwrap()),
            ])
            .unwrap();
        assert!(standalone.contains("@standalone_first ="), "{standalone}");
        assert!(!standalone.contains("@export_first"), "{standalone}");
        assert!(!standalone.contains("@export_second"), "{standalone}");
        assert!(
            standalone.contains("store i32 17, ptr %0, align 4"),
            "{standalone}"
        );
    });
}

#[test]
fn certified_llvm_emission_keeps_missing_plan_and_edge_errors() {
    jai_base::run_on_compiler_stack(|| {
        let ctfe = sealed_scalar_program(jai_jir::ExecutableStage::CompileTime);
        let image = ctfe.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let body = LlvmEmissionFunction::Certified(
            ctfe.certified_function(ctfe.runnable().unwrap().entry())
                .unwrap(),
        );
        assert!(matches!(
            emitter.abi_plan_for_function(&body),
            Err(CodegenError::InvalidFunction(message)) if message.contains("has no ABI plan")
        ));
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        let program = value_program(&stores);
        let entry = program_entry(&program).clone();
        let image = program.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let caller = program
            .certified_functions()
            .find(|view| {
                matches!(
                    view.function()
                        .instructions
                        .first()
                        .map(|instruction| &instruction.kind),
                    Some(InstructionKind::Call {
                        callee: Callee::Direct { .. },
                        ..
                    })
                )
            })
            .unwrap();
        let InstructionKind::Call { callee, .. } = &caller.function().instructions[0].kind else {
            unreachable!()
        };
        let signature = &caller.function().signatures[&SignatureId(7)];
        let body = LlvmEmissionFunction::Certified(caller);
        assert!(matches!(
            emitter.abi_call_plan(&body, InstId(999), callee, signature, &[]),
            Err(CodegenError::InvalidFunction(message)) if message.contains("has no graph target")
        ));
        assert!(
            program
                .certified_function(&test_body_key(
                    entry.universe,
                    999,
                    jai_jir::ExecutableStage::Runtime,
                ))
                .is_none()
        );
        assert!(body.validate_owner(None).is_err());
        let standalone = LlvmEmissionFunction::Standalone(
            TypedConstantEnvironment::from_frozen(image)
                .validate_function(caller.function())
                .unwrap(),
        );
        assert!(standalone.validate_owner(Some(&program)).is_err());
    });
}

#[test]
fn parallel_program_has_one_data_owner_and_co_located_aliases() {
    jai_base::run_on_compiler_stack(|| {
        use object::{Object, ObjectSymbol};
        let debug = crate::tests::debug_info::retained_debug_source(
            FileId(249),
            "cgu.jai",
            b"p :: () -> s32 { return 17; }\n",
            jai_base::TextRange::new(0, 1),
        );
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        let program = value_fixture(
            &stores,
            |entry| JirRootKind::Program { entry },
            Some(&debug),
            &[],
        );
        let image = program.image();
        let target = FrozenTarget::with_layout(*image.target());
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_debug_info(true)
        .with_debug_documents([DebugSourceDocument {
            source: std::sync::Arc::clone(debug.source()),
            path: "cgu.jai".into(),
        }])
        .unwrap();
        let split = CguOptions {
            jobs: 4,
            min_functions: 0,
            ..CguOptions::default()
        };
        let options = LlvmCodegenOptions::default();
        let toolchain = required_toolchain();
        let objects = toolchain
            .compile_certified_program_cgus(&mut emitter, &program, &options, split)
            .unwrap();
        assert_eq!(objects.objects.len(), 4);
        assert!(objects.snapshot_requirements.is_empty());
        let mut definitions = BTreeMap::new();
        let mut references = Vec::new();
        for (index, bytes) in objects.objects.iter().enumerate() {
            let object = object::File::parse(bytes.as_slice()).unwrap();
            if index == 0 {
                assert!(object.section_by_name(".debug_info").is_some());
                assert!(object.symbols().any(|symbol| symbol.is_definition()
                    && symbol.kind() == object::SymbolKind::Text
                    && !symbol.is_local()));
            }
            for symbol in object.symbols() {
                let Ok(name) = symbol.name() else { continue };
                if symbol.is_definition() && !symbol.is_local() {
                    assert!(
                        definitions.insert(name.to_owned(), index).is_none(),
                        "duplicate {name}"
                    );
                } else if symbol.is_undefined() {
                    references.push((name.to_owned(), index));
                }
            }
        }
        assert_eq!(definitions["cgu_shared_counter"], 0);
        assert!(
            references
                .iter()
                .any(|(name, index)| name == "cgu_shared_counter" && *index != 0)
        );
        assert_eq!(definitions["first"], definitions["export_first"]);
        assert_eq!(definitions["second"], definitions["export_second"]);
        assert!(
            references
                .iter()
                .any(|(name, index)| matches!(name.as_str(), "first" | "second")
                    && definitions[name] != *index)
        );
        let debug = jai_jir::PreparedNativeDebug::new(&program, false).unwrap();
        let mut counters = jai_base::BuildCounters::default();
        let again = counters
            .with_active(|| {
                toolchain.compile_certified_program_cgus_with_debug(
                    &mut emitter,
                    &program,
                    &options,
                    split,
                    Some(&debug),
                )
            })
            .unwrap();
        use jai_base::BuildCounter;
        let count = |counters: &jai_base::BuildCounters, event| {
            counters
                .buckets()
                .iter()
                .map(|bucket| bucket.values.get(event))
                .sum::<u64>()
        };
        assert_eq!(count(&counters, BuildCounter::LlvmParsePhases), 0);
        assert_eq!(count(&counters, BuildCounter::LlvmTextBytes), 0);
        assert_eq!(count(&counters, BuildCounter::LlvmObjectPhases), 4);
        let mut counters = jai_base::BuildCounters::default();
        let single = counters
            .with_active(|| {
                toolchain.compile_certified_program_cgus_with_debug(
                    &mut emitter,
                    &program,
                    &options,
                    CguOptions { jobs: 1, ..split },
                    Some(&debug),
                )
            })
            .unwrap();
        assert_eq!(single.objects.len(), 1);
        assert_eq!(count(&counters, BuildCounter::LlvmParsePhases), 0);
        assert_eq!(count(&counters, BuildCounter::LlvmTextBytes), 0);
        assert_eq!(count(&counters, BuildCounter::LlvmObjectPhases), 1);
        assert_eq!(objects.objects, again.objects);
    });
}

#[test]
fn split_inline_calls_honor_overrides_and_keep_one_export_owner() {
    use object::{Object, ObjectSymbol};
    jai_base::run_on_compiler_stack(|| {
        let stores = jai_semantic_model::SemanticStoreOwner::new();
        let program = value_fixture_with_inline(
            &stores,
            |_| JirRootKind::Artifact,
            None,
            &[],
            true,
            jai_semantic_model::Target::LinuxX64,
        );
        let image = program.image();
        let target = FrozenTarget::with_layout(*image.target());
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        // One object per body so each call starts across a unit boundary.
        let split = CguOptions {
            jobs: program.graph().functions().count() + 1,
            min_functions: 0,
            ..Default::default()
        };
        let toolchain = required_toolchain();
        for disable_inlining in [false, true] {
            let options = LlvmCodegenOptions {
                passes: crate::PassOptions {
                    disable_inlining,
                    verify_each: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            let objects = toolchain
                .compile_certified_program_cgus(&mut emitter, &program, &options, split)
                .unwrap();
            assert_eq!(objects.objects.len(), split.jobs);
            let mut owners = BTreeMap::new();
            let mut references = BTreeSet::new();
            for (unit, bytes) in objects.objects.iter().enumerate() {
                let file = object::File::parse(bytes.as_slice()).unwrap();
                for symbol in file.symbols() {
                    let name = symbol.name().unwrap();
                    if symbol.is_definition() && !symbol.is_local() {
                        assert!(owners.insert(name, unit).is_none(), "duplicate {name}");
                    } else if symbol.is_undefined() {
                        references.insert((unit, name));
                    }
                }
            }
            for (callee, alias) in [("first", "export_first"), ("second", "export_second")] {
                assert_eq!(owners[callee], owners[alias]);
            }
            assert!(!references.contains(&(owners["direct_second"], "first")));
            for (caller, callee, keep) in [
                ("direct_first", "first", false),
                ("second", "first", false),
                ("direct_second", "second", false),
                ("indirect_first", "first", true),
                ("indirect_second", "second", false),
                ("constant_second", "second", false),
            ] {
                assert_ne!(owners[caller], owners[callee]);
                assert_eq!(
                    references.contains(&(owners[caller], callee)),
                    keep || disable_inlining,
                    "{caller} -> {callee}"
                );
            }
        }
    });
}
