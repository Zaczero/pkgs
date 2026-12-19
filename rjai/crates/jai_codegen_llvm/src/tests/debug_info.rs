use jai_base::TextRange;
use jai_jir::{
    BlockId, DebugExpansionKind, DebugInlineLocation, DebugScope, DebugScopeId, DebugScopeKind,
    DebugSourceLocation, DebugSourceOwner, DebugSourcePosition, DebugVariable,
    DebugVariableBinding, InstId, SignatureId, SourceMapEntry, SourceSpan, VerifyDebugEdge,
    VerifyErrorKind, VerifyLocation,
};
use jai_semantic_model::ConstId;

use super::*;

mod bindings;
mod fixture;
use fixture::DebugProgram;
mod stack_trace_entry;

pub(super) fn retained_debug_source(
    file: FileId,
    path: &str,
    bytes: &[u8],
    range: TextRange,
) -> jai_base::DiagnosticSourceSpan {
    let source = jai_base::SourceFile {
        id: file,
        path: path.into(),
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(1),
        source: std::sync::Arc::from(bytes),
        lines: jai_base::LineIndex::new(bytes),
        origin: None,
    };
    jai_base::DiagnosticSourceSpan::new(
        std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(
            test_owner(file).instance_fingerprint,
            source,
            &[],
        )),
        range,
    )
    .unwrap()
}

fn debug_source_context(
    file: FileId,
    path: &str,
    bytes: &[u8],
) -> std::sync::Arc<jai_base::SourceCoordinateContext> {
    let source = retained_debug_source(file, path, bytes, TextRange::new(0, bytes.len()));
    std::sync::Arc::new(
        jai_base::SourceAdmissionProjection::identity(
            std::sync::Arc::new(source.source().source.clone()),
            &source.source().parents,
        )
        .unwrap()
        .bind(test_owner(file))
        .unwrap(),
    )
}

fn raw_debug_function(scopes: Vec<DebugScope>) -> Function {
    let mut builder =
        FunctionBuilder::new(SignatureId(705), jai_semantic_model::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder.set_debug(true);
    builder
        .install_debug_scopes(scopes.into_iter().map(|scope| (None, scope)).collect())
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn verify_raw_debug_graph_before_both_views(function: &Function, expected: &[VerifyErrorKind]) {
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let mut admitted_errors = None;
    for debug_for in [false, true] {
        let error = LlvmModuleEmitter::new(&types, &constants, &target)
            .with_debug_info(true)
            .with_debug_for_expansions(debug_for)
            .emit_module(&[("malformed_debug", function)])
            .expect_err("malformed raw JIR must fail before debug projection");
        let CodegenError::JirVerification { errors, .. } = error else {
            panic!("unexpected raw JIR error before debug projection: {error:?}");
        };
        assert_eq!(
            errors
                .iter()
                .map(|error| error.kind.clone())
                .collect::<Vec<_>>(),
            expected,
            "debug_for={debug_for}"
        );
        if let Some(previous) = &admitted_errors {
            assert_eq!(
                previous, &errors,
                "projection mode changed admission errors"
            );
        } else {
            admitted_errors = Some(errors);
        }
    }
}

#[test]
fn raw_debug_owner_cycles_fail_before_either_projection_mode() {
    let signature = jai_semantic_model::ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(703), signature);
    let entry = builder.create_block();
    builder
        .install_debug_scopes(vec![
            (None, DebugScope {
                id: DebugScopeId(0),
                parent: None,
                location: DebugSourcePosition::buffer(
                    SourceSpan {
                        file: FileId(703),
                        range: TextRange::new(0, 1),
                    },
                    debug_source_context(FileId(703), "graph.jai", b"abcdef"),
                )
                .unwrap(),
                kind: DebugScopeKind::Expansion {
                    name: "first".into(),
                    kind: DebugExpansionKind::OrdinaryMacro,
                },
                owner: DebugSourceOwner::Authored,
                inlined_at: Vec::new(),
            }),
            (None, DebugScope {
                id: DebugScopeId(0),
                parent: None,
                location: DebugSourcePosition::buffer(
                    SourceSpan {
                        file: FileId(703),
                        range: TextRange::new(2, 3),
                    },
                    debug_source_context(FileId(703), "graph.jai", b"abcdef"),
                )
                .unwrap(),
                kind: DebugScopeKind::Expansion {
                    name: "second".into(),
                    kind: DebugExpansionKind::OrdinaryMacro,
                },
                owner: DebugSourceOwner::Authored,
                inlined_at: Vec::new(),
            }),
        ])
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.debug_scopes[0].owner = DebugSourceOwner::Expansion(DebugScopeId(1));
    function.debug_scopes[1].owner = DebugSourceOwner::Expansion(DebugScopeId(0));

    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    for debug_for in [false, true] {
        let error = LlvmModuleEmitter::new(&types, &constants, &target)
            .with_debug_info(true)
            .with_debug_for_expansions(debug_for)
            .emit_module(&[("cyclic_debug", &function)])
            .expect_err("malformed raw JIR must fail before debug projection");
        let CodegenError::JirVerification { errors, .. } = error else {
            panic!("unexpected error before debug verification: {error:?}");
        };
        assert!(errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::DebugScopeCycle {
                edge: VerifyDebugEdge::ScopeOwner,
                ..
            }
        )));
    }
}

#[test]
fn raw_debug_malformed_families_fail_before_both_projection_modes() {
    let expansion = |name: &str| DebugScopeKind::Expansion {
        name: name.into(),
        kind: DebugExpansionKind::OrdinaryMacro,
    };
    let scope = |kind| DebugScope {
        id: DebugScopeId(0),
        parent: None,
        location: DebugSourcePosition::buffer(
            SourceSpan {
                file: FileId(705),
                range: TextRange::new(0, 1),
            },
            debug_source_context(FileId(705), "graph.jai", b"abcdef"),
        )
        .unwrap(),
        kind,
        owner: DebugSourceOwner::Authored,
        inlined_at: Vec::new(),
    };

    let mut duplicate = raw_debug_function(vec![
        scope(DebugScopeKind::Lexical),
        scope(DebugScopeKind::Lexical),
    ]);
    duplicate.debug_scopes[1].id = DebugScopeId(0);
    verify_raw_debug_graph_before_both_views(&duplicate, &[
        VerifyErrorKind::DebugScopeUnstableId {
            scope: DebugScopeId(0),
            expected: 1,
            actual: 0,
        },
        VerifyErrorKind::DebugScopeDuplicateId {
            scope: DebugScopeId(0),
        },
    ]);

    let mut wrong_kind = raw_debug_function(vec![scope(DebugScopeKind::Lexical)]);
    wrong_kind.debug_scopes[0].owner = DebugSourceOwner::Expansion(DebugScopeId(0));
    verify_raw_debug_graph_before_both_views(&wrong_kind, &[
        VerifyErrorKind::DebugScopeOwnerWrongKind {
            source: Some(DebugScopeId(0)),
            edge: VerifyDebugEdge::ScopeOwner,
            target: DebugScopeId(0),
            location: VerifyLocation::Function,
        },
    ]);

    let mut references = raw_debug_function(vec![scope(DebugScopeKind::Lexical)]);
    let source = DebugSourcePosition::buffer(
        SourceSpan {
            file: FileId(706),
            range: TextRange::new(2, 5),
        },
        debug_source_context(FileId(706), "graph.jai", b"abcdef"),
    )
    .unwrap();
    references.debug_scopes[0]
        .inlined_at
        .push(DebugInlineLocation {
            position: source.clone(),
            scope: Some(DebugScopeId(91)),
            owner: DebugSourceOwner::Expansion(DebugScopeId(92)),
        });
    references.source_map.push(SourceMapEntry {
        instruction: InstId(9),
        span: source.span(),
        location: DebugSourceLocation {
            position: source.clone(),
            scope: Some(DebugScopeId(93)),
            owner: DebugSourceOwner::Expansion(DebugScopeId(94)),
        },
    });
    references.blocks[0]
        .terminator_metadata_mut()
        .debug_location = Some(DebugSourceLocation {
        position: source.clone(),
        scope: Some(DebugScopeId(95)),
        owner: DebugSourceOwner::Expansion(DebugScopeId(96)),
    });
    references.debug_variables.push(DebugVariable {
        name: "local".into(),
        ty: TypeId(0),
        declared_at: source,
        scope: Some(DebugScopeId(97)),
        owner: DebugSourceOwner::Expansion(DebugScopeId(98)),
        binding: DebugVariableBinding::Constant {
            constant: ConstId::Interned(0),
        },
    });
    verify_raw_debug_graph_before_both_views(&references, &[
        VerifyErrorKind::DebugScopeMissingReference {
            source: Some(DebugScopeId(0)),
            edge: VerifyDebugEdge::InlineOriginScope,
            target: DebugScopeId(91),
            location: VerifyLocation::Function,
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: Some(DebugScopeId(0)),
            edge: VerifyDebugEdge::InlineOriginOwner,
            target: DebugScopeId(92),
            location: VerifyLocation::Function,
        },
        VerifyErrorKind::DebugSourceMapMissingInstruction {
            instruction: InstId(9),
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::SourceMapScope,
            target: DebugScopeId(93),
            location: VerifyLocation::Instruction(InstId(9)),
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::SourceMapOwner,
            target: DebugScopeId(94),
            location: VerifyLocation::Instruction(InstId(9)),
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::TerminatorScope,
            target: DebugScopeId(95),
            location: VerifyLocation::Block(BlockId(0)),
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::TerminatorOwner,
            target: DebugScopeId(96),
            location: VerifyLocation::Block(BlockId(0)),
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::VariableScope,
            target: DebugScopeId(97),
            location: VerifyLocation::Function,
        },
        VerifyErrorKind::DebugScopeMissingReference {
            source: None,
            edge: VerifyDebugEdge::VariableOwner,
            target: DebugScopeId(98),
            location: VerifyLocation::Function,
        },
    ]);

    let mut lexical_cycle = raw_debug_function(vec![
        scope(DebugScopeKind::Lexical),
        scope(DebugScopeKind::Lexical),
    ]);
    lexical_cycle.debug_scopes[0].parent = Some(DebugScopeId(1));
    lexical_cycle.debug_scopes[1].parent = Some(DebugScopeId(0));
    verify_raw_debug_graph_before_both_views(&lexical_cycle, &[VerifyErrorKind::DebugScopeCycle {
        scope: DebugScopeId(1),
        edge: VerifyDebugEdge::LexicalParent,
        location: VerifyLocation::Function,
    }]);

    let mut owner_cycle =
        raw_debug_function(vec![scope(expansion("outer")), scope(expansion("inner"))]);
    owner_cycle.debug_scopes[0].owner = DebugSourceOwner::Expansion(DebugScopeId(1));
    owner_cycle.debug_scopes[1].owner = DebugSourceOwner::Expansion(DebugScopeId(0));
    verify_raw_debug_graph_before_both_views(&owner_cycle, &[VerifyErrorKind::DebugScopeCycle {
        scope: DebugScopeId(1),
        edge: VerifyDebugEdge::ScopeOwner,
        location: VerifyLocation::Function,
    }]);
}

#[test]
fn original_source_debug_ranges_still_reject_out_of_bounds_positions() {
    let mut builder =
        FunctionBuilder::new(SignatureId(704), jai_semantic_model::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .install_debug_scopes(vec![(None, DebugScope {
            id: DebugScopeId(0),
            parent: None,
            location: DebugSourcePosition::Buffer {
                span: SourceSpan {
                    file: FileId(704),
                    range: TextRange::new(10, 11),
                },
                context: debug_source_context(FileId(704), "short.jai", b"abc"),
            },
            kind: DebugScopeKind::Lexical,
            owner: DebugSourceOwner::Authored,
            inlined_at: Vec::new(),
        })])
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let aggregates = AggregateStore::new();
    let error = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_debug_info(true)
        .with_debug_documents([jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(FileId(704), "short.jai", b"abc").origin(),
            ),
            path: "short.jai".into(),
        }])
        .unwrap()
        .emit_module(&[("range_probe", &function)])
        .expect_err("out-of-bounds original debug ranges remain invalid");
    assert!(
        matches!(
            &error,
            CodegenError::InvalidFunction(message) if message.contains("invalid owned debug coordinates")
        ),
        "{error:?}"
    );
}

#[test]
fn optimized_objects_preserve_debug_names_in_the_selected_format() {
    use jai_semantic_model::Target;

    let source = retained_debug_source(FileId(255), "nested.jai", b"child", TextRange::new(0, 5));
    let document = DebugSourceDocument {
        source: source.source().clone(),
        path: "source folder/nested.jai".into(),
    };
    let position = DebugSourcePosition::source(source);
    let mut builder = fixture::void_builder();
    builder.set_debug_name("Outer.child");
    builder.set_debug_definition(position.clone());
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    let location = DebugSourceLocation {
        position,
        scope: None,
        owner: DebugSourceOwner::Authored,
    };
    function.blocks[entry.0 as usize]
        .terminator_metadata_mut()
        .debug_location = Some(location);
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let options = LlvmCodegenOptions {
        optimization_level: CodeGenLevel::Default,
        ..Default::default()
    };
    for (target, explicit, dwarf_version) in [
        (Target::WindowsX64, None, None),
        (Target::WindowsArm64, None, None),
        (Target::WindowsArm64, Some(DebugFormat::Dwarf), Some(5)),
        (Target::WindowsX64, Some(DebugFormat::Dwarf), Some(5)),
        (Target::MacosX64, None, Some(4)),
        (Target::MacosArm64, None, Some(4)),
        (Target::LinuxX64, None, Some(5)),
    ] {
        let frozen = FrozenTarget::of(target);
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &frozen)
                .with_debug_info(true)
                .with_optimization(&options)
                .with_debug_documents([document.clone()])
                .unwrap();
        let emitter = match explicit {
            Some(format) => emitter.with_debug_format(Some(format)).unwrap(),
            None => emitter,
        };
        let fixture = emitter
            .object_fixture(&[("link_symbol", &function)], &options)
            .unwrap();
        let object = object::File::parse(fixture.object.as_slice()).unwrap();
        let codeview = object.section_by_name(".debug$S");
        let dwarf = object.section_by_name(".debug_info");
        let names = if let Some(version) = dwarf_version {
            assert!(!fixture.ir.contains(r#"!"CodeView""#), "{fixture}");
            assert!(object.section_by_name(".debug$T").is_none());
            if let Some(section) = codeview {
                // LLVM can emit COFF object/compiler provenance even for
                // DWARF. Reject all other CodeView records and subsections.
                assert_eq!(target.os(), jai_semantic_model::TargetOs::Windows);
                let bytes = section.data().unwrap();
                assert_eq!(&bytes[..4], &4_u32.to_le_bytes()); // C13
                assert_eq!(&bytes[4..8], &0xF1_u32.to_le_bytes()); // Symbols
                let mut records = &bytes[12..];
                assert_eq!(
                    u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize,
                    records.len()
                );
                while !records.is_empty() {
                    let len = u16::from_le_bytes([records[0], records[1]]) as usize;
                    let kind = u16::from_le_bytes([records[2], records[3]]);
                    // S_OBJNAME, S_COMPILE3
                    assert!(
                        matches!(kind, 0x1101 | 0x113C),
                        "unexpected CodeView symbol {kind:#x}"
                    );
                    records = &records[2 + len..];
                }
            }
            let info = dwarf.unwrap().data().unwrap();
            assert_eq!(
                u16::from_le_bytes([info[4], info[5]]),
                version,
                "{target:?}"
            );
            assert!(object.section_by_name(".debug_line").is_some());
            object.section_by_name(".debug_str").unwrap()
        } else {
            assert!(dwarf.is_none(), "{target:?}: unexpected DWARF");
            assert!(object.section_by_name(".debug$T").is_some());
            codeview.unwrap()
        };
        let name = b"Outer.child";
        assert!(
            names.data().unwrap().windows(name.len()).any(|w| w == name),
            "{target:?}: {fixture}"
        );
    }
}

#[test]
fn codeview_is_rejected_before_lowering_on_non_windows_targets() {
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let result = LlvmModuleEmitter::new(&types, &constants, &target)
        .with_debug_format(Some(DebugFormat::CodeView));
    assert!(matches!(
        result,
        Err(CodegenError::UnsupportedOption { .. })
    ));
}

#[cfg(target_os = "linux")]
fn expected_loaded_llvm_producer() -> String {
    let (major, minor, patch) = jai_llvm::Llvm::load()
        .expect("load the configured LLVM library")
        .version();
    format!(
        "{} (using LLVM {major}.{minor}.{patch})",
        jai_base::compiler_build_description()
    )
}

#[test]
fn constant_only_procedure_retains_its_value_at_the_return_location() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#no_context helper :: () {\n    local_constant :: 19;\n    return;\n}\n";
        // A storage-free binding is a backend input, not a clean-lowering promise.
        let mut types = TypeInterner::new();
        let ty = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut constants = ConstantInterner::new();
        let constant = constants.intern(ConstantValue::Integer(19.into()));
        let start = source
            .windows(14)
            .position(|w| w == b"local_constant")
            .unwrap();
        let declaration = retained_debug_source(
            FileId(255),
            "constant-only.jai",
            source,
            TextRange::new(start, start + 14),
        );
        let document = jai_base::DebugSourceDocument {
            source: declaration.source().clone(),
            path: "/tmp/constant-only/main.jai".into(),
        };
        let mut builder = fixture::void_builder();
        builder.set_debug_name("helper");
        builder.set_debug_definition(DebugSourcePosition::source(declaration.clone()));
        let entry = builder.create_block();
        builder.add_debug_variable(DebugVariable {
            name: "local_constant".into(),
            ty,
            declared_at: DebugSourcePosition::source(declaration),
            scope: None,
            owner: DebugSourceOwner::Authored,
            binding: DebugVariableBinding::Constant { constant },
        });
        builder
            .set_terminator(entry, Terminator::Return { values: vec![] }, None)
            .unwrap();
        let mut function = builder.finish().unwrap();
        assert!(function.instructions.is_empty(), "{function:?}");
        let return_block = function
            .blocks
            .iter()
            .find(|block| matches!(block.terminator, Some(Terminator::Return { .. })))
            .expect("constant-only return block")
            .id;
        let constant = function
            .debug_variables
            .iter()
            .find(|variable| variable.name == "local_constant")
            .expect("constant debug binding");
        let constant_declaration = constant.declared_at.clone();
        let constant_scope = constant.scope;
        let selected_location = jai_jir::DebugSourceLocation {
            position: constant_declaration.clone(),
            scope: constant_scope,
            owner: jai_jir::DebugSourceOwner::Authored,
        };
        assert_eq!(
            &source[constant_declaration.span().range.start as usize
                ..constant_declaration.span().range.end as usize],
            b"local_constant"
        );
        function.blocks[return_block.0 as usize]
            .terminator_metadata_mut()
            .debug_location = Some(selected_location);

        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let aggregates = AggregateStore::new();
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_debug_info(true)
            .with_debug_documents([document.clone()])
            .unwrap()
            .emit_module(&[("helper", &function)])
            .unwrap();
        assert!(ir.contains("#dbg_value(i64 19"), "{ir}");
        assert!(
            ir.find("#dbg_value(i64 19").unwrap() < ir.find("ret void").unwrap(),
            "{ir}"
        );

        function.blocks[return_block.0 as usize]
            .terminator_metadata_mut()
            .debug_location = None;
        let suppressed_ir =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .with_debug_info(true)
                .with_debug_documents([document.clone()])
                .unwrap()
                .emit_module(&[("helper", &function)])
                .unwrap();
        assert!(
            !suppressed_ir.contains("#dbg_value(i64 19"),
            "constant-only suppressed return acquired a debug-availability site:\n{suppressed_ir}"
        );
    });
}

#[test]
fn ordinary_scalar_local_constants_preserve_published_values_across_casts() {
    check_scalar_constant_bindings(false, &[
        ("integer", "3"),
        ("integer_cast", "cast(s16) 3"),
        ("float", "2.5"),
        ("float32_cast", "cast(float32) 2.5"),
        ("float64_cast", "cast(float64) 2.5"),
        ("integer_to_float32", "cast(float32) 3"),
        ("integer_to_float64", "cast(float64) 3"),
        ("bool_identity", "cast(bool) true"),
        ("enum_cast", "cast(Direction) 1"),
        ("enum_member", "Direction.SOUTH"),
        ("pointer_null", "cast(*int) null"),
    ]);
}

#[test]
fn generic_scalar_local_constants_preserve_published_values_across_casts() {
    check_scalar_constant_bindings(true, &[
        ("integer", "3"),
        ("integer_cast", "cast(s16) 3"),
        ("float", "2.5"),
        ("float32_cast", "cast(float32) 2.5"),
        ("float64_cast", "cast(float64) 2.5"),
    ]);
}

fn check_scalar_constant_bindings(generic: bool, cases: &[(&str, &str)]) {
    jai_base::run_on_compiler_stack(|| {
        for (label, initializer) in cases {
            let parameter = if generic { "$T" } else { "int" };
            let result = if generic { "T" } else { "int" };
            let source = format!(
                "Direction :: enum {{ NORTH; SOUTH; }}\n\
                     #no_context helper :: (arg: {parameter}) -> {result} {{\n\
                     local_value :: {initializer};\n\
                     sink := local_value;\n\
                     return arg;\n\
                     }}\n\
                     #no_context main :: () -> int {{ return helper(cast(int) 1); }}\n"
            );
            let program = DebugProgram::new(source.as_bytes(), "main");

            // The initializer checked in the ordinary or specialized helper is
            // published as a JIR constant for the runtime use. Add the debug
            // binding explicitly: clean lowering does not yet attach that fact.
            let mut function = program.function("helper").clone();
            fixture::bind_constant_used_by(&program, &mut function, "local_value", "sink");
            let ir = program
                .emitter()
                .with_debug_documents([program.document("constant.jai")])
                .unwrap()
                .emit_module(&[("helper", &function)])
                .unwrap();
            assert!(
                ir.contains("!DILocalVariable(name: \"local_value\""),
                "{label}: {ir}"
            );
        }
    });
}

#[test]
fn local_constants_retain_published_values_without_storage_in_jir() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#no_context helper :: () -> s32 {\n local_constant :: 17;\n local_float :: cast(float32) 2.5;\n local_bool :: true;\n i := local_constant; f := local_float; b := local_bool;\n return 0;\n}\n";
        let program = DebugProgram::new(source, "helper");
        let mut function = program.function("helper").clone();
        for (name, sink) in [
            ("local_constant", "i"),
            ("local_float", "f"),
            ("local_bool", "b"),
        ] {
            fixture::bind_constant_used_by(&program, &mut function, name, sink);
        }
        let interners = program.image();

        let ir = program
            .emitter()
            .with_debug_documents([program.document("/tmp/local-constant/main.jai")])
            .unwrap()
            .emit_module(&[("helper", &function)])
            .expect("constant IR");
        for name in ["local_constant", "local_float", "local_bool"] {
            let binding = function
                .debug_variables
                .iter()
                .find(|binding| binding.name == name)
                .unwrap_or_else(|| {
                    panic!(
                        "missing {name} binding:\n{:#?}\n{ir}",
                        function.debug_variables
                    )
                });
            let jai_jir::DebugVariableBinding::Constant { constant } = binding.binding else {
                panic!("{name} acquired storage: {binding:?}");
            };
            assert!(interners.constants().get(constant).is_some(), "{binding:?}");
            assert!(
                ir.contains(&format!("!DILocalVariable(name: \"{name}\"")),
                "missing {name} in IR; bindings {:#?}\n{ir}",
                function.debug_variables
            );
        }
    });
}

#[test]
fn emits_valid_function_debug_metadata_from_source_spans() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(b"helper :: (parameter: s32) -> s32 { {\n    local: s32 = parameter + 1;\n    return local;\n} }\n", "helper");

        let function = program.function("helper");
        assert!(!function.source_map.is_empty());

        let debug_file = program.document("/tmp/debug-example/main.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("helper", function)]).unwrap();
        assert!(ir.contains("!llvm.dbg.cu = !{!0}"), "IR: {ir}");
        assert!(
            ir.contains("!DIFile(filename: \"/tmp/debug-example/main.jai\", directory: \"\")"),
            "IR: {ir}"
        );
        let function_definition = ir
            .lines()
            .find(|line| line.starts_with("define void @helper("))
            .expect("helper function definition");
        assert!(
            function_definition.contains("ptr noalias noundef writeonly")
                && function_definition.contains("!dbg !")
                && function_definition.ends_with(" {"),
            "function debug attachment is missing: {function_definition}"
        );
        let parameter = ir
            .lines()
            .find(|line| line.contains("!DILocalVariable(name: \"parameter\""))
            .expect("parameter debug variable");
        assert!(
            parameter.contains("arg: 1") && parameter.contains("line: 1"),
            "{parameter}"
        );
        let local = ir
            .lines()
            .find(|line| line.contains("!DILocalVariable(name: \"local\""))
            .expect("local debug variable");
        assert!(local.contains("line: 2"), "{local}");
        assert_eq!(ir.matches("@llvm.dbg.declare").count(), 0, "{ir}");
        assert_eq!(ir.matches("#dbg_value(").count(), 4, "{ir}");
        let local_id = local
            .split_once(" = ")
            .and_then(|(id, _)| id.strip_prefix('!'))
            .expect("local variable metadata id");
        let local_locations = ir
            .lines()
            .filter(|line| {
                line.contains("#dbg_value(")
                    && line.contains(&format!(", !{local_id},"))
                    && line.contains("DIExpression(DW_OP_deref)")
            })
            .collect::<Vec<_>>();
        assert_eq!(local_locations.len(), 1, "{ir}");
        assert!(
            local_locations[0].contains("#dbg_value(ptr %")
                && local_locations[0].contains("DIExpression(DW_OP_deref)"),
            "initialized local uses a range-tracked stack address: {}",
            local_locations[0]
        );
        let local_values = ir
            .lines()
            .filter(|line| {
                line.contains("#dbg_value(") && line.contains(&format!(", !{local_id},"))
            })
            .collect::<Vec<_>>();
        assert_eq!(local_values.len(), 2, "{ir}");
        assert!(
            local_values[0].contains("#dbg_value(ptr poison")
                && local_values[0].contains("DIExpression()"),
            "local has an unavailable location before initialization: {}",
            local_values[0]
        );
        assert!(!ir.contains("!DILocalVariable(name: \"v0\""), "IR: {ir}");
        assert!(!ir.contains("!DILocalVariable(name: \"p0\""), "IR: {ir}");
        assert!(ir.contains("!DISubprogram(name: \"helper\""), "IR: {ir}");
        assert!(ir.contains("!DILexicalBlock(scope: !"), "IR: {ir}");
    });
}

#[test]
fn debug_optimization_flags_follow_the_codegen_pipeline() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"helper :: (parameter: s32) -> s32 { return parameter; }\n";
        let program = DebugProgram::new(source, "helper");
        let function = program.function("helper");

        for (optimization_level, size_level, optimized) in [
            (0u8, 0u8, false),
            (1, 0, true),
            (2, 0, true),
            (3, 0, true),
            (0, 1, true),
            (0, 2, true),
        ] {
            let options = LlvmCodegenOptions {
                optimization_level: optimization_level.try_into().unwrap(),
                passes: crate::PassOptions {
                    size_optimization: size_level.try_into().unwrap(),
                    ..Default::default()
                },
                ..LlvmCodegenOptions::default()
            };
            let emitter = program
                .emitter()
                .with_optimization(&options)
                .with_debug_documents([program.document("/tmp/debug-example/main.jai")])
                .unwrap();
            let ir = emitter.emit_module(&[("helper", function)]).unwrap();
            let compile_unit = ir
                .lines()
                .find(|line| line.contains("!DICompileUnit("))
                .expect("compile unit");
            assert!(
                compile_unit.contains(&format!("isOptimized: {optimized},")),
                "O{optimization_level}, size {size_level}: {compile_unit}"
            );
            let subprograms = ir
                .lines()
                .filter(|line| line.contains("!DISubprogram("))
                .collect::<Vec<_>>();
            assert!(!subprograms.is_empty(), "{ir}");
            for subprogram in subprograms {
                assert_eq!(
                    subprogram.contains("DISPFlagOptimized"),
                    optimized,
                    "O{optimization_level}, size {size_level}: {subprogram}"
                );
            }
        }
    });
}

#[test]
fn debug_presentation_names_are_escaped_and_never_become_ir_identifiers() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"helper :: () -> s32 { return 1; }\n";
        let program = DebugProgram::new(source, "helper");
        let mut function = program.function("helper").clone();
        function.debug_name = Some("anonymous procedure at main.jai:7 \"quoted\" \\name\n".into());
        let debug_file = program.document("/tmp/presentation/main.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .emit_module(&[("__jai_lambda_0123456789abcdef", &function)])
            .unwrap();

        assert!(
            ir.contains("define void @__jai_lambda_0123456789abcdef")
                && ir.contains("ptr noalias noundef writeonly"),
            "IR identifier must remain the linker symbol with its Jai result slot: {ir}"
        );
        let subprogram = ir
            .lines()
            .find(|line| line.contains("!DISubprogram("))
            .expect("helper subprogram");
        assert!(
            subprogram.contains(
                "!DISubprogram(name: \"anonymous procedure at main.jai:7 \\22quoted\\22 \\\\name\\0A\""
            ),
            "debug metadata must use LLVM string escapes: {subprogram}"
        );
        // A hashed linker symbol is never a debugger-facing name, so the
        // subprogram carries no linkageName; the symbol stays the IR identifier.
        assert!(!subprogram.contains("linkageName"), "{subprogram}");
    });
}

#[test]
fn llvm_debug_break_is_a_source_mapped_nonterminating_instruction() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"llvm_trap :: () #intrinsic \"llvm.debugtrap\";\n\
foo :: () -> s32 {\n\
    llvm_trap();\n\
    return 7;\n\
}\n";
        let program = DebugProgram::new(source, "foo");

        let function = program.function("foo");
        let debug_file = program.document("/tmp/debug-break/source.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .emit_module(&[("foo", function)])
            .unwrap();
        let body = ir
            .split("define void @foo")
            .nth(1)
            .expect("foo LLVM function")
            .split("}\n")
            .next()
            .expect("foo LLVM body");
        let lines = body.lines().collect::<Vec<_>>();
        let debug_break = lines
            .iter()
            .position(|line| line.contains("call void @llvm.debugtrap()"))
            .expect("llvm.debugtrap call");
        let result_stored = lines
            .iter()
            .position(|line| line.contains("store i32 7, ptr %"))
            .expect("Jai result stored after debugger break");
        assert!(
            lines[debug_break].contains(", !dbg !"),
            "{}",
            lines[debug_break]
        );
        assert!(
            debug_break < result_stored
                && lines[debug_break + 1..result_stored]
                    .iter()
                    .all(|line| !line.trim_start().starts_with("unreachable")),
            "debugger break must resume into ordinary control flow:\n{body}"
        );
        assert!(
            ir.contains("!DILocation(line: 3,"),
            "source line missing:\n{ir}"
        );
    });
}

#[test]
fn codeview_disambiguates_private_storage_even_in_one_document() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::standalone(
            b"first: s32 = 3;\nsecond: s32 = 14;\nsame__a_1: s32 = 7;\nmain :: () -> s32 { return first + second + same__a_1; }\n",
            "main", false,
        );
        let image = program.image();
        let mut globals = program.debug_globals(&["first", "second", "same__a_1"]);
        // Two instances publish the same spelling against distinct storage.
        for global in &mut globals[..2] {
            global.name = "same".into();
        }
        let target = FrozenTarget::of(jai_semantic_model::Target::WindowsX64);
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_debug_info(true)
        .with_debug_documents([program.document("a.jai")])
        .unwrap()
        .with_data_image(program.data())
        .with_debug_globals(globals.clone());
        let fixture = emitter
            .object_fixture(&[], &LlvmCodegenOptions::default())
            .unwrap();
        let object = object::File::parse(fixture.object.as_slice()).unwrap();
        let names = object.section_by_name(".debug$S").unwrap().data().unwrap();
        for name in ["same__a_1", "same__a_2", "same__a_3"] {
            assert!(
                names
                    .split(|&b| b == 0)
                    .any(|s| s.ends_with(name.as_bytes())),
                "{fixture}"
            );
        }
        let authored = "!DIGlobalVariable(name: \"same\"";
        assert!(!fixture.ir.contains(authored), "{fixture}");
        let exported = emitter.with_global_exports([globals[0].symbol.clone()]);
        let ir = exported.emit_module(&[]).unwrap();
        assert_eq!(ir.matches(authored).count(), 1, "{ir}");
        let dwarf = exported
            .with_debug_format(Some(DebugFormat::Dwarf))
            .unwrap()
            .emit_module(&[])
            .unwrap();
        assert_eq!(dwarf.matches(authored).count(), 2, "{dwarf}");
    });
}

#[test]
fn emits_source_global_debug_metadata() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::standalone(
            b"global_value: s32 = 7;\nmain :: () -> s32 { return global_value; }\n",
            "main",
            false,
        );

        let image = program.data();
        let debug_globals = program.debug_globals(&["global_value"]);
        let debug_file = program.document("global.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .with_data_image(image)
            .with_debug_globals(debug_globals)
            .emit_module(&[])
            .unwrap();
        assert!(
            ir.contains("!DIGlobalVariable(name: \"global_value\""),
            "IR: {ir}"
        );
        assert!(ir.contains("globals: !"), "IR: {ir}");
        let variable = ir
            .lines()
            .find(|line| line.contains("!DIGlobalVariable(name: \"global_value\""))
            .expect("source global DIE");
        let variable_id = variable
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("global variable metadata ID");
        let expression = ir
            .lines()
            .find(|line| {
                line.contains(&format!("!DIGlobalVariableExpression(var: !{variable_id},"))
            })
            .expect("source global expression");
        let expression_id = expression
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("global expression metadata ID");
        assert!(
            ir.lines().any(|line| {
                line.starts_with('@')
                    && line.contains(" = hidden global <{")
                    && line.contains(&format!("!dbg !{expression_id}"))
            }),
            "source global has no valid LLVM debug attachment:\n{ir}"
        );
    });
}

#[test]
fn debug_global_declarations_do_not_create_external_storage() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let unresolved = types.intern(Type::Unknown { name: "T".into() });
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let context = debug_source_context(FileId(270), "globals.jai", b"first\nsecond\n");
    let doc = jai_base::DebugSourceDocument {
        source: std::sync::Arc::clone(context.origin()),
        path: "globals.jai".into(),
    };
    let position = |range| {
        DebugSourcePosition::buffer(
            SourceSpan {
                file: FileId(270),
                range,
            },
            context.clone(),
        )
        .unwrap()
    };
    let global = jai_jir::DebugGlobal {
        symbol: "external_slot".into(),
        name: "first".into(),
        ty: s32,
        declared_at: position(TextRange::new(0, 5)),
        is_definition: false,
    };
    let aggregates = AggregateStore::new();
    let emitter = || {
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_debug_info(true)
            .with_debug_documents([doc.clone()])
            .unwrap()
    };
    let ir = emitter()
        .with_debug_globals(vec![global.clone(), jai_jir::DebugGlobal {
            symbol: "generic_slot".into(),
            ty: unresolved,
            is_definition: true,
            ..global.clone()
        }])
        .emit_module(&[])
        .unwrap();
    assert!(
        !ir.contains("@external_slot") && !ir.contains("@.jai.debug.extern"),
        "{ir}"
    );
    assert!(!ir.contains("!DIGlobalVariable("), "{ir}");

    let definition = jai_jir::DebugGlobal {
        is_definition: true,
        ..global
    };
    let mut body = raw_debug_function(Vec::new());
    body.debug_globals.push(jai_jir::DebugGlobal {
        name: "second".into(),
        declared_at: position(TextRange::new(6, 12)),
        ..definition.clone()
    });
    let error = emitter()
        .with_debug_globals(vec![definition])
        .emit_module(&[("consumer", &body)])
        .unwrap_err();
    assert!(
        matches!(&error, CodegenError::InvalidFunction(text) if text.contains("conflicting definitions")),
        "{error:?}"
    );
}

#[test]
fn emits_named_builtin_loop_bindings_at_their_header_location() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"probe :: () {\n\
            values := s32.[4, 5];\n\
            for item, index: values {\n\
                item_copy := item;\n\
                index_copy := index;\n\
            }\n\
            for single: values {\n\
                single_copy := single;\n\
                implicit_index_copy := it_index;\n\
            }\n\
        return; }\n";
        let ir = bindings::loop_bindings(source, false);
        for name in ["item", "index", "single", "it_index"] {
            let variable = ir
                .lines()
                .find(|line| line.contains(&format!("!DILocalVariable(name: \"{name}\"")))
                .unwrap_or_else(|| panic!("missing `{name}` debug variable:\n{ir}"));
            let line = if matches!(name, "item" | "index") {
                3
            } else {
                7
            };
            assert!(variable.contains(&format!("line: {line},")), "{variable}");
        }
    });
}

#[test]
fn emits_custom_for_caller_bindings_with_their_source_names() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"List :: struct { value: int; }\n\
            looping :: (list: List, body: Code, flags: For_Flags) #expand {\n\
                `it := list;\n\
                `it_index := cast(int) flags;\n\
                #insert body;\n\
            }\n\
            probe :: () -> int {\n\
                list: List = .{ value = 7 };\n\
                answer := 0;\n\
                for :looping *=true, <=true item, index: list {\n\
                    answer += item.value + index;\n\
                }\n\
                return answer;\n\
            }\n";
        let ir = bindings::loop_bindings(source, true);
        let call_site_scopes = ir
            .lines()
            .filter(|line| line.contains("!DILexicalBlock(") && line.contains("line: 10,"))
            .collect::<Vec<_>>();
        assert!(
            !call_site_scopes.is_empty(),
            "custom-for caller scope was not projected to its source line:\n{ir}"
        );
        assert!(
            !ir.contains("!DISubprogram(name: \"looping\""),
            "custom-for implementation scope leaked into caller debug info:\n{ir}"
        );
        for name in ["item", "index"] {
            let variable = ir
                .lines()
                .find(|line| line.contains(&format!("!DILocalVariable(name: \"{name}\"")))
                .expect("custom-for binding has a debug variable");
            assert!(variable.contains("line: 10,"), "{variable}");
            let scope = variable
                .split("scope: ")
                .nth(1)
                .and_then(|scope| scope.split(',').next())
                .expect("custom-for binding has a lexical scope");
            assert!(
                call_site_scopes.iter().any(|line| {
                    line.starts_with(&format!("{scope} = distinct !DILexicalBlock("))
                }),
                "custom-for binding `{name}` is not in its caller-site lexical scope:\n{variable}\n{ir}"
            );
        }
        assert!(
            !ir.contains("!DILocalVariable(name: \"it\"")
                && !ir.contains("!DILocalVariable(name: \"it_index\""),
            "custom-for implementation names leaked into caller debug info:\n{ir}"
        );
    });
}

#[test]
fn lexical_scope_depth_and_location_count_vary_independently() {
    let position = |file, name, contents: &[u8]| {
        DebugSourcePosition::source(retained_debug_source(
            FileId(file),
            name,
            contents,
            TextRange::new(0, contents.len()),
        ))
    };
    let function_position = position(9975, "function.jai", b"function\n");
    let lexical_position = position(9976, "lexical.jai", b"lexical\n");
    let documents = [
        (9975, "function.jai", &b"function\n"[..]),
        (9976, "lexical.jai", &b"lexical\n"[..]),
    ]
    .map(|(file, path, contents)| jai_base::DebugSourceDocument {
        source: std::sync::Arc::clone(debug_source_context(FileId(file), path, contents).origin()),
        path: path.into(),
    });
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_debug_info(true)
        .with_debug_documents(documents)
        .unwrap();
    for (depth, uses) in [(2, 2), (128, 2), (2, 128), (128, 128)] {
        let mut builder = FunctionBuilder::new(
            jai_jir::SignatureId(9975),
            jai_semantic_model::ExecutableSignature {
                parameters: Vec::new(),
                returns: Vec::new(),
                calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            },
        );
        builder.set_debug(true);
        builder.set_debug_name("probe");
        builder.set_debug_definition(function_position.clone());
        builder
            .install_debug_scopes(
                (0..depth)
                    .map(|index| {
                        (None, DebugScope {
                            id: DebugScopeId(index),
                            // Put the leaf last (the old reverse lookup's worst case),
                            // with the rest of the chain in child-first order.
                            parent: match index {
                                i if i == depth - 1 => Some(DebugScopeId(0)),
                                i if i == depth - 2 => None,
                                i => Some(DebugScopeId(i + 1)),
                            },
                            location: lexical_position.clone(),
                            kind: DebugScopeKind::Lexical,
                            owner: DebugSourceOwner::Authored,
                            inlined_at: Vec::new(),
                        })
                    })
                    .collect(),
            )
            .unwrap();
        let block = builder.create_block();
        builder.set_debug_scope(Some(DebugScopeId(depth - 1)));
        for index in 0..uses {
            let position = if index % 2 == 0 {
                &lexical_position
            } else {
                &function_position
            };
            builder.append_debug_break(block, position.clone()).unwrap();
        }
        builder.set_debug_scope(None);
        builder
            .set_terminator(
                block,
                Terminator::Return { values: vec![] },
                Some(function_position.clone()),
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let ir = emitter.emit_module(&[("probe", &function)]).unwrap();
        let attachment = |line: &str| {
            line.split_once("!dbg !")
                .unwrap()
                .1
                .split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap()
                .parse::<u32>()
                .unwrap()
        };
        let subprogram = attachment(ir.lines().find(|line| line.starts_with("define ")).unwrap());
        let locations: Vec<_> = ir
            .lines()
            .filter(|line| line.contains("call void @llvm.debugtrap"))
            .map(attachment)
            .collect();
        let terminator = attachment(
            ir.lines()
                .find(|line| line.trim_start().starts_with("ret void"))
                .unwrap(),
        );
        let nodes: BTreeMap<u32, _> = ir
            .lines()
            .filter_map(|line| {
                let (id, node) = line.strip_prefix('!')?.split_once(" = ")?;
                Some((id.parse().ok()?, node))
            })
            .collect();
        let field = |node: &str, field| -> u32 {
            node.split_once(field)
                .unwrap()
                .1
                .split([',', ')'])
                .next()
                .unwrap()
                .parse()
                .unwrap()
        };
        let function_file = field(nodes[&subprogram], "file: !");
        assert!(nodes[&function_file].contains("filename: \"function.jai\""));
        assert_eq!(locations.len(), uses);
        let leaf = field(nodes[&locations[0]], "scope: !");
        let lexical_file = field(nodes[&leaf], "file: !");
        assert!(nodes[&lexical_file].contains("filename: \"lexical.jai\""));
        let mut scope = leaf;
        for _ in 0..depth {
            assert!(nodes[&scope].starts_with("distinct !DILexicalBlock("));
            assert_eq!(field(nodes[&scope], "file: !"), lexical_file);
            scope = field(nodes[&scope], "scope: !");
        }
        assert_eq!(scope, subprogram);
        for (instruction, &location) in locations.iter().enumerate() {
            let scope = field(nodes[&location], "scope: !");
            if instruction % 2 == 0 {
                assert_eq!(scope, leaf);
            } else {
                assert!(nodes[&scope].starts_with("!DILexicalBlockFile("));
                assert_eq!(field(nodes[&scope], "scope: !"), leaf);
                assert_eq!(field(nodes[&scope], "file: !"), function_file);
            }
        }
        assert_eq!(field(nodes[&terminator], "scope: !"), subprogram);
    }
}

#[test]
fn captured_inline_call_sites_keep_the_emitted_function_as_their_outer_owner() {
    jai_base::run_on_compiler_stack(|| {
        let source =
            b"main :: () -> s32 #no_context { {\n    value: s32 = 13;\n    return value + 9;\n} }\n";
        let program = DebugProgram::new(source, "main");
        let function = program.function("main");
        let caller_scope = function.debug_scopes.first().unwrap().id;
        let expansion_scope = jai_jir::DebugScopeId(
            function
                .debug_scopes
                .iter()
                .map(|scope| scope.id.0)
                .max()
                .unwrap()
                + 1,
        );
        let captured_scope = jai_jir::DebugScopeId(expansion_scope.0 + 1);
        let span = function.source_map.last().unwrap().span;
        for terminal_scope in [caller_scope, captured_scope] {
            let mut function = function.clone();
            function.debug_scopes.push(jai_jir::DebugScope {
                id: expansion_scope,
                parent: Some(caller_scope),
                location: jai_jir::DebugSourcePosition::buffer(span, program.buffer_context())
                    .unwrap(),
                kind: jai_jir::DebugScopeKind::Expansion {
                    name: "captured_expansion".into(),
                    kind: jai_jir::DebugExpansionKind::OrdinaryMacro,
                },
                owner: jai_jir::DebugSourceOwner::Authored,
                inlined_at: vec![jai_jir::DebugInlineLocation {
                    position: jai_jir::DebugSourcePosition::buffer(span, program.buffer_context())
                        .unwrap(),
                    scope: Some(terminal_scope),
                    owner: jai_jir::DebugSourceOwner::Authored,
                }],
            });
            function.debug_scopes.push(jai_jir::DebugScope {
                id: captured_scope,
                parent: Some(expansion_scope),
                location: jai_jir::DebugSourcePosition::buffer(span, program.buffer_context())
                    .unwrap(),
                kind: jai_jir::DebugScopeKind::Lexical,
                owner: jai_jir::DebugSourceOwner::Authored,
                inlined_at: Vec::new(),
            });
            for entry in &mut function.source_map {
                entry.location.scope = Some(expansion_scope);
            }

            let ir = program
                .emitter()
                .with_debug_documents([program.document("captured-callsite.jai")])
                .unwrap()
                .emit_module(&[("main", &function)])
                .unwrap();
            assert!(ir.contains("!DISubprogram(name: \"captured_expansion\""));
        }
    });
}

#[test]
fn emits_debug_metadata_for_no_reset_data_image_globals() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#no_reset before: s32 = 17;\n\
            #no_reset kept: s32 = 42;\n\
            main :: () -> s32 { return kept; }\n";
        let program = DebugProgram::standalone(source, "main", false);

        let image = program.data();
        let debug_globals = program.debug_globals(&["before", "kept"]);
        let symbol = debug_globals
            .iter()
            .find(|global| global.name == "kept")
            .map(|global| global.symbol.clone())
            .expect("no-reset global has a semantic debug binding");
        let debug_file = program.document("persistent.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .with_data_image(image)
            .with_debug_globals(debug_globals)
            .emit_module(&[])
            .unwrap();
        let variable = ir
            .lines()
            .find(|line| line.contains("!DIGlobalVariable(name: \"kept\""))
            .expect("no-reset global debug variable");
        assert!(
            image.roots.iter().any(|root| root.symbol == symbol),
            "debug global {symbol} is not a data-image root:\n{ir}"
        );
        let root = image
            .roots
            .iter()
            .find(|root| root.symbol == symbol)
            .expect("kept data-image root");
        assert!(ir.contains(" = hidden global <{"), "IR: {ir}");
        let variable_id = variable
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("global variable metadata ID");
        let expression = ir
            .lines()
            .find(|line| {
                line.contains(&format!("!DIGlobalVariableExpression(var: !{variable_id},"))
            })
            .expect("data-image root debug expression");
        assert!(
            expression.contains(&format!("DW_OP_plus_uconst, {}", root.offset)),
            "{expression}"
        );
        let expression_id = expression
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("global expression metadata ID");
        assert!(
            ir.lines().any(|line| {
                line.starts_with("@__jai_image_")
                    && line.contains(" = hidden global <{")
                    && line.contains(&format!("!dbg !{expression_id}"))
            }),
            "data-image storage does not reference its global expression:\n{ir}"
        );
        assert!(ir.contains("globals: !"), "IR: {ir}");
    });
}

#[test]
fn debug_info_parser_rejects_invalid_local_types() {
    let invalid = r#"
define void @invalid() !dbg !5 {
entry:
  call void @llvm.dbg.value(metadata i32 1, metadata !7, metadata !DIExpression()), !dbg !6
  ret void, !dbg !6
}
declare void @llvm.dbg.value(metadata, metadata, metadata)

!llvm.dbg.cu = !{!0}
!llvm.module.flags = !{!2, !3}
!0 = distinct !DICompileUnit(language: DW_LANG_C, file: !1, producer: "__RJAI_PRODUCER__", isOptimized: false, runtimeVersion: 0, emissionKind: FullDebug)
!1 = !DIFile(filename: "invalid.jai", directory: ".")
!2 = !{i32 2, !"Debug Info Version", i32 3}
!3 = !{i32 2, !"Dwarf Version", i32 5}
!4 = !DISubroutineType(types: !{})
!5 = distinct !DISubprogram(name: "invalid", scope: !1, file: !1, line: 1, type: !4, scopeLine: 1, unit: !0, spFlags: DISPFlagDefinition)
!6 = !DILocation(line: 1, column: 1, scope: !5)
!7 = !DILocalVariable(name: "bad", scope: !5, file: !1, line: 1, type: !4)
"#;
    let invalid = invalid.replace("__RJAI_PRODUCER__", &jai_base::compiler_build_description());
    let error = required_toolchain()
        .verify_ir(&EmittedLlvmModule::without_snapshot_requirements(invalid))
        .unwrap_err();
    let message = format!("{error:?}");
    assert!(
        message.contains("ignoring invalid debug info"),
        "the parser must reject invalid local types, got:\n{message}"
    );
}

#[test]
fn source_less_functions_do_not_receive_debug_locations() {
    let signature_id = jai_jir::SignatureId(9990);
    let callee_signature_id = jai_jir::SignatureId(9991);
    let signature = jai_semantic_model::ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let source = b"sourceful :: () { suppressed_callee(); }\n\
        source_less_suppressed :: () {}\n";
    let source_span = jai_jir::SourceSpan {
        file: FileId(0),
        range: TextRange::new(0, b"sourceful :: () { suppressed_callee(); }".len()),
    };

    let mut sourceful_builder = FunctionBuilder::new(signature_id, signature.clone());
    let context = debug_source_context(FileId(0), "source-less.jai", source);
    let source_position =
        DebugSourcePosition::buffer(source_span, std::sync::Arc::clone(&context)).unwrap();
    sourceful_builder.register_signature(callee_signature_id, signature.clone());
    sourceful_builder.set_debug_name("sourceful");
    sourceful_builder.set_debug_definition(source_position.clone());
    let sourceful_entry = sourceful_builder.create_block();
    sourceful_builder
        .append_call(
            sourceful_entry,
            jai_jir::Callee::Direct {
                symbol: "suppressed_callee".into(),
                signature: callee_signature_id,
            },
            Vec::new(),
            Some(source_position),
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    sourceful_builder
        .set_terminator(
            sourceful_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let sourceful = sourceful_builder.finish().unwrap();
    assert!(!sourceful.source_map.is_empty());

    let mut source_less_builder = FunctionBuilder::new(callee_signature_id, signature.clone());
    source_less_builder.register_signature(signature_id, signature.clone());
    source_less_builder.set_debug_name("source_less_suppressed");
    let source_less_entry = source_less_builder.create_block();
    source_less_builder.set_debug_location(jai_jir::DebugLocationOverride::Suppress);
    source_less_builder
        .append_call(
            source_less_entry,
            jai_jir::Callee::Direct {
                symbol: "suppressed_callee".into(),
                signature: signature_id,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    source_less_builder.set_debug_location(jai_jir::DebugLocationOverride::Inherit);
    source_less_builder
        .set_terminator(
            source_less_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let source_less = source_less_builder.finish().unwrap();
    assert!(source_less.flags.debug);
    assert!(source_less.source_map.is_empty());
    assert!(source_less.debug_definition.is_none());

    let mut callee_builder = FunctionBuilder::new(signature_id, signature);
    callee_builder.set_debug(false);
    let callee_entry = callee_builder.create_block();
    callee_builder
        .set_terminator(
            callee_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();

    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64()),
    )
    .with_debug_info(true)
    .with_debug_documents([jai_base::DebugSourceDocument {
        source: std::sync::Arc::clone(
            debug_source_context(FileId(0), "source-less.jai", source).origin(),
        ),
        path: "source-less.jai".into(),
    }])
    .unwrap()
    .emit_module(&[
        ("sourceful", &sourceful),
        ("source_less_suppressed", &source_less),
        ("suppressed_callee", &callee),
    ])
    .unwrap();

    let source_less_start = ir
        .find("define void @source_less_suppressed(")
        .expect("source-less function");
    let source_less_ir = &ir[source_less_start..];
    let source_less_end = source_less_ir.find("\n}").expect("function end");
    let source_less_ir = &source_less_ir[..source_less_end];
    assert!(
        !source_less_ir.lines().next().unwrap().contains("!dbg"),
        "source-less function received a subprogram:\n{source_less_ir}"
    );
    let call = source_less_ir
        .lines()
        .find(|line| line.contains("call void @suppressed_callee()"))
        .expect("suppressed source-less call");
    assert!(
        !call.contains("!dbg"),
        "source-less suppressed call received a location:\n{call}"
    );
    assert!(
        !ir.contains("!DISubprogram(name: \"source_less_suppressed\""),
        "source-less function received a DISubprogram:\n{ir}"
    );
}

#[test]
fn rowless_initializer_definition_does_not_create_a_subprogram() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Plain :: struct { value: s32; }\nmain :: () {}\n";
        let signature_id = jai_jir::SignatureId(4413);
        let signature = jai_semantic_model::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(signature_id, signature);
        builder.set_debug_name("initializer for 'Plain'");
        builder.set_debug_definition(DebugSourcePosition::source(retained_debug_source(
            FileId(0),
            "rowless.jai",
            source,
            TextRange::new(0, b"Plain :: struct { value: s32; }".len()),
        )));
        let entry = builder.create_block();
        let diagnostic_source = jai_jir::SourceSpan {
            file: FileId(0),
            range: TextRange::new(b"Plain :: struct { value: s32; }\n".len(), source.len()),
        };
        let diagnostic_position = DebugSourcePosition::source(retained_debug_source(
            FileId(0),
            "rowless.jai",
            source,
            diagnostic_source.range,
        ));
        builder.set_debug_location(jai_jir::DebugLocationOverride::Suppress);
        builder
            .set_terminator(
                entry,
                Terminator::Return { values: Vec::new() },
                Some(diagnostic_position),
            )
            .unwrap();
        let function = builder.finish().unwrap();
        assert!(function.source_map.is_empty());
        assert!(function.debug_definition.is_some());
        assert_eq!(
            function.blocks[entry.0 as usize]
                .terminator_metadata()
                .source,
            Some(diagnostic_source)
        );
        assert_eq!(
            function.blocks[entry.0 as usize]
                .terminator_metadata()
                .debug_location,
            None
        );
        assert_eq!(
            function.debug_name.as_deref(),
            Some("initializer for 'Plain'")
        );
        let types = TypeInterner::new();
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &types,
            &constants,
            &aggregates,
            &jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64()),
        )
        .with_debug_info(true)
        .emit_module(&[("__jai_initializer_plain", &function)])
        .unwrap();
        let definition = ir
            .lines()
            .find(|line| line.starts_with("define void @__jai_initializer_plain"))
            .expect("generated initializer definition");
        assert!(
            !definition.contains("!dbg"),
            "row-less initializer received a debug subprogram: {definition}"
        );
        assert!(
            !ir.contains("!DISubprogram(name: \"initializer for 'Plain'\""),
            "row-less initializer received a DISubprogram:\n{ir}"
        );
    });
}

#[test]
fn suppressed_calls_use_unattributed_debug_locations() {
    let caller_signature_id = jai_jir::SignatureId(9991);
    let callee_signature_id = jai_jir::SignatureId(9992);
    let signature = jai_semantic_model::ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut caller_builder = FunctionBuilder::new(caller_signature_id, signature.clone());
    let context = debug_source_context(
        FileId(0),
        "suppressed-call.jai",
        b"suppressed_call :: () {}\n",
    );
    caller_builder.register_signature(callee_signature_id, signature.clone());
    caller_builder.set_debug_name("suppressed_call");
    caller_builder.set_debug_definition(
        DebugSourcePosition::buffer(
            jai_jir::SourceSpan {
                file: FileId(0),
                range: TextRange::new(0, 16),
            },
            std::sync::Arc::clone(&context),
        )
        .unwrap(),
    );
    let entry = caller_builder.create_block();
    caller_builder.set_debug_location(jai_jir::DebugLocationOverride::Suppress);
    caller_builder
        .append_call(
            entry,
            jai_jir::Callee::Direct {
                symbol: "suppressed_callee".into(),
                signature: callee_signature_id,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder.set_debug_location(jai_jir::DebugLocationOverride::Inherit);
    caller_builder
        .append_call(
            entry,
            jai_jir::Callee::Direct {
                symbol: "suppressed_callee".into(),
                signature: callee_signature_id,
            },
            Vec::new(),
            Some(
                DebugSourcePosition::buffer(
                    jai_jir::SourceSpan {
                        file: FileId(0),
                        range: TextRange::new(0, 16),
                    },
                    std::sync::Arc::clone(&context),
                )
                .unwrap(),
            ),
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    assert_eq!(
        caller
            .instruction_metadata(jai_jir::InstId(0))
            .debug_location,
        jai_jir::DebugLocationState::Suppress
    );
    assert_eq!(
        caller.source_map.len(),
        1,
        "only the unsuppressed call should have a source location"
    );

    let mut callee_builder = FunctionBuilder::new(callee_signature_id, signature);
    callee_builder.set_debug(false);
    let callee_entry = callee_builder.create_block();
    callee_builder
        .set_terminator(
            callee_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();

    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let debug_file = jai_base::DebugSourceDocument {
        source: std::sync::Arc::clone(
            debug_source_context(
                FileId(0),
                "suppressed-call.jai",
                b"suppressed_call :: () {}\n",
            )
            .origin(),
        ),
        path: "suppressed-call.jai".into(),
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64()),
    )
    .with_debug_info(true)
    .with_debug_documents([debug_file])
    .unwrap()
    .emit_module(&[("suppressed_call", &caller), ("suppressed_callee", &callee)])
    .unwrap();
    let calls = ir
        .lines()
        .filter(|line| line.contains("call void @suppressed_callee()"))
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2, "IR:\n{ir}");
    let call = calls[0];
    let location_id = call
        .rsplit_once(", !dbg !")
        .map(|(_, id)| id.trim())
        .expect("suppressed call debug location");
    assert!(
        ir.lines()
            .any(|line| line.starts_with(&format!("!{location_id} = !DILocation(line: 0,"))),
        "suppressed call has a source location instead of the unattributed location:\n{call}\n{ir}"
    );
    let source_call = calls[1];
    let source_location_id = source_call
        .rsplit_once(", !dbg !")
        .map(|(_, id)| id.trim())
        .expect("source call debug location");
    assert!(
        ir.lines().any(|line| {
            line.starts_with(&format!("!{source_location_id} = !DILocation(line: 1,"))
        }),
        "source call lost its source row:\n{source_call}\n{ir}"
    );
    let unlocated_call = call
        .rsplit_once(", !dbg !")
        .map(|(call, _)| call)
        .expect("call debug metadata");
    let unlocated_ir = ir.replacen(call, unlocated_call, 1);
    // Keep LLVM verifier requirements distinct from the source-location policy.
    if let Err(error) = required_toolchain().verify_ir(
        &EmittedLlvmModule::without_snapshot_requirements(unlocated_ir),
    ) {
        panic!("LLVM verifier now rejects a call without !dbg: {error:?}");
    }
}

#[test]
fn generated_parameter_scope_matches_its_emitted_function() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"helper :: (parameter: s32) -> s32 {\n    local: s32 = parameter + 1;\n    return local;\n}\n";
        let program = DebugProgram::new(source, "helper");

        let mut function = program.function("helper").clone();
        let parameter_location = function
            .debug_variables
            .iter()
            .find(|binding| {
                binding.name == "parameter"
                    && matches!(binding.binding, jai_jir::DebugVariableBinding::Storage {
                        kind: jai_jir::DebugVariableKind::Parameter { .. },
                        ..
                    })
            })
            .expect("helper parameter debug variable")
            .declared_at
            .clone();
        let inline_scope = jai_jir::DebugScopeId(
            function
                .debug_scopes
                .iter()
                .map(|scope| scope.id.0)
                .max()
                .map_or(0, |id| id + 1),
        );
        function.debug_scopes.push(jai_jir::DebugScope {
            id: inline_scope,
            parent: None,
            location: parameter_location,
            kind: jai_jir::DebugScopeKind::Expansion {
                name: "#insert".into(),
                kind: jai_jir::DebugExpansionKind::OrdinaryMacro,
            },
            owner: jai_jir::DebugSourceOwner::Authored,
            inlined_at: Vec::new(),
        });
        let parameter = function
            .debug_variables
            .iter_mut()
            .find(|binding| {
                binding.name == "parameter"
                    && matches!(binding.binding, jai_jir::DebugVariableBinding::Storage {
                        kind: jai_jir::DebugVariableKind::Parameter { .. },
                        ..
                    })
            })
            .expect("helper parameter debug variable");
        parameter.scope = Some(inline_scope);
        // Retain the expansion in the emitted module even though this formal is
        // deliberately attached to its function rather than to that scope.
        assert!(
            function
                .debug_scopes
                .iter()
                .any(|row| row.id == inline_scope)
        );

        let ir = program
            .emitter()
            .with_debug_for_expansions(true)
            .with_debug_documents([program.document("generated-parameter.jai")])
            .unwrap()
            .emit_module(&[("helper", &function)])
            .expect("generated parameter debug metadata");
        let helper_subprogram = ir
            .lines()
            .find(|line| line.contains("!DISubprogram(name: \"helper\""))
            .expect("helper DISubprogram");
        let helper_id = helper_subprogram
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("helper DISubprogram ID");
        let variable = ir
            .lines()
            .find(|line| line.contains("!DILocalVariable(name: \"parameter\""))
            .expect("parameter DILocalVariable");
        assert!(
            variable.contains(&format!("scope: !{helper_id},")),
            "formal parameter is not owned by its emitted function:\n{variable}\n{helper_subprogram}"
        );
        let variable_id = variable
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("parameter variable metadata ID");
        let entry_value = ir
            .lines()
            .find(|line| {
                line.contains("#dbg_value(") && line.contains(&format!(", !{variable_id},"))
            })
            .expect("entry-value record for generated parameter");
        let location_id = entry_value
            .rsplit_once(", !")
            .map(|(_, id)| id.trim().trim_end_matches(')'))
            .expect("entry-value location metadata");
        assert!(
            ir.lines().any(|line| {
                line.starts_with(&format!(
                    "!{location_id} = !DILocation(line: 0, scope: !{helper_id})"
                ))
            }),
            "entry parameter location is not owned by its emitted function:\n\
             {entry_value}\n{helper_subprogram}\n{ir}"
        );
        assert!(
            function
                .debug_variables
                .iter()
                .any(|row| row.name == "parameter" && row.scope == Some(inline_scope)),
            "the formal originated inside the generated scope"
        );
    });
}

#[test]
fn codeview_describes_reused_parameter_homes_as_pointers() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::for_target(
            b"Record :: struct { a, b, c: int; }\n\
              inspect :: (row: string, value: Record, copied: Record, direct: *Record) -> int #no_context {\n\
                  return row.count + value.a + copied.b + direct.c;\n\
              }",
            "inspect",
            jai_session::Target::WindowsX64,
        );
        let mut function = program.function("inspect").clone();
        // Same ABI as `value`, but this home needs a separate local copy:
        // the incoming pointer only guarantees the record's natural alignment.
        let copied = function
            .debug_variables
            .iter()
            .find(|row| row.name == "copied")
            .unwrap();
        let DebugVariableBinding::Storage { place, .. } = copied.binding else {
            unreachable!()
        };
        let home = &mut function.places[place.0 as usize];
        home.alignment = 16;
        home.declared_alignment = 16;

        for (format, optimization_level) in [
            (DebugFormat::CodeView, 0u8),
            (DebugFormat::Dwarf, 0),
            (DebugFormat::CodeView, 2),
            (DebugFormat::Dwarf, 2),
        ] {
            let optimized = optimization_level != 0;
            let options = LlvmCodegenOptions {
                optimization_level: optimization_level.try_into().unwrap(),
                ..LlvmCodegenOptions::default()
            };
            let ir = program
                .emitter()
                .with_optimization(&options)
                .with_debug_format(Some(format))
                .unwrap()
                .with_debug_documents([program.document("homes.jai")])
                .unwrap()
                .emit_module(&[("inspect", &function)])
                .unwrap();
            let cv = format == DebugFormat::CodeView;
            if cv && optimized {
                let without_debug = program
                    .emitter()
                    .with_optimization(&options)
                    .with_debug_info(false)
                    .emit_module(&[("inspect", &function)])
                    .unwrap();
                for instruction in ["alloca ptr", "store ptr"] {
                    assert_eq!(
                        ir.matches(instruction).count(),
                        without_debug.matches(instruction).count(),
                        "{instruction} added by optimized debug info:\n{ir}"
                    );
                }
            }
            let string = if cv { "Jai::string" } else { "string" };
            for (name, source, reused) in [
                ("row", string, true),
                ("value", "Record", true),
                ("copied", "Record", false),
                ("direct", "Record", false),
            ] {
                let param = ir
                    .lines()
                    .find(|line| line.contains(&format!("!DILocalVariable(name: \"{name}\", arg:")))
                    .unwrap();
                let ty = param
                    .split_once("type: !")
                    .unwrap()
                    .1
                    .split([',', ')'])
                    .next()
                    .unwrap();
                let base = debug_composite_id(&ir, source);
                if name == "direct" || (cv && reused) {
                    let pointer = ir
                        .lines()
                        .find(|line| {
                            line.starts_with(&format!(
                                "!{ty} = !DIDerivedType(tag: DW_TAG_pointer_type,"
                            ))
                        })
                        .unwrap_or_else(|| panic!("expected a pointer for {param}:\n{ir}"));
                    assert!(
                        pointer.contains(&format!("baseType: !{base},")),
                        "{pointer}"
                    );
                } else {
                    assert_eq!(ty, base, "{param}\n{ir}");
                }
                let id = debug_metadata_id(param);
                let records = ir
                    .lines()
                    .filter(|line| {
                        line.contains("#dbg_value(")
                            && line.contains(&format!(", !{id}, !DIExpression("))
                    })
                    .collect::<Vec<_>>();
                if cv && reused && optimized {
                    // One record tracks the actual ABI pointer, not the object
                    // at that address or a debug-only stack slot.
                    assert_eq!(records.len(), 1, "{param}\n{ir}");
                    let incoming = if name == "row" { "%0" } else { "%1" };
                    assert!(
                        records[0].contains(&format!(
                            "#dbg_value(ptr {incoming}, !{id}, !DIExpression(),"
                        )),
                        "{param}\n{ir}"
                    );
                    continue;
                }
                assert_eq!(records.len(), 2, "{param}\n{ir}");
                let spill = if reused && !cv && !optimized {
                    "DW_OP_deref, DW_OP_deref"
                } else {
                    "DW_OP_deref"
                };
                assert!(
                    records[1].contains(&format!("!DIExpression({spill})")),
                    "{param}\n{ir}"
                );
                if cv && reused {
                    // The two records must follow the same address, not the
                    // first word of the parameter or a snapshot of its bytes.
                    let operand = |line: &str| {
                        line.split_once("#dbg_value(ptr ")
                            .unwrap()
                            .1
                            .split(',')
                            .next()
                            .unwrap()
                            .to_owned()
                    };
                    assert!(records[0].contains("!DIExpression()"), "{ir}");
                    assert!(
                        ir.contains(&format!(
                            "store ptr {}, ptr {},",
                            operand(records[0]),
                            operand(records[1])
                        )),
                        "{ir}"
                    );
                    assert!(
                        ir.contains(&format!("load ptr, ptr {},", operand(records[1]))),
                        "CodeView parameter must use its saved address:\n{ir}"
                    );
                }
            }
        }
    });
}

#[test]
fn codeview_uses_distinct_natvis_names_for_counted_values() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::for_target(
            b"inspect :: (text: string, view: [] int, growable: [..] int) -> int #no_context { return text.count + view.count + growable.count; }",
            "inspect",
            jai_session::Target::WindowsX64,
        );
        let fixture = program
            .emitter()
            .with_debug_documents([program.document("views.jai")])
            .unwrap()
            .object_fixture(
                &[("inspect", program.function("inspect"))],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
        let object = object::File::parse(fixture.object.as_slice()).unwrap();
        let types = object.section_by_name(".debug$T").unwrap().data().unwrap();
        for name in [
            "Jai::string",
            "Jai::ArrayView<s64>",
            "Jai::ResizableArray<s64>",
        ] {
            assert!(
                types
                    .windows(name.len())
                    .any(|bytes| bytes == name.as_bytes()),
                "missing {name}: {fixture}"
            );
        }
    });
}

#[test]
fn emits_source_types_for_strings_arrays_and_procedure_values() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Callback :: #type () -> int;\n\
            Holder :: struct { callback: Callback; }\n\
            Point :: struct { x, y: int; }\n\
            inspect :: (holder: Holder, input: [] int) -> int {\n\
                callback: Callback = holder.callback;\n\
                point: Point = .{x = 17, y = 23};\n\
                text: string = \"hello\";\n\
                view: [] int = input;\n\
                growable: [..] int;\n\
                return callback() + point.x + text.count + view.count + growable.count;\n\
            }\n";
        let program = DebugProgram::new(source, "inspect");

        let function = program.function("inspect");
        let debug_file = program.document("source-types.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .emit_module(&[("inspect", function)])
            .unwrap();
        for name in ["Holder", "Point", "string", "[] s64", "[..] s64"] {
            assert!(
                ir.contains(&format!("tag: DW_TAG_structure_type, name: \"{name}\"")),
                "missing debug structure {name}:\n{ir}"
            );
        }
        for member in [
            "callback",
            "x",
            "y",
            "count",
            "data",
            "allocated",
            "allocator",
            "proc",
        ] {
            assert!(
                ir.contains(&format!("tag: DW_TAG_member, name: \"{member}\"")),
                "missing debug member {member}:\n{ir}"
            );
        }
        let procedure_pointer = ir
            .lines()
            .find(|line| line.contains("tag: DW_TAG_pointer_type, name: \"procedure\""))
            .expect("procedure pointer DIE");
        let signature_id = procedure_pointer
            .split_once("baseType: !")
            .map(|(_, id)| id.split([',', ')']).next().unwrap())
            .and_then(|id| id.parse::<u32>().ok())
            .expect("procedure signature reference");
        let signature = ir
            .lines()
            .find(|line| line.starts_with(&format!("!{signature_id} = ")))
            .expect("procedure signature DIE");
        assert!(
            signature.contains(" = !DISubroutineType("),
            "procedure value must point to its signature DIE:\n{ir}"
        );
    });
}

#[test]
fn emits_nested_string_globals_for_source_location_debug_values() {
    jai_base::run_on_compiler_stack(|| {
        // #file / #location bake Source_Code_Location aggregates whose string
        // members are nested ConstIds — not top-level function.constants entries.
        // Debug emission still materialises { i64 len, ptr @__jai_string_N }, so
        // those nested payloads must be emitted as module globals.
        let program = DebugProgram::new(
            b"Loc :: struct { name: string; line: s64; }
main :: () -> Loc { return .{ name = \"probe.jai\", line = 3 }; }
",
            "main",
        );

        let function = program.function("main");

        let debug_file = program.document("location.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("main", function)]).unwrap();
        // Every @__jai_string_N reference must have a matching global definition.
        let mut referenced = BTreeSet::new();
        for token in ir.split_whitespace() {
            if let Some(rest) = token.strip_prefix("@__jai_string_") {
                let id: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
                if !id.is_empty() {
                    referenced.insert(id);
                }
            }
        }
        for id in &referenced {
            assert!(
                ir.lines().any(
                    |line| line.starts_with(&format!("@__jai_string_{id} = private "))
                        && line.contains("constant")
                ),
                "referenced @__jai_string_{id} has no definition; IR:\n{ir}"
            );
        }
        assert!(
            !referenced.is_empty(),
            "expected at least one string constant in IR:\n{ir}"
        );
    });
}

#[test]
fn emits_named_scopes_for_generated_source_origins() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () -> s32 {\n    return 7;\n}\n";
        let program = DebugProgram::new(source, "main");

        // Source coordinates are final in clean JIR. Model a generated buffer explicitly.
        let mut function = program.function("main").clone();
        for position in function
            .source_map
            .iter_mut()
            .map(|e| &mut e.location.position)
            .chain(function.blocks.iter_mut().filter_map(|b| {
                b.terminator_metadata_mut()
                    .debug_location
                    .as_mut()
                    .map(|l| &mut l.position)
            }))
        {
            *position =
                DebugSourcePosition::buffer(position.span(), program.buffer_context()).unwrap();
        }
        let call_site_source = b"generated_caller :: () {\n    #insert;\n}\n";
        let call_site_start = call_site_source
            .windows(b"#insert".len())
            .position(|window| window == b"#insert")
            .expect("generated-source call site");
        let call_site_file = FileId(279);
        let debug_files = [
            program.document("generated.jai"),
            jai_base::DebugSourceDocument {
                source: std::sync::Arc::clone(
                    debug_source_context(call_site_file, "caller.jai", call_site_source).origin(),
                ),
                path: "caller.jai".into(),
            },
        ];
        let origin = jai_jir::DebugInlineOrigin {
            region: jai_base::GeneratedDebugSourceBinding::new(
                TextRange::new(0, source.len()),
                program.buffer_context(),
                None,
            )
            .unwrap(),
            name: "#insert".into(),
            expansion_depth: 0,
            call_site: jai_jir::DebugSourcePosition::source(retained_debug_source(
                call_site_file,
                "caller.jai",
                call_site_source,
                TextRange::new(call_site_start, call_site_start + b"#insert".len()),
            )),
        };

        let ir = program
            .emitter()
            .with_debug_documents(debug_files)
            .unwrap()
            .with_debug_origins([origin])
            .emit_module(&[("main", &function)])
            .expect("generated-source LLVM module");
        assert!(
            ir.contains("!DISubprogram(name: \"#insert\""),
            "generated source lost its expansion name:\n{ir}"
        );
        assert!(
            ir.contains("!DILexicalBlockFile(scope: !"),
            "cross-file call site has no file scope:\n{ir}"
        );
        assert!(
            ir.contains("inlinedAt: !"),
            "missing generated call site:\n{ir}"
        );
    });
}

#[test]
fn emits_verified_aggregate_debug_types() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(b"Point :: struct { x: s32; y: s32; }\nmake :: () -> Point { return .{ x = 1, y = 2 }; }\n","make");

        let function = program.function("make");

        let debug_file = program.document("/tmp/debug-example/aggregate.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("make", function)]).unwrap();
        assert!(
            ir.contains("!DICompositeType(tag: DW_TAG_structure_type"),
            "IR: {ir}"
        );
        assert!(ir.contains("name: \"Point\""), "IR: {ir}");
        assert!(
            ir.contains("!DIDerivedType(tag: DW_TAG_member, name: \"x\"")
                && ir.contains("name: \"y\""),
            "IR: {ir}"
        );
        let point_type = ir
            .lines()
            .find(|line| {
                line.contains("!DICompositeType(tag: DW_TAG_structure_type, name: \"Point\"")
            })
            .expect("Point type DIE");
        let point_type_id = point_type
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("Point type metadata ID");
        let subprogram = ir
            .lines()
            .find(|line| line.contains("!DISubprogram(name: \"make\""))
            .expect("make subprogram DIE");
        let subroutine_type_id = subprogram
            .split_once("type: !")
            .and_then(|(_, rest)| {
                rest.split(|character: char| !character.is_ascii_digit())
                    .next()
            })
            .expect("subprogram type metadata ID");
        assert!(
            ir.lines().any(|line| {
                line.starts_with(&format!("!{subroutine_type_id} = !DISubroutineType"))
                    && line.split_once("types: !").is_some_and(|(_, id)| {
                        ir.lines().any(|row| {
                            row.starts_with(&format!(
                                "!{} = !{{!{point_type_id}",
                                id.split([',', ')']).next().unwrap()
                            ))
                        })
                    })
            }),
            "aggregate return type is not attached to the source subprogram:\n{ir}"
        );
    });
}

fn aggregate_debug_ir(source: &[u8]) -> NativeFixture {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(source, "inspect");

        let function = program.function("inspect");

        program
            .emitter()
            .with_debug_documents([program.document("aggregate-members.jai")])
            .unwrap()
            .object_fixture(&[("inspect", function)], &Default::default())
            .expect("aggregate debug module")
    })
}

fn debug_metadata_id(line: &str) -> &str {
    line.strip_prefix('!')
        .and_then(|line| line.split_once(" = "))
        .map(|(id, _)| id)
        .expect("metadata definition")
}

fn debug_composite_id<'a>(ir: &'a str, name: &str) -> &'a str {
    let rows = ir
        .lines()
        .filter(|line| {
            line.contains("!DICompositeType(") && line.contains(&format!("name: \"{name}\","))
        })
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "expected one composite {name}:\n{ir}");
    debug_metadata_id(rows[0])
}

fn debug_member_rows<'a>(ir: &'a str, owner: &str) -> Vec<&'a str> {
    ir.lines()
        .filter(|line| {
            line.contains("!DIDerivedType(tag: DW_TAG_member")
                && line.contains(&format!("scope: !{owner},"))
        })
        .collect()
}

fn di_number(row: &str, key: &str) -> u64 {
    row.split_once(&format!("{key}: ")).map_or(0, |(_, value)| {
        value.split([',', ')']).next().unwrap().parse().unwrap()
    })
}

fn assert_debug_member<'a>(
    ir: &'a str,
    owner: &str,
    name: &str,
    bits: u64,
    offset_bits: u64,
) -> &'a str {
    let rows = debug_member_rows(ir, owner)
        .into_iter()
        .filter(|line| line.contains(&format!("name: \"{name}\",")))
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "expected one member {name}:\n{ir}");
    assert!(
        di_number(rows[0], "size") == bits && di_number(rows[0], "offset") == offset_bits,
        "wrong size/offset for {name}: {}",
        rows[0]
    );
    rows[0]
}

fn native_debug_members(ir: &NativeFixture, composite: &str) -> Vec<String> {
    let root = jai_test_support::TestRoot::new("aggregate-member-dies");
    let object = root.join("members.o");
    std::fs::write(&object, &ir.object).unwrap();
    let dump = Command::new(jai_test_support::require_llvm_tool("llvm-dwarfdump"))
        .args(["--debug-info", "--show-children", "--recurse-depth=1"])
        .arg(format!("--name={composite}"))
        .arg(&object)
        .output()
        .expect("dump aggregate member DIEs");
    assert!(
        dump.status.success(),
        "dwarfdump failed: {}",
        String::from_utf8_lossy(&dump.stderr)
    );
    let dump = String::from_utf8(dump.stdout).expect("UTF-8 DWARF dump");
    assert!(
        dump.contains("DW_TAG_structure_type") || dump.contains("DW_TAG_union_type"),
        "missing composite {composite}:\n{dump}\n{ir}"
    );
    dump.split("\n0x")
        .filter(|entry| entry.contains("DW_TAG_member"))
        .map(str::to_owned)
        .collect()
}

fn assert_native_debug_member(members: &[String], name: Option<&str>, offset: u64) {
    let rows = members
        .iter()
        .filter(|entry| match name {
            Some(name) => entry
                .lines()
                .any(|line| line.contains("DW_AT_name") && line.contains(&format!("(\"{name}\")"))),
            None => !entry.contains("DW_AT_name"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows.len(),
        1,
        "expected one native member {name:?}: {members:#?}"
    );
    // A union's zero-offset member can omit DW_AT_data_member_location.
    let location = rows[0]
        .lines()
        .find(|line| line.contains("DW_AT_data_member_location"));
    let actual = location.map_or(0, |line| {
        let value = line.split_once('(').unwrap().1.split(')').next().unwrap();
        if let Some(value) = value.strip_prefix("0x") {
            u64::from_str_radix(value, 16).expect("constant member offset")
        } else {
            value.parse::<u64>().expect("constant member offset")
        }
    });
    assert_eq!(actual, offset, "wrong native member offset: {}", rows[0]);
}

#[test]
fn recursive_debug_member_points_back_to_its_own_composite() {
    let ir = aggregate_debug_ir(
        b"Node :: struct { next: *Node; }\n\
          inspect :: (value: *Node) { return; }\n",
    );
    let owner = debug_composite_id(&ir, "Node");
    let next = assert_debug_member(&ir, owner, "next", 64, 0);
    assert!(
        ir.lines().any(|row| {
            row.contains("!DIDerivedType(tag: DW_TAG_pointer_type")
                && row.contains(&format!("baseType: !{owner},"))
                && next.contains(&format!("baseType: !{},", debug_metadata_id(row)))
        }),
        "recursive pointer does not close the Node type graph:\n{ir}"
    );
}

#[test]
fn emits_tagged_union_debug_tag_and_payload_once_with_their_types() {
    // Check the tag origin and its separate s32 type.
    let ir = aggregate_debug_ir(
        b"Payload :: union kind: s32 { 1,, value: s64; }\n\
          inspect :: (value: *Payload) { return; }\n",
    );
    let owner = debug_composite_id(&ir, "Payload");
    assert_eq!(debug_member_rows(&ir, owner).len(), 2, "IR: {ir}");
    let tag = assert_debug_member(&ir, owner, "kind", 32, 0);
    let payload = assert_debug_member(&ir, owner, "value", 64, 64);
    for (member, type_name) in [(tag, "s32"), (payload, "s64")] {
        let type_row = ir
            .lines()
            .find(|line| {
                line.contains(&format!(
                    "!DIDerivedType(tag: DW_TAG_typedef, name: \"{type_name}\","
                ))
            })
            .expect("member's Jai debug type");
        assert!(
            member.contains(&format!("baseType: !{},", debug_metadata_id(type_row))),
            "wrong type on {member}:\n{ir}"
        );
    }
    let native = native_debug_members(&ir, "Payload");
    assert_eq!(native.len(), 2, "{native:#?}");
    assert_native_debug_member(&native, Some("kind"), 0);
    assert_native_debug_member(&native, Some("value"), 8);
}

#[test]
fn emits_anonymous_union_carrier_without_a_name_and_preserves_arm_offsets() {
    // Catches retaining the synthetic carrier name or sequentially laying out union arms.
    let ir = bindings::anonymous_union();
    let owner = debug_composite_id(&ir, "Record");
    let members = debug_member_rows(&ir, owner);
    assert_eq!(members.len(), 2, "IR: {ir}");
    assert_debug_member(&ir, owner, "prefix", 8, 0);
    let carriers = members
        .into_iter()
        .filter(|line| !line.contains("name:"))
        .collect::<Vec<_>>();
    assert_eq!(
        carriers.len(),
        1,
        "anonymous carrier must have no DW_AT_name:\n{ir}"
    );
    assert!(
        di_number(carriers[0], "size") == 64 && di_number(carriers[0], "offset") == 64,
        "IR: {ir}"
    );
    let nested = carriers[0]
        .split_once("baseType: !")
        .unwrap()
        .1
        .split(',')
        .next()
        .unwrap();
    assert_eq!(debug_member_rows(&ir, nested).len(), 2, "IR: {ir}");
    assert_debug_member(&ir, nested, "small", 32, 0);
    assert_debug_member(&ir, nested, "wide", 64, 0);
    let native = native_debug_members(&ir, "Record");
    assert_eq!(native.len(), 2, "{native:#?}");
    assert_native_debug_member(&native, Some("prefix"), 0);
    assert_native_debug_member(&native, None, 8);
}

#[test]
fn keeps_named_using_members_nested_even_when_their_type_is_anonymous() {
    // Catches flattening the promoted field or mistaking its named carrier for an unnamed one.
    let ir = aggregate_debug_ir(
        b"Record :: struct { prefix: u8; using base: struct { child: s64; }; }\n\
          inspect :: (value: *Record) { return; }\n",
    );
    let owner = debug_composite_id(&ir, "Record");
    assert_eq!(debug_member_rows(&ir, owner).len(), 2, "IR: {ir}");
    assert_debug_member(&ir, owner, "prefix", 8, 0);
    let base = assert_debug_member(&ir, owner, "base", 64, 64);
    let nested = base
        .split_once("baseType: !")
        .unwrap()
        .1
        .split(',')
        .next()
        .unwrap();
    assert_eq!(debug_member_rows(&ir, nested).len(), 1, "IR: {ir}");
    assert_debug_member(&ir, nested, "child", 64, 0);
    let native = native_debug_members(&ir, "Record");
    assert_eq!(native.len(), 2, "{native:#?}");
    assert_native_debug_member(&native, Some("base"), 8);
}

#[test]
fn preserves_placed_and_overlay_alias_debug_members() {
    // Aliases share storage; their offsets are not sequential.
    for source in [
        &b"Record :: struct { backing: s64; #place backing; alias: s32; }\ninspect :: (value: *Record) { return; }\n"[..],
        &b"Record :: struct { backing: s64; #overlay(backing) alias: s32; }\ninspect :: (value: *Record) { return; }\n"[..],
    ] {
        let ir = aggregate_debug_ir(source);
        let owner = debug_composite_id(&ir, "Record");
        assert_eq!(debug_member_rows(&ir, owner).len(), 2, "IR: {ir}");
        assert_debug_member(&ir, owner, "backing", 64, 0);
        assert_debug_member(&ir, owner, "alias", 32, 0);
        let native = native_debug_members(&ir, "Record");
        assert_eq!(native.len(), 2, "{native:#?}");
        assert_native_debug_member(&native, Some("backing"), 0);
        assert_native_debug_member(&native, Some("alias"), 0);
    }
}

#[test]
fn emits_zero_sized_direct_members_but_not_associated_constants() {
    // A zero-sized field is still a field.
    let ir = aggregate_debug_ir(
        b"Empty :: struct {}\n\
          Record :: struct { prefix: u8; empty: Empty; ANSWER :: 37; }\n\
          inspect :: (value: *Record) { return; }\n",
    );
    let owner = debug_composite_id(&ir, "Record");
    assert_eq!(debug_member_rows(&ir, owner).len(), 2, "IR: {ir}");
    assert_debug_member(&ir, owner, "prefix", 8, 0);
    assert_debug_member(&ir, owner, "empty", 0, 8);
    assert!(
        !ir.lines()
            .any(|line| line.contains("DW_TAG_member, name: \"ANSWER\"")),
        "IR: {ir}"
    );
    let native = native_debug_members(&ir, "Record");
    assert_eq!(native.len(), 2, "{native:#?}");
    assert_native_debug_member(&native, Some("prefix"), 0);
    assert_native_debug_member(&native, Some("empty"), 1);
}

#[test]
fn aggregate_debug_emission_checks_synthetic_layout_invariants() {
    // This layout is constructed directly, not parsed from source.
    // Each corruption must error for its own reason instead of silently omitting a DIE.
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Synthetic".into(),
        source_fingerprint: 9985,
    });
    let ty = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![(
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(s32),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, id);
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let layout = emitter.layout_for(ty).unwrap();
    let definition = aggregates.get_finalized(id).unwrap();
    for defect in ["correspondence", "debug type", "child layout", "duplicate"] {
        let mut corrupted = layout.clone();
        let mut type_ids = BTreeSet::from([s32]);
        match defect {
            "correspondence" => {
                corrupted.fields[0].origin = jai_semantic_model::LayoutFieldOrigin::CompilerOwned
            },
            "debug type" => {
                type_ids.clear();
            },
            "child layout" => corrupted.fields[0].layout = jai_semantic_model::LayoutId(u32::MAX),
            "duplicate" => corrupted.fields.push(corrupted.fields[0].clone()),
            _ => unreachable!(),
        }
        let message_fragment = match defect {
            "correspondence" => "has no field correspondence",
            "debug type" => "has no debug type",
            "child layout" => "has no child layout",
            "duplicate" => "has multiple field correspondences",
            _ => unreachable!(),
        };
        let error = emitter
            .debug_members(ty, definition, &corrupted, |id| type_ids.contains(&id))
            .expect_err(defect);
        assert!(
            matches!(error, CodegenError::UnsupportedType { message, .. }
            if message.contains("aggregate debug layout invariant") && message.contains(message_fragment)),
            "wrong error for {defect}"
        );
    }
}

#[test]
fn aggregate_debug_emission_uses_identity_when_field_presentation_is_renamed() {
    // Resolving by name alone would omit this member.
    // This fixture does not claim that source layout currently renames fields.
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "SyntheticRenamed".into(),
        source_fingerprint: 9986,
    });
    let ty = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![(
        "declared".into(),
        jai_semantic_model::test_fixtures::default_field(s32),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut aggregates, id);
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let mut layout = emitter.layout_for(ty).unwrap();
    layout.fields[0].name = "physical_presentation".into();
    let members = emitter
        .debug_members(ty, aggregates.get_finalized(id).unwrap(), &layout, |id| {
            id == s32
        })
        .unwrap();
    let [member] = members.as_slice() else {
        panic!("expected one member: {members:?}")
    };
    assert_eq!(
        (member.name, member.size, member.offset),
        ("declared", 4, 0)
    );
}

#[test]
fn emits_shared_place_debug_identity_for_stack_roots() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(
            b"main :: () -> s32 { value: s32 = 7; return value; }\n",
            "main",
        );

        let function = program.function("main");

        let debug_file = program.document("place.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("main", function)]).unwrap();
        let variable = ir
            .lines()
            .find(|line| line.contains("!DILocalVariable(name: \"value\""))
            .expect("source local debug variable");
        assert!(variable.contains("line: 1"), "{variable}");
        assert!(!ir.contains("!DILocalVariable(name: \"p"), "IR: {ir}");
        assert!(
            ir.contains("#dbg_value(ptr %") && ir.contains("DIExpression(DW_OP_deref)"),
            "source local has a range-tracked stack address: {ir}"
        );
    });
}

#[test]
fn emits_enum_debug_enumerators() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(
            b"Color :: enum u8 { Red; Blue; }\nmake :: () -> Color { return .Blue; }\n",
            "make",
        );

        let function = program.function("make");

        let debug_file = program.document("enum.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("make", function)]).unwrap();
        assert!(ir.contains("DW_TAG_enumeration_type"), "IR: {ir}");
        assert!(
            ir.contains("!DIEnumerator(name: \"Red\", value: 0"),
            "IR: {ir}"
        );
        assert!(
            ir.contains("!DIEnumerator(name: \"Blue\", value: 1"),
            "IR: {ir}"
        );
    });
}

#[test]
fn emits_recursive_pointer_debug_type_graph() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(
            b"make :: () -> *s32 { value: s32 = 7; return *value; }\n",
            "make",
        );

        let function = program.function("make");

        let debug_file = program.document("/tmp/debug-example/pointer.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("make", function)]).unwrap();
        let alias = ir
            .lines()
            .find(|line| line.contains("!DIDerivedType(tag: DW_TAG_typedef, name: \"s32\""))
            .expect("s32 typedef");
        let alias_id = alias
            .strip_prefix('!')
            .and_then(|line| line.split_once(" = "))
            .map(|(id, _)| id)
            .expect("s32 typedef metadata ID");
        let base_id = alias
            .split_once("baseType: !")
            .map(|(_, rest)| rest.split([',', ')']).next().unwrap())
            .expect("s32 typedef base type");
        assert!(
            ir.lines().any(|line| {
                line.starts_with(&format!("!{base_id} = !DIBasicType"))
                    && line.contains("name: \"int\"")
                    && line.contains("size: 32")
                    && line.contains("encoding: DW_ATE_signed")
            }),
            "s32 typedef does not refer to a C-compatible signed int:\n{ir}"
        );
        assert!(
            ir.lines().any(|line| {
                line.contains("!DIDerivedType(tag: DW_TAG_pointer_type")
                    && line.contains(&format!("baseType: !{alias_id}"))
            }),
            "pointer does not refer to the Jai s32 typedef:\n{ir}"
        );
    });
}

#[test]
fn emits_jai_primitive_typedefs_for_members_arrays_and_pointees() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Values :: struct {\n\
            integer: s32;\n\
            wide: s64;\n\
            byte: u8;\n\
            fraction: float32;\n\
            real: float64;\n\
            enabled: bool;\n\
            pointer: *s32;\n\
            array: [2] s32;\n\
        }\n\
        inspect :: (value: Values, pointer: *s32, array: [2] s32) -> s32 {\n\
            return value.integer + pointer.* + array[0];\n\
        }\n";
        let program = DebugProgram::new(source, "inspect");

        let function = program.function("inspect");
        let debug_file = program.document("primitive-aliases.jai");

        let ir = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap()
            .emit_module(&[("inspect", function)])
            .unwrap();

        let alias_id = |name: &str| {
            let line = ir
                .lines()
                .find(|line| {
                    line.contains(&format!(
                        "!DIDerivedType(tag: DW_TAG_typedef, name: \"{name}\""
                    ))
                })
                .unwrap_or_else(|| panic!("missing Jai typedef {name}:\n{ir}"));
            line.strip_prefix('!')
                .and_then(|line| line.split_once(" = "))
                .map(|(id, _)| id.to_owned())
                .expect("typedef metadata ID")
        };
        for (alias, c_type, bits, encoding) in [
            ("s32", "int", 32, "DW_ATE_signed"),
            ("s64", "long long", 64, "DW_ATE_signed"),
            ("u8", "unsigned char", 8, "DW_ATE_unsigned"),
            ("float32", "float", 32, "DW_ATE_float"),
            ("float64", "double", 64, "DW_ATE_float"),
            ("bool", "_Bool", 8, "DW_ATE_boolean"),
        ] {
            let alias_id = alias_id(alias);
            let alias_line = ir
                .lines()
                .find(|line| line.starts_with(&format!("!{alias_id} = ")))
                .expect("typedef line");
            let base_id = alias_line
                .split_once("baseType: !")
                .map(|(_, rest)| rest.split([',', ')']).next().unwrap())
                .expect("typedef base type");
            assert!(
                ir.lines().any(|line| {
                    line.starts_with(&format!("!{base_id} = !DIBasicType"))
                        && line.contains(&format!("name: \"{c_type}\""))
                        && line.contains(&format!("size: {bits}"))
                        && line.contains(&format!("encoding: {encoding}"))
                }),
                "{alias} has the wrong C-compatible base type:\n{ir}"
            );
        }

        let s32_id = alias_id("s32");
        assert!(
            ir.lines().any(|line| {
                line.contains("!DIDerivedType(tag: DW_TAG_member, name: \"integer\"")
                    && line.contains(&format!("baseType: !{s32_id}"))
            }),
            "aggregate member does not refer to s32:\n{ir}"
        );
        assert!(
            ir.lines().any(|line| {
                line.contains("!DICompositeType(tag: DW_TAG_array_type")
                    && line.contains(&format!("baseType: !{s32_id}"))
            }),
            "array element does not refer to s32:\n{ir}"
        );
        assert!(
            ir.lines().any(|line| {
                line.contains("!DIDerivedType(tag: DW_TAG_pointer_type")
                    && line.contains(&format!("baseType: !{s32_id}"))
            }),
            "pointer pointee does not refer to s32:\n{ir}"
        );
    });
}

#[test]
fn emits_presentation_names_for_concrete_aggregate_instances() {
    jai_base::run_on_compiler_stack(|| {
        let ir = bindings::concrete_boxes();
        for name in ["Box(s32)", "Box(float64)"] {
            assert!(
                ir.contains(&format!("name: \"{name}\"")),
                "missing presentation name {name}:\n{ir}"
            );
        }
        assert!(
            !ir.contains("<t"),
            "internal aggregate identity leaked into type names:\n{ir}"
        );
        assert!(
            ir.contains("!DIBasicType(name: \"int\"")
                && ir.contains("!DIBasicType(name: \"double\""),
            "aggregate specializations lost their C-compatible member bases:\n{ir}"
        );
    });
}

/// The sequential metadata allocator used to start at 3 while Dwarf Version was
/// hard-coded as `!999`. Once a module allocated ~996 additional nodes the
/// allocator redefined `!999` and LLVM rejected the IR. All reserved nodes live
/// in the low ID band (`!0`–`!3`); the sequential counter never collides with them.
#[test]
fn large_module_debug_metadata_ids_do_not_collide_with_dwarf_version_flag() {
    jai_base::run_on_compiler_stack(|| {
        // Enough procedures that total metadata nodes exceed the old !999 sentinel.
        // One trivial `() -> s32 { return N; }` body typically yields a handful of
        // locations/variables plus a subprogram and lexical block; 200 is well past
        // the old ceiling without depending on per-function ID counts.
        const PROCEDURE_COUNT: usize = 520;
        let mut source = String::new();
        for index in 0..PROCEDURE_COUNT {
            source.push_str(&format!("f{index} :: () -> s32 {{ return {index}; }}\n"));
        }
        source.push_str("main :: () {\n");
        for index in 0..PROCEDURE_COUNT {
            source.push_str(&format!("f{index}();\n"));
        }
        source.push_str("}\n");
        let program = DebugProgram::new(source.as_bytes(), "main");

        let names: Vec<_> = (0..PROCEDURE_COUNT).map(|i| format!("f{i}")).collect();
        let function_refs: Vec<_> = names
            .iter()
            .map(|name| (name.as_str(), program.function(name)))
            .collect();
        let debug_file = program.document("/tmp/debug-example/many.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&function_refs).unwrap();
        let flag = ir
            .lines()
            .find(|line| line.contains("!{i32 2, !\"Dwarf Version\", i32 5}"))
            .unwrap();
        let flags = ir
            .lines()
            .find(|line| line.starts_with("!llvm.module.flags ="))
            .unwrap();
        assert!(
            flags
                .split(['{', ',', '}'])
                .any(|token| token.trim() == format!("!{}", debug_metadata_id(flag))),
            "{flags}"
        );
        let mut defined_ids = BTreeSet::new();
        let mut max_id = 0u32;
        for line in ir.lines() {
            let Some(rest) = line.strip_prefix('!') else {
                continue;
            };
            let Some((id_text, _)) = rest.split_once(" = ") else {
                continue;
            };
            let Ok(id) = id_text.parse::<u32>() else {
                continue;
            };
            assert!(defined_ids.insert(id), "duplicate metadata id !{id} in IR");
            max_id = max_id.max(id);
        }
        assert!(
            max_id > 999,
            "test must allocate past the old !999 ceiling; max id was {max_id}, procedures={PROCEDURE_COUNT}"
        );
        assert_eq!(function_refs.len(), PROCEDURE_COUNT);
    });
}

#[test]
fn emits_source_debug_type_for_zero_array_view_local() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(b"main :: (arg: [] int) -> s32 {\n    empty: [] int;\n    return ifx empty.count == 0 then 1 else 0;\n}\n", "main");

        let function = program.function("main");

        let debug_file = program.document("/tmp/debug-example/agg_zero.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("main", function)]).unwrap();
        assert!(
            ir.contains("!DILocalVariable(name: \"arg\"")
                && ir.contains("!DILocalVariable(name: \"empty\""),
            "source parameter or zero-initialized local is missing:\n{ir}"
        );
        assert!(
            ir.contains("!DICompositeType(tag: DW_TAG_structure_type, name: \"[] s64\""),
            "array-view source type is missing:\n{ir}"
        );
    });
}

/// Shift and rotate lowerings end early on their own paths; emitted lines
/// still retain their instruction's source location.
#[test]
fn shift_and_rotate_lines_carry_their_instruction_location() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(b"shift :: (a: s32, b: s32) -> s32 {\n    c := a << b;\n    d := a <<< b;\n    return c + d;\n}\n", "shift");

        let function = program.function("shift");

        let debug_file = program.document("/tmp/debug-example/shift.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("shift", function)]).unwrap();
        for (number, operations) in [
            (2, &[" = icmp sge ", " = shl ", " = select "][..]),
            (3, &[" = icmp sge ", " = call i32 @llvm.fshl"][..]),
        ] {
            let location = format!("!DILocation(line: {number},");
            let metadata = ir.lines().find(|line| line.contains(&location)).unwrap();
            let suffix = format!(", !dbg !{}", debug_metadata_id(metadata));
            for op in operations {
                assert!(
                    ir.lines()
                        .any(|line| line.contains(op) && line.ends_with(&suffix)),
                    "{op} at line {number}:\n{ir}"
                );
            }
        }
        for name in ["c", "d"] {
            assert!(
                ir.contains(&format!("!DILocalVariable(name: \"{name}\"")),
                "source local `{name}` has no debug variable:\n{ir}"
            );
        }
    });
}

#[test]
fn if_arm_fallthrough_does_not_repeat_the_condition_line() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(
            b"choose :: (x: s32) -> s32 {
    if x > 0 {
        x = 1;
    } else {
        x = 2;
    }
    return x;
}",
            "choose",
        );
        let function = program.function("choose");
        let mut joins = 0;
        for block in &function.blocks {
            let location = block.terminator_metadata().debug_location.as_ref();
            let expected = match block.terminator {
                Some(Terminator::ConditionalBranch { .. }) => "if x",
                Some(Terminator::Return { .. }) => "return x",
                Some(Terminator::Branch { .. }) => {
                    assert!(location.is_none(), "unexpected arm exit: {location:?}");
                    joins += 1;
                    continue;
                },
                _ => continue,
            };
            assert_eq!(
                location.unwrap().position.span().range.start,
                program.position(expected).span().range.start
            );
        }
        assert_eq!(joins, 2);
    });
}

/// A terminator's lines belong to its source span: returns, branches and
/// switches carry the location of the statement that ends the block.
#[test]
fn terminator_lines_carry_their_statement_location() {
    jai_base::run_on_compiler_stack(|| {
        let program = DebugProgram::new(b"branchy :: (a: s32) -> s32 {\n    if a > 100 {\n        return 7;\n    }\n    while a < 10 {\n        a += 1;\n    }\n    if a == {\n        case 11; return 3;\n        case 12; return 4;\n    }\n    return a;\n}\n", "branchy");

        let mut function = program.function("branchy").clone();
        // Clean if-case lowers to comparison branches. Express the equivalent
        // first dispatch as a JIR Switch to cover its distinct LLVM terminator.
        let cond = function
            .blocks
            .iter_mut()
            .find(|b| {
                b.terminator_metadata()
                    .debug_location
                    .as_ref()
                    .is_some_and(|l| {
                        l.position.span().range.start
                            == program.position("if a ==").span().range.start
                    })
                    && matches!(b.terminator, Some(Terminator::ConditionalBranch { .. }))
            })
            .unwrap();
        let Some(Terminator::ConditionalBranch {
            condition,
            then_target,
            else_target,
            ..
        }) = cond.terminator
        else {
            unreachable!()
        };
        let jai_jir::ValueDefinition::Instruction { instruction, .. } =
            function.values[condition.0 as usize].definition
        else {
            unreachable!()
        };
        let InstructionKind::Compare { lhs, .. } =
            function.instructions[instruction.0 as usize].kind
        else {
            unreachable!()
        };
        cond.terminator = Some(Terminator::Switch {
            value: lhs,
            cases: vec![jai_jir::SwitchCase {
                value: 11,
                target: then_target,
                arguments: vec![],
            }],
            default: else_target,
            default_arguments: vec![],
        });
        let conditional_block = function
            .blocks
            .iter()
            .find(|block| {
                matches!(
                    block.terminator,
                    Some(jai_jir::Terminator::ConditionalBranch { .. })
                ) && block.terminator_metadata().debug_location.is_some()
            })
            .expect("authored conditional branch")
            .id;

        let debug_file = program.document("/tmp/debug-example/branchy.jai");

        let emitter = program
            .emitter()
            .with_debug_documents([debug_file])
            .unwrap();
        let ir = emitter.emit_module(&[("branchy", &function)]).unwrap();
        // A checked operation can split one JIR block across several LLVM blocks.
        let terminator_lines = |ir: &str| {
            let mut blocks = BTreeMap::<&str, String>::new();
            let mut label = "";
            for line in ir
                .lines()
                .skip_while(|l| !l.starts_with("define "))
                .skip(1)
                .take_while(|l| *l != "}")
            {
                let line = line.split(';').next().unwrap().trim();
                if let Some(name) = line.strip_suffix(':') {
                    label = name;
                } else if line.starts_with("switch ")
                    || line.starts_with("br ")
                    || line.starts_with("ret ")
                    || line.starts_with("unreachable")
                {
                    blocks.insert(label, line.to_owned());
                } else if line.starts_with(']') {
                    blocks.get_mut(label).unwrap().push_str(line);
                }
            }
            let mut result = BTreeMap::new();
            for (&name, first) in &blocks {
                let mut line = first;
                let Some(i) = name.strip_prefix("bb").and_then(|n| n.parse::<u32>().ok()) else {
                    continue;
                };
                while line.starts_with("br i1 ") && line.contains("%guard.ok") {
                    let next = line
                        .split("%guard.ok")
                        .nth(1)
                        .unwrap()
                        .split([',', ' '])
                        .next()
                        .unwrap();
                    line = &blocks[format!("guard.ok{next}").as_str()];
                }
                result.insert(i, line.clone());
            }
            result
        };
        let last_lines = terminator_lines(&ir);
        let source_line = |offset: u32| {
            1 + program.source.source.source[..offset as usize]
                .iter()
                .filter(|byte| **byte == b'\n')
                .count()
        };
        let mut located = 0;
        for block in &function.blocks {
            if block.terminator.is_none() {
                continue;
            }
            let line = last_lines
                .get(&block.id.0)
                .expect("every emitted terminator has a block line");
            let location = line
                .split(", !dbg !")
                .nth(1)
                .unwrap_or_else(|| panic!("bb{} ends unlocated: {line}\nIR:\n{ir}", block.id.0));
            if let Some(debug_location) = &block.terminator_metadata().debug_location {
                let expected = format!(
                    "!{location} = !DILocation(line: {},",
                    source_line(debug_location.position.span().range.start)
                );
                assert!(
                    ir.contains(&expected),
                    "bb{}: {line} is not {expected}\nIR:\n{ir}",
                    block.id.0
                );
                located += 1;
            } else if block.terminator_metadata().runtime_source.is_some() {
                assert!(
                    ir.contains(&format!("!{location} = !DILocation(line: 0,")),
                    "suppressed bb{} inherited diagnostic source {:#?}:\n{line}\nIR:\n{ir}",
                    block.id.0,
                    block.terminator_metadata().runtime_source
                );
            }
        }
        assert!(located >= 6, "{located} located terminators\nIR:\n{ir}");
        for (operation, source_line) in [
            ("br i1 ", 2),
            ("br i1 ", 5),
            ("switch ", 8),
            ("ret void, ", 3),
            ("ret void, ", 9),
            ("ret void, ", 10),
        ] {
            assert!(
                last_lines.values().any(|line| {
                    line.starts_with(operation)
                        && line.split(", !dbg !").nth(1).is_some_and(|location| {
                            ir.contains(&format!("!{location} = !DILocation(line: {source_line},"))
                        })
                }),
                "{operation} has no authored line {source_line}:\n{ir}"
            );
        }

        let mut suppressed = function.clone();
        let block = &mut suppressed.blocks[conditional_block.0 as usize];
        assert!(block.terminator_metadata().runtime_source.is_some());
        let authored_location = block
            .terminator_metadata_mut()
            .debug_location
            .take()
            .unwrap();
        let suppressed_ir = emitter.emit_module(&[("branchy", &suppressed)]).unwrap();
        let suppressed_lines = terminator_lines(&suppressed_ir);
        let suppressed_line = &suppressed_lines[&conditional_block.0];
        let suppressed_location = suppressed_line
            .split(", !dbg !")
            .nth(1)
            .expect("suppressed terminator's unattributed LLVM location");
        assert!(
            suppressed_ir.contains(&format!("!{suppressed_location} = !DILocation(line: 0,")),
            "suppressed terminator inherited its diagnostic source:\n{suppressed_line}\n{suppressed_ir}"
        );

        suppressed.blocks[conditional_block.0 as usize]
            .terminator_metadata_mut()
            .debug_location = Some(authored_location);
        assert_eq!(
            emitter.emit_module(&[("branchy", &suppressed)]).unwrap(),
            ir,
            "restoring the selected location must restore the authored terminator rows"
        );
    });
}

#[test]
fn output_host_effect_uses_its_resolved_terminator_location() {
    jai_base::run_on_compiler_stack(|| {
        // A runtime Output edge is independent of the clean compiler API dispatch.
        let source =
            b"main :: () {\n    write_string(\"output\\n\");\n    // selected debug-only line\n}\n";
        let file = FileId(9996);
        let context = debug_source_context(file, "output.jai", source);
        let mut builder = fixture::void_builder();
        let entry = builder.create_block();
        let resume = builder.create_block();
        let mut types = TypeInterner::new();
        let integer = types.intern(Type::Primitive(PrimitiveType::S64));
        let result = builder
            .add_block_parameter(resume, integer, jai_jir::ValueClass::Runtime)
            .unwrap();
        let site = DebugSourcePosition::buffer(
            SourceSpan {
                file,
                range: TextRange::new(17, 29),
            },
            context.clone(),
        )
        .unwrap();
        builder.set_debug_definition(site.clone());
        builder
            .set_terminator(
                entry,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: jai_jir::HostEffectRequest::Output {
                        bytes: b"output\n".to_vec(),
                        error: false,
                    },
                    arguments: vec![],
                    result: Some(result),
                    additional_results: vec![],
                    resume,
                    resume_arguments: vec![],
                })),
                Some(site),
            )
            .unwrap();
        builder
            .set_terminator(resume, Terminator::Return { values: vec![] }, None)
            .unwrap();
        let mut function = builder.finish().unwrap();
        let output_block = function
            .blocks
            .iter()
            .find(|block| {
                matches!(
                    block.terminator,
                    Some(jai_jir::Terminator::HostEffect(jai_jir::HostEffect {
                        request: jai_jir::HostEffectRequest::Output { .. },
                        ..
                    }))
                )
            })
            .expect("write_string output terminator");
        let output_block_id = output_block.id;
        let raw_source = output_block
            .terminator_metadata()
            .source
            .expect("output diagnostic source");
        let inherited_location = output_block
            .terminator_metadata()
            .debug_location
            .as_ref()
            .expect("authored output call-site debug location");
        let selected_text = b"selected debug-only line";
        let selected_start = source
            .windows(selected_text.len())
            .position(|window| window == selected_text)
            .expect("selected debug source line");
        let selected_location = jai_jir::DebugSourceLocation {
            position: jai_jir::DebugSourcePosition::buffer(
                jai_jir::SourceSpan {
                    file,
                    range: TextRange::new(selected_start, selected_start + selected_text.len()),
                },
                context.clone(),
            )
            .unwrap(),
            scope: inherited_location.scope,
            owner: jai_jir::DebugSourceOwner::Authored,
        };
        assert_ne!(raw_source.range, selected_location.position.span().range);
        function.blocks[output_block_id.0 as usize]
            .terminator_metadata_mut()
            .debug_location = Some(selected_location.clone());
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let debug_file = jai_base::DebugSourceDocument {
            source: context.origin().clone(),
            path: "/tmp/debug-example/output.jai".into(),
        };

        let ir = LlvmModuleEmitter::new_with_aggregates(
            &types,
            &ConstantInterner::new(),
            &AggregateStore::new(),
            &target,
        )
        .with_debug_info(true)
        .with_debug_documents([debug_file])
        .unwrap()
        .emit_module(&[("main", &function)])
        .unwrap();
        let function_start = ir
            .find("define void @main(")
            .expect("emitted main function");
        let function_ir = &ir[function_start..];
        let block_label = format!("bb{}:", output_block_id.0);
        let block_start = function_ir.find(&block_label).expect("output block label");
        let block_end = function_ir[block_start + block_label.len()..]
            .find("\nbb")
            .map_or(function_ir.len(), |offset| {
                block_start + block_label.len() + offset + 1
            });
        let block_ir = &function_ir[block_start..block_end];
        let write = block_ir
            .lines()
            .find(|line| line.contains("call i64 @__jai_write_bytes"))
            .expect("runtime output helper call");
        let location = write
            .split(", !dbg !")
            .nth(1)
            .expect("output helper debug attachment");
        let source_line = 1 + source[..selected_location.position.span().range.start as usize]
            .iter()
            .filter(|byte| **byte == b'\n')
            .count();
        let location_metadata = ir
            .lines()
            .find(|line| line.starts_with(&format!("!{location} = !DILocation(")))
            .expect("resolved output helper location metadata");
        assert!(
            location_metadata.contains(&format!("line: {source_line},"))
                && location_metadata.contains("scope: !"),
            "output helper did not use the selected statement span and lexical scope:\n\
             raw source={raw_source:?}, selected={selected_location:?}\n\
             {write}\n{location_metadata}\n{ir}"
        );
    });
}

#[test]
fn explicit_scoped_terminator_location_covers_generated_branch_exit() {
    let function_source = b"probe :: () {}\n";
    let selected_source = b"first line\nsecond line\nselected statement\n";
    let definition = jai_jir::SourceSpan {
        file: FileId(9971),
        range: TextRange::new(0, b"probe :: () {}".len()),
    };
    let diagnostic = jai_jir::SourceSpan {
        file: FileId(9973),
        range: TextRange::new(12, 19),
    };
    let selected = jai_jir::SourceSpan {
        file: FileId(9972),
        range: TextRange::new(b"first line\nsecond line\n".len(), selected_source.len()),
    };
    let selected_context = debug_source_context(selected.file, "selected.jai", selected_source);
    let diagnostic_context = debug_source_context(
        diagnostic.file,
        "diagnostic.jai",
        b"diagnostic source range",
    );
    let mut types = TypeInterner::new();
    let bool_type = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let condition = constants.intern(ConstantValue::Bool(true));
    let carried = constants.intern(ConstantValue::Integer(17.into()));
    let fallback = constants.intern(ConstantValue::Integer(23.into()));
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(9971),
        jai_semantic_model::ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![s32],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        },
    );
    builder.set_debug(true);
    builder.set_debug_name("probe");
    builder.set_debug_definition(DebugSourcePosition::source(retained_debug_source(
        definition.file,
        "function.jai",
        function_source,
        definition.range,
    )));
    builder
        .install_debug_scopes(vec![(Some(9972), jai_jir::DebugScope {
            id: jai_jir::DebugScopeId(0),
            parent: None,
            location: jai_jir::DebugSourcePosition::buffer(
                jai_jir::SourceSpan {
                    file: selected.file,
                    range: TextRange::new(0, b"first".len()),
                },
                std::sync::Arc::clone(&selected_context),
            )
            .unwrap(),
            kind: jai_jir::DebugScopeKind::Lexical,
            owner: jai_jir::DebugSourceOwner::Authored,
            inlined_at: Vec::new(),
        })])
        .unwrap();
    let lexical_scope = builder
        .debug_scope_for_source(9972)
        .expect("selected lexical scope");
    let entry = builder.create_block();
    let selected_block = builder.create_block();
    let unreachable_block = builder.create_block();
    let condition_value = builder
        .append_constant(entry, bool_type, condition, None)
        .unwrap();
    let carried_value = builder.append_constant(entry, s32, carried, None).unwrap();
    let fallback_value = builder.append_constant(entry, s32, fallback, None).unwrap();
    let selected_value = builder
        .add_block_parameter(selected_block, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder.set_debug_location(jai_jir::DebugLocationOverride::At(
        jai_jir::DebugSourceLocation::authored_buffer(
            selected,
            Some(lexical_scope),
            std::sync::Arc::clone(&selected_context),
        )
        .unwrap(),
    ));
    builder
        .set_terminator(
            entry,
            Terminator::ConditionalBranch {
                condition: condition_value,
                then_target: selected_block,
                then_arguments: vec![carried_value],
                // Distinct values for the same successor require a generated
                // exit on one arm; the other arm branches there directly.
                else_target: selected_block,
                else_arguments: vec![fallback_value],
            },
            Some(
                jai_jir::DebugSourcePosition::buffer(
                    diagnostic,
                    std::sync::Arc::clone(&diagnostic_context),
                )
                .unwrap(),
            ),
        )
        .unwrap();
    builder.set_debug_location(jai_jir::DebugLocationOverride::At(
        jai_jir::DebugSourceLocation::authored_buffer(
            selected,
            Some(lexical_scope),
            std::sync::Arc::clone(&selected_context),
        )
        .unwrap(),
    ));
    builder
        .set_terminator(
            selected_block,
            Terminator::Return {
                values: vec![selected_value],
            },
            Some(
                jai_jir::DebugSourcePosition::buffer(
                    diagnostic,
                    std::sync::Arc::clone(&diagnostic_context),
                )
                .unwrap(),
            ),
        )
        .unwrap();
    builder.set_debug_location(jai_jir::DebugLocationOverride::At(
        jai_jir::DebugSourceLocation::authored_buffer(
            selected,
            Some(lexical_scope),
            std::sync::Arc::clone(&selected_context),
        )
        .unwrap(),
    ));
    builder
        .set_terminator(
            unreachable_block,
            Terminator::Unreachable,
            Some(jai_jir::DebugSourcePosition::buffer(diagnostic, diagnostic_context).unwrap()),
        )
        .unwrap();
    let function = builder.finish().unwrap();

    assert_eq!(
        function.blocks[entry.0 as usize]
            .terminator_metadata()
            .source,
        Some(diagnostic)
    );
    assert_eq!(
        function.blocks[entry.0 as usize]
            .terminator_metadata()
            .debug_location,
        Some(jai_jir::DebugSourceLocation {
            position: jai_jir::DebugSourcePosition::buffer(selected, selected_context).unwrap(),
            scope: Some(lexical_scope),
            owner: jai_jir::DebugSourceOwner::Authored,
        })
    );
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64()),
    )
    .with_debug_info(true)
    .with_debug_documents([
        jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(definition.file, "function.jai", function_source).origin(),
            ),
            path: "function.jai".into(),
        },
        jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(selected.file, "selected.jai", selected_source).origin(),
            ),
            path: "selected.jai".into(),
        },
    ])
    .unwrap()
    .emit_module(&[("probe", &function)])
    .unwrap();
    let branch_exit = ir
        .lines()
        .find(|line| line.trim_start().starts_with("br label %bb1, !dbg !"))
        .expect("generated branch-exit helper")
        .trim();
    let conditional_branch = ir
        .lines()
        .find(|line| line.trim_start().starts_with("br i1 "))
        .expect("conditional branch after generated exit block")
        .trim();
    let branch_location = branch_exit
        .split(", !dbg !")
        .nth(1)
        .expect("generated branch-exit debug metadata");
    let conditional_location = conditional_branch
        .split(", !dbg !")
        .nth(1)
        .expect("conditional branch debug metadata");
    assert_eq!(branch_location, conditional_location);
    let unreachable_line = ir
        .lines()
        .find(|line| line.trim_start().starts_with("unreachable, !dbg !"))
        .expect("selected unreachable terminator location")
        .trim();
    let unreachable_location = unreachable_line
        .split(", !dbg !")
        .nth(1)
        .expect("unreachable debug metadata");
    let metadata = ir
        .lines()
        .find(|line| line.starts_with(&format!("!{branch_location} = !DILocation(")))
        .expect("selected terminator DILocation");
    let unreachable_metadata = ir
        .lines()
        .find(|line| line.starts_with(&format!("!{unreachable_location} = !DILocation(")))
        .expect("selected unreachable DILocation");
    let scope = metadata
        .split("scope: !")
        .nth(1)
        .and_then(|tail| {
            tail.split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .expect("selected lexical scope ID");
    let unreachable_scope = unreachable_metadata
        .split("scope: !")
        .nth(1)
        .and_then(|tail| {
            tail.split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .expect("selected unreachable lexical scope ID");
    assert!(
        metadata.contains("line: 3,")
            && unreachable_metadata.contains("line: 3,")
            && unreachable_scope == scope
            && ir.lines().any(|line| {
                line.starts_with(&format!("!{scope} = distinct !DILexicalBlock("))
                    && line.contains("file: !")
            })
            && ir.contains("filename: \"selected.jai\"")
            && !ir.contains("diagnostic.jai"),
        "selected span/scope were not emitted independently of the diagnostic source:\n\
         {branch_exit}\n{conditional_branch}\n{metadata}\n{ir}"
    );
}

#[test]
fn suppressed_trap_keeps_its_diagnostic_source_out_of_llvm_locations() {
    let signature = jai_semantic_model::ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let source = b"trap_probe :: () {}\ngenerated trap setup\n";
    let body_source = jai_jir::SourceSpan {
        file: FileId(9961),
        range: TextRange::new(0, b"trap_probe :: () {}".len()),
    };
    let diagnostic_source = jai_jir::SourceSpan {
        file: FileId(9961),
        range: TextRange::new(b"trap_probe :: () {}\n".len(), source.len()),
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9961), signature);
    builder.set_debug(true);
    builder.set_runtime(true);
    builder.set_debug_name("trap_probe");
    let context = debug_source_context(body_source.file, "trap.jai", source);
    builder.set_debug_definition(
        DebugSourcePosition::buffer(body_source, std::sync::Arc::clone(&context)).unwrap(),
    );
    let entry = builder.create_block();
    let trap = builder.create_block();
    builder.set_debug_location(jai_jir::DebugLocationOverride::At(
        jai_jir::DebugSourceLocation::authored_buffer(
            body_source,
            None,
            std::sync::Arc::clone(&context),
        )
        .unwrap(),
    ));
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: trap,
                arguments: Vec::new(),
            },
            Some(
                DebugSourcePosition::buffer(body_source, std::sync::Arc::clone(&context)).unwrap(),
            ),
        )
        .unwrap();
    builder.set_debug_location(jai_jir::DebugLocationOverride::Suppress);
    builder
        .set_terminator(
            trap,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(DebugSourcePosition::buffer(diagnostic_source, context).unwrap()),
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(
        function.blocks[trap.0 as usize]
            .terminator_metadata()
            .source,
        Some(diagnostic_source)
    );
    assert_eq!(
        function.blocks[trap.0 as usize]
            .terminator_metadata()
            .debug_location,
        None
    );
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_debug_info(true)
    .with_debug_documents([jai_base::DebugSourceDocument {
        source: std::sync::Arc::clone(
            debug_source_context(FileId(9961), "trap.jai", source).origin(),
        ),
        path: "trap.jai".into(),
    }])
    .unwrap()
    .emit_module(&[("trap_probe", &function)])
    .unwrap();
    let trap_call = ir
        .lines()
        .find(|line| line.contains("call void @llvm.trap()"))
        .expect("trap instruction");
    let location = trap_call
        .split(", !dbg !")
        .nth(1)
        .expect("unattributed trap debug location");
    assert!(
        ir.contains(&format!("!{location} = !DILocation(line: 0,")),
        "suppressed trap inherited its diagnostic source:\n{trap_call}\n{ir}"
    );
    assert!(
        ir.contains("!DILocation(line: 1,"),
        "authored edge location lost:\n{ir}"
    );
}

#[cfg(target_os = "linux")]
fn build_source_debugger_probe() -> (
    jai_test_support::TestRoot,
    std::path::PathBuf,
    std::path::PathBuf,
) {
    let root = jai_test_support::TestRoot::new("source-debugger-probe");
    let source_path = root.join("debugger.jai");
    // Two descriptors must alias before entry. Demand one constant backing;
    // this tests data-image/DWARF delivery, not global copy initialization.
    let source = b"global_value: s32 = 11;\n\
        debug_target :: (parameter: s32) -> s32 #no_context #c_call {\n\
            first: s32 = parameter;\n\
            second: s32 = first + global_value;\n\
            return second;\n\
        }\n\
        backing :: \"backing\";\n\
        #no_reset text_global := backing;\n\
        #no_reset copied_global := backing;\n";
    std::fs::write(&source_path, source).unwrap();
    let program = DebugProgram::standalone(source, "debug_target", false);

    let image = program.data();
    let debug_globals = program.debug_globals(&["global_value", "text_global", "copied_global"]);

    let debug_target_symbol = program.symbol("debug_target");
    let mut function = program.function("debug_target").clone();
    let outer_file = FileId(276);
    let inner_file = FileId(277);
    let bridge_file = FileId(278);
    let outer_source = b"outer_expansion :: () {\n    inner_expansion;\n}\n";
    let inner_source = b"inner_expansion :: () {\n    second: s32 = first + global_value;\n}\n";
    let bridge_source = b"generated_caller :: () {\n    outer_expansion;\n}\n";
    let source_line = |source: &[u8], line: usize| {
        let mut start = 0;
        for _ in 1..line {
            start += source[start..]
                .iter()
                .position(|byte| *byte == b'\n')
                .expect("source line exists")
                + 1;
        }
        let end = start
            + source[start..]
                .iter()
                .position(|byte| *byte == b'\n')
                .unwrap_or(source.len() - start);
        TextRange::new(start, end)
    };
    let caller_location = jai_jir::DebugInlineLocation {
        position: jai_jir::DebugSourcePosition::source(retained_debug_source(
            bridge_file,
            &jai_base::path_to_string(&root.join("bridge_callsite.jai")),
            bridge_source,
            source_line(bridge_source, 2),
        )),
        scope: None,
        owner: jai_jir::DebugSourceOwner::Authored,
    };
    let outer_location = jai_jir::DebugInlineLocation {
        position: jai_jir::DebugSourcePosition::source(retained_debug_source(
            outer_file,
            &jai_base::path_to_string(&root.join("outer_expansion.jai")),
            outer_source,
            source_line(outer_source, 2),
        )),
        scope: None,
        owner: jai_jir::DebugSourceOwner::Authored,
    };
    let outer_scope = jai_jir::DebugScopeId(
        function
            .debug_scopes
            .iter()
            .map(|scope| scope.id.0)
            .max()
            .map_or(0, |id| id + 1),
    );
    let inner_scope = jai_jir::DebugScopeId(outer_scope.0 + 1);
    let outer_source_location = outer_location.position.clone();
    let inner_location = jai_jir::DebugSourcePosition::source(retained_debug_source(
        inner_file,
        &jai_base::path_to_string(&root.join("inner_expansion.jai")),
        inner_source,
        source_line(inner_source, 2),
    ));
    let mut outer_inlined_at = caller_location.clone();
    outer_inlined_at.scope = None;
    function.debug_scopes.push(jai_jir::DebugScope {
        id: outer_scope,
        parent: None,
        location: outer_source_location,
        kind: jai_jir::DebugScopeKind::Expansion {
            name: "outer_expansion".into(),
            kind: jai_jir::DebugExpansionKind::OrdinaryMacro,
        },
        owner: jai_jir::DebugSourceOwner::Authored,
        inlined_at: vec![outer_inlined_at],
    });
    let mut inner_inlined_at = outer_location;
    inner_inlined_at.scope = Some(outer_scope);
    function.debug_scopes.push(jai_jir::DebugScope {
        id: inner_scope,
        parent: Some(outer_scope),
        location: inner_location.clone(),
        kind: jai_jir::DebugScopeKind::Expansion {
            name: "inner_expansion".into(),
            kind: jai_jir::DebugExpansionKind::OrdinaryMacro,
        },
        owner: jai_jir::DebugSourceOwner::Expansion(outer_scope),
        inlined_at: vec![inner_inlined_at, caller_location],
    });
    let caller_line = source_line(source, 4);
    let mut remapped_instructions = 0;
    for entry in &mut function.source_map {
        if entry.span.file == program.source.source.id
            && entry.span.range.start >= caller_line.start
            && entry.span.range.start < caller_line.end
        {
            entry.span = inner_location.span();
            entry.location.position = inner_location.clone();
            entry.location.scope = Some(inner_scope);
            remapped_instructions += 1;
        }
    }
    assert!(remapped_instructions > 0, "second-line instructions exist");
    for variable in &mut function.debug_variables {
        if variable.name == "second" {
            variable.declared_at = inner_location.clone();
        }
    }
    let debug_files = [
        program.document(&source_path),
        jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(
                    outer_file,
                    &jai_base::path_to_string(&root.join("outer_expansion.jai")),
                    outer_source,
                )
                .origin(),
            ),
            path: root.join("outer_expansion.jai"),
        },
        jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(
                    inner_file,
                    &jai_base::path_to_string(&root.join("inner_expansion.jai")),
                    inner_source,
                )
                .origin(),
            ),
            path: root.join("inner_expansion.jai"),
        },
        jai_base::DebugSourceDocument {
            source: std::sync::Arc::clone(
                debug_source_context(
                    bridge_file,
                    &jai_base::path_to_string(&root.join("bridge_callsite.jai")),
                    bridge_source,
                )
                .origin(),
            ),
            path: root.join("bridge_callsite.jai"),
        },
    ];
    std::fs::write(root.join("outer_expansion.jai"), outer_source).unwrap();
    std::fs::write(root.join("inner_expansion.jai"), inner_source).unwrap();
    std::fs::write(root.join("bridge_callsite.jai"), bridge_source).unwrap();
    let ir = {
        program
            .emitter()
            .with_loaded_llvm_debug_producer()
            .expect("load LLVM for the debug object")
            .with_debug_documents(debug_files)
            .unwrap()
            .with_data_image(image)
            .with_debug_globals(debug_globals)
            .object_fixture(
                &[(debug_target_symbol.as_str(), &function)],
                &Default::default(),
            )
            .expect("debug probe LLVM module")
    };
    let llvm_object = root.join("debugger.o");
    std::fs::write(&llvm_object, &ir.object).unwrap();
    let startup_source = root.join("start.s");
    let startup_object = root.join("start.o");
    let startup = format!(
        ".text\n.globl _start\n.type _start,@function\n_start:\n\
         mov $73, %edi\n\
         call {debug_target_symbol}\n\
         mov %eax, %edi\n\
         mov $60, %eax\n\
         syscall\n"
    );
    std::fs::write(&startup_source, startup).unwrap();
    let clang = jai_test_support::require_llvm_tool("clang");
    let assemble = std::process::Command::new(clang)
        .args(["-c"])
        .arg(&startup_source)
        .arg("-o")
        .arg(&startup_object)
        .output()
        .unwrap();
    assert!(
        assemble.status.success(),
        "startup assembly failed: {}",
        String::from_utf8_lossy(&assemble.stderr)
    );
    let executable = root.join("debugger");
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(llvm_object);
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object);
    plan.startup = Some(startup);
    plan.keep_debug_info = true;
    required_linker().link(&plan).expect("link debug probe");
    assert_eq!(
        std::process::Command::new(&executable)
            .status()
            .unwrap()
            .code(),
        Some(84),
        "debug probe computes parameter 73 + global 11"
    );
    (root, source_path, executable)
}

#[cfg(target_os = "linux")]
#[test]
fn gdb_and_lldb_show_named_source_values_types_and_step_in_order() {
    let (_root, source_path, executable) =
        jai_base::run_on_compiler_stack(build_source_debugger_probe);
    let gdb = jai_test_support::resolve_external_tool("gdb").expect("GDB is required");
    let gdb_name_break = std::process::Command::new(&gdb)
        .args(["--batch", "--nx", "--quiet"])
        .arg("-ex")
        .arg("set pagination off")
        .arg("-ex")
        .arg("set disable-randomization off")
        .arg("-ex")
        .arg("break debug_target")
        .arg("-ex")
        .arg("starti")
        .arg("-ex")
        .arg("printf \"entry_global=%d\\n\", global_value")
        .arg("-ex")
        .arg("printf \"entry_copy_count=%lld\\n\", copied_global.count")
        .arg("-ex")
        .arg("printf \"entry_copy_alias=%d\\n\", copied_global.data == text_global.data")
        .arg("-ex")
        .arg("continue")
        .arg("-ex")
        .arg("info args")
        .arg("-ex")
        .arg("print parameter")
        .arg("--args")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        gdb_name_break.status.success(),
        "GDB name breakpoint failed: {}",
        String::from_utf8_lossy(&gdb_name_break.stderr)
    );
    let gdb_name_break = String::from_utf8_lossy(&gdb_name_break.stdout);
    for expected in [
        "Breakpoint 1",
        "debug_target",
        "parameter = 73",
        "entry_global=11",
        "entry_copy_count=7",
        "entry_copy_alias=1",
    ] {
        assert!(
            gdb_name_break.contains(expected),
            "GDB name breakpoint omitted {expected}:\n{gdb_name_break}"
        );
    }
    let source_line = |line| format!("{}:{line}", source_path.display());
    let gdb = std::process::Command::new(gdb)
        .args(["--batch", "--nx", "--quiet"])
        .arg("-ex")
        .arg("set pagination off")
        .arg("-ex")
        .arg("set disable-randomization off")
        .arg("-ex")
        .arg(format!("break {}", source_line(3)))
        .arg("-ex")
        .arg("run")
        .arg("-ex")
        .arg("frame")
        .arg("-ex")
        .arg("step")
        .arg("-ex")
        .arg("frame")
        .arg("-ex")
        .arg("step")
        .arg("-ex")
        .arg("frame")
        .arg("-ex")
        .arg("step")
        .arg("-ex")
        .arg("frame")
        .arg("-ex")
        .arg("bt")
        .arg("-ex")
        .arg("next")
        .arg("-ex")
        .arg("frame")
        .arg("-ex")
        .arg("info args")
        .arg("-ex")
        .arg("info locals")
        .arg("-ex")
        .arg("whatis parameter")
        .arg("-ex")
        .arg("whatis first")
        .arg("-ex")
        .arg("whatis second")
        .arg("-ex")
        .arg("info variables global_value")
        .arg("-ex")
        .arg("whatis global_value")
        .arg("-ex")
        .arg("print parameter")
        .arg("-ex")
        .arg("print first")
        .arg("-ex")
        .arg("print second")
        .arg("-ex")
        .arg("print global_value")
        .arg("-ex")
        .arg("bt")
        .arg("-ex")
        .arg("continue")
        .arg("--args")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        gdb.status.success(),
        "GDB failed: {}",
        String::from_utf8_lossy(&gdb.stderr)
    );
    let gdb = String::from_utf8_lossy(&gdb.stdout);
    let gdb_line3 = gdb.find("debugger.jai:3").expect("GDB source line 3");
    let gdb_callsite = gdb
        .find("bridge_callsite.jai:2")
        .expect("GDB call-site frame in the other source file");
    let gdb_outer_frame = gdb
        .find("outer_expansion ()")
        .expect("GDB outer expansion frame");
    let gdb_outer_line = gdb
        .find("outer_expansion.jai:2")
        .expect("GDB outer expansion source line");
    let gdb_inner_frame = gdb
        .find("inner_expansion ()")
        .expect("GDB inner expansion frame");
    let gdb_expansion = gdb
        .find("inner_expansion.jai:2")
        .unwrap_or_else(|| panic!("GDB omitted expanded source line:\n{gdb}"));
    let gdb_line5 = gdb.find("debugger.jai:5").expect("GDB source line 5");
    assert!(
        gdb_line3 < gdb_callsite
            && gdb_callsite < gdb_outer_frame
            && gdb_outer_frame < gdb_outer_line
            && gdb_outer_line < gdb_inner_frame
            && gdb_inner_frame < gdb_expansion
            && gdb_expansion < gdb_line5,
        "GDB cross-file stepping order:\n{gdb}"
    );
    for expected in [
        "debug_target",
        "parameter = 73",
        "first = 73",
        "second = 84",
        "s32 global_value;",
        "$4 = 11",
        "type = s32",
    ] {
        assert!(gdb.contains(expected), "GDB omitted {expected}:\n{gdb}");
    }

    let lldb = jai_test_support::resolve_external_tool("lldb").expect("LLDB is required");
    let lldb_name_break = std::process::Command::new(&lldb)
        .args(["--batch", "--no-lldbinit"])
        .arg("-o")
        .arg("settings set target.disable-aslr false")
        .arg("-o")
        .arg("breakpoint set --name debug_target")
        .arg("-o")
        .arg("process launch --stop-at-entry")
        .arg("-o")
        .arg("target variable global_value")
        .arg("-o")
        .arg("target variable copied_global.count")
        .arg("-o")
        .arg("expression -- (int)(copied_global.data == text_global.data)")
        .arg("-o")
        .arg("continue")
        .arg("-o")
        .arg("frame variable --show-types parameter")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        lldb_name_break.status.success(),
        "LLDB name breakpoint failed: {}",
        String::from_utf8_lossy(&lldb_name_break.stderr)
    );
    let lldb_name_break = String::from_utf8_lossy(&lldb_name_break.stdout);
    for expected in [
        "Breakpoint 1",
        "debug_target",
        "parameter = 73",
        "global_value = 11",
        "copied_global.count = 7",
        "(int) $0 = 1",
    ] {
        assert!(
            lldb_name_break.contains(expected),
            "LLDB name breakpoint omitted {expected}:\n{lldb_name_break}"
        );
    }
    let lldb = std::process::Command::new(lldb)
        .args(["--batch", "--no-lldbinit"])
        .arg("-o")
        .arg("settings set target.disable-aslr false")
        .arg("-o")
        .arg("breakpoint set --file debugger.jai --line 3")
        .arg("-o")
        .arg("run")
        .arg("-o")
        .arg("frame info")
        .arg("-o")
        .arg("step")
        .arg("-o")
        .arg("frame info")
        .arg("-o")
        .arg("step")
        .arg("-o")
        .arg("frame info")
        .arg("-o")
        .arg("step")
        .arg("-o")
        .arg("frame info")
        .arg("-o")
        .arg("bt")
        .arg("-o")
        .arg("next")
        .arg("-o")
        .arg("frame info")
        .arg("-o")
        .arg("frame variable --show-types parameter first second global_value")
        .arg("-o")
        .arg("expression -- global_value")
        .arg("-o")
        .arg("bt")
        .arg("-o")
        .arg("continue")
        .arg(&executable)
        .output()
        .unwrap();
    assert!(
        lldb.status.success(),
        "LLDB failed: {}",
        String::from_utf8_lossy(&lldb.stderr)
    );
    let lldb = String::from_utf8_lossy(&lldb.stdout);
    let lldb_line3 = lldb.find("debugger.jai:3").expect("LLDB source line 3");
    let lldb_callsite = lldb
        .find("bridge_callsite.jai:2")
        .unwrap_or_else(|| panic!("LLDB omitted call-site source line:\n{lldb}"));
    let lldb_outer_frame = lldb
        .lines()
        .find(|line| line.contains("outer_expansion") && line.trim_start().starts_with("frame #"))
        .expect("LLDB outer expansion frame");
    let lldb_outer_index = lldb.find(lldb_outer_frame).unwrap();
    let lldb_inner_frame = lldb
        .lines()
        .find(|line| line.contains("inner_expansion") && line.trim_start().starts_with("frame #"))
        .expect("LLDB inner expansion frame");
    let lldb_inner_index = lldb.find(lldb_inner_frame).unwrap();
    let lldb_expansion = lldb
        .find("inner_expansion.jai:2")
        .unwrap_or_else(|| panic!("LLDB omitted expanded source line:\n{lldb}"));
    let lldb_line5 = lldb.find("debugger.jai:5").expect("LLDB source line 5");
    assert!(
        lldb_line3 < lldb_callsite
            && lldb_callsite < lldb_outer_index
            && lldb_outer_index < lldb_inner_index
            && lldb_inner_index < lldb_expansion
            && lldb_expansion < lldb_line5,
        "LLDB cross-file stepping order:\n{lldb}"
    );
    for expected in [
        "debug_target",
        "parameter",
        "first",
        "second",
        "global_value",
        "s32",
        "(s32) parameter = 73",
        "(s32) first = 73",
        "(s32) second = 84",
        "$0 = 11",
    ] {
        assert!(lldb.contains(expected), "LLDB omitted {expected}:\n{lldb}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn llvm_dwarfdump_reports_source_variables_and_line_rows() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"global_value: s32 = 11;\n\
            debug_target :: (parameter: s32) -> s32 #no_context #c_call {\n\
                first: s32 = parameter;\n\
                second: s32 = first + global_value;\n\
                return second;\n\
            }\n";
        let program = DebugProgram::standalone(source, "debug_target", false);

        let image = program.data();
        let debug_globals = program.debug_globals(&["global_value"]);
        let function = program.function("debug_target");
        let root = jai_test_support::TestRoot::new("llvm-dwarfdump-source-debug");
        let source_path = root.join("debugger.jai");
        std::fs::write(&source_path, source).unwrap();
        let debug_file = program.document(&source_path);

        let ir = program
            .emitter()
            .with_loaded_llvm_debug_producer()
            .expect("load LLVM for the debug object")
            .with_debug_documents([debug_file])
            .unwrap()
            .with_data_image(image)
            .with_debug_globals(debug_globals)
            .object_fixture(
                &[("debug_target", function)],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
        let object = root.join("debugger.o");
        std::fs::write(&object, &ir.object).unwrap();
        let dwarfdump = jai_test_support::resolve_external_tool("llvm-dwarfdump")
            .expect("llvm-dwarfdump is required for native debug acceptance");
        let info = std::process::Command::new(&dwarfdump)
            .arg("--debug-info")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            info.status.success(),
            "llvm-dwarfdump --debug-info failed: {}",
            String::from_utf8_lossy(&info.stderr)
        );
        let info = String::from_utf8_lossy(&info.stdout);
        assert!(
            info.contains(&expected_loaded_llvm_producer()),
            "LLVM object did not report the version from its loaded library:\n{info}"
        );
        for expected in [
            "debug_target",
            "DW_TAG_formal_parameter",
            "parameter",
            "DW_TAG_variable",
            "first",
            "second",
            "global_value",
            "s32",
        ] {
            assert!(
                info.contains(expected),
                "DWARF info is missing {expected}:\n{info}"
            );
        }
        let lines = std::process::Command::new(&dwarfdump)
            .arg("--debug-line")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            lines.status.success(),
            "llvm-dwarfdump --debug-line failed: {}",
            String::from_utf8_lossy(&lines.stderr)
        );
        let lines = String::from_utf8_lossy(&lines.stdout);
        assert!(
            lines.contains("debugger.jai"),
            "line table omitted its source file:\n{lines}"
        );
        let line_rows = lines
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                let address = fields.next()?;
                address
                    .starts_with("0x")
                    .then(|| fields.next()?.parse::<u32>().ok())
                    .flatten()
            })
            .collect::<BTreeSet<_>>();
        for source_line in [3, 4, 5] {
            assert!(
                line_rows.contains(&source_line),
                "line table has no row for source line {source_line}:\n{lines}"
            );
        }
    });
}

#[cfg(target_os = "linux")]
#[test]
fn hashed_source_procedure_keeps_names_and_parameter_locations_after_spills() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"debug_target :: (parameter: s32, secondary: s32) -> s32 {\n\
            first: s32 = parameter;\n\
            return first + secondary;\n\
        }\n";
        let program = DebugProgram::standalone(source, "debug_target", true);

        let symbol = program.symbol("debug_target");
        assert!(
            symbol != "debug_target",
            "the test must use the production linker symbol, not the source name"
        );
        let mut function = program.function("debug_target").clone();
        fixture::spill_before_trace(&mut function);
        let parameters = function
            .debug_variables
            .iter()
            .filter(|binding| {
                matches!(binding.binding, jai_jir::DebugVariableBinding::Storage {
                    kind: jai_jir::DebugVariableKind::Parameter { .. },
                    ..
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(parameters.len(), 2, "source parameters: {parameters:?}");

        let root = jai_test_support::TestRoot::new("hashed-source-procedure-debug");
        let source_path = root.join("debugger.jai");
        std::fs::write(&source_path, source).unwrap();
        let debug_file = program.document(&source_path);

        let ir = program
            .emitter()
            .with_data_image(program.data())
            .with_loaded_llvm_debug_producer()
            .expect("load LLVM for the debug object")
            .with_debug_documents([debug_file])
            .unwrap()
            .object_fixture(&[(&symbol, &function)], &LlvmCodegenOptions::default())
            .expect("debug_target LLVM module");

        let procedure_start = ir
            .find(&format!("define void @{symbol}("))
            .expect("hashed debug_target definition");
        let procedure_end = procedure_start + ir[procedure_start..].find("\n}").unwrap();
        let procedure_ir = &ir[procedure_start..procedure_end];
        for alloca in procedure_ir
            .lines()
            .filter(|line| line.contains(" = alloca "))
        {
            assert!(
                !alloca.contains("!dbg"),
                "stack allocation has a debug location: {alloca}\nLLVM IR:\n{ir}"
            );
        }
        for parameter in &parameters {
            let row = ir
                .lines()
                .find(|line| {
                    line.contains(&format!(
                        "!DILocalVariable(name: \"{}\", arg:",
                        parameter.name
                    ))
                })
                .unwrap();
            let id = debug_metadata_id(row);
            let records = procedure_ir
                .match_indices("#dbg_value(")
                .filter_map(|(pos, _)| {
                    let row = procedure_ir[pos..].lines().next()?;
                    row.contains(&format!(", !{id},")).then_some((pos, row))
                })
                .collect::<Vec<_>>();
            let (entry_pos, entry) = records
                .iter()
                .copied()
                .find(|(_, l)| l.contains("!DIExpression()") && !l.contains("poison"))
                .expect("incoming parameter debug value");
            let (home_pos, home) = records
                .iter()
                .copied()
                .find(|(_, l)| l.contains("!DIExpression(DW_OP_deref)"))
                .expect("parameter stack-home record");
            let incoming = entry.split_once('(').unwrap().1.split_once(',').unwrap().0;
            let dest = home.split_once('(').unwrap().1.split_once(',').unwrap().0;
            let store = procedure_ir
                .match_indices(&format!("store {incoming}, {dest},"))
                .next()
                .expect("parameter value spilled to its advertised home")
                .0;
            assert!(entry_pos < store && store < home_pos, "{procedure_ir}");
            assert!(
                !procedure_ir[store..]
                    .lines()
                    .next()
                    .unwrap()
                    .contains("!dbg")
            );
            for record in [entry, home] {
                let loc = record.rsplit_once(", !").unwrap().1.trim_end_matches(')');
                assert!(
                    ir.contains(&format!("!{loc} = !DILocation(line: 0,")),
                    "{record}"
                );
            }
            assert!(!procedure_ir.contains("#dbg_declare("));
        }
        let subprogram = ir
            .lines()
            .find(|line| line.contains("!DISubprogram(name: \"debug_target\""))
            .expect("source-named subprogram");
        assert!(
            !subprogram.contains("linkageName:"),
            "source subprogram exposes the hashed linker name: {subprogram}"
        );
        assert!(
            subprogram.contains("scopeLine: 1"),
            "source subprogram should retain its authored declaration line for function entry: \
             {subprogram}"
        );

        let object = root.join("debugger.o");
        std::fs::write(&object, &ir.object).unwrap();
        let dwarfdump = jai_test_support::resolve_external_tool("llvm-dwarfdump")
            .expect("llvm-dwarfdump is required for native debug acceptance");
        let info = std::process::Command::new(&dwarfdump)
            .arg("--debug-info")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            info.status.success(),
            "llvm-dwarfdump --debug-info failed: {}",
            String::from_utf8_lossy(&info.stderr)
        );
        let info = String::from_utf8_lossy(&info.stdout);
        let target_subprogram = info
            .split("DW_TAG_subprogram")
            .skip(1)
            .find(|die| die.contains("DW_AT_name\t(\"debug_target\")"))
            .expect("debug_target subprogram DIE");
        let target_header = target_subprogram
            .split("DW_TAG_formal_parameter")
            .next()
            .expect("debug_target subprogram header");
        assert!(
            !target_header.contains("DW_AT_linkage_name"),
            "debug_target DIE exposes its hashed linker name:\n{target_header}"
        );
        assert!(
            target_header.contains(&source_path.display().to_string())
                && target_header.contains("DW_AT_decl_line\t(1)"),
            "debug_target declaration location is incorrect:\n{target_header}"
        );
        let dwarf_address = |attribute: &str| {
            let line = target_header
                .lines()
                .find(|line| line.contains(attribute))
                .unwrap_or_else(|| panic!("missing {attribute}:\n{target_header}"));
            let address = line
                .split_once("(0x")
                .and_then(|(_, value)| value.split_once(')').map(|(address, _)| address))
                .expect("DWARF address");
            u64::from_str_radix(address, 16).expect("hexadecimal DWARF address")
        };
        let low_pc = dwarf_address("DW_AT_low_pc");
        let high_pc_value = dwarf_address("DW_AT_high_pc");
        let high_pc = if high_pc_value > low_pc {
            high_pc_value
        } else {
            low_pc + high_pc_value
        };
        assert!(
            high_pc > low_pc,
            "invalid subprogram range:\n{target_header}"
        );
        for name in ["parameter", "secondary"] {
            let parameter_die = target_subprogram
                .split("DW_TAG_formal_parameter")
                .skip(1)
                .find(|die| die.contains(&format!("DW_AT_name\t(\"{name}\")")))
                .unwrap_or_else(|| panic!("missing parameter `{name}` in DWARF:\n{info}"));
            let parameter_header = parameter_die
                .lines()
                .take_while(|line| !line.contains("DW_TAG_"))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                parameter_header.contains("\"s32\"")
                    && parameter_header.contains(&source_path.display().to_string())
                    && parameter_header.contains("DW_AT_decl_line\t(1)")
                    && parameter_header.contains("DW_OP_reg")
                    && parameter_header.contains("DW_OP_breg7"),
                "parameter `{name}` has incorrect source type, declaration, or location lifetime:\n\
                 {parameter_header}"
            );
        }
        let verify = std::process::Command::new(&dwarfdump)
            .arg("--verify")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            verify.status.success(),
            "llvm-dwarfdump --verify failed: {}",
            String::from_utf8_lossy(&verify.stdout)
        );
        let lines = std::process::Command::new(&dwarfdump)
            .arg("--debug-line")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            lines.status.success(),
            "llvm-dwarfdump --debug-line failed: {}",
            String::from_utf8_lossy(&lines.stderr)
        );
        let lines = String::from_utf8_lossy(&lines.stdout);
        let source_rows = lines
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                let address = fields.next()?.strip_prefix("0x")?;
                let address = u64::from_str_radix(address, 16).ok()?;
                let source_line = fields.next()?.parse::<u32>().ok()?;
                let _column = fields.next()?;
                let _file = fields.next()?;
                let flags = fields.collect::<Vec<_>>().join(" ");
                (address >= low_pc
                    && address < high_pc
                    && source_line != 0
                    && flags.split_whitespace().any(|flag| flag == "is_stmt"))
                .then_some((address, source_line, flags))
            })
            .collect::<Vec<_>>();
        let first_body_statement = source_rows
            .iter()
            .find(|(address, source_line, _)| *address > low_pc && *source_line == 2)
            .unwrap_or_else(|| {
                panic!(
                    "no executable body statement row follows generated setup at \
                     low_pc=0x{low_pc:x}:\n{lines}"
                )
            });
        assert!(
            first_body_statement.2.contains("prologue_end"),
            "generated setup must finish before the first statement: \
             body={first_body_statement:?}\n{lines}"
        );
    });
}

#[cfg(target_os = "linux")]
#[test]
fn emits_entry_parameter_values_for_aggregate_variadic_and_lambda_parameters() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Wide :: struct { a, b, c, d: s64; }\n\
            Wide_Bytes :: [4]s64;\n\
            take_wide :: (value: Wide) -> s64 {\n\
                bytes := cast,force(Wide_Bytes) value;\n\
                return bytes[3];\n\
            }\n\
            take_variadic :: (values: ..s64) -> s64 { return values[0] + values[1]; }\n\
            main :: () -> s32 {\n\
                wide: Wide = .{a = 1, b = 2, c = 3, d = 4};\n\
                wide_result := take_wide(wide);\n\
                variadic_result := take_variadic(23, 29);\n\
                callback := (value: s64) -> s64 { return value + 2; };\n\
                lambda_result := callback(37);\n\
                return cast(s32) (wide_result + variadic_result + lambda_result);\n\
            }\n";
        let program = DebugProgram::new(source, "main");

        let wide_declaration = "take_wide";
        let wide_symbol = program.symbol(wide_declaration);
        let wide_function = program.function(wide_declaration).clone();

        let variadic_declaration = "take_variadic";
        let variadic_symbol = program.symbol(variadic_declaration);
        let variadic_function = program.function(variadic_declaration).clone();

        let lambdas: Vec<_> = program.named_functions("<anonymous>").collect();
        assert_eq!(lambdas.len(), 1, "one procedure literal");
        let lambda_function = lambdas[0].clone();
        let lambda_name = lambda_function
            .debug_name
            .clone()
            .expect("generated lambda source name");

        let lambda_symbol = "debug_lambda_parameter".to_owned();
        let functions = [
            (wide_symbol, wide_function),
            (variadic_symbol, variadic_function),
            (lambda_symbol, lambda_function),
        ];
        let definitions = functions
            .iter()
            .map(|(symbol, function)| (symbol.as_str(), function))
            .collect::<Vec<_>>();
        let root = jai_test_support::TestRoot::new("debug-entry-parameter-abi-shapes");
        let source_path = root.join("typed_parameters.jai");
        std::fs::write(&source_path, source).unwrap();
        let debug_file = program.document(&source_path);

        let ir = program
            .emitter()
            .with_loaded_llvm_debug_producer()
            .expect("load LLVM for the debug object")
            .with_debug_documents([debug_file])
            .unwrap()
            .object_fixture(&definitions, &LlvmCodegenOptions::default())
            .expect("LLVM module with aggregate, variadic, and lambda parameters");

        for (function_name, symbol, function, parameter_name) in [
            (
                "take_wide",
                functions[0].0.as_str(),
                &functions[0].1,
                "value",
            ),
            (
                "take_variadic",
                functions[1].0.as_str(),
                &functions[1].1,
                "values",
            ),
            (
                lambda_name.as_str(),
                functions[2].0.as_str(),
                &functions[2].1,
                "value",
            ),
        ] {
            let parameter = function
                .debug_variables
                .iter()
                .find(|binding| {
                    binding.name == parameter_name
                        && matches!(binding.binding, jai_jir::DebugVariableBinding::Storage {
                            kind: jai_jir::DebugVariableKind::Parameter { .. },
                            ..
                        })
                })
                .unwrap_or_else(|| {
                    panic!("missing `{parameter_name}` debug parameter in `{function_name}`")
                });
            let jai_jir::DebugVariableBinding::Storage {
                kind: jai_jir::DebugVariableKind::Parameter { incoming_value, .. },
                available_after,
                place: parameter_place,
            } = parameter.binding
            else {
                unreachable!("selected a parameter debug variable");
            };
            let entry = function.blocks.first().expect("parameter function entry");
            assert!(
                entry
                    .parameters
                    .iter()
                    .any(|entry_parameter| entry_parameter.value == incoming_value),
                "`{parameter_name}` incoming value %v{} is not in the entry block of `{function_name}`",
                incoming_value.0
            );
            assert_eq!(
                function.values[incoming_value.0 as usize].ty, parameter.ty,
                "`{parameter_name}` incoming value does not have its declared debug type"
            );
            let available_after =
                available_after.expect("source parameter is materialized in a stack place");
            assert!(
                matches!(
                    function.instructions[available_after.0 as usize].kind,
                    InstructionKind::Store { place, value }
                        if place == parameter_place && value == incoming_value
                ),
                "`{parameter_name}` stack home is not initialized from its incoming value"
            );

            let symbol_offset = ir
                .find(&format!("@{symbol}"))
                .unwrap_or_else(|| panic!("missing emitted symbol `{symbol}`"));
            let procedure_start = ir[..symbol_offset]
                .rfind("define ")
                .expect("function definition");
            let procedure_end =
                symbol_offset + ir[symbol_offset..].find("\n}").expect("function end");
            let procedure_ir = &ir[procedure_start..procedure_end];
            let definition = procedure_ir.lines().next().unwrap();
            if function_name == "take_wide" {
                assert!(
                    definition.contains("ptr noalias noundef align 8 dereferenceable(32)")
                        && !definition.contains("byval("),
                    "{definition}"
                );
            }
            let subprogram = definition
                .split_once("!dbg !")
                .unwrap()
                .1
                .split_whitespace()
                .next()
                .unwrap();
            let row = ir
                .lines()
                .find(|line| {
                    line.contains(&format!(
                        "!DILocalVariable(name: \"{parameter_name}\", arg:"
                    )) && line.contains(&format!("scope: !{subprogram},"))
                })
                .expect("formal owned by this subprogram");
            let id = debug_metadata_id(row);
            let entry_value = procedure_ir
                .lines()
                .find(|line| {
                    line.contains("#dbg_value(")
                        && line.contains(&format!(", !{id},"))
                        && !line.contains("poison")
                })
                .expect("parameter available at entry");
            let location_id = entry_value
                .rsplit_once(", !")
                .unwrap()
                .1
                .trim_end_matches(')');
            assert!(
                ir.lines().any(|line| {
                    line.starts_with(&format!("!{location_id} = !DILocation(line: 0,"))
                }),
                "`{parameter_name}` entry value creates a premature source row:\n{entry_value}\n{ir}"
            );
        }

        let object = root.join("typed_parameters.o");
        std::fs::write(&object, &ir.object).unwrap();
        let dwarfdump = jai_test_support::resolve_external_tool("llvm-dwarfdump")
            .expect("llvm-dwarfdump is required for native debug acceptance");
        let info = std::process::Command::new(&dwarfdump)
            .arg("--debug-info")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            info.status.success(),
            "llvm-dwarfdump --debug-info failed: {}",
            String::from_utf8_lossy(&info.stderr)
        );
        let info = String::from_utf8_lossy(&info.stdout);
        for (function_name, parameter_name) in [
            ("take_wide", "value"),
            ("take_variadic", "values"),
            (lambda_name.as_str(), "value"),
        ] {
            let procedure = info
                .split("DW_TAG_subprogram")
                .skip(1)
                .find(|die| die.contains(&format!("DW_AT_name\t(\"{function_name}\")")))
                .unwrap_or_else(|| panic!("missing `{function_name}` subprogram DIE:\n{info}"));
            let parameter = procedure
                .split("DW_TAG_formal_parameter")
                .skip(1)
                .find(|die| die.contains(&format!("DW_AT_name\t(\"{parameter_name}\")")))
                .unwrap_or_else(|| {
                    panic!("missing `{parameter_name}` formal DIE in `{function_name}`:\n{info}")
                });
            let header = parameter
                .lines()
                .take_while(|line| !line.contains("DW_TAG_"))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                header.contains("DW_AT_location"),
                "`{parameter_name}` in `{function_name}` has no DWARF location:\n{header}"
            );
        }
        let verify = std::process::Command::new(&dwarfdump)
            .arg("--verify")
            .arg(&object)
            .output()
            .unwrap();
        assert!(
            verify.status.success(),
            "llvm-dwarfdump --verify failed: {}",
            String::from_utf8_lossy(&verify.stdout)
        );
    });
}
