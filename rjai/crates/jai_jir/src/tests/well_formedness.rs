//! Structural well-formedness of blocks, terminators, value definitions and instruction results.

use super::*;

fn debug_test_context(file: jai_base::FileId) -> std::sync::Arc<jai_base::SourceCoordinateContext> {
    let path = format!("debug-{}.jai", file.0);
    let bytes = [b' '; 128];
    let source = jai_base::SourceFile {
        id: file,
        path: path.clone(),
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(1),
        source: std::sync::Arc::from(bytes.as_slice()),
        lines: jai_base::LineIndex::new(&bytes),
        origin: None,
    };
    let owner = jai_test_support::standalone_owner_from_fingerprints(
        jai_base::UnitId(0),
        file,
        jai_base::UnitFingerprint::physical(&path, "test", "host", "user"),
        jai_base::UnitInstanceFingerprint::standalone(&path, "test", "host", "user"),
    );
    std::sync::Arc::new(
        jai_base::SourceAdmissionProjection::identity(std::sync::Arc::new(source), &[])
            .unwrap()
            .bind(owner)
            .unwrap(),
    )
}

fn debug_test_position(span: SourceSpan) -> DebugSourcePosition {
    DebugSourcePosition::buffer(span, debug_test_context(span.file)).unwrap()
}

fn debug_test_scope(kind: DebugScopeKind) -> DebugScope {
    DebugScope {
        id: DebugScopeId(0),
        parent: None,
        location: debug_test_position(SourceSpan {
            file: jai_base::FileId(1),
            range: jai_base::TextRange::new(0, 1),
        }),
        kind,
        owner: DebugSourceOwner::Authored,
        inlined_at: Vec::new(),
    }
}

fn debug_test_function(scopes: Vec<DebugScope>) -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(702), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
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

#[test]
fn builds_and_prints_deterministic_block_argument_ir() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let constant = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    let sum = builder
        .append_binary(
            entry,
            TypeId(1),
            value,
            constant,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.verify().is_ok());
    assert_eq!(function.print(), function.print());
    assert!(function.print().contains("bb0(%v0:t1)"));
}

#[test]
fn verifier_rejects_unstable_duplicate_and_wrong_kind_debug_scope_ids() {
    let mut function = debug_test_function(vec![
        debug_test_scope(DebugScopeKind::Lexical),
        debug_test_scope(DebugScopeKind::Lexical),
    ]);
    function.debug_scopes[1].id = DebugScopeId(0);

    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::DebugScopeUnstableId {
            scope: DebugScopeId(0),
            expected: 1,
            actual: 0,
        }
    )));
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::DebugScopeDuplicateId {
            scope: DebugScopeId(0)
        }
    )));

    for expose in [false, true] {
        let error = DebugProjection::new(&function, expose).unwrap_err();
        assert!(error.contains("DebugScopeUnstableId"), "{error}");
    }

    let mut function = debug_test_function(vec![debug_test_scope(DebugScopeKind::Lexical)]);
    function.debug_scopes[0].owner = DebugSourceOwner::Expansion(DebugScopeId(0));
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::DebugScopeOwnerWrongKind {
            edge: VerifyDebugEdge::ScopeOwner,
            target: DebugScopeId(0),
            ..
        }
    )));
}

#[test]
fn verifier_keeps_first_duplicate_scope_and_reports_each_later_row_edge_in_order() {
    for first_is_expansion in [false, true] {
        let first_kind = if first_is_expansion {
            DebugScopeKind::Expansion {
                name: "first".into(),
                kind: DebugExpansionKind::OrdinaryMacro,
            }
        } else {
            DebugScopeKind::Lexical
        };
        let second_kind = if first_is_expansion {
            DebugScopeKind::Lexical
        } else {
            DebugScopeKind::Expansion {
                name: "second".into(),
                kind: DebugExpansionKind::OrdinaryMacro,
            }
        };
        let mut function = debug_test_function(vec![
            debug_test_scope(first_kind),
            debug_test_scope(second_kind),
            debug_test_scope(DebugScopeKind::Lexical),
        ]);
        function.debug_scopes[1].id = DebugScopeId(0);
        function.debug_scopes[1].parent = Some(DebugScopeId(99));
        function.debug_scopes[1].owner = DebugSourceOwner::Expansion(DebugScopeId(0));
        function.debug_scopes[1]
            .inlined_at
            .push(DebugInlineLocation {
                position: debug_test_position(SourceSpan {
                    file: jai_base::FileId(2),
                    range: jai_base::TextRange::new(2, 4),
                }),
                scope: Some(DebugScopeId(98)),
                owner: DebugSourceOwner::Expansion(DebugScopeId(0)),
            });

        let expected_wrong_kind = !first_is_expansion;
        let mut expected = vec![
            VerifyError::at_function(SignatureId(702), VerifyErrorKind::DebugScopeUnstableId {
                scope: DebugScopeId(0),
                expected: 1,
                actual: 0,
            }),
            VerifyError::at_function(SignatureId(702), VerifyErrorKind::DebugScopeDuplicateId {
                scope: DebugScopeId(0),
            }),
            VerifyError::at_function(
                SignatureId(702),
                VerifyErrorKind::DebugScopeMissingReference {
                    source: Some(DebugScopeId(0)),
                    edge: VerifyDebugEdge::LexicalParent,
                    target: DebugScopeId(99),
                    location: VerifyLocation::Function,
                },
            ),
        ];
        if expected_wrong_kind {
            expected.push(VerifyError::at_function(
                SignatureId(702),
                VerifyErrorKind::DebugScopeOwnerWrongKind {
                    source: Some(DebugScopeId(0)),
                    edge: VerifyDebugEdge::ScopeOwner,
                    target: DebugScopeId(0),
                    location: VerifyLocation::Function,
                },
            ));
        }
        expected.push(VerifyError::at_function(
            SignatureId(702),
            VerifyErrorKind::DebugScopeMissingReference {
                source: Some(DebugScopeId(0)),
                edge: VerifyDebugEdge::InlineOriginScope,
                target: DebugScopeId(98),
                location: VerifyLocation::Function,
            },
        ));
        if expected_wrong_kind {
            expected.push(VerifyError::at_function(
                SignatureId(702),
                VerifyErrorKind::DebugScopeOwnerWrongKind {
                    source: Some(DebugScopeId(0)),
                    edge: VerifyDebugEdge::InlineOriginOwner,
                    target: DebugScopeId(0),
                    location: VerifyLocation::Function,
                },
            ));
        }

        assert_eq!(function.verify().unwrap_err(), expected);
    }
}

#[test]
fn nested_custom_for_projects_to_the_outer_call_site_and_retains_authored_scopes() {
    let expansion = |name: &str, kind| {
        debug_test_scope(DebugScopeKind::Expansion {
            name: name.into(),
            kind,
        })
    };
    let mut function = debug_test_function(vec![
        debug_test_scope(DebugScopeKind::Lexical),
        expansion("inner", DebugExpansionKind::CustomFor),
        expansion("macro", DebugExpansionKind::OrdinaryMacro),
        expansion("outer", DebugExpansionKind::CustomFor),
    ]);
    let [authored, inner, ordinary, outer] = function.debug_scopes.as_mut_slice() else {
        unreachable!();
    };
    authored.parent = Some(inner.id);
    inner.parent = Some(ordinary.id);
    ordinary.parent = Some(outer.id);
    inner.owner = DebugSourceOwner::Expansion(ordinary.id);
    ordinary.owner = DebugSourceOwner::Expansion(outer.id);

    let position = |file| {
        debug_test_position(SourceSpan {
            file: jai_base::FileId(file),
            range: jai_base::TextRange::new(4, 8),
        })
    };
    let outer_call = position(2);
    outer.inlined_at.push(DebugInlineLocation {
        position: outer_call.clone(),
        scope: None,
        owner: DebugSourceOwner::Authored,
    });
    inner.inlined_at.push(DebugInlineLocation {
        position: position(3),
        scope: Some(ordinary.id),
        owner: DebugSourceOwner::Expansion(ordinary.id),
    });
    let implementation = position(4);
    let row = DebugSourceLocation {
        position: implementation.clone(),
        scope: Some(inner.id),
        owner: DebugSourceOwner::Expansion(inner.id),
    };
    let authored_id = authored.id;
    let outer_id = outer.id;
    let block = function.blocks[0].id;
    function.blocks[0].terminator_metadata_mut().debug_location = Some(row.clone());

    let expanded = DebugProjection::new(&function, true).unwrap();
    assert_eq!(expanded.scopes, function.debug_scopes);
    assert_eq!(expanded.terminator_locations[&block], row);
    let hidden = DebugProjection::new(&function, false).unwrap();
    assert_eq!(
        hidden
            .scopes
            .iter()
            .map(|scope| scope.id)
            .collect::<Vec<_>>(),
        [authored_id, outer_id]
    );
    assert_eq!(hidden.scopes[0].parent, Some(outer_id));
    assert_eq!(hidden.scopes[1].kind, DebugScopeKind::Lexical);
    assert_eq!(hidden.terminator_locations[&block], DebugSourceLocation {
        position: outer_call,
        scope: Some(outer_id),
        owner: DebugSourceOwner::Authored,
    });
    assert!(
        !hidden
            .positions()
            .any(|position| *position == implementation)
    );
    function.debug_scopes[outer_id.0 as usize]
        .inlined_at
        .clear();
    assert!(DebugProjection::new(&function, true).is_ok());
    assert!(
        DebugProjection::new(&function, false)
            .unwrap_err()
            .contains("has no authored call site")
    );
}

#[test]
fn verifier_checks_nested_inline_variable_instruction_and_terminator_debug_references() {
    let mut function = debug_test_function(vec![debug_test_scope(DebugScopeKind::Lexical)]);
    let source = debug_test_position(SourceSpan {
        file: jai_base::FileId(2),
        range: jai_base::TextRange::new(4, 8),
    });
    function.debug_scopes[0]
        .inlined_at
        .push(DebugInlineLocation {
            position: source.clone(),
            scope: Some(DebugScopeId(7)),
            owner: DebugSourceOwner::Expansion(DebugScopeId(8)),
        });
    function.source_map.push(SourceMapEntry {
        instruction: InstId(9),
        span: source.span(),
        location: DebugSourceLocation {
            position: source.clone(),
            scope: Some(DebugScopeId(10)),
            owner: DebugSourceOwner::Expansion(DebugScopeId(11)),
        },
    });
    function.blocks[0].terminator_metadata_mut().debug_location = Some(DebugSourceLocation {
        position: source.clone(),
        scope: Some(DebugScopeId(12)),
        owner: DebugSourceOwner::Expansion(DebugScopeId(13)),
    });
    function.debug_variables.push(DebugVariable {
        name: "local".into(),
        ty: TypeId(1),
        declared_at: source,
        scope: Some(DebugScopeId(14)),
        owner: DebugSourceOwner::Expansion(DebugScopeId(15)),
        binding: DebugVariableBinding::Constant {
            constant: ConstId::Interned(0),
        },
    });

    let errors = function.verify().unwrap_err();
    let has_missing_edge = |edge, target| {
        errors.iter().any(|error| {
            matches!(
                &error.kind,
                VerifyErrorKind::DebugScopeMissingReference {
                    edge: found_edge,
                    target: found_target,
                    ..
                } if *found_edge == edge && *found_target == DebugScopeId(target)
            )
        })
    };
    assert!(has_missing_edge(VerifyDebugEdge::InlineOriginScope, 7));
    assert!(has_missing_edge(VerifyDebugEdge::InlineOriginOwner, 8));
    assert!(has_missing_edge(VerifyDebugEdge::SourceMapScope, 10));
    assert!(has_missing_edge(VerifyDebugEdge::SourceMapOwner, 11));
    assert!(has_missing_edge(VerifyDebugEdge::TerminatorScope, 12));
    assert!(has_missing_edge(VerifyDebugEdge::TerminatorOwner, 13));
    assert!(has_missing_edge(VerifyDebugEdge::VariableScope, 14));
    assert!(has_missing_edge(VerifyDebugEdge::VariableOwner, 15));
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::DebugSourceMapMissingInstruction {
            instruction: InstId(9)
        }
    )));

    function.flags.debug = false;
    assert!(
        function
            .verify()
            .is_err_and(|errors| errors.iter().any(|error| matches!(
                &error.kind,
                VerifyErrorKind::DebugScopeMissingReference { .. }
            )))
    );
}

#[test]
fn verifier_rejects_lexical_parent_and_source_owner_cycles() {
    let mut lexical = debug_test_function(vec![
        debug_test_scope(DebugScopeKind::Lexical),
        debug_test_scope(DebugScopeKind::Lexical),
    ]);
    lexical.debug_scopes[0].parent = Some(DebugScopeId(1));
    lexical.debug_scopes[1].parent = Some(DebugScopeId(0));
    assert!(
        lexical
            .verify()
            .is_err_and(|errors| errors.iter().any(|error| {
                matches!(&error.kind, VerifyErrorKind::DebugScopeCycle {
                    edge: VerifyDebugEdge::LexicalParent,
                    ..
                })
            }))
    );

    let mut owners = debug_test_function(vec![
        debug_test_scope(DebugScopeKind::Expansion {
            name: "outer".into(),
            kind: DebugExpansionKind::OrdinaryMacro,
        }),
        debug_test_scope(DebugScopeKind::Expansion {
            name: "inner".into(),
            kind: DebugExpansionKind::OrdinaryMacro,
        }),
    ]);
    owners.debug_scopes[0].owner = DebugSourceOwner::Expansion(DebugScopeId(1));
    owners.debug_scopes[1].owner = DebugSourceOwner::Expansion(DebugScopeId(0));
    assert!(
        owners
            .verify()
            .is_err_and(|errors| errors.iter().any(|error| {
                matches!(&error.kind, VerifyErrorKind::DebugScopeCycle {
                    edge: VerifyDebugEdge::ScopeOwner,
                    ..
                })
            }))
    );
}

#[test]
fn debug_parameter_incoming_value_must_belong_to_the_entry_block() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let later = builder.create_block();
    let incoming = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let later_value = builder
        .add_block_parameter(later, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(TypeId(1), 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, incoming, None).unwrap();
    builder.add_debug_variable(DebugVariable {
        name: "parameter".into(),
        ty: TypeId(1),
        declared_at: debug_test_position(SourceSpan {
            file: jai_base::FileId(1),
            range: jai_base::TextRange::new(0, 1),
        }),
        scope: None,
        owner: DebugSourceOwner::Authored,
        binding: DebugVariableBinding::Storage {
            available_after: builder.last_instruction(),
            place,
            kind: DebugVariableKind::Parameter {
                argument_index: 1,
                incoming_value: later_value,
            },
        },
    });
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: later,
                arguments: vec![incoming],
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            later,
            Terminator::Return {
                values: vec![later_value],
            },
            None,
        )
        .unwrap();

    let mut function = builder.finish_for_graph();
    let check_debug_binding = |function: &Function| {
        let errors = function.verify().unwrap_err();
        assert!(errors.iter().any(|error| matches!(
            &error.kind,
            VerifyErrorKind::DebugParameterIncomingValueNotEntryParameter { value }
                if *value == later_value
        )));
    };
    check_debug_binding(&function);
    // Even a later block impersonating the entry cannot supply a debug parameter.
    function.blocks[1].id = entry;
    function.values[later_value.0 as usize].definition = ValueDefinition::BlockParameter {
        block: entry,
        class: ValueClass::Runtime,
    };
    check_debug_binding(&function);
}

#[test]
fn ctfe_location_runs_preserve_source_gaps_and_frame_identity() {
    let mut builder = FunctionBuilder::new(SignatureId(7), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    builder.set_debug(false);
    let block = builder.create_block();
    let mut source = |file| {
        let position = debug_test_position(SourceSpan {
            file: FileId(file),
            range: TextRange::new(0, 1),
        })
        .project()
        .unwrap()
        .primary;
        Some((
            builder.bind_operation_source(position.source(), None),
            position.range(),
        ))
    };
    let (a, b) = (source(1), source(2));
    let (parent, range) = a.unwrap();
    let snapshot = builder.operation_source(parent).clone();
    let nested =
        builder.bind_operation_source(&snapshot, Some((parent, range, InlineKind::Expansion)));
    let nested_site = Some((nested, range));
    let mut emit = |location| {
        builder.set_operation_location(location);
        builder
            .append_constant(block, TypeId(1), ConstId::Interned(3), None)
            .unwrap();
        builder.set_operation_location(None);
    };
    emit(a);
    emit(a);
    emit(None);
    emit(b);
    builder.set_operation_location(nested_site);
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.ctfe.as_ref().unwrap().instructions.len(), 3);
    assert!(function.blocks[0].metadata.is_none());
    let mut ancestry = function.inline_sites(OperationSite::Terminator(block));
    let (kind, span) = ancestry.next().unwrap();
    assert_eq!(kind, InlineKind::Expansion);
    assert_eq!(span.range(), range);
    assert_eq!(span.anchor().file, FileId(1));
    assert!(ancestry.next().is_none());
    assert_eq!(
        function
            .terminator_diagnostic_source(block)
            .unwrap()
            .anchor()
            .file,
        FileId(1)
    );
    let files = (0..4)
        .map(|id| {
            function
                .instruction_diagnostic_source(InstId(id))
                .map(|source| source.anchor().file.0)
        })
        .collect::<Vec<_>>();
    assert_eq!(files, [Some(1), Some(1), None, Some(2)]);
}

#[test]
fn suppressed_instruction_debug_state_is_distinct_from_unattributed() {
    let mut builder = FunctionBuilder::new(SignatureId(7), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let source = SourceSpan {
        file: jai_base::FileId(1),
        range: jai_base::TextRange::new(0, 1),
    };
    builder.set_debug_location(DebugLocationOverride::Suppress);
    builder
        .append_constant(
            entry,
            TypeId(1),
            ConstId::Interned(3),
            Some(debug_test_position(source)),
        )
        .unwrap();
    let suppressed = builder.last_instruction().unwrap();
    builder.set_debug_location(DebugLocationOverride::Inherit);
    builder
        .append_constant(entry, TypeId(1), ConstId::Interned(4), None)
        .unwrap();
    let unattributed = builder.last_instruction().unwrap();
    builder.set_debug_location(DebugLocationOverride::At(
        DebugSourceLocation::authored_buffer(source, None, debug_test_context(source.file))
            .unwrap(),
    ));
    builder
        .append_constant(entry, TypeId(1), ConstId::Interned(5), None)
        .unwrap();
    let mapped = builder.last_instruction().unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    assert_eq!(
        function.instruction_metadata(suppressed).debug_location,
        DebugLocationState::Suppress
    );
    assert_eq!(
        function
            .instruction_metadata(suppressed)
            .diagnostic_source()
            .expect("suppressed instruction retains its diagnostic source")
            .anchor(),
        jai_base::SourceAnchor {
            file: source.file,
            span: source.range,
        }
    );
    assert_eq!(
        function.instruction_metadata(unattributed).debug_location,
        DebugLocationState::Inherit
    );
    assert_eq!(
        function.instruction_metadata(mapped).debug_location,
        DebugLocationState::Inherit
    );
    assert!(
        !function
            .source_map
            .iter()
            .any(|entry| entry.instruction == suppressed)
    );
    assert!(
        !function
            .source_map
            .iter()
            .any(|entry| entry.instruction == unattributed)
    );
    assert!(
        function
            .source_map
            .iter()
            .any(|entry| entry.instruction == mapped && entry.span == source)
    );
}

#[test]
fn terminator_debug_attribution_is_resolved_once_and_keeps_diagnostic_source() {
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(701), signature);
    builder.set_debug(true);
    builder
        .install_debug_scopes(vec![(Some(19), DebugScope {
            id: DebugScopeId(99),
            parent: None,
            location: debug_test_position(SourceSpan {
                file: jai_base::FileId(23),
                range: jai_base::TextRange::new(40, 46),
            }),
            kind: DebugScopeKind::Lexical,
            owner: DebugSourceOwner::Authored,
            inlined_at: Vec::new(),
        })])
        .unwrap();
    let scope = builder
        .debug_scope_for_source(19)
        .expect("registered lexical scope");
    let suppressed = builder.create_block();
    let inherited = builder.create_block();
    let explicit = builder.create_block();
    let unattributed = builder.create_block();
    let diagnostic_source = SourceSpan {
        file: jai_base::FileId(17),
        range: jai_base::TextRange::new(10, 15),
    };
    let explicit_source = SourceSpan {
        file: jai_base::FileId(29),
        range: jai_base::TextRange::new(70, 76),
    };

    builder.set_debug_location(DebugLocationOverride::Suppress);
    builder
        .set_terminator(
            suppressed,
            Terminator::Return { values: Vec::new() },
            Some(debug_test_position(diagnostic_source)),
        )
        .unwrap();
    builder.set_debug_scope(Some(scope));
    builder.set_debug_location(DebugLocationOverride::Inherit);
    builder
        .set_terminator(
            inherited,
            Terminator::Return { values: Vec::new() },
            Some(debug_test_position(diagnostic_source)),
        )
        .unwrap();
    builder.set_debug_location(DebugLocationOverride::At(
        DebugSourceLocation::authored_buffer(
            explicit_source,
            None,
            debug_test_context(explicit_source.file),
        )
        .unwrap(),
    ));
    builder
        .set_terminator(
            explicit,
            Terminator::Return { values: Vec::new() },
            Some(debug_test_position(diagnostic_source)),
        )
        .unwrap();
    builder.set_debug_location(DebugLocationOverride::Inherit);
    builder
        .set_terminator(
            unattributed,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();

    assert!(matches!(
        builder.set_terminator(
            suppressed,
            Terminator::Unreachable,
            Some(debug_test_position(explicit_source))
        ),
        Err(BuildError::TerminatorAlreadySet(block)) if block == suppressed
    ));
    let function = builder.finish().unwrap();

    assert_eq!(
        function.blocks[suppressed.0 as usize]
            .terminator_metadata()
            .source,
        Some(diagnostic_source)
    );
    assert_eq!(
        function.blocks[suppressed.0 as usize]
            .terminator_metadata()
            .debug_location,
        None
    );
    assert_eq!(
        function.blocks[inherited.0 as usize]
            .terminator_metadata()
            .debug_location,
        Some(DebugSourceLocation {
            position: debug_test_position(diagnostic_source),
            scope: Some(scope),
            owner: DebugSourceOwner::Authored,
        })
    );
    assert_eq!(
        function.blocks[explicit.0 as usize]
            .terminator_metadata()
            .source,
        Some(diagnostic_source)
    );
    assert_eq!(
        function.blocks[explicit.0 as usize]
            .terminator_metadata()
            .debug_location,
        Some(DebugSourceLocation {
            position: debug_test_position(explicit_source),
            scope: None,
            owner: DebugSourceOwner::Authored,
        })
    );
    assert_eq!(
        function.blocks[unattributed.0 as usize]
            .terminator_metadata()
            .debug_location,
        None
    );
    assert_eq!(
        function.clone().blocks,
        function.blocks,
        "cloning a function preserves selected and suppressed terminator locations"
    );
}

#[test]
fn debug_disabled_terminators_keep_only_the_diagnostic_source() {
    let mut builder = FunctionBuilder::new(SignatureId(704), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let diagnostic_source = SourceSpan {
        file: jai_base::FileId(41),
        range: jai_base::TextRange::new(8, 14),
    };
    let attempted_debug_location = SourceSpan {
        file: jai_base::FileId(42),
        range: jai_base::TextRange::new(20, 29),
    };
    builder.set_debug_location(DebugLocationOverride::At(
        DebugSourceLocation::authored_buffer(
            attempted_debug_location,
            None,
            debug_test_context(attempted_debug_location.file),
        )
        .unwrap(),
    ));
    builder.set_debug(false);
    builder
        .set_terminator(
            entry,
            Terminator::Return { values: Vec::new() },
            Some(debug_test_position(diagnostic_source)),
        )
        .unwrap();

    let function = builder.finish().unwrap();
    let block = &function.blocks[entry.0 as usize];
    assert_eq!(block.terminator_metadata().source, Some(diagnostic_source));
    assert_eq!(block.terminator_metadata().debug_location, None);
    assert_eq!(
        block
            .terminator_metadata()
            .runtime_source
            .as_ref()
            .map(|source| source.anchor().file),
        Some(attempted_debug_location.file)
    );
    let projected = block
        .diagnostic_source()
        .expect("diagnostic source survives disabled native debug info");
    assert_eq!(projected.anchor(), jai_base::SourceAnchor {
        file: diagnostic_source.file,
        span: diagnostic_source.range,
    });
    assert_eq!(projected.source().source.path, "debug-41.jai");
}

#[test]
fn unknown_terminator_block_leaves_existing_builder_state_unchanged() {
    let mut builder = FunctionBuilder::new(SignatureId(705), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_debug(true);
    let entry = builder.create_block();
    let diagnostic_source = SourceSpan {
        file: jai_base::FileId(43),
        range: jai_base::TextRange::new(3, 9),
    };
    let explicit_source = SourceSpan {
        file: jai_base::FileId(44),
        range: jai_base::TextRange::new(31, 39),
    };
    builder.set_debug_location(DebugLocationOverride::At(
        DebugSourceLocation::authored_buffer(
            explicit_source,
            None,
            debug_test_context(explicit_source.file),
        )
        .unwrap(),
    ));
    let missing = BlockId(99);
    assert_eq!(
        builder.set_terminator(
            missing,
            Terminator::Return { values: Vec::new() },
            Some(debug_test_position(diagnostic_source))
        ),
        Err(BuildError::UnknownBlock(missing))
    );
    assert!(!builder.block_is_terminated(entry));

    builder
        .set_terminator(
            entry,
            Terminator::Unreachable,
            Some(debug_test_position(diagnostic_source)),
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let block = &function.blocks[entry.0 as usize];
    assert_eq!(block.terminator, Some(Terminator::Unreachable));
    assert_eq!(block.terminator_metadata().source, Some(diagnostic_source));
    assert_eq!(
        block.terminator_metadata().debug_location,
        Some(DebugSourceLocation {
            position: debug_test_position(explicit_source),
            scope: None,
            owner: DebugSourceOwner::Authored,
        })
    );
}

#[test]
fn suppressed_trap_retains_its_diagnostic_source() {
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(702), signature.clone());
    builder.set_debug(true);
    builder.set_runtime(true);
    let entry = builder.create_block();
    let source = SourceSpan {
        file: jai_base::FileId(31),
        range: jai_base::TextRange::new(8, 13),
    };
    let physical = debug_test_context(source.file)
        .materialized_range(source.range)
        .unwrap()
        .primary;
    builder.set_runtime_source(Some(jai_base::RuntimeSourceSite::from_span(&physical)));
    builder.set_debug_location(DebugLocationOverride::Suppress);
    builder
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: CheckKind::Assert,
            },
            Some(debug_test_position(source)),
        )
        .unwrap();
    let function = builder.finish().unwrap();

    assert_eq!(
        function.blocks[entry.0 as usize]
            .terminator_metadata()
            .source,
        Some(source)
    );
    let runtime = function.blocks[entry.0 as usize]
        .terminator_metadata()
        .runtime_source
        .as_ref()
        .expect("suppression preserves the runtime fault site");
    assert_eq!(runtime.anchor(), jai_base::SourceAnchor {
        file: jai_base::FileId(31),
        span: jai_base::TextRange::new(8, 13)
    });
    assert_eq!(runtime.filename(), "debug-31.jai");
    assert_eq!(
        function.blocks[entry.0 as usize]
            .terminator_metadata()
            .debug_location,
        None
    );

    let mut missing_source = FunctionBuilder::new(SignatureId(703), signature);
    missing_source.set_debug(true);
    missing_source.set_runtime(true);
    let entry = missing_source.create_block();
    missing_source.set_debug_location(DebugLocationOverride::Suppress);
    missing_source
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: CheckKind::Assert,
            },
            None,
        )
        .unwrap();
    let errors = missing_source.finish().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::TrapMissingSource { block } if block == entry
    )));
}

#[test]
fn unresolved_block_parameter_reports_its_block_location() {
    let mut types = TypeInterner::new();
    let unresolved = types.intern(Type::Unknown { name: "T".into() });
    let mut builder = FunctionBuilder::new(SignatureId(7), ExecutableSignature {
        parameters: vec![unresolved],
        returns: vec![unresolved],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, unresolved, ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();

    let errors = function.verify_with_types(&types).unwrap_err();
    let at_entry = |error: &VerifyError| {
        matches!(
            &error.kind,
            VerifyErrorKind::UnresolvedType {
                location: VerifyLocation::Block(block),
                type_id,
            } if *block == entry && *type_id == unresolved
        )
    };
    assert!(errors.iter().any(at_entry));
    assert!(!errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::UnresolvedType {
            location: VerifyLocation::Instruction(_),
            type_id,
        } if *type_id == unresolved
    )));

    // An invalid edge is diagnosed without losing type errors in reachable blocks.
    function.blocks[0].terminator = Some(Terminator::Branch {
        target: BlockId(u32::MAX),
        arguments: Vec::new(),
    });
    let errors = function.verify_with_types(&types).unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::UnknownSuccessor { .. }))
    );
    assert!(errors.iter().any(at_entry));
}

#[test]
fn carries_typed_hidden_context_through_entry_and_calls() {
    let context_ty = TypeId(9);
    let signature = ExecutableSignature {
        parameters: vec![TypeId(1)],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: Some(context_ty),
        variadic: false,
        compile_time_only: false,
    };
    let callee_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: Some(context_ty),
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(1), signature);
    builder.register_signature(SignatureId(2), callee_signature);
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let call = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "callee".into(),
                signature: SignatureId(2),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    assert!(call.is_empty());
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.blocks[0].parameters.len(), 2);
    assert_eq!(function.blocks[0].parameters[0].ty, context_ty);
    assert_eq!(function.blocks[0].parameters[1].value, parameter);
    assert!(
        matches!(function.instructions[0].kind, InstructionKind::Call { context: Some(_), arguments: ref args, .. } if args.is_empty())
    );
}

#[test]
fn rejects_missing_terminators_and_bad_edge_arguments() {
    let mut builder = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let target = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let errors = builder.finish().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("no terminator"))
    );
}

#[test]
fn verifier_rejects_mutated_instruction_definitions() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let constant = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.values[constant.0 as usize].definition = ValueDefinition::BlockParameter {
        block: entry,
        class: ValueClass::Runtime,
    };
    let errors = function.verify().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("inconsistent definition"))
    );
}

#[test]
fn verifier_rejects_call_origins_that_do_not_name_call_instructions() {
    let mut builder = FunctionBuilder::new(SignatureId(7), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    let origin = std::sync::Arc::new(jai_base::SourceOrigin {
        parent: jai_base::SourceOriginParent::Local(jai_base::FileId(7)),
        call_site: jai_base::TextRange::new(0, 1),
        definition_site: None,
        label: "procedure call".into(),
    });
    function
        .call_origins
        .insert(InstId(0), std::sync::Arc::clone(&origin));
    function.call_origins.insert(InstId(99), origin);

    let errors = function.verify().unwrap_err();
    let call_origin = errors
        .iter()
        .find(|error| {
            matches!(error.kind, VerifyErrorKind::CallOriginNonCall {
                instruction: InstId(0)
            })
        })
        .expect("call origin points to a non-call instruction");
    assert_eq!(
        call_origin.identity(),
        jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::JirVerifyCallOriginNonCall,
        )
    );
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::CallOriginMissingInstruction {
            instruction: InstId(99)
        }
    )));
}

#[test]
fn verifier_rejects_mutated_binary_result_type_but_accepts_compare_result_type() {
    let operand_ty = TypeId(1);
    let bool_ty = TypeId(2);
    let mut builder = FunctionBuilder::new(SignatureId(8), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let lhs = builder
        .append_constant(entry, operand_ty, ConstId::Interned(1), None)
        .unwrap();
    let rhs = builder
        .append_constant(entry, operand_ty, ConstId::Interned(2), None)
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            operand_ty,
            lhs,
            rhs,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    assert_eq!(function.values[result.0 as usize].ty, operand_ty);

    function.values[result.0 as usize].ty = bool_ty;
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(
        |error| matches!(&error.kind, VerifyErrorKind::TypeMismatch {
            location: VerifyLocation::Instruction(_),
            label: "binary result",
            ..
        })
    ));

    let mut compare_builder = FunctionBuilder::new(SignatureId(9), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![bool_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = compare_builder.create_block();
    let lhs = compare_builder
        .append_constant(entry, operand_ty, ConstId::Interned(3), None)
        .unwrap();
    let rhs = compare_builder
        .append_constant(entry, operand_ty, ConstId::Interned(4), None)
        .unwrap();
    let result = compare_builder
        .append_compare(entry, bool_ty, lhs, rhs, CompareOp::Equal, None)
        .unwrap();
    compare_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    assert!(compare_builder.finish().is_ok());
}

#[test]
fn shift_binary_keeps_the_count_type_and_rejects_noninteger_counts() {
    let mut types = jai_semantic_model::TypeInterner::new();
    let u8_type = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let s64_type = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::S64,
    ));
    let f32_type = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::F32,
    ));
    let signature = |count_type| ExecutableSignature {
        parameters: vec![u8_type, count_type],
        returns: vec![u8_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };

    let mut builder = FunctionBuilder::new(SignatureId(701), signature(s64_type));
    let entry = builder.create_block();
    let lhs = builder
        .add_block_parameter(entry, u8_type, ValueClass::Runtime)
        .unwrap();
    let count = builder
        .add_block_parameter(entry, s64_type, ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            u8_type,
            lhs,
            count,
            BinaryOp::Shl,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    function.verify_with_types(&types).unwrap();
    assert_eq!(function.values[count.0 as usize].ty, s64_type);

    let mut builder = FunctionBuilder::new(SignatureId(702), signature(f32_type));
    let entry = builder.create_block();
    let lhs = builder
        .add_block_parameter(entry, u8_type, ValueClass::Runtime)
        .unwrap();
    let count = builder
        .add_block_parameter(entry, f32_type, ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            u8_type,
            lhs,
            count,
            BinaryOp::Shr,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = function.verify_with_types(&types).unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::TypeMismatch {
            label: "shift count",
            actual: Some(actual),
            ..
        } if *actual == f32_type
    )));
}

#[test]
fn instruction_result_count_names_the_failing_instruction() {
    let ty = TypeId(1);
    let mut builder = FunctionBuilder::new(SignatureId(9201), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let _value = builder
        .append_constant(entry, ty, ConstId::Interned(1), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    let instruction = function
        .instructions
        .iter()
        .find(|instruction| matches!(instruction.kind, InstructionKind::Constant { .. }))
        .map(|instruction| instruction.id)
        .unwrap();
    function.instructions[instruction.0 as usize]
        .results
        .clear();
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::CountMismatch { location: VerifyLocation::Instruction(id), label: "constant result", expected: 1, actual: 0 } if *id == instruction)), "errors: {errors:?}");
    let error = errors.iter().find(|error| matches!(&error.kind, VerifyErrorKind::CountMismatch { location: VerifyLocation::Instruction(id), .. } if *id == instruction)).unwrap();
    assert_eq!(error.function, Some(function.signature));
    assert_eq!(
        error.identity(),
        jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::JirVerifyCountMismatch
        )
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::count(u64::from(instruction.0)))
    );
    assert!(
        error.to_string().contains("constant result"),
        "rendered: {}",
        error
    );
}

fn finished_empty_runtime_function(signature: SignatureId) -> Function {
    let mut builder = FunctionBuilder::new(signature, ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(true);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn verify_keeps_unknown_successor_instead_of_panicking() {
    let mut function = finished_empty_runtime_function(SignatureId(9301));
    function.blocks[0].terminator = Some(Terminator::Branch {
        target: BlockId(99),
        arguments: Vec::new(),
    });
    let errors = function
        .verify()
        .expect_err("unknown successor must be a structured error");
    assert!(
        errors.iter().any(
            |error| matches!(error.kind, VerifyErrorKind::UnknownSuccessor {
                from: BlockId(0),
                to: BlockId(99)
            })
        ),
        "errors: {errors:?}"
    );
}

#[test]
fn verify_keeps_unstable_block_id_instead_of_panicking() {
    let mut function = finished_empty_runtime_function(SignatureId(9302));
    function.blocks[0].id = BlockId(7);
    let errors = function
        .verify()
        .expect_err("unstable block id must be a structured error");
    assert!(
        errors.iter().any(
            |error| matches!(error.kind, VerifyErrorKind::BlockUnstableId {
                block: BlockId(7),
                expected: 0,
                actual: 7
            })
        ),
        "errors: {errors:?}"
    );
}

#[test]
fn context_publication_uses_ordinary_ssa_pointers() {
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: int,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
        parameters: vec![pointer],
        returns: Vec::new(),
        ..signature()
    });
    let entry = builder.create_block();
    let current = builder
        .add_block_parameter(entry, pointer, ValueClass::Runtime)
        .unwrap();
    let saved = builder.append_context_push(entry, current, None).unwrap();
    assert_eq!(builder.value_type(saved), Some(pointer));
    builder.append_context_restore(entry, saved, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.verify_with_types(&types).unwrap();

    function.values[saved.0 as usize].ty = int;
    let errors = function.verify().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|e| matches!(e.kind, VerifyErrorKind::TypeMismatch {
                label: "context push result",
                ..
            }))
    );
    function.values[saved.0 as usize].ty = pointer;

    function.blocks[0].instructions.swap(0, 1);
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|e| e.kind
        == VerifyErrorKind::ValueDominance {
            value: saved,
            reason: VerifyDominanceReason::UsedBeforeDefinition
        }));

    let missing = ValueId(u32::MAX);
    function.instructions[1].kind = InstructionKind::ContextRestore { value: missing };
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|e| e.kind
        == VerifyErrorKind::MissingValue {
            value: missing,
            context: "context restore value"
        }));
}

#[test]
fn verify_keeps_invalid_instruction_in_block_instead_of_panicking() {
    let mut function = finished_empty_runtime_function(SignatureId(9303));
    function.blocks[0].instructions.push(InstId(99));
    let errors = function
        .verify()
        .expect_err("invalid instruction in block must be a structured error");
    assert!(
        errors.iter().any(|error| matches!(
            error.kind,
            VerifyErrorKind::InstructionMissingFromBlock {
                block: BlockId(0),
                instruction: InstId(99)
            }
        )),
        "errors: {errors:?}"
    );
}

#[test]
fn wide_value_ordinals() {
    const LAST: usize = 65_536;
    let mut caller = signature();
    caller.parameters = vec![TypeId(1); LAST + 1];
    let mut builder = FunctionBuilder::new(SignatureId(1), caller);
    let mut callee = signature();
    callee.returns = vec![TypeId(1); LAST + 1];
    builder.register_signature(SignatureId(2), callee);
    let entry = builder.create_block();
    let parameters = (0..=LAST)
        .map(|_| {
            builder
                .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let results = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "wide".into(),
                signature: SignatureId(2),
            },
            vec![parameters[LAST]],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![results[LAST]],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();
    for ordinal in [0, LAST - 1, LAST] {
        assert_eq!(
            function.blocks[0].parameters[ordinal].value,
            parameters[ordinal]
        );
        assert_eq!(function.instructions[0].results[ordinal], results[ordinal]);
    }
    assert_ne!(parameters[0], parameters[LAST]);
    assert_ne!(results[0], results[LAST]);

    function.blocks[0].parameters[LAST].value = parameters[0];
    function.instructions[0].results[LAST] = results[0];
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::BlockParameterDefinitionMismatch { value, .. } if *value == parameters[0]
    )));
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::InstructionResultDefinitionMismatch { result, .. } if *result == results[0]
    )));
}

#[test]
fn only_the_defining_owner_claims_values_even_when_mistyped() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let next = builder.create_block();
    let incoming = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let parameter = builder
        .add_block_parameter(next, TypeId(1), ValueClass::Runtime)
        .unwrap();
    for _ in 0..2 {
        builder
            .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
            .unwrap();
    }
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: next,
                arguments: vec![incoming],
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            next,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.blocks[0].parameters[0].value = parameter;
    function.instructions[0].results[0] = function.instructions[1].results[0];
    let errors = function.verify().unwrap_err();
    assert_eq!(
        errors
            .iter()
            .filter_map(|error| match &error.kind {
                VerifyErrorKind::BlockParameterDefinitionMismatch { block, .. } => Some(*block),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [entry]
    );
    assert_eq!(
        errors
            .iter()
            .filter_map(|error| match &error.kind {
                VerifyErrorKind::InstructionResultDefinitionMismatch { instruction, .. } =>
                    Some(*instruction),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [InstId(0)]
    );

    let parameters = &mut function.blocks[1].parameters;
    parameters.push(parameters[0].clone());
    parameters[0].ty = TypeId(2);
    let errors = function.verify().unwrap_err();
    assert_eq!(
        errors
            .iter()
            .filter(|error| matches!(
                &error.kind,
                VerifyErrorKind::BlockParameterDefinitionMismatch { block, .. } if *block == next
            ))
            .count(),
        2
    );
}

#[test]
fn rejected_appends_leave_no_values_or_constants() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let missing = BlockId(99);
    assert_eq!(
        builder.append_constant(missing, TypeId(1), ConstId::Interned(1), None),
        Err(BuildError::UnknownBlock(missing))
    );
    assert_eq!(
        builder.append_cast(
            missing,
            TypeId(1),
            input,
            CastKind::BoxAny(ConstId::Interned(2)),
            None
        ),
        Err(BuildError::UnknownBlock(missing))
    );
    let value = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    assert_eq!(value, ValueId(1));

    // A valid destination can still fail while binding a runtime check site.
    builder.set_runtime(true);
    let position = debug_test_position(SourceSpan {
        file: FileId(1),
        range: TextRange::new(0, 1),
    })
    .project()
    .unwrap()
    .primary;
    let slot = builder.bind_operation_source(position.source(), None);
    builder.set_operation_location(Some((slot, TextRange::new(128, 129))));
    assert!(matches!(
        builder.append_binary(
            entry,
            TypeId(1),
            input,
            value,
            BinaryOp::Add,
            OverflowMode::Checked,
            None
        ),
        Err(BuildError::InvalidDebugSource(_))
    ));
    builder.set_operation_location(None);

    let mut callee = signature();
    callee.returns.push(TypeId(1));
    builder.register_signature(SignatureId(8), callee);
    let mut call = |block| {
        builder.append_call(
            block,
            Callee::Direct {
                symbol: "pair".into(),
                signature: SignatureId(8),
            },
            vec![value],
            None,
            jai_base::Inlining::Automatic,
        )
    };
    assert_eq!(call(missing), Err(BuildError::UnknownBlock(missing)));
    let results = call(entry).unwrap();
    assert_eq!(results, [ValueId(2), ValueId(3)]);
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![results[1]],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.constants, [ConstId::Interned(3)].into());
    assert_eq!(function.values.len(), 4);
    assert_eq!(function.instructions.len(), 2);
}

#[test]
fn unlisted_values_cannot_borrow_a_real_definition() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();
    for id in [input, result] {
        let mut orphan = function.values[id.0 as usize].clone();
        orphan.id = ValueId(function.values.len() as u32);
        function.blocks[0].terminator = Some(Terminator::Return {
            values: vec![orphan.id],
        });
        function.values.push(orphan);
    }
    let errors = function.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::BlockParameterDefinitionMismatch {
            value: ValueId(2),
            ..
        }
    )));
    assert!(errors.iter().any(|error| matches!(
        &error.kind,
        VerifyErrorKind::InstructionResultDefinitionMismatch {
            result: ValueId(3),
            ..
        }
    )));
}

#[test]
fn pointer_mask_requires_a_data_pointer_and_unsigned_word_and_preserves_type() {
    use jai_semantic_model::PrimitiveType;
    let mut types = TypeInterner::new();
    let word = types.intern(Type::Primitive(PrimitiveType::U64));
    let pointer = types.intern(Type::Pointer {
        pointee: word,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(9902), ExecutableSignature {
        parameters: vec![pointer, word],
        returns: vec![pointer],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let p = builder
        .add_block_parameter(entry, pointer, ValueClass::Runtime)
        .unwrap();
    let bits = builder
        .add_block_parameter(entry, word, ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_pointer_mask(entry, pointer, p, bits, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let verify = |f: &Function| {
        verify_typed(
            f,
            &ConstantInterner::new(),
            &types,
            &AggregateStore::new(),
            &TargetSpec::linux_x86_64(),
        )
    };
    verify(&function).unwrap();
    for (name, operand, mask, result_type) in [
        ("pointer mask pointer", bits, bits, pointer),
        ("pointer mask bits", p, p, pointer),
        ("pointer mask result", p, bits, word),
    ] {
        let mut invalid = function.clone();
        invalid.instructions[0].kind = InstructionKind::PointerMask {
            pointer: operand,
            mask,
        };
        invalid.values[result.0 as usize].ty = result_type;
        let errors = verify(&invalid).unwrap_err();
        assert!(
            errors.iter().any(|error| matches!(
                &error.kind, VerifyErrorKind::TypeMismatch { label, .. } if *label == name
            )),
            "{name}: {errors:?}"
        );
    }
}

#[test]
fn trace_initialization_rejects_an_unrelated_u32_local() {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U32));
    let mut builder = FunctionBuilder::new(SignatureId(7), ExecutableSignature {
        parameters: vec![ty],
        returns: vec![ty],
        ..signature()
    });
    builder.set_runtime(true);
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, ty, ValueClass::Runtime)
        .unwrap();
    let local = builder.add_stack_place(ty, 4);
    builder.append_alloc_stack(entry, local, None).unwrap();
    builder
        .append_trace_line_initialization(entry, local, value)
        .unwrap();
    builder.mark_stack_trace_since(None);
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut body = builder.finish().unwrap();
    assert!(body.verify_with_types(&types).is_err());
    body.native_trace = None;
    body.verify_with_types(&types).unwrap();
}

#[test]
fn rejected_projections_leave_no_places() {
    let mut builder = FunctionBuilder::new(SignatureId(7), signature());
    builder.set_runtime(true);
    let entry = builder.create_block();
    let index = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let base = builder.add_stack_place(TypeId(2), 8);
    let missing = BlockId(99);
    let member = || MemberProjection::new("items", TypeId(3), 4);
    assert_eq!(
        builder.append_project_member(missing, base, member(), None),
        Err(BuildError::UnknownBlock(missing))
    );
    assert_eq!(
        builder.append_project_tag(missing, base, "tag", TypeId(1), None),
        Err(BuildError::UnknownBlock(missing))
    );
    assert_eq!(
        builder.append_project_dereference(missing, index, TypeId(1), 4, None),
        Err(BuildError::UnknownBlock(missing))
    );
    let items = builder
        .append_project_member(entry, base, member(), None)
        .unwrap();

    let position = debug_test_position(SourceSpan {
        file: FileId(1),
        range: TextRange::new(0, 1),
    })
    .project()
    .unwrap()
    .primary;
    let slot = builder.bind_operation_source(position.source(), None);
    builder.set_operation_location(Some((slot, TextRange::new(128, 129))));
    assert!(matches!(
        builder.append_project_index_at(entry, items, index, TypeId(1), 4, true, None),
        Err(BuildError::InvalidDebugSource(_))
    ));
    builder.set_operation_location(Some((slot, position.range())));
    let element = builder
        .append_project_index_at(entry, items, index, TypeId(1), 4, true, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![index],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!((items, element), (PlaceId(1), PlaceId(2)));
    assert_eq!(function.places.len(), 3);
    assert_eq!(function.instructions.len(), 2);
    assert_eq!(function.places[1].alignment, 4);
    assert_eq!(function.places[2].storage_root, base);
    assert_eq!(function.places[2].projections.len(), 2);
    assert_eq!(function.places[2].alignment, 1);
}
