use jai_base::FileId;

use super::*;
fn diagnostic_workspace(number: u32, name: &str) -> jai_base::DiagnosticWorkspace {
    jai_base::DiagnosticWorkspace {
        number,
        name: name.into(),
    }
}

fn retained_diagnostic_source(
    file: FileId,
    revision: u64,
    owner: u8,
    path: &str,
    bytes: &[u8],
) -> Arc<jai_base::SourceOriginSnapshot> {
    let source: Arc<[u8]> = Arc::from(bytes);
    Arc::new(jai_base::SourceOriginSnapshot::new(
        jai_base::UnitInstanceFingerprint([owner; 32]),
        jai_base::SourceFile {
            id: file,
            path: path.into(),
            kind: jai_base::SourceKind::Physical,
            revision: jai_base::SourceRevision(revision),
            lines: jai_base::LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    ))
}

fn source_backed_driver_diagnostic(
    cause: &jai_base::SemanticCause,
    order: u64,
    workspace: Option<jai_base::DiagnosticWorkspace>,
    source: Arc<jai_base::SourceOriginSnapshot>,
    related: Option<&str>,
) -> crate::DriverDiagnostic {
    let range = jai_base::TextRange::new(0, 5);
    let primary = cause.diagnostic().clone().with_retained_source(
        jai_base::DiagnosticSourceSpan::new(Arc::clone(&source), range)
            .expect("primary range fits the retained source"),
    );
    let related = related.map(|message| {
        let range = jai_base::TextRange::new(6, 13);
        jai_base::DiagnosticReportRecord {
            diagnostic: jai_base::Diagnostic::in_file(
                source.source.id,
                jai_base::Severity::Note,
                range,
                message,
            )
            .with_retained_source(
                jai_base::DiagnosticSourceSpan::new(Arc::clone(&source), range)
                    .expect("related range fits the retained source"),
            ),
            source: None,
        }
    });
    let mut group = jai_base::DiagnosticCascadeGroup::new(jai_base::DiagnosticReportRecord {
        diagnostic: primary,
        source: None,
    });
    if let Some(related) = related {
        group.related.push(related);
    }
    let report = jai_base::DiagnosticReport::new(
        jai_base::DiagnosticSourceArena::default(),
        jai_base::DiagnosticGroupOrder {
            source_order: jai_base::DiagnosticSourceOrder::Unpositioned,
            unit: None,
            sequence: order,
        },
        group,
    );
    crate::DriverDiagnostic {
        report: Box::new(report),
        workspace_by_group: vec![workspace],
    }
}

#[test]
fn machine_diagnostics_project_external_source_owners() {
    let template = jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([0x7D; 32]));
    for source_owner in [
        jai_base::SourceOwnerIdentity::Instance(jai_base::UnitInstanceFingerprint([0x2C; 32])),
        jai_base::SourceOwnerIdentity::Template(template),
    ] {
        let parent_bytes: std::sync::Arc<[u8]> =
            std::sync::Arc::from(&b"add_build_string(\"bad\");\n"[..]);
        let parent = jai_base::SourceFile {
            id: FileId(5),
            path: "ProducerMacro/module.jai".into(),
            kind: jai_base::SourceKind::Physical,
            revision: jai_base::SourceRevision(9),
            lines: jai_base::LineIndex::new(&parent_bytes),
            source: parent_bytes,
            origin: None,
        };
        let owner = source_owner;
        let snapshot = std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(owner, parent, &[]));
        let child_bytes: std::sync::Arc<[u8]> = std::sync::Arc::from(&b"bad\n"[..]);
        let child = jai_base::SourceFile {
            id: FileId(5),
            path: "<child>/generated.jai".into(),
            kind: jai_base::SourceKind::Generated,
            revision: jai_base::SourceRevision(9),
            lines: jai_base::LineIndex::new(&child_bytes),
            source: child_bytes,
            origin: Some(jai_base::SourceOrigin {
                parent: jai_base::SourceOriginParent::External(snapshot),
                call_site: jai_base::TextRange::new(0, 16),
                definition_site: None,
                label: "add_build_string".into(),
            }),
        };
        let mut sources = jai_base::DiagnosticSourceArena::default();
        let source = sources.capture_snapshot(&child, &[]);
        let report = jai_base::DiagnosticReport::new(
            sources,
            jai_base::DiagnosticGroupOrder {
                source_order: jai_base::DiagnosticSourceOrder::Position(0),
                unit: Some(jai_base::UnitId(0)),
                sequence: 0,
            },
            jai_base::DiagnosticCascadeGroup::new(jai_base::DiagnosticReportRecord {
                diagnostic: jai_base::Diagnostic::in_file(
                    child.id,
                    jai_base::Severity::Error,
                    jai_base::TextRange::new(0, 3),
                    "child error",
                ),
                source: Some(source),
            }),
        );

        let records = render_diagnostic_report_jsonl_v1(&report).unwrap();
        let child: serde_json::Value = serde_json::from_str(&records[0]).unwrap();
        let parent: serde_json::Value = serde_json::from_str(&records[1]).unwrap();
        assert_eq!(child["source_origin"]["parent_kind"], "external");
        assert_eq!(child["source_origin"]["parent_file"], 5);
        assert_eq!(child["source_origin"]["parent_revision"], 9);
        match source_owner {
            jai_base::SourceOwnerIdentity::Instance(_) => {
                let owner = child["source_origin"]["parent_owner"]
                    .as_array()
                    .expect("external parent instance fingerprint");
                assert_eq!(owner.len(), 32);
                assert!(owner.iter().all(|byte| byte.as_u64() == Some(0x2C)));
            },
            jai_base::SourceOwnerIdentity::Template(_) => {
                let owner = &child["source_origin"]["parent_owner"]["template"];
                assert!(
                    owner["identity"]
                        .as_u64()
                        .is_some_and(|identity| identity != 0)
                );
                let physical = owner["physical_source"]
                    .as_array()
                    .expect("template physical source");
                assert_eq!(physical.len(), 32);
                assert!(physical.iter().all(|byte| byte.as_u64() == Some(0x7D)));
            },
        }
        assert_eq!(
            parent["semantic_owner"],
            child["source_origin"]["parent_owner"]
        );
    }
}

#[test]
fn native_link_projection_keeps_variant_stderr_and_context_order() {
    jai_base::run_on_compiler_stack(|| {
        let failure = NativeBuildError::Link(
            NativeFailure::new(jai_link::LinkError::Failed {
                tool: "ld.lld".into(),
                command: "ld.lld -o out".into(),
                stderr: "opaque linker detail".into(),
            })
            .with_context(NativeContextFrame::Entry {
                name: "main".into(),
            })
            .with_context(NativeContextFrame::Function {
                name: "main".into(),
            })
            .with_context(NativeContextFrame::Target {
                triple: "x86_64-pc-linux-gnu".into(),
            }),
        );
        let report = failure.source_free_diagnostic_report();
        assert_eq!(
            report.primary().diagnostic.identity,
            Some(jai_base::DiagnosticIdentity::from_kind(
                jai_base::DiagnosticIdentityKind::JaiLinkFailed
            ))
        );
        assert!(report.primary().diagnostic.arguments.iter().any(|argument| matches!(argument, jai_base::DiagnosticArgument::Text(text) if text == "opaque linker detail")));
        assert_eq!(
            report.report.groups()[0]
                .related
                .iter()
                .map(|record| record.diagnostic.message.as_str())
                .collect::<Vec<_>>(),
            vec![
                "entry `main`",
                "procedure `main`",
                "target `x86_64-pc-linux-gnu`"
            ]
        );
        assert_eq!(
            report.primary().diagnostic.message,
            "linking failed with `ld.lld`"
        );
        assert_eq!(
            report.report.groups()[0].causes[0].diagnostic.message,
            "opaque linker detail"
        );
    });
}

#[test]
fn native_link_projection_keeps_finished_observer_failure_after_linker_cause() {
    jai_base::run_on_compiler_stack(|| {
        let failure = NativeBuildError::Link(NativeFailure::new(
            jai_link::LinkError::FinishedObserverFailure {
                primary: Box::new(jai_link::LinkError::Failed {
                    tool: "ld.lld".into(),
                    command: "ld.lld -o out".into(),
                    stderr: "opaque linker detail".into(),
                }),
                message: "report refused".into(),
            }
            .with_cleanup(jai_link::FileCustodyReport {
                unknown: Some(jai_link::CleanupCause::io(
                    jai_link::CleanupOperation::ObserveExit,
                    &std::io::Error::other("custody uncertain"),
                )),
                ..jai_link::FileCustodyReport::default()
            }),
        ));
        let report = failure.source_free_diagnostic_report();
        assert_eq!(
            report.primary().diagnostic.identity,
            Some(jai_base::DiagnosticIdentity::from_kind(
                jai_base::DiagnosticIdentityKind::JaiLinkFailed
            ))
        );
        assert_eq!(
            report.primary().diagnostic.message,
            "linking failed with `ld.lld`"
        );
        let causes = &report.report.groups()[0].causes;
        assert_eq!(causes.len(), 3);
        assert_eq!(causes[0].diagnostic.message, "opaque linker detail");
        assert_eq!(
            causes[1].diagnostic.message,
            "write linker report: report refused"
        );
        assert!(
            causes[2]
                .diagnostic
                .message
                .contains("producer custody is unknown after ObserveExit: custody uncertain")
        );
    });
}

#[test]
fn native_codegen_failures_keep_internal_details_private_and_llvm_setup_actionable() {
    jai_base::run_on_compiler_stack(|| {
        for error in [
            jai_codegen_llvm::CodegenError::MissingType(jai_semantic_model::TypeId(73)),
            jai_codegen_llvm::CodegenError::MissingValue(jai_jir::ValueId(74)),
            jai_codegen_llvm::CodegenError::UnsupportedType {
                ty: jai_semantic_model::TypeId(73),
                message: "private type fact AggregateId(75)".into(),
            },
            jai_codegen_llvm::CodegenError::Llvm {
                message: "private generated IR %internal.76".into(),
            },
        ] {
            let failure = NativeBuildError::Codegen(NativeFailure::new(error));
            let diagnostic = failure.diagnostic(None, jai_base::TextRange::new(0, 0));
            assert_eq!(
                diagnostic.public_message(),
                format!(
                    "Internal compiler error in {}.",
                    jai_base::compiler_build_description()
                )
            );
            assert_ne!(diagnostic.message, diagnostic.public_message());
            assert_eq!(failure.rendered_message(), diagnostic.public_message());
        }
        let message = "cannot start compiler thread: resource temporarily unavailable";
        let failure = NativeBuildError::Codegen(NativeFailure::new(
            jai_codegen_llvm::CodegenError::CompilerStack {
                message: message.into(),
            },
        ));
        let diagnostic = failure.diagnostic(None, jai_base::TextRange::new(0, 0));
        assert_eq!(diagnostic.public_message(), message);
        let failure = NativeBuildError::Codegen(NativeFailure::new(
            jai_codegen_llvm::CodegenError::LlvmUnavailable {
                message: "cannot open /configured/libLLVM.so".into(),
            },
        ));
        let diagnostic = failure.diagnostic(None, jai_base::TextRange::new(0, 0));
        assert!(
            diagnostic
                .public_message()
                .contains("/configured/libLLVM.so")
        );
        assert!(
            !diagnostic
                .public_message()
                .contains("Internal compiler error")
        );
        let failure = NativeBuildError::Codegen(NativeFailure::new(
            jai_codegen_llvm::CodegenError::UnsupportedOption {
                message: "disable_mem2reg requires an unoptimized build".into(),
            },
        ));
        let diagnostic = failure.diagnostic(Some(FileId(8125)), jai_base::TextRange::new(3, 9));
        assert_eq!(
            diagnostic.public_message(),
            "disable_mem2reg requires an unoptimized build"
        );
        assert_eq!(diagnostic.file(), Some(FileId(8125)));
        assert_eq!(diagnostic.range(), jai_base::TextRange::new(3, 9));
        let failure = NativeBuildError::Codegen(NativeFailure::new(
            jai_codegen_llvm::CodegenError::SourceOperation {
                message: "#bytes is not yet supported for target wasm64".into(),
            },
        ));
        let diagnostic = failure.diagnostic(Some(FileId(8125)), jai_base::TextRange::new(3, 9));
        assert!(diagnostic.public_message().contains("#bytes"));
        assert!(
            diagnostic
                .public_message()
                .contains(&jai_base::compiler_build_description())
        );
        assert!(
            !diagnostic
                .public_message()
                .contains("Internal compiler error")
        );
        assert_eq!(diagnostic.file(), Some(FileId(8125)));
        assert_eq!(diagnostic.range(), jai_base::TextRange::new(3, 9));
    });
}

#[test]
fn native_jir_report_keeps_verifier_causes_and_context_order() {
    jai_base::run_on_compiler_stack(|| {
        let signature = jai_jir::SignatureId(8125);
        let mut builder =
            jai_jir::FunctionBuilder::new(signature, jai_semantic_model::ExecutableSignature {
                parameters: Vec::new(),
                returns: Vec::new(),
                calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            });
        builder.create_block();
        let errors = builder
            .finish()
            .expect_err("unterminated JIR block must produce verifier causes");
        let failure = NativeBuildError::Codegen(
            NativeFailure::new(jai_codegen_llvm::CodegenError::JirVerification {
                function: "probe".into(),
                errors: errors.clone(),
            })
            .with_context(NativeContextFrame::Operation {
                name: "verify native JIR".into(),
            }),
        );
        let report = failure.source_free_diagnostic_report();
        assert_eq!(
            report.primary().diagnostic.identity,
            Some(jai_base::DiagnosticIdentity::from_kind(
                jai_base::DiagnosticIdentityKind::JaiCodegenLlvmJirVerification
            ))
        );
        assert_eq!(
            report.report.groups()[0]
                .related
                .iter()
                .map(|record| record.diagnostic.message.as_str())
                .collect::<Vec<_>>(),
            vec!["verify native JIR"]
        );
        assert_eq!(
            report.report.groups()[0]
                .causes
                .iter()
                .map(|record| record.diagnostic.message.clone())
                .collect::<Vec<_>>(),
            errors.iter().map(ToString::to_string).collect::<Vec<_>>()
        );
        assert_eq!(
            report
                .diagnostics()
                .iter()
                .map(|record| record.diagnostic.message.clone())
                .collect::<Vec<_>>(),
            std::iter::once(report.primary().diagnostic.message.clone())
                .chain(std::iter::once("verify native JIR".into()))
                .chain(errors.iter().map(ToString::to_string))
                .collect::<Vec<_>>()
        );
        let human = render_diagnostic_report(
            &report.report,
            jai_base::RenderOptions {
                color: false,
                ..Default::default()
            },
            &report.workspace_by_group,
        )
        .join("\n");
        let json = render_diagnostic_report_jsonl_v1(&report.report)
            .expect("native verifier machine report")
            .join("\n");
        for rendered in [human, json] {
            assert!(rendered.contains("Internal compiler error"), "{rendered}");
            assert!(
                rendered.contains(&jai_base::compiler_build_description()),
                "{rendered}"
            );
            assert!(
                !rendered.contains("block 0 has no terminator"),
                "{rendered}"
            );
        }
    });
}

#[test]
fn driver_diagnostic_join_keeps_canonical_workspace_labels_and_source_snapshots() {
    jai_base::run_on_compiler_stack(|| {
        let file = FileId(710);
        let range = jai_base::TextRange::new(0, 5);
        let canonical_cause = jai_base::SemanticCause::internal(
            jai_base::Diagnostic::in_file(file, jai_base::Severity::Error, range, "shared failure")
                .with_identity(jai_base::DiagnosticIdentity::from_kind(
                    jai_base::DiagnosticIdentityKind::JaiDriverFailureFallback,
                )),
        );
        let independent_cause = jai_base::SemanticCause::internal(
            jai_base::Diagnostic::in_file(file, jai_base::Severity::Error, range, "shared failure")
                .with_identity(jai_base::DiagnosticIdentity::from_kind(
                    jai_base::DiagnosticIdentityKind::JaiDriverFailureFallback,
                )),
        );
        let workspace_a = diagnostic_workspace(1, "workspace A");
        let workspace_duplicate = diagnostic_workspace(2, "duplicate A workspace");
        let workspace_b = diagnostic_workspace(3, "workspace B");
        let first = source_backed_driver_diagnostic(
            &canonical_cause,
            0,
            Some(workspace_a.clone()),
            retained_diagnostic_source(file, 11, 0x11, "/project/a.jai", b"alpha failure text\n"),
            None,
        );
        let duplicate = source_backed_driver_diagnostic(
            &canonical_cause,
            1,
            Some(workspace_duplicate.clone()),
            retained_diagnostic_source(
                file,
                12,
                0x12,
                "/project/duplicate.jai",
                b"duplicate failure context\n",
            ),
            Some("dependent A context"),
        );
        let independent = source_backed_driver_diagnostic(
            &independent_cause,
            2,
            Some(workspace_b.clone()),
            retained_diagnostic_source(file, 13, 0x13, "/project/b.jai", b"bravo failure text\n"),
            None,
        );

        let report = merge_driver_diagnostics(vec![first, duplicate, independent])
            .expect("the inputs contain diagnostic groups");
        assert_eq!(report.report.groups().len(), 2);
        assert_eq!(
            report.report.groups()[0].related[0]
                .diagnostic
                .failure_occurrence(),
            canonical_cause.diagnostic().failure_occurrence()
        );
        assert_eq!(
            report.workspace_by_group,
            vec![Some(workspace_a.clone()), Some(workspace_b.clone())],
            "the duplicate contributes context but cannot replace the selected primary's label"
        );
        assert_eq!(
            report.report.groups()[0]
                .primary
                .diagnostic
                .failure_occurrence(),
            canonical_cause.diagnostic().failure_occurrence()
        );
        assert_eq!(
            report.report.groups()[1]
                .primary
                .diagnostic
                .failure_occurrence(),
            independent_cause.diagnostic().failure_occurrence()
        );
        assert_eq!(
            report.report.groups()[0]
                .related
                .iter()
                .map(|record| record.diagnostic.message.as_str())
                .collect::<Vec<_>>(),
            vec!["shared failure", "dependent A context"]
        );

        let retained_bytes = |record: &jai_base::DiagnosticReportRecord| {
            report
                .report
                .sources
                .get(record.source.expect("record has a retained source"))
                .expect("source reference is remapped into the merged arena")
                .bytes
                .to_vec()
        };
        assert_eq!(
            retained_bytes(&report.report.groups()[0].primary),
            b"alpha failure text\n"
        );
        assert_eq!(
            retained_bytes(&report.report.groups()[0].related[0]),
            b"duplicate failure context\n"
        );
        assert_eq!(
            retained_bytes(&report.report.groups()[0].related[1]),
            b"duplicate failure context\n"
        );
        assert_eq!(
            retained_bytes(&report.report.groups()[1].primary),
            b"bravo failure text\n"
        );
        assert_eq!(report.report.sources.len(), 3);
        assert_eq!(report.report.error_count(), 2);

        let rendered = render_diagnostic_report(
            &report.report,
            jai_base::RenderOptions::default(),
            &report.workspace_by_group,
        );
        assert_eq!(rendered.len(), 2);
        assert!(rendered[0].contains("In Workspace 1 (\"workspace A\"):"));
        assert!(rendered[0].contains("/project/a.jai"));
        assert!(rendered[0].contains("/project/duplicate.jai"));
        assert!(rendered[0].contains("dependent A context"));
        assert!(!rendered[0].contains("duplicate A workspace"));
        assert!(rendered[1].contains("In Workspace 3 (\"workspace B\"):"));
        assert!(rendered[1].contains("/project/b.jai"));

        let jsonl = render_diagnostic_report_jsonl_v1(&report.report).unwrap();
        let diagnostics = jsonl
            .iter()
            .filter_map(|line| {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                (value["record_type"] == "diagnostic").then_some(value)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic["role"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["primary", "related", "related", "primary"]
        );
        assert_eq!(
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic["group"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![0, 0, 0, 1]
        );
        assert_eq!(
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic["source_ref"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![0, 1, 1, 2]
        );
    });
}

#[test]
fn native_link_projection_keeps_missing_tool_and_library_facts() {
    jai_base::run_on_compiler_stack(|| {
        let searched = vec!["/missing/ld.lld".into(), "/other/ld.lld".into()];
        let missing_tool =
            NativeBuildError::Link(NativeFailure::new(jai_link::LinkError::ToolNotFound {
                tool: "ld.lld".into(),
                searched: searched.clone(),
                source: jai_link::ToolSearchSource::Host,
            }));
        let diagnostic =
            missing_tool.diagnostic(Some(FileId(8124)), jai_base::TextRange::new(0, 0));
        assert_eq!(
            diagnostic.identity,
            Some(jai_base::DiagnosticIdentity::from_kind(
                jai_base::DiagnosticIdentityKind::JaiLinkToolNotFound
            ))
        );
        assert!(diagnostic.arguments.iter().any(|argument| matches!(argument, jai_base::DiagnosticArgument::Path(path) if path == "/missing/ld.lld")));
        let missing_library = jai_link::LinkError::MissingArchive {
            layout: None,
            kind: "runtime",
            searched,
        };
        assert_eq!(
            missing_library.identity(),
            jai_base::DiagnosticIdentity::from_kind(
                jai_base::DiagnosticIdentityKind::JaiLinkMissingArchive
            )
        );
        assert!(missing_library.arguments().iter().any(|argument| matches!(argument, jai_base::DiagnosticArgument::Name(name) if name == "runtime")));
    });
}

#[test]
fn native_missing_tool_help_follows_the_selected_source() {
    use jai_link::ToolSearchSource;

    jai_base::run_on_compiler_stack(|| {
        for (tool, source, help) in [
            (
                "wasm-ld",
                ToolSearchSource::Host,
                "put the directory containing `wasm-ld` on `PATH`; install the tool if needed",
            ),
            (
                "lld-link",
                ToolSearchSource::EnvironmentOverride {
                    variable: "JAI_LLD_LINK",
                    command: "selected-lld-link".into(),
                },
                "correct `JAI_LLD_LINK` or unset it to use the default tool selection",
            ),
            (
                "lld",
                ToolSearchSource::Distribution,
                "restore `bin/lld` from the same compiler distribution",
            ),
            (
                "lld",
                ToolSearchSource::DistributionBinEntry,
                "repair the existing `bin/lld` entry; it takes precedence over host LLVM",
            ),
            (
                "ld64.lld",
                ToolSearchSource::DistributionExternal,
                "put the directory containing `ld64.lld` on `PATH` as an absolute path; install the host LLVM tool if needed",
            ),
        ] {
            let native =
                NativeBuildError::Link(NativeFailure::new(jai_link::LinkError::ToolNotFound {
                    tool: tool.into(),
                    searched: vec!["missing/tool".into()],
                    source,
                }));
            let report = native.source_free_diagnostic_report();
            let group = &report.report.groups()[0];
            assert_eq!(group.causes.len(), 1);
            assert!(group.causes[0].diagnostic.is_help);
            assert_eq!(group.causes[0].diagnostic.message, help);
            assert!(report.primary().diagnostic.message.contains("missing/tool"));
            let human = render_diagnostic_report(
                &report.report,
                jai_base::RenderOptions {
                    color: false,
                    ..Default::default()
                },
                &report.workspace_by_group,
            )
            .join("\n");
            assert!(human.contains(help), "{human}");
            let json = render_diagnostic_report_jsonl_v1(&report.report).unwrap();
            let help_record: serde_json::Value =
                serde_json::from_str(json.last().unwrap()).unwrap();
            assert_eq!(help_record["version"], 1);
            assert_eq!(help_record["role"], "cause");
            assert_eq!(help_record["severity"], "help");
            assert_eq!(help_record["message"], help);
        }
        let spawn = NativeBuildError::Link(NativeFailure::new(jai_link::LinkError::Spawn {
            tool: "ld.lld".into(),
            message: "permission denied".into(),
        }));
        let report = spawn.source_free_diagnostic_report();
        assert!(report.report.groups()[0].causes.is_empty());
    });
}

#[test]
fn error_display_retains_all_report_messages_while_debug_stays_bounded() {
    let first = crate::DriverDiagnostic::source_free(jai_base::UnitId(1), "first failure", 0);
    let second = crate::DriverDiagnostic::source_free(jai_base::UnitId(2), "second failure", 1);
    let error =
        source_free_driver_error_with_diagnostics(crate::DriverError::Diagnostic(first), [second]);
    let displayed = error.to_string();
    assert!(displayed.contains("first failure"), "{displayed}");
    assert!(displayed.contains("second failure"), "{displayed}");
    let debug = format!("{error:?}");
    assert!(!debug.contains("first failure"), "{debug}");
    assert!(!debug.contains("second failure"), "{debug}");
}

#[test]
fn native_link_projection_points_once_and_keeps_raw_output_unlocated() {
    let output = "lld: error: unable to find library -lA\nlld: error: unable to find library -lB";
    let error = jai_link::LinkError::Failed {
        tool: "lld".into(),
        command: "lld -lA -lB".into(),
        stderr: output.into(),
    };
    assert_eq!(error.linker_causes().count(), 2);
    let failure = NativeBuildError::Link(
        NativeFailure::new(error)
            .with_context(NativeContextFrame::Target {
                triple: "wasm64-unknown-unknown".into(),
            })
            .with_context(NativeContextFrame::Library {
                name: "A".into(),
                file: FileId(10),
                range: jai_base::TextRange::new(8, 12),
            }),
    );
    let report = failure.source_free_diagnostic_report();
    let group = &report.report.groups()[0];
    assert_eq!(report.primary().diagnostic.file(), Some(FileId(10)));
    assert_eq!(group.related.len(), 1);
    assert_eq!(group.related[0].diagnostic.file(), None);
    assert_eq!(group.causes[0].diagnostic.file(), None);
    assert_eq!(group.causes[0].diagnostic.message, output);
    assert!(group.causes[1].diagnostic.is_help);
}
