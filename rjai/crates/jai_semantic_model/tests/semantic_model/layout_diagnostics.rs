use jai_base::{
    DiagnosticArgument, DiagnosticIdentityKind, FileId, ModuleRootFingerprint, SourceAnchor,
    SourceDb, SourceOriginSnapshot, SourceRevision, TextRange, UnitFingerprint, UnitId,
    UnitInstanceFingerprint,
};
use jai_semantic_model::{
    AggregateKey, AggregateKind, AggregateMemberAccess, AggregateMemberAccessPolicy,
    AggregateMemberExposure, AggregateMemberId, AggregateMemberLayout, AggregateMemberPath,
    AggregateMemberPlacement, AggregateMemberRecord, AggregateMemberSource,
    AggregateMemberSourceSite, AggregateMemberVisibility, AggregateSourceId, ConstantExpression,
    ConstantExpressionKind, ConstantOperand, ContextExtent, FieldInitializationSpec, FieldSpec,
    FieldTypeSpec, LayoutError, LayoutFailureCause, LayoutStore, MAX_TYPE_NESTING,
    MemberProductBuilder, PrimitiveType, SemanticStoreOwner, TargetSpec, Type, TypeId,
};

const MEMBER_FILE: FileId = FileId(11);
const MEMBER_RANGE: TextRange = TextRange::new(23, 41);
const DEMAND: SourceAnchor = SourceAnchor {
    file: FileId(19),
    span: TextRange::new(61, 79),
};

fn constant_expression(source: &[u8], kind: ConstantExpressionKind) -> ConstantExpression {
    let mut source_db = SourceDb::new();
    let file = source_db.add_file("/layout-diagnostics.jai", source.to_vec());
    let source_file = source_db
        .get(file)
        .expect("test source is admitted")
        .clone();
    let instance = UnitInstanceFingerprint::standalone(
        &source_file.path,
        "test",
        "host",
        "layout-diagnostics",
    );
    let source_origin = std::sync::Arc::new(SourceOriginSnapshot::new(instance, source_file, &[]));
    ConstantExpression::new(
        ConstantOperand::from_snapshot(source_origin, TextRange::new(0, source.len()))
            .expect("fixture expression spans its retained source"),
        kind,
    )
}

struct SourceField {
    name: String,
    ty: TypeId,
    source: AggregateMemberSource,
}

#[derive(Default)]
struct SourceIssuers(
    std::collections::BTreeMap<FileId, (jai_semantic_model::DeclarationIdentityIssuer, u32)>,
);

impl SourceIssuers {
    fn member(&mut self, name: &str, ty: TypeId, file: FileId) -> SourceField {
        let (issuer, next_row) = self.0.entry(file).or_insert_with(|| {
            (
                jai_semantic_model::DeclarationIdentityIssuer::new(
                    jai_base::SourceOwnerIdentity::Instance((
                        UnitId(7),
                        jai_semantic_model::FileNamespaceId::Standalone {
                            unit: UnitId(7),
                            file,
                        },
                    )),
                    file,
                ),
                0,
            )
        });
        let row = *next_row;
        *next_row += 1;
        SourceField {
            name: name.into(),
            ty,
            source: AggregateMemberSource {
                logical: issuer.issue().unwrap(),
                owner: jai_base::SourceOwnerIdentity::Instance(UnitId(7)),
                file,
                revision: SourceRevision(13),
                declaration: jai_semantic_model::SourceDeclarationOwner(row),
                occurrence: None,
            },
        }
    }
}

fn record(identity: AggregateMemberId, field: SourceField) -> AggregateMemberRecord<FieldSpec> {
    AggregateMemberRecord::authored(
        identity,
        field.name,
        AggregateMemberSourceSite::Source(field.source),
        AggregateMemberAccessPolicy::Lexical(AggregateMemberAccess {
            visibility: AggregateMemberVisibility::Module,
            origin: jai_semantic_model::MemberAccessOrigin::Instance {
                physical: UnitFingerprint([7; 32]),
                module_root: ModuleRootFingerprint([7; 32]),
            },
        }),
        Vec::new(),
        FieldSpec {
            ty: FieldTypeSpec::Known(field.ty),
            initialization: FieldInitializationSpec::ImplicitDefault,
            union_tag: None.into(),
            layout: AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: AggregateMemberExposure::Direct,
        },
    )
}

fn install_fields(
    definition: &mut jai_semantic_model::AggregateDef,
    fields: Vec<(TextRange, SourceField)>,
) {
    let source = definition.source.unwrap();
    let mut product = MemberProductBuilder::new();
    for (ordinal, (range, field)) in fields.into_iter().enumerate() {
        product
            .push(record(
                AggregateMemberId {
                    source,
                    range,
                    ordinal: ordinal as u32,
                },
                field,
            ))
            .unwrap();
    }
    definition.set_template_fields(product.finish());
}

fn edit_field(
    definition: &mut jai_semantic_model::AggregateDef,
    name: &str,
    edit: impl FnOnce(&mut AggregateMemberRecord<FieldSpec>),
) {
    let mut fields = definition.template_fields().unwrap().members().to_vec();
    edit(
        fields
            .iter_mut()
            .find(|member| member.name == name)
            .expect("test field exists"),
    );
    let mut product = MemberProductBuilder::new();
    for member in fields {
        product.push(member).unwrap();
    }
    definition.set_template_fields(product.finish());
}

fn reserve_struct(
    owner: &SemanticStoreOwner,
    qualified_name: &str,
    members: Vec<SourceField>,
) -> (jai_semantic_model::AggregateWriteDraft, TypeId) {
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: qualified_name.into(),
            source_fingerprint: 604,
        })
        .unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    let source = AggregateSourceId::new(604, TextRange::new(0, 0));
    draft.set_source(source);
    install_fields(
        draft.definition_mut(),
        members
            .into_iter()
            .enumerate()
            .map(|(ordinal, member)| (TextRange::new(23 + ordinal * 20, 31 + ordinal * 20), member))
            .collect(),
    );
    draft.definition_mut().source_complete = true;
    (draft, ty)
}

fn publish(draft: jai_semantic_model::AggregateWriteDraft, owner: &SemanticStoreOwner) {
    draft.publish(owner.records().input_receipt()).unwrap();
}

fn recursive_fixture() -> (SemanticStoreOwner, TypeId) {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let (mut draft, recursive) = reserve_struct(&owner, "Scope::Recursive", Vec::new());
    let source = draft.definition().source.unwrap();
    let mut product = MemberProductBuilder::new();
    product
        .push(record(
            AggregateMemberId {
                source,
                range: MEMBER_RANGE,
                ordinal: 0,
            },
            sources.member("child", recursive, MEMBER_FILE),
        ))
        .unwrap();
    draft.definition_mut().set_template_fields(product.finish());
    publish(draft, &owner);
    (owner, recursive)
}

fn assert_recursive_failure(error: &LayoutError, member_file: FileId, member_range: TextRange) {
    let expected = jai_semantic_model::LayoutFailure {
        cause: LayoutFailureCause::Recursive {
            aggregate: "Scope.Recursive".into(),
            member: Some("child".into()),
            contained: "Scope.Recursive".into(),
        },
        source: Some(SourceAnchor {
            file: member_file,
            span: member_range,
        }),
    };
    let failure = error.source_failure().expect("frozen layout failure");
    assert_eq!(failure, &expected);
    let diagnostic = failure.diagnostic(Some(DEMAND));
    assert_eq!(
        diagnostic.identity.unwrap().kind_variant(),
        Some(DiagnosticIdentityKind::SemaLayoutRecursive)
    );
    assert_eq!(diagnostic.arguments, vec![
        DiagnosticArgument::type_display("Scope.Recursive"),
        DiagnosticArgument::type_display("Scope.Recursive"),
        DiagnosticArgument::name("child"),
    ]);
    assert_eq!(diagnostic.file(), Some(member_file));
    assert_eq!(diagnostic.range(), member_range);
    assert_eq!(diagnostic.notes.len(), 1);
    assert_eq!(diagnostic.notes[0].file(), Some(DEMAND.file));
    assert_eq!(diagnostic.notes[0].range(), DEMAND.span);
    assert_eq!(diagnostic.notes[0].message, "The layout is required here.");
}

#[test]
fn records_query_preserves_the_recursive_failure_and_diagnostic() {
    let (owner, recursive) = recursive_fixture();
    let records = owner.records();
    let recorded = LayoutStore::new()
        .layout_of_records(&records, recursive, &TargetSpec::linux_x86_64())
        .unwrap_err();
    let stored = {
        let stores = owner.read();
        LayoutStore::new()
            .layout_of(
                &stores.types,
                &stores.aggregates,
                recursive,
                &TargetSpec::linux_x86_64(),
            )
            .unwrap_err()
    };
    assert_eq!(recorded.root_cause(), stored.root_cause());
    assert_recursive_failure(&stored, MEMBER_FILE, MEMBER_RANGE);
    assert_recursive_failure(&recorded, MEMBER_FILE, MEMBER_RANGE);
    assert_eq!(recorded.message(), stored.message());
}

#[test]
fn construction_query_preserves_the_recursive_failure_and_diagnostic() {
    let (owner, recursive) = recursive_fixture();
    let construction = owner.construction();
    let constructed = LayoutStore::new()
        .layout_of_construction(&construction, recursive, &TargetSpec::linux_x86_64())
        .unwrap_err();
    let stored = {
        let stores = owner.read();
        LayoutStore::new()
            .layout_of(
                &stores.types,
                &stores.aggregates,
                recursive,
                &TargetSpec::linux_x86_64(),
            )
            .unwrap_err()
    };
    assert_eq!(constructed.root_cause(), stored.root_cause());
    assert_recursive_failure(&stored, MEMBER_FILE, MEMBER_RANGE);
    assert_recursive_failure(&constructed, MEMBER_FILE, MEMBER_RANGE);
    assert_eq!(constructed.message(), stored.message());
}

#[test]
fn pointer_recursion_remains_valid_through_all_layout_views() {
    let (owner, recursive) = recursive_fixture();
    let records = owner.records();
    let construction = owner.construction();
    let pointer = owner.intern_type(Type::Pointer {
        pointee: recursive,
        typed: true,
    });
    let mut layouts = LayoutStore::new();
    let recorded = layouts
        .layout_of_records(&records, pointer, &TargetSpec::linux_x86_64())
        .unwrap();
    assert_eq!(
        (
            layouts.get(recorded).unwrap().size,
            layouts.get(recorded).unwrap().align
        ),
        (8, 8)
    );
    let mut layouts = LayoutStore::new();
    let constructed = layouts
        .layout_of_construction(&construction, pointer, &TargetSpec::linux_x86_64())
        .unwrap();
    assert_eq!(
        (
            layouts.get(constructed).unwrap().size,
            layouts.get(constructed).unwrap().align
        ),
        (8, 8)
    );
    let stores = owner.read();
    let mut layouts = LayoutStore::new();
    let stored = layouts
        .layout_of(
            &stores.types,
            &stores.aggregates,
            pointer,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(
        (
            layouts.get(stored).unwrap().size,
            layouts.get(stored).unwrap().align
        ),
        (8, 8)
    );
}

#[test]
fn array_overflow_names_and_locates_the_exact_record_member() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let huge_array = owner.intern_type(Type::FixedArray {
        element: u64_type,
        length: u64::MAX,
    });
    let (draft, huge) = reserve_struct(&owner, "Scope::Huge", vec![sources.member(
        "data",
        huge_array,
        MEMBER_FILE,
    )]);
    publish(draft, &owner);
    let error = LayoutStore::new()
        .layout_of_records(&owner.records(), huge, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::ArrayTooLarge {
            path: "Scope.Huge.data".into()
        }
    );
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(23, 31)
        })
    );
    let diagnostic = error.source_failure().unwrap().diagnostic(Some(DEMAND));
    assert_eq!(
        diagnostic.identity.unwrap().kind_variant(),
        Some(DiagnosticIdentityKind::SemaLayoutArrayTooLarge)
    );
    assert_eq!(diagnostic.arguments, vec![DiagnosticArgument::name(
        "Scope.Huge.data"
    )]);
    assert_eq!(diagnostic.range(), TextRange::new(23, 31));
    assert_eq!(diagnostic.notes.len(), 1);
}

#[test]
fn aggregate_end_overflow_keeps_the_member_that_overflows() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let near_limit = owner.intern_type(Type::FixedArray {
        element: u64_type,
        length: u64::MAX / 8,
    });
    let (draft, ty) = reserve_struct(&owner, "Scope::Total", vec![
        sources.member("first", near_limit, MEMBER_FILE),
        sources.member("second", near_limit, MEMBER_FILE),
    ]);
    publish(draft, &owner);
    let error = LayoutStore::new()
        .layout_of_records(&owner.records(), ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::SizeOverflow {
            path: "Scope.Total.second".into()
        }
    );
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(43, 51)
        })
    );
}

#[test]
fn invalid_alignment_error_keeps_the_exact_record_member() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let (mut draft, ty) = reserve_struct(&owner, "Scope::BadAlignment", vec![sources.member(
        "payload",
        u8_type,
        MEMBER_FILE,
    )]);
    edit_field(draft.definition_mut(), "payload", |member| {
        member.payload.layout.alignment = Some(3)
    });
    publish(draft, &owner);
    let error = LayoutStore::new()
        .layout_of_records(&owner.records(), ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::InvalidAlignment {
            path: "Scope.BadAlignment.payload".into(),
            alignment: 3
        }
    );
    let member_error = LayoutStore::new()
        .member_layout_of_records(&owner.records(), ty, "payload", &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(member_error.source_failure(), error.source_failure());
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(23, 31)
        })
    );
}

#[test]
fn overlay_error_uses_the_record_member_and_source() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let (mut draft, ty) = reserve_struct(&owner, "Scope::Overlay", vec![
        sources.member("small", u8_type, MEMBER_FILE),
        sources.member("large", u64_type, MEMBER_FILE),
    ]);
    edit_field(draft.definition_mut(), "large", |member| {
        member.payload.layout.placement = AggregateMemberPlacement::ResolvedSemantic {
            path: AggregateMemberPath::direct(0),
            overlay: true,
        };
    });
    publish(draft, &owner);
    let error = LayoutStore::new()
        .layout_of_records(&owner.records(), ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::OverlayOutOfBounds {
            member: "large".into(),
            offset: 0,
            size: 8,
            storage_size: 1,
        }
    );
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(43, 51)
        })
    );
}

#[test]
fn context_extent_failure_keeps_the_record_member() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let (mut draft, ty) = reserve_struct(&owner, "Scope::SmallContext", vec![sources.member(
        "payload",
        u64_type,
        MEMBER_FILE,
    )]);
    draft.definition_mut().context_extent =
        Some(ContextExtent::new(std::num::NonZeroU64::new(1).unwrap()));
    publish(draft, &owner);
    let error = LayoutStore::new()
        .layout_of_records(&owner.records(), ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::ContextExtentExceeded {
            member: "payload".into(),
            needed: 8,
            reserved: 1,
        }
    );
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(23, 31)
        })
    );
}

#[test]
fn context_extent_rounds_stride_to_selected_natural_alignment() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    for (extent, alignment, expected_size) in [(4096, 8, 4096), (4097, 8, 4104), (4097, 64, 4160)] {
        let (mut draft, context) = reserve_struct(
            &owner,
            &format!("Scope::Context{extent}Align{alignment}"),
            vec![sources.member("payload", u64_type, MEMBER_FILE)],
        );
        draft.definition_mut().context_extent = Some(ContextExtent::new(
            std::num::NonZeroU64::new(extent).unwrap(),
        ));
        edit_field(draft.definition_mut(), "payload", |member| {
            member.payload.layout.alignment = Some(alignment);
        });
        publish(draft, &owner);
        let array = owner.intern_type(Type::FixedArray {
            element: context,
            length: 2,
        });
        let (outer_draft, outer) = reserve_struct(
            &owner,
            &format!("Scope::Outer{extent}Align{alignment}"),
            vec![
                sources.member("before", u8_type, MEMBER_FILE),
                sources.member("context", context, MEMBER_FILE),
                sources.member("after", u8_type, MEMBER_FILE),
            ],
        );
        publish(outer_draft, &owner);
        let records = owner.records();
        let target = TargetSpec::linux_x86_64();
        let mut layouts = LayoutStore::new();
        let context_layout = layouts
            .layout_of_records(&records, context, &target)
            .unwrap();
        let context_layout = layouts.get(context_layout).unwrap();
        assert_eq!(
            (context_layout.size, context_layout.align),
            (expected_size, alignment)
        );
        let array_layout = layouts.layout_of_records(&records, array, &target).unwrap();
        assert_eq!(layouts.get(array_layout).unwrap().size, expected_size * 2);
        let outer_layout = layouts.layout_of_records(&records, outer, &target).unwrap();
        let outer_layout = layouts.get(outer_layout).unwrap();
        assert_eq!(outer_layout.fields[1].offset, alignment);
        assert_eq!(outer_layout.size, alignment + expected_size + alignment);
    }
}

#[test]
fn context_capacity_checks_field_end_before_stride_rounding() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let u64_type = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let (mut draft, context) = reserve_struct(&owner, "Scope::NineByteContext", vec![
        sources.member("wide", u64_type, MEMBER_FILE),
        sources.member("last", u8_type, MEMBER_FILE),
    ]);
    draft.definition_mut().context_extent =
        Some(ContextExtent::new(std::num::NonZeroU64::new(9).unwrap()));
    publish(draft, &owner);
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of_records(&owner.records(), context, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!((layout.size, layout.align), (16, 8));
    assert_eq!(layout.fields[1].offset, 8);
}

#[test]
fn member_path_query_freezes_the_last_resolved_member_source() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let (draft, ty) = reserve_struct(&owner, "Scope::Path", vec![sources.member(
        "payload",
        u8_type,
        MEMBER_FILE,
    )]);
    publish(draft, &owner);
    let error = LayoutStore::new()
        .member_path_layout_records(
            &owner.records(),
            ty,
            &[
                jai_base::PlacementStep::Field(0),
                jai_base::PlacementStep::Field(1),
            ],
            &TargetSpec::linux_x86_64(),
        )
        .unwrap_err();
    assert!(
        matches!(error.root_cause(), LayoutError::UnsupportedType(message) if message == "placement path crosses a non-aggregate member")
    );
    assert_eq!(
        error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(23, 31)
        })
    );
}

#[test]
fn records_and_construction_preserve_unresolved_interface_source_and_missing_causes() {
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let unknown = owner.intern_type(Type::Unknown {
        name: "Missing".into(),
    });
    let symbolic = owner.intern_type(Type::FixedArraySymbolic {
        element: u8_type,
        length: "N".into(),
        generic: None,
        extent: constant_expression(b"N", ConstantExpressionKind::Name("N".into())),
    });
    let source_error = owner.intern_type(Type::Error);
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Interface,
            qualified_name: "Scope::Drawable".into(),
            source_fingerprint: 604,
        })
        .unwrap();
    draft.definition_mut().source_complete = true;
    let interface = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: Vec::new(),
    });
    publish(draft, &owner);
    let expected = [
        (unknown, LayoutFailureCause::UnresolvedType {
            name: "Missing (unresolved)".into(),
        }),
        (symbolic, LayoutFailureCause::UnresolvedType {
            name: "[N] u8".into(),
        }),
        (interface, LayoutFailureCause::Interface {
            name: "Scope.Drawable".into(),
        }),
        (source_error, LayoutFailureCause::SourceError {
            ty: source_error,
            name: "an unresolved type".into(),
        }),
        (TypeId(u32::MAX), LayoutFailureCause::Internal {
            error: Box::new(LayoutError::MissingType(TypeId(u32::MAX))),
            name: "an unresolved type".into(),
        }),
    ];
    let records = owner.records();
    let construction = owner.construction();
    for (ty, expected) in expected {
        let recorded = LayoutStore::new()
            .layout_of_records(&records, ty, &TargetSpec::linux_x86_64())
            .unwrap_err();
        let constructed = LayoutStore::new()
            .layout_of_construction(&construction, ty, &TargetSpec::linux_x86_64())
            .unwrap_err();
        let stored = {
            let stores = owner.read();
            LayoutStore::new()
                .layout_of(
                    &stores.types,
                    &stores.aggregates,
                    ty,
                    &TargetSpec::linux_x86_64(),
                )
                .unwrap_err()
        };
        assert_eq!(recorded.source_failure().unwrap().cause, expected);
        assert_eq!(constructed.source_failure().unwrap().cause, expected);
        assert_eq!(stored.source_failure().unwrap().cause, expected);
    }
}

#[test]
fn record_type_nesting_limit_returns_a_precise_cause() {
    jai_base::run_on_compiler_stack(|| {
        let owner = SemanticStoreOwner::new();
        let mut nested = owner.intern_type(Type::Primitive(PrimitiveType::U8));
        for _ in 0..=MAX_TYPE_NESTING {
            nested = owner.intern_type(Type::FixedArray {
                element: nested,
                length: 1,
            });
        }
        let records = owner.records();
        let construction = owner.construction();
        for error in [
            LayoutStore::new()
                .layout_of_records(&records, nested, &TargetSpec::linux_x86_64())
                .unwrap_err(),
            LayoutStore::new()
                .layout_of_construction(&construction, nested, &TargetSpec::linux_x86_64())
                .unwrap_err(),
        ] {
            assert_eq!(
                error.source_failure().unwrap().cause,
                LayoutFailureCause::TypeNestingLimit {
                    name: "an unresolved type".into()
                }
            );
        }
    });
}

#[test]
fn record_error_keeps_the_exact_old_member_and_source_after_publication() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let u8_type = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let u32_type = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let (mut draft, ty) = reserve_struct(&owner, "Scope::Manual", vec![
        sources.member("first", u8_type, MEMBER_FILE),
        sources.member("anchor", u8_type, MEMBER_FILE),
        sources.member("value", u32_type, MEMBER_FILE),
    ]);
    let aggregate = draft.id();
    // A provisional aggregate may be corrected; a published complete one is immutable.
    draft.definition_mut().source_complete = false;
    let definition = draft.definition_mut();
    edit_field(definition, "anchor", |member| {
        member.identity.range = TextRange::new(43, 49);
        member.payload.layout.alignment = Some(2);
    });
    edit_field(definition, "value", |member| {
        member.identity.range = TextRange::new(63, 68);
        member.payload.layout.placement = AggregateMemberPlacement::ResolvedSemantic {
            path: AggregateMemberPath::direct(1),
            overlay: false,
        };
    });
    publish(draft, &owner);
    let old_records = owner.records();
    old_records.aggregate_record(aggregate).unwrap();
    let old_error = LayoutStore::new()
        .layout_of_records(&old_records, ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        old_error.source_failure().unwrap().cause,
        LayoutFailureCause::MisalignedPlacement {
            member: "value".into(),
            offset: 2,
            alignment: 4
        }
    );
    assert_eq!(
        old_error.source_failure().unwrap().source,
        Some(SourceAnchor {
            file: MEMBER_FILE,
            span: TextRange::new(63, 68)
        })
    );
    let receipt = old_records.input_receipt();
    let mut replacement = owner.edit_aggregate(aggregate, &receipt).unwrap();
    let definition = replacement.definition_mut();
    install_fields(definition, vec![
        (
            TextRange::new(23, 31),
            sources.member("first", u8_type, MEMBER_FILE),
        ),
        (
            TextRange::new(101, 107),
            sources.member("anchor", u8_type, FileId(31)),
        ),
        (
            TextRange::new(121, 129),
            sources.member("repaired", u32_type, FileId(37)),
        ),
    ]);
    edit_field(definition, "anchor", |member| {
        member.payload.layout.alignment = Some(4)
    });
    edit_field(definition, "repaired", |member| {
        member.payload.layout.placement = AggregateMemberPlacement::ResolvedSemantic {
            path: AggregateMemberPath::direct(1),
            overlay: false,
        };
    });
    replacement.publish(receipt).unwrap();
    let old_again = LayoutStore::new()
        .layout_of_records(&old_records, ty, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(old_again.source_failure(), old_error.source_failure());
    assert_eq!(old_again.message(), old_error.message());
    assert_eq!(
        old_again.source_failure().unwrap().diagnostic(Some(DEMAND)),
        old_error.source_failure().unwrap().diagnostic(Some(DEMAND))
    );
    let mut layouts = LayoutStore::new();
    let id = layouts
        .layout_of_records(&owner.records(), ty, &TargetSpec::linux_x86_64())
        .expect("new valid record has a layout");
    assert_eq!(layouts.get(id).unwrap().fields[2].name, "repaired");
    assert_eq!(layouts.get(id).unwrap().fields[2].offset, 4);
}

#[test]
fn anonymous_recursive_type_uses_the_pinned_parent_member_spelling() {
    let mut sources = SourceIssuers::default();
    let owner = SemanticStoreOwner::new();
    let (mut anonymous_draft, anonymous_type) = reserve_struct(
        &owner,
        "Scope::Container::__anonymous_Struct_32",
        Vec::new(),
    );
    anonymous_draft.definition_mut().anonymous = true;
    install_fields(anonymous_draft.definition_mut(), vec![(
        MEMBER_RANGE,
        sources.member("child", anonymous_type, MEMBER_FILE),
    )]);
    publish(anonymous_draft, &owner);
    let (mut parent_draft, _) = reserve_struct(&owner, "Scope::Container", vec![sources.member(
        "item",
        anonymous_type,
        MEMBER_FILE,
    )]);
    parent_draft.definition_mut().source_complete = false;
    let parent_id = parent_draft.id();
    publish(parent_draft, &owner);
    let records = owner.records();
    records.aggregate_record(parent_id).unwrap();
    let old_error = LayoutStore::new()
        .layout_of_records(&records, anonymous_type, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        old_error.source_failure().unwrap().cause,
        LayoutFailureCause::Recursive {
            aggregate: "anonymous struct".into(),
            member: Some("child".into()),
            contained: "anonymous struct".into(),
        }
    );
    let receipt = records.input_receipt();
    let mut replacement = owner.edit_aggregate(parent_id, &receipt).unwrap();
    edit_field(replacement.definition_mut(), "item", |member| {
        member.name = "renamed".into();
        member.identity.range = TextRange::new(81, 88);
    });
    replacement.definition_mut().source_complete = true;
    replacement.publish(receipt).unwrap();
    let old_after_publication = LayoutStore::new()
        .layout_of_records(&records, anonymous_type, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        old_after_publication.source_failure(),
        old_error.source_failure()
    );
    let fresh_error = LayoutStore::new()
        .layout_of_records(
            &owner.records(),
            anonymous_type,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap_err();
    assert_eq!(
        fresh_error.source_failure().unwrap().cause,
        LayoutFailureCause::Recursive {
            aggregate: "the type of Scope.Container.renamed".into(),
            member: Some("child".into()),
            contained: "the type of Scope.Container.renamed".into(),
        }
    );
}

#[test]
fn image_construction_renders_admitted_helper_types_without_live_fallback() {
    let owner = SemanticStoreOwner::new();
    let image = std::sync::Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(image).unwrap();
    let helper = construction.intern_type(Type::Unknown {
        name: "ImageHelper".into(),
    });
    let error = LayoutStore::new()
        .layout_of_construction(&construction, helper, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert_eq!(
        error.source_failure().unwrap().cause,
        LayoutFailureCause::UnresolvedType {
            name: "ImageHelper (unresolved)".into()
        }
    );
    assert_eq!(
        error.source_failure().unwrap().diagnostic(None).arguments,
        vec![DiagnosticArgument::type_display("ImageHelper (unresolved)")]
    );
    let missing = LayoutStore::new()
        .layout_of_construction(&construction, TypeId(u32::MAX), &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert!(matches!(
        missing.source_failure().unwrap().cause,
        LayoutFailureCause::Internal { .. }
    ));
}

#[test]
fn return_carrier_layout_preserves_missing_type_provenance_across_owner_views() {
    let owner = SemanticStoreOwner::new();
    let missing_type = TypeId(u32::MAX);
    let target = TargetSpec::linux_x86_64();
    let recorded = LayoutStore::new()
        .return_carrier_layout_records(&owner.records(), &[missing_type], &target)
        .unwrap_err();
    let image = owner.snapshot();
    let stored = LayoutStore::new()
        .return_carrier_layout(image.types(), image.aggregates(), &[missing_type], &target)
        .unwrap_err();

    assert_eq!(recorded.root_cause(), stored.root_cause());
    assert!(matches!(
        recorded.root_cause(),
        LayoutError::MissingType(ty) if *ty == missing_type
    ));
    assert_eq!(
        recorded.source_failure().expect("recorded carrier failure"),
        stored.source_failure().expect("frozen carrier failure")
    );
    assert!(matches!(
        recorded.source_failure().unwrap().cause,
        LayoutFailureCause::Internal { .. }
    ));
}
