//! Aggregate birth separates own formals from original source-qualified captures.

use super::*;
use crate::{
    AggregateConstructionContext, CapturedAggregateContext, CapturedAggregateOwner,
    DeclarationIdentityIssuer, LogicalDeclarationIdentity, LogicalScopeIdentity, Substitution,
};

struct Source {
    code: jai_codetree::CodeSemanticOwner,
    scope: LogicalScopeIdentity,
    root: crate::LogicalSourceIdentity,
    formal: LogicalDeclarationIdentity,
    aggregate: LogicalDeclarationIdentity,
    procedure: LogicalDeclarationIdentity,
}

impl Source {
    fn source_image(&self, owner: &SemanticStoreOwner) -> crate::SemanticSourceImage {
        crate::source::LiveSemanticSource::from_lowered(
            crate::SemanticSource {
                constant_environment: crate::ConstantEnvironment::new(),
                declarations: Vec::new(),
                compiler_installed_aggregates: jai_base::Revised::new(Default::default()),
                installed_type_bindings: Default::default(),
                diagnostics: None,
            },
            owner.clone(),
            Some(self.code),
            crate::TargetSpec::linux_x86_64(),
            None,
        )
        .snapshot()
        .unwrap()
    }

    fn new(unit: u32) -> Self {
        let unit = jai_base::UnitId(unit);
        let file = jai_base::FileId(unit.0);
        let instance = jai_base::UnitInstanceFingerprint::standalone(
            &format!("/model/source-{}.jai", unit.0),
            "test",
            "test",
            "user",
        );
        let mut declarations = DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                unit,
                crate::FileNamespaceId::Instance(instance),
            )),
            file,
        );
        let root = declarations.issue_source_identity().unwrap();
        let formal = declarations.issue().unwrap();
        let aggregate = declarations.issue().unwrap();
        let procedure = declarations.issue().unwrap();
        let scope = LogicalScopeIdentity::from_issued_scope(
            jai_base::SourceOwnerIdentity::Instance(unit),
            file,
            crate::ScopeIdentityIssuer::default().issue(),
        );
        Self {
            code: jai_codetree::CodeSemanticOwner {
                source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit,
                    instance,
                }),
                file,
                revision: jai_base::SourceRevision(1),
            },
            scope,
            root,
            formal,
            aggregate,
            procedure,
        }
    }

    fn context(
        &self,
        owner: &SemanticStoreOwner,
        own: Substitution,
        frames: Vec<CapturedAggregateOwner>,
    ) -> AggregateConstructionContext {
        AggregateConstructionContext::source(
            own,
            CapturedAggregateContext::new(
                owner.universe_id(),
                self.aggregate.clone(),
                crate::ExecutableProviderDeclaration {
                    source: self.code.into(),
                    declaration_slot: 2,
                    declaration_fingerprint: [42; 32],
                },
                self.scope,
                self.source_image(owner),
                owner.records().input_receipt(),
                frames,
            )
            .unwrap(),
        )
    }

    fn template(&self, owner: &SemanticStoreOwner) -> AggregateId {
        self.template_named(owner, "Box")
    }

    fn template_named(&self, owner: &SemanticStoreOwner, name: &str) -> AggregateId {
        self.template_kind(owner, name, crate::AggregateKind::Struct)
    }

    fn template_kind(
        &self,
        owner: &SemanticStoreOwner,
        name: &str,
        kind: crate::AggregateKind,
    ) -> AggregateId {
        let id = owner.declare_aggregate(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: 42,
        });
        let nominal =
            crate::SourceNominalIdentity::from_source_birth(self.code, self.scope, &self.aggregate)
                .unwrap();
        let mut stores = owner.write();
        stores
            .aggregates_mut()
            .set_source(
                id,
                crate::AggregateSourceId::with_identity(
                    42,
                    jai_base::TextRange::new(0, 1),
                    crate::NominalDefinitionIdentity::Source(nominal),
                ),
            )
            .unwrap();
        stores
            .aggregates_mut()
            .get_mut(id)
            .unwrap()
            .parameters
            .push(crate::GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: false,
                identity: Some(crate::generic_parameter_identity(
                    self.aggregate.generic_owner_key(),
                    &[],
                    0,
                    "T",
                )),
                default: crate::GenericParameterDefault::Absent,
            });
        id
    }
}

#[test]
fn explicit_arguments_and_selected_procedure_captures_both_participate_at_birth() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(46);
    let template = source.template(&owner);
    let (arguments, own) = own_u8(&owner, template);
    let procedure = |n| {
        let substitution = Substitution::new(vec![crate::SubstitutionEntry {
            key: crate::SubstitutionKey::Baked {
                owner: source
                    .procedure
                    .generic_binder_owner_key()
                    .local_fingerprint(),
                ordinal: 0,
            },
            value: crate::SubstitutionValue::Value(integer(&owner, n)),
        }])
        .unwrap();
        CapturedAggregateOwner::Procedure {
            selected: crate::CapturedProcedureIdentity {
                definition: source.procedure.clone(),
                selected: crate::ExecutableCallableIdentity {
                    origin: crate::ExecutableCallableOrigin::Declaration {
                        provider: crate::ExecutableProviderDeclaration {
                            source: source.code.into(),
                            declaration_slot: 3,
                            declaration_fingerprint: [46; 32],
                        },
                        body_slot: 0,
                        body_fingerprint: [46; 32],
                    },
                    specialization: Some(crate::ExecutableCallableSpecialization {
                        substitution,
                        specialization: Vec::new(),
                        body_bindings: None,
                        body_version: None,
                    }),
                },
            },
            procedure_literals: BTreeMap::new(),
        }
    };
    let frame = procedure(11);
    let mut same = frame.clone();
    let CapturedAggregateOwner::Procedure { selected, .. } = &mut same else {
        unreachable!()
    };
    selected
        .selected
        .specialization
        .as_mut()
        .unwrap()
        .body_bindings = Some(crate::ExecutableBodyBindingsId::fresh());
    let context = source.context(&owner, own.clone(), vec![frame]);
    let equal = source.context(&owner, own.clone(), vec![same]);
    assert_eq!(
        context, equal,
        "body-allocation custody is not semantic aggregate identity"
    );
    assert!(
        !context.permits_execution_reuse(&equal),
        "semantic equality must not authorize a different body selection"
    );
    assert!(
        !context.permits_execution_reuse(&context),
        "an unissued body selection cannot authorize reuse"
    );
    let mut issued = procedure(11);
    let CapturedAggregateOwner::Procedure { selected, .. } = &mut issued else {
        unreachable!()
    };
    let specialization = selected.selected.specialization.as_mut().unwrap();
    specialization.body_bindings = Some(crate::ExecutableBodyBindingsId::fresh());
    specialization.body_version = Some(crate::ExecutableBodyVersionId::fresh());
    let retained = source.context(&owner, own.clone(), vec![issued.clone()]);
    let repeated = retained.clone();
    assert!(retained.permits_execution_reuse(&repeated));
    let CapturedAggregateOwner::Procedure { selected, .. } = &mut issued else {
        unreachable!()
    };
    selected
        .selected
        .specialization
        .as_mut()
        .unwrap()
        .body_version = Some(crate::ExecutableBodyVersionId::fresh());
    let original_source = retained.source_context().unwrap();
    let other_body = AggregateConstructionContext::source(
        own.clone(),
        CapturedAggregateContext::new(
            original_source.universe(),
            original_source.definition().clone(),
            original_source.declaration(),
            original_source.scope(),
            original_source.source_image().clone(),
            original_source.selected_inputs().clone(),
            vec![issued],
        )
        .unwrap(),
    );
    assert_eq!(retained, other_body);
    assert!(
        !retained.permits_execution_reuse(&other_body),
        "a new body production is not the retained executable input"
    );
    let other = source.context(&owner, own, vec![procedure(29)]);
    assert_ne!(context, other);
    let crate::AggregateNominalRequest::Reserved(first) = owner
        .reserve_instance_with_context(template, &arguments, context)
        .unwrap()
    else {
        panic!("the first specialized procedure must reserve its Box(u8)");
    };
    let producer = crate::AggregateProducerIdentity::new(owner.owner_id(), jai_base::UnitId(46));
    let bound = owner
        .bind_nominal_producer(&first.receipt(), &producer)
        .unwrap();
    assert!(bound.same(&producer));
    let competing = crate::AggregateProducerIdentity::new(owner.owner_id(), jai_base::UnitId(47));
    assert!(
        owner
            .bind_nominal_producer(&first.receipt(), &competing)
            .unwrap()
            .same(&producer),
        "another use cannot replace the original concrete-definition producer"
    );
    let foreign = SemanticStoreOwner::new();
    let foreign_producer =
        crate::AggregateProducerIdentity::new(foreign.owner_id(), jai_base::UnitId(46));
    assert!(
        owner
            .bind_nominal_producer(&first.receipt(), &foreign_producer)
            .is_none()
    );
    assert!(
        foreign
            .bind_nominal_producer(&first.receipt(), &foreign_producer)
            .is_none()
    );
    let crate::AggregateNominalRequest::Reserved(second) = owner
        .reserve_instance_with_context(template, &arguments, other)
        .unwrap()
    else {
        panic!("a different captured N must reserve a different Box(u8)");
    };
    assert_ne!(first.id(), second.id());
    let crate::AggregateNominalRequest::Constructing(reused) = owner
        .reserve_instance_with_context(template, &arguments, equal)
        .unwrap()
    else {
        panic!("the original procedure inputs must share their instance");
    };
    assert_eq!(first.id(), reused.id());
    assert!(reused.producer().unwrap().same(&producer));
    assert!(
        owner
            .aggregate_nominal_receipt(first.id())
            .unwrap()
            .producer()
            .unwrap()
            .same(&producer),
        "the nominal consumer follows the association retained by its owner"
    );
}

fn integer(owner: &SemanticStoreOwner, value: i64) -> crate::NormalizedSubstitutionValue {
    let ty = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let constant = owner
        .constants_mut()
        .intern(ConstantValue::Integer(value.into()));
    crate::NormalizedSubstitutionValue::from_normalized_input(
        Arc::new(crate::NormalizedValueKey {
            domain: crate::ValueKeyDomain {
                universe: owner.universe_id(),
                target: crate::TargetSpec::linux_x86_64(),
            },
            ty,
            storage: crate::StorageValueKey::new(
                [crate::StorageKeyRun::Bytes(value.to_le_bytes().to_vec())],
                &[],
            )
            .unwrap(),
        }),
        crate::SubstitutionRepresentation::Constant(constant),
    )
}

fn own_u8(
    owner: &SemanticStoreOwner,
    template: AggregateId,
) -> (Vec<crate::AggregateArgument>, Substitution) {
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let arguments = vec![crate::AggregateArgument::Type(byte)];
    let stores = owner.read();
    let own = stores
        .aggregates
        .substitution_from_arguments(template, &arguments, &stores.types)
        .unwrap();
    (arguments, own)
}

fn module_input(
    owner: &SemanticStoreOwner,
    source: &Source,
    n: i64,
) -> Arc<crate::ModuleBindingProjectionInput> {
    let value = integer(owner, n);
    module_value_input(owner, source, value)
}

fn module_value_input(
    owner: &SemanticStoreOwner,
    source: &Source,
    value: crate::NormalizedSubstitutionValue,
) -> Arc<crate::ModuleBindingProjectionInput> {
    let live = crate::source::LiveSemanticSource::from_lowered(
        crate::SemanticSource {
            constant_environment: crate::ConstantEnvironment::new(),
            declarations: Vec::new(),
            compiler_installed_aggregates: jai_base::Revised::new(BTreeSet::new()),
            installed_type_bindings: BTreeMap::new(),
            diagnostics: None,
        },
        owner.clone(),
        Some(source.code),
        crate::TargetSpec::linux_x86_64(),
        None,
    );
    let source_image = live.snapshot().unwrap();
    let construction = owner
        .construction_for_image(source_image.stores_arc())
        .unwrap();
    let selected = construction
        .records()
        .selected_values(value.local_types(), value.constant())
        .unwrap();
    let frozen = construction.freeze_selected(&selected).unwrap();
    frozen
        .select_module_bindings(source_image, selected, source.root.clone(), [(
            source.formal.clone(),
            value,
        )])
        .unwrap()
}

#[test]
fn local_module_meaning_retains_exact_targets_only_in_output_projections() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(51);
    let local = module_input(&owner, &source, 37);
    let gnu = crate::FrozenTarget::of(crate::Target::LinuxX64);
    let musl = crate::FrozenTarget::resolve(
        crate::Target::LinuxX64,
        Some("x86_64-unknown-linux-musl"),
        crate::TargetDelivery::Hosted,
    )
    .unwrap();
    assert_eq!(gnu.semantic(), musl.semantic());
    assert_ne!(gnu.fingerprint(), musl.fingerprint());
    let crate::ModuleBindingProjection::Ready(gnu_output) = local.project(&gnu).unwrap() else {
        panic!("ordinary scalar input has no missing output leaf");
    };
    let crate::ModuleBindingProjection::Ready(musl_output) = local.project(&musl).unwrap() else {
        panic!("another output target reuses the same admitted scalar");
    };
    assert!(Arc::ptr_eq(gnu_output.input(), &local));
    assert!(Arc::ptr_eq(musl_output.input(), &local));
    assert_eq!(gnu_output.key(), musl_output.key());
    assert_eq!(gnu_output.target(), &gnu);
    assert_eq!(musl_output.target(), &musl);
    assert_ne!(gnu_output, musl_output);
    assert_ne!(gnu_output.portable(), musl_output.portable());

    let declaration = source.template(&owner);
    let denoted = owner.intern_type(Type::Aggregate {
        definition: declaration,
        arguments: Vec::new(),
    });
    let ty = owner.intern_type(Type::Primitive(PrimitiveType::Type));
    let reference = crate::ReferenceValueKey::Type(crate::TypeInfoSource {
        ty: owner.type_reference(denoted).unwrap(),
        target: *gnu.semantic(),
    });
    let value = crate::NormalizedSubstitutionValue::from_normalized_input(
        Arc::new(crate::NormalizedValueKey {
            domain: crate::ValueKeyDomain {
                universe: owner.universe_id(),
                target: *gnu.semantic(),
            },
            ty,
            storage: crate::StorageValueKey::new(
                [crate::StorageKeyRun::Reference {
                    group: 0,
                    source: 0,
                    length: 8,
                    initialized: true,
                }],
                &[crate::StorageKeyReference {
                    interpretation: reference,
                    width: 8,
                }],
            )
            .unwrap(),
        }),
        crate::SubstitutionRepresentation::Type(denoted),
    );
    let local_type = module_value_input(&owner, &source, value);
    let crate::ModuleBindingProjection::Needs(request) = local_type.project(&musl).unwrap() else {
        panic!("the selected Type reference keeps its actual output-owner dependency");
    };
    assert!(Arc::ptr_eq(request.input(), &local_type));
    assert_eq!(request.target(), &musl);
    let crate::ModuleBindingProjection::Needs(retry) =
        request.input().project(request.target()).unwrap()
    else {
        panic!("retry without the missing owner cannot manufacture output");
    };
    assert_eq!(retry.target(), &musl);
    assert!(Arc::ptr_eq(retry.input(), &local_type));
    assert!(matches!(
        local_type.project(&crate::FrozenTarget::of(crate::Target::Wasm64)),
        Err(crate::ModuleBindingAdmissionError::DifferentDomain),
    ));
}

#[test]
fn unapplied_constructors_keep_enclosing_values_and_apply_like_the_direct_source() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(48);
    let template = source.template(&owner);
    let template_type = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let crate::SemanticTypeDenotation::Aggregate(declaration) =
        owner.type_reference(template_type).unwrap().denotation()
    else {
        panic!("source declaration has a nominal reference");
    };
    let original_source = source.source_image(&owner);
    let input11 = module_input(&owner, &source, 11);
    let input29 = module_input(&owner, &source, 29);
    let equal11 = module_input(&owner, &source, 11);
    assert!(!Arc::ptr_eq(&input11, &equal11));
    let context = |input| {
        source.context(&owner, Substitution::default(), vec![
            CapturedAggregateOwner::Module { bindings: input },
        ])
    };
    let first = owner
        .select_constructor(
            declaration,
            context(Arc::clone(&input11))
                .source_context()
                .unwrap()
                .clone(),
        )
        .unwrap();
    let second = owner
        .select_constructor(
            declaration,
            context(Arc::clone(&input29))
                .source_context()
                .unwrap()
                .clone(),
        )
        .unwrap();
    let equal = owner
        .select_constructor(
            declaration,
            context(equal11).source_context().unwrap().clone(),
        )
        .unwrap();
    assert_eq!(first, equal);
    assert_ne!(first, second);
    let crate::SemanticTypeDenotation::Aggregate(first_nominal) = first.denotation() else {
        panic!("constructor remains an issued aggregate nominal");
    };
    let first_id = first_nominal.aggregate_id();
    let captured = owner.records().aggregate_record(first_id).unwrap();
    assert!(matches!(
        captured.instance_state(),
        Some(crate::AggregateInstanceState::Constructor(_))
    ));
    assert!(
        captured
            .constructor_context()
            .unwrap()
            .own_arguments()
            .is_empty()
    );
    assert_eq!(captured.parameters.len(), 1);
    assert!(
        owner
            .records()
            .finalized_aggregate_record(first_id)
            .is_none()
    );
    let (arguments, own) = own_u8(&owner, template);
    assert!(
        owner
            .reserve_instance_with_context(first_id, &[], context(Arc::clone(&input29)),)
            .is_none(),
        "a constructor does not weaken complete concrete-argument admission"
    );

    let direct_context =
        source.context(&owner, own.clone(), vec![CapturedAggregateOwner::Module {
            bindings: input11,
        }]);
    let crate::AggregateNominalRequest::Reserved(direct) = owner
        .reserve_instance_with_context(template, &arguments, direct_context)
        .unwrap()
    else {
        panic!("first concrete source application reserves its own nominal");
    };
    let requested_in_another_context =
        source.context(&owner, own, vec![CapturedAggregateOwner::Module {
            bindings: input29,
        }]);
    let crate::AggregateNominalRequest::Constructing(applied) = owner
        .reserve_instance_with_context(first_id, &arguments, requested_in_another_context)
        .unwrap()
    else {
        panic!("applying a retained constructor joins the equivalent direct application");
    };
    assert_eq!(applied.id(), direct.id());

    let global = source.context(&owner, Substitution::default(), Vec::new());
    assert_eq!(
        owner
            .select_constructor(declaration, global.source_context().unwrap().clone())
            .unwrap(),
        owner.type_reference(template_type).unwrap(),
        "an admitted source-closed constructor reuses its genuine declaration",
    );
    let records = owner.records();
    records.type_reference(first.type_id()).unwrap();
    let mut selected = records.selected_values([first.type_id()], []).unwrap();
    selected.merge_selected(&records.input_receipt()).unwrap();
    assert!(
        selected.aggregates.is_empty(),
        "nominal capture does not demand member content"
    );
    let construction = owner
        .construction_for_image(original_source.stores_arc())
        .unwrap();
    let admitted = construction.admit_selected_values(&selected).unwrap();
    let frozen = construction.freeze_selected(&admitted).unwrap();
    drop(records);
    drop(construction);
    drop(owner);
    let retained = frozen
        .image_records()
        .resolve_aggregate_reference(first_nominal)
        .unwrap();
    assert_eq!(retained.instance_context(), captured.instance_context());
    assert_eq!(
        retained.parameter_substitution_key(0),
        captured.parameter_substitution_key(0)
    );
}

#[test]
fn descriptive_constructor_namespace_and_shape_retire_without_concrete_content() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(51);
    let template = source.template(&owner);
    let ty = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let crate::SemanticTypeDenotation::Aggregate(declaration) =
        owner.type_reference(ty).unwrap().denotation()
    else {
        panic!("actual source declaration")
    };
    let old_image = source.source_image(&owner);
    let original = module_input(&owner, &source, 17);
    let context = source.context(&owner, Substitution::default(), vec![
        CapturedAggregateOwner::Module {
            bindings: Arc::clone(&original),
        },
    ]);
    let constructor = owner
        .select_constructor(declaration, context.source_context().unwrap().clone())
        .unwrap();
    let crate::SemanticTypeDenotation::Aggregate(nominal) = constructor.denotation() else {
        panic!("actual captured constructor")
    };
    let inputs = owner.records().input_receipt();
    let mut writer = owner
        .edit_source_members(nominal.aggregate_id(), &inputs)
        .unwrap();
    writer.set_body_members(
        crate::AggregateBodyMemberBuilder::default()
            .finish()
            .unwrap(),
    );
    let candidate = writer
        .selected_member_namespace(constructor.type_id(), &inputs)
        .unwrap();
    let inputs = candidate.read_receipt();
    let mut namespace = owner
        .prepare_source_namespace(writer, &inputs)
        .unwrap_or_else(|refused| panic!("constructor Namespace: {}", refused.reason));
    let published = owner.admit_source_members(&mut namespace).unwrap().apply();
    assert!(matches!(
        published.publication(),
        crate::SourceMemberPublication::Namespace(_)
    ));
    published.release();
    let mut writer = namespace.into_draft();
    let shape = writer
        .selected_member_shape(constructor.type_id(), &inputs)
        .unwrap();
    let selected = shape.read_receipt();
    let retirement = owner.admit_source_retirement(&mut writer).unwrap();
    assert!(retirement.authenticates_descriptive(&candidate, &shape));
    retirement.apply().release();
    let construction = owner
        .construction_for_image(old_image.stores_arc())
        .unwrap();
    construction.admit_selected_member_shape(&shape).unwrap();
    let admitted = construction.admit_selected_values(&selected).unwrap();
    construction.authenticates(&admitted).unwrap();
    assert!(Arc::ptr_eq(
        &construction
            .aggregate_record(nominal.aggregate_id())
            .unwrap(),
        shape.definition(),
    ));
    assert!(shape.definition().is_unapplied_constructor());
    assert!(!shape.definition().source_complete);
    assert_eq!(shape.definition().parameters.len(), 1);
    assert!(
        owner
            .records()
            .finalized_aggregate_record(nominal.aggregate_id())
            .is_none()
    );
    assert!(
        owner
            .edit_source_members(nominal.aggregate_id(), &inputs)
            .is_ok()
    );
    assert_eq!(owner.aggregates().counters().finalizations, 0);
}

#[test]
fn old_image_constructor_reflection_demands_then_uses_the_actual_shape() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(50);
    let template = source.template(&owner);
    {
        let mut stores = owner.write();
        let stores = stores.fixture_stores_mut();
        let underlying = stores
            .types
            .intern(Type::Primitive(crate::PrimitiveType::U32));
        for (name, members) in [
            (
                "Struct_Nontextual_Flags",
                &[
                    ("NOT_INSTANTIABLE", 0x4u64),
                    ("ALL_MEMBERS_UNINITIALIZED", 0x40),
                    ("POLYMORPHIC", 0x100),
                ][..],
            ),
            (
                "Struct_Status_Flags",
                &[("INCOMPLETE", 0x1u64), ("LOCAL", 0x4)][..],
            ),
        ] {
            // Reflection discovers the compiler-owned Preload schema, not a
            // user declaration with the same presentation name.
            let id = stores.aggregates.declare(AggregateKey {
                kind: crate::AggregateKind::EnumFlags,
                qualified_name: name.into(),
                source_fingerprint: 0,
            });
            let mut values = crate::EnumMemberBuilder::new();
            for (ordinal, (name, value)) in members.iter().enumerate() {
                let value = stores
                    .constants
                    .intern(ConstantValue::Integer((*value).into()));
                values
                    .push(crate::test_support::synthetic_compiler_owned_enum_member(
                        crate::AggregateSourceId::new(
                            u64::from(id.0),
                            jai_base::TextRange::new(0, 1),
                        ),
                        ordinal as u32,
                        *name,
                        value,
                    ))
                    .unwrap();
            }
            let definition = stores.aggregates.get_mut(id).unwrap();
            definition.underlying = Some(underlying);
            definition.source_complete = true;
            definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
            definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
                crate::MemberProductBuilder::new().finish(),
            );
            definition.enum_members = crate::EnumMemberPublication::complete(values);
        }
    }
    let template_type = owner.intern_type(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let crate::SemanticTypeDenotation::Aggregate(declaration) =
        owner.type_reference(template_type).unwrap().denotation()
    else {
        panic!("the declaration has an issued nominal");
    };
    let old_image = source.source_image(&owner);
    let context = source.context(&owner, Substitution::default(), vec![
        CapturedAggregateOwner::Module {
            bindings: module_input(&owner, &source, 23),
        },
    ]);
    let constructor = owner
        .select_constructor(declaration, context.source_context().unwrap().clone())
        .unwrap();
    let crate::SemanticTypeDenotation::Aggregate(nominal) = constructor.denotation() else {
        panic!("the selected constructor has an issued nominal");
    };
    let id = nominal.aggregate_id();
    assert!(old_image.stores().aggregates().get(id).is_none());
    let inputs = owner
        .records()
        .selected_values([constructor.type_id()], [])
        .unwrap();
    let mut construction = owner
        .construction_for_image(old_image.stores_arc())
        .unwrap();
    construction.admit_selected_values(&inputs).unwrap();
    assert!(construction.aggregate_record(id).is_none());
    assert!(construction.unapplied_aggregate_record(id).is_some());
    let mut infos = crate::TypeInfoStore::new();
    let target = crate::TargetSpec::linux_x86_64();
    assert!(matches!(
        infos.type_info(&mut construction, constructor.type_id(), &target),
        Err(crate::TypeInfoError::InvalidatedInputs(
            SemanticInputError::MemberProductUnavailable {
                aggregate,
                error: crate::MemberProductUnavailable::Pending,
            }
        )) if aggregate == id
    ));
    assert!(infos.record_of(constructor.type_id(), &target).is_none());

    let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::U8));
    let mut writer = owner.edit_source_members(id, &inputs).unwrap();
    let mut field = crate::default_field(scalar);
    field.initialization = crate::FieldInitializationSpec::AwaitingOwner(
        crate::AggregateMemberInitializerOccurrence::TokenRange(jai_base::TextRange::new(4, 9)),
    );
    crate::append_test_field(
        writer.definition_mut(),
        ("captured".into(), field, Vec::new()),
    );
    let selected = owner
        .records()
        .selected_values([constructor.type_id(), scalar], [])
        .unwrap();
    let namespace = writer
        .selected_member_namespace(constructor.type_id(), &selected)
        .unwrap();
    let shape = owner
        .complete_member_namespace(&namespace, &[], [&selected])
        .unwrap();
    construction.admit_selected_member_shape(&shape).unwrap();
    assert!(!shape.definition().source_complete);
    assert!(
        construction
            .records()
            .finalized_aggregate_record(id)
            .is_none()
    );
    let reflected = infos
        .type_info(&mut construction, constructor.type_id(), &target)
        .expect("the actual descriptive Shape satisfies constructor reflection");
    let record = infos.get(reflected).unwrap();
    let crate::TypeInfoData::Struct {
        members,
        parameters,
        specified_parameters,
        alignment,
        status_flags,
        nontextual_flags,
        ..
    } = &record.data
    else {
        panic!("an unapplied constructor retains the struct descriptor family");
    };
    assert_eq!(record.size, -1);
    assert_eq!(*alignment, -1);
    assert_eq!(*status_flags, 0x1); // INCOMPLETE
    assert_eq!(*nontextual_flags, 0x104); // NOT_INSTANTIABLE | POLYMORPHIC
    assert!(specified_parameters.is_empty());
    let [parameter] = parameters.as_slice() else {
        panic!("the constructor retains its one unbound formal");
    };
    assert_eq!(parameter.name, "T");
    assert_eq!(parameter.offset_in_bytes, -1);
    assert_eq!(parameter.offset_into_constant_storage, None);
    assert_eq!(
        infos.get(parameter.ty).unwrap().kind,
        crate::TypeInfoKind::PolymorphicVariable
    );
    let [member] = members.as_slice() else {
        panic!("reflection retains the selected field");
    };
    assert_eq!(member.name, "captured");
    assert_eq!(member.offset_in_bytes, -1);
    assert_eq!(infos.get(member.ty).unwrap().source.ty.type_id(), scalar);
    assert!(old_image.stores().aggregates().get(id).is_none());
    assert!(matches!(
        shape.definition().template_fields().unwrap().members()[0]
            .payload
            .initialization,
        crate::FieldInitializationSpec::AwaitingOwner(_)
    ));
}

#[test]
fn enum_constructor_reflection_requires_shape_but_not_completed_integers() {
    for (kind, captured, specified) in [
        (crate::AggregateKind::Enum, false, true),
        (crate::AggregateKind::Enum, true, false),
        (crate::AggregateKind::EnumFlags, false, false),
        (crate::AggregateKind::EnumFlags, true, true),
    ] {
        let owner = SemanticStoreOwner::new();
        let source = Source::new(51);
        let template = source.template_kind(&owner, "Choice", kind);
        let backing = owner.intern_type(Type::Primitive(crate::PrimitiveType::U16));
        {
            let mut stores = owner.write();
            let stores = stores.fixture_stores_mut();
            let definition = stores.aggregates.get_mut(template).unwrap();
            definition.underlying = Some(backing);
            definition.specified = specified;
            definition.enum_members = crate::EnumMemberPublication::Pending;
            for (name, members) in [
                ("Enum_Status_Flags", &[("INCOMPLETE", 1u64)][..]),
                (
                    "Enum_Type_Flags",
                    &[("FLAGS", 0x1u64), ("COMPLETE", 0x2), ("SPECIFIED", 0x4)][..],
                ),
            ] {
                let id = stores.aggregates.declare(AggregateKey {
                    kind: crate::AggregateKind::EnumFlags,
                    qualified_name: name.into(),
                    source_fingerprint: 0,
                });
                let mut values = crate::EnumMemberBuilder::new();
                for (ordinal, (name, value)) in members.iter().enumerate() {
                    let value = stores
                        .constants
                        .intern(ConstantValue::Integer((*value).into()));
                    values
                        .push(crate::test_support::synthetic_compiler_owned_enum_member(
                            crate::AggregateSourceId::new(
                                u64::from(id.0),
                                jai_base::TextRange::new(0, 1),
                            ),
                            ordinal as u32,
                            *name,
                            value,
                        ))
                        .unwrap();
                }
                let definition = stores.aggregates.get_mut(id).unwrap();
                definition.underlying = Some(backing);
                definition.source_complete = true;
                definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
                definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
                    crate::MemberProductBuilder::new().finish(),
                );
                definition.enum_members = crate::EnumMemberPublication::complete(values);
            }
        }
        let template_type = owner.intern_type(Type::Aggregate {
            definition: template,
            arguments: Vec::new(),
        });
        let crate::SemanticTypeDenotation::Aggregate(declaration) =
            owner.type_reference(template_type).unwrap().denotation()
        else {
            panic!("the enum declaration has an issued nominal");
        };
        let old_image = source.source_image(&owner);
        let frames = if captured {
            vec![CapturedAggregateOwner::Module {
                bindings: module_input(&owner, &source, 23),
            }]
        } else {
            Vec::new()
        };
        let context = source.context(&owner, Substitution::default(), frames);
        let constructor = owner
            .select_constructor(declaration, context.source_context().unwrap().clone())
            .unwrap();
        let crate::SemanticTypeDenotation::Aggregate(nominal) = constructor.denotation() else {
            panic!("the enum constructor retains its issued nominal");
        };
        let id = nominal.aggregate_id();
        assert_eq!(id != template, captured);
        let inputs = owner
            .records()
            .selected_values([constructor.type_id(), backing], [])
            .unwrap();
        let mut construction = owner
            .construction_for_image(old_image.stores_arc())
            .unwrap();
        construction.admit_selected_values(&inputs).unwrap();
        let mut infos = crate::TypeInfoStore::new();
        let target = crate::TargetSpec::linux_x86_64();
        let assert_pending =
            |infos: &mut crate::TypeInfoStore,
             construction: &mut crate::SemanticConstruction<'_>| {
                assert!(matches!(
                    infos.type_info(construction, constructor.type_id(), &target),
                    Err(crate::TypeInfoError::InvalidatedInputs(
                        SemanticInputError::MemberProductUnavailable {
                            aggregate,
                            error: crate::MemberProductUnavailable::Pending,
                        }
                    )) if aggregate == id
                ));
                assert!(infos.record_of(constructor.type_id(), &target).is_none());
            };
        assert_pending(&mut infos, &mut construction);

        let mut writer = owner.edit_source_members(id, &inputs).unwrap();
        assert_eq!(writer.definition().underlying, Some(backing));
        writer.definition_mut().set_body_members(
            crate::AggregateBodyMemberBuilder::default()
                .finish()
                .unwrap(),
        );
        let namespace = writer
            .selected_member_namespace(constructor.type_id(), &inputs)
            .unwrap();
        construction
            .admit_selected_member_namespace(&namespace)
            .unwrap();
        assert_pending(&mut infos, &mut construction);
        let inputs = namespace.read_receipt();
        let mut publication = owner
            .prepare_source_namespace(writer, &inputs)
            .unwrap_or_else(|refused| panic!("enum constructor Namespace: {}", refused.reason));
        owner
            .admit_source_members(&mut publication)
            .unwrap()
            .apply()
            .release();
        let mut writer = publication.into_draft();
        let shape = writer
            .selected_member_shape(constructor.type_id(), &inputs)
            .unwrap();
        assert_eq!(shape.definition().underlying, Some(backing));
        let retirement = owner.admit_source_retirement(&mut writer).unwrap();
        assert!(retirement.authenticates_descriptive(&namespace, &shape));
        retirement.apply().release();
        construction.admit_selected_member_shape(&shape).unwrap();
        let reflected = infos
            .type_info(&mut construction, constructor.type_id(), &target)
            .expect("the admitted enum Shape completes its descriptive record");
        let record = infos.get(reflected).unwrap();
        assert_eq!(
            record.kind,
            if kind == crate::AggregateKind::Enum {
                crate::TypeInfoKind::Enum
            } else {
                crate::TypeInfoKind::EnumFlags
            }
        );
        assert_eq!(record.size, -1);
        let crate::TypeInfoData::Enum {
            names,
            values,
            internal_type,
            status_flags,
            enum_type_flags,
        } = &record.data
        else {
            panic!("an enum constructor keeps its enum descriptor ABI");
        };
        assert!(names.is_empty() && values.is_empty());
        assert_eq!(*status_flags, 1);
        assert_eq!(
            *enum_type_flags,
            u64::from(kind == crate::AggregateKind::EnumFlags) | (u64::from(specified) << 2)
        );
        assert_eq!(
            infos.get(*internal_type).unwrap().source.ty.type_id(),
            backing
        );
        assert!(!shape.definition().source_complete);
        assert!(matches!(
            shape.definition().enum_members(),
            Err(crate::MemberProductUnavailable::Pending)
        ));
        let receipt = infos.semantic_receipt(reflected, &target).unwrap();
        assert_eq!(receipt.root_type(), constructor.type_id());
        assert!(receipt.aggregates().iter().any(|(aggregate, definition)| {
            *aggregate == id && Arc::ptr_eq(definition, shape.definition())
        }));
        assert_eq!(
            infos
                .type_info(&mut construction, constructor.type_id(), &target)
                .unwrap(),
            reflected
        );
    }
}

#[test]
fn source_owned_birth_requires_enclosing_input_and_distinguishes_earlier_prefix_values() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(42);
    let template = source.template(&owner);
    let (arguments, own) = own_u8(&owner, template);
    assert!(
        owner
            .reserve_instance_with_context(
                template,
                &arguments,
                AggregateConstructionContext::context_free(own.clone()),
            )
            .is_none()
    );
    let foreign = Source::new(44);
    assert!(
        matches!(
            CapturedAggregateContext::new(
                owner.universe_id(),
                source.aggregate.clone(),
                crate::ExecutableProviderDeclaration {
                    source: source.code.into(),
                    declaration_slot: 2,
                    declaration_fingerprint: [42; 32],
                },
                source.scope,
                foreign.source_image(&owner),
                owner.records().input_receipt(),
                Vec::new(),
            ),
            Err(crate::AggregateInstanceError::InvalidCapturedOwner),
        ),
        "a same-store image from another source cannot authenticate the birth"
    );
    assert!(
        owner
            .reserve_instance_with_context(
                template,
                &arguments,
                foreign.context(&owner, own.clone(), Vec::new()),
            )
            .is_none(),
        "a real scope of another source is still not this template's birth"
    );
    let input11 = module_input(&owner, &source, 11);
    let input29 = module_input(&owner, &source, 29);
    let context11 = source.context(&owner, own.clone(), vec![CapturedAggregateOwner::Module {
        bindings: Arc::clone(&input11),
    }]);
    let context29 = source.context(&owner, own.clone(), vec![CapturedAggregateOwner::Module {
        bindings: input29,
    }]);
    assert_ne!(context11, context29);
    let crate::AggregateNominalRequest::Reserved(first) = owner
        .reserve_instance_with_context(template, &arguments, context11.clone())
        .unwrap()
    else {
        panic!("the first original prefix must reserve its instance");
    };
    let crate::AggregateNominalRequest::Reserved(second) = owner
        .reserve_instance_with_context(template, &arguments, context29)
        .unwrap()
    else {
        panic!("another enclosing N must reserve another instance");
    };
    assert_ne!(first.id(), second.id());
    let copied_input = Arc::new(input11.as_ref().clone());
    let equal = source.context(&owner, own, vec![CapturedAggregateOwner::Module {
        bindings: copied_input,
    }]);
    assert_eq!(
        context11, equal,
        "module equality is its full key, not the packet allocation"
    );
    let crate::AggregateNominalRequest::Constructing(reused) = owner
        .reserve_instance_with_context(template, &arguments, equal)
        .unwrap()
    else {
        panic!("equal semantic bindings must reuse the constructing instance");
    };
    assert_eq!(reused.id(), first.id());
}

#[test]
fn equal_semantic_context_does_not_replace_original_record_proof_on_reuse() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(45);
    let template = source.template(&owner);
    let (arguments, own) = own_u8(&owner, template);
    let observed = owner.declare_aggregate(AggregateKey {
        kind: crate::AggregateKind::Struct,
        qualified_name: "Observed".into(),
        source_fingerprint: 45,
    });
    let original = {
        let records = owner.records();
        records.aggregate_record(observed).unwrap();
        records.input_receipt()
    };
    let context = |selected| {
        AggregateConstructionContext::source(
            own.clone(),
            CapturedAggregateContext::new(
                owner.universe_id(),
                source.aggregate.clone(),
                crate::ExecutableProviderDeclaration {
                    source: source.code.into(),
                    declaration_slot: 2,
                    declaration_fingerprint: [42; 32],
                },
                source.scope,
                source.source_image(&owner),
                selected,
                Vec::new(),
            )
            .unwrap(),
        )
    };
    let first = context(original.clone());
    let crate::AggregateNominalRequest::Reserved(reservation) = owner
        .reserve_instance_with_context(template, &arguments, first.clone())
        .unwrap()
    else {
        panic!("the initial checked records must reserve their instance");
    };
    let mut edit = owner.edit_aggregate(observed, &original).unwrap();
    edit.definition_mut()
        .notes
        .push("changed observation".into());
    edit.publish(original).unwrap();
    let changed = {
        let records = owner.records();
        records.aggregate_record(observed).unwrap();
        context(records.input_receipt())
    };
    assert_eq!(
        first, changed,
        "record versions are proof, not nominal semantic identity"
    );
    assert!(
        owner
            .reserve_instance_with_context(template, &arguments, changed)
            .is_none(),
        "an equal key must not replace the winning construction's original record pin"
    );
    assert_eq!(reservation.context(), &first);
}

#[test]
fn foreign_code_capture_identity_ignores_node_projection_but_retains_qualified_values() {
    let owner = SemanticStoreOwner::new();
    let source = Source::new(43);
    let lexical = Source::new(99);
    let template = source.template(&owner);
    let (arguments, own) = own_u8(&owner, template);
    let capture = |n| crate::CodeCaptureBindings {
        owner: lexical.code,
        store_owner: owner.owner_id(),
        name_bindings: BTreeMap::new(),
        values: BTreeMap::from([(
            lexical.formal.clone(),
            crate::SubstitutionValue::Value(integer(&owner, n)),
        )]),
        declaration_types: BTreeMap::new(),
        published_type_infos: BTreeMap::new(),
    };
    let original = capture(11);
    assert!(
        matches!(
            CapturedAggregateContext::new(
                owner.universe_id(),
                source.aggregate.clone(),
                crate::ExecutableProviderDeclaration {
                    source: source.code.into(),
                    declaration_slot: 2,
                    declaration_fingerprint: [42; 32],
                },
                source.scope,
                source.source_image(&owner),
                owner.records().input_receipt(),
                vec![CapturedAggregateOwner::Code {
                    lexical_scope: source.scope,
                    bindings: Arc::new(original.clone()),
                }],
            ),
            Err(crate::AggregateInstanceError::InvalidCapturedOwner)
        ),
        "the destination's genuine scope cannot stand in for foreign Code's lexical scope"
    );
    let mut projected = original.clone();
    projected
        .name_bindings
        .insert(jai_codetree::CodeNodeId(7), lexical.formal.clone());
    let context = |bindings| {
        source.context(&owner, own.clone(), vec![CapturedAggregateOwner::Code {
            lexical_scope: lexical.scope,
            bindings: Arc::new(bindings),
        }])
    };
    let first = context(original);
    let equal = context(projected);
    assert_eq!(first, equal);
    assert_ne!(first, context(capture(29)));
    let crate::AggregateNominalRequest::Reserved(reservation) = owner
        .reserve_instance_with_context(template, &arguments, first)
        .unwrap()
    else {
        panic!("the original foreign capture must reserve its instance");
    };
    let crate::AggregateNominalRequest::Constructing(reused) = owner
        .reserve_instance_with_context(template, &arguments, equal)
        .unwrap()
    else {
        panic!("node-name projection does not change captured semantic inputs");
    };
    assert_eq!(reservation.id(), reused.id());
    assert_eq!(
        reservation.context().source_context().unwrap().scope(),
        source.scope
    );
    assert!(
        matches!(&reservation.context().source_context().unwrap().owners()[0],
        CapturedAggregateOwner::Code { lexical_scope, .. } if *lexical_scope == lexical.scope)
    );
}
