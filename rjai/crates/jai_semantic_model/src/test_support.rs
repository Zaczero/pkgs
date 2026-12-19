use jai_base::TextRange;

use crate::{
    AggregateDef, AggregateMemberId, AggregateMemberRecord, AggregateSourceId, ConstId, EnumValue,
    FieldInitializationSpec, FieldSpec, FieldTypeSpec, MemberProductBuilder, TypeId,
};

/// A source-owned declaration issuer for synthetic model fixtures.
pub(crate) fn declaration_issuer(
    unit: jai_base::UnitId,
    file: jai_base::FileId,
) -> crate::DeclarationIdentityIssuer {
    crate::DeclarationIdentityIssuer::new(
        jai_base::SourceOwnerIdentity::Instance((unit, crate::FileNamespaceId::Standalone {
            unit,
            file,
        })),
        file,
    )
}

/// An issued definition in a fixture's established instance source.
pub(crate) fn source_nominal_identity(fingerprint: [u8; 32]) -> crate::NominalDefinitionIdentity {
    let [identity] = source_nominal_identities(fingerprint);
    identity
}

/// Issue distinct declaration births in one fixture source and root scope.
pub(crate) fn source_nominal_identities<const N: usize>(
    fingerprint: [u8; 32],
) -> [crate::NominalDefinitionIdentity; N] {
    let unit = jai_base::UnitId(1);
    let file = jai_base::FileId(1);
    let instance = jai_base::UnitInstanceFingerprint(fingerprint);
    let source = jai_base::SourceOwnerIdentity::Instance(unit);
    let mut declarations = crate::DeclarationIdentityIssuer::new(
        jai_base::SourceOwnerIdentity::Instance((unit, crate::FileNamespaceId::Instance(instance))),
        file,
    );
    let mut scopes = crate::ScopeIdentityIssuer::default();
    let scope = crate::LogicalScopeIdentity::from_issued_scope(source, file, scopes.issue());
    let owner = jai_codetree::CodeSemanticOwner {
        source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit,
            instance,
        }),
        file,
        revision: jai_base::SourceRevision(1),
    };
    std::array::from_fn(|_| {
        let birth = declarations.issue().unwrap();
        crate::NominalDefinitionIdentity::Source(
            crate::SourceNominalIdentity::from_source_birth(owner, scope, &birth).unwrap(),
        )
    })
}

pub(crate) fn test_module_root() -> jai_base::ModuleRootFingerprint {
    jai_base::ModuleRootFingerprint::from_instance(jai_base::UnitInstanceFingerprint::standalone(
        "semantic-model/member-path-test.jai",
        "test",
        "test",
        "test",
    ))
}

pub(crate) fn compiler_owned_field_record(
    source: AggregateSourceId,
    ordinal: usize,
    name: String,
    payload: FieldSpec,
    notes: Vec<String>,
) -> AggregateMemberRecord<FieldSpec> {
    let mut record = AggregateMemberRecord::compiler_owned(
        AggregateMemberId {
            source,
            range: TextRange::new(0, 0),
            ordinal: u32::try_from(ordinal).expect("test field ordinal fits"),
        },
        name,
        payload,
    );
    record.notes = notes;
    record
}

pub(crate) fn compiler_owned_field_records(
    definition: &AggregateDef,
    fields: impl IntoIterator<Item = (String, FieldSpec, Vec<String>)>,
) -> crate::CompletedMembers<FieldSpec> {
    let source = test_aggregate_source(definition);
    let mut product = MemberProductBuilder::new();
    for (ordinal, (name, payload, notes)) in fields.into_iter().enumerate() {
        product
            .push(compiler_owned_field_record(
                source, ordinal, name, payload, notes,
            ))
            .expect("test aggregate field product is valid");
    }
    product.finish()
}

pub(crate) fn test_aggregate_source(definition: &AggregateDef) -> AggregateSourceId {
    definition.source.unwrap_or_else(|| {
        AggregateSourceId::new(definition.key.source_fingerprint, TextRange::new(0, 0))
    })
}

pub(crate) fn default_field(ty: TypeId) -> FieldSpec {
    FieldSpec {
        ty: FieldTypeSpec::Known(ty),
        initialization: FieldInitializationSpec::ImplicitDefault,
        union_tag: None.into(),
        layout: crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        },
        exposure: crate::AggregateMemberExposure::Direct,
    }
}

pub(crate) fn completed_field_records(
    records: impl IntoIterator<Item = AggregateMemberRecord<FieldSpec>>,
) -> crate::CompletedMembers<FieldSpec> {
    let mut product = MemberProductBuilder::new();
    for record in records {
        product
            .push(record)
            .expect("test aggregate field product is valid");
    }
    product.finish()
}

pub(crate) fn append_test_field(
    definition: &mut AggregateDef,
    (name, payload, notes): (String, FieldSpec, Vec<String>),
) {
    let mut fields = match definition.template_fields() {
        Ok(fields) => fields.members().to_vec(),
        Err(crate::MemberProductUnavailable::Pending) => Vec::new(),
        Err(error) => panic!("cannot append fixture template field: {error}"),
    };
    let ordinal = fields.len();
    fields.push(compiler_owned_field_record(
        test_aggregate_source(definition),
        ordinal,
        name,
        payload,
        notes,
    ));
    definition.set_template_fields(completed_field_records(fields));
    complete_empty_member_products(definition);
}

impl AggregateDef {
    pub(crate) fn publish_test_fields(
        &mut self,
        fields: impl IntoIterator<Item = (String, FieldSpec, Vec<String>)>,
    ) {
        let product = compiler_owned_field_records(self, fields);
        self.set_template_fields(product);
        complete_empty_member_products(self);
    }

    pub(crate) fn update_test_field(&mut self, name: &str, update: impl FnOnce(&mut FieldSpec)) {
        let mut fields = self
            .template_fields()
            .expect("test aggregate field product is installed")
            .members()
            .to_vec();
        update(
            &mut fields
                .iter_mut()
                .find(|field| field.name == name)
                .expect("test aggregate field exists")
                .payload,
        );
        self.set_template_fields(completed_field_records(fields));
    }
}

pub(crate) fn complete_empty_member_products(definition: &mut AggregateDef) {
    if matches!(
        definition.key.kind,
        crate::AggregateKind::Struct | crate::AggregateKind::Union
    ) && definition.field_records().is_err()
    {
        definition.set_template_fields(MemberProductBuilder::new().finish());
    }
    if definition.associated_declarations().is_err() {
        definition.set_associated_declarations(MemberProductBuilder::new().finish());
    }
    if definition.interface_requirements().is_err() {
        definition.interface_requirements =
            crate::InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    }
}

pub(crate) fn synthetic_compiler_owned_enum_member(
    source: AggregateSourceId,
    ordinal: u32,
    name: impl Into<String>,
    value: ConstId,
) -> AggregateMemberRecord<EnumValue> {
    AggregateMemberRecord::compiler_owned(
        AggregateMemberId {
            source,
            range: TextRange::new(0, 0),
            ordinal,
        },
        name.into(),
        EnumValue { value },
    )
}

pub(crate) fn procedure_type(
    types: &mut crate::TypeInterner,
    parameter: Option<(&str, crate::PrimitiveType)>,
    result: crate::PrimitiveType,
) -> TypeId {
    let parameters = parameter
        .into_iter()
        .map(|(name, ty)| crate::ProcedureParameter {
            name: Some(name.into()),
            ty: types.intern(crate::Type::Primitive(ty)),
            default_source: None,
            using: false,
            policy: crate::ProcedureParameterPolicy::Runtime,
        })
        .collect();
    let result = types.intern(crate::Type::Primitive(result));
    types.intern(crate::Type::Procedure {
        parameters,
        returns: vec![result],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: vec![],
        calling_convention: crate::CallingConvention::Jai,
        context: true,
        variadic_parameter: None,
        specialization_key: vec![],
    })
}
