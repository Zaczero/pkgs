//! Semantic-model fixture helpers for downstream crate tests (`test-fixtures` feature).

use crate::{
    AggregateDef, AggregateId, AggregateKind, AggregateMemberExposure, AggregateMemberId,
    AggregateMemberLayout, AggregateMemberPlacement, AggregateMemberRecord, AggregateSourceId,
    AggregateStore, CompletedMembers, EnumMemberBuilder, EnumMemberPublication,
    FieldInitializationSpec, FieldSpec, FieldTypeSpec, InterfaceMemberPublication,
    MemberProductBuilder, MemberProductUnavailable, TypeId,
};

pub type AggregateFieldInput = (String, FieldSpec, Vec<String>);

pub fn default_field(ty: TypeId) -> FieldSpec {
    FieldSpec {
        ty: FieldTypeSpec::Known(ty),
        initialization: FieldInitializationSpec::ImplicitDefault,
        union_tag: None.into(),
        layout: AggregateMemberLayout {
            alignment: None,
            placement: AggregateMemberPlacement::Absent,
        },
        exposure: AggregateMemberExposure::Direct,
    }
}

pub trait AggregateFieldTestSetup {
    fn publish_test_fields(&mut self, fields: Vec<AggregateFieldInput>);

    fn append_test_field(&mut self, field: AggregateFieldInput);

    fn update_test_field(&mut self, name: &str, update: impl FnOnce(&mut FieldSpec));
}

pub fn complete_empty_member_products(aggregates: &mut AggregateStore, aggregate: AggregateId) {
    let definition = aggregates.get_mut(aggregate).expect("aggregate definition");
    if matches!(
        definition.key.kind,
        AggregateKind::Struct | AggregateKind::Union
    ) && definition.field_records().is_err()
    {
        definition.set_template_fields(MemberProductBuilder::new().finish());
    }
    if definition.associated_declarations().is_err() {
        definition.set_associated_declarations(MemberProductBuilder::new().finish());
    }
    if definition.interface_requirements().is_err() {
        definition.interface_requirements =
            InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    }
    if matches!(
        definition.key.kind,
        AggregateKind::Enum | AggregateKind::EnumFlags
    ) && definition.enum_members().is_err()
    {
        definition.enum_members = EnumMemberPublication::complete(EnumMemberBuilder::new());
    }
}

fn test_aggregate_source(definition: &AggregateDef) -> AggregateSourceId {
    definition.source.unwrap_or_else(|| {
        AggregateSourceId::new(
            definition.key.source_fingerprint,
            jai_base::TextRange::new(0, 0),
        )
    })
}

fn compiler_owned_field_record(
    source: AggregateSourceId,
    ordinal: usize,
    (name, payload, notes): AggregateFieldInput,
) -> AggregateMemberRecord<FieldSpec> {
    let identity = AggregateMemberId {
        source,
        range: jai_base::TextRange::new(0, 0),
        ordinal: u32::try_from(ordinal).expect("fixture field ordinal fits"),
    };
    let mut record = AggregateMemberRecord::compiler_owned(identity, name, payload);
    record.notes = notes;
    record
}

fn completed_field_records(
    records: impl IntoIterator<Item = AggregateMemberRecord<FieldSpec>>,
) -> CompletedMembers<FieldSpec> {
    let mut product = MemberProductBuilder::new();
    for record in records {
        product
            .push(record)
            .expect("aggregate field test records are valid");
    }
    product.finish()
}

impl AggregateFieldTestSetup for AggregateDef {
    fn publish_test_fields(&mut self, fields: Vec<AggregateFieldInput>) {
        let source = test_aggregate_source(self);
        let records = fields
            .into_iter()
            .enumerate()
            .map(|(ordinal, field)| compiler_owned_field_record(source, ordinal, field));
        self.set_template_fields(completed_field_records(records));
    }

    fn append_test_field(&mut self, field: AggregateFieldInput) {
        let mut records = match self.template_fields() {
            Ok(fields) => fields.members().to_vec(),
            Err(MemberProductUnavailable::Pending) => Vec::new(),
            Err(error) => panic!("cannot append fixture template field: {error}"),
        };
        records.push(compiler_owned_field_record(
            test_aggregate_source(self),
            records.len(),
            field,
        ));
        self.set_template_fields(completed_field_records(records));
    }

    fn update_test_field(&mut self, name: &str, update: impl FnOnce(&mut FieldSpec)) {
        let fields = self
            .template_fields()
            .expect("aggregate field test product is installed");
        let mut records = fields.members().to_vec();
        let member = records
            .iter_mut()
            .find(|member| member.name == name)
            .expect("aggregate field test record exists");
        update(&mut member.payload);
        self.set_template_fields(completed_field_records(records));
    }
}

/// Start a source projection without running a second parser or checker.
pub fn source_projection(
    owner: &crate::SemanticStoreOwner,
    code_owner: Option<jai_codetree::CodeSemanticOwner>,
    target: crate::TargetSpec,
) -> crate::LiveSemanticSource {
    let access = code_owner.and_then(|o| match o.source {
        jai_base::SourceOwnerIdentity::Template(template) => {
            Some(crate::MemberAccessOrigin::Template(template))
        },
        jai_base::SourceOwnerIdentity::Instance(_) => None,
    });
    crate::LiveSemanticSource::from_lowered(
        crate::source::empty_fixture_source(),
        owner.clone(),
        code_owner,
        target,
        access,
    )
}

/// Publish a typed struct in a test owner, preserving authored vs completed shape.
pub fn struct_record(
    owner: &crate::SemanticStoreOwner,
    name: &str,
    fields: Vec<AggregateFieldInput>,
    complete: bool,
) -> (AggregateId, TypeId) {
    let fingerprint = AggregateSourceId::revision_fingerprint(name.as_bytes());
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    draft.set_source(AggregateSourceId::new(
        fingerprint,
        jai_base::TextRange::new(0, name.len()),
    ));
    draft.definition_mut().publish_test_fields(fields);
    draft.definition_mut().source_complete = complete;
    let id = draft.publish(owner.records().input_receipt()).unwrap();
    (
        id,
        owner.intern_type(crate::Type::Aggregate {
            definition: id,
            arguments: vec![],
        }),
    )
}

/// Publish named checked enum values backed by the supplied integer type.
pub fn enum_record(
    owner: &crate::SemanticStoreOwner,
    name: &str,
    underlying: TypeId,
    values: &[(&str, i64)],
) -> (AggregateId, TypeId) {
    let fingerprint = AggregateSourceId::revision_fingerprint(name.as_bytes());
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    let range = jai_base::TextRange::new(0, name.len());
    let source = AggregateSourceId::new(fingerprint, range);
    draft.set_source(source);
    let mut members = EnumMemberBuilder::new();
    for (i, (name, value)) in values.iter().enumerate() {
        members
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range,
                    ordinal: i.try_into().unwrap(),
                },
                (*name).into(),
                crate::EnumValue {
                    value: owner.intern_constant(crate::ConstantValue::Integer((*value).into())),
                },
            ))
            .unwrap();
    }
    let def = draft.definition_mut();
    def.enum_members = EnumMemberPublication::complete(members);
    def.underlying = Some(underlying);
    def.source_complete = true;
    def.set_associated_declarations(MemberProductBuilder::new().finish());
    def.interface_requirements =
        InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    let id = draft.publish(owner.records().input_receipt()).unwrap();
    (
        id,
        owner.intern_type(crate::Type::Aggregate {
            definition: id,
            arguments: vec![],
        }),
    )
}
