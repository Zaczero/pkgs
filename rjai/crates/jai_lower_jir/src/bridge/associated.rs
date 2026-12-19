//! Keep declaration membership immutable, but select signatures and constant
//! storage only when a consumer requests the aggregate's descriptor.
use backend::{
    AggregateBodyMemberRecord, AggregateDeclarationType, AssociatedDeclarationKind,
    TypeInfoAssociatedDeclarationValue as Value,
};

use super::*;

// Physical ordinals are also layout path components. Keep them dense; the
// stable sort in the body builder puts declarations just before their next
// field without shifting overlays, including across Context extensions.
pub(super) fn field_order(ordinal: u32) -> u64 {
    u64::from(ordinal) * 2 + 1
}

pub(super) fn publish(
    record: &mut backend::AggregateDef,
    mut body: backend::AggregateBodyMemberBuilder,
    source: backend::AggregateSourceId,
    shape: &jai_check::AggregateShape,
    extensions: usize,
    mut flags: Option<backend::TypeId>,
) -> Result<()> {
    let mut ordinal = shape.fields.len() + extensions;
    let mut add = |before: u64, name: &str, notes: Vec<String>, kind, ty| {
        let identity = backend::AggregateMemberId {
            source,
            range: source.range,
            ordinal: u32::try_from(ordinal)
                .map_err(|_| LowerError::InvalidInput("too many aggregate members"))?,
        };
        ordinal += 1;
        let mut record = backend::AggregateMemberRecord::compiler_owned(
            identity,
            name.into(),
            backend::AggregateDeclaration {
                ty,
                value: backend::AggregateDeclarationValue::NonConstant,
            },
        );
        record.notes = notes;
        body.push(before, AggregateBodyMemberRecord::Associated {
            record,
            kind,
        })
        .map_err(|_| LowerError::InvalidInput("invalid checked associated declaration"))
    };
    for member in &shape.associated {
        let kind = if member.procedure {
            AssociatedDeclarationKind::Procedure { token_header: None }
        } else {
            AssociatedDeclarationKind::NonProcedure
        };
        let name = member.name.as_str();
        let ty = if name == "Flags" { flags.take() } else { None };
        add(
            u64::from(member.before_field) * 2,
            name,
            member.notes.to_vec(),
            kind,
            ty.map_or(
                AggregateDeclarationType::Owned,
                AggregateDeclarationType::Final,
            ),
        )?;
    }
    // Synthetic ABI providers can supply the qualified schema directly,
    // without an authored declaration in the owner shape.
    if let Some(ty) = flags {
        add(
            u64::MAX,
            "Flags",
            Vec::new(),
            AssociatedDeclarationKind::NonProcedure,
            AggregateDeclarationType::Final(ty),
        )?;
    }
    record.set_body_members(
        body.finish()
            .map_err(|_| LowerError::InvalidInput("invalid aggregate body"))?,
    );
    Ok(())
}

impl Bridge<'_, '_> {
    pub(super) fn select_declaration(
        &mut self,
        member: backend::AggregateMemberId,
        declaration: crate::ReflectedDeclaration<'_>,
    ) -> Result<backend::TypeId> {
        use crate::ReflectedDeclaration as Decl;
        let (ty, value) = match declaration {
            Decl::Type(ty) => {
                let ty = self.ty(ty)?;
                (ty, Value::Type(ty))
            },
            Decl::Constant { ty, value } => {
                let value = self.typed_constant(ty, value)?;
                let ty = self.ty(ty)?;
                (ty, Value::Constant { ty, value })
            },
            Decl::Procedure { ty, attributes } => {
                let ty = self.ty(ty)?;
                (ty, Value::Procedure {
                    ty,
                    value: None,
                    attributes,
                })
            },
            Decl::Polymorphic {
                def,
                header,
                attributes,
            } => {
                let ty = self.polymorphic_procedure(def, header)?;
                (ty, Value::Procedure {
                    ty,
                    value: None,
                    attributes,
                })
            },
        };
        self.template_inputs
            .applications
            .select_declaration(&self.issuer.stores, member, value)
            .map_err(|e| LowerError::TypeInfo(Box::new(e)))?;
        Ok(ty)
    }
}
