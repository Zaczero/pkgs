use std::sync::Arc;

use crate::{
    AggregateDef, AggregateId, AggregateMemberSourceSite, AggregateStore, FieldMemberRef,
    LayoutError, SemanticConstruction, SemanticImageRecords, SemanticRecords, Type, TypeId,
    TypeInterner,
};

pub struct SourceBodyRecords<'a> {
    pub(crate) records: &'a SemanticRecords<'a>,
    pub(crate) definition: Arc<AggregateDef>,
    pub(crate) resolved_member_types: std::collections::BTreeMap<
        (
            jai_base::SourceOwnerIdentity<jai_base::UnitId>,
            jai_base::FileId,
            crate::LogicalDeclarationIdentity,
        ),
        TypeId,
    >,
}

/// One borrowed view of the semantic records used by a type operation.
///
/// Layout and source presentation use the same view so recursive reads and
/// source names come from the same operation-owned records.
pub(crate) enum TypeGraph<'a> {
    Stores {
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
    },
    Records(&'a SemanticRecords<'a>),
    Image(&'a SemanticImageRecords<'a>),
    Construction(&'a SemanticConstruction<'a>),
    SourceBody(&'a SourceBodyRecords<'a>),
}

impl TypeGraph<'_> {
    pub(crate) fn constant_record(&self, id: crate::ConstId) -> Option<Arc<crate::ConstantValue>> {
        match self {
            Self::Stores { .. } => None,
            Self::Records(records) => records.constant_record(id),
            Self::Image(records) => records.constant_record(id),
            Self::Construction(construction) => construction.constant_record(id),
            Self::SourceBody(source) => source.records.constant_record(id),
        }
    }

    pub(crate) fn find_type(&self, ty: &Type) -> Option<TypeId> {
        match self {
            Self::Stores { types, .. } => types.find(ty),
            Self::Records(records) => records.find_type(ty),
            Self::Image(records) => records.find_type(ty),
            Self::Construction(construction) => construction.find_type(ty),
            Self::SourceBody(source) => source.records.find_type(ty),
        }
    }

    pub(crate) fn find_canonical_aggregate(
        &self,
        kind: crate::AggregateKind,
        name: &str,
    ) -> Option<AggregateId> {
        match self {
            Self::Stores { aggregates, .. } => aggregates.find_canonical(kind, name),
            Self::Records(records) => records.find_canonical_aggregate(kind, name),
            Self::Image(records) => records.find_canonical_aggregate(kind, name),
            Self::Construction(construction) => construction.find_canonical_aggregate(kind, name),
            Self::SourceBody(source) => source.records.find_canonical_aggregate(kind, name),
        }
    }

    pub(crate) fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        match self {
            Self::Stores { types, .. } => types.get_shared(id),
            Self::Records(records) => records.type_record(id),
            Self::Image(records) => records.type_record(id),
            Self::Construction(construction) => construction.type_record(id),
            Self::SourceBody(source) => source.records.type_record(id),
        }
    }

    pub(crate) fn field_type(&self, member: FieldMemberRef<'_>) -> Option<TypeId> {
        let ty = member.ty()?;
        let Self::SourceBody(source) = self else {
            return Some(ty);
        };
        if !matches!(
            source.records.type_record(ty).as_deref(),
            Some(Type::Parameter { .. } | Type::Unknown { .. })
        ) {
            return Some(ty);
        }
        let AggregateMemberSourceSite::Source(member_source) = member.source() else {
            return Some(ty);
        };
        let resolved = source
            .resolved_member_types
            .get(&(
                member_source.owner,
                member_source.file,
                member_source.logical,
            ))
            .copied();
        Some(resolved.unwrap_or(ty))
    }

    /// The issuing nominal in this graph, even if it did not admit concrete members.
    pub(crate) fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)> {
        match self {
            Self::Stores { aggregates, .. } => aggregates
                .get(id)
                .map(|record| (record.key.clone(), record.source)),
            Self::Records(records) => records.aggregate_identity(id),
            Self::Image(records) => records.aggregate_identity(id),
            Self::Construction(construction) => construction.aggregate_identity(id),
            Self::SourceBody(source) if id == source.definition.id => {
                Some((source.definition.key.clone(), source.definition.source))
            },
            Self::SourceBody(source) => source.records.aggregate_identity(id),
        }
    }

    pub(crate) fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        match self {
            Self::Stores { aggregates, .. } => aggregates.get(id).cloned(),
            Self::Records(records) => records.aggregate_record(id),
            Self::Image(records) => records.aggregate_record(id),
            Self::Construction(construction) => construction.aggregate_record(id),
            Self::SourceBody(source) if id == source.definition.id => {
                Some(Arc::clone(&source.definition))
            },
            Self::SourceBody(source) => source.records.aggregate_record(id),
        }
    }

    pub(crate) fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        match self {
            Self::Stores { aggregates, .. } => aggregates.get_finalized(id).cloned(),
            Self::Records(records) => records.finalized_aggregate_record(id),
            Self::Image(records) => records.finalized_aggregate_record(id),
            Self::Construction(construction) => construction.finalized_aggregate_record(id),
            Self::SourceBody(source) if id == source.definition.id => {
                Some(Arc::clone(&source.definition))
            },
            Self::SourceBody(source) => source.records.finalized_aggregate_record(id),
        }
    }

    pub(crate) fn aggregate_layout_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        match self {
            Self::Records(records) => records.aggregate_layout_record(id),
            Self::Image(records) => records.aggregate_layout_record(id),
            Self::Construction(construction) => construction.records().aggregate_layout_record(id),
            Self::SourceBody(source) if id != source.definition.id => {
                source.records.aggregate_layout_record(id)
            },
            _ => self.finalized_aggregate_record(id),
        }
    }

    pub(crate) fn aggregate_records(&self) -> Vec<Arc<AggregateDef>> {
        match self {
            Self::Stores { aggregates, .. } => aggregates.iter().cloned().collect(),
            Self::Records(records) => records.aggregate_records(),
            Self::Image(records) => records.aggregate_records(),
            Self::Construction(construction) => construction.records().aggregate_records(),
            Self::SourceBody(source) => {
                let mut records = source
                    .records
                    .aggregate_records_except(Some(source.definition.id));
                records.push(Arc::clone(&source.definition));
                records
            },
        }
    }

    pub(crate) fn at_demand(&self, error: LayoutError, ty: TypeId) -> LayoutError {
        error.at_demand_graph(self, ty)
    }
}
