//! Resolved aggregate-member paths used by placement and promoted lookup.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;

mod search;
pub use search::{MemberPathSearch, PendingSelectedField};

use crate::{
    AggregateDef, AggregateId, AggregateInstanceBuilder, AggregateMemberAccess, AggregateMemberId,
    AggregateMemberVisibility, AggregateStore, AggregateWriteDraft, FieldMembersRef,
    SemanticRecords, Type, TypeId, TypeInterner,
};

/// Source namespace whose visibility an operation may exercise.
///
/// A private template namespace is distinct from every other template and from
/// canonical instances of the same physical file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemberAccessOrigin {
    Instance {
        physical: jai_base::UnitFingerprint,
        module_root: jai_base::ModuleRootFingerprint,
    },
    Template(jai_base::TemplateSourceOwner),
}

impl MemberAccessOrigin {
    pub fn can_access(&self, access: &AggregateMemberAccess) -> bool {
        match (self, access.origin) {
            (Self::Template(actual), Self::Template(required)) => *actual == required,
            (_, Self::Template(_)) => false,
            (_, Self::Instance { .. })
                if access.visibility == AggregateMemberVisibility::Export =>
            {
                true
            },
            (
                Self::Instance {
                    physical,
                    module_root,
                },
                Self::Instance {
                    physical: required_file,
                    module_root: required_module,
                },
            ) => match access.visibility {
                AggregateMemberVisibility::Export => true,
                AggregateMemberVisibility::Module => *module_root == required_module,
                AggregateMemberVisibility::File | AggregateMemberVisibility::Private => {
                    *physical == required_file
                },
            },
            (Self::Template(_), Self::Instance { .. }) => false,
        }
    }
}

impl From<jai_base::UnitOwner> for MemberAccessOrigin {
    fn from(owner: jai_base::UnitOwner) -> Self {
        Self::Instance {
            physical: owner.physical_fingerprint,
            module_root: owner.module_root_fingerprint,
        }
    }
}

impl From<jai_base::SourceOwnerIdentity<jai_base::UnitOwner>> for MemberAccessOrigin {
    fn from(owner: jai_base::SourceOwnerIdentity<jai_base::UnitOwner>) -> Self {
        match owner {
            jai_base::SourceOwnerIdentity::Instance(owner) => owner.into(),
            jai_base::SourceOwnerIdentity::Template(owner) => Self::Template(owner),
        }
    }
}

/// A selected storage path. Layout is deliberately absent from semantic selection.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MemberPath {
    root: TypeId,
    steps: Box<[MemberStep]>,
}

/// A walk down inline storage, carrying the type selected at the current node.
/// Unlike lexical member lookup, it needs only the selected storage shape.
pub struct InlineStoragePath {
    path: MemberPath,
    ty: TypeId,
}

impl InlineStoragePath {
    /// Start at the complete object, before selecting a subobject.
    pub fn new(root: TypeId) -> Self {
        Self {
            path: MemberPath::new(root),
            ty: root,
        }
    }

    /// The nominal type of the selected subobject.
    pub fn ty(&self) -> TypeId {
        self.ty
    }

    /// The semantic path for comparison with explicit writes and layout projection.
    pub fn path(&self) -> &MemberPath {
        &self.path
    }

    /// Read the current storage type, unwrapping distinct types without changing the path.
    pub fn shape(&self, records: &SemanticRecords<'_>) -> Result<Arc<Type>, MemberSelectionError> {
        let mut ty = self.ty;
        let mut seen = BTreeSet::new();
        while seen.insert(ty) {
            let shape = records
                .type_record(ty)
                .ok_or(MemberSelectionError::MissingType(ty))?;
            if let Type::Distinct { underlying, .. } = shape.as_ref() {
                ty = *underlying;
            } else {
                return Ok(shape);
            }
        }
        Err(MemberSelectionError::Cycle)
    }

    /// Bind this path to the exact aggregate record selected by this reader.
    pub fn aggregate<'a>(
        &'a self,
        records: &SemanticRecords<'_>,
    ) -> Result<InlineAggregateStorage<'a>, MemberSelectionError> {
        let shape = self.shape(records)?;
        let Type::Aggregate { definition, .. } = shape.as_ref() else {
            return Err(MemberSelectionError::InvalidPath);
        };
        let aggregate = records
            .aggregate_record(*definition)
            .ok_or(MemberSelectionError::PendingAggregate(*definition))?;
        Ok(InlineAggregateStorage {
            parent: self,
            aggregate,
        })
    }

    /// Select a checked element of the current inline array.
    pub fn fixed_element(
        &self,
        records: &SemanticRecords<'_>,
        index: u64,
    ) -> Result<Self, MemberSelectionError> {
        let ty = fixed_element_type(records, self.ty, index)?;
        Ok(self.child(MemberStep::FixedElement(index), ty))
    }

    fn child(&self, step: MemberStep, ty: TypeId) -> Self {
        let mut steps = self.path.steps.to_vec();
        steps.push(step);
        Self {
            path: MemberPath {
                root: self.path.root,
                steps: steps.into_boxed_slice(),
            },
            ty,
        }
    }
}

/// An inline path paired with the selected record that owns its direct fields.
/// Fields are enumerated from that record; callers cannot supply foreign identities.
pub struct InlineAggregateStorage<'a> {
    parent: &'a InlineStoragePath,
    aggregate: Arc<AggregateDef>,
}

impl InlineAggregateStorage<'_> {
    /// The record used to enumerate fields and select the tag.
    pub fn definition(&self) -> &Arc<AggregateDef> {
        &self.aggregate
    }

    /// Enumerate direct fields and their inline paths, without resolving promoted names.
    /// An unresolved field type is reported only if its path is consumed.
    pub fn field_paths(
        &self,
    ) -> Result<
        impl Iterator<
            Item = (
                crate::FieldMemberRef<'_>,
                Result<InlineStoragePath, MemberSelectionError>,
            ),
        >,
        MemberSelectionError,
    > {
        Ok(field_records(&self.aggregate)?.iter().map(|member| {
            let identity = member.identity();
            let path = member
                .ty()
                .map(|ty| self.parent.child(MemberStep::Member(identity), ty))
                .ok_or(MemberSelectionError::PendingMember {
                    aggregate: self.aggregate.id,
                    member: identity,
                });
            (member, path)
        }))
    }

    /// Select the discriminator of this exact aggregate, if it has one.
    pub fn union_tag(&self) -> Option<InlineStoragePath> {
        let tag = self.aggregate.union_tag.as_ref()?;
        Some(self.parent.child(MemberStep::UnionTag, tag.ty))
    }
}

pub trait MemberPathRecords {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>>;
    fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)>;
    fn aggregate_instance_state(&self, id: AggregateId) -> Option<crate::AggregateInstanceState>;
    fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>>;
    /// Checked physical fields of a not-yet-finalized instance require an
    /// expressly admitted Shape. Nominal identity alone is not field evidence.
    fn admitted_shape_record(&self, _id: AggregateId) -> Option<Arc<AggregateDef>> {
        None
    }
    fn owns_builder(&self, builder: &AggregateInstanceBuilder) -> bool;
    fn source_namespace_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<crate::SourceNamespaceRead>, crate::SemanticInputError>;
    fn source_member_type(
        &self,
        namespace: &crate::SourceMemberNamespaceRead,
        member: AggregateMemberId,
    ) -> Result<crate::SourceMemberTypeRead, crate::SemanticInputError>;
    fn source_content_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<crate::SourceContentRead>, crate::SemanticInputError>;
}

impl MemberPathRecords for SemanticRecords<'_> {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.type_record(id)
    }
    fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)> {
        self.aggregate_identity(id)
    }
    fn aggregate_instance_state(&self, id: AggregateId) -> Option<crate::AggregateInstanceState> {
        self.aggregate_instance_state(id)
    }
    fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.finalized_aggregate_record(id)
    }
    fn admitted_shape_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregate_layout_record(id)
    }
    fn owns_builder(&self, builder: &AggregateInstanceBuilder) -> bool {
        builder.owns_shell_in(self)
    }
    fn source_namespace_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<crate::SourceNamespaceRead>, crate::SemanticInputError> {
        self.source_namespace_read(id)
    }
    fn source_member_type(
        &self,
        namespace: &crate::SourceMemberNamespaceRead,
        member: AggregateMemberId,
    ) -> Result<crate::SourceMemberTypeRead, crate::SemanticInputError> {
        self.source_member_type(namespace, member)
    }
    fn source_content_read(
        &self,
        id: AggregateId,
    ) -> Result<Option<crate::SourceContentRead>, crate::SemanticInputError> {
        self.source_content_read(id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemberStep {
    Member(AggregateMemberId),
    Descriptor {
        field: crate::DescriptorFieldIdentity,
        target: TypeId,
    },
    UnionTag,
    DereferenceBase,
    Dereference {
        edge: AggregateMemberId,
    },
    FixedElement(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberSelectionError {
    MissingType(TypeId),
    PendingAggregate(AggregateId),
    PendingMember {
        aggregate: AggregateId,
        member: AggregateMemberId,
    },
    MemberProductUnavailable(crate::MemberProductUnavailable),
    PendingSourceNamespace(crate::PendingSourceNamespaceRead),
    PendingSourceMember(Box<crate::PendingSourceMemberRead>),
    PendingSourceContent(crate::PendingSourceContentRead),
    SemanticInput(crate::SemanticInputError),
    InvalidPath,
    Cycle,
    Ambiguous,
}

impl MemberPath {
    pub fn new(root: TypeId) -> Self {
        Self {
            root,
            steps: Box::new([]),
        }
    }

    pub fn root(&self) -> TypeId {
        self.root
    }

    /// Preserve selected member identities while mapping types into the
    /// provider's projected type graph.
    pub fn try_map_types<E>(
        &self,
        mut map: impl FnMut(TypeId) -> Result<TypeId, E>,
    ) -> Result<Self, E> {
        Ok(Self {
            root: map(self.root)?,
            steps: self
                .steps
                .iter()
                .map(|step| {
                    Ok(match *step {
                        MemberStep::Descriptor { field, target } => MemberStep::Descriptor {
                            field,
                            target: map(target)?,
                        },
                        step => step,
                    })
                })
                .collect::<Result<Box<[_]>, E>>()?,
        })
    }

    pub fn then_descriptor_field(
        &self,
        records: &impl MemberPathRecords,
        field: crate::DescriptorFieldIdentity,
        target: TypeId,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        let base = self.target_type(records, builder)?;
        if !matches!(
            records.type_record(base).as_deref(),
            Some(
                Type::Primitive(crate::PrimitiveType::String | crate::PrimitiveType::Any)
                    | Type::ArrayView { .. }
                    | Type::ResizableArray { .. }
            )
        ) {
            return Err(MemberSelectionError::InvalidPath);
        }
        if records.type_record(target).is_none() {
            return Err(MemberSelectionError::MissingType(target));
        }
        let mut steps = self.steps.to_vec();
        steps.push(MemberStep::Descriptor { field, target });
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn select_identity(
        records: &impl MemberPathRecords,
        root: TypeId,
        identity: AggregateMemberId,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        let view = MemberPathView { records, builder };
        let (_, aggregate) =
            storage_aggregate(&view, root)?.ok_or(MemberSelectionError::InvalidPath)?;
        if !is_storage_aggregate(&aggregate) {
            return Err(MemberSelectionError::InvalidPath);
        }
        if !field_records(&aggregate)?
            .iter()
            .any(|member| member.identity() == identity)
        {
            return Err(MemberSelectionError::InvalidPath);
        }
        Ok(Self {
            root,
            steps: vec![MemberStep::Member(identity)].into_boxed_slice(),
        })
    }

    pub fn steps(&self) -> &[MemberStep] {
        &self.steps
    }

    /// Select the synthetic tag of this path's actual union storage.
    pub fn then_union_tag(
        &self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        let view = MemberPathView { records, builder };
        let (_, aggregate) = storage_aggregate(&view, self.target_type(records, builder)?)?
            .ok_or(MemberSelectionError::InvalidPath)?;
        view.union_tag_type(&aggregate)?;
        let mut steps = self.steps.to_vec();
        steps.push(MemberStep::UnionTag);
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn relative_to(
        &self,
        records: &impl MemberPathRecords,
        prefix: &Self,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        if self.root != prefix.root || !self.steps.starts_with(&prefix.steps) {
            return Err(MemberSelectionError::InvalidPath);
        }
        Ok(Self {
            root: prefix.target_type(records, builder)?,
            steps: self.steps[prefix.steps.len()..].into(),
        })
    }

    pub fn prefix(&self, step_count: usize) -> Option<Self> {
        Some(Self {
            root: self.root,
            steps: self.steps.get(..step_count)?.into(),
        })
    }

    pub fn with_root(&self, root: TypeId) -> Self {
        Self {
            root,
            steps: self.steps.clone(),
        }
    }

    pub fn append(
        &self,
        records: &impl MemberPathRecords,
        suffix: &Self,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        if self.target_type(records, builder)? != suffix.root {
            return Err(MemberSelectionError::InvalidPath);
        }
        let mut steps = self.steps.to_vec();
        steps.extend_from_slice(&suffix.steps);
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn dereference_using_pointer(
        &self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        let Some(MemberStep::Member(edge)) = self.steps.last().copied() else {
            return Err(MemberSelectionError::InvalidPath);
        };
        let parent = Self {
            root: self.root,
            steps: self.steps[..self.steps.len() - 1].into(),
        };
        let view = MemberPathView { records, builder };
        let (_, aggregate) = storage_aggregate(&view, parent.target_type(records, builder)?)?
            .ok_or(MemberSelectionError::InvalidPath)?;
        if !field_exposure_by_identity(&aggregate, edge)?.is_using() {
            return Err(MemberSelectionError::InvalidPath);
        }
        let ordinal = field_ordinal(&aggregate, edge)?;
        let member_type = view.member_type(&aggregate, ordinal)?;
        if !matches!(
            view.type_record(member_type).as_deref(),
            Some(Type::Pointer { .. })
        ) {
            return Err(MemberSelectionError::InvalidPath);
        }
        let mut steps = self.steps.to_vec();
        steps.push(MemberStep::Dereference { edge });
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn dereference_base_pointer(
        &self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        let pointer = self.target_type(records, builder)?;
        let Some(Type::Pointer { .. }) = records.type_record(pointer).as_deref() else {
            return Err(MemberSelectionError::InvalidPath);
        };
        let mut steps = self.steps.to_vec();
        steps.push(MemberStep::DereferenceBase);
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn then_fixed_element(
        &self,
        records: &impl MemberPathRecords,
        index: u64,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Self, MemberSelectionError> {
        fixed_element_type(records, self.target_type(records, builder)?, index)?;
        let mut steps = self.steps.to_vec();
        steps.push(MemberStep::FixedElement(index));
        Ok(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        })
    }

    pub fn select(
        records: &impl MemberPathRecords,
        root: TypeId,
        name: &str,
        origin: MemberAccessOrigin,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Option<Self>, MemberSelectionError> {
        if let Some(builder) = builder
            && !records.owns_builder(builder)
        {
            return Err(MemberSelectionError::InvalidPath);
        }
        let view = MemberPathView { records, builder };
        let mut search = MemberPathSearch::new(root, name.to_owned(), origin);
        search.drive_view(&view)?;
        search.into_result()
    }

    pub fn target_type(
        &self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<TypeId, MemberSelectionError> {
        let view = MemberPathView { records, builder };
        let mut ty = self.root;
        let mut edge = None;
        for step in self.steps.iter() {
            match *step {
                MemberStep::Member(identity) => {
                    let aggregate = storage_aggregate(&view, ty)?
                        .ok_or(MemberSelectionError::InvalidPath)?
                        .1;
                    let ordinal = field_ordinal(&aggregate, identity)?;
                    ty = view.member_type(&aggregate, ordinal)?;
                    edge = Some(identity);
                },
                MemberStep::Descriptor { target, .. } => {
                    if view.type_record(target).is_none() {
                        return Err(MemberSelectionError::MissingType(target));
                    }
                    ty = target;
                    edge = None;
                },
                MemberStep::UnionTag => {
                    let aggregate = storage_aggregate(&view, ty)?
                        .ok_or(MemberSelectionError::InvalidPath)?
                        .1;
                    ty = view.union_tag_type(&aggregate)?;
                    edge = None;
                },
                MemberStep::DereferenceBase => {
                    let record = view.type_record(ty);
                    let Some(Type::Pointer { pointee, .. }) = record.as_deref() else {
                        return Err(MemberSelectionError::InvalidPath);
                    };
                    ty = *pointee;
                    edge = None;
                },
                MemberStep::Dereference { edge: identity } => {
                    if edge != Some(identity) {
                        return Err(MemberSelectionError::InvalidPath);
                    }
                    ty = match view.type_record(ty).as_deref() {
                        Some(Type::Pointer { pointee, .. }) => *pointee,
                        _ => return Err(MemberSelectionError::InvalidPath),
                    };
                    edge = None;
                },
                MemberStep::FixedElement(index) => {
                    ty = fixed_element_type(records, ty, index)?;
                    edge = None;
                },
            }
        }
        Ok(ty)
    }

    pub fn then_member(
        &self,
        records: &impl MemberPathRecords,
        name: &str,
        origin: MemberAccessOrigin,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Option<Self>, MemberSelectionError> {
        self.then_named_member(records, name, origin, builder, false)
    }

    pub fn then_using_member(
        &self,
        records: &impl MemberPathRecords,
        name: &str,
        origin: MemberAccessOrigin,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Option<Self>, MemberSelectionError> {
        self.then_named_member(records, name, origin, builder, true)
    }

    pub fn validate_using_pointer_edges(
        &self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<(), MemberSelectionError> {
        let view = MemberPathView { records, builder };
        for (index, step) in self.steps.iter().enumerate() {
            // Base dereferences belong to the explicit operand. Only implicit
            // member-promotion edges require a declared `using` member.
            let edge = match step {
                MemberStep::Dereference { edge } => Some(*edge),
                _ => None,
            };
            let Some(edge) = edge else {
                continue;
            };
            let Some(parent_length) = index.checked_sub(1) else {
                return Err(MemberSelectionError::InvalidPath);
            };
            if self.steps.get(parent_length) != Some(&MemberStep::Member(edge)) {
                return Err(MemberSelectionError::InvalidPath);
            }
            let parent = Self {
                root: self.root,
                steps: self.steps[..parent_length].into(),
            };
            let (_, aggregate) = storage_aggregate(&view, parent.target_type(records, builder)?)?
                .ok_or(MemberSelectionError::InvalidPath)?;
            if !field_exposure_by_identity(&aggregate, edge)?.is_using() {
                return Err(MemberSelectionError::InvalidPath);
            }
        }
        Ok(())
    }

    fn then_named_member(
        &self,
        records: &impl MemberPathRecords,
        name: &str,
        origin: MemberAccessOrigin,
        builder: Option<&AggregateInstanceBuilder>,
        require_using_edge: bool,
    ) -> Result<Option<Self>, MemberSelectionError> {
        let ty = self.target_type(records, builder)?;
        let (ty, dereference) = match records.type_record(ty).as_deref() {
            Some(Type::Pointer { pointee, .. }) => {
                let Some(MemberStep::Member(edge)) = self.steps.last().copied() else {
                    return Ok(None);
                };
                if require_using_edge {
                    let parent = Self {
                        root: self.root,
                        steps: self.steps[..self.steps.len() - 1].into(),
                    };
                    let view = MemberPathView { records, builder };
                    let (_, aggregate) =
                        storage_aggregate(&view, parent.target_type(records, builder)?)?
                            .ok_or(MemberSelectionError::InvalidPath)?;
                    if !field_exposure_by_identity(&aggregate, edge)?.is_using() {
                        return Ok(None);
                    }
                }
                (*pointee, Some(MemberStep::Dereference { edge }))
            },
            _ => (ty, None),
        };
        let Some(selected) = Self::select(records, ty, name, origin, builder)? else {
            return Ok(None);
        };
        let mut steps = self.steps.to_vec();
        steps.extend(dereference);
        steps.extend_from_slice(&selected.steps);
        Ok(Some(Self {
            root: self.root,
            steps: steps.into_boxed_slice(),
        }))
    }
}

struct MemberPathView<'a, Records> {
    records: &'a Records,
    builder: Option<&'a AggregateInstanceBuilder>,
}

impl<Records: MemberPathRecords> AggregateView for MemberPathView<'_, Records> {
    fn builder_key(&self, id: AggregateId) -> Option<crate::AggregateInstanceKey> {
        self.builder
            .filter(|builder| builder.id() == id)
            .map(AggregateInstanceBuilder::key)
    }

    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.records.type_record(id)
    }

    fn aggregate_record(&self, id: AggregateId) -> Option<AggregateRecord<'_>> {
        if let Some(builder) = self.builder.filter(|builder| builder.id() == id) {
            return self
                .records
                .owns_builder(builder)
                .then(|| AggregateRecord::Borrowed(builder.definition()));
        }
        self.records.aggregate_identity(id)?;
        if self
            .records
            .aggregate_instance_state(id)
            .is_some_and(|state| !matches!(state, crate::AggregateInstanceState::Finalized(_)))
        {
            return self
                .records
                .admitted_shape_record(id)
                .map(AggregateRecord::Shared);
        }
        self.records
            .finalized_aggregate_record(id)
            .map(AggregateRecord::Shared)
    }

    fn member_namespace(
        &self,
        id: AggregateId,
    ) -> Result<Option<AggregateRecord<'_>>, MemberSelectionError> {
        if self.builder.is_some_and(|builder| builder.id() == id) {
            return Ok(self.aggregate_record(id));
        }
        if self.records.aggregate_identity(id).is_none() {
            return Ok(None);
        }
        match self
            .records
            .source_namespace_read(id)
            .map_err(MemberSelectionError::SemanticInput)?
        {
            Some(crate::SourceNamespaceRead::Ready(namespace)) => {
                Ok(Some(AggregateRecord::SourceNamespace(namespace)))
            },
            Some(crate::SourceNamespaceRead::Pending(pending)) => {
                Err(MemberSelectionError::PendingSourceNamespace(pending))
            },
            None => Ok(self.aggregate_record(id)),
        }
    }

    fn member_type(
        &self,
        aggregate: &AggregateRecord<'_>,
        ordinal: usize,
    ) -> Result<TypeId, MemberSelectionError> {
        let AggregateRecord::SourceNamespace(namespace) = aggregate else {
            return ordinary_member_type(self, aggregate, ordinal);
        };
        let field = field_records(aggregate)?
            .get(ordinal)
            .ok_or(MemberSelectionError::InvalidPath)?;
        let identity = field.identity();
        match self
            .records
            .source_member_type(namespace, identity)
            .map_err(MemberSelectionError::SemanticInput)?
        {
            crate::SourceMemberTypeRead::Ready(member) => Ok(member.ty()),
            crate::SourceMemberTypeRead::Pending(pending) => {
                Err(MemberSelectionError::PendingSourceMember(Box::new(pending)))
            },
        }
    }

    fn union_tag_type(
        &self,
        aggregate: &AggregateRecord<'_>,
    ) -> Result<TypeId, MemberSelectionError> {
        if let AggregateRecord::SourceNamespace(namespace) = aggregate {
            return match self
                .records
                .source_content_read(namespace.aggregate_id())
                .map_err(MemberSelectionError::SemanticInput)?
            {
                Some(crate::SourceContentRead::Ready(definition)) => definition
                    .union_tag
                    .as_ref()
                    .map(|tag| tag.ty)
                    .ok_or(MemberSelectionError::InvalidPath),
                Some(crate::SourceContentRead::Pending(pending)) => {
                    Err(MemberSelectionError::PendingSourceContent(pending))
                },
                Some(crate::SourceContentRead::NamespacePending(pending)) => {
                    Err(MemberSelectionError::PendingSourceNamespace(pending))
                },
                None => Err(MemberSelectionError::InvalidPath),
            };
        }
        aggregate
            .union_tag
            .as_ref()
            .map(|tag| tag.ty)
            .ok_or(MemberSelectionError::InvalidPath)
    }
}

fn field_ordinal(
    aggregate: &AggregateDef,
    identity: AggregateMemberId,
) -> Result<usize, MemberSelectionError> {
    field_records(aggregate)?
        .iter()
        .position(|member| member.identity() == identity)
        .ok_or(MemberSelectionError::InvalidPath)
}

fn field_exposure_by_identity(
    aggregate: &AggregateDef,
    identity: AggregateMemberId,
) -> Result<crate::AggregateMemberExposure, MemberSelectionError> {
    field_records(aggregate)?
        .iter()
        .find(|member| member.identity() == identity)
        .map(|member| member.exposure().clone())
        .ok_or(MemberSelectionError::InvalidPath)
}

fn ordinary_member_type(
    view: &impl AggregateView,
    aggregate: &AggregateDef,
    ordinal: usize,
) -> Result<TypeId, MemberSelectionError> {
    let field = field_records(aggregate)?
        .get(ordinal)
        .ok_or(MemberSelectionError::InvalidPath)?;
    let ty = field.ty().ok_or(MemberSelectionError::PendingMember {
        aggregate: aggregate.id,
        member: field.identity(),
    })?;
    require_member_type(view, ty, aggregate.id, field.identity())?;
    Ok(ty)
}

fn field_records(aggregate: &AggregateDef) -> Result<FieldMembersRef<'_>, MemberSelectionError> {
    aggregate.field_records().map_err(|error| match error {
        crate::MemberProductUnavailable::Pending => {
            MemberSelectionError::PendingAggregate(aggregate.id)
        },
        crate::MemberProductUnavailable::WrongKind => MemberSelectionError::InvalidPath,
    })
}

/// Distinct array values retain their nominal root while indexing their actual
/// inline element storage.
fn fixed_element_type(
    records: &impl MemberPathRecords,
    mut ty: TypeId,
    index: u64,
) -> Result<TypeId, MemberSelectionError> {
    let mut visiting = BTreeSet::new();
    while visiting.insert(ty) {
        match records.type_record(ty).as_deref() {
            Some(Type::Distinct { underlying, .. }) => ty = *underlying,
            Some(Type::FixedArray { element, length }) if index < *length => return Ok(*element),
            None => return Err(MemberSelectionError::MissingType(ty)),
            _ => return Err(MemberSelectionError::InvalidPath),
        }
    }
    Err(MemberSelectionError::InvalidPath)
}

fn storage_aggregate<'a>(
    view: &'a impl AggregateView,
    mut ty: TypeId,
) -> Result<Option<(TypeId, AggregateRecord<'a>)>, MemberSelectionError> {
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(ty) {
            return Err(MemberSelectionError::Cycle);
        }
        match view.type_record(ty).as_deref() {
            Some(Type::Distinct { underlying, .. }) => ty = *underlying,
            Some(Type::Aggregate { definition, .. }) => {
                return Ok(Some((
                    ty,
                    view.member_namespace(*definition)?
                        .ok_or(MemberSelectionError::PendingAggregate(*definition))?,
                )));
            },
            Some(_) => return Ok(None),
            None => return Err(MemberSelectionError::MissingType(ty)),
        }
    }
}

fn require_member_type(
    view: &impl AggregateView,
    ty: TypeId,
    aggregate: AggregateId,
    member: AggregateMemberId,
) -> Result<(), MemberSelectionError> {
    let binders = view.generic_binders(aggregate);

    fn incomplete(
        view: &impl AggregateView,
        ty: TypeId,
        binders: &BTreeSet<crate::GenericParameterId>,
        visiting: &mut BTreeSet<TypeId>,
    ) -> Result<bool, MemberSelectionError> {
        if !visiting.insert(ty) {
            return Ok(false);
        }
        let record = view
            .type_record(ty)
            .ok_or(MemberSelectionError::MissingType(ty))?;
        let pending = match record.as_ref() {
            Type::Parameter { identity, .. } => !binders.contains(identity),
            Type::DependentMember(member) => match member.base() {
                crate::DependentTypeMemberBase::Generic(identity) => !binders.contains(identity),
                crate::DependentTypeMemberBase::Application(application) => {
                    incomplete(view, *application, binders, visiting)?
                },
            },
            Type::Unknown { .. } | Type::Error => true,
            Type::Pointer { pointee, .. } => incomplete(view, *pointee, binders, visiting)?,
            Type::FixedArray { element, .. }
            | Type::ArrayView { element }
            | Type::ResizableArray { element } => incomplete(view, *element, binders, visiting)?,
            Type::FixedArraySymbolic {
                element,
                generic,
                extent,
                ..
            } => {
                let captured_extent = extent.has_binder()
                    && extent
                        .binder_identities()
                        .all(|identity| binders.contains(&identity))
                    && generic.is_none_or(|identity| binders.contains(&identity));
                !captured_extent || incomplete(view, *element, binders, visiting)?
            },
            Type::Distinct { underlying, .. } => incomplete(view, *underlying, binders, visiting)?,
            Type::Procedure {
                parameters,
                returns,
                ..
            } => {
                let mut pending = false;
                for ty in parameters
                    .iter()
                    .map(|parameter| parameter.ty)
                    .chain(returns.iter().copied())
                {
                    pending |= incomplete(view, ty, binders, visiting)?;
                }
                pending
            },
            _ => false,
        };
        visiting.remove(&ty);
        Ok(pending)
    }
    if incomplete(view, ty, &binders, &mut BTreeSet::new())? {
        Err(MemberSelectionError::PendingMember { aggregate, member })
    } else {
        Ok(())
    }
}

fn is_storage_aggregate(aggregate: &AggregateDef) -> bool {
    matches!(
        aggregate.key.kind,
        crate::AggregateKind::Struct | crate::AggregateKind::Union
    )
}

/// A placement anchor is owned by one direct field of the containing
/// aggregate, then descends through embedded fields or fixed array elements.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateMemberPath {
    pub owner: u32,
    pub members: Vec<jai_base::PlacementStep>,
}

impl AggregateMemberPath {
    pub fn direct(owner: u32) -> Self {
        Self {
            owner,
            members: Vec::new(),
        }
    }
}

/// Source spelling retained until the containing member types and `using`
/// edges are complete.
///
/// Anchors accept explicit dotted paths and names promoted through `using`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceAggregateMemberPath {
    /// A direct root ordinal when available. HIR-backed source layouts retain
    /// the exact declaration owner separately and leave this absent; promoted
    /// spellings also leave it absent and resolve through `using` members.
    pub owner: Option<u32>,
    /// For a direct root, these are its nested path components. Without a
    /// direct root, these are the full source path.
    pub members: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateMemberPathError {
    Empty,
    MissingOwner(u32),
    MemberProductUnavailable(crate::MemberProductUnavailable),
    UnknownMember { aggregate: String, member: String },
    AmbiguousMember { aggregate: String, member: String },
    NonAggregateMember { aggregate: String, member: String },
}

impl AggregateDef {
    /// Resolve a source path against this aggregate, including names promoted
    /// through `using` members. The result stores ordinals only; layout derives
    /// the byte displacement from those ordinals and the target.
    pub fn resolve_member_path(
        &self,
        source: &SourceAggregateMemberPath,
        types: &TypeInterner,
        aggregates: &AggregateStore,
    ) -> Result<AggregateMemberPath, AggregateMemberPathError> {
        resolve_member_path(self, source, &StoreView { types, aggregates })
    }

    pub fn resolve_member_path_with_records(
        &self,
        source: &SourceAggregateMemberPath,
        records: &SemanticRecords<'_>,
        drafts: &BTreeMap<AggregateId, AggregateWriteDraft>,
    ) -> Result<AggregateMemberPath, AggregateMemberPathError> {
        resolve_member_path(self, source, &SourceView { records, drafts })
    }
}

#[derive(Clone)]
enum AggregateRecord<'a> {
    Borrowed(&'a AggregateDef),
    Shared(Arc<AggregateDef>),
    SourceNamespace(crate::SourceMemberNamespaceRead),
}

impl Deref for AggregateRecord<'_> {
    type Target = AggregateDef;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(definition) => definition,
            Self::Shared(definition) => definition,
            Self::SourceNamespace(namespace) => namespace.definition(),
        }
    }
}

trait AggregateView {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>>;
    fn aggregate_record(&self, id: AggregateId) -> Option<AggregateRecord<'_>>;

    fn generic_binders(&self, id: AggregateId) -> BTreeSet<crate::GenericParameterId> {
        self.aggregate_record(id)
            .map(|definition| {
                definition
                    .parameters
                    .iter()
                    .filter_map(|parameter| parameter.identity)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn builder_key(&self, _id: AggregateId) -> Option<crate::AggregateInstanceKey> {
        None
    }

    fn member_namespace(
        &self,
        id: AggregateId,
    ) -> Result<Option<AggregateRecord<'_>>, MemberSelectionError> {
        Ok(self.aggregate_record(id))
    }

    fn member_type(
        &self,
        aggregate: &AggregateRecord<'_>,
        ordinal: usize,
    ) -> Result<TypeId, MemberSelectionError>
    where
        Self: Sized,
    {
        ordinary_member_type(self, aggregate, ordinal)
    }

    fn union_tag_type(
        &self,
        aggregate: &AggregateRecord<'_>,
    ) -> Result<TypeId, MemberSelectionError> {
        aggregate
            .union_tag
            .as_ref()
            .map(|tag| tag.ty)
            .ok_or(MemberSelectionError::InvalidPath)
    }
}

struct StoreView<'a> {
    types: &'a TypeInterner,
    aggregates: &'a AggregateStore,
}

impl AggregateView for StoreView<'_> {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.types.get_shared(id)
    }

    fn aggregate_record(&self, id: AggregateId) -> Option<AggregateRecord<'_>> {
        self.aggregates
            .get_finalized(id)
            .cloned()
            .map(AggregateRecord::Shared)
    }
}

struct SourceView<'access, 'store> {
    records: &'access SemanticRecords<'store>,
    drafts: &'access BTreeMap<AggregateId, AggregateWriteDraft>,
}

impl AggregateView for SourceView<'_, '_> {
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.records.type_record(id)
    }

    fn aggregate_record(&self, id: AggregateId) -> Option<AggregateRecord<'_>> {
        if let Some(draft) = self.drafts.get(&id) {
            return Some(AggregateRecord::Borrowed(draft.definition()));
        }
        self.records
            .aggregate_record(id)
            .filter(|definition| {
                definition.instance_state().is_none_or(|state| {
                    matches!(state, crate::AggregateInstanceState::Finalized(_))
                })
            })
            .map(AggregateRecord::Shared)
    }
}

fn resolve_member_path<'a>(
    definition: &'a AggregateDef,
    source: &SourceAggregateMemberPath,
    view: &'a impl AggregateView,
) -> Result<AggregateMemberPath, AggregateMemberPathError> {
    if let Some(owner) = source.owner {
        let fields = definition
            .field_records()
            .map_err(AggregateMemberPathError::MemberProductUnavailable)?;
        let member = fields
            .get(owner as usize)
            .ok_or(AggregateMemberPathError::MissingOwner(owner))?;
        let mut path = vec![owner];
        if !source.members.is_empty() {
            let Some(mut nested_definition) = aggregate_definition(member.ty(), view) else {
                return Err(AggregateMemberPathError::NonAggregateMember {
                    aggregate: definition.key.qualified_name.clone(),
                    member: member.name().to_owned(),
                });
            };
            for (index, name) in source.members.iter().enumerate() {
                let nested =
                    resolve_member_name(&nested_definition, name, view, &mut BTreeSet::new())?
                        .ok_or_else(|| AggregateMemberPathError::UnknownMember {
                            aggregate: nested_definition.key.qualified_name.clone(),
                            member: name.clone(),
                        })?;
                let member_type = member_type_at_path(&nested_definition, &nested, view)?;
                path.extend(nested);
                if index + 1 < source.members.len() {
                    let previous_name = nested_definition.key.qualified_name.clone();
                    nested_definition =
                        aggregate_definition(Some(member_type), view).ok_or_else(|| {
                            AggregateMemberPathError::NonAggregateMember {
                                aggregate: previous_name,
                                member: name.clone(),
                            }
                        })?;
                }
            }
        }
        return Ok(AggregateMemberPath {
            owner,
            members: path
                .into_iter()
                .skip(1)
                .map(jai_base::PlacementStep::Field)
                .collect(),
        });
    }

    let Some((first, rest)) = source.members.split_first() else {
        return Err(AggregateMemberPathError::Empty);
    };
    let mut path =
        resolve_member_name(definition, first, view, &mut BTreeSet::new())?.ok_or_else(|| {
            AggregateMemberPathError::UnknownMember {
                aggregate: definition.key.qualified_name.clone(),
                member: first.clone(),
            }
        })?;
    let root = AggregateRecord::Borrowed(definition);
    let mut member_type = member_type_at_path(&root, &path, view)?;
    let mut parent = aggregate_definition(Some(member_type), view);
    let mut previous_aggregate = definition.key.qualified_name.clone();
    let mut previous_member = first.clone();
    for name in rest {
        let nested_definition =
            parent.ok_or_else(|| AggregateMemberPathError::NonAggregateMember {
                aggregate: previous_aggregate.clone(),
                member: previous_member.clone(),
            })?;
        let nested = resolve_member_name(&nested_definition, name, view, &mut BTreeSet::new())?
            .ok_or_else(|| AggregateMemberPathError::UnknownMember {
                aggregate: nested_definition.key.qualified_name.clone(),
                member: name.clone(),
            })?;
        member_type = member_type_at_path(&nested_definition, &nested, view)?;
        path.extend(nested);
        previous_aggregate = nested_definition.key.qualified_name.clone();
        previous_member = name.clone();
        parent = aggregate_definition(Some(member_type), view);
    }
    let owner = *path.first().ok_or(AggregateMemberPathError::Empty)?;
    Ok(AggregateMemberPath {
        owner,
        members: path
            .into_iter()
            .skip(1)
            .map(jai_base::PlacementStep::Field)
            .collect(),
    })
}

fn aggregate_definition<'a>(
    mut ty: Option<TypeId>,
    view: &'a impl AggregateView,
) -> Option<AggregateRecord<'a>> {
    loop {
        let type_record = view.type_record(ty?)?;
        match type_record.as_ref() {
            Type::Distinct { underlying, .. } => ty = Some(*underlying),
            Type::Aggregate { definition, .. } => {
                return view.aggregate_record(*definition);
            },
            _ => return None,
        }
    }
}

fn resolve_member_name(
    definition: &AggregateDef,
    name: &str,
    view: &impl AggregateView,
    active: &mut BTreeSet<crate::AggregateId>,
) -> Result<Option<Vec<u32>>, AggregateMemberPathError> {
    let fields = definition
        .field_records()
        .map_err(AggregateMemberPathError::MemberProductUnavailable)?;
    let direct = fields
        .iter()
        .enumerate()
        .filter_map(|(index, member)| (member.name() == name).then_some(index as u32))
        .collect::<Vec<_>>();
    match direct.as_slice() {
        [index] => return Ok(Some(vec![*index])),
        [_, ..] => {
            return Err(AggregateMemberPathError::AmbiguousMember {
                aggregate: definition.key.qualified_name.clone(),
                member: name.to_owned(),
            });
        },
        [] => {},
    }
    if !active.insert(definition.id) {
        return Ok(None);
    }

    let mut candidates = Vec::new();
    for (index, member) in fields.iter().enumerate() {
        if !member.exposure().promotes(name) {
            continue;
        }
        let Some(nested) = aggregate_definition(member.ty(), view) else {
            continue;
        };
        if let Some(mut path) = resolve_member_name(&nested, name, view, active)? {
            path.insert(0, index as u32);
            candidates.push(path);
        }
    }
    active.remove(&definition.id);
    match candidates.as_slice() {
        [] => Ok(None),
        [path] => Ok(Some(path.clone())),
        [_, ..] => Err(AggregateMemberPathError::AmbiguousMember {
            aggregate: definition.key.qualified_name.clone(),
            member: name.to_owned(),
        }),
    }
}

fn member_type_at_path<'a>(
    definition: &AggregateRecord<'a>,
    path: &[u32],
    view: &'a impl AggregateView,
) -> Result<TypeId, AggregateMemberPathError> {
    let mut definition = definition.clone();
    let mut member_type = None;
    for (index, ordinal) in path.iter().enumerate() {
        let fields = definition
            .field_records()
            .map_err(AggregateMemberPathError::MemberProductUnavailable)?;
        let member = fields
            .get(*ordinal as usize)
            .ok_or(AggregateMemberPathError::MissingOwner(*ordinal))?;
        member_type = member.ty();
        if index + 1 < path.len() {
            let Some(nested) = aggregate_definition(member_type, view) else {
                return Err(AggregateMemberPathError::NonAggregateMember {
                    aggregate: definition.key.qualified_name.clone(),
                    member: member.name().to_owned(),
                });
            };
            definition = nested;
        }
    }
    member_type.ok_or_else(|| AggregateMemberPathError::UnknownMember {
        aggregate: definition.key.qualified_name.clone(),
        member: path
            .last()
            .map(u32::to_string)
            .unwrap_or_else(|| "<empty>".into()),
    })
}
