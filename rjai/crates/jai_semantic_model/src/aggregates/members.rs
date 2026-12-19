use std::collections::{BTreeMap, BTreeSet};

use jai_base::TextRange;

use super::{
    AggregateInsertionOrigin, AggregateMemberAccess, AggregateMemberId,
    AggregateMemberInitializerOccurrence, AggregateMemberLayout, AggregateMemberSource,
    AggregateMemberVisibility, AggregateSourceId, MemberAccessOrigin,
};
use crate::{ConstId, TypeId};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateCompositionOccurrence {
    pub source: AggregateSourceId,
    pub owner: AggregateMemberSource,
    pub range: TextRange,
    pub ordinal: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateMemberSourceSite {
    Source(AggregateMemberSource),
    /// An authored member lowered from a token source without a HIR declaration.
    TokenSource {
        owner: AggregateSourceId,
        file: Option<jai_base::FileId>,
    },
    CompilerOwned {
        owner: AggregateSourceId,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateMemberOrigin {
    Authored,
    Composed {
        source_member: AggregateMemberId,
        occurrence: Box<AggregateCompositionOccurrence>,
    },
    InsertGenerated {
        insert: AggregateInsertionOrigin,
        generated: AggregateMemberId,
    },
    CompilerOwned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateMemberAccessPolicy {
    Lexical(AggregateMemberAccess),
    /// A program Context member is globally readable while retaining its actual source origin.
    ProgramContext {
        origin: MemberAccessOrigin,
    },
    CompilerOwned,
}

impl AggregateMemberAccessPolicy {
    pub fn is_accessible_from(self, origin: MemberAccessOrigin) -> bool {
        match self {
            Self::Lexical(access) => origin.can_access(&access),
            Self::ProgramContext { .. } => true,
            Self::CompilerOwned => true,
        }
    }

    pub const fn visibility(self) -> Option<AggregateMemberVisibility> {
        match self {
            Self::Lexical(access) => Some(access.visibility),
            Self::ProgramContext { .. } => Some(AggregateMemberVisibility::Export),
            Self::CompilerOwned => None,
        }
    }
}

fn member_metadata_is_valid<P>(member: &AggregateMemberRecord<P>) -> bool {
    match (&member.source, &member.origin, member.access) {
        (
            AggregateMemberSourceSite::Source(_),
            AggregateMemberOrigin::Authored
            | AggregateMemberOrigin::Composed { .. }
            | AggregateMemberOrigin::InsertGenerated { .. },
            AggregateMemberAccessPolicy::Lexical(_)
            | AggregateMemberAccessPolicy::ProgramContext { .. },
        ) => true,
        (
            AggregateMemberSourceSite::TokenSource { owner, .. },
            AggregateMemberOrigin::Authored,
            AggregateMemberAccessPolicy::Lexical(_)
            | AggregateMemberAccessPolicy::ProgramContext { .. },
        ) => *owner == member.identity.source,
        (
            AggregateMemberSourceSite::TokenSource { .. },
            AggregateMemberOrigin::Composed { .. } | AggregateMemberOrigin::InsertGenerated { .. },
            AggregateMemberAccessPolicy::Lexical(_)
            | AggregateMemberAccessPolicy::ProgramContext { .. },
        ) => true,
        (
            AggregateMemberSourceSite::CompilerOwned { owner },
            AggregateMemberOrigin::CompilerOwned,
            AggregateMemberAccessPolicy::CompilerOwned,
        ) => *owner == member.identity.source,
        (
            AggregateMemberSourceSite::CompilerOwned { .. },
            AggregateMemberOrigin::Composed { .. } | AggregateMemberOrigin::InsertGenerated { .. },
            AggregateMemberAccessPolicy::CompilerOwned,
        ) => true,
        _ => false,
    }
}

/// Required occurrence metadata shared by each role-specific aggregate payload.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AggregateMemberRecord<P> {
    pub identity: AggregateMemberId,
    pub name: String,
    pub source: AggregateMemberSourceSite,
    pub origin: AggregateMemberOrigin,
    pub access: AggregateMemberAccessPolicy,
    pub notes: Vec<String>,
    pub payload: P,
}

impl<P> AggregateMemberRecord<P> {
    pub fn authored(
        identity: AggregateMemberId,
        name: String,
        source: AggregateMemberSourceSite,
        access: AggregateMemberAccessPolicy,
        notes: Vec<String>,
        payload: P,
    ) -> Self {
        Self {
            identity,
            name,
            source,
            origin: AggregateMemberOrigin::Authored,
            access,
            notes,
            payload,
        }
    }

    pub fn composed(
        identity: AggregateMemberId,
        name: String,
        source: AggregateMemberSourceSite,
        source_member: AggregateMemberId,
        occurrence: AggregateCompositionOccurrence,
        access: AggregateMemberAccessPolicy,
        notes: Vec<String>,
        payload: P,
    ) -> Self {
        Self {
            identity,
            name,
            source,
            origin: AggregateMemberOrigin::Composed {
                source_member,
                occurrence: Box::new(occurrence),
            },
            access,
            notes,
            payload,
        }
    }

    pub fn insert_generated(
        identity: AggregateMemberId,
        name: String,
        source: AggregateMemberSourceSite,
        insert: AggregateInsertionOrigin,
        generated: AggregateMemberId,
        access: AggregateMemberAccessPolicy,
        notes: Vec<String>,
        payload: P,
    ) -> Self {
        Self {
            identity,
            name,
            source,
            origin: AggregateMemberOrigin::InsertGenerated { insert, generated },
            access,
            notes,
            payload,
        }
    }

    pub fn compiler_owned(identity: AggregateMemberId, name: String, payload: P) -> Self {
        Self {
            identity,
            name,
            source: AggregateMemberSourceSite::CompilerOwned {
                owner: identity.source,
            },
            origin: AggregateMemberOrigin::CompilerOwned,
            access: AggregateMemberAccessPolicy::CompilerOwned,
            notes: Vec::new(),
            payload,
        }
    }

    pub fn map_payload<Q>(self, map: impl FnOnce(P) -> Q) -> AggregateMemberRecord<Q> {
        AggregateMemberRecord {
            identity: self.identity,
            name: self.name,
            source: self.source,
            origin: self.origin,
            access: self.access,
            notes: self.notes,
            payload: map(self.payload),
        }
    }
}

pub type AggregateEnumMember = AggregateMemberRecord<EnumValue>;

/// The role-specific value carried by an enum member record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnumValue {
    pub value: ConstId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum UnionTagSpec {
    Absent,
    AwaitingOwner,
    Bound(ConstId),
}
impl UnionTagSpec {
    pub fn constant(self) -> Option<ConstId> {
        match self {
            Self::Bound(id) => Some(id),
            _ => None,
        }
    }
    pub fn try_remap<E>(self, f: impl FnOnce(ConstId) -> Result<ConstId, E>) -> Result<Self, E> {
        Ok(match self {
            Self::Bound(id) => Self::Bound(f(id)?),
            other => other,
        })
    }
}
impl From<Option<ConstId>> for UnionTagSpec {
    fn from(id: Option<ConstId>) -> Self {
        id.map_or(Self::Absent, Self::Bound)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FieldSpec {
    pub ty: FieldTypeSpec,
    pub initialization: FieldInitializationSpec,
    pub union_tag: UnionTagSpec,
    pub layout: AggregateMemberLayout,
    pub exposure: AggregateMemberExposure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FieldTypeSpec {
    Known(TypeId),
    InferFromDefault(AggregateMemberInitializerOccurrence),
    /// The selected member namespace owns this member's actual type request.
    /// Its member identity selects that input; no initializer occurrence is implied.
    AwaitingOwner,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FieldInitializationSpec {
    ImplicitDefault,
    ExplicitNoInit,
    DeclaredDefault(ConstId),
    AwaitingOwner(AggregateMemberInitializerOccurrence),
    PerInstance(AggregateMemberInitializerOccurrence),
    /// A produced compile-time value whose original storage/relocations are
    /// retained by the authentic source-member publication rather than a ConstId.
    /// The occurrence is provenance, never permission to execute an expression.
    RetainedDefault(AggregateMemberInitializerOccurrence),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResolvedField {
    pub ty: TypeId,
    pub initialization: FieldInitialization,
    pub union_tag: Option<ConstId>,
    pub layout: AggregateMemberLayout,
    pub exposure: AggregateMemberExposure,
}

/// Whether an associated member is declared as a procedure (not merely typed as one).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AssociatedDeclarationKind {
    NonProcedure,
    Procedure {
        /// Fallback for token-origin declarations without a selected header.
        token_header: Option<crate::TypeInfoProcedureDeclarationAttributes>,
    },
}

impl AssociatedDeclarationKind {
    pub(crate) const fn is_procedure(self) -> bool {
        matches!(self, Self::Procedure { .. })
    }
}

/// One physical field or associated declaration in a struct/union's canonical
/// source-ordered namespace.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateBodyMemberRecord {
    TemplateField(AggregateMemberRecord<FieldSpec>),
    ConcreteField(AggregateMemberRecord<ResolvedField>),
    Associated {
        record: AggregateMemberRecord<crate::AggregateDeclaration>,
        kind: AssociatedDeclarationKind,
    },
}

impl AggregateBodyMemberRecord {
    pub fn identity(&self) -> AggregateMemberId {
        match self {
            Self::TemplateField(member) => member.identity,
            Self::ConcreteField(member) => member.identity,
            Self::Associated { record, .. } => record.identity,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::TemplateField(member) => &member.name,
            Self::ConcreteField(member) => &member.name,
            Self::Associated { record, .. } => &record.name,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateBodyMembers {
    pub(crate) members: Box<[AggregateBodyMemberRecord]>,
}

impl super::AggregateDef {
    /// Compare membership and layout inputs independently of field initializers.
    /// Completion state and default recipes do not establish a member shape.
    /// A HIR member is identified by its issued declaration and source owner,
    /// not by the allocation-local initializer selector.
    pub fn same_member_shape(&self, other: &Self) -> bool {
        if self.id != other.id
            || self.key != other.key
            || self.source != other.source
            || self.allocation_identity != other.allocation_identity
            || self.template != other.template
            || (self.instance_state() != other.instance_state()
                && !matches!((self.instance_state(), other.instance_state()),
                    (Some(super::AggregateInstanceState::Constructing(left)),
                     Some(super::AggregateInstanceState::Finalized(right)))
                    | (Some(super::AggregateInstanceState::Finalized(left)),
                       Some(super::AggregateInstanceState::Constructing(right))) if left == right))
            || self.instance_context() != other.instance_context()
            || self.parameters != other.parameters
            || self.variadic != other.variadic
            || self.anonymous != other.anonymous
            || self.foreign != other.foreign
            || self.lexically_local != other.lexically_local
            || self.specified != other.specified
            || self.type_info_policy != other.type_info_policy
            || self.notes != other.notes
            || self.code_node_base != other.code_node_base
            || self.code_node_kind != other.code_node_kind
            || self.alignment != other.alignment
            || self.no_padding != other.no_padding
            || self.context_extent != other.context_extent
            || self.union_tag != other.union_tag
            || self.underlying != other.underlying
            || self.enum_members != other.enum_members
            || self.interface_requirements != other.interface_requirements
        {
            return false;
        }
        match (self.body_members(), other.body_members()) {
            (Ok(left), Ok(right)) => {
                left.members().len() == right.members().len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|(left, right)| match (left, right) {
                            (
                                AggregateBodyMemberRecord::TemplateField(left),
                                AggregateBodyMemberRecord::TemplateField(right),
                            ) => {
                                same_member_metadata(left, right)
                                    && left.payload.ty == right.payload.ty
                                    && left.payload.union_tag == right.payload.union_tag
                                    && left.payload.layout == right.payload.layout
                                    && left.payload.exposure == right.payload.exposure
                            },
                            (
                                AggregateBodyMemberRecord::TemplateField(left),
                                AggregateBodyMemberRecord::ConcreteField(right),
                            ) => same_resolved_member_shape(left, right),
                            (
                                AggregateBodyMemberRecord::ConcreteField(left),
                                AggregateBodyMemberRecord::TemplateField(right),
                            ) => same_resolved_member_shape(right, left),
                            (
                                AggregateBodyMemberRecord::ConcreteField(left),
                                AggregateBodyMemberRecord::ConcreteField(right),
                            ) => {
                                same_member_metadata(left, right)
                                    && left.payload.ty == right.payload.ty
                                    && left.payload.union_tag == right.payload.union_tag
                                    && left.payload.layout == right.payload.layout
                                    && left.payload.exposure == right.payload.exposure
                            },
                            (
                                AggregateBodyMemberRecord::Associated {
                                    record: left,
                                    kind: left_kind,
                                },
                                AggregateBodyMemberRecord::Associated {
                                    record: right,
                                    kind: right_kind,
                                },
                            ) => {
                                same_member_metadata(left, right)
                                    && left.payload.ty == right.payload.ty
                                    && left_kind == right_kind
                            },
                            _ => false,
                        })
            },
            (Err(_), Err(_)) => !matches!(
                self.key.kind,
                super::AggregateKind::Struct | super::AggregateKind::Union
            ),
            _ => false,
        }
    }
}

fn same_resolved_member_shape(
    source: &AggregateMemberRecord<FieldSpec>,
    concrete: &AggregateMemberRecord<ResolvedField>,
) -> bool {
    same_member_metadata(source, concrete)
        && source.payload.ty == FieldTypeSpec::Known(concrete.payload.ty)
        && source.payload.union_tag == concrete.payload.union_tag.into()
        && source.payload.layout == concrete.payload.layout
        && source.payload.exposure == concrete.payload.exposure
}

fn same_member_metadata<L, R>(
    left: &AggregateMemberRecord<L>,
    right: &AggregateMemberRecord<R>,
) -> bool {
    left.identity == right.identity
        && left.name == right.name
        && match (&left.source, &right.source) {
            (AggregateMemberSourceSite::Source(left), AggregateMemberSourceSite::Source(right)) => {
                left.same_declaration(right)
            },
            (left, right) => left == right,
        }
        && left.origin == right.origin
        && left.access == right.access
        && left.notes == right.notes
}

impl AggregateBodyMembers {
    pub fn members(&self) -> &[AggregateBodyMemberRecord] {
        &self.members
    }

    pub fn iter(&self) -> std::slice::Iter<'_, AggregateBodyMemberRecord> {
        self.members.iter()
    }

    fn associated_members(
        &self,
    ) -> impl Iterator<Item = &AggregateMemberRecord<crate::AggregateDeclaration>> {
        self.members.iter().filter_map(|member| match member {
            AggregateBodyMemberRecord::Associated { record, .. } => Some(record),
            AggregateBodyMemberRecord::TemplateField(_)
            | AggregateBodyMemberRecord::ConcreteField(_) => None,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct AssociatedMembersRef<'a> {
    members: &'a AggregateBodyMembers,
}

fn associated_member(
    member: &AggregateBodyMemberRecord,
) -> Option<&AggregateMemberRecord<crate::AggregateDeclaration>> {
    match member {
        AggregateBodyMemberRecord::Associated { record, .. } => Some(record),
        AggregateBodyMemberRecord::TemplateField(_)
        | AggregateBodyMemberRecord::ConcreteField(_) => None,
    }
}

pub type AssociatedMemberIter<'a> = std::iter::FilterMap<
    std::slice::Iter<'a, AggregateBodyMemberRecord>,
    fn(
        &'a AggregateBodyMemberRecord,
    ) -> Option<&'a AggregateMemberRecord<crate::AggregateDeclaration>>,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssociatedMemberLookupError {
    AmbiguousName,
}

impl<'a> AssociatedMembersRef<'a> {
    pub(crate) fn new(members: &'a AggregateBodyMembers) -> Self {
        Self { members }
    }

    pub fn len(self) -> usize {
        self.members.associated_members().count()
    }

    pub fn is_empty(self) -> bool {
        self.members.associated_members().next().is_none()
    }

    pub fn iter(self) -> AssociatedMemberIter<'a> {
        self.members.members.iter().filter_map(associated_member)
    }

    pub fn get_unique(
        self,
        name: &str,
    ) -> Result<
        Option<&'a AggregateMemberRecord<crate::AggregateDeclaration>>,
        AssociatedMemberLookupError,
    > {
        let mut matches = self.iter().filter(|member| member.name == name);
        let first = matches.next();
        if matches.next().is_some() {
            return Err(AssociatedMemberLookupError::AmbiguousName);
        }
        Ok(first)
    }

    pub fn get(
        self,
        name: &str,
    ) -> Result<
        Option<&'a AggregateMemberRecord<crate::AggregateDeclaration>>,
        AssociatedMemberLookupError,
    > {
        self.get_unique(name)
    }

    pub fn get_by_identity(
        self,
        identity: AggregateMemberId,
    ) -> Option<&'a AggregateMemberRecord<crate::AggregateDeclaration>> {
        self.iter().find(|member| member.identity == identity)
    }

    pub fn try_map_payload<Q, E>(
        self,
        mut map: impl FnMut(&crate::AggregateDeclaration) -> Result<Q, E>,
    ) -> Result<CompletedMembers<Q>, E> {
        let members = self
            .iter()
            .map(|member| {
                Ok(AggregateMemberRecord {
                    identity: member.identity,
                    name: member.name.clone(),
                    source: member.source.clone(),
                    origin: member.origin.clone(),
                    access: member.access,
                    notes: member.notes.clone(),
                    payload: map(&member.payload)?,
                })
            })
            .collect::<Result<Vec<_>, E>>()?;
        Ok(CompletedMembers {
            members: members.into_boxed_slice(),
        })
    }
}

impl<'a> IntoIterator for AssociatedMembersRef<'a> {
    type Item = &'a AggregateMemberRecord<crate::AggregateDeclaration>;
    type IntoIter = AssociatedMemberIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum AggregateBodyMemberPublication {
    #[default]
    Pending,
    Complete(AggregateBodyMembers),
}

impl AggregateBodyMemberPublication {
    pub fn completed(&self) -> Result<&AggregateBodyMembers, MemberProductUnavailable> {
        match self {
            Self::Pending => Err(MemberProductUnavailable::Pending),
            Self::Complete(members) => Ok(members),
        }
    }
}

/// A short-lived body builder. Source order is assigned at HIR/token ingress;
/// nested declarations may be checked early without moving their occurrence.
#[derive(Default)]
pub struct AggregateBodyMemberBuilder {
    members: Vec<(u64, AggregateBodyMemberRecord)>,
    identities: BTreeSet<AggregateMemberId>,
    names: BTreeMap<String, (AggregateMemberId, bool)>,
}

impl AggregateBodyMemberBuilder {
    pub fn push(
        &mut self,
        source_order: u64,
        member: AggregateBodyMemberRecord,
    ) -> Result<(), MemberProductError> {
        let identity = member.identity();
        let name = member.name();
        let (is_procedure, metadata_valid) = match &member {
            AggregateBodyMemberRecord::TemplateField(record) => {
                (false, member_metadata_is_valid(record))
            },
            AggregateBodyMemberRecord::ConcreteField(record) => {
                (false, member_metadata_is_valid(record))
            },
            AggregateBodyMemberRecord::Associated { record, kind } => {
                (kind.is_procedure(), member_metadata_is_valid(record))
            },
        };
        if !metadata_valid {
            return Err(MemberProductError::InvalidMetadataPolicy(identity));
        }
        if !self.identities.insert(identity) {
            return Err(MemberProductError::DuplicateIdentity(identity));
        }
        if let Some((first, previous_procedure)) = self.names.get(name).copied()
            && !(is_procedure && previous_procedure)
        {
            self.identities.remove(&identity);
            return Err(MemberProductError::DuplicateName {
                name: name.to_owned(),
                first: Box::new(first),
                second: Box::new(identity),
            });
        }
        self.names
            .entry(name.to_owned())
            .or_insert((identity, is_procedure));
        self.members.push((source_order, member));
        Ok(())
    }

    pub fn finish(mut self) -> Result<AggregateBodyMembers, MemberProductError> {
        self.members.sort_by_key(|(order, _)| *order);
        Ok(AggregateBodyMembers {
            members: self
                .members
                .into_iter()
                .map(|(_, member)| member)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldMemberRef<'a> {
    Template(&'a AggregateMemberRecord<FieldSpec>),
    Concrete(&'a AggregateMemberRecord<ResolvedField>),
}

/// A field's position in source initialization and its original physical slot.
///
/// Filtering overlays changes the positional sequence, not member identity or
/// the physical ordinal used by storage and reflection.
#[derive(Clone, Copy, Debug)]
pub struct SourceInitializationField<'a> {
    pub physical_ordinal: usize,
    pub member: FieldMemberRef<'a>,
}

#[derive(Clone, Copy, Debug)]
pub enum FieldMembersRef<'a> {
    Template(&'a CompletedMembers<FieldSpec>),
    Concrete(&'a CompletedMembers<ResolvedField>),
    Ordered(&'a AggregateBodyMembers),
}

fn template_field(member: &AggregateBodyMemberRecord) -> Option<&AggregateMemberRecord<FieldSpec>> {
    match member {
        AggregateBodyMemberRecord::TemplateField(member) => Some(member),
        AggregateBodyMemberRecord::ConcreteField(_)
        | AggregateBodyMemberRecord::Associated { .. } => None,
    }
}

pub type TemplateFieldIter<'a> = std::iter::FilterMap<
    std::slice::Iter<'a, AggregateBodyMemberRecord>,
    fn(&'a AggregateBodyMemberRecord) -> Option<&'a AggregateMemberRecord<FieldSpec>>,
>;

#[derive(Clone, Copy, Debug)]
pub struct TemplateFieldsRef<'a> {
    pub(crate) members: &'a AggregateBodyMembers,
}

impl<'a> TemplateFieldsRef<'a> {
    pub fn len(self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(self) -> bool {
        self.iter().next().is_none()
    }

    pub fn iter(self) -> TemplateFieldIter<'a> {
        self.members.members.iter().filter_map(template_field)
    }

    pub fn members(self) -> Self {
        self
    }

    pub fn get(self, name: &str) -> Option<&'a AggregateMemberRecord<FieldSpec>> {
        self.iter().find(|member| member.name == name)
    }

    pub fn get_by_name(self, name: &str) -> Option<&'a AggregateMemberRecord<FieldSpec>> {
        self.get(name)
    }

    pub fn get_by_identity(
        self,
        identity: AggregateMemberId,
    ) -> Option<&'a AggregateMemberRecord<FieldSpec>> {
        self.iter().find(|member| member.identity == identity)
    }

    pub fn last(self) -> Option<&'a AggregateMemberRecord<FieldSpec>> {
        self.iter().next_back()
    }

    pub fn to_vec(self) -> Vec<AggregateMemberRecord<FieldSpec>> {
        self.iter().cloned().collect()
    }

    pub fn try_map_records<Q, E>(
        self,
        mut map: impl FnMut(&AggregateMemberRecord<FieldSpec>) -> Result<Q, E>,
    ) -> Result<CompletedMembers<Q>, E> {
        let members = self
            .iter()
            .map(|member| {
                Ok(AggregateMemberRecord {
                    identity: member.identity,
                    name: member.name.clone(),
                    source: member.source.clone(),
                    origin: member.origin.clone(),
                    access: member.access,
                    notes: member.notes.clone(),
                    payload: map(member)?,
                })
            })
            .collect::<Result<Vec<_>, E>>()?;
        Ok(CompletedMembers {
            members: members.into_boxed_slice(),
        })
    }
}

impl<'a> std::ops::Index<usize> for TemplateFieldsRef<'a> {
    type Output = AggregateMemberRecord<FieldSpec>;

    fn index(&self, index: usize) -> &Self::Output {
        self.iter()
            .nth(index)
            .expect("template field index is in range")
    }
}

impl<'a> IntoIterator for TemplateFieldsRef<'a> {
    type Item = &'a AggregateMemberRecord<FieldSpec>;
    type IntoIter = TemplateFieldIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl PartialEq<Vec<AggregateMemberRecord<FieldSpec>>> for TemplateFieldsRef<'_> {
    fn eq(&self, other: &Vec<AggregateMemberRecord<FieldSpec>>) -> bool {
        self.iter().eq(other.iter())
    }
}

impl<const N: usize> PartialEq<[AggregateMemberRecord<FieldSpec>; N]> for TemplateFieldsRef<'_> {
    fn eq(&self, other: &[AggregateMemberRecord<FieldSpec>; N]) -> bool {
        self.iter().eq(other.iter())
    }
}

fn concrete_field(
    member: &AggregateBodyMemberRecord,
) -> Option<&AggregateMemberRecord<ResolvedField>> {
    match member {
        AggregateBodyMemberRecord::ConcreteField(member) => Some(member),
        AggregateBodyMemberRecord::TemplateField(_)
        | AggregateBodyMemberRecord::Associated { .. } => None,
    }
}

pub type ConcreteFieldIter<'a> = std::iter::FilterMap<
    std::slice::Iter<'a, AggregateBodyMemberRecord>,
    fn(&'a AggregateBodyMemberRecord) -> Option<&'a AggregateMemberRecord<ResolvedField>>,
>;

#[derive(Clone, Copy)]
pub struct ResolvedFieldsRef<'a> {
    pub(crate) members: &'a AggregateBodyMembers,
}

impl<'a> ResolvedFieldsRef<'a> {
    pub fn len(self) -> usize {
        self.iter().count()
    }

    pub fn is_empty(self) -> bool {
        self.iter().next().is_none()
    }

    pub fn iter(self) -> ConcreteFieldIter<'a> {
        self.members.members.iter().filter_map(concrete_field)
    }

    pub fn members(self) -> Vec<AggregateMemberRecord<ResolvedField>> {
        self.iter().cloned().collect()
    }
}

impl<'a> IntoIterator for ResolvedFieldsRef<'a> {
    type Item = &'a AggregateMemberRecord<ResolvedField>;
    type IntoIter = ConcreteFieldIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub enum FieldMemberIter<'a> {
    Template(std::slice::Iter<'a, AggregateMemberRecord<FieldSpec>>),
    Concrete(std::slice::Iter<'a, AggregateMemberRecord<ResolvedField>>),
    Ordered(std::slice::Iter<'a, AggregateBodyMemberRecord>),
}

impl<'a> Iterator for FieldMemberIter<'a> {
    type Item = FieldMemberRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Template(fields) => fields.next().map(FieldMemberRef::Template),
            Self::Concrete(fields) => fields.next().map(FieldMemberRef::Concrete),
            Self::Ordered(members) => loop {
                match members.next()? {
                    AggregateBodyMemberRecord::TemplateField(member) => {
                        break Some(FieldMemberRef::Template(member));
                    },
                    AggregateBodyMemberRecord::ConcreteField(member) => {
                        break Some(FieldMemberRef::Concrete(member));
                    },
                    AggregateBodyMemberRecord::Associated { .. } => {},
                }
            },
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Template(fields) => fields.size_hint(),
            Self::Concrete(fields) => fields.size_hint(),
            Self::Ordered(fields) => (0, fields.size_hint().1),
        }
    }
}

impl<'a> FieldMembersRef<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::Template(fields) => fields.len(),
            Self::Concrete(fields) => fields.len(),
            Self::Ordered(fields) => fields
                .iter()
                .filter(|member| {
                    matches!(
                        member,
                        AggregateBodyMemberRecord::TemplateField(_)
                            | AggregateBodyMemberRecord::ConcreteField(_)
                    )
                })
                .count(),
        }
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    pub fn iter(self) -> FieldMemberIter<'a> {
        match self {
            Self::Template(fields) => FieldMemberIter::Template(fields.iter()),
            Self::Concrete(fields) => FieldMemberIter::Concrete(fields.iter()),
            Self::Ordered(fields) => FieldMemberIter::Ordered(fields.members.iter()),
        }
    }

    pub fn get(self, ordinal: usize) -> Option<FieldMemberRef<'a>> {
        match self {
            Self::Template(fields) => fields.members().get(ordinal).map(FieldMemberRef::Template),
            Self::Concrete(fields) => fields.members().get(ordinal).map(FieldMemberRef::Concrete),
            Self::Ordered(_) => self.iter().nth(ordinal),
        }
    }

    pub fn get_by_identity(self, identity: AggregateMemberId) -> Option<FieldMemberRef<'a>> {
        match self {
            Self::Template(fields) => fields
                .get_by_identity(identity)
                .map(FieldMemberRef::Template),
            Self::Concrete(fields) => fields
                .get_by_identity(identity)
                .map(FieldMemberRef::Concrete),
            Self::Ordered(fields) => fields.members.iter().find_map(|member| match member {
                AggregateBodyMemberRecord::TemplateField(member) if member.identity == identity => {
                    Some(FieldMemberRef::Template(member))
                },
                AggregateBodyMemberRecord::ConcreteField(member) if member.identity == identity => {
                    Some(FieldMemberRef::Concrete(member))
                },
                _ => None,
            }),
        }
    }

    pub fn get_by_name(self, name: &str) -> Option<FieldMemberRef<'a>> {
        match self {
            Self::Template(fields) => fields.get(name).map(FieldMemberRef::Template),
            Self::Concrete(fields) => fields.get(name).map(FieldMemberRef::Concrete),
            Self::Ordered(_) => self.iter().find(|member| member.name() == name),
        }
    }
}

impl<'a> FieldMemberRef<'a> {
    pub fn identity(self) -> AggregateMemberId {
        match self {
            Self::Template(record) => record.identity,
            Self::Concrete(record) => record.identity,
        }
    }

    pub fn name(self) -> &'a str {
        match self {
            Self::Template(record) => &record.name,
            Self::Concrete(record) => &record.name,
        }
    }

    pub fn source(self) -> AggregateMemberSourceSite {
        match self {
            Self::Template(record) => record.source.clone(),
            Self::Concrete(record) => record.source.clone(),
        }
    }

    pub fn origin(self) -> AggregateMemberOrigin {
        match self {
            Self::Template(record) => record.origin.clone(),
            Self::Concrete(record) => record.origin.clone(),
        }
    }

    pub fn access(self) -> AggregateMemberAccessPolicy {
        match self {
            Self::Template(record) => record.access,
            Self::Concrete(record) => record.access,
        }
    }

    pub fn notes(self) -> &'a [String] {
        match self {
            Self::Template(record) => &record.notes,
            Self::Concrete(record) => &record.notes,
        }
    }

    /// The field's type at this publication, including unresolved template states.
    pub(crate) fn type_spec(self) -> FieldTypeSpec {
        match self {
            Self::Template(record) => record.payload.ty,
            Self::Concrete(record) => FieldTypeSpec::Known(record.payload.ty),
        }
    }

    pub fn ty(self) -> Option<TypeId> {
        match self.type_spec() {
            FieldTypeSpec::Known(ty) => Some(ty),
            FieldTypeSpec::InferFromDefault(_) | FieldTypeSpec::AwaitingOwner => None,
        }
    }

    pub fn union_tag(self) -> Option<ConstId> {
        match self {
            Self::Template(record) => record.payload.union_tag.constant(),
            Self::Concrete(record) => record.payload.union_tag,
        }
    }

    pub fn default_value(self) -> Option<ConstId> {
        match self {
            Self::Template(record) => match record.payload.initialization {
                FieldInitializationSpec::DeclaredDefault(value) => Some(value),
                FieldInitializationSpec::ImplicitDefault
                | FieldInitializationSpec::ExplicitNoInit
                | FieldInitializationSpec::AwaitingOwner(_)
                | FieldInitializationSpec::PerInstance(_)
                | FieldInitializationSpec::RetainedDefault(_) => None,
            },
            Self::Concrete(record) => match record.payload.initialization {
                FieldInitialization::DeclaredDefault(value) => Some(value),
                FieldInitialization::LoweredAtUse | FieldInitialization::RetainedDefault(_) => None,
                FieldInitialization::ImplicitDefault | FieldInitialization::ExplicitNoInit => None,
            },
        }
    }

    pub fn initialization_pending(self) -> bool {
        matches!(
            self,
            Self::Template(record)
                if matches!(
                    record.payload.initialization,
                    FieldInitializationSpec::PerInstance(_)
                        | FieldInitializationSpec::AwaitingOwner(_)
                )
        )
    }

    pub fn is_implicit_default(self) -> bool {
        match self {
            Self::Template(record) => matches!(
                record.payload.initialization,
                FieldInitializationSpec::ImplicitDefault
            ),
            Self::Concrete(record) => matches!(
                record.payload.initialization,
                FieldInitialization::ImplicitDefault
            ),
        }
    }

    pub fn is_explicit_no_init(self) -> bool {
        match self {
            Self::Template(record) => matches!(
                record.payload.initialization,
                FieldInitializationSpec::ExplicitNoInit
            ),
            Self::Concrete(record) => matches!(
                record.payload.initialization,
                FieldInitialization::ExplicitNoInit
            ),
        }
    }

    pub fn has_declared_default(self) -> bool {
        match self {
            Self::Template(record) => matches!(
                record.payload.initialization,
                FieldInitializationSpec::DeclaredDefault(_)
                    | FieldInitializationSpec::RetainedDefault(_)
            ),
            Self::Concrete(record) => matches!(
                record.payload.initialization,
                FieldInitialization::DeclaredDefault(_)
                    | FieldInitialization::LoweredAtUse
                    | FieldInitialization::RetainedDefault(_)
            ),
        }
    }

    pub fn is_retained_default(self) -> bool {
        matches!(
            self,
            Self::Template(record)
                if matches!(
                    record.payload.initialization,
                    FieldInitializationSpec::RetainedDefault(_)
                )
        ) || matches!(
            self,
            Self::Concrete(record)
                if matches!(
                    record.payload.initialization,
                    FieldInitialization::RetainedDefault(_)
                )
        )
    }

    pub fn layout(self) -> &'a AggregateMemberLayout {
        match self {
            Self::Template(record) => &record.payload.layout,
            Self::Concrete(record) => &record.payload.layout,
        }
    }

    pub fn exposure(self) -> &'a AggregateMemberExposure {
        match self {
            Self::Template(record) => &record.payload.exposure,
            Self::Concrete(record) => &record.payload.exposure,
        }
    }

    pub fn as_template(self) -> Option<&'a AggregateMemberRecord<FieldSpec>> {
        match self {
            Self::Template(record) => Some(record),
            Self::Concrete(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FieldInitialization {
    ImplicitDefault,
    ExplicitNoInit,
    DeclaredDefault(ConstId),
    /// A declared default whose value is lowered at construction sites,
    /// including the reflected initializer, not stored in the type graph.
    LoweredAtUse,
    /// The source occurrence identifies an already-produced default
    /// value. Construction represents that retained value without replay.
    RetainedDefault(AggregateMemberInitializerOccurrence),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateMemberExposure {
    Direct,
    Using { exclusions: BTreeSet<String> },
    As,
    AsUsing { exclusions: BTreeSet<String> },
}

impl AggregateMemberExposure {
    pub fn is_using(&self) -> bool {
        matches!(self, Self::Using { .. } | Self::AsUsing { .. })
    }

    pub fn promotes(&self, name: &str) -> bool {
        match self {
            Self::Using { exclusions } | Self::AsUsing { exclusions } => !exclusions.contains(name),
            Self::Direct | Self::As => false,
        }
    }
}

/// Why a field record or field product cannot be completed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FieldMemberRecordError {
    #[error("aggregate member ordinal {0} exceeds the identity range")]
    IdentityOrdinalOverflow(usize),
    #[error("aggregate field product is pending")]
    PendingMemberProduct,
    #[error("aggregate member {0:?} has no source owner")]
    MissingSource(AggregateMemberId),
    #[error("aggregate member {0:?} has no access policy")]
    MissingAccess(AggregateMemberId),
    #[error("aggregate member {0:?} has inconsistent source, origin, or access metadata")]
    InvalidMetadataPolicy(AggregateMemberId),
    #[error("aggregate member {0:?} has no resolved type")]
    UnresolvedType(AggregateMemberId),
    #[error("aggregate member {0:?} still has a per-instance initializer")]
    PendingInitialization(AggregateMemberId),
    #[error("aggregate member {0:?} has no selected tag value")]
    PendingUnionTag(AggregateMemberId),
}

impl FieldMemberRecordError {
    pub const fn member_identity(&self) -> Option<AggregateMemberId> {
        match self {
            Self::IdentityOrdinalOverflow(_) | Self::PendingMemberProduct => None,
            Self::MissingSource(identity)
            | Self::MissingAccess(identity)
            | Self::InvalidMetadataPolicy(identity)
            | Self::UnresolvedType(identity)
            | Self::PendingUnionTag(identity)
            | Self::PendingInitialization(identity) => Some(*identity),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MemberProductError {
    #[error("aggregate member identity {0:?} is duplicated")]
    DuplicateIdentity(AggregateMemberId),
    #[error("aggregate member {0:?} has no source owner")]
    MissingSource(AggregateMemberId),
    #[error("aggregate member `{name}` has conflicting contributions {first:?} and {second:?}")]
    DuplicateName {
        name: String,
        first: Box<AggregateMemberId>,
        second: Box<AggregateMemberId>,
    },
    #[error("aggregate member {0:?} has inconsistent source, origin, or access metadata")]
    InvalidMetadataPolicy(AggregateMemberId),
}

/// A source-ordered aggregate member product whose identities and metadata are
/// available together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedMembers<P> {
    members: Box<[AggregateMemberRecord<P>]>,
}

impl<P> CompletedMembers<P> {
    pub fn members(&self) -> &[AggregateMemberRecord<P>] {
        &self.members
    }

    pub fn iter(&self) -> std::slice::Iter<'_, AggregateMemberRecord<P>> {
        self.members.iter()
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn get(&self, name: &str) -> Option<&AggregateMemberRecord<P>> {
        self.members.iter().find(|member| member.name == name)
    }

    pub fn get_by_identity(
        &self,
        identity: AggregateMemberId,
    ) -> Option<&AggregateMemberRecord<P>> {
        self.members
            .iter()
            .find(|member| member.identity == identity)
    }

    pub(super) fn payload_mut_by_identity(
        &mut self,
        identity: AggregateMemberId,
    ) -> Option<&mut P> {
        self.members
            .iter_mut()
            .find(|member| member.identity == identity)
            .map(|member| &mut member.payload)
    }

    pub fn try_map_payload<Q, E>(
        &self,
        mut map: impl FnMut(&P) -> Result<Q, E>,
    ) -> Result<CompletedMembers<Q>, E> {
        self.try_map_records(|member| map(&member.payload))
    }

    pub fn try_map_records<Q, E>(
        &self,
        mut map: impl FnMut(&AggregateMemberRecord<P>) -> Result<Q, E>,
    ) -> Result<CompletedMembers<Q>, E> {
        let members = self
            .members
            .iter()
            .map(|member| {
                Ok(AggregateMemberRecord {
                    identity: member.identity,
                    name: member.name.clone(),
                    source: member.source.clone(),
                    origin: member.origin.clone(),
                    access: member.access,
                    notes: member.notes.clone(),
                    payload: map(member)?,
                })
            })
            .collect::<Result<Vec<_>, E>>()?;
        Ok(CompletedMembers {
            members: members.into_boxed_slice(),
        })
    }
}

pub struct MemberProductBuilder<P> {
    members: Vec<AggregateMemberRecord<P>>,
    identities: BTreeSet<AggregateMemberId>,
    names: BTreeMap<String, AggregateMemberId>,
}

impl<P> Default for MemberProductBuilder<P> {
    fn default() -> Self {
        Self {
            members: Vec::new(),
            identities: BTreeSet::new(),
            names: BTreeMap::new(),
        }
    }
}

impl<P> MemberProductBuilder<P> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn push(&mut self, member: AggregateMemberRecord<P>) -> Result<(), MemberProductError> {
        self.push_with_binding(member, true)
    }

    /// Padding still requires a unique identity and valid provenance.
    pub(super) fn push_with_binding(
        &mut self,
        member: AggregateMemberRecord<P>,
        named: bool,
    ) -> Result<(), MemberProductError> {
        if !member_metadata_is_valid(&member) {
            return Err(MemberProductError::InvalidMetadataPolicy(member.identity));
        }
        if !self.identities.insert(member.identity) {
            return Err(MemberProductError::DuplicateIdentity(member.identity));
        }
        if named {
            match self.names.entry(member.name.clone()) {
                std::collections::btree_map::Entry::Occupied(first) => {
                    self.identities.remove(&member.identity);
                    return Err(MemberProductError::DuplicateName {
                        name: member.name,
                        first: Box::new(*first.get()),
                        second: Box::new(member.identity),
                    });
                },
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(member.identity);
                },
            }
        }
        self.members.push(member);
        Ok(())
    }

    pub fn finish(self) -> CompletedMembers<P> {
        CompletedMembers {
            members: self.members.into_boxed_slice(),
        }
    }
}

/// Whether a member product's source membership is available yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberProductPublication<P> {
    Pending,
    Complete(CompletedMembers<P>),
}

impl<P> MemberProductPublication<P> {
    pub fn completed(&self) -> Result<&CompletedMembers<P>, MemberProductUnavailable> {
        match self {
            Self::Pending => Err(MemberProductUnavailable::Pending),
            Self::Complete(members) => Ok(members),
        }
    }

    pub(crate) fn completed_mut(
        &mut self,
    ) -> Result<&mut CompletedMembers<P>, MemberProductUnavailable> {
        match self {
            Self::Pending => Err(MemberProductUnavailable::Pending),
            Self::Complete(members) => Ok(members),
        }
    }
}

impl<'a, P> IntoIterator for &'a CompletedMembers<P> {
    type Item = &'a AggregateMemberRecord<P>;
    type IntoIter = std::slice::Iter<'a, AggregateMemberRecord<P>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub type InterfaceMemberPublication = MemberProductPublication<crate::InterfaceRequirement>;

/// Why a completed-member view could not be acquired from the current aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MemberProductUnavailable {
    #[error("aggregate member product is pending")]
    Pending,
    #[error("aggregate does not carry this member product")]
    WrongKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AssociatedDeclarationLookupError {
    #[error("{0}")]
    Product(MemberProductUnavailable),
    #[error("aggregate member name is ambiguous")]
    AmbiguousName,
}

pub(crate) fn resolve_template_fields(
    fields: TemplateFieldsRef<'_>,
) -> Result<CompletedMembers<ResolvedField>, FieldMemberRecordError> {
    let members = fields
        .iter()
        .cloned()
        .map(resolve_field_record)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompletedMembers {
        members: members.into_boxed_slice(),
    })
}

fn resolve_field_record(
    record: AggregateMemberRecord<FieldSpec>,
) -> Result<AggregateMemberRecord<ResolvedField>, FieldMemberRecordError> {
    let field = record.payload.clone();
    let ty = match field.ty {
        FieldTypeSpec::Known(ty) => ty,
        FieldTypeSpec::InferFromDefault(_) | FieldTypeSpec::AwaitingOwner => {
            return Err(FieldMemberRecordError::UnresolvedType(record.identity));
        },
    };
    let initialization = match field.initialization {
        FieldInitializationSpec::ImplicitDefault => FieldInitialization::ImplicitDefault,
        FieldInitializationSpec::ExplicitNoInit => FieldInitialization::ExplicitNoInit,
        FieldInitializationSpec::DeclaredDefault(value) => {
            FieldInitialization::DeclaredDefault(value)
        },
        FieldInitializationSpec::RetainedDefault(occurrence) => {
            FieldInitialization::RetainedDefault(occurrence)
        },
        FieldInitializationSpec::PerInstance(_) | FieldInitializationSpec::AwaitingOwner(_) => {
            return Err(FieldMemberRecordError::PendingInitialization(
                record.identity,
            ));
        },
    };
    let union_tag = match field.union_tag {
        UnionTagSpec::AwaitingOwner => {
            return Err(FieldMemberRecordError::PendingUnionTag(record.identity));
        },
        tag => tag.constant(),
    };
    Ok(record.map_payload(|_| ResolvedField {
        ty,
        initialization,
        union_tag,
        layout: field.layout,
        exposure: field.exposure,
    }))
}

#[cfg(test)]
mod tests {
    use jai_base::{FileId, ModuleRootFingerprint, SourceRevision, UnitFingerprint, UnitId};

    use super::*;
    use crate::{
        AggregateDef, AggregateKey, AggregateKind, AggregateMemberVisibility,
        SourceDeclarationOwner,
    };

    fn source(occurrence: Option<u32>) -> AggregateMemberSource {
        let owner = jai_base::SourceOwnerIdentity::Instance(UnitId(19));
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            owner.map_instance(|unit| {
                (unit, crate::FileNamespaceId::Standalone {
                    unit,
                    file: FileId(23),
                })
            }),
            FileId(23),
        );
        issued_source(&mut issuer, 41, occurrence)
    }

    fn issued_source(
        issuer: &mut crate::DeclarationIdentityIssuer,
        declaration: u32,
        occurrence: Option<u32>,
    ) -> AggregateMemberSource {
        let logical = issuer.issue().unwrap();
        let occurrence =
            occurrence.map(
                |expression| crate::AggregateMemberInitializerSource::HirExpression {
                    expression,
                    operation: issuer
                        .issue_generation_operation(crate::GenerationOperationOwner::Declaration(
                            logical.clone(),
                        ))
                        .unwrap(),
                },
            );
        AggregateMemberSource {
            logical,
            owner: jai_base::SourceOwnerIdentity::Instance(UnitId(19)),
            file: FileId(23),
            revision: SourceRevision(4),
            declaration: SourceDeclarationOwner(declaration),
            occurrence,
        }
    }

    fn access() -> AggregateMemberAccessPolicy {
        AggregateMemberAccessPolicy::Lexical(AggregateMemberAccess {
            visibility: AggregateMemberVisibility::Module,
            origin: crate::MemberAccessOrigin::Instance {
                physical: UnitFingerprint([17; 32]),
                module_root: ModuleRootFingerprint([29; 32]),
            },
        })
    }

    fn definition() -> AggregateDef {
        let mut store = crate::AggregateStore::new();
        store.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Record_Test".into(),
            source_fingerprint: 31,
        });
        store.get(crate::AggregateId(0)).unwrap().as_ref().clone()
    }

    fn completed<P>(records: Vec<AggregateMemberRecord<P>>) -> CompletedMembers<P> {
        let mut builder = MemberProductBuilder::new();
        for record in records {
            builder.push(record).unwrap();
        }
        builder.finish()
    }

    #[test]
    fn member_shape_does_not_depend_on_the_selected_initializer() {
        let mut before = definition();
        let unit = UnitId(19);
        let file = FileId(23);
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((unit, crate::FileNamespaceId::Standalone {
                unit,
                file,
            })),
            file,
        );
        let logical = issuer.issue().unwrap();
        let original_operation = issuer
            .issue_generation_operation(crate::GenerationOperationOwner::Declaration(
                logical.clone(),
            ))
            .unwrap();
        let replacement_operation = issuer
            .issue_generation_operation(crate::GenerationOperationOwner::Declaration(
                logical.clone(),
            ))
            .unwrap();
        let mut original_source = source(None);
        original_source.logical = logical.clone();
        original_source.occurrence = Some(crate::AggregateMemberInitializerSource::HirExpression {
            expression: 11,
            operation: original_operation,
        });
        let mut replacement_source = original_source.clone();
        replacement_source.occurrence =
            Some(crate::AggregateMemberInitializerSource::HirExpression {
                expression: 18,
                operation: replacement_operation,
            });
        let id = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 8)),
            range: TextRange::new(2, 7),
            ordinal: 0,
        };
        let member = AggregateMemberRecord::authored(
            id,
            "value".into(),
            AggregateMemberSourceSite::Source(original_source),
            access(),
            Vec::new(),
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::RetainedDefault(
                    AggregateMemberInitializerOccurrence::HirExpression(11),
                ),
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        before.set_template_fields(completed(vec![member.clone()]));
        let mut after = before.clone();
        let mut replacement = member;
        replacement.source = AggregateMemberSourceSite::Source(replacement_source);
        replacement.payload.initialization = FieldInitializationSpec::RetainedDefault(
            AggregateMemberInitializerOccurrence::HirExpression(18),
        );
        after.set_template_fields(completed(vec![replacement]));
        assert!(before.same_member_shape(&after));
        let mut replacement = after.template_fields().unwrap().members()[0].clone();
        let AggregateMemberSourceSite::Source(source) = &mut replacement.source else {
            unreachable!()
        };
        let other = issuer.issue().unwrap();
        source.occurrence = Some(crate::AggregateMemberInitializerSource::HirExpression {
            expression: 18,
            operation: issuer
                .issue_generation_operation(crate::GenerationOperationOwner::Declaration(
                    other.clone(),
                ))
                .unwrap(),
        });
        source.logical = other;
        after.set_template_fields(completed(vec![replacement]));
        assert!(!before.same_member_shape(&after));

        let mut replacement = before.template_fields().unwrap().members()[0].clone();
        let AggregateMemberSourceSite::Source(source) = &mut replacement.source else {
            unreachable!()
        };
        let foreign = UnitId(20);
        let foreign_identity = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                foreign,
                crate::FileNamespaceId::Standalone {
                    unit: foreign,
                    file,
                },
            )),
            file,
        )
        .issue()
        .unwrap();
        source.owner = foreign_identity.source_owner();
        after.set_template_fields(completed(vec![replacement]));
        assert!(!before.same_member_shape(&after));
    }

    #[test]
    fn field_record_encoder_and_adapter_preserve_member_semantics() {
        let mut definition = definition();
        let mut members = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                UnitId(19),
                crate::FileNamespaceId::Standalone {
                    unit: UnitId(19),
                    file: FileId(23),
                },
            )),
            FileId(23),
        );
        let template = jai_base::TemplateSourceOwnerIssuer.issue(UnitFingerprint([13; 32]));
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Template(template),
            FileId(23),
        );
        let root = issuer.issue_source_identity().unwrap();
        let insertion = issuer
            .issue_generation_operation(crate::GenerationOperationOwner::Source(root))
            .unwrap();
        let aggregate_source = AggregateSourceId::new(31, TextRange::new(0, 80));
        let authored = AggregateMemberId {
            source: aggregate_source,
            range: TextRange::new(10, 26),
            ordinal: 8,
        };
        let upstream = AggregateMemberId {
            source: AggregateSourceId::new(37, TextRange::new(0, 30)),
            range: TextRange::new(8, 14),
            ordinal: 2,
        };
        let occurrence = AggregateCompositionOccurrence {
            source: aggregate_source,
            owner: issued_source(&mut members, 40, None),
            range: TextRange::new(40, 51),
            ordinal: 3,
        };
        let inferred = AggregateMemberId {
            source: aggregate_source,
            range: TextRange::new(55, 74),
            ordinal: 14,
        };
        let mut exclusions = BTreeSet::new();
        exclusions.insert("hidden".into());
        let records = vec![
            AggregateMemberRecord {
                identity: authored,
                name: "base".into(),
                source: AggregateMemberSourceSite::Source(issued_source(
                    &mut members,
                    41,
                    Some(11),
                )),
                origin: AggregateMemberOrigin::Composed {
                    source_member: upstream,
                    occurrence: Box::new(occurrence),
                },
                access: access(),
                notes: vec!["#align 16".into()],
                payload: FieldSpec {
                    ty: FieldTypeSpec::Known(TypeId(5)),
                    initialization: FieldInitializationSpec::DeclaredDefault(ConstId::Interned(7)),
                    union_tag: Some(ConstId::Interned(13)).into(),
                    layout: AggregateMemberLayout {
                        alignment: Some(16),
                        placement: crate::AggregateMemberPlacement::Authored(
                            crate::SourceAggregateLayout {
                                range: authored.range,
                                value_range: None,
                                anchor: Some(crate::SourceAggregateMemberPath {
                                    owner: None,
                                    members: vec!["anchor".into()],
                                }),
                                anchor_declaration: None,
                                overlay: true,
                            },
                        ),
                    },
                    exposure: AggregateMemberExposure::AsUsing {
                        exclusions: exclusions.clone(),
                    },
                },
            },
            AggregateMemberRecord::insert_generated(
                inferred,
                "value".into(),
                AggregateMemberSourceSite::Source(issued_source(&mut members, 42, Some(18))),
                AggregateInsertionOrigin::Operation {
                    operation: insertion.clone(),
                    fingerprint: 43,
                    range: TextRange::new(40, 51),
                },
                upstream,
                access(),
                vec!["generated note".into()],
                FieldSpec {
                    ty: FieldTypeSpec::InferFromDefault(
                        AggregateMemberInitializerOccurrence::HirExpression(18),
                    ),
                    initialization: FieldInitializationSpec::PerInstance(
                        AggregateMemberInitializerOccurrence::HirExpression(18),
                    ),
                    union_tag: None.into(),
                    layout: AggregateMemberLayout {
                        alignment: None,
                        placement: crate::AggregateMemberPlacement::Absent,
                    },
                    exposure: AggregateMemberExposure::Using { exclusions },
                },
            ),
        ];

        definition.set_template_fields(completed(records.clone()));
        assert_eq!(definition.template_fields().unwrap().members(), records);
        let remapped = records[0].clone().map_payload(|field| field.ty);
        assert_eq!(remapped.identity, authored);
        assert_eq!(remapped.source, records[0].source);
        assert_eq!(remapped.origin, records[0].origin);
        assert_eq!(remapped.access, records[0].access);
        assert_eq!(remapped.notes, records[0].notes);
        let generated = records[1].clone().map_payload(|field| field.ty);
        let AggregateMemberOrigin::InsertGenerated { insert, .. } = generated.origin else {
            panic!("field adaptation lost generated insertion provenance");
        };
        assert_eq!(insert.operation(), Some(&insertion));
        assert_eq!(definition.template_fields().unwrap().len(), 2);
        assert_eq!(
            resolve_template_fields(definition.template_fields().unwrap()).unwrap_err(),
            FieldMemberRecordError::UnresolvedType(inferred)
        );
    }

    #[test]
    fn field_product_rejects_token_members_with_a_different_owner() {
        let source_id = AggregateSourceId::new(31, TextRange::new(0, 80));
        let other_source = AggregateSourceId::new(41, TextRange::new(0, 40));
        let identity = AggregateMemberId {
            source: source_id,
            range: TextRange::new(10, 20),
            ordinal: 5,
        };
        let record = AggregateMemberRecord::authored(
            identity,
            "field".into(),
            AggregateMemberSourceSite::TokenSource {
                owner: other_source,
                file: None,
            },
            access(),
            Vec::new(),
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::ImplicitDefault,
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        let mut builder = MemberProductBuilder::new();
        assert_eq!(
            builder.push(record),
            Err(MemberProductError::InvalidMetadataPolicy(identity))
        );
    }

    #[test]
    fn token_field_records_keep_source_owner_and_lexical_access() {
        let mut definition = definition();
        let source_id = AggregateSourceId::new(31, TextRange::new(0, 80));
        let identity = AggregateMemberId {
            source: source_id,
            range: TextRange::new(10, 20),
            ordinal: 0,
        };
        let record = AggregateMemberRecord::authored(
            identity,
            "field".into(),
            AggregateMemberSourceSite::TokenSource {
                owner: source_id,
                file: None,
            },
            access(),
            vec!["@note".into()],
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::ImplicitDefault,
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        definition.set_template_fields(completed(vec![record.clone()]));
        assert_eq!(definition.template_fields().unwrap().members(), [record]);
    }

    #[test]
    fn rebasing_destination_keeps_token_owner_and_upstream_generated_identity_coherent() {
        let mut definition = definition();
        let previous_source = AggregateSourceId::new(31, TextRange::new(0, 80));
        let next_source = AggregateSourceId::new(41, TextRange::new(0, 90));
        let token_identity = AggregateMemberId {
            source: previous_source,
            range: TextRange::new(10, 20),
            ordinal: 0,
        };
        let token = AggregateMemberRecord::authored(
            token_identity,
            "token".into(),
            AggregateMemberSourceSite::TokenSource {
                owner: previous_source,
                file: Some(jai_base::FileId(23)),
            },
            access(),
            Vec::new(),
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::ImplicitDefault,
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        let generated_identity = AggregateMemberId {
            source: AggregateSourceId::new(51, TextRange::new(3, 19)),
            range: TextRange::new(7, 15),
            ordinal: 4,
        };
        let insertion = super::AggregateInsertionOrigin::TokenSource(AggregateSourceId::new(
            61,
            TextRange::new(30, 45),
        ));
        let generated = AggregateMemberRecord::insert_generated(
            AggregateMemberId {
                source: previous_source,
                range: TextRange::new(30, 45),
                ordinal: 1,
            },
            "generated".into(),
            AggregateMemberSourceSite::Source(source(Some(18))),
            insertion.clone(),
            generated_identity,
            access(),
            Vec::new(),
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(6)),
                initialization: FieldInitializationSpec::ImplicitDefault,
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        definition.set_template_fields(completed(vec![token, generated]));

        crate::AggregateStore::rebase_definition_source(&mut definition, next_source);

        let fields = definition.template_fields().unwrap();
        assert_eq!(fields.members()[0].identity.source, next_source);
        assert_eq!(
            fields.members()[0].source,
            AggregateMemberSourceSite::TokenSource {
                owner: next_source,
                file: Some(jai_base::FileId(23)),
            }
        );
        assert_eq!(fields.members()[1].identity.source, next_source);
        assert_eq!(
            fields.members()[1].origin,
            AggregateMemberOrigin::InsertGenerated {
                insert: insertion,
                generated: generated_identity,
            }
        );
        assert_eq!(
            fields.members()[1].source,
            AggregateMemberSourceSite::Source(source(Some(18)))
        );
    }

    #[test]
    fn completed_field_records_keep_resolved_default_and_exposure() {
        let mut definition = definition();
        let identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(10, 26),
            ordinal: 88,
        };
        let exclusions = BTreeSet::from(["hidden".into()]);
        let record = AggregateMemberRecord::authored(
            identity,
            "base".into(),
            AggregateMemberSourceSite::Source(source(Some(11))),
            access(),
            vec!["#align 16".into()],
            ResolvedField {
                ty: TypeId(5),
                initialization: FieldInitialization::DeclaredDefault(ConstId::Interned(7)),
                union_tag: Some(ConstId::Interned(13)),
                layout: AggregateMemberLayout {
                    alignment: Some(16),
                    placement: crate::AggregateMemberPlacement::ResolvedSource {
                        authored: crate::SourceAggregateLayout {
                            range: identity.range,
                            value_range: None,
                            anchor: Some(crate::SourceAggregateMemberPath {
                                owner: None,
                                members: vec!["anchor".into()],
                            }),
                            anchor_declaration: None,
                            overlay: true,
                        },
                        path: crate::AggregateMemberPath::direct(0),
                    },
                },
                exposure: AggregateMemberExposure::AsUsing { exclusions },
            },
        );
        definition.set_resolved_fields(completed(vec![record.clone()]));
        assert_eq!(definition.resolved_fields().unwrap().members(), vec![
            record
        ]);
    }

    #[test]
    fn per_instance_default_is_not_a_concrete_field() {
        let mut definition = definition();
        let identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(10, 26),
            ordinal: 88,
        };
        let record = AggregateMemberRecord::authored(
            identity,
            "value".into(),
            AggregateMemberSourceSite::Source(source(Some(11))),
            access(),
            Vec::new(),
            FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::PerInstance(
                    AggregateMemberInitializerOccurrence::HirExpression(11),
                ),
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            },
        );
        definition.set_template_fields(completed(vec![record]));
        assert!(matches!(
            definition.template_fields().unwrap().members()[0]
                .payload
                .initialization,
            FieldInitializationSpec::PerInstance(
                AggregateMemberInitializerOccurrence::HirExpression(11)
            )
        ));
        assert_eq!(
            resolve_template_fields(definition.template_fields().unwrap()).unwrap_err(),
            FieldMemberRecordError::PendingInitialization(identity)
        );
    }

    #[test]
    fn compiler_owned_fields_round_trip_only_with_explicit_owner_policy() {
        let mut definition = definition();
        let identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(0, 0),
            ordinal: 91,
        };
        let record =
            AggregateMemberRecord::compiler_owned(identity, "synthetic".into(), FieldSpec {
                ty: FieldTypeSpec::Known(TypeId(5)),
                initialization: FieldInitializationSpec::DeclaredDefault(ConstId::Interned(9)),
                union_tag: None.into(),
                layout: AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: AggregateMemberExposure::Direct,
            });
        definition.set_template_fields(completed(vec![record.clone()]));
        assert_eq!(definition.template_fields().unwrap().members().to_vec(), [
            record
        ]);
        assert_eq!(
            definition.template_fields().unwrap().members()[0].access,
            AggregateMemberAccessPolicy::CompilerOwned
        );
    }

    #[test]
    fn associated_member_products_preserve_order_identity_and_owner_metadata() {
        let mut definition = definition();
        let mut issuer = crate::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                UnitId(19),
                crate::FileNamespaceId::Standalone {
                    unit: UnitId(19),
                    file: FileId(23),
                },
            )),
            FileId(23),
        );
        let first = issuer.issue().unwrap();
        let second = issuer.issue().unwrap();
        let mut first_source = source(None);
        first_source.logical = first.clone();
        first_source.occurrence = Some(crate::AggregateMemberInitializerSource::HirExpression {
            expression: 3,
            operation: issuer
                .issue_generation_operation(crate::GenerationOperationOwner::Declaration(first))
                .unwrap(),
        });
        let mut second_source = source(None);
        second_source.logical = second.clone();
        second_source.declaration = SourceDeclarationOwner(42);
        second_source.occurrence = Some(crate::AggregateMemberInitializerSource::HirExpression {
            expression: 8,
            operation: issuer
                .issue_generation_operation(crate::GenerationOperationOwner::Declaration(second))
                .unwrap(),
        });
        let first_identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(10, 18),
            ordinal: 0,
        };
        let second_identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(22, 31),
            ordinal: 1,
        };
        let mut declarations = MemberProductBuilder::new();
        declarations
            .push(AggregateMemberRecord::authored(
                first_identity,
                "First".into(),
                AggregateMemberSourceSite::Source(first_source),
                access(),
                vec!["first note".into()],
                crate::AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(TypeId(5)),
                    value: crate::AggregateDeclarationValue::Constant(ConstId::Interned(7)),
                },
            ))
            .unwrap();
        declarations
            .push(AggregateMemberRecord::authored(
                second_identity,
                "Second".into(),
                AggregateMemberSourceSite::Source(second_source.clone()),
                access(),
                vec!["second note".into()],
                crate::AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(TypeId(9)),
                    value: crate::AggregateDeclarationValue::OwnedConstant,
                },
            ))
            .unwrap();
        definition.set_associated_declarations(declarations.finish());

        let declarations = definition.associated_declarations().unwrap();
        assert_eq!(
            declarations
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["First", "Second"]
        );
        let second = declarations.get_by_identity(second_identity).unwrap();
        assert_eq!(
            second.source,
            AggregateMemberSourceSite::Source(second_source)
        );
        assert_eq!(second.origin, AggregateMemberOrigin::Authored);
        assert_eq!(second.access, access());
        assert_eq!(second.notes, vec!["second note".to_owned()]);
        assert_eq!(
            second.payload.value,
            crate::AggregateDeclarationValue::OwnedConstant
        );

        let mapped = declarations
            .try_map_payload(|declaration| Ok::<_, ()>(declaration.ty))
            .unwrap();
        let mapped_second = mapped.get_by_identity(second_identity).unwrap();
        assert_eq!(mapped_second.source, second.source);
        assert_eq!(mapped_second.origin, second.origin);
        assert_eq!(mapped_second.access, second.access);
        assert_eq!(mapped_second.notes, second.notes);
        assert_eq!(
            mapped_second.payload,
            crate::AggregateDeclarationType::Final(TypeId(9))
        );
    }

    #[test]
    fn canonical_body_product_retains_overloads_and_reports_ambiguous_names() {
        let mut definition = definition();
        let first = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(8, 25),
            ordinal: 0,
        };
        let second = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(30, 48),
            ordinal: 1,
        };
        let associated = |identity, ty, kind| AggregateBodyMemberRecord::Associated {
            record: AggregateMemberRecord::compiler_owned(
                identity,
                "run".into(),
                crate::AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(ty),
                    value: crate::AggregateDeclarationValue::Constant(ConstId::Interned(1)),
                },
            ),
            kind,
        };
        let procedure = |identity, ty| {
            associated(identity, ty, AssociatedDeclarationKind::Procedure {
                token_header: None,
            })
        };
        let mut body = AggregateBodyMemberBuilder::default();
        body.push(4, procedure(first, TypeId(5))).unwrap();
        body.push(9, procedure(second, TypeId(6))).unwrap();
        definition.set_body_members(body.finish().unwrap());

        let body = definition.body_members().unwrap();
        assert_eq!(body.members().len(), 2);
        assert_eq!(body.members()[0].identity(), first);
        assert_eq!(body.members()[1].identity(), second);
        assert_eq!(
            definition.associated_declaration_record_named("run"),
            Err(AssociatedDeclarationLookupError::AmbiguousName)
        );
        assert_eq!(
            definition
                .associated_declaration_record(first)
                .unwrap()
                .unwrap()
                .identity,
            first
        );
        assert_eq!(
            definition
                .associated_declaration_record(second)
                .unwrap()
                .unwrap()
                .identity,
            second
        );

        let mut conflicting = AggregateBodyMemberBuilder::default();
        conflicting
            .push(
                4,
                associated(first, TypeId(5), AssociatedDeclarationKind::NonProcedure),
            )
            .unwrap();
        assert!(matches!(
            conflicting.push(9, procedure(second, TypeId(6))),
            Err(MemberProductError::DuplicateName { .. })
        ));
    }

    #[test]
    fn canonical_body_product_rejects_associated_members_with_invalid_access() {
        let identity = AggregateMemberId {
            source: AggregateSourceId::new(31, TextRange::new(0, 80)),
            range: TextRange::new(8, 25),
            ordinal: 0,
        };
        let mut record = AggregateMemberRecord::compiler_owned(
            identity,
            "run".into(),
            crate::AggregateDeclaration {
                ty: crate::AggregateDeclarationType::Final(TypeId(5)),
                value: crate::AggregateDeclarationValue::NonConstant,
            },
        );
        let mut body = AggregateBodyMemberBuilder::default();
        record.access = access();
        let kind = AssociatedDeclarationKind::Procedure { token_header: None };
        assert_eq!(
            body.push(4, AggregateBodyMemberRecord::Associated {
                record: record.clone(),
                kind
            }),
            Err(MemberProductError::InvalidMetadataPolicy(identity))
        );
        record.access = AggregateMemberAccessPolicy::CompilerOwned;
        body.push(4, AggregateBodyMemberRecord::Associated { record, kind })
            .unwrap();
    }

    #[test]
    fn pending_associated_and_interface_products_do_not_look_empty() {
        let definition = definition();
        assert_eq!(
            definition.associated_declarations().unwrap_err(),
            MemberProductUnavailable::Pending
        );
        assert_eq!(
            definition.interface_requirements().unwrap_err(),
            MemberProductUnavailable::Pending
        );
    }
}
