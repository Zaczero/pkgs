mod associated_member;
use std::collections::{BTreeMap, BTreeSet};

pub use associated_member::{
    AssociatedTypeMemberLookup, AssociatedTypeMemberNotTypeCause,
    AssociatedTypeMemberUnresolvedCause,
};
pub(crate) use associated_member::{lookup_associated_declaration, lookup_associated_type_member};
use jai_base::{FileId, SourceRevision, TextRange, UnitFingerprint, UnitId};

use crate::{
    AggregateKind, ConstId, ConstantValue, SemanticFingerprint, Type, TypeId, TypeInterner,
};

mod constructors;
mod context;
use context::AggregateInstanceMetadata;
mod enum_sequence;
mod enum_values;
mod instance_identity;
pub use instance_identity::CanonicalAggregateDefaultInputs;
mod insertion;
pub use insertion::AggregateInsertionOrigin;
mod instantiation;
mod member_path;
mod members;
mod store;
mod union_tag;

pub use context::{
    AggregateConstructionContext, AggregateEnclosingContext, AggregateInstanceError,
    CapturedAggregateContext, CapturedAggregateOwner, CapturedProcedureIdentity,
};
pub use enum_sequence::EnumValueSequence;
pub use enum_values::{CompletedEnumMembers, EnumMemberBuilder, EnumMemberPublication};
pub(crate) use instantiation::{
    AggregateFinalizationCommit, AggregateFinalizationInputs, InstanceHelperRecords,
    PreparedAggregateDefinition, SelectedAggregateRecord,
};
pub use instantiation::{
    AggregateFinalizationInputReason, AggregateFinalizationInputRefusal,
    AggregateFinalizationReceipt, AggregateInstanceBuilder, AggregateInstanceReservation,
    AggregateNominalRequest, AggregateProducerIdentity, AggregateProducerSelection, NominalReceipt,
};
pub use member_path::{
    AggregateMemberPath, AggregateMemberPathError, InlineAggregateStorage, InlineStoragePath,
    MemberAccessOrigin, MemberPath, MemberPathRecords, MemberPathSearch, MemberSelectionError,
    MemberStep, PendingSelectedField, SourceAggregateMemberPath,
};
pub use members::{
    AggregateBodyMemberBuilder, AggregateBodyMemberPublication, AggregateBodyMemberRecord,
    AggregateBodyMembers, AggregateCompositionOccurrence, AggregateEnumMember,
    AggregateMemberAccessPolicy, AggregateMemberExposure, AggregateMemberOrigin,
    AggregateMemberRecord, AggregateMemberSourceSite, AssociatedDeclarationKind,
    AssociatedDeclarationLookupError, AssociatedMemberLookupError, AssociatedMembersRef,
    CompletedMembers, EnumValue, FieldInitialization, FieldInitializationSpec, FieldMemberIter,
    FieldMemberRecordError, FieldMemberRef, FieldMembersRef, FieldSpec, FieldTypeSpec,
    InterfaceMemberPublication, MemberProductBuilder, MemberProductError, MemberProductPublication,
    MemberProductUnavailable, ResolvedField, ResolvedFieldsRef, SourceInitializationField,
    TemplateFieldsRef, UnionTagSpec,
};
pub use store::{AggregateStore, AggregateStoreCounters};
pub use union_tag::{
    UnionTag, UnionTagMemberBinding, aggregate_types_are_same,
    aggregate_types_are_same_with_records, bind_union_tag_member, union_tag_enum_values_pending,
    union_tag_enum_values_pending_with_records, union_tag_member_value_binding,
    union_tag_member_value_binding_with_records,
};
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateSourceId {
    pub fingerprint: u64,
    pub range: TextRange,
    /// Stable declaration identity. The source range remains diagnostic
    /// metadata and is not sufficient identity because unrelated edits move it.
    pub identity: crate::NominalDefinitionIdentity,
}

impl AggregateSourceId {
    pub(crate) fn matches_instance(self, key: AggregateInstanceKey) -> bool {
        matches!(self.identity, crate::NominalDefinitionIdentity::Instantiation { naming, .. } if naming == key)
    }

    pub fn revision_fingerprint(source: &[u8]) -> u64 {
        jai_base::fnv1a(source)
    }

    /// Fingerprint physical-source records from their owning unit.
    pub fn owner_fingerprint(owner: UnitFingerprint) -> u64 {
        u64::from_le_bytes(owner.0[..8].try_into().expect("unit fingerprint prefix")).max(1)
    }

    pub fn new(fingerprint: u64, range: TextRange) -> Self {
        Self {
            fingerprint,
            range,
            identity: crate::NominalDefinitionIdentity::fresh_private(),
        }
    }

    pub fn with_identity(
        fingerprint: u64,
        range: TextRange,
        identity: crate::NominalDefinitionIdentity,
    ) -> Self {
        Self {
            fingerprint,
            range,
            identity,
        }
    }

    pub fn compiler_abi(
        fingerprint: u64,
        range: TextRange,
        kind: super::AggregateKind,
        name: &str,
    ) -> Self {
        Self::with_identity(
            fingerprint,
            range,
            crate::NominalDefinitionIdentity::CompilerAbi {
                kind,
                name: jai_base::Symbol::intern(name),
            },
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateMemberId {
    pub source: AggregateSourceId,
    pub range: TextRange,
    pub ordinal: u32,
}

/// Source-expression occurrence for a member initializer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateMemberInitializerOccurrence {
    /// The `u32` selects an expression in the defining HIR.
    HirExpression(u32),
    /// Token-only source has no HIR expression identity; retain its exact range.
    TokenRange(TextRange),
}

/// An initializer selection and the issuer proof for its HIR operation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateMemberInitializerSource {
    /// A selected initializer in the source HIR and its issued operation.
    HirExpression {
        /// Expression row within the selected source allocation.
        expression: u32,
        /// Operation identity that survives authorized source continuations.
        operation: crate::GenerationOperationIdentity,
    },
    /// A source that has an initializer range but no HIR expression.
    TokenRange(TextRange),
}

impl AggregateMemberInitializerSource {
    /// Project the selector used by a field recipe within its source allocation.
    pub fn occurrence(&self) -> AggregateMemberInitializerOccurrence {
        match self {
            Self::HirExpression { expression, .. } => {
                AggregateMemberInitializerOccurrence::HirExpression(*expression)
            },
            Self::TokenRange(range) => AggregateMemberInitializerOccurrence::TokenRange(*range),
        }
    }
}

/// An issued HIR member identity and its original, allocation-local selectors.
///
/// `logical` is the declaration authority across source projections. The
/// physical declaration and initializer rows may only be interpreted in their
/// retained original HIR allocation; neither is a successor identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateMemberSource {
    /// The issuer-selected declaration, independent of its physical row.
    pub logical: crate::LogicalDeclarationIdentity,
    pub owner: jai_base::SourceOwnerIdentity<UnitId>,
    pub file: FileId,
    pub revision: SourceRevision,
    /// Declaration selector in the original source allocation.
    pub declaration: crate::SourceDeclarationOwner,
    /// Original initializer occurrence, distinct from declaration identity.
    pub occurrence: Option<AggregateMemberInitializerSource>,
}

impl AggregateMemberSource {
    /// Whether these selectors name the same issued declaration in one source.
    ///
    /// This does not authenticate the selected aggregate, bindings, or
    /// initializer; those remain the responsibility of the owning selection.
    pub fn same_declaration(&self, other: &Self) -> bool {
        self.logical == other.logical && self.owner == other.owner && self.file == other.file
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AggregateKey {
    pub kind: super::AggregateKind,
    pub qualified_name: String,
    pub source_fingerprint: u64,
}

/// Lookup projection for one canonical constructor or concrete aggregate. Captured templates
/// use the owner-issued logical definition; exact retained construction inputs
/// are checked separately before reusing a product.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AggregateInstanceKey {
    pub template: SemanticFingerprint,
    pub substitution: SemanticFingerprint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateInstanceState {
    /// An admitted enclosing context with the template's own binders still unbound.
    /// This nominal has no concrete member/default production in progress.
    Constructor(AggregateInstanceKey),
    Constructing(AggregateInstanceKey),
    Finalized(AggregateInstanceKey),
    Failed(AggregateInstanceKey),
}

impl AggregateInstanceState {
    /// The index projection of this nominal, independent of member readiness.
    pub fn key(self) -> AggregateInstanceKey {
        match self {
            Self::Constructor(key)
            | Self::Constructing(key)
            | Self::Finalized(key)
            | Self::Failed(key) => key,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenericParameterId(pub [u8; 32]);

/// One structural step in the type tree that owns a generic parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GenericPathStep {
    Index(u32),
    Constraint,
    Return(u32),
    AggregateParameter(u32),
}

impl GenericPathStep {
    /// Append this structural type path step to an enclosing identity record.
    pub fn append_identity(self, identity: &mut Vec<u8>) {
        match self {
            Self::Index(index) => {
                identity.push(0);
                identity.extend_from_slice(&index.to_le_bytes());
            },
            Self::Constraint => identity.push(1),
            Self::Return(index) => {
                identity.push(2);
                identity.extend_from_slice(&index.to_le_bytes());
            },
            Self::AggregateParameter(index) => {
                identity.push(3);
                identity.extend_from_slice(&index.to_le_bytes());
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GenericBinderSite {
    Named(u32),
    ImplicitAggregate(u32),
    AggregateParameter(u32),
}

pub type GenericBinderIdentities =
    BTreeMap<(Vec<GenericPathStep>, GenericBinderSite), GenericParameterId>;

/// Authored source formal that owns an implicit aggregate binder.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ImplicitAggregateParameterOccurrence {
    pub parameter_index: u32,
}

/// The syntax that owns a generic parameter. Implicit aggregate binders use
/// the aggregate's source name for diagnostics, but their identity is carried
/// by their occurrence or HIR-issued aggregate slot rather than that name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GenericParameterOrigin {
    /// A source-authored aggregate argument or named procedure binder.
    Named,
    /// A generic reference synthesized into an aggregate template without an
    /// authored formal whose type can infer it.
    ImplicitAggregateGeneric,
    /// An implicit binder inferred from its owning authored aggregate parameter.
    ImplicitAggregate {
        occurrence: ImplicitAggregateParameterOccurrence,
    },
}

impl GenericParameterOrigin {
    pub const fn is_authored_aggregate_input(self) -> bool {
        matches!(self, Self::Named)
    }
}

/// Canonical definition-owned binder identity, internal to the compiler.
pub fn generic_parameter_identity(
    owner: [u8; 32],
    path: &[GenericPathStep],
    index: usize,
    _name: &str,
) -> GenericParameterId {
    let mut identity = Vec::with_capacity(96);
    identity.extend_from_slice(b"jai-semantic-generic-parameter-v1\0");
    identity.extend_from_slice(&owner);
    identity.extend_from_slice(&(path.len() as u64).to_le_bytes());
    for component in path {
        component.append_identity(&mut identity);
    }
    identity.extend_from_slice(&(index as u64).to_le_bytes());
    GenericParameterId(*blake3::hash(&identity).as_bytes())
}

/// Identity for an implicit aggregate binder, namespaced by its owning
/// declaration and formal slot.
pub fn implicit_aggregate_generic_parameter_identity(
    owner: [u8; 32],
    path: &[GenericPathStep],
    occurrence: ImplicitAggregateParameterOccurrence,
) -> GenericParameterId {
    let mut identity = Vec::with_capacity(96);
    identity.extend_from_slice(b"jai-semantic-implicit-aggregate-parameter-v1\0");
    identity.extend_from_slice(&owner);
    identity.extend_from_slice(&(path.len() as u64).to_le_bytes());
    for component in path {
        component.append_identity(&mut identity);
    }
    identity.extend_from_slice(&occurrence.parameter_index.to_le_bytes());
    GenericParameterId(*blake3::hash(&identity).as_bytes())
}

pub fn aggregate_parameter_identity(owner: [u8; 32], ordinal: usize) -> GenericParameterId {
    generic_parameter_identity(
        owner,
        &[GenericPathStep::AggregateParameter(ordinal as u32)],
        ordinal,
        "",
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TypedConstant {
    pub ty: TypeId,
    pub value: ConstId,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum GenericParameterDefault {
    Absent,
    Pending,
    Value(TypedConstant),
    NormalizedValue(crate::NormalizedSubstitutionValue),
}

/// The relation a polymorphic type constraint applies to its resolved type.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum GenericRestriction {
    /// Same aggregate template or an aggregate reached through
    /// transitive by-value `using`; `#as` does not change the relation.
    Subtype {
        name: String,
    },
    Interface {
        name: String,
    },
    /// An anonymous struct type in a generic restriction is a
    /// structural shape and admits only struct actuals.
    AnonymousStruct {
        name: String,
    },
    /// Membership is exact `TypeId` identity; a distinct type
    /// matches only when that distinct type itself appears in the set.
    TypeSet {
        name: String,
        types: Vec<TypeId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResolvedGenericRestriction {
    pub ty: TypeId,
    pub restriction: GenericRestriction,
}

impl GenericParameterDefault {
    pub fn resolved(&self) -> Option<TypedConstant> {
        match self {
            Self::Value(value) => Some(*value),
            Self::NormalizedValue(value) => match value.representation() {
                crate::SubstitutionRepresentation::Constant(constant) => Some(TypedConstant {
                    ty: value.identity().ty,
                    value: constant,
                }),
                _ => None,
            },
            Self::Absent | Self::Pending => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GenericParameter {
    pub name: String,
    pub origin: GenericParameterOrigin,
    pub ty: Option<TypeId>,
    /// Relation mode for `ty`; TypeSet retains its members because the array
    /// type alone does not encode which type values it contains.
    pub restriction: Option<GenericRestriction>,
    pub compile_time: bool,
    pub identity: Option<GenericParameterId>,
    pub default: GenericParameterDefault,
}

impl GenericParameter {
    /// Visit the declared inputs of this binder, without evaluating a default.
    pub(crate) fn visit_value_inputs(&self, mut visit: impl FnMut(crate::ConstantReference)) {
        use crate::ConstantReference;
        if let Some(ty) = self.ty {
            visit(ConstantReference::Type(ty));
        }
        if let Some(GenericRestriction::TypeSet { types, .. }) = &self.restriction {
            for &ty in types {
                visit(ConstantReference::Type(ty));
            }
        }
        match &self.default {
            GenericParameterDefault::Value(value) => {
                visit(ConstantReference::Type(value.ty));
                visit(ConstantReference::Constant(value.value));
            },
            GenericParameterDefault::NormalizedValue(value) => {
                for ty in value.local_types() {
                    visit(ConstantReference::Type(ty));
                }
                if let Some(constant) = value.constant() {
                    visit(ConstantReference::Constant(constant));
                }
            },
            GenericParameterDefault::Absent | GenericParameterDefault::Pending => {},
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateArgument {
    Type(TypeId),
    /// A declaration-relative `..Type` argument. Its arity is known, but
    /// its elements may still refer to enclosing binders. This is one
    /// formal, not a series of Type arguments or a selected array value.
    TypePack(Box<[TypeId]>),
    Value(crate::NormalizedSubstitutionValue),
    /// Source preparation has not supplied a normalized value input yet.
    /// This form cannot create an aggregate substitution or instance identity.
    Constant(ConstantValue),
    Unfilled {
        identity: GenericParameterId,
        ordinal: u32,
    },
}

impl AggregateArgument {
    /// Direct type edges in source order, including a normalized value's
    /// local type records. Constant payloads have their own reference walk.
    pub fn local_types(&self) -> impl Iterator<Item = TypeId> + '_ {
        let (types, value): (&[TypeId], _) = match self {
            Self::Type(ty) => (std::slice::from_ref(ty), None),
            Self::TypePack(elements) => (elements, None),
            Self::Value(value) => (&[], Some(value)),
            Self::Constant(_) | Self::Unfilled { .. } => (&[], None),
        };
        types.iter().copied().chain(
            value
                .into_iter()
                .flat_map(crate::NormalizedSubstitutionValue::local_types),
        )
    }

    /// Whether this argument remains symbolic after this application selected its inputs.
    pub fn retains_binder(&self, dependent_type: impl FnMut(TypeId) -> bool) -> bool {
        matches!(self, Self::Unfilled { .. }) || self.local_types().any(dependent_type)
    }

    /// Type-valued inputs denote the same instance whether admitted as a
    /// type binder or a normalized Type value. Keep their source values on
    /// the application; use this projection for the concrete type identity.
    pub fn into_type_identity(self) -> Self {
        self.denoted_type().map_or(self, Self::Type)
    }

    /// The type denoted by this formal, independent of how its argument was admitted.
    pub fn denoted_type(&self) -> Option<TypeId> {
        match self {
            Self::Type(ty) => Some(*ty),
            Self::Value(value) => match value.representation() {
                crate::SubstitutionRepresentation::Type(ty) => Some(ty),
                _ => None,
            },
            Self::TypePack(_) | Self::Unfilled { .. } | Self::Constant(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateConstantField<'a> {
    Member(FieldMemberRef<'a>),
    UnionTag(&'a UnionTag),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AggregateConstantFieldError {
    #[error("aggregate field product is unavailable: {0}")]
    MemberProduct(MemberProductUnavailable),
    #[error("aggregate `{aggregate}` has no direct member `{name}`")]
    UnknownMember { aggregate: String, name: String },
    #[error("aggregate `{aggregate}` initializes member `{name}` more than once")]
    DuplicateMember { aggregate: String, name: String },
    #[error("aggregate `{aggregate}` has too many positional fields")]
    TooManyPositional { aggregate: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateMemberVisibility {
    Private,
    File,
    Module,
    Export,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AggregateMemberAccess {
    pub visibility: AggregateMemberVisibility,
    pub origin: MemberAccessOrigin,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AggregateDeclaration {
    pub ty: AggregateDeclarationType,
    pub value: AggregateDeclarationValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateDeclarationType {
    Final(TypeId),
    Owned,
}

impl AggregateDeclarationType {
    pub fn final_type(self) -> Option<TypeId> {
        match self {
            Self::Final(ty) => Some(ty),
            Self::Owned => None,
        }
    }
}

/// Value state for a declaration in an aggregate's type namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateDeclarationValue {
    /// No constant is stored on the member. Compiler-owned rows either name a
    /// final nested type or leave the declaration to reflection selection (`Owned`).
    NonConstant,
    /// A compile-time value produced and interned by its semantic owner.
    Constant(ConstId),
    /// The declaration owner supplies the value on demand; reads must not
    /// initialize it early or replay its initializer.
    OwnedConstant,
    /// A token seed retains this declaration but has no admitted value producer.
    AwaitingOwner,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateMemberPlacement {
    Absent,
    Authored(crate::SourceAggregateLayout),
    ResolvedSource {
        authored: crate::SourceAggregateLayout,
        path: AggregateMemberPath,
    },
    ResolvedSemantic {
        path: AggregateMemberPath,
        overlay: bool,
    },
}

impl AggregateMemberPlacement {
    pub fn resolved_path(&self) -> Option<&AggregateMemberPath> {
        match self {
            Self::ResolvedSource { path, .. } | Self::ResolvedSemantic { path, .. } => Some(path),
            Self::Absent | Self::Authored(_) => None,
        }
    }

    pub fn authored_layout(&self) -> Option<&crate::SourceAggregateLayout> {
        match self {
            Self::Authored(layout)
            | Self::ResolvedSource {
                authored: layout, ..
            } => Some(layout),
            Self::Absent | Self::ResolvedSemantic { .. } => None,
        }
    }

    pub fn is_overlay(&self) -> bool {
        match self {
            Self::Authored(layout)
            | Self::ResolvedSource {
                authored: layout, ..
            } => layout.overlay,
            Self::ResolvedSemantic { overlay, .. } => *overlay,
            Self::Absent => false,
        }
    }

    pub fn is_unresolved_authored(&self) -> bool {
        matches!(self, Self::Authored(_))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AggregateMemberLayout {
    pub alignment: Option<u64>,
    /// Placement state keeps the authored source anchor until its exact body
    /// owner resolves it; synthetic semantic placements carry their own path.
    pub placement: AggregateMemberPlacement,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InterfaceRequirement {
    pub ty: TypeId,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TypeInfoPolicy {
    /// Report the size-complaint exemption without altering the reflected size.
    pub no_size_complaint: bool,
    /// Keep the aggregate descriptor and layout, but omit its contents.
    pub none: bool,
    /// Emit procedure-typed members as `*void` in Type_Info.
    pub procedures_are_void_pointers: bool,
}

/// Field capacity reserved for the compiler-owned program Context, including
/// its unreflected tail. The published layout rounds this capacity up to the
/// selected aggregate alignment to obtain the value size and array stride.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContextExtent(std::num::NonZeroU64);

impl ContextExtent {
    pub const fn new(bytes: std::num::NonZeroU64) -> Self {
        Self(bytes)
    }

    pub const fn bytes(self) -> u64 {
        self.0.get()
    }
}

impl Default for ContextExtent {
    fn default() -> Self {
        // The selected Context1 layout has size 4096 with
        // only base and #add_context contributions as physical members.
        Self(std::num::NonZeroU64::new(4096).unwrap())
    }
}

/// Counts in an aggregate declaration. A variadic pack occupies one slot in both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggregateArity {
    /// Formals visible to source callers and reflection.
    pub authored: usize,
    /// Internal slots required for a substitution, including inferred types.
    pub bindings: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateDef {
    pub id: AggregateId,
    /// Owner-issued identity for a record with no source declaration.
    pub(crate) allocation_identity: crate::PrivateNominalIdentity,
    pub key: AggregateKey,
    pub source: Option<AggregateSourceId>,
    /// Explicit compiler-schema provenance for the live Code_Node handle.
    /// This is metadata installed from the Compiler schema, not inferred from
    /// the aggregate's presentation name.
    pub code_node_base: bool,
    pub code_node_kind: Option<jai_codetree::CodeNodeKind>,
    pub template: Option<AggregateId>,
    /// Declared without a name of its own, as `x: struct { ... }` is. The
    /// key still needs a unique spelling, but reflection names it by kind.
    pub anonymous: bool,
    /// Full binding row: source formals followed by inferred type binders.
    pub parameters: Vec<GenericParameter>,
    /// The final authored formal gathers all remaining aggregate type arguments into
    /// one compile-time array-view constant.
    pub variadic: bool,
    pub underlying: Option<TypeId>,
    /// Completion of the source definition, independent of the `#specified`
    /// directive and of concrete instance construction.
    pub source_complete: bool,
    /// Instances and imports preserve whether a procedure owns this definition.
    pub lexically_local: bool,
    /// Explicit foreign/external declaration metadata; source provenance alone does not set it.
    pub foreign: bool,
    /// Lexical source revision used to build this definition's HIR body.
    /// Nominal source identity stays stable when generated text changes the
    /// effective body during source re-entry.
    pub source_body_fingerprint: [u8; 32],
    /// Concrete instances are never mutable through the store. A constructing
    /// shell carries identity only; its semantic fields live in a builder.
    instance: Option<AggregateInstanceMetadata>,
    pub specified: bool,
    pub union_tag: Option<UnionTag>,
    /// Suppress implicit struct padding from member and final-size alignment.
    pub no_padding: bool,
    pub alignment: Option<u64>,
    /// Installed only on the declaration-owned program Context.
    pub context_extent: Option<ContextExtent>,
    /// The aggregate-owned policy used when its Type_Info is emitted.
    pub type_info_policy: TypeInfoPolicy,
    /// One source-ordered publication for physical fields and declarations in
    /// the aggregate namespace. Role-specific APIs are borrowed filtered views.
    pub(crate) body_members: AggregateBodyMemberPublication,
    pub enum_members: EnumMemberPublication,
    pub interface_requirements: InterfaceMemberPublication,
    /// Complete source spellings; publication decodes the note values.
    pub notes: Vec<String>,
}

impl AggregateDef {
    pub(crate) fn alignment_rules(&self) -> jai_base::AggregateAlignment {
        jai_base::AggregateAlignment {
            no_padding: self.no_padding,
            alignment: self.alignment,
        }
    }

    /// Visit direct metadata edges of this selected definition. Only available
    /// member products contribute edges; this does not demand members, evaluate
    /// defaults, or follow referenced values. A nominal-only consumer must not
    /// use this to select physical contents.
    pub fn visit_metadata_inputs(&self, mut visit: impl FnMut(crate::ConstantReference)) {
        use crate::ConstantReference::{Constant, Type};
        for parameter in &self.parameters {
            parameter.visit_value_inputs(&mut visit);
        }
        if let Ok(requirements) = self.interface_requirements() {
            for requirement in requirements.iter() {
                visit(Type(requirement.payload.ty));
            }
        }
        self.underlying.into_iter().for_each(|ty| visit(Type(ty)));
        if let Some(tag) = &self.union_tag {
            visit(Type(tag.ty));
            tag.default
                .constant()
                .into_iter()
                .for_each(|id| visit(Constant(id)));
        }
        if let Ok(fields) = self.field_records() {
            for field in fields.iter() {
                field.ty().into_iter().for_each(|ty| visit(Type(ty)));
                field
                    .default_value()
                    .into_iter()
                    .for_each(|id| visit(Constant(id)));
                field
                    .union_tag()
                    .into_iter()
                    .for_each(|id| visit(Constant(id)));
            }
        }
        if let Ok(members) = self.associated_declarations() {
            for member in members.iter() {
                member
                    .payload
                    .ty
                    .final_type()
                    .into_iter()
                    .for_each(|ty| visit(Type(ty)));
                if let AggregateDeclarationValue::Constant(id) = member.payload.value {
                    visit(Constant(id));
                }
            }
        }
        if let Ok(members) = self.enum_members() {
            for member in members.members().iter() {
                visit(Constant(member.payload.value));
            }
        }
    }

    /// The phase of this owner-issued instance, independent of member readiness.
    pub fn instance_state(&self) -> Option<AggregateInstanceState> {
        self.instance.as_ref().map(AggregateInstanceMetadata::state)
    }

    /// Original explicit or captured bindings retained by this exact definition.
    /// Templates and imported structural copies have no canonical instance context.
    pub fn instance_context(&self) -> Option<&AggregateConstructionContext> {
        self.instance
            .as_ref()
            .map(AggregateInstanceMetadata::context)
    }

    pub(crate) fn instance_finalization_inputs(
        &self,
    ) -> Option<&std::sync::Arc<instantiation::AggregateFinalizationInputs>> {
        self.instance.as_ref()?.finalization_inputs()
    }

    /// Whether this nominal record already identifies a member's resolved type.
    ///
    /// A parameterized template is an application input, not its instance.
    /// An issued instance has a stable nominal identity even while its content
    /// is being constructed, which permits recursive pointer types.
    pub(crate) fn has_resolved_type_identity(&self) -> bool {
        self.parameters.is_empty()
            && !matches!(
                self.instance_state(),
                Some(AggregateInstanceState::Failed(_))
            )
    }

    pub fn body_members(&self) -> Result<&AggregateBodyMembers, MemberProductUnavailable> {
        self.body_members.completed()
    }

    pub fn set_body_members(&mut self, members: AggregateBodyMembers) {
        self.body_members = AggregateBodyMemberPublication::Complete(members);
    }

    pub fn set_body_members_pending(&mut self) {
        self.body_members = AggregateBodyMemberPublication::Pending;
    }

    pub fn physical_field_records(
        &self,
    ) -> Result<Option<FieldMembersRef<'_>>, MemberProductUnavailable> {
        if matches!(self.key.kind, AggregateKind::Struct | AggregateKind::Union) {
            self.field_records().map(Some)
        } else {
            Ok(None)
        }
    }

    /// Types whose source content can be needed to determine this aggregate's layout.
    pub fn source_content_type_dependencies(
        &self,
    ) -> Result<Vec<TypeId>, MemberProductUnavailable> {
        let mut dependencies = self
            .physical_field_records()?
            .into_iter()
            .flat_map(|fields| fields.iter())
            .filter_map(|member| member.ty())
            .collect::<Vec<_>>();
        match self.key.kind {
            AggregateKind::Union => {
                dependencies.extend(self.union_tag.iter().map(|tag| tag.ty));
            },
            AggregateKind::Enum | AggregateKind::EnumFlags => {
                dependencies.extend(self.underlying);
            },
            AggregateKind::Struct | AggregateKind::Interface => {},
        }
        Ok(dependencies)
    }

    pub(crate) fn has_same_source_identity(&self, other: &Self) -> bool {
        self.id == other.id
            && self.key == other.key
            && self.source == other.source
            && self.source_body_fingerprint == other.source_body_fingerprint
            && self.template == other.template
            && self.anonymous == other.anonymous
            && self.foreign == other.foreign
            && self.lexically_local == other.lexically_local
            && self.code_node_base == other.code_node_base
            && self.code_node_kind == other.code_node_kind
            && self.alignment == other.alignment
            && self.no_padding == other.no_padding
            && self.type_info_policy == other.type_info_policy
            && self.notes == other.notes
            && self.union_tag.as_ref().map(|tag| &tag.name)
                == other.union_tag.as_ref().map(|tag| &tag.name)
    }

    pub fn field_records(&self) -> Result<FieldMembersRef<'_>, MemberProductUnavailable> {
        if !matches!(self.key.kind, AggregateKind::Struct | AggregateKind::Union) {
            return Err(MemberProductUnavailable::WrongKind);
        }
        Ok(FieldMembersRef::Ordered(self.body_members()?))
    }

    /// Certify that struct layout gives each direct field independent inline
    /// storage, without needing any child layout. An ordinary field may be
    /// overlapped by a later placed sibling even if the field itself has no
    /// placement. Whole-anchor placements can also extend beyond the anchor.
    /// A negative result is not a layout error; use the ordered physical path.
    pub fn has_independent_struct_field_storage(&self) -> bool {
        self.key.kind == AggregateKind::Struct
            && self.union_tag.is_none()
            && self.field_records().is_ok_and(|fields| {
                fields.iter().all(|field| {
                    matches!(field.layout().placement, AggregateMemberPlacement::Absent)
                })
            })
    }

    /// Return fields in source positional-initialization order.
    ///
    /// Struct overlays remain in the physical member product for named access
    /// and reflection, but do not consume positional initializer values.
    /// Placement and using exposure do not change positional membership.
    pub fn source_initialization_fields(
        &self,
    ) -> Result<Vec<SourceInitializationField<'_>>, MemberProductUnavailable> {
        let fields = self.field_records()?;
        Ok(fields
            .iter()
            .enumerate()
            .filter_map(|(physical_ordinal, member)| {
                let positional = self.key.kind != AggregateKind::Struct
                    || !member.layout().placement.is_overlay();
                positional.then_some(SourceInitializationField {
                    physical_ordinal,
                    member,
                })
            })
            .collect())
    }

    pub fn template_fields(&self) -> Result<TemplateFieldsRef<'_>, MemberProductUnavailable> {
        if !matches!(self.key.kind, AggregateKind::Struct | AggregateKind::Union) {
            return Err(MemberProductUnavailable::WrongKind);
        }
        let members = self.body_members()?;
        if members
            .members()
            .iter()
            .any(|member| matches!(member, AggregateBodyMemberRecord::ConcreteField(_)))
        {
            return Err(MemberProductUnavailable::WrongKind);
        }
        Ok(TemplateFieldsRef { members })
    }

    pub fn resolved_fields(&self) -> Result<ResolvedFieldsRef<'_>, MemberProductUnavailable> {
        if !matches!(self.key.kind, AggregateKind::Struct | AggregateKind::Union) {
            return Err(MemberProductUnavailable::WrongKind);
        }
        let members = self.body_members()?;
        if members
            .members()
            .iter()
            .any(|member| matches!(member, AggregateBodyMemberRecord::TemplateField(_)))
        {
            return Err(MemberProductUnavailable::WrongKind);
        }
        Ok(ResolvedFieldsRef { members })
    }

    pub fn set_template_fields(&mut self, fields: CompletedMembers<FieldSpec>) {
        let current = self.body_members.completed().ok().cloned();
        if let Some(current) = current
            && current
                .members()
                .iter()
                .any(|member| matches!(member, AggregateBodyMemberRecord::Associated { .. }))
        {
            let current_ids = current
                .members()
                .iter()
                .filter_map(|member| match member {
                    AggregateBodyMemberRecord::TemplateField(field) => Some(field.identity),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let incoming_ids = fields
                .iter()
                .map(|field| field.identity)
                .collect::<Vec<_>>();
            if current_ids != incoming_ids {
                self.body_members = AggregateBodyMemberPublication::Pending;
                return;
            }
            let mut members = current.members().to_vec();
            for incoming in fields.iter() {
                let Some(AggregateBodyMemberRecord::TemplateField(existing)) = members
                    .iter_mut()
                    .find(|member| member.identity() == incoming.identity)
                else {
                    self.body_members = AggregateBodyMemberPublication::Pending;
                    return;
                };
                *existing = incoming.clone();
            }
            self.install_body_members(members);
            return;
        }
        self.install_body_members(
            fields
                .iter()
                .cloned()
                .map(AggregateBodyMemberRecord::TemplateField)
                .collect(),
        );
    }

    pub fn set_resolved_fields(&mut self, fields: CompletedMembers<ResolvedField>) {
        let current = self.body_members.completed().ok().cloned();
        if let Some(current) = current
            && current
                .members()
                .iter()
                .any(|member| matches!(member, AggregateBodyMemberRecord::Associated { .. }))
        {
            let current_ids = current
                .members()
                .iter()
                .filter_map(|member| match member {
                    AggregateBodyMemberRecord::TemplateField(field) => Some(field.identity),
                    AggregateBodyMemberRecord::ConcreteField(field) => Some(field.identity),
                    AggregateBodyMemberRecord::Associated { .. } => None,
                })
                .collect::<Vec<_>>();
            let incoming_ids = fields
                .iter()
                .map(|field| field.identity)
                .collect::<Vec<_>>();
            if current_ids != incoming_ids {
                self.body_members = AggregateBodyMemberPublication::Pending;
                return;
            }
            let mut members = current.members().to_vec();
            for incoming in fields.iter() {
                let Some(existing) = members
                    .iter_mut()
                    .find(|member| member.identity() == incoming.identity)
                else {
                    self.body_members = AggregateBodyMemberPublication::Pending;
                    return;
                };
                *existing = AggregateBodyMemberRecord::ConcreteField(incoming.clone());
            }
            self.install_body_members(members);
            return;
        }
        self.install_body_members(
            fields
                .iter()
                .cloned()
                .map(AggregateBodyMemberRecord::ConcreteField)
                .collect(),
        );
    }

    fn install_body_members(&mut self, members: Vec<AggregateBodyMemberRecord>) {
        let mut builder = AggregateBodyMemberBuilder::default();
        for (order, member) in members.into_iter().enumerate() {
            let source_order = u64::try_from(order).unwrap_or(u64::MAX);
            builder
                .push(source_order, member)
                .expect("aggregate body member identity and name are valid");
        }
        self.body_members = AggregateBodyMemberPublication::Complete(
            builder
                .finish()
                .expect("aggregate body member namespace is valid"),
        );
    }

    pub fn set_associated_declarations(
        &mut self,
        declarations: CompletedMembers<AggregateDeclaration>,
    ) {
        if let AggregateBodyMemberPublication::Complete(current) = &mut self.body_members
            && current.members().iter().any(|member| {
                matches!(
                    member,
                    AggregateBodyMemberRecord::TemplateField(_)
                        | AggregateBodyMemberRecord::ConcreteField(_)
                )
            })
        {
            let current_ids = current
                .members()
                .iter()
                .filter_map(|member| match member {
                    AggregateBodyMemberRecord::Associated { record, .. } => Some(record.identity),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let incoming_ids = declarations
                .iter()
                .map(|member| member.identity)
                .collect::<Vec<_>>();
            if current_ids.is_empty() {
                let mut members = current.members().to_vec();
                members.extend(declarations.iter().cloned().map(|record| {
                    AggregateBodyMemberRecord::Associated {
                        record,
                        kind: AssociatedDeclarationKind::NonProcedure,
                    }
                }));
                self.install_body_members(members);
                return;
            }
            if current_ids == incoming_ids {
                let mut members = current.members().to_vec();
                for incoming in declarations.iter() {
                    let Some(AggregateBodyMemberRecord::Associated { record, .. }) = members
                        .iter_mut()
                        .find(|member| member.identity() == incoming.identity)
                    else {
                        self.body_members = AggregateBodyMemberPublication::Pending;
                        return;
                    };
                    *record = incoming.clone();
                }
                self.install_body_members(members);
                return;
            }
            if !incoming_ids.starts_with(&current_ids) {
                self.body_members = AggregateBodyMemberPublication::Pending;
                return;
            }
            let mut members = current.members().to_vec();
            for incoming in declarations.iter().skip(current_ids.len()) {
                members.push(AggregateBodyMemberRecord::Associated {
                    record: incoming.clone(),
                    kind: AssociatedDeclarationKind::NonProcedure,
                });
            }
            self.install_body_members(members);
            return;
        }
        let mut members = self
            .body_members
            .completed()
            .ok()
            .map(|members| members.members().to_vec())
            .unwrap_or_default()
            .into_iter()
            .filter(|member| !matches!(member, AggregateBodyMemberRecord::Associated { .. }))
            .collect::<Vec<_>>();
        members.extend(declarations.iter().cloned().map(|record| {
            AggregateBodyMemberRecord::Associated {
                record,
                kind: AssociatedDeclarationKind::NonProcedure,
            }
        }));
        self.install_body_members(members);
    }

    /// Replace the checked type of an associated declaration while preserving
    /// its member identity, value, and procedure attributes.
    pub fn set_associated_declaration_type(
        &mut self,
        identity: AggregateMemberId,
        ty: TypeId,
    ) -> Result<bool, MemberProductUnavailable> {
        let members = match &mut self.body_members {
            AggregateBodyMemberPublication::Pending => {
                return Err(MemberProductUnavailable::Pending);
            },
            AggregateBodyMemberPublication::Complete(members) => members,
        };
        for member in &mut members.members {
            if let AggregateBodyMemberRecord::Associated { record, .. } = member
                && record.identity == identity
            {
                record.payload.ty = AggregateDeclarationType::Final(ty);
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn set_template_field_type(
        &mut self,
        identity: AggregateMemberId,
        ty: TypeId,
    ) -> Result<bool, MemberProductUnavailable> {
        self.set_template_field_type_spec(identity, FieldTypeSpec::Known(ty))
    }

    pub fn set_template_field_type_spec(
        &mut self,
        identity: AggregateMemberId,
        ty: FieldTypeSpec,
    ) -> Result<bool, MemberProductUnavailable> {
        let members = match &mut self.body_members {
            AggregateBodyMemberPublication::Pending => {
                return Err(MemberProductUnavailable::Pending);
            },
            AggregateBodyMemberPublication::Complete(members) => members,
        };
        for member in &mut members.members {
            if let AggregateBodyMemberRecord::TemplateField(field) = member
                && field.identity == identity
            {
                field.payload.ty = ty;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn set_template_field_alignment(
        &mut self,
        name: &str,
        alignment: u64,
    ) -> Result<bool, MemberProductUnavailable> {
        let members = match &mut self.body_members {
            AggregateBodyMemberPublication::Pending => {
                return Err(MemberProductUnavailable::Pending);
            },
            AggregateBodyMemberPublication::Complete(members) => members,
        };
        for member in &mut members.members {
            if let AggregateBodyMemberRecord::TemplateField(field) = member
                && field.name == name
            {
                field.payload.layout.alignment = Some(alignment);
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn set_template_field_union_tag(
        &mut self,
        identity: AggregateMemberId,
        tag: Option<ConstId>,
    ) -> Result<bool, MemberProductUnavailable> {
        let members = match &mut self.body_members {
            AggregateBodyMemberPublication::Pending => {
                return Err(MemberProductUnavailable::Pending);
            },
            AggregateBodyMemberPublication::Complete(members) => members,
        };
        for member in &mut members.members {
            if let AggregateBodyMemberRecord::TemplateField(field) = member
                && field.identity == identity
            {
                field.payload.union_tag = tag.into();
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn field_member_at(
        &self,
        ordinal: usize,
    ) -> Result<Option<FieldMemberRef<'_>>, MemberProductUnavailable> {
        Ok(self.field_records()?.get(ordinal))
    }

    pub fn field_member_by_identity(
        &self,
        identity: AggregateMemberId,
    ) -> Result<Option<FieldMemberRef<'_>>, MemberProductUnavailable> {
        Ok(self.field_records()?.get_by_identity(identity))
    }

    pub fn field_member_named(
        &self,
        name: &str,
    ) -> Result<Option<FieldMemberRef<'_>>, MemberProductUnavailable> {
        Ok(self.field_records()?.get_by_name(name))
    }

    pub fn enum_members(&self) -> Result<&CompletedEnumMembers, MemberProductUnavailable> {
        if !matches!(
            self.key.kind,
            AggregateKind::Enum | AggregateKind::EnumFlags
        ) {
            return Err(MemberProductUnavailable::WrongKind);
        }
        self.enum_members.completed()
    }

    pub fn enum_member(
        &self,
        name: &str,
    ) -> Result<Option<&AggregateEnumMember>, MemberProductUnavailable> {
        Ok(self.enum_members()?.get(name))
    }

    pub fn enum_member_value(
        &self,
        name: &str,
    ) -> Result<Option<ConstId>, MemberProductUnavailable> {
        Ok(self.enum_member(name)?.map(|member| member.payload.value))
    }

    /// Fingerprint the lexical bytes used for this aggregate body's source revision.
    #[cfg(test)]
    pub(crate) fn fingerprint_body_source(source: &[u8]) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-aggregate-body-source-v1\0");
        hasher.update(source);
        *hasher.finalize().as_bytes()
    }

    /// Positional inputs visible to the caller and to `Type_Info`. Substitution
    /// and identity use the entire row, including inferred types after the pack.
    pub fn authored_parameters(&self) -> &[GenericParameter] {
        let count = self
            .parameters
            .partition_point(|parameter| parameter.origin.is_authored_aggregate_input());
        &self.parameters[..count]
    }

    pub fn arity(&self) -> AggregateArity {
        AggregateArity {
            authored: self.authored_parameters().len(),
            bindings: self.parameters.len(),
        }
    }

    /// Index of the final authored formal when this aggregate declares a variadic pack.
    pub fn variadic_parameter_index(&self) -> Option<usize> {
        self.variadic
            .then(|| self.authored_parameters().len().checked_sub(1))
            .flatten()
    }

    /// The pack slot is represented only when its resolved type is `[] Type`.
    pub fn variadic_parameter_element(&self, types: &TypeInterner) -> Option<(usize, TypeId)> {
        self.variadic_parameter_element_with_lookup(&|id| types.get_shared(id))
    }

    pub fn variadic_parameter_element_with_records(
        &self,
        records: &crate::SemanticRecords<'_>,
    ) -> Option<(usize, TypeId)> {
        self.variadic_parameter_element_with_lookup(&|id| records.type_record(id))
    }

    fn variadic_parameter_element_with_lookup(
        &self,
        lookup: &impl Fn(TypeId) -> Option<std::sync::Arc<Type>>,
    ) -> Option<(usize, TypeId)> {
        let index = self.variadic_parameter_index()?;
        let parameter_type = self.parameters.get(index)?.ty;
        let array = lookup(parameter_type?)?;
        let Type::ArrayView { element } = array.as_ref() else {
            return None;
        };
        if !matches!(
            lookup(*element).as_deref(),
            Some(Type::Primitive(crate::PrimitiveType::Type))
        ) {
            return None;
        }
        Some((index, *element))
    }

    pub fn is_using_member(&self, identity: AggregateMemberId) -> bool {
        self.field_member_by_identity(identity)
            .ok()
            .flatten()
            .is_some_and(|member| member.exposure().is_using())
    }

    pub fn using_member_promotes(&self, identity: AggregateMemberId, name: &str) -> bool {
        self.field_member_by_identity(identity)
            .ok()
            .flatten()
            .is_some_and(|member| member.exposure().promotes(name))
    }

    /// Resolve a named aggregate-constant field without positional fallback.
    /// A direct member shadows the separate union-tag slot, matching literal
    /// field selection during semantic checking.
    pub fn constant_field(
        &self,
        name: &str,
    ) -> Result<Option<AggregateConstantField<'_>>, MemberProductUnavailable> {
        Ok(self
            .field_member_named(name)?
            .map(AggregateConstantField::Member)
            .or_else(|| {
                self.union_tag
                    .as_ref()
                    .filter(|tag| tag.name == name)
                    .map(AggregateConstantField::UnionTag)
            }))
    }

    /// Resolve named fields exactly and bind unnamed values by positional
    /// ordinal, the same way source aggregate literals do.
    pub fn resolve_constant_fields(
        &self,
        fields: &[(Option<String>, ConstId)],
    ) -> Result<Vec<(AggregateConstantField<'_>, ConstId)>, AggregateConstantFieldError> {
        let mut positional = 0usize;
        let mut positional_fields = None;
        let mut initialized = BTreeSet::new();
        let mut resolved = Vec::with_capacity(fields.len());
        for (name, value) in fields {
            let field = match name {
                Some(name) => self
                    .field_member_named(name)
                    .map_err(AggregateConstantFieldError::MemberProduct)?
                    .map(AggregateConstantField::Member)
                    .or_else(|| {
                        self.union_tag
                            .as_ref()
                            .filter(|tag| tag.name == *name)
                            .map(AggregateConstantField::UnionTag)
                    })
                    .ok_or_else(|| AggregateConstantFieldError::UnknownMember {
                        aggregate: self.key.qualified_name.clone(),
                        name: name.clone(),
                    })?,
                None => {
                    if positional_fields.is_none() {
                        positional_fields = Some(
                            self.source_initialization_fields()
                                .map_err(AggregateConstantFieldError::MemberProduct)?,
                        );
                    }
                    let members = positional_fields
                        .as_ref()
                        .expect("initialized positional fields");
                    let member = members
                        .get(positional)
                        .map(|field| field.member)
                        .ok_or_else(|| AggregateConstantFieldError::TooManyPositional {
                            aggregate: self.key.qualified_name.clone(),
                        })?;
                    positional += 1;
                    AggregateConstantField::Member(member)
                },
            };
            let field_name = match field {
                AggregateConstantField::Member(member) => member.name(),
                AggregateConstantField::UnionTag(tag) => &tag.name,
            };
            if !initialized.insert(field_name) {
                return Err(AggregateConstantFieldError::DuplicateMember {
                    aggregate: self.key.qualified_name.clone(),
                    name: field_name.to_owned(),
                });
            }
            resolved.push((field, *value));
        }
        Ok(resolved)
    }

    pub fn associated_declarations(
        &self,
    ) -> Result<AssociatedMembersRef<'_>, MemberProductUnavailable> {
        Ok(AssociatedMembersRef::new(self.body_members()?))
    }

    pub fn interface_requirements(
        &self,
    ) -> Result<&CompletedMembers<InterfaceRequirement>, MemberProductUnavailable> {
        self.interface_requirements.completed()
    }

    pub fn associated_declaration_record_named(
        &self,
        name: &str,
    ) -> Result<
        Option<&AggregateMemberRecord<AggregateDeclaration>>,
        AssociatedDeclarationLookupError,
    > {
        self.associated_declarations()
            .map_err(AssociatedDeclarationLookupError::Product)?
            .get_unique(name)
            .map_err(|_| AssociatedDeclarationLookupError::AmbiguousName)
    }

    pub fn associated_declaration(
        &self,
        name: &str,
    ) -> Result<Option<&AggregateDeclaration>, AssociatedDeclarationLookupError> {
        Ok(self
            .associated_declaration_record_named(name)?
            .map(|member| &member.payload))
    }

    /// Read a payload only for the original source and initializer selection.
    ///
    /// The caller must authenticate the selected HIR allocation and bindings;
    /// matching source coordinates do not establish either relationship.
    pub fn associated_declaration_record_for_exact_source(
        &self,
        source: AggregateMemberSource,
    ) -> Result<Option<&AggregateMemberRecord<AggregateDeclaration>>, MemberProductUnavailable>
    {
        Ok(self
            .associated_declarations()?
            .iter()
            .find(|member| matches!(&member.source, AggregateMemberSourceSite::Source(candidate) if candidate == &source)))
    }

    /// Select a unique declaration identity within this aggregate. Its old
    /// payload is not proof of a successor's type or initializer result.
    pub fn associated_declaration_identity_for_source(
        &self,
        source: &AggregateMemberSource,
    ) -> Result<Option<AggregateMemberId>, MemberProductUnavailable> {
        let mut matches = self
            .associated_declarations()?
            .iter()
            .filter(|member| matches!(&member.source, AggregateMemberSourceSite::Source(candidate) if candidate.same_declaration(source)));
        let selected = matches.next();
        Ok(if matches.next().is_none() {
            selected.map(|member| member.identity)
        } else {
            None
        })
    }

    pub fn associated_declaration_record(
        &self,
        identity: AggregateMemberId,
    ) -> Result<Option<&AggregateMemberRecord<AggregateDeclaration>>, MemberProductUnavailable>
    {
        Ok(self.associated_declarations()?.get_by_identity(identity))
    }

    pub fn associated_declaration_payload_mut(
        &mut self,
        identity: AggregateMemberId,
    ) -> Option<&mut AggregateDeclaration> {
        let members = match &mut self.body_members {
            AggregateBodyMemberPublication::Pending => return None,
            AggregateBodyMemberPublication::Complete(members) => members,
        };
        members.members.iter_mut().find_map(|member| match member {
            AggregateBodyMemberRecord::Associated { record, .. } if record.identity == identity => {
                Some(&mut record.payload)
            },
            _ => None,
        })
    }

    pub fn interface_requirement(
        &self,
        name: &str,
    ) -> Result<Option<&AggregateMemberRecord<InterfaceRequirement>>, MemberProductUnavailable>
    {
        Ok(self.interface_requirements()?.get(name))
    }

    pub fn set_interface_requirement_type(
        &mut self,
        identity: AggregateMemberId,
        ty: TypeId,
    ) -> Result<bool, MemberProductUnavailable> {
        let requirements = self.interface_requirements.completed_mut()?;
        let Some(requirement) = requirements.payload_mut_by_identity(identity) else {
            return Ok(false);
        };
        requirement.ty = ty;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
use instantiation::AggregateInstanceRequest;
