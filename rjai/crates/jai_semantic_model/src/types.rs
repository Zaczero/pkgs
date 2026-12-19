//! The semantic type model: type identities, primitives, and the `Type` variants.

use std::collections::BTreeSet;

pub use jai_base::TypeId;

use crate::{
    AggregateArgument, AggregateId, ConstantExpression, GenericParameter, GenericParameterId,
    GenericRestriction, NormalizedValueKey, TargetSpec,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ProcedureSpecializationSlot {
    Generic(u32),
    Baked(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ProcedureSpecializationValue {
    Type(TypeId),
    Value(std::sync::Arc<NormalizedValueKey>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcedureSpecialization {
    pub slot: ProcedureSpecializationSlot,
    pub value: ProcedureSpecializationValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrimitiveType {
    Void,
    Bool,
    U8,
    U16,
    U32,
    U64,
    U128,
    S8,
    S16,
    S32,
    S64,
    S128,
    F32,
    F64,
    String,
    Type,
    Any,
    Code,
    CodeNode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuiltinType {
    Primitive(PrimitiveType),
    TargetFloat,
}

/// Source-level primitive spellings. Internal primitives need not have a
/// built-in source name.
///
/// This table excludes internal 128-bit integer types and `Code_Node`.
pub const BUILTIN_TYPE_NAMES: &[(&str, BuiltinType)] = &[
    ("void", BuiltinType::Primitive(PrimitiveType::Void)),
    ("bool", BuiltinType::Primitive(PrimitiveType::Bool)),
    ("u8", BuiltinType::Primitive(PrimitiveType::U8)),
    ("u16", BuiltinType::Primitive(PrimitiveType::U16)),
    ("u32", BuiltinType::Primitive(PrimitiveType::U32)),
    ("u64", BuiltinType::Primitive(PrimitiveType::U64)),
    ("s8", BuiltinType::Primitive(PrimitiveType::S8)),
    ("s16", BuiltinType::Primitive(PrimitiveType::S16)),
    ("s32", BuiltinType::Primitive(PrimitiveType::S32)),
    ("s64", BuiltinType::Primitive(PrimitiveType::S64)),
    ("int", BuiltinType::Primitive(PrimitiveType::S64)),
    ("float32", BuiltinType::Primitive(PrimitiveType::F32)),
    ("float64", BuiltinType::Primitive(PrimitiveType::F64)),
    ("float", BuiltinType::TargetFloat),
    ("string", BuiltinType::Primitive(PrimitiveType::String)),
    ("Type", BuiltinType::Primitive(PrimitiveType::Type)),
    ("Any", BuiltinType::Primitive(PrimitiveType::Any)),
    ("Code", BuiltinType::Primitive(PrimitiveType::Code)),
];

impl BuiltinType {
    pub fn primitive(self, target: &TargetSpec) -> PrimitiveType {
        match self {
            Self::Primitive(primitive) => primitive,
            Self::TargetFloat => target.float_primitive(),
        }
    }

    /// The denoted type in an uncontextualized type-valued expression.
    ///
    /// Plain `void` is the no-value literal. A surrounding expected `Type`
    /// owns its type-valued interpretation instead.
    pub fn value_primitive(self, target: &TargetSpec) -> Option<PrimitiveType> {
        let primitive = self.primitive(target);
        (primitive != PrimitiveType::Void).then_some(primitive)
    }

    pub fn from_name(name: &str) -> Option<Self> {
        BUILTIN_TYPE_NAMES
            .iter()
            .find_map(|(spelling, builtin)| (*spelling == name).then_some(*builtin))
    }
}

impl PrimitiveType {
    /// The primitive's display name, including internal-only primitives.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Void => "void",
            Self::Bool => "bool",
            Self::U8 => "u8",
            Self::U16 => "u16",
            Self::U32 => "u32",
            Self::U64 => "u64",
            Self::U128 => "u128",
            Self::S8 => "s8",
            Self::S16 => "s16",
            Self::S32 => "s32",
            Self::S64 => "s64",
            Self::S128 => "s128",
            Self::F32 => "float32",
            Self::F64 => "float64",
            Self::String => "string",
            Self::Type => "Type",
            Self::Any => "Any",
            Self::Code => "Code",
            Self::CodeNode => "Code_Node",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IntegerRepresentation {
    pub bits: u16,
    pub signed: bool,
}

impl PrimitiveType {
    pub fn integer_representation(self, _target: &TargetSpec) -> Option<IntegerRepresentation> {
        let (bits, signed) = match self {
            Self::U8 => (8, false),
            Self::U16 => (16, false),
            Self::U32 => (32, false),
            Self::U64 => (64, false),
            Self::U128 => (128, false),
            Self::S8 => (8, true),
            Self::S16 => (16, true),
            Self::S32 => (32, true),
            Self::S64 => (64, true),
            Self::S128 => (128, true),
            _ => return None,
        };
        Some(IntegerRepresentation { bits, signed })
    }
}

pub fn integer_widens(actual: IntegerRepresentation, expected: IntegerRepresentation) -> bool {
    if actual.signed == expected.signed {
        expected.bits >= actual.bits
    } else if !actual.signed && expected.signed {
        expected.bits > actual.bits
    } else {
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AggregateKind {
    Struct,
    Union,
    Enum,
    EnumFlags,
    Interface,
}

impl AggregateKind {
    /// Default backing for an enum without an explicit integer type.
    ///
    /// Ordinary enums use `s64`; flags use `u64`. Non-enum
    /// aggregates have no integer backing.
    pub fn default_enum_backing(self) -> Option<PrimitiveType> {
        match self {
            Self::Enum => Some(PrimitiveType::S64),
            Self::EnumFlags => Some(PrimitiveType::U64),
            Self::Struct | Self::Union | Self::Interface => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CallingConvention {
    Jai,
    C,
}

pub use jai_base::ProcedureDirectives;

/// Whether a procedure formal carries a runtime argument or a baked value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ProcedureParameterPolicy {
    /// Ordinary calls leave the formal available at runtime.
    Runtime,
    /// A `$` formal requires a baked value in a completed call.
    RequiredBake,
    /// A `$$` formal accepts a baked value or remains available at runtime.
    AutoBake,
}

impl ProcedureParameterPolicy {
    pub fn requires_bake(self) -> bool {
        self == Self::RequiredBake
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProcedureParameter {
    pub name: Option<String>,
    pub ty: TypeId,
    pub default_source: Option<ProcedureDefaultSource>,
    pub using: bool,
    pub policy: ProcedureParameterPolicy,
}

/// Equal-shaped procedure views retain distinct original defaults,
/// while ABI and assignment compatibility ignore this source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcedureDefaultSource {
    pub header: crate::ExecutableProviderDeclaration,
    pub slot: u32,
}

impl ProcedureDefaultSource {
    /// A default's persistent Type VALUE identity is its original
    /// owner-qualified header declaration and flattened formal slot. ABI and
    /// assignment shape do not observe this projection.
    pub fn persistent_identity_bytes(self) -> Option<Vec<u8>> {
        let mut bytes = self.header.persistent_identity_bytes()?;
        bytes.extend_from_slice(&self.slot.to_le_bytes());
        Some(bytes)
    }

    /// Source-product identity; template owners remain private to the live build.
    pub fn local_identity_bytes(self) -> Vec<u8> {
        let mut bytes = self.header.local_identity_bytes();
        bytes.extend_from_slice(&self.slot.to_le_bytes());
        bytes
    }
}

impl ProcedureParameter {
    pub fn has_default(&self) -> bool {
        self.default_source.is_some()
    }
}

/// The root of a dependent associated-type member path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DependentTypeMemberBase {
    Generic(GenericParameterId),
    Application(TypeId),
}

/// A member path whose value is deferred until its selected type inputs bind.
///
/// The first member is stored separately so a dependent path cannot represent
/// the invalid empty path. `base_name` is retained for diagnostics; semantic
/// substitution follows the typed root.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DependentTypeMember {
    base: DependentTypeMemberBase,
    base_name: String,
    first: String,
    rest: Vec<String>,
}

impl DependentTypeMember {
    pub fn new(
        generic: GenericParameterId,
        base_name: impl Into<String>,
        members: Vec<String>,
    ) -> Option<Self> {
        Self::with_base(
            DependentTypeMemberBase::Generic(generic),
            base_name,
            members,
        )
    }

    pub fn for_application(
        application: TypeId,
        base_name: impl Into<String>,
        members: Vec<String>,
    ) -> Option<Self> {
        Self::with_base(
            DependentTypeMemberBase::Application(application),
            base_name,
            members,
        )
    }

    fn with_base(
        base: DependentTypeMemberBase,
        base_name: impl Into<String>,
        mut members: Vec<String>,
    ) -> Option<Self> {
        if members.iter().any(String::is_empty) {
            return None;
        }
        let first = members.first()?.clone();
        members.remove(0);
        Some(Self {
            base,
            base_name: base_name.into(),
            first,
            rest: members,
        })
    }

    pub fn base(&self) -> &DependentTypeMemberBase {
        &self.base
    }

    pub fn base_name(&self) -> &str {
        &self.base_name
    }

    pub fn members(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.first.as_str()).chain(self.rest.iter().map(String::as_str))
    }

    pub fn spelling(&self) -> String {
        std::iter::once(self.base_name.as_str())
            .chain(self.members())
            .collect::<Vec<_>>()
            .join(".")
    }
}

/// Source identity and the nonzero number of authored pointer levels in one knot.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecursivePointerAlias {
    pub name: String,
    pub identity: crate::SourceNominalIdentity,
    pub depth: std::num::NonZeroU32,
}

/// Inputs to canonical interning. An alias asks the interner to tie its complete
/// pointer knot; callers cannot allocate or lend a provisional type identity.
pub enum TypeInternInput {
    Type(Type),
    RecursivePointer(RecursivePointerAlias),
}
impl From<Type> for TypeInternInput {
    fn from(ty: Type) -> Self {
        Self::Type(ty)
    }
}
impl From<RecursivePointerAlias> for TypeInternInput {
    fn from(alias: RecursivePointerAlias) -> Self {
        Self::RecursivePointer(alias)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Type {
    Error,
    Null,
    /// The guarded backward reference in a pointer alias belongs to
    /// that declaration. Independent recursive aliases do not implicitly convert.
    RecursiveAlias {
        declaration: RecursivePointerAlias,
        pointee: TypeId,
    },
    /// A type parameter is identified by its declaring occurrence, not its spelling.
    Parameter {
        name: String,
        identity: GenericParameterId,
    },
    Unknown {
        name: String,
    },
    DependentMember(DependentTypeMember),
    UntypedInteger,
    UntypedFloat,
    Primitive(PrimitiveType),
    Pointer {
        pointee: TypeId,
        typed: bool,
    },
    FixedArray {
        element: TypeId,
        length: u64,
    },
    /// A fixed extent whose compile-time expression has not yet been bound.
    /// It must never enter a runtime layout as an implicit zero-length array.
    FixedArraySymbolic {
        element: TypeId,
        length: String,
        generic: Option<GenericParameterId>,
        extent: ConstantExpression,
    },
    ArrayView {
        element: TypeId,
    },
    ResizableArray {
        element: TypeId,
    },
    Procedure {
        parameters: Vec<ProcedureParameter>,
        returns: Vec<TypeId>,
        return_names: Vec<Option<String>>,
        directives: ProcedureDirectives,
        must_returns: Vec<bool>,
        generic_parameters: Vec<GenericParameter>,
        calling_convention: CallingConvention,
        context: bool,
        /// Index of the pack element type (`..T`) or the trailing void marker for C ellipsis.
        variadic_parameter: Option<usize>,
        specialization_key: Vec<ProcedureSpecialization>,
    },
    Aggregate {
        definition: AggregateId,
        arguments: Vec<AggregateArgument>,
    },
    /// A nominal `#type` variant; `variant_flags` holds `DISTINCT_VARIANT`
    /// or `ISA_VARIANT`.
    Distinct {
        name: String,
        /// Actual source birth or ownerless private definition; the name is presentation.
        nominal_identity: crate::NominalDefinitionIdentity,
        underlying: TypeId,
        variant_flags: u64,
    },
}

/// A fixed ABI slot, before resolving its type in the executable image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeParameter {
    Value(TypeId),
    Pack { element: TypeId },
}

impl RuntimeParameter {
    pub fn resolve(self, find: impl FnOnce(&Type) -> Option<TypeId>) -> Option<TypeId> {
        match self {
            Self::Value(ty) => Some(ty),
            Self::Pack { element } => find(&Type::ArrayView { element }),
        }
    }
}

impl Type {
    /// Whether this procedure has a C ellipsis and its fixed ABI slots.
    /// A typed pack occupies one array-view slot, even in the middle of
    /// a signature or with a C calling convention. Reject malformed markers.
    pub fn runtime_parameters(
        &self,
        find: impl FnOnce(&Type) -> Option<TypeId>,
    ) -> Option<(bool, impl Iterator<Item = RuntimeParameter> + '_)> {
        let Self::Procedure {
            parameters,
            calling_convention,
            variadic_parameter,
            ..
        } = self
        else {
            return None;
        };
        let ellipsis = if let Some(index) = *variadic_parameter {
            let pack = parameters.get(index)?;
            *calling_convention == CallingConvention::C
                && find(&Type::Primitive(PrimitiveType::Void)) == Some(pack.ty)
        } else {
            false
        };
        if ellipsis && *variadic_parameter != parameters.len().checked_sub(1) {
            return None;
        }
        let fixed = parameters
            .iter()
            .enumerate()
            .filter_map(move |(index, parameter)| {
                if parameter.policy.requires_bake() {
                    None
                } else if Some(index) != *variadic_parameter {
                    Some(RuntimeParameter::Value(parameter.ty))
                } else if ellipsis {
                    None
                } else {
                    Some(RuntimeParameter::Pack {
                        element: parameter.ty,
                    })
                }
            });
        Some((ellipsis, fixed))
    }

    pub fn accepts_null_pointer(&self) -> bool {
        self.pointer_parts().is_some() || matches!(self, Self::Procedure { .. })
    }

    /// A single semantic pointer projection. Recursive aliases stop structural
    /// substitution, but have exactly the canonical pointee issued by their knot.
    pub fn pointer_parts(&self) -> Option<(TypeId, bool)> {
        match self {
            Self::RecursiveAlias { pointee, .. } => Some((*pointee, true)),
            Self::Pointer { pointee, typed } => Some((*pointee, *typed)),
            _ => None,
        }
    }

    /// Whether a structural type depends on a binder rather than a concrete argument.
    pub fn retains_unbound_binder<T: std::borrow::Borrow<Type>>(
        types: &impl Fn(TypeId) -> Option<T>,
        type_id: TypeId,
    ) -> bool {
        fn walk<T: std::borrow::Borrow<Type>>(
            types: &impl Fn(TypeId) -> Option<T>,
            type_id: TypeId,
            visiting: &mut BTreeSet<TypeId>,
        ) -> bool {
            if !visiting.insert(type_id) {
                return false;
            }
            match types(type_id).as_ref().map(std::borrow::Borrow::borrow) {
                Some(Type::Parameter { .. })
                | Some(Type::FixedArraySymbolic {
                    generic: Some(_), ..
                }) => true,
                Some(
                    Type::Pointer { pointee, .. }
                    | Type::FixedArray {
                        element: pointee, ..
                    }
                    | Type::ArrayView { element: pointee }
                    | Type::ResizableArray { element: pointee }
                    | Type::Distinct {
                        underlying: pointee,
                        ..
                    },
                ) => walk(types, *pointee, visiting),
                Some(Type::FixedArraySymbolic {
                    element,
                    generic: None,
                    extent,
                    ..
                }) => extent.has_binder() || walk(types, *element, visiting),
                Some(Type::DependentMember(member)) => match member.base() {
                    DependentTypeMemberBase::Generic(_) => true,
                    DependentTypeMemberBase::Application(application) => {
                        walk(types, *application, visiting)
                    },
                },
                Some(Type::Procedure {
                    parameters,
                    returns,
                    ..
                }) => parameters
                    .iter()
                    .map(|p| p.ty)
                    .chain(returns.iter().copied())
                    .any(|ty| walk(types, ty, visiting)),
                Some(Type::Aggregate { arguments, .. }) => arguments
                    .iter()
                    .any(|argument| argument.retains_binder(|ty| walk(types, ty, visiting))),
                _ => false,
            }
        }
        walk(types, type_id, &mut BTreeSet::new())
    }

    /// `#type,distinct`: a nominal type that accepts fitting untyped
    /// constants through its representation; typed conversions stay explicit.
    pub const DISTINCT_VARIANT: u64 = 1;
    /// `#type,isa`: a nominal type that also converts to its underlying type.
    pub const ISA_VARIANT: u64 = 2;

    /// Visit the direct immutable value records named by this type. This
    /// does not follow aggregate member products or select their layout.
    pub(crate) fn visit_semantic_references(
        &self,
        mut visit: impl FnMut(crate::ConstantReference),
    ) {
        use crate::ConstantReference::{Constant, Type as ReferencedType};
        match self {
            Self::RecursiveAlias { pointee, .. } | Self::Pointer { pointee, .. } => {
                visit(ReferencedType(*pointee));
            },
            Self::FixedArray { element, .. }
            | Self::ArrayView { element }
            | Self::ResizableArray { element } => visit(ReferencedType(*element)),
            Self::FixedArraySymbolic {
                element, extent, ..
            } => {
                visit(ReferencedType(*element));
                let mut expressions = vec![extent];
                while let Some(expression) = expressions.pop() {
                    if let crate::ConstantExpressionKind::Resolved(value) = expression.kind() {
                        visit(Constant(*value));
                    }
                    expressions.extend(expression.children());
                }
            },
            Self::Distinct { underlying, .. } => visit(ReferencedType(*underlying)),
            Self::Procedure {
                parameters,
                returns,
                generic_parameters,
                specialization_key,
                ..
            } => {
                for entry in specialization_key {
                    visit(ReferencedType(match &entry.value {
                        ProcedureSpecializationValue::Type(ty) => *ty,
                        ProcedureSpecializationValue::Value(value) => value.ty,
                    }));
                }
                for parameter in parameters {
                    visit(ReferencedType(parameter.ty));
                }
                for &ty in returns {
                    visit(ReferencedType(ty));
                }
                for generic in generic_parameters {
                    generic.visit_value_inputs(&mut visit);
                }
            },
            Self::Aggregate { arguments, .. } => {
                for argument in arguments {
                    for ty in argument.local_types() {
                        visit(ReferencedType(ty));
                    }
                    if let AggregateArgument::Value(value) = argument
                        && let Some(id) = value.constant()
                    {
                        visit(Constant(id));
                    } else if let AggregateArgument::Constant(value) = argument {
                        value.visit_semantic_references(&mut visit);
                    }
                }
            },
            Self::DependentMember(member) => {
                if let DependentTypeMemberBase::Application(application) = member.base() {
                    visit(ReferencedType(*application));
                }
            },
            Self::Error
            | Self::Null
            | Self::Parameter { .. }
            | Self::Unknown { .. }
            | Self::UntypedInteger
            | Self::UntypedFloat
            | Self::Primitive(_) => {},
        }
    }

    /// The immediate type whose storage is embedded in this value. This follows
    /// representation, not reflection: a view stores a descriptor and a procedure
    /// value stores a callable address, not its elements or signature operands.
    /// An aggregate owns its by-value edges in its selected field publication.
    pub fn embedded_storage_type(&self) -> Option<TypeId> {
        match self {
            Self::FixedArray { element, .. } | Self::FixedArraySymbolic { element, .. } => {
                Some(*element)
            },
            Self::Distinct { underlying, .. } => Some(*underlying),
            Self::Error
            | Self::Null
            | Self::Unknown { .. }
            | Self::RecursiveAlias { .. }
            | Self::Parameter { .. }
            | Self::DependentMember(_)
            | Self::UntypedInteger
            | Self::UntypedFloat
            | Self::Primitive(_)
            | Self::Pointer { .. }
            | Self::ArrayView { .. }
            | Self::ResizableArray { .. }
            | Self::Procedure { .. }
            | Self::Aggregate { .. } => None,
        }
    }
    /// The pointer type of an address without a declared pointee, such as a
    /// data-image relocation. Its storage is a pointer; it has no typed load.
    pub fn erased_pointer(mut intern: impl FnMut(Self) -> TypeId) -> TypeId {
        let pointee = intern(Self::Primitive(PrimitiveType::Void));
        intern(Self::Pointer {
            pointee,
            typed: false,
        })
    }

    /// Follow one structural role within this selected type record.
    ///
    /// This neither selects aggregate members nor resolves a nominal's source.
    /// A value-valued slot has no type child, even when its storage contains a
    /// Type elsewhere.
    pub fn child_type(&self, role: crate::TypeChildRole) -> Option<TypeId> {
        use crate::TypeChildRole as Role;
        match (self, role) {
            (record, Role::PointerPointee) => record.pointer_parts().map(|(pointee, _)| pointee),
            (
                Self::FixedArray { element, .. }
                | Self::FixedArraySymbolic { element, .. }
                | Self::ArrayView { element }
                | Self::ResizableArray { element },
                Role::ArrayElement,
            ) => Some(*element),
            (Self::Distinct { underlying, .. }, Role::DistinctUnderlying) => Some(*underlying),
            (Self::DependentMember(member), Role::DependentApplication) => match member.base() {
                DependentTypeMemberBase::Application(ty) => Some(*ty),
                DependentTypeMemberBase::Generic(_) => None,
            },
            (Self::Aggregate { arguments, .. }, Role::AggregateArgument(index)) => {
                match arguments.get(index)? {
                    AggregateArgument::Type(ty) => Some(*ty),
                    _ => None,
                }
            },
            (
                Self::Aggregate { arguments, .. },
                Role::AggregatePackElement { argument, element },
            ) => {
                let AggregateArgument::TypePack(elements) = arguments.get(argument)? else {
                    return None;
                };
                elements.get(element).copied()
            },
            (Self::Procedure { parameters, .. }, Role::ProcedureParameter(index)) => {
                parameters.get(index).map(|parameter| parameter.ty)
            },
            (Self::Procedure { returns, .. }, Role::ProcedureReturn(index)) => {
                returns.get(index).copied()
            },
            (
                Self::Procedure {
                    generic_parameters, ..
                },
                Role::GenericParameter(index),
            ) => generic_parameters.get(index)?.ty,
            (
                Self::Procedure {
                    generic_parameters, ..
                },
                Role::GenericTypeSet { parameter, member },
            ) => {
                let GenericRestriction::TypeSet { types, .. } =
                    generic_parameters.get(parameter)?.restriction.as_ref()?
                else {
                    return None;
                };
                types.get(member).copied()
            },
            (
                Self::Procedure {
                    specialization_key, ..
                },
                Role::ProcedureSpecialization(slot),
            ) => specialization_key.iter().find_map(|specialization| {
                if specialization.slot != slot {
                    return None;
                }
                match &specialization.value {
                    ProcedureSpecializationValue::Type(ty) => Some(*ty),
                    ProcedureSpecializationValue::Value(_) => None,
                }
            }),
            _ => None,
        }
    }

    /// Visit the type IDs directly retained by this type.
    ///
    /// This does not inspect aggregate member records; callers choose whether
    /// those source-owned edges belong to their operation.
    pub fn for_each_direct_type_child(&self, mut visit: impl FnMut(TypeId)) {
        match self {
            Self::Error
            | Self::Null
            | Self::Parameter { .. }
            | Self::Unknown { .. }
            | Self::UntypedInteger
            | Self::UntypedFloat
            | Self::Primitive(_) => {},
            Self::DependentMember(member) => {
                if let DependentTypeMemberBase::Application(application) = member.base() {
                    visit(*application);
                }
            },
            Self::RecursiveAlias { pointee, .. }
            | Self::Pointer { pointee, .. }
            | Self::FixedArray {
                element: pointee, ..
            }
            | Self::FixedArraySymbolic {
                element: pointee, ..
            }
            | Self::ArrayView { element: pointee }
            | Self::ResizableArray { element: pointee } => visit(*pointee),
            Self::Procedure {
                parameters,
                returns,
                generic_parameters,
                specialization_key,
                ..
            } => {
                for parameter in parameters {
                    visit(parameter.ty);
                }
                for ty in returns {
                    visit(*ty);
                }
                for parameter in generic_parameters {
                    if let Some(ty) = parameter.ty {
                        visit(ty);
                    }
                    if let Some(GenericRestriction::TypeSet { types, .. }) = &parameter.restriction
                    {
                        for ty in types {
                            visit(*ty);
                        }
                    }
                }
                for specialization in specialization_key {
                    match &specialization.value {
                        ProcedureSpecializationValue::Type(ty) => visit(*ty),
                        ProcedureSpecializationValue::Value(value) => visit(value.ty),
                    }
                }
            },
            Self::Aggregate { arguments, .. } => {
                for argument in arguments {
                    argument.local_types().for_each(&mut visit);
                    if let AggregateArgument::Constant(crate::ConstantValue::Type(ty)) = argument {
                        visit(*ty);
                    }
                }
            },
            Self::Distinct { underlying, .. } => visit(*underlying),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_type_children_include_dependent_application_roots() {
        let application = TypeId(73);
        let ty = Type::DependentMember(
            DependentTypeMember::for_application(application, "Applied", vec!["Member".into()])
                .expect("nonempty dependent member path"),
        );
        let mut children = Vec::new();
        ty.for_each_direct_type_child(|child| children.push(child));
        assert_eq!(children, [application]);
    }

    #[test]
    fn primitive_integer_representations_cover_declared_widths() {
        jai_base::run_on_compiler_stack(|| {
            let target = TargetSpec::linux_x86_64();
            let cases: &[(PrimitiveType, u16, bool)] = &[
                (PrimitiveType::U8, 8, false),
                (PrimitiveType::U16, 16, false),
                (PrimitiveType::U32, 32, false),
                (PrimitiveType::U64, 64, false),
                (PrimitiveType::U128, 128, false),
                (PrimitiveType::S8, 8, true),
                (PrimitiveType::S16, 16, true),
                (PrimitiveType::S32, 32, true),
                (PrimitiveType::S64, 64, true),
                (PrimitiveType::S128, 128, true),
            ];
            for &(primitive, bits, signed) in cases {
                assert_eq!(
                    primitive.integer_representation(&target),
                    Some(IntegerRepresentation { bits, signed }),
                    "{primitive:?}"
                );
            }
        });
    }

    #[test]
    fn fixed_width_alias_representations_ignore_target_integer_size() {
        jai_base::run_on_compiler_stack(|| {
            for int_size in [4, 1u64 << 13, 1u64 << 63] {
                let target = TargetSpec::with_layout(
                    crate::Target::LinuxX64,
                    TargetSpec::linux_x86_64().layout().with_int_size(int_size),
                )
                .unwrap();
                assert_eq!(
                    PrimitiveType::S64.integer_representation(&target),
                    Some(IntegerRepresentation {
                        bits: 64,
                        signed: true
                    })
                );
                assert_eq!(
                    PrimitiveType::U64.integer_representation(&target),
                    Some(IntegerRepresentation {
                        bits: 64,
                        signed: false
                    })
                );
            }
        });
    }

    #[test]
    fn primitive_integer_representations_reject_non_integer_primitives() {
        jai_base::run_on_compiler_stack(|| {
            let target = TargetSpec::linux_x86_64();
            for primitive in [
                PrimitiveType::Void,
                PrimitiveType::Bool,
                PrimitiveType::F32,
                PrimitiveType::F64,
                PrimitiveType::String,
                PrimitiveType::Type,
                PrimitiveType::Any,
                PrimitiveType::Code,
                PrimitiveType::CodeNode,
            ] {
                assert_eq!(
                    primitive.integer_representation(&target),
                    None,
                    "{primitive:?}"
                );
            }
        });
    }
}
