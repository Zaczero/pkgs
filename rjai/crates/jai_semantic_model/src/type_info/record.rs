//! The reflection record data model: identities, kinds, member and payload shapes.

pub use jai_base::TypeInfoId;

use crate::{AggregateMemberId, ConstId, ConstantValue, TypeId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeInfoKind {
    Error,
    Void,
    Bool,
    Integer,
    Float,
    String,
    Type,
    Any,
    Code,
    CodeNode,
    Pointer,
    Array,
    Struct,
    Enum,
    EnumFlags,
    Procedure,
    Variant,
    PolymorphicVariable,
}

impl TypeInfoKind {
    /// Select only the descriptor family; no denoted layout, member, default or
    /// reflection-content query is performed.
    pub fn for_type_record(
        ty: &crate::Type,
        aggregate_kind: impl FnOnce(crate::AggregateId) -> Option<crate::AggregateKind>,
    ) -> Option<Self> {
        use crate::{AggregateKind, PrimitiveType, Type};
        Some(match ty {
            Type::Primitive(PrimitiveType::Void) => Self::Void,
            Type::Primitive(PrimitiveType::Bool) => Self::Bool,
            Type::Primitive(PrimitiveType::F32 | PrimitiveType::F64) => Self::Float,
            Type::Primitive(PrimitiveType::String) => Self::String,
            Type::Primitive(PrimitiveType::Type) => Self::Type,
            Type::Primitive(PrimitiveType::Any) => Self::Any,
            Type::Primitive(PrimitiveType::Code) => Self::Code,
            Type::Primitive(PrimitiveType::CodeNode) => Self::CodeNode,
            Type::Primitive(_) => Self::Integer,
            Type::RecursiveAlias { .. } | Type::Pointer { .. } => Self::Pointer,
            Type::FixedArray { .. }
            | Type::FixedArraySymbolic { .. }
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => Self::Array,
            Type::Procedure { .. } => Self::Procedure,
            Type::Distinct { .. } => Self::Variant,
            Type::Aggregate { definition, .. } => match aggregate_kind(*definition)? {
                AggregateKind::Enum => Self::Enum,
                AggregateKind::EnumFlags => Self::EnumFlags,
                _ => Self::Struct,
            },
            Type::Parameter { .. } => Self::PolymorphicVariable,
            _ => return None,
        })
    }

    /// Preload tag; an error is not an encodable runtime type.
    pub const fn tag(self) -> Option<u32> {
        Some(match self {
            Self::Error => return None,
            Self::Integer => 0,
            Self::Float => 1,
            Self::Bool => 2,
            Self::String => 3,
            Self::Pointer => 4,
            Self::Procedure => 5,
            Self::Void => 6,
            Self::Struct => 7,
            Self::Array => 8,
            Self::Any => 10,
            Self::Enum | Self::EnumFlags => 11,
            Self::Type => 13,
            Self::Code | Self::CodeNode => 14,
            Self::Variant => 18,
            Self::PolymorphicVariable => 12,
        })
    }
}

/// Every Preload struct a reflection record is published as.
pub const TYPE_INFO_RECORD_NAMES: [&str; 11] = [
    "Type_Info",
    "Type_Info_Integer",
    "Type_Info_Float",
    "Type_Info_String",
    "Type_Info_Pointer",
    "Type_Info_Procedure",
    "Type_Info_Struct",
    "Type_Info_Array",
    "Type_Info_Enum",
    "Type_Info_Variant",
    "Type_Info_Any",
];

pub const TYPE_INFO_STRUCT_MEMBER_RECORD_NAME: &str = "Type_Info_Struct_Member";
pub const TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME: &str = "Type_Info_Tagged_Union_Binding";

// Every flag lookup in generation takes this closed schema vocabulary. The
// standalone owners are also selected by Preload's ABI reader; nested owners
// are already in the descriptor and auxiliary record inventory.
macro_rules! type_info_flag_schemas {
    (standalone: $($variant:ident => $name:literal),+;
     nested: $($nested_variant:ident => $owner:expr),+ $(,)?) => {
        #[derive(Clone, Copy)]
        pub(super) enum FlagSchema {
            $($variant,)+
            $($nested_variant,)+
        }

        impl FlagSchema {
            pub(super) const fn declaration(self) -> (&'static str, Option<&'static str>) {
                match self {
                    $(Self::$variant => ($name, None),)+
                    $(Self::$nested_variant => ($owner, Some("Flags")),)+
                }
            }
        }

        /// Standalone Preload enum owners read by Type_Info generation.
        pub const TYPE_INFO_FLAG_ENUM_NAMES: &[&str] = &[$($name),+];
    };
}

type_info_flag_schemas! {
    standalone:
        StructStatus => "Struct_Status_Flags",
        StructNontextual => "Struct_Nontextual_Flags",
        StructTextual => "Struct_Textual_Flags",
        EnumStatus => "Enum_Status_Flags",
        EnumType => "Enum_Type_Flags",
        Variant => "Type_Info_Variant_Flags";
    nested:
        StructMember => TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
        Procedure => TypeInfoKind::Procedure.record_name(),
}

impl TypeInfoKind {
    /// The Preload struct a record of this kind is published as; kinds with no
    /// payload beyond the header use `Type_Info` itself.
    pub const fn record_name(self) -> &'static str {
        match self {
            Self::Integer => "Type_Info_Integer",
            Self::Float => "Type_Info_Float",
            Self::String => "Type_Info_String",
            Self::Pointer => "Type_Info_Pointer",
            Self::Procedure => "Type_Info_Procedure",
            Self::Struct => "Type_Info_Struct",
            Self::Array => "Type_Info_Array",
            Self::Enum | Self::EnumFlags => "Type_Info_Enum",
            Self::Variant => "Type_Info_Variant",
            Self::PolymorphicVariable => "Type_Info",
            Self::Any => "Type_Info_Any",
            Self::Error | Self::Void | Self::Bool | Self::Type | Self::Code | Self::CodeNode => {
                "Type_Info"
            },
        }
    }

    /// The declared Preload struct used to encode a record of this kind.
    /// This is destination layout authority, not the type described by the
    /// Type_Info record.
    pub fn declared_record_type(
        self,
        find_canonical: impl FnOnce(crate::AggregateKind, &str) -> Option<crate::AggregateId>,
        find_type: impl FnOnce(&crate::Type) -> Option<TypeId>,
    ) -> Option<TypeId> {
        let definition = find_canonical(crate::AggregateKind::Struct, self.record_name())?;
        find_type(&crate::Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeInfoArrayKind {
    Fixed,
    View,
    Resizable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeInfoMember {
    pub name: String,
    pub ty: TypeInfoId,
    /// Internal source identity for an aggregate declaration, not a Jai record field.
    pub identity: Option<AggregateMemberId>,
    /// Preload's `s64`. An enum member stores its value here, so the field
    /// must hold negative values and the bit pattern of `u64` values past `s64`.
    pub offset_in_bytes: i64,
    /// Complete note source spellings, decoded when constructing Jai memory.
    pub notes: Vec<String>,
    /// Bits of Preload's `Type_Info_Struct_Member.Flags`.
    pub flags: u64,
    pub offset_into_constant_storage: Option<u64>,
}

/// One compile-time member value's slot in an aggregate's constant storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeInfoConstantStorageEntry {
    pub offset: u64,
    /// The width of the slot: the size of the compile-time value's type.
    pub size: u64,
    /// The type of the value stored in this slot.
    pub ty: TypeInfoId,
    pub value: TypeInfoConstant,
}

/// A value held in constant storage.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "Type_Info stores populated constant values inline; boxing would add an allocation per value slot."
)]
pub enum TypeInfoConstant {
    /// A `Type`, stored as a pointer to the record of the type it names.
    Type(TypeInfoId),
    Value(ConstantValue),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeInfoData {
    None,
    Integer {
        width: u16,
        signed: bool,
    },
    Float {
        width: u16,
    },
    Pointer {
        pointee: TypeInfoId,
        typed: bool,
    },
    Array {
        element_type: TypeInfoId,
        count: Option<u64>,
        array_kind: TypeInfoArrayKind,
    },
    /// A struct or union. A tagged union lists its tag first in `members`,
    /// and each binding names the member a tag value selects.
    Struct {
        members: Vec<TypeInfoMember>,
        parameters: Vec<TypeInfoMember>,
        specified_parameters: Vec<TypeInfoMember>,
        polymorph_source_struct: Option<TypeInfoId>,
        /// Bits of Preload's `Struct_Status_Flags`.
        status_flags: u64,
        /// Bits of Preload's `Struct_Nontextual_Flags`.
        nontextual_flags: u64,
        /// Bits of Preload's `Struct_Textual_Flags`.
        textual_flags: u64,
        /// Preload's signed `s32` alignment; -1 when this record has no layout.
        alignment: i32,
        constant_storage_size: u64,
        constant_storage: Vec<TypeInfoConstantStorageEntry>,
        /// Final member index and its tag constant value.
        tagged_union_bindings: Vec<(AggregateMemberId, ConstId)>,
    },
    Enum {
        names: Vec<String>,
        values: Vec<ConstantValue>,
        internal_type: TypeInfoId,
        /// Bits of Preload's `Enum_Status_Flags`.
        status_flags: u64,
        /// Bits of Preload's `Enum_Type_Flags`.
        enum_type_flags: u64,
    },
    Procedure {
        argument_types: Vec<TypeInfoId>,
        return_types: Vec<TypeInfoId>,
        /// Bits of Preload's `Type_Info_Procedure.Flags`.
        procedure_flags: u64,
    },
    Variant {
        variant_of: TypeInfoId,
        /// Bits of Preload's `Type_Info_Variant_Flags`.
        variant_flags: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypeInfoSource {
    pub ty: crate::SemanticTypeReference,
    pub target: crate::TargetSpec,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeInfo {
    pub id: TypeInfoId,
    pub source: TypeInfoSource,
    pub kind: TypeInfoKind,
    /// Whether this record represents its source type in reverse lookups.
    /// Associated procedure headers belong to declarations, not their shared signature.
    pub is_canonical: bool,
    /// Preload's `runtime_size`. A polymorph's source record has no layout of
    /// its own and stores -1.
    pub size: i64,
    pub align: u64,
    pub name: Option<String>,
    /// Complete note source spellings, decoded when constructing Jai memory.
    pub notes: Vec<String>,
    pub data: TypeInfoData,
}

impl TypeInfo {
    /// Preload records needed by the native encoder for this reflection record.
    ///
    /// Recursive `Type_Info` references are closed by the owning graph walk.
    /// Struct member and tagged-binding arrays also use their declared
    /// auxiliary element schemas, even when those arrays are empty.
    pub fn schema_record_names(&self) -> impl Iterator<Item = &'static str> {
        let kind_record = self.kind.record_name();
        let is_struct = matches!(&self.data, TypeInfoData::Struct { .. });
        std::iter::once("Type_Info")
            .chain((kind_record != "Type_Info").then_some(kind_record))
            .chain(is_struct.then_some(TYPE_INFO_STRUCT_MEMBER_RECORD_NAME))
            .chain(is_struct.then_some(TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME))
    }

    /// Whether this record's source type has a concrete target layout.
    ///
    /// Zero is a concrete size; only negative sizes denote no instance layout.
    pub const fn has_concrete_layout(&self) -> bool {
        self.size >= 0
    }

    /// Whether this is the declaration record shared by all instances of a
    /// polymorphic struct or union.
    pub fn is_polymorph_source(&self) -> bool {
        matches!(
            &self.data,
            TypeInfoData::Struct {
                parameters,
                polymorph_source_struct: None,
                ..
            } if !parameters.is_empty()
        )
    }
}

impl TypeInfoData {
    /// Direct descriptor references in declaration order, including repeated uses.
    pub fn referenced_type_infos(&self) -> impl Iterator<Item = TypeInfoId> {
        gen move {
            match self {
                Self::Pointer { pointee: ty, .. }
                | Self::Variant { variant_of: ty, .. }
                | Self::Array {
                    element_type: ty, ..
                }
                | Self::Enum {
                    internal_type: ty, ..
                } => yield *ty,
                Self::Struct {
                    members,
                    parameters,
                    specified_parameters,
                    polymorph_source_struct,
                    constant_storage,
                    ..
                } => {
                    for member in members.iter().chain(parameters).chain(specified_parameters) {
                        yield member.ty;
                    }
                    if let Some(source) = polymorph_source_struct {
                        yield *source;
                    }
                    for entry in constant_storage {
                        yield entry.ty;
                        if let TypeInfoConstant::Type(named) = entry.value {
                            yield named;
                        }
                    }
                },
                Self::Procedure {
                    argument_types,
                    return_types,
                    ..
                } => {
                    for &ty in argument_types.iter().chain(return_types) {
                        yield ty;
                    }
                },
                Self::None | Self::Integer { .. } | Self::Float { .. } => {},
            }
        }
    }
}
