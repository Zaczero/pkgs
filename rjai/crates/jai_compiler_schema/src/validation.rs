//! Structural validation of a parsed compiler schema.

use std::collections::BTreeSet;

use crate::error::ValidationError;
use crate::rust_projections::code_node_kind_schema_tag;
use crate::schema::{
    DefaultValue, Field, JaiType, Record, SCHEMA_ABI_VERSION, Schema, resolved_enum_discriminants,
};

/// Declared by Preload, which every program sees, so the schema names them
/// without declaring them. A test checks each against `modules/Preload`.
pub(crate) const PRELOAD_TYPE_NAMES: &[&str] = &["Type_Info", "Type_Info_Struct", "Any_Struct"];

/// Jai primitives the schema names through `JaiType::Named`. Their owner is
/// the compiler, which depends on this crate rather than the reverse.
const PRIMITIVE_TYPE_NAMES: &[&str] = &["int"];

pub fn validate(schema: &Schema) -> Result<(), ValidationError> {
    if schema.abi_version != SCHEMA_ABI_VERSION {
        return Err(ValidationError::AbiVersion(schema.abi_version));
    }
    let module_declaration_names = schema
        .module_declarations
        .iter()
        .filter_map(|declaration| module_declaration_name(declaration))
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    let declared_type_names = schema
        .records
        .iter()
        .map(|record| record.name.clone())
        .chain(
            schema
                .enums
                .iter()
                .map(crate::schema::EnumDef::qualified_name),
        )
        .chain(module_declaration_names.iter().cloned())
        .chain(PRELOAD_TYPE_NAMES.iter().map(|name| (*name).to_owned()))
        .chain(PRIMITIVE_TYPE_NAMES.iter().map(|name| (*name).to_owned()))
        .collect::<BTreeSet<_>>();
    let mut record_names = BTreeSet::new();
    for record in &schema.records {
        if !record_names.insert(&record.name) {
            return Err(ValidationError::DuplicateName {
                scope: "records".into(),
                name: record.name.clone(),
            });
        }
        let mut field_names = BTreeSet::new();
        for (index, field) in record.fields.iter().enumerate() {
            if !field_names.insert(&field.name) {
                return Err(ValidationError::DuplicateName {
                    scope: record.name.clone(),
                    name: field.name.clone(),
                });
            }
            if field.owner.is_none() {
                return Err(ValidationError::UnownedField {
                    record: record.name.clone(),
                    field: field.name.clone(),
                });
            }
            match &field.jai {
                JaiType::Named(ty) if !declared_type_names.contains(ty.as_str()) => {
                    return Err(ValidationError::UnresolvedType {
                        record: record.name.clone(),
                        field: field.name.clone(),
                        ty: ty.clone(),
                    });
                },
                JaiType::MemberType(referenced) => {
                    // A type_of member can be a preceding field in this
                    // record or an explicitly qualified field owner.
                    let previous = if let Some((owner, member)) = referenced.split_once('.') {
                        schema
                            .records
                            .iter()
                            .find(|candidate| candidate.name == owner)
                            .and_then(|candidate| {
                                candidate.fields.iter().find(|field| field.name == member)
                            })
                    } else {
                        record.fields[..index]
                            .iter()
                            .find(|candidate| candidate.name == *referenced)
                    };
                    let Some(previous) = previous else {
                        return Err(ValidationError::InvalidMemberType {
                            record: record.name.clone(),
                            field: field.name.clone(),
                            referenced: referenced.clone(),
                        });
                    };
                    if previous.rust != field.rust {
                        return Err(ValidationError::InvalidMemberType {
                            record: record.name.clone(),
                            field: field.name.clone(),
                            referenced: referenced.clone(),
                        });
                    }
                },
                JaiType::InlineEnum {
                    backing,
                    flags,
                    values,
                    ..
                } => validate_inline_enum(record, field, backing, *flags, values)?,
                JaiType::FixedArray(element, _) if !matches!(element.as_ref(), JaiType::U8) => {
                    return Err(ValidationError::UnsupportedFixedArrayElement {
                        record: record.name.clone(),
                        field: field.name.clone(),
                        ty: format!("{element:?}"),
                    });
                },
                _ => {},
            }
        }
    }
    // Reflection records describe values the compiler fills in, so only the
    // public records carry defaults.
    for record in &schema.records {
        for field in &record.fields {
            if !default_matches(&field.jai, field.default.as_ref()) {
                return Err(ValidationError::InvalidDefault {
                    record: record.name.clone(),
                    field: field.name.clone(),
                    expected: format!("{:?}", field.jai),
                });
            }
            validate_enum_default(schema, record, field)?;
        }
    }
    let mut enum_names = BTreeSet::new();
    for definition in &schema.enums {
        let qualified_name = definition.qualified_name();
        if !enum_names.insert(qualified_name.clone()) {
            return Err(ValidationError::DuplicateName {
                scope: "enums".into(),
                name: qualified_name.clone(),
            });
        }
        if let Some(backing) = &definition.backing
            && !matches!(
                backing,
                JaiType::U8
                    | JaiType::U16
                    | JaiType::S32
                    | JaiType::U32
                    | JaiType::U64
                    | JaiType::S64
            )
        {
            return Err(ValidationError::UnknownBackingType {
                enum_name: qualified_name.clone(),
                ty: format!("{backing:?}"),
            });
        }
        if definition.flags
            && !matches!(
                definition.backing.as_ref(),
                Some(JaiType::U8 | JaiType::U16 | JaiType::U32 | JaiType::U64)
            )
        {
            return Err(ValidationError::UnknownBackingType {
                enum_name: qualified_name.clone(),
                ty: definition
                    .backing
                    .as_ref()
                    .map_or_else(|| "none".to_owned(), |ty| format!("{ty:?}")),
            });
        }
        if qualified_name == "Operator_Type" {
            use jai_parse::operators::{UNNAMED_OPERATOR_TYPES, compiler_operator_member_spelling};
            for (member, value) in resolved_enum_discriminants(&definition.values) {
                if compiler_operator_member_spelling(&member.name).is_none()
                    || value < 128
                    || UNNAMED_OPERATOR_TYPES
                        .iter()
                        .any(|&(id, _)| value == i64::from(id))
                {
                    return Err(ValidationError::CodeFieldConsumerMismatch {
                        field: "operator_type".into(),
                        consumer: "Compiler operator spelling".into(),
                        expected: "named operator distinct from ASCII and unnamed syntax".into(),
                        actual: format!("{} :: {value}", member.name),
                    });
                }
            }
        }
        validate_enum_values(
            qualified_name,
            definition.backing.as_ref(),
            definition.flags,
            &definition.values,
        )?;
    }
    let enum_declaration_names = schema
        .enums
        .iter()
        .filter(|definition| definition.owner.is_none())
        .map(crate::schema::EnumDef::qualified_name)
        .collect::<BTreeSet<_>>();
    let mut code_node_names = BTreeSet::new();
    for code_node in &schema.code_node_types {
        if !code_node_names.insert(code_node.name.as_str()) {
            return Err(ValidationError::DuplicateName {
                scope: "code_node_types".into(),
                name: code_node.name.clone(),
            });
        }
        if !code_node.name.starts_with("Code_") {
            return Err(ValidationError::CodeNodeMissingDeclaration {
                name: code_node.name.clone(),
            });
        }
        if !module_declaration_names.contains(&code_node.name)
            && !enum_declaration_names.contains(&code_node.name)
        {
            return Err(ValidationError::CodeNodeMissingDeclaration {
                name: code_node.name.clone(),
            });
        }
        if let Some(kind) = &code_node.kind
            && code_node_kind_schema_tag(kind).is_none()
        {
            return Err(ValidationError::CodeNodeUnknownKind {
                name: code_node.name.clone(),
                kind: kind.clone(),
            });
        }
    }
    for name in module_declaration_names
        .iter()
        .chain(enum_declaration_names.iter())
        .filter(|name| name.starts_with("Code_"))
    {
        if !code_node_names.contains(name.as_str()) {
            return Err(ValidationError::CodeNodeNotCatalogued { name: name.clone() });
        }
    }
    let code_node_kinds = schema
        .code_node_types
        .iter()
        .filter_map(|node| node.kind.as_deref())
        .collect::<BTreeSet<_>>();
    for field in &schema.code_fields {
        let child_projection = matches!(field.operation.as_str(), "child" | "child_list");
        if child_projection != field.child_role.is_some()
            || child_projection && field.node_kind.is_none()
        {
            return Err(ValidationError::CodeFieldChildRoleMismatch {
                field: field.name.clone(),
                operation: field.operation.clone(),
            });
        }
        if let Some(kind) = field.node_kind.as_deref()
            && !code_node_kinds.contains(kind)
        {
            return Err(ValidationError::CodeFieldUnknownKind {
                field: field.name.clone(),
                kind: kind.to_owned(),
            });
        }
        if let (Some(kind), Some(role)) = (field.node_kind.as_deref(), field.child_role)
            && let Some(node) = jai_codetree::JaiCodeNodeKindTag::from_schema_kind(kind)
                .and_then(jai_codetree::JaiCodeNodeKindTag::into_code_node_kind)
            && !role.valid_for(&node)
        {
            return Err(ValidationError::CodeFieldConsumerMismatch {
                field: format!("{kind}.{}", field.name),
                consumer: "CodeTree child role".into(),
                expected: format!("a role valid for {kind}"),
                actual: format!("{role:?}"),
            });
        }
    }
    code_fields::validate_code_field_shapes(schema)?;
    let mut operation_names = BTreeSet::new();
    for operation in &schema.operations {
        if !operation_names.insert(&operation.name) {
            return Err(ValidationError::DuplicateName {
                scope: "operations".into(),
                name: operation.name.clone(),
            });
        }
        if operation.owner.is_none()
            || operation
                .emitted_target
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return Err(ValidationError::MissingOperationTarget {
                operation: operation.name.clone(),
            });
        }
    }
    Ok(())
}

fn validate_enum_default(
    schema: &Schema,
    record: &Record,
    field: &Field,
) -> Result<(), ValidationError> {
    let (values, flag_set) = match field.default.as_ref() {
        Some(DefaultValue::Enum(value)) => (vec![value.as_str()], false),
        Some(DefaultValue::Flags(values)) => {
            (values.iter().map(String::as_str).collect::<Vec<_>>(), true)
        },
        _ => return Ok(()),
    };
    let (enum_name, definition_values, definition_flags) = match &field.jai {
        JaiType::Named(enum_name) => {
            let Some(definition) = schema
                .enums
                .iter()
                .find(|definition| definition.qualified_name() == *enum_name)
            else {
                return Err(ValidationError::EnumDefaultForNonEnum {
                    record: record.name.clone(),
                    field: field.name.clone(),
                    ty: enum_name.clone(),
                });
            };
            (
                enum_name.clone(),
                definition.values.iter().collect::<Vec<_>>(),
                definition.flags,
            )
        },
        JaiType::InlineEnum { flags, values, .. } => {
            (field.name.clone(), values.iter().collect(), *flags)
        },
        JaiType::MemberType(referenced) => {
            let Some(previous) = record
                .fields
                .iter()
                .take_while(|candidate| candidate.name != field.name)
                .find(|candidate| candidate.name == *referenced)
            else {
                return Err(ValidationError::InvalidMemberType {
                    record: record.name.clone(),
                    field: field.name.clone(),
                    referenced: referenced.clone(),
                });
            };
            match &previous.jai {
                JaiType::InlineEnum { flags, values, .. } => {
                    (referenced.clone(), values.iter().collect(), *flags)
                },
                JaiType::MemberType(_) => {
                    let Some((name, values, flags)) =
                        resolved_member_enum(record, previous, schema)
                    else {
                        return Err(ValidationError::EnumDefaultForNonEnum {
                            record: record.name.clone(),
                            field: field.name.clone(),
                            ty: format!("{:?}", previous.jai),
                        });
                    };
                    (name, values, flags)
                },
                JaiType::Named(name) => {
                    let Some(definition) = schema
                        .enums
                        .iter()
                        .find(|definition| definition.qualified_name() == *name)
                    else {
                        return Err(ValidationError::EnumDefaultForNonEnum {
                            record: record.name.clone(),
                            field: field.name.clone(),
                            ty: name.clone(),
                        });
                    };
                    (
                        name.clone(),
                        definition.values.iter().collect(),
                        definition.flags,
                    )
                },
                _ => {
                    return Err(ValidationError::EnumDefaultForNonEnum {
                        record: record.name.clone(),
                        field: field.name.clone(),
                        ty: format!("{:?}", previous.jai),
                    });
                },
            }
        },
        _ => {
            return Err(ValidationError::EnumDefaultForNonEnum {
                record: record.name.clone(),
                field: field.name.clone(),
                ty: format!("{:?}", field.jai),
            });
        },
    };
    if flag_set && !definition_flags {
        return Err(ValidationError::EnumDefaultForNonEnum {
            record: record.name.clone(),
            field: field.name.clone(),
            ty: enum_name,
        });
    }
    for value in values {
        if !definition_values
            .iter()
            .any(|candidate| candidate.name == value)
        {
            return Err(ValidationError::UnknownEnumDefault {
                record: record.name.clone(),
                field: field.name.clone(),
                value: value.to_owned(),
            });
        }
    }
    Ok(())
}

fn resolved_member_enum<'a>(
    record: &'a Record,
    field: &'a Field,
    schema: &'a Schema,
) -> Option<(String, Vec<&'a crate::schema::EnumValue>, bool)> {
    let JaiType::MemberType(referenced) = &field.jai else {
        return None;
    };
    let previous = record
        .fields
        .iter()
        .take_while(|candidate| candidate.name != field.name)
        .find(|candidate| candidate.name == *referenced)?;
    match &previous.jai {
        JaiType::InlineEnum { flags, values, .. } => {
            Some((referenced.clone(), values.iter().collect(), *flags))
        },
        JaiType::MemberType(_) => resolved_member_enum(record, previous, schema),
        JaiType::Named(name) => {
            let definition = schema
                .enums
                .iter()
                .find(|definition| definition.qualified_name() == *name)?;
            Some((
                name.clone(),
                definition.values.iter().collect(),
                definition.flags,
            ))
        },
        _ => None,
    }
}

fn validate_inline_enum(
    record: &Record,
    field: &Field,
    backing: &JaiType,
    flags: bool,
    values: &[crate::schema::EnumValue],
) -> Result<(), ValidationError> {
    let enum_name = format!("{}.{}", record.name, field.name);
    if !matches!(
        backing,
        JaiType::U8 | JaiType::U16 | JaiType::S32 | JaiType::U32 | JaiType::U64 | JaiType::S64
    ) || (flags
        && !matches!(
            backing,
            JaiType::U8 | JaiType::U16 | JaiType::U32 | JaiType::U64
        ))
    {
        return Err(ValidationError::UnknownBackingType {
            enum_name,
            ty: format!("{backing:?}"),
        });
    }
    validate_enum_values(enum_name, Some(backing), flags, values)
}

fn validate_enum_values(
    enum_name: String,
    backing: Option<&JaiType>,
    flags: bool,
    values: &[crate::schema::EnumValue],
) -> Result<(), ValidationError> {
    let mut names = BTreeSet::new();
    let mut discriminants = BTreeSet::new();
    for (value, discriminant) in resolved_enum_discriminants(values) {
        if !names.insert(&value.name) {
            return Err(ValidationError::DuplicateEnumValue {
                enum_name: enum_name.clone(),
                name: value.name.clone(),
            });
        }
        if !discriminants.insert(discriminant) {
            return Err(ValidationError::DiscriminantCollision {
                enum_name: enum_name.clone(),
                discriminant,
            });
        }
        if let Some(backing) = backing
            && !fits_enum_backing(backing, discriminant)
        {
            return Err(ValidationError::InvalidEnumDiscriminant {
                enum_name: enum_name.clone(),
                name: value.name.clone(),
                discriminant,
                backing: format!("{backing:?}"),
            });
        }
        if flags
            && !value.discriminant.is_some_and(|discriminant| {
                discriminant == 0 || (discriminant > 0 && (discriminant as u64).is_power_of_two())
            })
        {
            return Err(ValidationError::InvalidFlagDiscriminant {
                enum_name: enum_name.clone(),
                name: value.name.clone(),
                discriminant: value.discriminant,
            });
        }
    }
    Ok(())
}

pub(crate) fn fits_enum_backing(backing: &JaiType, value: i64) -> bool {
    match backing {
        JaiType::U8 => (0..=i64::from(u8::MAX)).contains(&value),
        JaiType::U16 => (0..=i64::from(u16::MAX)).contains(&value),
        JaiType::S32 => (i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(&value),
        JaiType::U32 => (0..=i64::from(u32::MAX)).contains(&value),
        JaiType::U64 => value >= 0,
        JaiType::S64 => true,
        _ => false,
    }
}

fn default_matches(ty: &JaiType, default: Option<&DefaultValue>) -> bool {
    match (ty, default) {
        (
            JaiType::Named(_)
            | JaiType::InlineEnum { flags: false, .. }
            | JaiType::MemberType(_)
            | JaiType::Pointer(_)
            | JaiType::DynamicArray(_)
            | JaiType::Slice(_),
            None | Some(DefaultValue::Enum(_)) | Some(DefaultValue::Flags(_)),
        ) => true,
        (JaiType::InlineEnum { flags: true, .. }, Some(DefaultValue::Flags(_))) => true,
        (JaiType::String, Some(DefaultValue::String(_)))
        | (JaiType::Bool, Some(DefaultValue::Bool(_))) => true,
        (JaiType::U16, Some(DefaultValue::UInt(value))) if *value <= u16::MAX as u64 => true,
        (JaiType::U8, Some(DefaultValue::UInt(value))) if *value <= u8::MAX as u64 => true,
        (JaiType::S32, Some(DefaultValue::UInt(value))) if *value <= i32::MAX as u64 => true,
        (JaiType::U32, Some(DefaultValue::UInt(value))) if *value <= u32::MAX as u64 => true,
        (
            JaiType::InlineEnum {
                flags: true,
                backing,
                ..
            },
            Some(DefaultValue::UInt(value)),
        ) if matches!(backing.as_ref(), JaiType::U32) && *value <= u32::MAX as u64 => true,
        (JaiType::U64, Some(DefaultValue::UInt(_))) => true,
        (JaiType::S64, Some(DefaultValue::UInt(value))) if *value <= i64::MAX as u64 => true,
        (JaiType::FixedArray(_, count), Some(DefaultValue::ZeroedFixedArray(default_count)))
            if count == default_count =>
        {
            true
        },
        (JaiType::FixedArray(..), None)
        | (JaiType::StringArray, Some(DefaultValue::Strings(_))) => true,
        _ => false,
    }
}

pub(crate) fn module_declaration_head(declaration: &str) -> Option<&str> {
    declaration
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("//"))
}

pub(crate) fn module_declaration_name(declaration: &str) -> Option<&str> {
    let line = module_declaration_head(declaration)?;
    let line = line.strip_prefix("#no_context ").unwrap_or(line);
    let separator = line.find("::")?;
    let name = line[..separator].trim();
    (!name.is_empty()
        && name
            .chars()
            .all(|character| character == '_' || character.is_ascii_alphanumeric()))
    .then_some(name)
}

mod code_fields;
