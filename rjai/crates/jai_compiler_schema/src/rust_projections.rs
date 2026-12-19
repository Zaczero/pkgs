//! Rust source generated from the compiler schema for the crates that own each
//! projection: build options, reflection and code-tree tables, and phase and
//! node-kind encodings.

use crate::artifacts::generated_source_marker;
use crate::schema::{
    DefaultValue, EnumValue, Field, JaiType, Owner, Schema, resolved_enum_discriminants,
};

/// Named operator codes are nonnegative syntax values. The public signed
/// enum also admits unnamed sentinels, which are not syntax operators.
pub(crate) fn generate_operator_types(schema: &Schema) -> String {
    use std::fmt::Write;
    let mut output = generated_source_marker(schema);
    let operators = schema
        .enums
        .iter()
        .find(|e| e.name == "Operator_Type")
        .unwrap();
    for (member, value) in resolved_enum_discriminants(&operators.values) {
        writeln!(output, "pub(super) const {}: u32 = {value};", member.name).unwrap();
    }
    output
}

/// Generate the Rust storage declaration and defaults for the engine-owned
/// BuildOptions record. The schema remains the field-order and default source;
/// policy methods stay handwritten in jai_engine.
pub fn generate_engine_build_options(schema: &Schema) -> String {
    let records = schema
        .records
        .iter()
        .filter(|record| record.rust_name.is_some())
        .collect::<Vec<_>>();
    let fields = records
        .iter()
        .flat_map(|record| {
            record
                .fields
                .iter()
                .filter(|field| field.owner == Some(Owner::Engine))
        })
        .collect::<Vec<_>>();
    let enum_names = fields
        .iter()
        .filter_map(|field| match &field.jai {
            JaiType::Named(name)
                if schema
                    .enums
                    .iter()
                    .any(|definition| definition.qualified_name() == *name) =>
            {
                Some(name.as_str())
            },
            _ => None,
        })
        .collect::<std::collections::BTreeSet<_>>();
    let mut output = String::new();
    for name in enum_names {
        let definition = schema
            .enums
            .iter()
            .find(|definition| definition.qualified_name() == name)
            .unwrap();
        let rust_name = fields
            .iter()
            .find_map(|field| {
                matches!(&field.jai, JaiType::Named(field_name) if field_name == name)
                    .then_some(field.rust.as_str())
            })
            .unwrap();
        if definition.flags {
            emit_open_flags(
                &mut output,
                rust_name,
                definition.backing.as_ref().unwrap(),
                &definition.values,
            );
        } else {
            emit_rust_enum(
                &mut output,
                rust_name,
                definition.backing.as_ref(),
                &definition.values,
            );
        }
    }

    for field in &fields {
        match &field.jai {
            JaiType::InlineEnum {
                backing,
                flags,
                values,
                ..
            } if *flags => {
                emit_open_flags(&mut output, &field.rust, backing, values);
            },
            JaiType::InlineEnum {
                backing,
                flags: false,
                values,
                ..
            } => emit_rust_enum(&mut output, &field.rust, Some(backing.as_ref()), values),
            _ => {},
        }
    }
    for field in &fields {
        if let JaiType::FixedArray(element, length) = &field.jai
            && matches!(element.as_ref(), JaiType::U8)
        {
            emit_fixed_byte_array_serde(&mut output, field, *length);
        }
    }

    for record in &records {
        let rust_name = record
            .rust_name
            .as_deref()
            .expect("selected records have Rust names");
        let record_fields = record
            .fields
            .iter()
            .filter(|field| field.owner == Some(Owner::Engine))
            .collect::<Vec<_>>();
        let derive_default = record_fields.iter().all(|field| is_type_default(field));
        output.push_str(if derive_default {
            "#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]\n"
        } else {
            "#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]\n"
        });
        output.push_str(&format!("pub struct {rust_name} {{\n"));
        for field in &record_fields {
            let field_name = field.rust_name.as_deref().unwrap_or(&field.name);
            if field_name != field.name {
                output.push_str(&format!("    #[serde(rename = {:?})]\n", field.name));
            }
            if matches!(
                &field.jai,
                JaiType::FixedArray(element, _) if matches!(element.as_ref(), JaiType::U8)
            ) {
                output.push_str(&format!(
                    "    #[serde(with = {:?})]\n",
                    fixed_byte_array_serde_module(field)
                ));
            }
            output.push_str(&format!("    pub {field_name}: {},\n", field.rust));
        }
        output.push_str("}\n\n");
        if !derive_default {
            output.push_str(&format!(
                "impl Default for {rust_name} {{ fn default() -> Self {{ Self {{\n"
            ));
            for field in &record_fields {
                let field_name = field.rust_name.as_deref().unwrap_or(&field.name);
                output.push_str(&format!("        {field_name}: {},\n", rust_default(field)));
            }
            output.push_str("    } } }\n\n");
        }
        if record.name == "Build_Options" {
            output.push_str("/// Ordered field names from the canonical Build_Options schema.\n");
            output.push_str("pub const BUILD_OPTIONS_FIELDS: &[&str] = &[\n");
            for field in &record_fields {
                output.push_str(&format!("    {:?},\n", field.name));
            }
            output.push_str("];\n");
            output.push_str("\npub fn visit_build_options_fields(value: &BuildOptions, mut visit: impl FnMut(&str)) {\n");
            for field in &record_fields {
                let field_name = field.rust_name.as_deref().unwrap_or(&field.name);
                output.push_str(&format!(
                    "    let _ = &value.{field_name}; visit({:?});\n",
                    field.name
                ));
            }
            output.push_str("}\n");
        }
    }
    output
}

fn emit_rust_enum(
    output: &mut String,
    rust_name: &str,
    backing: Option<&JaiType>,
    values: &[crate::schema::EnumValue],
) {
    let backing = backing.map_or("i64", rust_integer_type);
    if values.iter().any(|value| value.name.contains('_')) {
        output.push_str("#[expect(non_camel_case_types, reason = \"variant names mirror the compiler API schema\")]\n");
    }
    output.push_str(&format!(
        "#[repr({backing})]\n#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]\npub enum {rust_name} {{\n"
    ));
    for (value, discriminant) in resolved_enum_discriminants(values) {
        output.push_str(&format!("    {} = {discriminant},\n", value.name));
    }
    output.push_str("}\n\n");
    output.push_str(&format!(
        "impl {rust_name} {{ pub const fn as_str(self) -> &'static str {{ match self {{\n"
    ));
    for value in values {
        output.push_str(&format!(
            "            Self::{} => {:?},\n",
            value.name,
            value.name.to_ascii_lowercase()
        ));
    }
    output.push_str("        } } }\n\n");
}

/// Reflected masks retain unknown bits. Request masks instead require validation
/// at the ABI boundary (see `emit_compiler_api_flags`).
fn emit_open_flags(output: &mut String, name: &str, backing: &JaiType, values: &[EnumValue]) {
    use std::fmt::Write as _;
    let storage = rust_integer_type(backing);
    writeln!(
        output,
        "jai_base::reflected_flags! {{
    pub struct {name}: {storage} {{"
    )
    .unwrap();
    for (flag, value) in resolved_enum_discriminants(values) {
        assert!(
            crate::validation::fits_enum_backing(backing, value),
            "{name} discriminant {value} does not fit {storage}"
        );
        writeln!(output, "        const {} = {value};", flag.name).unwrap();
    }
    output.push_str("    }\n}\n\n");
}

fn rust_integer_type(backing: &JaiType) -> &'static str {
    match backing {
        JaiType::U8 => "u8",
        JaiType::U16 => "u16",
        JaiType::S32 => "i32",
        JaiType::U32 => "u32",
        JaiType::U64 => "u64",
        JaiType::S64 => "i64",
        _ => unreachable!("enum backing is validated as an integer"),
    }
}

fn fixed_byte_array_serde_module(field: &Field) -> String {
    format!(
        "{}_serde",
        field.rust_name.as_deref().unwrap_or(&field.name)
    )
}

// Preserve the guest's schema-sized array contract; a Vec accepts lengths the
// Jai field cannot represent.
fn emit_fixed_byte_array_serde(output: &mut String, field: &Field, length: usize) {
    let module = fixed_byte_array_serde_module(field);
    output.push_str(&format!(
        "mod {module} {{\n\
         \x20   use serde::de::{{Error as _, IgnoredAny, SeqAccess, Visitor}};\n\
         \x20   use serde::{{Deserializer, Serializer}};\n\
         \x20   use std::fmt;\n\
         \x20   pub fn serialize<S>(value: &[u8; {length}], serializer: S) -> Result<S::Ok, S::Error>\n\
         \x20   where S: Serializer {{\n\
         \x20       serializer.collect_seq(value.iter())\n\
         \x20   }}\n\
         \x20   pub fn deserialize<'de, D>(deserializer: D) -> Result<[u8; {length}], D::Error>\n\
         \x20   where D: Deserializer<'de> {{\n\
         \x20       struct FixedByteArrayVisitor;\n\
         \x20       impl<'de> Visitor<'de> for FixedByteArrayVisitor {{\n\
         \x20           type Value = [u8; {length}];\n\
         \x20           fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {{\n\
         \x20               write!(formatter, \"a sequence of exactly {length} bytes\")\n\
         \x20           }}\n\
         \x20           fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>\n\
         \x20           where A: SeqAccess<'de> {{\n\
         \x20               let mut values = [0u8; {length}];\n\
         \x20               for (index, value) in values.iter_mut().enumerate() {{\n\
         \x20                   *value = sequence.next_element()?.ok_or_else(|| A::Error::invalid_length(index, &self))?;\n\
         \x20               }}\n\
         \x20               if sequence.next_element::<IgnoredAny>()?.is_some() {{\n\
         \x20                   return Err(A::Error::invalid_length({length} + 1, &self));\n\
         \x20               }}\n\
         \x20               Ok(values)\n\
         \x20           }}\n\
         \x20       }}\n\
         \x20       deserializer.deserialize_tuple({length}, FixedByteArrayVisitor)\n\
         \x20   }}\n\
         }}\n\n"
    ));
}

pub fn generate_code_tree_fields(schema: &Schema) -> String {
    let mut output = generated_source_marker(schema);
    output.push_str(
        "pub mod code_tree_schema {\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct NodeType { pub name: &'static str, pub base: bool, pub kind: Option<&'static str> }\npub const NODE_TYPES: &[NodeType] = &[\n",
    );
    for code_node in &schema.code_node_types {
        output.push_str(&format!(
            "NodeType {{ name: {:?}, base: {}, kind: {:?} }},\n",
            code_node.name, code_node.base, code_node.kind
        ));
    }
    output.push_str("];\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct Member { pub record: &'static str, pub node_kind: Option<&'static str>, pub base: bool, pub name: &'static str }\npub const MEMBERS: &[Member] = &[\n");
    for node in &schema.code_node_types {
        for member in code_node_members(schema, &node.name) {
            output.push_str(&format!(
                "Member {{ record: {:?}, node_kind: {:?}, base: {}, name: {:?} }},\n",
                node.name, node.kind, node.base, member
            ));
        }
    }
    output
        .push_str("];\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub enum FieldOperation {\n");
    let mut operations = Vec::new();
    for field in &schema.code_fields {
        if !operations
            .iter()
            .any(|operation: &&str| *operation == field.operation)
        {
            operations.push(field.operation.as_str());
            output.push_str(&format!(
                "    {},\n",
                field_operation_variant_name(&field.operation)
            ));
        }
    }
    output.push_str("}\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct Field { pub name: &'static str, pub node_kind: Option<&'static str>, pub operation: FieldOperation }\npub const FIELDS: &[Field] = &[\n");
    for field in &schema.code_fields {
        output.push_str(&format!(
            "Field {{ name: {:?}, node_kind: {:?}, operation: FieldOperation::{} }},\n",
            field.name,
            field.node_kind,
            field_operation_variant_name(&field.operation)
        ));
    }
    output.push_str("];\n\
        pub fn field(name: &str, kind: Option<&str>) -> Option<&'static Field> {\n\
        \x20   kind.and_then(|kind| FIELDS.iter().find(|field| field.name == name && field.node_kind == Some(kind)))\n\
        \x20       .or_else(|| FIELDS.iter().find(|field| field.name == name && field.node_kind.is_none()))\n\
        }\n}\n");
    output
}

pub fn generate_code_tree_roles(schema: &Schema) -> String {
    let mut output = generated_source_marker(schema);
    output.push_str(
        "pub mod code_tree_roles {\n\
        pub fn role(kind: &str, name: &str) -> Option<crate::CodeChildRole> {\n\
        \x20   use crate::CodeChildRole as Role;\n\
        \x20   Some(match (kind, name) {\n",
    );
    for field in &schema.code_fields {
        if let (Some(kind), Some(role)) = (&field.node_kind, field.child_role) {
            output.push_str(&format!(
                "        ({kind:?}, {:?}) => Role::{role:?},\n",
                field.name
            ));
        }
    }
    output.push_str("        _ => return None,\n    })\n}\n}\n");
    output
}

fn field_operation_variant_name(name: &str) -> String {
    name.split('_')
        .map(|part| {
            let mut characters = part.chars();
            let mut result = String::new();
            if let Some(first) = characters.next() {
                result.push(first.to_ascii_uppercase());
                result.extend(characters);
            }
            result
        })
        .collect()
}

fn code_node_members(schema: &Schema, record: &str) -> Vec<String> {
    fn declared_members(source: &str) -> Vec<String> {
        let parsed = jai_parse::parse(jai_base::FileId(0), source.as_bytes());
        crate::record_fields::declared_fields(&parsed)
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    let source = schema
        .module_declarations
        .iter()
        .find(|source| crate::validation::module_declaration_name(source) == Some(record));
    let Some(source) = source else {
        return Vec::new();
    };
    let direct = declared_members(source);
    if !direct.is_empty() {
        return direct;
    }
    let Some((_, alias)) = source.split_once("::") else {
        return direct;
    };
    let alias = alias.trim().trim_end_matches(';').trim();
    schema
        .module_declarations
        .iter()
        .find(|source| crate::validation::module_declaration_name(source) == Some(alias))
        .map_or(direct, |source| declared_members(source))
}

/// Generate CodeTree's typed storage for the anonymous `Code_Node.node_flags`
/// enum_flags field from its canonical schema entry.
pub fn generate_code_node_flags(schema: &Schema) -> String {
    let field = schema
        .code_fields
        .iter()
        .find(|field| field.name == "node_flags" && field.node_kind.is_none())
        .expect("Code_Node.node_flags field");
    let mut output = generated_source_marker(schema);
    write_inline_code_flags(&mut output, "CodeNodeFlags", &field.jai);
    output.pop();
    output
}

fn write_inline_code_flags(output: &mut String, name: &str, jai: &JaiType) {
    let JaiType::InlineEnum {
        backing,
        flags: true,
        values,
        ..
    } = jai
    else {
        panic!("{name} requires an inline enum_flags");
    };
    assert_eq!(backing.as_ref(), &JaiType::U32, "{name} uses u32 storage");
    emit_open_flags(output, name, backing, values);
}

/// Generate the Rust flag types and constants used to project Code metadata
/// from the same fields and enums exposed by the Compiler module.
pub fn generate_code_node_data_flags(schema: &Schema) -> String {
    let mut output = generated_source_marker(schema);
    for field in &schema.code_fields {
        // The operation identifies the flag domain even when the record has
        // several masks (e.g. if_flags and static_if_flags on Code_If).
        if matches!(field.jai, JaiType::InlineEnum { flags: true, .. }) {
            if field.operation != "node_flags" {
                let name = format!(
                    "Code{}",
                    rust_variant_name(&field.operation.to_ascii_uppercase())
                );
                write_inline_code_flags(&mut output, &name, &field.jai);
            }
            continue;
        }
        let enum_prefix = match field.operation.as_str() {
            "directive_scope_type" => Some("DIRECTIVE_SCOPE_TYPE"),
            "expression_query_kind" => Some("EXPRESSION_QUERY_KIND"),
            "type_query_kind" => Some("TYPE_QUERY_KIND"),
            _ => None,
        };
        if let Some(prefix) = enum_prefix
            && let JaiType::InlineEnum {
                backing,
                flags: false,
                values,
                ..
            } = &field.jai
            && matches!(backing.as_ref(), JaiType::U32)
        {
            for (value, discriminant) in resolved_enum_discriminants(values) {
                let value_number =
                    u32::try_from(discriminant).expect("Code metadata fits its u32 backing");
                output.push_str(&format!(
                    "pub const {prefix}_{}: u32 = {value_number};\n",
                    value.name
                ));
            }
        }
    }
    for definition in &schema.enums {
        if definition.qualified_name() == "Code_Block.Block_Type" {
            for (value, discriminant) in resolved_enum_discriminants(&definition.values) {
                let tag = u32::try_from(discriminant).expect("block type fits its u32 backing");
                output.push_str(&format!(
                    "pub const BLOCK_TYPE_{}: u32 = {tag};\n",
                    value.name
                ));
            }
            continue;
        }
        let (name, backing) = match definition.name.as_str() {
            "Compiler_Procedure_Flags" => ("CodeProcedureFlags", JaiType::U64),
            "For_Flags" => ("CodeForFlags", JaiType::U8),
            _ => continue,
        };
        assert!(definition.flags, "{name} requires an enum_flags");
        assert_eq!(
            definition.backing.as_ref(),
            Some(&backing),
            "{name} backing changed",
        );
        emit_open_flags(&mut output, name, &backing, &definition.values);
    }
    let bake_type = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Code_Directive_Bake_Type")
        .expect("Code_Directive_Bake_Type");
    for (enum_value, discriminant) in resolved_enum_discriminants(&bake_type.values) {
        let value =
            u8::try_from(discriminant).expect("bake type discriminants fit their u8 backing");
        output.push_str(&format!(
            "pub const CODE_DIRECTIVE_BAKE_TYPE_{}: u8 = {value};\n",
            enum_value.name
        ));
    }
    output
}

fn code_node_kind_values(schema: &Schema) -> Vec<(&str, u8)> {
    let definition = schema
        .enums
        .iter()
        .find(|definition| {
            definition.owner.as_deref() == Some("Code_Node") && definition.name == "Kind"
        })
        .expect("Code_Node.Kind enum");
    for required in [
        "UNINITIALIZED",
        "BLOCK",
        "LITERAL",
        "IDENT",
        "UNARY_OPERATOR",
        "BINARY_OPERATOR",
        "PROCEDURE_BODY",
        "PROCEDURE_CALL",
        "CONTEXT",
        "WHILE",
        "IF",
        "LOOP_CONTROL",
        "CASE",
        "RETURN",
        "FOR",
        "TYPE_DEFINITION",
        "TYPE_INSTANTIATION",
        "ENUM",
        "PROCEDURE_HEADER",
        "STRUCT",
        "COMMA_SEPARATED_ARGUMENTS",
        "EXTRACT",
        "DIRECTIVE_BYTES",
        "MAKE_VARARGS",
        "DECLARATION",
        "CAST",
        "DIRECTIVE_IMPORT",
        "DIRECTIVE_THIS",
        "DIRECTIVE_THROUGH",
        "DIRECTIVE_LOAD",
        "DIRECTIVE_RUN",
        "DIRECTIVE_CODE",
        "DIRECTIVE_POKE_NAME",
        "ASM",
        "DIRECTIVE_BAKE",
        "DIRECTIVE_MODIFY",
        "DIRECTIVE_LIBRARY",
        "EXPRESSION_QUERY",
        "PUSH_CONTEXT",
        "NOTE",
        "DIRECTIVE_PLACE",
        "DIRECTIVE_SCOPE",
        "TYPE_QUERY",
        "DIRECTIVE_LOCATION",
        "DIRECTIVE_MODULE_PARAMETERS",
        "DIRECTIVE_ADD_CONTEXT",
        "DIRECTIVE_COMPILE_TIME",
        "COMPOUND_DECLARATION",
        "DEFER",
        "USING",
        "PLACEHOLDER",
        "DIRECTIVE_INSERT",
        "DIRECTIVE_PROCEDURE_NAME",
        "DIRECTIVE_WILDCARD",
        "DIRECTIVE_EXISTS",
        "DIRECTIVE_CONTEXT_TYPE",
        "RESOLVED_OVERLOAD",
        "DIRECTIVE_OVERLAY",
    ] {
        assert!(
            definition.values.iter().any(|value| value.name == required),
            "Code_Node.Kind is missing {required}"
        );
    }
    let mut discriminants = std::collections::BTreeSet::new();
    resolved_enum_discriminants(&definition.values)
        .map(|(value, discriminant)| {
            assert!(
                (0..=i64::from(u8::MAX)).contains(&discriminant),
                "Code_Node.Kind value {} has out-of-range discriminant {discriminant}",
                value.name
            );
            assert!(
                discriminants.insert(discriminant),
                "Code_Node.Kind repeats discriminant {discriminant}"
            );
            (value.name.as_str(), discriminant as u8)
        })
        .collect()
}

pub(crate) fn rust_variant_name(name: &str) -> String {
    name.split('_')
        .map(|part| {
            let mut characters = part.chars();
            let mut result = String::new();
            if let Some(first) = characters.next() {
                result.push(first);
                result.extend(characters.map(|character| character.to_ascii_lowercase()));
            }
            result
        })
        .collect()
}

fn rust_code_node_kind_pattern(name: &str) -> String {
    match name {
        "UNINITIALIZED" => "CodeNodeKind::Extension { .. }".to_owned(),
        "PLACEHOLDER" => "CodeNodeKind::Placeholder".to_owned(),
        "COMPOUND_DECLARATION" => "CodeNodeKind::CompoundDeclaration".to_owned(),
        "ASM" => "CodeNodeKind::Assembly".to_owned(),
        "CONTEXT" => "CodeNodeKind::Context".to_owned(),
        "LOOP_CONTROL" => "CodeNodeKind::Break".to_owned(),
        "TYPE_DEFINITION" => "CodeNodeKind::Type".to_owned(),
        "COMMA_SEPARATED_ARGUMENTS" => "CodeNodeKind::Aggregate".to_owned(),
        "EXTRACT" => "CodeNodeKind::Extract".to_owned(),
        "MAKE_VARARGS" => "CodeNodeKind::MakeVarargs".to_owned(),
        "RESOLVED_OVERLOAD" => "CodeNodeKind::ResolvedOverload".to_owned(),
        "DIRECTIVE_RUN" => "CodeNodeKind::Directive(DirectiveKind::Run)".to_owned(),
        "DIRECTIVE_CODE" => "CodeNodeKind::Directive(DirectiveKind::Code)".to_owned(),
        "DIRECTIVE_INSERT" => "CodeNodeKind::Directive(DirectiveKind::Insert)".to_owned(),
        "DIRECTIVE_MODIFY" => "CodeNodeKind::Directive(DirectiveKind::Modify)".to_owned(),
        "DIRECTIVE_LOCATION" => "CodeNodeKind::Directive(DirectiveKind::Location)".to_owned(),
        "DIRECTIVE_BAKE" => "CodeNodeKind::Directive(DirectiveKind::BakeArguments)".to_owned(),
        "DIRECTIVE_BYTES" => "CodeNodeKind::Directive(DirectiveKind::Bytes)".to_owned(),
        "DIRECTIVE_IMPORT" => "CodeNodeKind::Directive(DirectiveKind::Import)".to_owned(),
        "DIRECTIVE_THIS" => "CodeNodeKind::Directive(DirectiveKind::This)".to_owned(),
        "DIRECTIVE_THROUGH" => "CodeNodeKind::Directive(DirectiveKind::Through)".to_owned(),
        "DIRECTIVE_LOAD" => "CodeNodeKind::Directive(DirectiveKind::Load)".to_owned(),
        "DIRECTIVE_LIBRARY" => "CodeNodeKind::Directive(DirectiveKind::Library)".to_owned(),
        "DIRECTIVE_PROCEDURE_NAME" => {
            "CodeNodeKind::Directive(DirectiveKind::ProcedureName)".to_owned()
        },
        "DIRECTIVE_POKE_NAME" => "CodeNodeKind::Directive(DirectiveKind::PokeName)".to_owned(),
        "DIRECTIVE_OVERLAY" => "CodeNodeKind::Directive(DirectiveKind::Overlay)".to_owned(),
        "DIRECTIVE_EXISTS" => "CodeNodeKind::Directive(DirectiveKind::Exists)".to_owned(),
        "DIRECTIVE_MODULE_PARAMETERS" => {
            "CodeNodeKind::Directive(DirectiveKind::ModuleParameters)".to_owned()
        },
        "DIRECTIVE_ADD_CONTEXT" => "CodeNodeKind::Directive(DirectiveKind::AddContext)".to_owned(),
        "DIRECTIVE_PLACE" => "CodeNodeKind::Directive(DirectiveKind::Place)".to_owned(),
        "DIRECTIVE_SCOPE" => "CodeNodeKind::Directive(DirectiveKind::ScopeModule)".to_owned(),
        "DIRECTIVE_COMPILE_TIME" => {
            "CodeNodeKind::Directive(DirectiveKind::CompileTime)".to_owned()
        },
        "DIRECTIVE_WILDCARD" => "CodeNodeKind::Directive(DirectiveKind::Placeholder)".to_owned(),
        "DIRECTIVE_CONTEXT_TYPE" => "CodeNodeKind::Directive(DirectiveKind::Context)".to_owned(),
        _ => format!("CodeNodeKind::{}", rust_variant_name(name)),
    }
}

pub(crate) fn code_node_kind_has_no_canonical_projection(name: &str) -> bool {
    matches!(name, "UNINITIALIZED")
}

pub(crate) fn code_node_kind_schema_tag(kind: &str) -> Option<&'static str> {
    Some(match kind {
        "Declaration" => "DECLARATION",
        "Ident" => "IDENT",
        "ProcedureHeader" => "PROCEDURE_HEADER",
        "ProcedureBody" => "PROCEDURE_BODY",
        "ProcedureCall" => "PROCEDURE_CALL",
        "BinaryOperator" => "BINARY_OPERATOR",
        "UnaryOperator" => "UNARY_OPERATOR",
        "Literal" => "LITERAL",
        "Struct" => "STRUCT",
        "Enum" => "ENUM",
        "Type" => "TYPE_DEFINITION",
        "TypeInstantiation" => "TYPE_INSTANTIATION",
        "Block" => "BLOCK",
        "Line" => "UNINITIALIZED",
        "CompoundDeclaration" => "COMPOUND_DECLARATION",
        "Note" => "NOTE",
        "If" => "IF",
        "Case" => "CASE",
        "While" => "WHILE",
        "For" => "FOR",
        "Return" => "RETURN",
        "Break" | "Continue" | "Remove" => "LOOP_CONTROL",
        "Defer" => "DEFER",
        "Placeholder" => "PLACEHOLDER",
        "Extract" => "EXTRACT",
        "Context" => "CONTEXT",
        "ResolvedOverload" => "RESOLVED_OVERLOAD",
        "MakeVarargs" => "MAKE_VARARGS",
        "Subscript" => "BINARY_OPERATOR",
        "Cast" => "CAST",
        "Aggregate" => "COMMA_SEPARATED_ARGUMENTS",
        "Assembly" => "ASM",
        "Using" => "USING",
        "PushContext" => "PUSH_CONTEXT",
        "ExpressionQuery" => "EXPRESSION_QUERY",
        "TypeQuery" => "TYPE_QUERY",
        "Directive::Run" => "DIRECTIVE_RUN",
        "Directive::Code" => "DIRECTIVE_CODE",
        "Directive::Insert" => "DIRECTIVE_INSERT",
        "Directive::Modify" => "DIRECTIVE_MODIFY",
        "Directive::Location" | "Directive::CallerLocation" => "DIRECTIVE_LOCATION",
        "Directive::BakeArguments" | "Directive::BakeConstants" => "DIRECTIVE_BAKE",
        "Directive::DynamicSpecialize" => "DIRECTIVE_BAKE",
        "Directive::Asm" => "ASM",
        "Directive::ProcedureName" => "DIRECTIVE_PROCEDURE_NAME",
        "Directive::PokeName" => "DIRECTIVE_POKE_NAME",
        "Directive::Overlay" => "DIRECTIVE_OVERLAY",
        "Directive::Exists" => "DIRECTIVE_EXISTS",
        "Directive::Bytes" => "DIRECTIVE_BYTES",
        "Directive::ModuleParameters" => "DIRECTIVE_MODULE_PARAMETERS",
        "Directive::AddContext" => "DIRECTIVE_ADD_CONTEXT",
        "Directive::If" | "Directive::Ifx" => "IF",
        "Directive::Import" => "DIRECTIVE_IMPORT",
        "Directive::This" => "DIRECTIVE_THIS",
        "Directive::Through" => "DIRECTIVE_THROUGH",
        "Directive::Load" => "DIRECTIVE_LOAD",
        "Directive::Library" | "Directive::ForeignLibrary" | "Directive::ForeignSystemLibrary" => {
            "DIRECTIVE_LIBRARY"
        },
        "Directive::Place" => "DIRECTIVE_PLACE",
        "Directive::ScopeFile" | "Directive::ScopeModule" | "Directive::ScopeExport" => {
            "DIRECTIVE_SCOPE"
        },
        "Directive::CompileTime" => "DIRECTIVE_COMPILE_TIME",
        "Directive::Placeholder" => "DIRECTIVE_WILDCARD",
        "Directive::Context" => "DIRECTIVE_CONTEXT_TYPE",
        "Extension" => "UNINITIALIZED",
        _ => return None,
    })
}

/// Generate `CompilationPhase`, the Rust side of Jai's `Compilation_Phase`,
/// so the discriminants and names a `Message_Phase` reports are the schema's.
pub fn generate_compilation_phase(schema: &Schema) -> String {
    let definition = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Compilation_Phase")
        .expect("Compilation_Phase enum");
    let values = definition
        .values
        .iter()
        .map(|value| {
            let discriminant = value
                .discriminant
                .expect("Compilation_Phase values carry explicit discriminants");
            (
                rust_variant_name(&value.name),
                value.name.as_str(),
                discriminant,
            )
        })
        .collect::<Vec<_>>();
    let mut output = generated_source_marker(schema);
    output.push_str(
        "/// Jai's `Compilation_Phase`: the phase a `Message_Phase` reports.\n\
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]\n\
pub enum CompilationPhase {\n",
    );
    for (variant, ..) in &values {
        output.push_str(&format!("    {variant},\n"));
    }
    output.push_str("}\n\nimpl CompilationPhase {\n    pub const fn value(self) -> u32 {\n        match self {\n");
    for (variant, _, discriminant) in &values {
        output.push_str(&format!("            Self::{variant} => {discriminant},\n"));
    }
    output.push_str(
        "        }\n    }\n\n    pub const fn name(self) -> &'static str {\n        match self {\n",
    );
    for (variant, name, _) in &values {
        output.push_str(&format!("            Self::{variant} => {name:?},\n"));
    }
    output.push_str("        }\n    }\n}\n");
    output
}

/// Generate the typed Rust projections of Jai's Report and Compiler message
/// enums so engine and VM code never dispatches on their integer ABI values.
pub fn generate_compiler_api_enums(schema: &Schema) -> String {
    let mut output = generated_source_marker(schema);
    for (source, name) in [
        ("Code_Literal_Value_Flags", "CodeLiteralValueFlags"),
        ("Intercept_Flags", "CompilerInterceptFlags"),
    ] {
        let flags = schema
            .enums
            .iter()
            .find(|en| en.name == source)
            .expect("Compiler flag enum");
        assert!(
            flags.flags && flags.backing == Some(JaiType::U64),
            "{source} requires u64 flags"
        );
        emit_open_flags(&mut output, name, &JaiType::U64, &flags.values);
    }
    let definitions = [
        (
            "Code_Literal_Value_Type",
            "LiteralCategory",
            "Discriminator for the active Code_Literal payload.",
        ),
        (
            "Report",
            "CompilerReportMode",
            "The schema-owned Jai `Report` mode, decoded to a typed value at the VM boundary.",
        ),
        (
            "Data_Segment_Index",
            "CompilerDataSegmentIndex",
            "The Compiler data segment selected for a global allocation.",
        ),
        (
            "Data_Segment_Characteristics",
            "CompilerDataSegmentCharacteristics",
            "Declared characteristics of a Compiler data segment.",
        ),
        (
            "Check_Mode",
            "CheckMode",
            "Severity of a named static check in a Compiler workspace.",
        ),
        (
            "Compiler_Workspace_Status",
            "CompilerWorkspaceStatus",
            "The schema-owned logical compiler status, independent of execution phase.",
        ),
    ]
    .into_iter()
    .map(|(jai_name, rust_name, documentation)| {
        let definition = schema
            .enums
            .iter()
            .find(|definition| definition.name == jai_name)
            .unwrap_or_else(|| panic!("{jai_name} enum"))
            .clone();
        (jai_name.to_owned(), rust_name, documentation, definition)
    })
    .chain([
        (
            "Message.kind".to_owned(),
            "CompilerMessageKind",
            "The canonical field-owned public Jai `Message.kind` tag.",
            crate::field_enums::field_enum(schema, "Message", "kind"),
        ),
        (
            "Message_Import.module_type".to_owned(),
            "CompilerModuleType",
            "The canonical field-owned public Jai `Message_Import.module_type` tag.",
            crate::field_enums::field_enum(schema, "Message_Import", "module_type"),
        ),
    ])
    .collect::<Vec<_>>();
    let message_records = compiler_message_record_names(schema);
    for (index, (jai_name, rust_name, documentation, definition)) in
        definitions.into_iter().enumerate()
    {
        if index > 0 {
            output.push('\n');
        }
        let backing = match &definition.backing {
            Some(ty) => rust_integer_type(ty),
            None => "i64",
        };
        if definition.flags {
            emit_compiler_api_flags(&mut output, &definition, backing, rust_name, documentation);
            continue;
        }
        let values = resolved_enum_discriminants(&definition.values)
            .map(|(value, discriminant)| (rust_variant_name(&value.name), discriminant))
            .collect::<Vec<_>>();
        let message_mapping = (jai_name == "Message.kind").then(|| {
            let mapping = definition
                .values
                .iter()
                .map(|value| {
                    (
                        rust_variant_name(&value.name),
                        compiler_message_record_name(&value.name, &message_records),
                    )
                })
                .collect::<Vec<_>>();
            let mapped = mapping
                .iter()
                .map(|(_, name)| *name)
                .collect::<std::collections::BTreeSet<_>>();
            let declared = message_records
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                mapped, declared,
                "every Compiler message record is selected by a message kind"
            );
            (mapping, message_records.clone())
        });
        output.push_str(&format!(
            "/// {documentation}\n\
#[repr({backing})]\n\
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]\n\
pub enum {rust_name} {{\n"
        ));
        for (variant, discriminant) in &values {
            output.push_str(&format!("    {variant} = {discriminant},\n"));
        }
        output.push_str("}\n\n");
        if backing == "u8" {
            output.push_str(&format!(
                "impl {rust_name} {{\n    pub const ALL: &'static [(Self, &'static str)] = &[\n"
            ));
            for value in &definition.values {
                output.push_str(&format!(
                    "        (Self::{}, {:?}),\n",
                    rust_variant_name(&value.name),
                    value.name
                ));
            }
            output.push_str("    ];\n}\n\n");
        }
        output.push_str(&format!(
            "impl {rust_name} {{\n    pub const fn abi_value(self) -> i64 {{\n        match self {{\n"
        ));
        for (variant, discriminant) in &values {
            output.push_str(&format!("            Self::{variant} => {discriminant},\n"));
        }
        output.push_str("        }\n    }\n");
        output.push_str(
            "\n    pub const fn from_abi_value(value: i64) -> Option<Self> {\n        match value {\n",
        );
        for (variant, discriminant) in &values {
            output.push_str(&format!(
                "            {discriminant} => Some(Self::{variant}),\n"
            ));
        }
        output.push_str("            _ => None,\n        }\n    }\n}\n");
        if let Some((mapping, records)) = message_mapping {
            output.push_str(
                "\nimpl CompilerMessageKind {\n    pub const fn record_name(self) -> &'static str {\n        match self {\n",
            );
            for (variant, name) in mapping {
                output.push_str(&format!("            Self::{variant} => {name:?},\n"));
            }
            output.push_str("        }\n    }\n}\n\n");
            output.push_str("pub const COMPILER_MESSAGE_RECORD_NAMES: &[&str] = &[\n");
            for name in records {
                output.push_str(&format!("    {name:?},\n"));
            }
            output.push_str("];\n");
        }
    }
    output
}

/// Closed flag set at the Compiler ABI boundary: unlike reflected Code bits,
/// unknown placement bits cannot be silently retained as a supported request.
fn emit_compiler_api_flags(
    output: &mut String,
    definition: &crate::EnumDef,
    backing: &str,
    name: &str,
    documentation: &str,
) {
    use std::fmt::Write as _;
    writeln!(output, "/// {documentation}\n#[repr(transparent)]\n#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]\npub struct {name}({backing});\n\nimpl {name} {{").unwrap();
    let mut mask = 0i64;
    for (flag, value) in resolved_enum_discriminants(&definition.values) {
        mask |= value;
        writeln!(output, "    pub const {}: Self = Self({value});", flag.name).unwrap();
    }
    writeln!(output, "\n    pub const fn abi_value(self) -> i64 {{ self.0 as i64 }}\n    pub const fn from_abi_value(value: i64) -> Option<Self> {{\n        if value & !{mask} == 0 {{ Some(Self(value as {backing})) }} else {{ None }}\n    }}\n    pub const fn contains(self, flags: Self) -> bool {{ self.0 & flags.0 == flags.0 }}\n}}\n\nimpl std::ops::BitOr for {name} {{\n    type Output = Self;\n    fn bitor(self, rhs: Self) -> Self {{ Self(self.0 | rhs.0) }}\n}}").unwrap();
}

fn compiler_message_record_names(schema: &Schema) -> Vec<&str> {
    let records = schema
        .records
        .iter()
        .map(|record| record.name.as_str())
        .filter(|name| *name == "Message" || name.starts_with("Message_"))
        .collect::<Vec<_>>();
    assert!(
        records.contains(&"Message"),
        "Compiler message records include the common Message base"
    );
    records
}

fn compiler_message_record_name<'a>(kind: &str, records: &[&'a str]) -> &'a str {
    let normalize = |name: &str| {
        name.bytes()
            .filter(|byte| byte.is_ascii_alphanumeric())
            .map(|byte| byte.to_ascii_uppercase())
            .collect::<Vec<_>>()
    };
    let normalized_kind = normalize(kind);
    records
        .iter()
        .copied()
        .find(|record| {
            record
                .strip_prefix("Message_")
                .is_some_and(|suffix| normalize(suffix) == normalized_kind)
        })
        .unwrap_or_else(|| {
            records
                .iter()
                .copied()
                .find(|name| *name == "Message")
                .expect("Compiler message records include the common Message base")
        })
}

/// Generate the `Code_Node.Kind` encoding used by CodeTree and its
/// worker transport. The Rust enum has a different order and represents
/// directive kinds as DirectiveKind payloads, so both mappings are emitted
/// from the schema rather than inferred from Rust declaration order.
pub fn generate_code_node_kind(schema: &Schema) -> String {
    let values = code_node_kind_values(schema);
    let mut output = generated_source_marker(schema);
    output.push_str(
        "#[derive(Clone, Copy, Debug, PartialEq, Eq)]\n\
pub enum JaiCodeNodeKindTag {\n",
    );
    for (name, _) in &values {
        output.push_str(&format!("    {},\n", rust_variant_name(name)));
    }
    output.push_str(
        "}\n\n\
impl JaiCodeNodeKindTag {\n\
    pub const fn from_value(value: u8) -> Option<Self> {\n\
        Some(match value {\n",
    );
    for (name, discriminant) in &values {
        output.push_str(&format!(
            "            {discriminant} => Self::{},\n",
            rust_variant_name(name)
        ));
    }
    output.push_str(
        "            _ => return None,\n\
        })\n\
    }\n\n\
    pub const fn value(self) -> u8 {\n\
        match self {\n",
    );
    for (name, discriminant) in &values {
        output.push_str(&format!(
            "            Self::{} => {discriminant},\n",
            rust_variant_name(name)
        ));
    }
    output.push_str(
        "        }\n\
    }\n\n\
    pub const fn name(self) -> &'static str {\n\
        match self {\n",
    );
    for (name, _) in &values {
        output.push_str(&format!(
            "            Self::{} => {:?},\n",
            rust_variant_name(name),
            name
        ));
    }
    output.push_str("        }\n    }\n\n    pub fn from_schema_kind(kind: &str) -> Option<Self> {\n        match kind {\n");
    let schema_kinds = schema
        .code_node_types
        .iter()
        .filter_map(|node| node.kind.as_deref())
        .collect::<std::collections::BTreeSet<_>>();
    for kind in schema_kinds {
        let Some(tag_name) = code_node_kind_schema_tag(kind) else {
            continue;
        };
        let (name, _) = values
            .iter()
            .find(|(name, _)| *name == tag_name)
            .unwrap_or_else(|| panic!("Code_Node.Kind is missing schema kind `{kind}`"));
        output.push_str(&format!(
            "            {:?} => Some(Self::{}),\n",
            kind,
            rust_variant_name(name)
        ));
    }
    output.push_str(
        "            _ => None,\n\
        }\n\
    }\n\n\
    pub const fn into_code_node_kind(self) -> Option<CodeNodeKind> {\n\
        match self {\n",
    );
    for (name, _) in &values {
        let tag = rust_variant_name(name);
        if code_node_kind_has_no_canonical_projection(name) {
            output.push_str(&format!("            Self::{tag} => None,\n"));
        } else {
            output.push_str(&format!(
                "            Self::{tag} => Some({}),\n",
                rust_code_node_kind_pattern(name)
            ));
        }
    }
    output.push_str(
        "        }\n\
    }\n\
}\n\n\
impl CodeNodeKind {\n\
    pub const fn jai_code_node_kind_tag(&self) -> JaiCodeNodeKindTag {\n\
        match self {\n",
    );
    for (pattern, tag) in [
        ("Declaration", "Declaration"),
        ("Ident", "Ident"),
        ("ProcedureHeader", "ProcedureHeader"),
        ("ProcedureBody", "ProcedureBody"),
        ("ProcedureCall", "ProcedureCall"),
        ("BinaryOperator", "BinaryOperator"),
        ("UnaryOperator", "UnaryOperator"),
        ("Literal", "Literal"),
        ("Struct", "Struct"),
        ("Enum", "Enum"),
        ("Type", "TypeDefinition"),
        ("TypeInstantiation", "TypeInstantiation"),
        ("Block", "Block"),
        ("Context", "Context"),
        ("Line", "Uninitialized"),
        ("CompoundDeclaration", "CompoundDeclaration"),
        ("Note", "Note"),
        ("If", "If"),
        ("Case", "Case"),
        ("While", "While"),
        ("For", "For"),
        ("Return", "Return"),
        ("Break", "LoopControl"),
        ("Continue", "LoopControl"),
        ("Remove", "LoopControl"),
        ("Defer", "Defer"),
        ("Placeholder", "Placeholder"),
        ("Extract", "Extract"),
        ("ResolvedOverload", "ResolvedOverload"),
        ("MakeVarargs", "MakeVarargs"),
        ("Subscript", "BinaryOperator"),
        ("Cast", "Cast"),
        ("Aggregate", "CommaSeparatedArguments"),
        ("Assembly", "Asm"),
        ("Using", "Using"),
        ("PushContext", "PushContext"),
        ("ExpressionQuery", "ExpressionQuery"),
        ("TypeQuery", "TypeQuery"),
    ] {
        output.push_str(&format!(
            "            CodeNodeKind::{pattern} => JaiCodeNodeKindTag::{tag},\n"
        ));
    }
    output.push_str(
        "            CodeNodeKind::Extension { .. } => JaiCodeNodeKindTag::Uninitialized,\n\
            CodeNodeKind::Directive(kind) => match kind {\n",
    );
    for (directive, tag) in [
        ("Run", "DirectiveRun"),
        ("Code", "DirectiveCode"),
        ("Insert", "DirectiveInsert"),
        ("Modify", "DirectiveModify"),
        ("Location", "DirectiveLocation"),
        ("CallerLocation", "DirectiveLocation"),
        ("BakeArguments", "DirectiveBake"),
        ("BakeConstants", "DirectiveBake"),
        ("DynamicSpecialize", "DirectiveBake"),
        ("Asm", "Asm"),
        ("ProcedureName", "DirectiveProcedureName"),
        ("PokeName", "DirectivePokeName"),
        ("Overlay", "DirectiveOverlay"),
        ("Exists", "DirectiveExists"),
        ("Bytes", "DirectiveBytes"),
        ("ModuleParameters", "DirectiveModuleParameters"),
        ("AddContext", "DirectiveAddContext"),
        ("If", "If"),
        ("Ifx", "If"),
        ("Import", "DirectiveImport"),
        ("This", "DirectiveThis"),
        ("Through", "DirectiveThrough"),
        ("Load", "DirectiveLoad"),
        ("Library", "DirectiveLibrary"),
        ("ForeignLibrary", "DirectiveLibrary"),
        ("ForeignSystemLibrary", "DirectiveLibrary"),
        ("Place", "DirectivePlace"),
        ("ScopeFile", "DirectiveScope"),
        ("ScopeModule", "DirectiveScope"),
        ("ScopeExport", "DirectiveScope"),
        ("CompileTime", "DirectiveCompileTime"),
        ("Placeholder", "DirectiveWildcard"),
        ("Context", "DirectiveContextType"),
    ] {
        output.push_str(&format!(
            "                DirectiveKind::{directive} => JaiCodeNodeKindTag::{tag},\n"
        ));
    }
    output.push_str(
        "                _ => JaiCodeNodeKindTag::Uninitialized,\n\
            },\n",
    );
    output.push_str(
        "        }\n\
    }\n\n\
    pub const fn jai_code_node_kind_value(&self) -> u8 {\n\
        self.jai_code_node_kind_tag().value()\n\
    }\n\n\
    pub const fn jai_code_node_kind_name(&self) -> &'static str {\n\
        self.jai_code_node_kind_tag().name()\n\
    }\n\
}\n",
    );
    output
}

fn is_type_default(field: &Field) -> bool {
    match field.default.as_ref() {
        None => true,
        Some(DefaultValue::Bool(value)) => !value,
        Some(DefaultValue::UInt(value)) => *value == 0,
        Some(DefaultValue::String(value)) => value.is_empty(),
        Some(DefaultValue::Strings(values)) => values.is_empty(),
        Some(DefaultValue::Enum(_)) => false,
        Some(DefaultValue::Flags(values)) => values.is_empty(),
        Some(DefaultValue::ZeroedFixedArray(_)) => true,
    }
}

fn rust_default(field: &Field) -> String {
    match field.default.as_ref() {
        Some(DefaultValue::String(value)) if field.rust == "Vec<u8>" => {
            rust_byte_vector(value.as_bytes())
        },
        Some(DefaultValue::String(value)) => format!("{value:?}.to_owned()"),
        Some(DefaultValue::Bool(value)) => value.to_string(),
        Some(DefaultValue::UInt(bits))
            if matches!(field.jai, JaiType::InlineEnum { flags: true, .. }) =>
        {
            format!("{}::from_bits_retain({bits})", field.rust)
        },
        Some(DefaultValue::UInt(value)) => value.to_string(),
        Some(DefaultValue::Strings(values)) if field.rust == "Vec<Vec<u8>>" => format!(
            "vec![{}]",
            values
                .iter()
                .map(|value| rust_byte_vector(value.as_bytes()))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Some(DefaultValue::Strings(values)) => format!(
            "vec![{}]",
            values
                .iter()
                .map(|value| format!("{value:?}.to_owned()"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Some(DefaultValue::Enum(value)) => format!("{}::{value}", field.rust),
        Some(DefaultValue::Flags(values)) => {
            if values.is_empty() {
                return "Default::default()".into();
            }
            values
                .iter()
                .map(|value| format!("{}::{value}", field.rust))
                .collect::<Vec<_>>()
                .join(" | ")
        },
        Some(DefaultValue::ZeroedFixedArray(count)) => format!("[0; {count}]"),
        None => "Default::default()".into(),
    }
}

fn rust_byte_vector(bytes: &[u8]) -> String {
    format!(
        "vec![{}]",
        bytes
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    )
}
