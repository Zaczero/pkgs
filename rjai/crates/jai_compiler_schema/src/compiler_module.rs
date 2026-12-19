//! The generated Jai `Compiler` module, the schema's Jai-side projection.

use crate::artifacts::generated_source_marker;
use crate::schema::{
    DefaultValue, EnumDef, Field, JaiType, Record, Schema, resolved_enum_discriminants,
};
use crate::validation::module_declaration_head;

/// An enum as Jai source declares it, for the Compiler module and for checking
/// that Preload's copy of a `preload` enum matches the schema.
pub fn enum_declaration(definition: &EnumDef) -> String {
    let implicit_flags = definition.flags
        && definition.values.iter().enumerate().all(|(index, value)| {
            u32::try_from(index)
                .ok()
                .and_then(|shift| 1_i64.checked_shl(shift))
                == value.discriminant
        });
    let body = resolved_enum_discriminants(&definition.values)
        .map(|(value, discriminant)| {
            if definition.preload && (value.discriminant.is_none() || implicit_flags) {
                format!("    {};\n", value.name)
            } else {
                format!("    {} :: {};\n", value.name, discriminant)
            }
        })
        .collect::<String>();
    format!(
        "{} :: {}{} {{\n{}}}\n",
        definition.name,
        if definition.flags {
            "enum_flags"
        } else {
            "enum"
        },
        definition
            .backing
            .as_ref()
            .map(|ty| format!(" {}", jai_type(ty)))
            .unwrap_or_default(),
        body
    )
}

pub fn generate_jai_module(schema: &Schema) -> String {
    let no_context = |declaration: &str| {
        module_declaration_head(declaration).is_some_and(|head| head.starts_with("#no_context "))
    };
    let mut output = format!("{}#scope_export;\n\n", generated_source_marker(schema));
    for declaration in schema
        .module_declarations
        .iter()
        .filter(|declaration| !no_context(declaration))
    {
        let mut source = expand_associated_enums(schema, declaration);
        initialize_code_node_kind(schema, &mut source);
        output.push_str(&source);
        output.push_str("\n\n");
    }
    for definition in schema
        .enums
        .iter()
        .filter(|definition| !definition.preload && definition.owner.is_none())
    {
        output.push_str(&enum_declaration(definition));
        output.push('\n');
    }
    if let Some(operator_type) = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Operator_Type")
    {
        output.push_str(&operator_to_string_declaration(operator_type));
        output.push('\n');
    }
    for record in schema
        .records
        .iter()
        .filter(|record| !record.inline && !record.name.contains('.'))
    {
        output.push_str(&record_declaration(schema, record));
        output.push('\n');
    }
    for operation in &schema.operations {
        let declaration = format!(
            "#no_context {} :: {} #compiler;",
            operation.name, operation.signature
        );
        output.push_str(&declaration);
        output.push('\n');
        for overload in &operation.overloads {
            output.push_str(&format!(
                "#no_context {} :: {} #compiler;\n",
                operation.name, overload
            ));
        }
    }
    for declaration in schema
        .module_declarations
        .iter()
        .filter(|declaration| no_context(declaration))
    {
        output.push_str(declaration);
        output.push('\n');
    }
    output.push('\n');
    output.push_str(include_str!("utilities.jai"));
    output
}

fn expand_associated_enums(schema: &Schema, declaration: &str) -> String {
    let mut source = declaration.to_owned();
    if !declaration.contains("// @schema:") {
        return source;
    }
    let owner =
        crate::validation::module_declaration_name(declaration).expect("associated enum owner");
    for definition in schema
        .enums
        .iter()
        .filter(|e| e.owner.as_deref() == Some(owner))
    {
        let marker = format!("    // @schema:{}", definition.qualified_name());
        let nested = enum_declaration(definition)
            .lines()
            .map(|line| format!("    {line}\n"))
            .collect::<String>();
        source = source.replace(&marker, &nested);
    }
    source
}

// Concrete syntax records own their discriminator. Derive the initializer
// from the same mapping used by the VM when it reads a fresh node's tag.
fn initialize_code_node_kind(schema: &Schema, declaration: &mut String) {
    let Some(name) = crate::validation::module_declaration_name(declaration) else {
        return;
    };
    let Some(kind) = schema
        .code_node_types
        .iter()
        .find(|node| node.name == name)
        .and_then(|node| node.kind.as_deref())
    else {
        return;
    };
    let parsed = jai_parse::parse(jai_base::FileId(0), declaration.as_bytes());
    let Some((_, Some(base))) = crate::record_fields::declared_fields(&parsed)
        .into_iter()
        .next()
    else {
        // Type aliases inherit the target record's initializer.
        return;
    };
    let range = parsed.tree.span(base);
    let end = range.end as usize;
    assert_eq!(
        &declaration[range.start as usize..end],
        "Code_Node",
        "{name} base"
    );
    let tag =
        crate::rust_projections::code_node_kind_schema_tag(kind).expect("validated Code kind");
    declaration.insert_str(end, &format!(" = .{{kind = .{tag}}}"));
}

fn record_declaration(schema: &Schema, record: &Record) -> String {
    let name = record.name.rsplit('.').next().expect("record name");
    let mut body = String::new();
    for nested in schema.records.iter().filter(|nested| {
        nested
            .name
            .rsplit_once('.')
            .is_some_and(|(owner, _)| owner == record.name)
    }) {
        for line in record_declaration(schema, nested).lines() {
            body.push_str("    ");
            body.push_str(line);
            body.push('\n');
        }
    }
    for field in &record.fields {
        let inline_record = match &field.jai {
            JaiType::Named(name) => schema
                .records
                .iter()
                .find(|candidate| candidate.inline && candidate.name == *name),
            _ => None,
        };
        if let Some(inline_record) = inline_record {
            body.push_str(&format!(
                "    {}{}: struct {{\n",
                if field.using_as {
                    "using #as "
                } else if field.using {
                    "using "
                } else {
                    ""
                },
                field.name,
            ));
            for nested in &inline_record.fields {
                body.push_str("        ");
                body.push_str(&jai_field_declaration(nested));
                body.push('\n');
            }
            body.push_str("    };\n");
        } else {
            body.push_str("    ");
            body.push_str(&jai_field_declaration(field));
            body.push('\n');
        }
    }
    format!("{name} :: struct {{\n{body}}}\n")
}

fn jai_field_declaration(field: &Field) -> String {
    let mut declaration = format!(
        "{}{}: {}",
        if field.using_as {
            "using #as "
        } else if field.using {
            "using "
        } else {
            ""
        },
        field.name,
        jai_type(&field.jai)
    );
    if let Some(default) = &field.default {
        declaration.push_str(" = ");
        declaration.push_str(&jai_default(default, &field.jai));
    }
    declaration.push(';');
    declaration
}

fn jai_default(default: &DefaultValue, field_type: &JaiType) -> String {
    match default {
        DefaultValue::String(value) => jai_parse::quote_string_literal(value.as_bytes()),
        DefaultValue::Bool(value) => value.to_string(),
        DefaultValue::UInt(value) => value.to_string(),
        DefaultValue::Strings(values) => {
            let values = values
                .iter()
                .map(|value| jai_parse::quote_string_literal(value.as_bytes()))
                .collect::<Vec<_>>()
                .join(", ");
            if values.is_empty() {
                "string.[]".into()
            } else {
                format!("string.[{values}]")
            }
        },
        DefaultValue::Enum(value) => format!(".{value}"),
        DefaultValue::Flags(values) if values.is_empty() => "0".into(),
        DefaultValue::Flags(values) => format!(".{}", values.join(" | .")),
        DefaultValue::ZeroedFixedArray(count) => {
            let JaiType::FixedArray(element, length) = field_type else {
                unreachable!("zeroed fixed-array defaults are schema-validated")
            };
            assert_eq!(count, length, "fixed-array defaults are schema-validated");
            assert!(
                matches!(element.as_ref(), JaiType::U8),
                "fixed-byte-array defaults are schema-validated"
            );
            let mut values = String::new();
            for index in 0..*count {
                if index > 0 {
                    values.push_str(", ");
                }
                values.push('0');
            }
            format!(".[{values}]")
        },
    }
}

fn operator_to_string_declaration(definition: &EnumDef) -> String {
    let printable_ascii = (b' '..127).collect::<Vec<_>>();
    // Jai string literals have static backing; a view returned from this
    // function must not point into a local fixed-array initializer.
    let printable_ascii_string = printable_ascii
        .iter()
        .map(|byte| char::from(*byte))
        .collect::<String>();
    let mut cases = String::new();
    for value in &definition.values {
        let spelling = jai_parse::operators::compiler_operator_member_spelling(&value.name)
            .expect("Operator_Type members have a Jai operator spelling");
        cases.push_str(&format!(
            "        case .{}; return {:?};\n",
            value.name, spelling
        ));
    }
    for (id, spelling) in jai_parse::operators::UNNAMED_OPERATOR_TYPES {
        cases.push_str(&format!("        case {id}; return {spelling:?};\n"));
    }
    format!(
        "operator_to_string :: (op: {}) -> string {{\n\
             \x20   operator_ascii_characters := {:?};\n\
             \x20   code := cast(s64) op;\n\
             \x20   if code >= #char \" \" && code < 127 {{\n\
             \x20       result: string;\n\
             \x20       result.data = operator_ascii_characters.data + (code - #char \" \");\n\
             \x20       result.count = 1;\n\
             \x20       return result;\n\
             \x20   }}\n\
             \x20   if op == {{\n\
             {cases}\
             \x20       case; return \"\";\n\
             \x20   }}\n\
             \x20   return \"\";\n\
           }}\n",
        definition.name, printable_ascii_string,
    )
}

pub(crate) fn jai_type(ty: &JaiType) -> String {
    match ty {
        JaiType::String => "string".into(),
        JaiType::Bool => "bool".into(),
        JaiType::U8 => "u8".into(),
        JaiType::U16 => "u16".into(),
        JaiType::S32 => "s32".into(),
        JaiType::U32 => "u32".into(),
        JaiType::U64 => "u64".into(),
        JaiType::S64 => "s64".into(),
        JaiType::StringArray => "[] string".into(),
        JaiType::FixedArray(element, count) => {
            format!("[{count}] {}", jai_type(element))
        },
        JaiType::InlineEnum {
            backing,
            flags,
            values,
            specified,
        } => {
            let values = resolved_enum_discriminants(values)
                .map(|(value, discriminant)| format!("    {} :: {};\n", value.name, discriminant))
                .collect::<String>();
            format!(
                "{} {}{} {{\n{values}}}",
                if *flags { "enum_flags" } else { "enum" },
                jai_type(backing),
                if *specified { " #specified" } else { "" },
            )
        },
        JaiType::MemberType(name) => format!("type_of({name})"),
        JaiType::Pointer(name) => format!("*{}", name),
        JaiType::DynamicArray(name) => format!("[..] {}", name),
        JaiType::Slice(name) => format!("[] {}", name),
        JaiType::Named(name) => name.clone(),
    }
}
