//! Agreement between the member projection table and declared Code storage.

use std::collections::BTreeMap;

use jai_parse::{ArrayForm, NodeId, NodeView as V, Parsed, TokenKind as K};

use super::module_declaration_name;
use crate::ValidationError;
use crate::compiler_module::jai_type;
use crate::schema::{JaiType, Schema};

/// Compare type structure, not source formatting or the presence of a name.
/// Pointer and array layers remain distinct even when their element names agree.
fn type_shape(ty: NodeId, parsed: &Parsed<'_>) -> Option<String> {
    match parsed.tree.node(ty) {
        V::Name { token, .. } => Some(parsed.lexed.identifier_text(token)?.into_owned()),
        V::Member {
            base: Some(base),
            name,
        } => Some(format!(
            "{}.{}",
            type_shape(base, parsed)?,
            parsed.lexed.identifier_text(name)?
        )),
        V::Unary { op: K::Star, value } => Some(format!("*{}", type_shape(value, parsed)?)),
        V::ArrayType {
            form: form @ (ArrayForm::Dynamic | ArrayForm::Slice),
            element: Some(element),
            ..
        } => Some(format!(
            "{} {}",
            if form == ArrayForm::Dynamic {
                "[..]"
            } else {
                "[]"
            },
            type_shape(element, parsed)?
        )),
        V::Aggregate { .. } => {
            let tokens = parsed
                .lexed
                .tokens()
                .ids_in(parsed.tree.span(ty))
                .map(|t| parsed.lexed.text(t))
                .collect::<Vec<_>>();
            Some(format!("anonymous:{tokens:?}"))
        },
        _ => None,
    }
}

pub(super) fn validate_code_field_shapes(schema: &Schema) -> Result<(), ValidationError> {
    let mut declarations = BTreeMap::new();
    for source in &schema.module_declarations {
        let Some(name) = module_declaration_name(source) else {
            continue;
        };
        if !schema
            .code_node_types
            .iter()
            .any(|node| node.name == name && (node.base || node.kind.is_some()))
        {
            continue;
        }
        let parsed = jai_parse::parse(jai_base::FileId(0), source.as_bytes());
        let fields: BTreeMap<_, _> = crate::record_fields::declared_fields(&parsed)
            .into_iter()
            .map(|(name, ty)| (name, ty.and_then(|ty| type_shape(ty, &parsed))))
            .collect();
        declarations.insert(name, fields);
    }
    let mut keys = std::collections::BTreeSet::new();
    for field in &schema.code_fields {
        if !keys.insert((&field.name, &field.node_kind)) {
            return Err(ValidationError::DuplicateName {
                scope: format!("code_fields/{:?}", field.node_kind),
                name: field.name.clone(),
            });
        }
        let expected_source = jai_type(&field.jai);
        let expected_field = format!("field: {expected_source};");
        let parsed = jai_parse::parse(jai_base::FileId(0), expected_field.as_bytes());
        let expected = parsed
            .tree
            .file_items()
            .and_then(|mut items| items.next())
            .and_then(|id| match parsed.tree.node(id) {
                V::Declaration { declaration, .. } => type_shape(declaration.ty?, &parsed),
                _ => None,
            });
        let valid_child_type = match (&field.operation[..], &field.jai) {
            ("child", JaiType::Pointer(name)) => schema
                .code_node_types
                .iter()
                .any(|node| node.name == *name && (node.base || node.kind.is_some())),
            ("child_list", JaiType::DynamicArray(element) | JaiType::Slice(element)) => {
                element.strip_prefix('*').is_some_and(|name| {
                    schema
                        .code_node_types
                        .iter()
                        .any(|node| node.name == name && (node.base || node.kind.is_some()))
                })
            },
            ("child" | "child_list", _) => false,
            _ => true,
        };
        if field.child_role.is_some() && !valid_child_type {
            return Err(ValidationError::CodeFieldInvalidChildType {
                field: field.name.clone(),
                ty: jai_type(&field.jai),
            });
        }
        let mut found = false;
        for node in &schema.code_node_types {
            if !(node.base || node.kind.is_some())
                || field.node_kind.is_some() && field.node_kind != node.kind
            {
                continue;
            }
            let Some(actual) = declarations
                .get(node.name.as_str())
                .and_then(|fields| fields.get(&field.name))
            else {
                continue;
            };
            found = true;
            if expected.is_none() || *actual != expected {
                return Err(ValidationError::CodeFieldShapeMismatch {
                    record: node.name.clone(),
                    field: field.name.clone(),
                    expected: jai_type(&field.jai),
                    actual: actual.clone(),
                });
            }
        }
        if !found {
            return Err(ValidationError::CodeFieldMissingDeclaration {
                field: field.name.clone(),
                kind: field.node_kind.clone(),
            });
        }
        validate_code_field_consumer(schema, field)?;
    }
    for node in &schema.code_node_types {
        let Some(fields) = declarations.get(node.name.as_str()) else {
            continue;
        };
        for (name, shape) in fields {
            if shape.as_deref() == Some("Code_Node") {
                continue;
            }
            if !schema.code_fields.iter().any(|field| {
                field.name == *name && (field.node_kind == node.kind || field.node_kind.is_none())
            }) {
                return Err(ValidationError::CodeFieldConsumerMismatch {
                    field: format!("{}.{}", node.name, name),
                    consumer: "Code view layout".into(),
                    expected: "a physical field codec".into(),
                    actual: "no matching code_fields entry".into(),
                });
            }
        }
    }

    Ok(())
}

fn validate_code_field_consumer(
    schema: &Schema,
    field: &crate::schema::CodeField,
) -> Result<(), ValidationError> {
    use JaiType::{DynamicArray, Named, Pointer};

    let operation = field.operation.as_str();
    if operation == "directive_import_type" {
        validate_enum_consumer_backing(
            schema,
            field,
            "Provided_Import_Type",
            JaiType::U8,
            "Code import-form consumer",
        )?;
    }
    let required_inline = match operation {
        "loop_control_type" => Some((JaiType::U8, false)),
        "directive_run_flags" => Some((JaiType::U32, true)),
        "directive_scope_type" | "expression_query_kind" | "type_query_kind" => {
            Some((JaiType::U32, false))
        },
        _ => None,
    };
    if let Some((backing, flags)) = required_inline
        && !matches!(&field.jai, JaiType::InlineEnum { backing: actual, flags: actual_flags, .. }
            if actual.as_ref() == &backing && *actual_flags == flags)
    {
        return Err(consumer_mismatch(
            field,
            "CodeTree field codec",
            format!(
                "{} backed by {}",
                if flags { "enum_flags" } else { "enum" },
                jai_type(&backing)
            ),
            jai_type(&field.jai),
        ));
    }
    let expected = match operation {
        "node_kind" => Some(("kind", None, Named("Code_Node.Kind".into()))),
        "node_flags" => Some(("node_flags", None, JaiType::U32)),
        "node_type" => {
            let kind = field.node_kind.as_deref();
            let name = field.name.as_str();
            let descriptor = match (kind, name) {
                (Some("Struct"), "defined_type") => "Type_Info_Struct",
                (None, "type") | (Some("Enum"), "external_type") | (Some("Type"), "info") => "Type_Info",
                _ => return Err(consumer_mismatch(
                    field,
                    "CodeTree node-type codec",
                    "Code_Node.type, Code_Struct.defined_type, Code_Enum.external_type, or Code_Type_Definition.info".into(),
                    format!("{kind:?}.{name}"),
                )),
            };
            Some((name, kind, Pointer(descriptor.into())))
        },
        "node_location" => Some(("location", None, Named("Location".into()))),
        "node_serial" => Some(("serial", None, JaiType::S64)),
        "ident_flags" => Some(("flags", Some("Ident"), JaiType::U32)),
        "declaration_flags" => Some(("flags", Some("Declaration"), JaiType::U32)),
        "type_instantiation_flags" => Some(("inst_flags", Some("TypeInstantiation"), JaiType::U32)),
        "procedure_call_flags" => Some(("flags", Some("ProcedureCall"), JaiType::U32)),
        "block_type" => Some((
            "block_type",
            Some("Block"),
            Named("Code_Block.Block_Type".into()),
        )),
        "return_flags" => Some(("return_flags", Some("Return"), JaiType::U32)),
        "for_flags" => Some(("for_flags", Some("For"), Named("For_Flags".into()))),
        "if_flags" => Some(("if_flags", Some("If"), JaiType::U32)),
        "static_if_flags" => Some(("static_if_flags", Some("If"), JaiType::U32)),
        "struct_flags" => Some(("flags", Some("Struct"), JaiType::U32)),
        "enum_flags" => Some(("flags", Some("Enum"), JaiType::U32)),
        "case_fallthrough" => Some(("marked_as_fallthrough", Some("Case"), JaiType::Bool)),
        "directive_code_flags" => Some(("code_flags", Some("Directive::Code"), JaiType::U32)),
        "directive_location_is_caller" => Some((
            "is_caller_location",
            Some("Directive::Location"),
            JaiType::Bool,
        )),
        "directive_insert_is_internal" => {
            Some(("is_internal", Some("Directive::Insert"), JaiType::Bool))
        },
        "expression_query_kind" => Some(("query_kind", Some("ExpressionQuery"), field.jai.clone())),
        "type_query_kind" => Some(("query_kind", Some("TypeQuery"), field.jai.clone())),
        "directive_scope_type" => Some((
            "scope_type",
            Some("Directive::ScopeModule"),
            field.jai.clone(),
        )),
        "loop_control_type" => Some(("control_type", Some("Break"), field.jai.clone())),
        "directive_bake_type" => Some((
            "bake_type",
            Some("Directive::BakeArguments"),
            Named("Code_Directive_Bake_Type".into()),
        )),
        "directive_import_name" => Some(("name", Some("Directive::Import"), JaiType::String)),
        "directive_import_flags" => Some(("flags", Some("Directive::Import"), JaiType::U32)),
        "directive_import_type" => Some((
            "import_type",
            Some("Directive::Import"),
            Named("Provided_Import_Type".into()),
        )),
        "directive_load_short_name" => {
            Some(("short_name", Some("Directive::Load"), JaiType::String))
        },
        "directive_load_filename" => Some((
            "fully_pathed_filename",
            Some("Directive::Load"),
            JaiType::String,
        )),
        "directive_load_text" => Some(("loaded_string", Some("Directive::Load"), JaiType::String)),
        "directive_load_flags" => Some(("load_flags", Some("Directive::Load"), JaiType::S32)),
        "directive_wildcard_index" => Some(("index", Some("Directive::Placeholder"), JaiType::S32)),
        "directive_library_name" => Some(("name", Some("Directive::Library"), JaiType::String)),
        "directive_library_flags" => {
            Some(("library_flags", Some("Directive::Library"), JaiType::U32))
        },
        "extract_index" => Some(("index", Some("Extract"), JaiType::S64)),
        "make_varargs_element_type" => Some((
            "element_type",
            Some("MakeVarargs"),
            Pointer("Type_Info".into()),
        )),
        "make_varargs_non_native" => Some((
            "is_for_non_native_calling_convention",
            Some("MakeVarargs"),
            JaiType::Bool,
        )),
        "procedure_body_header" => Some((
            "header",
            Some("ProcedureBody"),
            Pointer("Code_Procedure_Header".into()),
        )),
        "for_macro_expansion_procedure_call" => Some((
            "macro_expansion_procedure_call",
            Some("For"),
            Pointer("Code_Procedure_Call".into()),
        )),
        "struct_notes" | "enum_notes" => Some((
            "notes",
            Some(if operation == "struct_notes" {
                "Struct"
            } else {
                "Enum"
            }),
            DynamicArray("Code_Note".into()),
        )),
        "procedure_flags" => Some((
            "procedure_flags",
            Some("ProcedureHeader"),
            Named("Compiler_Procedure_Flags".into()),
        )),
        "operator_type" => Some((
            "operator_type",
            field.node_kind.as_deref(),
            Named("Operator_Type".into()),
        )),
        "literal_string" => Some(("_string", None, JaiType::String)),
        "literal_value_type" => Some(("value_type", None, Named("Code_Literal_Value_Type".into()))),
        "literal_values" => Some(("values", None, Named("Code_Literal_Values".into()))),
        "literal_value_flags" => Some((
            "value_flags",
            None,
            Named("Code_Literal_Value_Flags".into()),
        )),
        "type_instantiation_result" => Some((
            "result",
            Some("TypeInstantiation"),
            Pointer("Type_Info".into()),
        )),
        "named_node" => Some(("name", None, JaiType::String)),
        "declaration_expression" => Some((
            "expression",
            Some("Declaration"),
            Pointer("Code_Node".into()),
        )),
        "declaration_type_inst" => Some((
            "type_inst",
            Some("Declaration"),
            Pointer("Code_Type_Instantiation".into()),
        )),
        "declaration_notes" if field.node_kind.as_deref() == Some("CompoundDeclaration") => Some((
            "notes",
            Some("CompoundDeclaration"),
            JaiType::Slice("*Code_Note".into()),
        )),
        "declaration_notes" => Some((
            "notes",
            Some("Declaration"),
            DynamicArray("Code_Note".into()),
        )),
        "procedure_header_arguments" => Some((
            "arguments",
            Some("ProcedureHeader"),
            JaiType::Slice("*Code_Declaration".into()),
        )),
        "procedure_header_returns" => Some((
            "returns",
            Some("ProcedureHeader"),
            JaiType::Slice("*Code_Declaration".into()),
        )),
        "procedure_header_notes" => Some((
            "notes",
            Some("ProcedureHeader"),
            DynamicArray("Code_Note".into()),
        )),
        "procedure_header_body" => Some((
            "body_or_null",
            Some("ProcedureHeader"),
            Pointer("Code_Procedure_Body".into()),
        )),
        "procedure_expression" => Some((
            "procedure_expression",
            Some("ProcedureCall"),
            Pointer("Code_Node".into()),
        )),
        "resolved_procedure_expression" => Some((
            "resolved_procedure_expression",
            Some("ProcedureCall"),
            Pointer("Code_Node".into()),
        )),
        "arguments_sorted" => Some((
            "arguments_sorted",
            Some("ProcedureCall"),
            JaiType::Slice("*Code_Node".into()),
        )),
        "macro_expansion_block" => Some((
            "macro_expansion_block",
            Some("ProcedureCall"),
            Pointer("Code_Block".into()),
        )),
        "num_return_values_received" => Some((
            "num_return_values_received",
            Some("ProcedureCall"),
            Named("int".into()),
        )),
        "comma_arguments" => Some((
            "arguments",
            Some("Aggregate"),
            JaiType::Slice("Code_Comma_Separated_Argument".into()),
        )),
        "directive_run_flags" => Some(("flags", Some("Directive::Run"), field.jai.clone())),
        "directive_run_assertion_string" => {
            Some(("assertion_string", Some("Directive::Run"), JaiType::String))
        },
        "directive_name" => Some(("name", Some("Directive::PokeName"), JaiType::String)),
        "asm_b1" => Some(("b1", Some("Assembly"), Pointer("void".into()))),
        "asm_b2" => Some(("b2", Some("Assembly"), JaiType::Slice("*void".into()))),
        "asm_b3" => Some(("b3", Some("Assembly"), JaiType::Slice("u64".into()))),
        "arguments" => Some((
            "arguments_unsorted",
            None,
            JaiType::Slice("Code_Argument".into()),
        )),
        "block_members" => Some(("members", Some("Block"), DynamicArray("*Code_Node".into()))),
        "block_statements" => Some((
            "statements",
            Some("Block"),
            JaiType::Slice("*Code_Node".into()),
        )),
        "child" => {
            let JaiType::Pointer(target) = &field.jai else {
                return Err(consumer_mismatch(
                    field,
                    "CodeTree child codec",
                    "one optional Code-node pointer".into(),
                    jai_type(&field.jai),
                ));
            };
            if !schema
                .code_node_types
                .iter()
                .any(|node| node.name == *target && (node.base || node.kind.is_some()))
            {
                return Err(consumer_mismatch(
                    field,
                    "CodeTree child codec",
                    "one optional Code-node pointer".into(),
                    jai_type(&field.jai),
                ));
            }
            None
        },
        "child_list" => {
            if !matches!(
                &field.jai,
                DynamicArray(element) | JaiType::Slice(element) if element == "*Code_Node"
            ) || field.child_role.is_none()
            {
                return Err(consumer_mismatch(
                    field,
                    "CodeTree child-list codec",
                    "a Code_Node array with a child role".into(),
                    format!("{}; role={:?}", jai_type(&field.jai), field.child_role),
                ));
            }
            None
        },
        _ => {
            return Err(consumer_mismatch(
                field,
                "CodeTree operation mapping",
                "a supported Code field operation".into(),
                operation.to_owned(),
            ));
        },
    };

    if let Some((name, kind, expected_type)) = expected {
        let type_matches = if matches!(
            operation,
            "node_flags"
                | "ident_flags"
                | "declaration_flags"
                | "type_instantiation_flags"
                | "procedure_call_flags"
                | "return_flags"
                | "if_flags"
                | "static_if_flags"
                | "struct_flags"
                | "enum_flags"
                | "directive_code_flags"
                | "directive_import_flags"
                | "directive_library_flags"
        ) {
            matches!(
                &field.jai,
                JaiType::InlineEnum {
                    backing,
                    flags: true,
                    ..
                } if backing.as_ref() == &JaiType::U32
            )
        } else {
            field.jai == expected_type
        };
        if field.name != name || field.node_kind.as_deref() != kind || !type_matches {
            let expected_type = if matches!(
                operation,
                "node_flags"
                    | "ident_flags"
                    | "declaration_flags"
                    | "type_instantiation_flags"
                    | "procedure_call_flags"
                    | "return_flags"
                    | "if_flags"
                    | "static_if_flags"
                    | "struct_flags"
                    | "enum_flags"
                    | "directive_code_flags"
                    | "directive_import_flags"
                    | "directive_library_flags"
            ) {
                "enum_flags u32".to_owned()
            } else {
                jai_type(&expected_type)
            };
            return Err(consumer_mismatch(
                field,
                "CodeTree field consumer",
                format!("{kind:?}.{name}: {expected_type}"),
                format!(
                    "{:?}.{}: {}",
                    field.node_kind,
                    field.name,
                    jai_type(&field.jai)
                ),
            ));
        }
    }

    if operation == "operator_type" {
        if !matches!(
            field.node_kind.as_deref(),
            Some("BinaryOperator" | "UnaryOperator" | "CompoundDeclaration")
        ) {
            return Err(consumer_mismatch(
                field,
                "CodeNode.operator_type consumer",
                "BinaryOperator, UnaryOperator, or CompoundDeclaration".into(),
                format!("{:?}", field.node_kind),
            ));
        }
        validate_enum_consumer_backing(
            schema,
            field,
            "Operator_Type",
            JaiType::S32,
            "CodeNode.operator_type storage",
        )?;
    }

    if operation == "for_flags" {
        validate_enum_consumer_backing(
            schema,
            field,
            "For_Flags",
            JaiType::U8,
            "CodeTree for-flags consumer",
        )?;
    }

    if operation == "directive_bake_type" {
        validate_enum_consumer_backing(
            schema,
            field,
            "Code_Directive_Bake_Type",
            JaiType::U8,
            "CodeTree directive-bake-type consumer",
        )?;
    }

    if operation == "block_type" {
        validate_enum_consumer_backing(
            schema,
            field,
            "Code_Block.Block_Type",
            JaiType::U32,
            "CodeTree block-type consumer",
        )?;
    }

    if operation == "procedure_flags" {
        validate_enum_consumer_backing(
            schema,
            field,
            "Compiler_Procedure_Flags",
            JaiType::U64,
            "CodeTree procedure-flags consumer",
        )?;
    }

    if operation == "literal_value_flags" {
        validate_enum_consumer_backing(
            schema,
            field,
            "Code_Literal_Value_Flags",
            JaiType::U64,
            "CodeTree literal-value-flags consumer",
        )?;
    }

    if operation == "node_flags" {
        let JaiType::InlineEnum {
            backing,
            flags: true,
            ..
        } = &field.jai
        else {
            return Err(consumer_mismatch(
                field,
                "CodeNodeFlags storage",
                "enum_flags u32".into(),
                jai_type(&field.jai),
            ));
        };
        if backing.as_ref() != &JaiType::U32 {
            return Err(consumer_mismatch(
                field,
                "CodeNodeFlags storage",
                "u32".into(),
                jai_type(backing),
            ));
        }
    }

    Ok(())
}

fn validate_enum_consumer_backing(
    schema: &Schema,
    field: &crate::schema::CodeField,
    enum_name: &str,
    backing: JaiType,
    consumer: &str,
) -> Result<(), ValidationError> {
    let actual = schema
        .enums
        .iter()
        .find(|definition| definition.qualified_name() == enum_name)
        .and_then(|definition| definition.backing.as_ref());
    if actual != Some(&backing) {
        return Err(consumer_mismatch(
            field,
            consumer,
            format!("{enum_name} backed by {}", jai_type(&backing)),
            format!("{enum_name} backed by {actual:?}"),
        ));
    }
    Ok(())
}

fn consumer_mismatch(
    field: &crate::schema::CodeField,
    consumer: &str,
    expected: String,
    actual: String,
) -> ValidationError {
    ValidationError::CodeFieldConsumerMismatch {
        field: format!("{:?}.{}", field.node_kind, field.name),
        consumer: consumer.into(),
        expected,
        actual,
    }
}
