use super::*;
use crate::validation::{PRELOAD_TYPE_NAMES, module_declaration_name};

fn schema() -> Schema {
    parse_schema(include_str!("../../../schema/compiler.ron")).unwrap()
}

fn dispatch_schema() -> DispatchSchema {
    parse_dispatch_schema(include_str!("../../../schema/dispatch.ron")).unwrap()
}

fn workspace_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn dispatch_entries_need_roles_and_signatures() {
    let mut no_roles = dispatch_schema();
    no_roles.entries[0].roles.clear();
    assert_eq!(
        validate_dispatch(&no_roles),
        Err(ValidationError::EmptyDispatchRoles {
            name: no_roles.entries[0].name.clone()
        })
    );
    let mut no_signatures = dispatch_schema();
    no_signatures.entries[0].signatures.clear();
    assert_eq!(
        validate_dispatch(&no_signatures),
        Err(ValidationError::EmptyDispatchSignature {
            name: no_signatures.entries[0].name.clone()
        })
    );
}

#[test]
fn initializer_of_computed_result_is_in_the_dispatch_catalog() {
    assert_eq!(
        dispatch_computed_result(DISPATCH_INITIALIZER_OF),
        Some(DispatchComputedResult::InitializerOf)
    );
    let initializer = dispatch_schema()
        .entries
        .into_iter()
        .find(|entry| entry.name == "initializer_of")
        .expect("initializer_of dispatch definition");
    assert_eq!(
        initializer.signatures,
        ["($$T: Type) -> (initializer: (value: *T))"],
        "the computed result owns the selected initializer's Context requirement"
    );
    assert_eq!(
        dispatch_computed_result(DISPATCH_TYPE_INFO),
        None,
        "ordinary return signatures do not need computed-result metadata"
    );
}

#[test]
fn computed_result_markers_are_reserved_for_initializer_of() {
    let mut schema = dispatch_schema();
    schema.entries[0].computed_result = Some(DispatchComputedResult::InitializerOf);
    assert_eq!(
        validate_dispatch(&schema),
        Err(ValidationError::InvalidDispatchComputedResult {
            name: schema.entries[0].name.clone()
        })
    );
}

#[test]
fn rejects_duplicate_names() {
    let mut schema = schema();
    let field = schema.records[0].fields[0].clone();
    schema.records[0].fields.push(field);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::DuplicateName { .. })
    ));
}
#[test]
fn code_node_catalog_covers_every_generated_code_declaration() {
    let schema = schema();
    let node_names = schema
        .code_node_types
        .iter()
        .map(|node| node.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let declarations = schema
        .module_declarations
        .iter()
        .filter_map(|row| module_declaration_name(row))
        .chain(
            schema
                .enums
                .iter()
                .filter(|en| en.owner.is_none())
                .map(|en| en.name.as_str()),
        )
        .filter(|name| name.starts_with("Code_"))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(node_names, declarations);
    // These records and enum tags are public supporting types, not Code nodes.
    let auxiliary: std::collections::BTreeSet<_> = schema
        .code_node_types
        .iter()
        .filter(|node| !node.base && node.kind.is_none())
        .map(|node| node.name.as_str())
        .collect();
    assert_eq!(
        auxiliary,
        std::collections::BTreeSet::from([
            "Code_Note",
            "Code_Argument",
            "Code_Comma_Separated_Argument",
            "Code_Array_Literal_Info",
            "Code_Struct_Literal_Info",
            "Code_Literal_Values",
            "Code_Literal_Value_Flags",
            "Code_Literal_Value_Type",
            "Code_Directive_Bake_Type",
        ])
    );
    assert!(
        schema.enums.iter().any(|definition| {
            definition.owner.as_deref() == Some("Code_Node") && definition.name == "Kind"
        }),
        "Code_Node.Kind is a nested enum, not a Code node type"
    );
    for kind in schema
        .code_node_types
        .iter()
        .filter_map(|node| node.kind.as_deref())
    {
        assert!(
            jai_codetree::JaiCodeNodeKindTag::from_schema_kind(kind).is_some(),
            "generated CodeNodeKindTag omits schema kind {kind}"
        );
    }
}

#[test]
fn generated_code_member_catalog_tracks_the_complete_public_records() {
    let schema = schema();
    assert!(
        generate_code_tree_fields(&schema).contains("\n    NodeKind,\n"),
        "schema operations must generate exhaustive Rust variant names"
    );
    assert!(
        code_tree_schema::MEMBERS.iter().any(|member| {
            member.record == "Code_Procedure_Call"
                && member.node_kind == Some("ProcedureCall")
                && member.name == "arguments_unsorted"
        }),
        "public members outside CodeField projections must be catalogued"
    );

    let mut changed = schema;
    let declaration = changed
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Binary_Operator ::"))
        .expect("Code_Binary_Operator");
    *declaration = declaration.replace(
        "right: *Code_Node;",
        "right: *Code_Node;\n    added_public_member: *Code_Node;",
    );
    let generated = generate_code_tree_fields(&changed);
    assert!(
        generated.contains(
            "Member { record: \"Code_Binary_Operator\", node_kind: Some(\"BinaryOperator\"), base: false, name: \"added_public_member\" }"
        ),
        "new declared Code members must be generated"
    );
}

#[test]
fn code_node_children_are_exposed_by_compiler_get_nodes() {
    let source = compiler_module_source();
    assert!(source.contains("compiler_get_nodes :: (code: Code) -> *Code_Node, [..] *Code_Node"));

    let code_node = source
        .split_once("Code_Node :: struct {")
        .and_then(|(_, declaration)| declaration.split_once("\n}"))
        .map(|(declaration, _)| declaration)
        .expect("generated Code_Node declaration");
    assert!(
        !code_node.contains("subexpressions:"),
        "Code_Node must not duplicate compiler_get_nodes' flat node array"
    );
    assert!(
        code_node.contains("Kind :: enum u8"),
        "Code_Node.Kind type is nested in Code_Node"
    );
    assert!(
        !source.contains("Code_Node_Kind :: enum"),
        "the retired top-level spelling is not exposed as a second enum"
    );
    for record in [
        "Code_Context :: struct {",
        "Code_Resolved_Overload :: struct {",
        "Code_Make_Varargs :: struct {",
    ] {
        assert!(
            source.contains(record),
            "generated Compiler surface is missing {record}"
        );
    }

    let typechecked = source
        .split_once("Typechecked :: struct(T: Type) {")
        .and_then(|(_, declaration)| declaration.split_once("\n}"))
        .map(|(declaration, _)| declaration)
        .expect("generated Typechecked declaration");
    assert!(
        typechecked.contains("subexpressions: [..] *Code_Node;"),
        "Typechecked retains its independently owned node array"
    );
}

#[test]
fn array_literals_have_a_declared_payload_and_literal_kind() {
    let source = compiler_module_source();
    for declaration in [
        "array_literal_info: Code_Array_Literal_Info;",
        "Code_Array_Literal_Info :: struct {",
        "element_type: *Code_Type_Instantiation;",
        "alignment: *Code_Node;",
        "array_members: [..] *Code_Node;",
    ] {
        assert!(
            source.contains(declaration),
            "generated Compiler module is missing `{declaration}`"
        );
    }

    let schema = schema();
    let literal_kind = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Code_Literal_Value_Type")
        .expect("Code_Literal_Value_Type");
    let values = literal_kind
        .values
        .iter()
        .map(|value| value.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(values, [
        "NUMBER",
        "STRING",
        "CHARACTER",
        "BOOLEAN",
        "POINTER",
        "STRUCT",
        "OTHER",
        "ARRAY",
        "UNINITIALIZED",
        "TYPE_INFO"
    ]);
    assert_eq!(values.iter().position(|name| *name == "OTHER"), Some(6));
    assert_eq!(values.iter().position(|name| *name == "ARRAY"), Some(7));
}

#[test]
fn code_node_pointer_fields_select_named_child_roles() {
    let schema = schema();
    assert!(
        schema.code_fields.iter().all(|field| {
            matches!(field.operation.as_str(), "child" | "child_list") == field.child_role.is_some()
        }),
        "each child projection must name its CodeTree role, and other operations must not"
    );

    for (node_kind, field_name, role) in [
        (
            "BinaryOperator",
            "left",
            jai_codetree::CodeChildRole::BinaryLeft,
        ),
        (
            "Cast",
            "target_type",
            jai_codetree::CodeChildRole::CastTargetType,
        ),
        (
            "Cast",
            "expression",
            jai_codetree::CodeChildRole::CastExpression,
        ),
        ("Extract", "from", jai_codetree::CodeChildRole::ExtractFrom),
        (
            "TypeInstantiation",
            "type_directive_target",
            jai_codetree::CodeChildRole::TypeDirectiveTarget,
        ),
        (
            "TypeInstantiation",
            "must_implement",
            jai_codetree::CodeChildRole::TypeConstraint,
        ),
        (
            "ExpressionQuery",
            "expression_to_query",
            jai_codetree::CodeChildRole::ExpressionQueryOperand,
        ),
        (
            "TypeQuery",
            "type_to_query",
            jai_codetree::CodeChildRole::TypeQueryOperand,
        ),
        ("If", "then_block", jai_codetree::CodeChildRole::IfThenBlock),
        (
            "For",
            "ident_decl",
            jai_codetree::CodeChildRole::ForValueDeclaration,
        ),
        (
            "For",
            "index_decl",
            jai_codetree::CodeChildRole::ForIndexDeclaration,
        ),
        (
            "For",
            "ident_it",
            jai_codetree::CodeChildRole::ForValueIdentifier,
        ),
        (
            "For",
            "ident_it_index",
            jai_codetree::CodeChildRole::ForIndexIdentifier,
        ),
        (
            "For",
            "iteration_expression_right",
            jai_codetree::CodeChildRole::ForIterationRight,
        ),
        (
            "Directive::Run",
            "procedure",
            jai_codetree::CodeChildRole::DirectiveProcedure,
        ),
        (
            "PushContext",
            "block",
            jai_codetree::CodeChildRole::PushContextBlock,
        ),
    ] {
        let field = schema
            .code_fields
            .iter()
            .find(|field| field.node_kind.as_deref() == Some(node_kind) && field.name == field_name)
            .unwrap_or_else(|| panic!("missing `{node_kind}.{field_name}` field"));
        assert_eq!(field.child_role, Some(role), "{node_kind}.{field_name}");
    }
}

#[test]
fn code_child_lists_require_an_indexed_role_family() {
    let mut schema = schema();
    let field = schema
        .code_fields
        .iter_mut()
        .find(|field| {
            field.node_kind.as_deref() == Some("ProcedureHeader")
                && field.name == "modify_directives"
        })
        .expect("procedure-header modify-directive child list");
    field.child_role = None;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldChildRoleMismatch { .. })
    ));
}

#[test]
fn code_child_operation_without_role_is_rejected() {
    let mut schema = schema();
    let field = schema
        .code_fields
        .iter_mut()
        .find(|field| field.node_kind.as_deref() == Some("BinaryOperator") && field.name == "left")
        .expect("binary left child field");
    field.child_role = None;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldChildRoleMismatch { .. })
    ));
}

#[test]
fn code_operator_type_requires_signed_backing() {
    let mut schema = schema();
    schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "Operator_Type")
        .expect("Operator_Type")
        .backing = Some(JaiType::U32);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            expected,
            ..
        }) if consumer == "CodeNode.operator_type storage"
            && expected == "Operator_Type backed by s32"
    ));
}

#[test]
fn code_procedure_flag_backing_matches_the_u64_consumer() {
    let mut schema = schema();
    schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "Compiler_Procedure_Flags")
        .expect("Compiler_Procedure_Flags")
        .backing = Some(JaiType::U32);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            expected,
            ..
        }) if consumer == "CodeTree procedure-flags consumer"
            && expected == "Compiler_Procedure_Flags backed by u64"
    ));
}

#[test]
fn code_for_flags_backing_matches_the_u8_consumer() {
    let mut schema = schema();
    schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "For_Flags")
        .expect("For_Flags")
        .backing = Some(JaiType::U32);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            expected,
            ..
        }) if consumer == "CodeTree for-flags consumer"
            && expected == "For_Flags backed by u8"
    ));
}

#[test]
fn code_operation_projection_matches_a_known_consumer() {
    let mut schema = schema();
    schema
        .code_fields
        .iter_mut()
        .find(|field| field.name == "kind")
        .expect("kind field")
        .operation = "unhandled_operation".into();
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            actual,
            ..
        }) if consumer == "CodeTree operation mapping"
            && actual == "unhandled_operation"
    ));
}

#[test]
fn code_child_role_projection_follows_the_schema() {
    let mut schema = schema();
    schema
        .code_fields
        .iter_mut()
        .find(|field| field.node_kind.as_deref() == Some("If") && field.name == "then_block")
        .expect("If.then_block")
        .child_role = Some(jai_codetree::CodeChildRole::IfElseBlock);
    let generated = crate::rust_projections::generate_code_tree_roles(&schema);
    assert!(generated.contains("(\"If\", \"then_block\") => Role::IfElseBlock"));
}

#[test]
fn code_node_type_codec_rejects_another_type_info_field() {
    let mut schema = schema();
    let field = schema
        .code_fields
        .iter_mut()
        .find(|field| {
            field.node_kind.as_deref() == Some("MakeVarargs") && field.name == "element_type"
        })
        .expect("MakeVarargs.element_type");
    field.operation = "node_type".into();
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch { consumer, .. })
            if consumer == "CodeTree node-type codec"
    ));
}

#[test]
fn code_inline_enum_codec_rejects_joint_backing_changes() {
    for (record, field_name, from, to, backing) in [
        (
            "Code_Loop_Control",
            "control_type",
            "enum u8",
            "enum u32",
            JaiType::U32,
        ),
        (
            "Code_Directive_Run",
            "flags",
            "enum_flags u32",
            "enum_flags u64",
            JaiType::U64,
        ),
    ] {
        let mut schema = schema();
        let declaration = schema
            .module_declarations
            .iter_mut()
            .find(|source| source.starts_with(&format!("{record} ::")))
            .expect("Code declaration");
        *declaration = declaration.replace(from, to);
        let field = schema
            .code_fields
            .iter_mut()
            .find(|field| {
                field.name == field_name
                    && matches!(
                        field.operation.as_str(),
                        "loop_control_type" | "directive_run_flags"
                    )
            })
            .expect("Code field");
        let JaiType::InlineEnum {
            backing: actual, ..
        } = &mut field.jai
        else {
            panic!("inline enum");
        };
        **actual = backing;
        assert!(matches!(
            validate(&schema),
            Err(ValidationError::CodeFieldConsumerMismatch { consumer, .. })
                if consumer == "CodeTree field codec"
        ));
    }
}

#[test]
fn code_child_role_must_belong_to_its_node_kind() {
    let mut schema = schema();
    schema
        .code_fields
        .iter_mut()
        .find(|field| field.node_kind.as_deref() == Some("Extract") && field.name == "from")
        .unwrap()
        .child_role = Some(jai_codetree::CodeChildRole::CastExpression);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch { consumer, .. })
            if consumer == "CodeTree child role"
    ));
}

#[test]
fn code_child_role_projection_serves_the_declared_fields() {
    for field in schema()
        .code_fields
        .iter()
        .filter(|field| field.child_role.is_some())
    {
        let kind = field.node_kind.as_deref().expect("child role node kind");
        assert_eq!(code_tree_roles::role(kind, &field.name), field.child_role);
    }
}

#[test]
fn every_canonical_code_record_field_requires_a_physical_codec() {
    let mut schema = schema();
    schema.code_fields.retain(|field| {
        !(field.node_kind.as_deref() == Some("Directive::Load") && field.name == "load_flags")
    });
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch { field, consumer, .. })
            if field == "Code_Directive_Load.load_flags" && consumer == "Code view layout"
    ));
}

#[test]
fn code_import_form_preserves_its_declared_byte_backing() {
    let mut schema = schema();
    schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "Provided_Import_Type")
        .unwrap()
        .backing = Some(JaiType::U32);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch { consumer, .. })
            if consumer == "Code import-form consumer"
    ));
}

#[test]
fn specific_code_field_codec_wins_over_generic_name() {
    use code_tree_schema::FieldOperation;
    let directive =
        code_tree_schema::field("name", Some("Directive::PokeName")).expect("directive name");
    assert_eq!(directive.operation, FieldOperation::DirectiveName);
    let ident = code_tree_schema::field("name", Some("Ident")).expect("identifier name");
    assert_eq!(ident.operation, FieldOperation::NamedNode);
    let declaration =
        code_tree_schema::field("notes", Some("Declaration")).expect("declaration notes");
    assert_eq!(declaration.operation, FieldOperation::DeclarationNotes);
}

#[test]
fn code_array_projection_cardinality_matches_the_vm_consumer() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Procedure_Call ::"))
        .expect("Code_Procedure_Call");
    *declaration = declaration.replace(
        "arguments_sorted: [] *Code_Node;",
        "arguments_sorted: *Code_Node;",
    );
    schema
        .code_fields
        .iter_mut()
        .find(|field| field.name == "arguments_sorted")
        .expect("arguments_sorted")
        .jai = JaiType::Pointer("Code_Node".into());
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            expected,
            ..
        }) if consumer == "CodeTree field consumer"
            && expected.contains("arguments_sorted: [] *Code_Node")
    ));
}

#[test]
fn code_optional_pointer_projection_matches_the_vm_consumer() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Procedure_Call ::"))
        .expect("Code_Procedure_Call");
    *declaration = declaration.replace(
        "resolved_procedure_expression: *Code_Node;",
        "resolved_procedure_expression: Code_Node;",
    );
    schema
        .code_fields
        .iter_mut()
        .find(|field| field.name == "resolved_procedure_expression")
        .expect("resolved_procedure_expression")
        .jai = JaiType::Named("Code_Node".into());
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldConsumerMismatch {
            consumer,
            expected,
            ..
        }) if consumer == "CodeTree field consumer"
            && expected.contains("resolved_procedure_expression: *Code_Node")
    ));
}

#[test]
fn removed_code_child_field_disappears_from_generated_roles() {
    let mut schema = schema();
    schema.code_fields.retain(|field| {
        !(field.node_kind.as_deref() == Some("BinaryOperator") && field.name == "left")
    });
    assert!(
        !crate::rust_projections::generate_code_tree_roles(&schema)
            .contains("(\"BinaryOperator\", \"left\")")
    );
}

#[test]
fn code_field_same_name_width_change_is_rejected() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Node ::"))
        .unwrap();
    *declaration = declaration.replace("serial: s64;", "serial: u32;");
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldShapeMismatch {
            record, field, expected, actual
        }) if record == "Code_Node" && field == "serial"
            && expected == "s64" && actual.as_deref() == Some("u32")
    ));
}

#[test]
fn code_field_same_name_child_cardinality_change_is_rejected() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_If ::"))
        .unwrap();
    *declaration = declaration.replace("else_block: *Code_Node;", "else_block: [..] *Code_Node;");
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldShapeMismatch {
            record, field, expected, actual
        }) if record == "Code_If" && field == "else_block"
            && expected == "*Code_Node" && actual.as_deref() == Some("[..] *Code_Node")
    ));
}

#[test]
fn code_child_cannot_be_redeclared_as_an_array_in_both_facets() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_If ::"))
        .unwrap();
    *declaration = declaration.replace("else_block: *Code_Node;", "else_block: [..] *Code_Node;");
    let field = schema
        .code_fields
        .iter_mut()
        .find(|field| field.node_kind.as_deref() == Some("If") && field.name == "else_block")
        .unwrap();
    field.jai = JaiType::DynamicArray("*Code_Node".into());
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldInvalidChildType { field, ty })
            if field == "else_block" && ty == "[..] *Code_Node"
    ));
}

#[test]
fn code_field_pointer_target_change_is_rejected() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Declaration ::"))
        .unwrap();
    *declaration = declaration.replace(
        "type_inst: *Code_Type_Instantiation;",
        "type_inst: *Code_Node;",
    );
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldShapeMismatch { record, field, .. })
            if record == "Code_Declaration" && field == "type_inst"
    ));
}

#[test]
fn code_field_projection_without_a_storage_declaration_is_rejected() {
    let mut schema = schema();
    let field = schema
        .code_fields
        .iter_mut()
        .find(|field| field.node_kind.as_deref() == Some("BinaryOperator") && field.name == "left")
        .unwrap();
    field.name = "missing_left".into();
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldMissingDeclaration { field, kind })
            if field == "missing_left" && kind.as_deref() == Some("BinaryOperator")
    ));
}

#[test]
fn nested_same_named_field_does_not_satisfy_a_code_projection() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Binary_Operator ::"))
        .unwrap();
    *declaration = declaration.replace(
        "left: *Code_Node;",
        "Nested :: struct { left: *Code_Node; }",
    );
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::CodeFieldMissingDeclaration { field, kind })
            if field == "left" && kind.as_deref() == Some("BinaryOperator")
    ));
}

#[test]
fn duplicate_code_field_projection_is_rejected() {
    let mut schema = schema();
    schema.code_fields.push(schema.code_fields[0].clone());
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::DuplicateName { scope, name })
            if scope == "code_fields/None" && name == "kind"
    ));
}

#[test]
fn code_field_shape_ignores_type_trivia_and_distinguishes_auxiliary_fields() {
    let mut schema = schema();
    let declaration = schema
        .module_declarations
        .iter_mut()
        .find(|source| source.starts_with("Code_Procedure_Call ::"))
        .unwrap();
    *declaration = declaration.replace(
        "arguments_sorted: [] *Code_Node;",
        "arguments_sorted: [] /* element */ * Code_Node;",
    );
    // Code_Ident.name is string; Code_Argument.name is *Code_Node. The latter
    // is an auxiliary payload, not a target of the named-node projection.
    assert_eq!(validate(&schema), Ok(()));
}

#[test]
fn push_context_has_a_public_role_record() {
    let source = compiler_module_source();
    for declaration in [
        "Code_Push_Context :: struct {",
        "to_push: *Code_Node;",
        "block: *Code_Block;",
    ] {
        assert!(
            source.contains(declaration),
            "generated Compiler module is missing `{declaration}`"
        );
    }
}

#[test]
fn code_node_kind_tags_match_the_u8_abi() {
    let schema = schema();
    let definition = schema
        .enums
        .iter()
        .find(|definition| {
            definition.owner.as_deref() == Some("Code_Node") && definition.name == "Kind"
        })
        .expect("Code_Node.Kind enum");
    let values = crate::schema::resolved_enum_discriminants(&definition.values)
        .map(|(value, discriminant)| (value.name.as_str(), discriminant))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(definition.backing, Some(JaiType::U8));
    assert_eq!(definition.qualified_name(), "Code_Node.Kind");
    let expected = [
        ("UNINITIALIZED", 0),
        ("BLOCK", 1),
        ("LITERAL", 2),
        ("IDENT", 3),
        ("UNARY_OPERATOR", 4),
        ("BINARY_OPERATOR", 5),
        ("PROCEDURE_BODY", 6),
        ("PROCEDURE_CALL", 7),
        ("CONTEXT", 8),
        ("WHILE", 9),
        ("IF", 10),
        ("LOOP_CONTROL", 11),
        ("CASE", 12),
        ("RETURN", 14),
        ("FOR", 15),
        ("TYPE_DEFINITION", 16),
        ("TYPE_INSTANTIATION", 17),
        ("ENUM", 18),
        ("PROCEDURE_HEADER", 19),
        ("STRUCT", 20),
        ("COMMA_SEPARATED_ARGUMENTS", 21),
        ("EXTRACT", 22),
        ("DIRECTIVE_BYTES", 23),
        ("MAKE_VARARGS", 24),
        ("DECLARATION", 25),
        ("CAST", 26),
        ("DIRECTIVE_IMPORT", 27),
        ("DIRECTIVE_THIS", 28),
        ("DIRECTIVE_THROUGH", 29),
        ("DIRECTIVE_LOAD", 30),
        ("DIRECTIVE_RUN", 31),
        ("DIRECTIVE_CODE", 32),
        ("DIRECTIVE_POKE_NAME", 33),
        ("ASM", 34),
        ("DIRECTIVE_BAKE", 35),
        ("DIRECTIVE_MODIFY", 36),
        ("DIRECTIVE_LIBRARY", 37),
        ("EXPRESSION_QUERY", 38),
        ("PUSH_CONTEXT", 39),
        ("NOTE", 40),
        ("DIRECTIVE_PLACE", 41),
        ("DIRECTIVE_SCOPE", 42),
        ("TYPE_QUERY", 43),
        ("DIRECTIVE_LOCATION", 44),
        ("DIRECTIVE_MODULE_PARAMETERS", 45),
        ("DIRECTIVE_ADD_CONTEXT", 46),
        ("DIRECTIVE_COMPILE_TIME", 47),
        ("COMPOUND_DECLARATION", 48),
        ("DEFER", 49),
        ("USING", 50),
        ("PLACEHOLDER", 51),
        ("DIRECTIVE_INSERT", 52),
        ("DIRECTIVE_PROCEDURE_NAME", 53),
        ("DIRECTIVE_WILDCARD", 54),
        ("DIRECTIVE_EXISTS", 55),
        ("DIRECTIVE_CONTEXT_TYPE", 56),
        ("RESOLVED_OVERLOAD", 57),
        ("DIRECTIVE_OVERLAY", 58),
    ];
    assert_eq!(values.len(), expected.len());
    for (name, value) in expected {
        assert_eq!(values.get(name), Some(&(value as i64)), "{name}");
    }

    let generated = generate_code_node_kind(&schema);
    assert!(generated.contains("DirectiveKind::Location => JaiCodeNodeKindTag::DirectiveLocation"));
    assert!(generated.contains("DirectiveKind::Run => JaiCodeNodeKindTag::DirectiveRun"));
}

#[test]
fn procedure_call_fields_match_the_code_tree_projection_table() {
    let source = compiler_module_source();
    for declaration in [
        "resolved_procedure_expression: *Code_Node;",
        "arguments_sorted: [] *Code_Node;",
        "macro_expansion_block: *Code_Block;",
        "num_return_values_received: int;",
    ] {
        assert!(
            source.contains(declaration),
            "generated Compiler module is missing `{declaration}`"
        );
    }
    for (name, operation) in [
        (
            "resolved_procedure_expression",
            code_tree_schema::FieldOperation::ResolvedProcedureExpression,
        ),
        (
            "arguments_sorted",
            code_tree_schema::FieldOperation::ArgumentsSorted,
        ),
        (
            "macro_expansion_block",
            code_tree_schema::FieldOperation::MacroExpansionBlock,
        ),
        (
            "num_return_values_received",
            code_tree_schema::FieldOperation::NumReturnValuesReceived,
        ),
    ] {
        let field = code_tree_schema::FIELDS
            .iter()
            .find(|field| field.name == name)
            .unwrap_or_else(|| panic!("CodeTree projection table is missing `{name}`"));
        assert_eq!(field.node_kind, Some("ProcedureCall"), "`{name}` node kind");
        assert_eq!(field.operation, operation, "`{name}` operation");
    }
}

#[test]
fn operator_type_reserves_ascii_and_unnamed_syntax() {
    for value in [i64::from(b'+'), 269] {
        let mut schema = schema();
        let operators = schema
            .enums
            .iter_mut()
            .find(|e| e.name == "Operator_Type")
            .unwrap();
        operators.values[0].discriminant = Some(value);
        assert!(
            matches!(validate(&schema), Err(ValidationError::CodeFieldConsumerMismatch { consumer, .. }) if consumer == "Compiler operator spelling")
        );
    }
}

#[test]
fn operator_type_matches_syntax_values_and_projects_code_record_fields() {
    // Keep operator ABI values independent of the schema.
    const EXPECTED: [(&str, i64, &str); 27] = [
        ("IS_EQUAL", 131, "=="),
        ("IS_NOT_EQUAL", 132, "!="),
        ("LOGICAL_AND", 133, "&&"),
        ("LOGICAL_OR", 134, "||"),
        ("LESS_OR_EQUAL", 135, "<="),
        ("GREATER_OR_EQUAL", 136, ">="),
        ("SHIFT_LEFT", 137, "<<"),
        ("SHIFT_RIGHT", 138, ">>"),
        ("ROTATE_LEFT", 139, "<<<"),
        ("ROTATE_RIGHT", 140, ">>>"),
        ("PLUS_ASSIGN", 145, "+="),
        ("MINUS_ASSIGN", 146, "-="),
        ("TIMES_ASSIGN", 147, "*="),
        ("DIV_ASSIGN", 148, "/="),
        ("MOD_ASSIGN", 149, "%="),
        ("SHIFT_LEFT_ASSIGN", 150, "<<="),
        ("SHIFT_RIGHT_ASSIGN", 151, ">>="),
        ("ROTATE_LEFT_ASSIGN", 152, "<<<="),
        ("ROTATE_RIGHT_ASSIGN", 153, ">>>="),
        ("BITWISE_AND_ASSIGN", 154, "&="),
        ("BITWISE_OR_ASSIGN", 155, "|="),
        ("BITWISE_XOR_ASSIGN", 156, "^="),
        ("LOGICAL_AND_ASSIGN", 157, "&&="),
        ("LOGICAL_OR_ASSIGN", 158, "||="),
        ("POINTER_DEREFERENCE", 168, "<<"),
        ("POSTFIX_DEREFERENCE", 169, ".*"),
        ("ARRAY_SUBSCRIPT", 500, "[]"),
    ];
    let schema = schema();
    let definition = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Operator_Type")
        .expect("Operator_Type enum");
    assert_eq!(definition.backing, Some(JaiType::S32));
    assert_eq!(
        definition
            .values
            .iter()
            .map(|value| {
                (
                    value.name.as_str(),
                    value.discriminant.expect("explicit operator discriminant"),
                )
            })
            .collect::<Vec<_>>(),
        EXPECTED
            .iter()
            .map(|(name, discriminant, _)| (*name, *discriminant))
            .collect::<Vec<_>>()
    );
    for (name, discriminant, spelling) in EXPECTED {
        assert_eq!(
            jai_parse::compiler_operator_type_spelling(discriminant as u32).as_deref(),
            Some(spelling),
            "{name}"
        );
    }
    for (name, discriminant, spelling) in &EXPECTED[..24] {
        let token = jai_parse::operator_token(spelling.as_bytes())
            .unwrap_or_else(|| panic!("missing parser token for `{spelling}`"));
        assert_eq!(
            jai_parse::compiler_operator_type_value(jai_parse::SyntaxOperator::Infix(token)),
            Some(*discriminant as u32),
            "{name}: `{spelling}`"
        );
    }
    assert_eq!(
        jai_parse::compiler_operator_type_value(jai_parse::SyntaxOperator::Prefix(
            jai_parse::operator_token(b"<<").unwrap()
        )),
        Some(168)
    );
    assert_eq!(jai_parse::compiler_postfix_dereference_operator_type(), 169);
    assert_eq!(
        jai_parse::compiler_operator_type_for_name(jai_parse::operators::OperatorName::Index),
        Some(500)
    );

    let source = compiler_module_source();
    assert_eq!(
        source.matches("operator_type: Operator_Type;").count(),
        3,
        "binary, unary, and compound-declaration Code records carry Operator_Type"
    );
    assert!(source.contains("operator_to_string :: (op: Operator_Type) -> string"));
    assert!(source.contains("operator_ascii_characters := \" !"));
    assert!(source.contains("if code >= #char \" \" && code < 127"));
    for (name, _, spelling) in EXPECTED {
        assert!(
            source.contains(&format!("case .{name}; return {spelling:?};")),
            "generated operator_to_string is missing `{name}`"
        );
    }
    for kind in ["BinaryOperator", "UnaryOperator", "CompoundDeclaration"] {
        let field = code_tree_schema::FIELDS
            .iter()
            .find(|field| field.name == "operator_type" && field.node_kind == Some(kind))
            .unwrap_or_else(|| {
                panic!("CodeTree projection table is missing operator_type for {kind}")
            });
        assert_eq!(
            field.operation,
            code_tree_schema::FieldOperation::OperatorType,
            "{kind}"
        );
    }
}

#[test]
fn rejects_code_node_catalog_drift() {
    let mut removed_catalog = schema();
    let removed = removed_catalog.code_node_types.pop().unwrap();
    assert!(matches!(
        validate(&removed_catalog),
        Err(ValidationError::CodeNodeNotCatalogued { name }) if name == removed.name
    ));

    let mut missing = schema();
    missing.code_node_types.push(CodeNodeType {
        name: "Code_Not_Declared".into(),
        base: false,
        kind: Some("Line".into()),
    });
    assert!(matches!(
        validate(&missing),
        Err(ValidationError::CodeNodeMissingDeclaration { name })
            if name == "Code_Not_Declared"
    ));

    let mut invalid_field = schema();
    invalid_field.code_fields[0].node_kind = Some("Missing".into());
    assert!(matches!(
        validate(&invalid_field),
        Err(ValidationError::CodeFieldUnknownKind { field, kind })
            if field == "kind" && kind == "Missing"
    ));
}
#[test]
fn code_node_kinds_follow_the_code_node_kind_enum() {
    let with_kind = |kind: &str| {
        let mut schema = schema();
        // Add an alias, rather than relabelling a real node whose fields require
        // its original kind. Field ownership is checked by the same validator.
        schema
            .module_declarations
            .push("Code_Schema_Probe :: Code_Node;".into());
        schema.code_node_types.push(CodeNodeType {
            name: "Code_Schema_Probe".into(),
            base: false,
            kind: Some(kind.into()),
        });
        validate(&schema)
    };
    for accepted in ["Subscript", "TypeInstantiation", "Directive::Import"] {
        assert_eq!(with_kind(accepted), Ok(()), "{accepted}");
    }
    for rejected in [
        "Missing",
        "TYPE_INSTANTIATION",
        "Directive::",
        "Directive::Expand",
    ] {
        assert!(
            matches!(
                with_kind(rejected),
                Err(ValidationError::CodeNodeUnknownKind { kind, .. }) if kind == rejected
            ),
            "{rejected}"
        );
    }

    assert_eq!(
        crate::rust_projections::code_node_kind_schema_tag("Subscript"),
        Some("BINARY_OPERATOR")
    );
    assert_eq!(
        crate::rust_projections::code_node_kind_schema_tag("Extract"),
        Some("EXTRACT")
    );
    assert_eq!(
        crate::rust_projections::code_node_kind_schema_tag("Member"),
        None
    );
    assert_eq!(
        crate::rust_projections::code_node_kind_schema_tag("Line"),
        Some("UNINITIALIZED")
    );
    assert_eq!(
        crate::rust_projections::code_node_kind_schema_tag("CompoundDeclaration"),
        Some("COMPOUND_DECLARATION")
    );
}
#[test]
fn directive_node_kinds_name_syntax_directives() {
    let schema = schema();
    let directives = schema
        .code_node_types
        .iter()
        .filter_map(|node| node.kind.as_deref())
        .chain(
            schema
                .code_fields
                .iter()
                .filter_map(|field| field.node_kind.as_deref()),
        )
        .filter_map(|kind| kind.strip_prefix("Directive::"))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(directives.contains("Run"));
    for directive in directives {
        assert!(
            ron::from_str::<jai_parse::DirectiveKind>(directive).is_ok(),
            "Directive::{directive} names no jai_parse::DirectiveKind"
        );
    }
    assert!(ron::from_str::<jai_parse::DirectiveKind>("Missing").is_err());
}
#[test]
fn preload_type_names_are_declared_by_preload() {
    let preload = include_str!("../../../modules/Preload/module.jai");
    for name in PRELOAD_TYPE_NAMES {
        assert!(
            preload
                .lines()
                .any(|line| line.starts_with(&format!("{name} :: "))),
            "Preload does not declare {name}"
        );
    }
}
#[test]
fn rejects_unresolved_types() {
    let mut schema = schema();
    schema.records[0].fields[0].jai = JaiType::Named("Missing".into());
    schema.records[0].fields[0].default = None;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::UnresolvedType { .. })
    ));
}
#[test]
fn rejects_invalid_defaults() {
    let mut schema = schema();
    {
        let version = schema
            .records
            .iter_mut()
            .find(|record| record.name == "Build_Options.Os_Version")
            .expect("Build_Options.Os_Version record");
        version
            .fields
            .iter_mut()
            .find(|field| field.name == "major")
            .expect("Os_Version.major field")
            .default = Some(DefaultValue::String("not an integer".into()));
    }
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::InvalidDefault { record, field, .. })
            if record == "Build_Options.Os_Version" && field == "major"
    ));
    {
        let version = schema
            .records
            .iter_mut()
            .find(|record| record.name == "Build_Options.Os_Version")
            .expect("Build_Options.Os_Version record");
        version
            .fields
            .iter_mut()
            .find(|field| field.name == "major")
            .expect("Os_Version.major field")
            .default = Some(DefaultValue::UInt(1));
    }
    validate(&schema).expect("an in-range u8 default is valid");
}
#[test]
fn rejects_unknown_enum_defaults() {
    let mut schema = schema();
    let field = schema
        .records
        .iter_mut()
        .find(|record| record.name == "Build_Options")
        .unwrap()
        .fields
        .iter_mut()
        .find(|field| field.name == "output_type")
        .unwrap();
    field.default = Some(DefaultValue::Enum("MISSING".into()));
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::UnknownEnumDefault { .. })
    ));
}

#[test]
fn text_output_flags_are_typed_and_default_to_both_reports() {
    let schema = schema();
    let module = crate::compiler_module::generate_jai_module(&schema);
    assert!(module.contains("Text_Output_Flags :: enum_flags u32 {"));
    assert!(module.contains(
        "text_output_flags: Text_Output_Flags = .OUTPUT_LINK_LINE | .OUTPUT_TIMING_INFO;"
    ));
}

#[test]
fn build_options_common_record_is_real_storage_and_only_promotes_its_members() {
    let schema = schema();
    let common = schema
        .records
        .iter()
        .find(|record| record.name == "Commonly_Propagated")
        .expect("Commonly_Propagated record");
    assert!(common.inline);
    assert_eq!(common.rust_name.as_deref(), Some("CommonlyPropagated"));

    let options = schema
        .records
        .iter()
        .find(|record| record.name == "Build_Options")
        .expect("Build_Options record");
    let common_field = options
        .fields
        .iter()
        .find(|field| field.name == "Commonly_Propagated")
        .expect("embedded common field");
    assert_eq!(
        common_field.jai,
        JaiType::Named("Commonly_Propagated".into())
    );
    assert!(common_field.using);
    assert_eq!(
        common_field.rust_name.as_deref(),
        Some("commonly_propagated")
    );
    for outer in [
        "output_path",
        "import_path",
        "command_line",
        "user_data_u64",
        "user_data_string",
        "user_data_pointer",
        "user_data_pointer_size",
    ] {
        assert!(options.fields.iter().any(|field| field.name == outer));
        assert!(!common.fields.iter().any(|field| field.name == outer));
    }
    for promoted in [
        "stack_trace",
        "array_bounds_check",
        "cast_bounds_check",
        "arithmetic_overflow_check",
        "math_bounds_check",
        "null_pointer_check",
        "backtrace_on_crash",
        "os_target",
        "cpu_target",
        "machine_options",
        "use_custom_link_command",
        "llvm_options",
    ] {
        assert!(common.fields.iter().any(|field| field.name == promoted));
        assert!(!options.fields.iter().any(|field| field.name == promoted));
    }

    let llvm = schema
        .records
        .iter()
        .find(|record| record.name == "Build_Options_LLVM_Options")
        .expect("complete LLVM option record");
    assert_eq!(llvm.fields.len(), 22);
    assert!(
        common
            .fields
            .iter()
            .any(|field| field.name == "llvm_options")
    );
    let machine_options = common
        .fields
        .iter()
        .find(|field| field.name == "machine_options")
        .expect("fixed machine-options bytes");
    assert_eq!(
        machine_options.jai,
        JaiType::FixedArray(Box::new(JaiType::U8), 256)
    );
    assert_eq!(machine_options.rust, "[u8; 256]");
    assert_eq!(
        machine_options.default,
        Some(DefaultValue::ZeroedFixedArray(256))
    );

    let module = generate_jai_module(&schema);
    assert!(module.contains("using Commonly_Propagated: struct {"));
    assert!(!module.contains("Commonly_Propagated :: struct {"));
    assert!(module.contains("Os_Version :: struct {"));
    assert!(module.contains("minimum_os_version: Build_Options.Os_Version;"));
    assert!(module.contains("write_added_strings: bool = true;"));
    assert!(module.contains("maximum_polymorph_depth: s64 = 100;"));
    assert!(module.contains(
        "maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast: s64 = 5000;"
    ));
    assert!(module.contains("entry_point_name: string = \"main\";"));
    assert!(module.contains("enable_unix_runtime_frame_information: bool = true;"));
    assert!(module.contains("enable_loop_unrolling: bool = true;"));
    assert!(module.contains("verify_input: bool = true;"));
}

#[test]
fn compiler_module_renders_escaped_strings_and_exact_fixed_array_defaults() {
    let mut schema = schema();
    let expected = "Program \"Jai\"\\build\nπ";
    let expected_argument = "flag \"quoted\"\\path\nπ";
    let byte_default = "A\"\\\nπ\0";
    {
        let options = schema
            .records
            .iter_mut()
            .find(|record| record.name == "Build_Options")
            .expect("Build_Options record");
        let entry_name = options
            .fields
            .iter_mut()
            .find(|field| field.name == "entry_point_name")
            .expect("entry-point field");
        entry_name.default = Some(DefaultValue::String(expected.into()));
        options
            .fields
            .iter_mut()
            .find(|field| field.name == "output_path")
            .expect("output path field")
            .default = Some(DefaultValue::String(byte_default.into()));
        options
            .fields
            .iter_mut()
            .find(|field| field.name == "import_path")
            .expect("import path field")
            .default = Some(DefaultValue::Strings(vec!["π".into(), String::new()]));
    }
    {
        let command_line = schema
            .records
            .iter_mut()
            .find(|record| record.name == "Build_Options_LLVM_Options")
            .expect("LLVM options record")
            .fields
            .iter_mut()
            .find(|field| field.name == "command_line")
            .expect("LLVM command-line field");
        command_line.default = Some(DefaultValue::Strings(vec![expected_argument.into()]));
    }
    validate(&schema).expect("string source default remains valid");

    let module = generate_jai_module(&schema);
    let entry_declaration = module
        .lines()
        .find(|line| line.trim_start().starts_with("entry_point_name:"))
        .expect("generated entry-point declaration");
    let literal = entry_declaration
        .split_once(" = ")
        .expect("generated field default")
        .1
        .strip_suffix(';')
        .expect("generated field terminator");
    assert_eq!(
        jai_parse::decode_string_literal(literal.as_bytes()).expect("Jai string literal"),
        expected.as_bytes()
    );
    let command_line_declaration = module
        .lines()
        .find(|line| {
            line.trim_start()
                .starts_with("command_line: [] string = string.[")
        })
        .expect("generated LLVM command-line default");
    let argument_literal = command_line_declaration
        .split_once("string.[")
        .expect("typed string-array literal")
        .1
        .strip_suffix("];")
        .expect("typed string-array terminator");
    assert_eq!(
        jai_parse::decode_string_literal(argument_literal.as_bytes())
            .expect("Jai array string literal"),
        expected_argument.as_bytes()
    );
    assert!(module.contains("command_line: [] string = string.[];"));
    let rust = generate_engine_build_options(&schema);
    assert!(rust.contains("output_path: vec![65, 34, 92, 10, 207, 128, 0],"));
    assert!(rust.contains("import_path: vec![vec![207, 128], vec![]],"));
    assert!(rust.contains("target_system_cpu: \"\".to_owned(),"));

    let machine_declaration = module
        .lines()
        .find(|line| line.trim_start().starts_with("machine_options:"))
        .expect("generated fixed-array declaration");
    let zeros = machine_declaration
        .split_once(" = .[")
        .expect("fixed-array default")
        .1
        .strip_suffix("];")
        .expect("fixed-array literal terminator");
    let values = zeros.split(", ").collect::<Vec<_>>();
    assert_eq!(values.len(), 256);
    assert!(values.iter().all(|value| *value == "0"));
    assert!(module.contains("x64_options: X64_Options;"));
    assert!(module.contains("llvm_options: Build_Options_LLVM_Options;"));
}

#[test]
fn inline_enum_backings_and_member_types_come_from_the_schema() {
    let mut schema = schema();
    let common = schema
        .records
        .iter_mut()
        .find(|record| record.name == "Commonly_Propagated")
        .expect("Commonly_Propagated record");
    {
        let field = |name: &str| {
            common
                .fields
                .iter()
                .find(|field| field.name == name)
                .unwrap_or_else(|| panic!("missing Build_Options common member {name}"))
        };
        assert!(matches!(
            &field("array_bounds_check").jai,
            JaiType::InlineEnum {
                backing,
                flags: false,
                ..
            } if matches!(backing.as_ref(), JaiType::U8)
        ));
        assert!(matches!(
            &field("cast_bounds_check").jai,
            JaiType::InlineEnum {
                backing,
                flags: false,
                values,
                ..
            } if matches!(backing.as_ref(), JaiType::U8)
                && values.iter().map(|value| (value.name.as_str(), value.discriminant)).collect::<Vec<_>>()
                    == [("OFF", Some(0)), ("NONFATAL", Some(1)), ("FATAL", Some(2))]
        ));
        assert_eq!(
            field("arithmetic_overflow_check").jai,
            JaiType::MemberType("cast_bounds_check".into())
        );
        assert_eq!(
            field("math_bounds_check").jai,
            JaiType::MemberType("cast_bounds_check".into())
        );
        assert!(matches!(
            &field("null_pointer_check").jai,
            JaiType::InlineEnum {
                backing,
                flags: false,
                ..
            } if matches!(backing.as_ref(), JaiType::U8)
        ));
        assert_eq!(
            field("backtrace_on_crash").jai,
            JaiType::MemberType("null_pointer_check".into())
        );
        assert!(matches!(
            &field("emit_debug_info").jai,
            JaiType::InlineEnum {
                backing,
                flags: false,
                values,
                ..
            } if matches!(backing.as_ref(), JaiType::U32)
                && values.iter().map(|value| (value.name.as_str(), value.discriminant)).collect::<Vec<_>>()
                    == [("NONE", Some(0)), ("DWARF", Some(1)), ("CODEVIEW", Some(2)), ("DEFAULT", Some(3))]
        ));
        assert_eq!(
            field("emit_debug_info").default,
            Some(DefaultValue::Enum("DEFAULT".into()))
        );
        assert_eq!(
            field("dead_code_elimination").default,
            Some(DefaultValue::Enum("MODULES_ONLY".into()))
        );
        assert!(matches!(
            &field("info_flags").jai,
            JaiType::InlineEnum {
                backing,
                flags: true,
                values,
                ..
            } if matches!(backing.as_ref(), JaiType::U32)
                && values.iter().map(|value| (value.name.as_str(), value.discriminant)).collect::<Vec<_>>()
                    == [("POLYMORPH_MATCH", Some(1)), ("POLYMORPH_DEDUPLICATE", Some(2))]
        ));
        assert_eq!(
            field("enable_bytecode_deduplication").default,
            Some(DefaultValue::Bool(true))
        );
        assert_eq!(
            field("max_bytecode_instructions_for_inlined_initializer").default,
            Some(DefaultValue::UInt(0))
        );
        assert_eq!(
            field("x64_options").jai,
            JaiType::Named("X64_Options".into())
        );
    }
    let array_check = common
        .fields
        .iter_mut()
        .find(|field| field.name == "array_bounds_check")
        .expect("array check field");
    let JaiType::InlineEnum { backing, .. } = &mut array_check.jai else {
        panic!("array check is an inline enum");
    };
    **backing = JaiType::U32;

    validate(&schema).expect("u32 is a valid inline enum backing");
    let rust = generate_engine_build_options(&schema);
    assert!(rust.contains("#[repr(u32)]"));
    assert!(rust.contains("pub enum ArrayBoundsCheck"));
    assert!(rust.contains("pub enum FatalityCheck"));
    assert!(rust.contains("pub enum ToggleCheck"));
    assert!(rust.contains("pub machine_options: [u8; 256]"));
    assert!(rust.contains("machine_options: [0; 256]"));
    assert!(rust.contains("#[serde(with = \"machine_options_serde\")]"));
    assert!(rust.contains("deserialize_tuple(256, FixedByteArrayVisitor)"));
    assert!(rust.contains("sequence.next_element::<IgnoredAny>()?.is_some()"));

    let module = generate_jai_module(&schema);
    assert!(module.contains("array_bounds_check: enum u32 {"));
    assert!(module.contains("arithmetic_overflow_check: type_of(cast_bounds_check) = .NONFATAL;"));
    assert!(module.contains("math_bounds_check: type_of(cast_bounds_check) = .NONFATAL;"));
    assert!(module.contains("backtrace_on_crash: type_of(null_pointer_check) = .ON;"));
    assert!(module.contains("max_bytecode_instructions_for_inlined_initializer: s32 = 0;"));
    assert!(module.contains("machine_options: [256] u8 = .["));
    assert!(module.contains("x64_options: X64_Options;"));
}

#[test]
fn mixed_explicit_and_implicit_discriminants_match_across_projections() {
    let mut schema = schema();
    {
        let report = schema
            .enums
            .iter_mut()
            .find(|definition| definition.name == "Report")
            .expect("Report enum");
        report.values[0].discriminant = Some(0);
        report.values[1].discriminant = Some(5);
        report.values[2].discriminant = None;
        report.values[3].discriminant = None;
    }
    {
        let common = schema
            .records
            .iter_mut()
            .find(|record| record.name == "Commonly_Propagated")
            .expect("Commonly_Propagated record");
        let array_check = common
            .fields
            .iter_mut()
            .find(|field| field.name == "array_bounds_check")
            .expect("array check field");
        let JaiType::InlineEnum { values, .. } = &mut array_check.jai else {
            panic!("array check is an inline enum");
        };
        values[1].discriminant = Some(5);
        values[2].discriminant = None;
    }
    validate(&schema).expect("mixed explicit and implicit enum values are valid");

    let jai = generate_jai_module(&schema);
    assert!(jai.contains("ERROR :: 0;"));
    assert!(jai.contains("ERROR_CONTINUABLE :: 5;"));
    assert!(jai.contains("WARNING :: 6;"));
    assert!(jai.contains("INFO :: 7;"));
    assert!(jai.contains("OFF :: 0;\n    ON :: 5;\n    ALWAYS :: 6;"));

    let rust = generate_engine_build_options(&schema);
    assert!(
        rust.contains("pub enum ArrayBoundsCheck {\n    OFF = 0,\n    ON = 5,\n    ALWAYS = 6,")
    );
    let rust_api = generate_compiler_api_enums(&schema);
    assert!(rust_api.contains("Error = 0,"));
    assert!(rust_api.contains("ErrorContinuable = 5,"));
    assert!(rust_api.contains("Warning = 6,"));
    assert!(rust_api.contains("Info = 7,"));
}

#[test]
fn member_type_references_must_resolve_to_an_earlier_member() {
    let mut schema = schema();
    let common = schema
        .records
        .iter_mut()
        .find(|record| record.name == "Commonly_Propagated")
        .expect("Commonly_Propagated record");
    let arithmetic = common
        .fields
        .iter_mut()
        .find(|field| field.name == "arithmetic_overflow_check")
        .expect("arithmetic check field");
    arithmetic.jai = JaiType::MemberType("math_bounds_check".into());
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::InvalidMemberType {
            record,
            field,
            referenced
        }) if record == "Commonly_Propagated"
            && field == "arithmetic_overflow_check"
            && referenced == "math_bounds_check"
    ));
}

#[test]
fn inline_enum_discriminants_must_fit_the_declared_backing() {
    let mut schema = schema();
    let common = schema
        .records
        .iter_mut()
        .find(|record| record.name == "Commonly_Propagated")
        .expect("Commonly_Propagated record");
    let cast = common
        .fields
        .iter_mut()
        .find(|field| field.name == "cast_bounds_check")
        .expect("cast check field");
    let JaiType::InlineEnum { values, .. } = &mut cast.jai else {
        panic!("cast check is an inline enum");
    };
    values[2].discriminant = Some(256);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::InvalidEnumDiscriminant {
            enum_name,
            name,
            discriminant: 256,
            backing,
        }) if enum_name == "Commonly_Propagated.cast_bounds_check"
            && name == "FATAL"
            && backing == "U8"
    ));
}

#[test]
fn flag_enum_discriminants_are_single_u32_bits() {
    let mut schema = schema();
    let flags = schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "Text_Output_Flags")
        .unwrap();
    flags.values[0].discriminant = Some(3);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::InvalidFlagDiscriminant {
            enum_name,
            name,
            discriminant: Some(3),
        }) if enum_name == "Text_Output_Flags" && name == "OUTPUT_LINK_LINE"
    ));
}

#[test]
fn rejects_enum_defaults_for_non_enum_named_types() {
    let mut schema = schema();
    let field = schema
        .records
        .iter_mut()
        .find(|record| record.name == "Commonly_Propagated")
        .unwrap()
        .fields
        .iter_mut()
        .find(|field| field.name == "llvm_options")
        .unwrap();
    field.default = Some(DefaultValue::Enum("MISSING".into()));
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::EnumDefaultForNonEnum { .. })
    ));
}
#[test]
fn rejects_unowned_fields() {
    let mut schema = schema();
    schema.records[0].fields[0].owner = None;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::UnownedField { .. })
    ));
}
#[test]
fn rejects_operations_without_emitted_targets() {
    let mut schema = schema();
    schema.operations[0].emitted_target = None;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::MissingOperationTarget { .. })
    ));
}
#[test]
fn rejects_duplicate_enum_values() {
    let mut schema = schema();
    let value = schema.enums[0].values[0].clone();
    schema.enums[0].values.push(value);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::DuplicateEnumValue { .. })
    ));
}
#[test]
fn rejects_unknown_enum_backing_type() {
    let mut schema = schema();
    schema.enums[0].backing = Some(JaiType::String);
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::UnknownBackingType { .. })
    ));
}
#[test]
fn rejects_enum_discriminant_collisions() {
    let mut schema = schema();
    let definition = schema
        .enums
        .iter_mut()
        .find(|definition| definition.name == "Optimization_Type")
        .unwrap();
    definition.values[1].discriminant = definition.values[0].discriminant;
    assert!(matches!(
        validate(&schema),
        Err(ValidationError::DiscriminantCollision { .. })
    ));
}
fn artifact_paths() -> Vec<&'static str> {
    ARTIFACTS.iter().map(|artifact| artifact.path).collect()
}
#[test]
fn checked_artifacts_are_deterministic_and_path_free() {
    let schema = schema();
    let dispatch = dispatch_schema();
    for artifact in ARTIFACTS {
        let contents = artifact.contents(&schema, &dispatch);
        assert_eq!(contents, artifact.contents(&schema, &dispatch));
        assert!(!contents.contains("OUT_DIR"));
        assert!(!contents.contains("/home/"));
        assert!(!contents.contains("\\home\\"));
        for drive in b'A'..=b'Z' {
            assert!(
                !contents.contains(&format!("{}:\\", char::from(drive))),
                "artifact {} leaked a Windows path",
                artifact.path
            );
        }
        assert!(!contents.contains("2026-"));
    }
    let read_all = |root: &std::path::Path| {
        artifact_paths()
            .into_iter()
            .map(|path| std::fs::read(root.join(path)).unwrap())
            .collect::<Vec<_>>()
    };
    let first_root = jai_test_support::TestRoot::new("compiler-schema-artifacts");
    let second_root = jai_test_support::TestRoot::new("compiler-schema-artifacts");
    write_generated_artifacts(&first_root, &schema, &dispatch).unwrap();
    write_generated_artifacts(&second_root, &schema, &dispatch).unwrap();
    let first_bytes = read_all(&first_root);
    assert_eq!(first_bytes, read_all(&second_root));
    write_generated_artifacts(&first_root, &schema, &dispatch).unwrap();
    assert_eq!(first_bytes, read_all(&first_root));
}
#[test]
fn stale_check_reports_all_files_without_writing() {
    let root = jai_test_support::TestRoot::new("compiler-schema-artifacts");
    let schema = schema();
    let dispatch = dispatch_schema();
    write_generated_artifacts(&root, &schema, &dispatch).unwrap();
    for (index, path) in artifact_paths().into_iter().enumerate() {
        std::fs::write(root.join(path), format!("stale artifact {index}\n")).unwrap();
    }
    let modified = || {
        artifact_paths()
            .into_iter()
            .map(|path| {
                std::fs::metadata(root.join(path))
                    .unwrap()
                    .modified()
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    let before = modified();
    let stale = stale_generated_artifacts(&root, &schema, &dispatch).unwrap();
    assert_eq!(stale, artifact_paths());
    assert_eq!(before, modified());
}
#[test]
fn checked_artifacts_are_current_and_owned() {
    let root = workspace_root();
    assert_eq!(
        stale_generated_artifacts(&root, &schema(), &dispatch_schema()).unwrap(),
        Vec::<&str>::new(),
        "run cargo run -p jai_compiler_schema --features schema-gen --bin update-compiler-schema"
    );
    let mut generated_files = std::collections::BTreeSet::new();
    for crate_dir in std::fs::read_dir(root.join("crates")).unwrap() {
        let crate_dir = crate_dir.unwrap().path();
        let Ok(entries) = std::fs::read_dir(crate_dir.join("generated")) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            generated_files.insert(path.strip_prefix(&root).unwrap().to_path_buf());
        }
    }
    assert_eq!(
        generated_files,
        artifact_paths()
            .into_iter()
            .map(std::path::PathBuf::from)
            .collect::<std::collections::BTreeSet<_>>(),
        "every file under a crate's generated/ directory is an ARTIFACTS entry"
    );
}
#[test]
fn optimization_type_preserves_existing_discriminants() {
    let definition = schema()
        .enums
        .into_iter()
        .find(|definition| definition.name == "Optimization_Type")
        .unwrap();
    let values = definition
        .values
        .into_iter()
        .map(|value| (value.name, value.discriminant))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(values.get("DEBUG"), Some(&Some(0)));
    assert_eq!(values.get("OPTIMIZED"), Some(&Some(1)));
    assert_eq!(values.get("VERY_OPTIMIZED"), Some(&Some(2)));
    assert_eq!(values.get("VERY_DEBUG"), Some(&Some(3)));
}
#[test]
fn generated_module_is_parseable_jai() {
    jai_base::run_on_compiler_stack(|| {
        let schema = schema();
        let source = generate_jai_module(&schema);
        use jai_parse::NodeView as V;
        let parsed = jai_parse::parse(jai_base::FileId(0), source.as_bytes());
        let syntax_errors = parsed
            .tree
            .nodes()
            .filter(|(_, v)| matches!(v, V::Error | V::Missing))
            .collect::<Vec<_>>();
        assert!(
            syntax_errors.is_empty(),
            "syntax error nodes: {syntax_errors:?}\n{source}"
        );
        let diagnostics = parsed.diagnostics().collect::<Vec<_>>();
        assert!(
            diagnostics.is_empty(),
            "lexer/parser diagnostics: {diagnostics:?}\n{source}"
        );
        // Find declarations by binding, not by matching a type use or a comment.
        // Nested records are declared with their leaf name inside the parent.
        let named = |tree: &jai_parse::SyntaxTree, node| match tree.node(node) {
            V::Declaration { declaration, .. } => Some(declaration),
            _ => None,
        };
        let declares = |id, name: &str| {
            named(&parsed.tree,id).is_some_and(|decl| parsed.tree.list(decl.targets).any(|target| matches!(parsed.tree.node(target), V::Name{token,..} if parsed.lexed.identifier_text(token).as_deref()==Some(name))))
        };
        let declared_name = |name: &str| {
            let Some((parent, child)) = name.split_once('.') else {
                return parsed.tree.nodes().any(|(id, _)| declares(id, name));
            };
            parsed
                .tree
                .file_items()
                .into_iter()
                .flatten()
                .filter(|&id| declares(id, parent))
                .filter_map(|id| named(&parsed.tree, id))
                .flat_map(|decl| parsed.tree.list(decl.values))
                .any(|value| {
                    let V::Aggregate { parts, .. } = parsed.tree.node(value) else {
                        return false;
                    };
                    let V::Block { items } = parsed.tree.node(parts.body) else {
                        return false;
                    };
                    parsed.tree.list(items).any(|id| declares(id, child))
                })
        };
        for name in schema
            .records
            .iter()
            .map(|record| record.name.as_str())
            .chain(
                schema
                    .operations
                    .iter()
                    .map(|operation| operation.name.as_str()),
            )
        {
            assert!(
                declared_name(name),
                "generated name {name:?} did not appear in a parsed declaration\n{source}"
            );
        }
    });
}
#[test]
fn preload_enums_match_the_schema_and_leave_the_compiler_module() {
    let preload = include_str!("../../../modules/Preload/module.jai");
    let module = compiler_module_source();
    let preload_enums = schema()
        .enums
        .into_iter()
        .filter(|definition| definition.preload)
        .collect::<Vec<_>>();
    assert!(!preload_enums.is_empty());
    for definition in preload_enums {
        let declaration = enum_declaration(&definition);
        if !preload.contains(&declaration) {
            // Preload spells the flag values explicitly in hexadecimal.
            assert_eq!(definition.name, "For_Flags");
            assert_eq!(definition.backing, Some(JaiType::U8));
            assert!(definition.flags);
            assert_eq!(definition.values, vec![
                EnumValue {
                    name: "POINTER".into(),
                    discriminant: Some(1),
                },
                EnumValue {
                    name: "REVERSE".into(),
                    discriminant: Some(2),
                },
            ]);
            let start = preload
                .find("For_Flags :: enum_flags u8 {")
                .expect("Preload For_Flags declaration");
            let end = start + preload[start..].find('}').expect("Preload For_Flags body") + 1;
            let source = &preload[start..end];
            assert!(source.contains("POINTER :: 0x1;"));
            assert!(source.contains("REVERSE :: 0x2;"));
        } else {
            assert!(
                preload.contains(&declaration),
                "Preload must declare, as the schema does:\n{declaration}"
            );
        }
        assert!(!module.contains(&format!("{} :: enum", definition.name)));
    }
}

#[test]
fn generated_module_types_enum_members_and_operations() {
    let source = compiler_module_source();
    assert!(source.contains("Build_Options_During_Compile :: struct {"));
    assert!(source.contains(
        "set_build_options_dc :: (options: Build_Options_During_Compile, workspace: Workspace = 0)"
    ));
    assert!(source.contains("output_type: Output_Type = .EXECUTABLE;"));
    assert!(source.contains("os_target: Operating_System_Tag = .LINUX;"));
    assert!(source.contains("cpu_target: CPU_Tag = .X64;"));
    assert!(source.contains("dead_code_elimination: enum u8 {"));
    assert!(source.contains("SKIP_PROCEDURE_BODIES :: 8;"));
    assert!(source.contains("compiler_begin_intercept :: (workspace: Workspace = 0, flags: Intercept_Flags = .NONE) #compiler;"));
    assert!(source.contains("compiler_set_workspace_status :: (status: Compiler_Workspace_Status, workspace: Workspace = 0) #compiler;"));
    // Names, positions, and defaults match the real Compiler call sites.
    assert!(
        source
            .contains(
                "compiler_report :: (message: string, loc := #caller_location, mode := Report.ERROR) #compiler;"
            )
    );
}

#[test]
fn report_modes_preserve_order_and_backing() {
    let schema = schema();
    let report = schema
        .enums
        .iter()
        .find(|definition| definition.name == "Report")
        .expect("Report enum");
    assert_eq!(report.backing, None);
    assert_eq!(
        report
            .values
            .iter()
            .map(|value| (value.name.as_str(), value.discriminant))
            .collect::<Vec<_>>(),
        [
            ("ERROR", None),
            ("ERROR_CONTINUABLE", None),
            ("WARNING", None),
            ("INFO", None),
        ]
    );

    let rust = generate_compiler_api_enums(&schema);
    assert!(rust.contains("Error = 0,"));
    assert!(rust.contains("ErrorContinuable = 1,"));
    assert!(rust.contains("Warning = 2,"));
    assert!(rust.contains("Info = 3,"));
}

#[test]
fn compiler_source_location_is_the_preload_reexport() {
    let source = compiler_module_source();
    assert!(source.contains("Preload :: #import \"Preload\";"));
    assert!(source.contains("Source_Code_Location :: Preload.Source_Code_Location;"));
    assert!(!source.contains("Source_Code_Location :: struct {"));
}

#[test]
fn compiler_message_fields_use_nested_enums() {
    let schema = schema();
    let definition = crate::field_enums::field_enum(&schema, "Message", "kind");
    assert_eq!(definition.backing, Some(JaiType::U8));
    let module_type = crate::field_enums::field_enum(&schema, "Message_Import", "module_type");
    assert_eq!(
        module_type
            .values
            .iter()
            .map(|value| (value.name.as_str(), value.discriminant))
            .collect::<Vec<_>>(),
        [
            ("UNINITIALIZED", Some(0)),
            ("PRELOAD", Some(1)),
            ("RUNTIME_SUPPORT", Some(2)),
            ("MAIN_PROGRAM", Some(3)),
            ("FILE", Some(4)),
        ]
    );
    let source = compiler_module_source();
    assert!(!source.contains("Compiler_Message_Kind"));
    assert_eq!(source.matches("kind: type_of(Message.kind);").count(), 5);
    assert!(source.contains("enclosing_import: *Message_Import;"));
    assert!(source.contains("from_a_string: bool = false;"));
}

#[test]
fn message_payload_kind_fields_share_the_field_owned_type() {
    let schema = schema();
    for record in [
        "Message_Failed_Import",
        "Message_Phase",
        "Message_Debug_Dump",
        "Message_Complete",
        "Message_Typechecked",
    ] {
        let declaration = schema
            .records
            .iter()
            .find(|declaration| declaration.name == record)
            .unwrap_or_else(|| panic!("{record} declaration"));
        let kind = declaration
            .fields
            .iter()
            .find(|field| field.name == "kind")
            .unwrap_or_else(|| panic!("{record}.kind field"));
        assert_eq!(
            kind.jai,
            JaiType::MemberType("Message.kind".into()),
            "{record} must use the canonical Message.kind type"
        );
    }
}

#[test]
fn code_type_instantiation_flags_match_the_published_discriminants() {
    let schema = schema();
    let field = schema
        .code_fields
        .iter()
        .find(|field| {
            field.node_kind.as_deref() == Some("TypeInstantiation") && field.name == "inst_flags"
        })
        .expect("Code_Type_Instantiation.inst_flags field");
    let JaiType::InlineEnum {
        backing,
        flags,
        values,
        ..
    } = &field.jai
    else {
        panic!("expected inline type-instantiation flags");
    };
    assert_eq!(backing.as_ref(), &JaiType::U32);
    assert!(*flags);
    assert_eq!(
        values
            .iter()
            .map(|value| (value.name.as_str(), value.discriminant))
            .collect::<Vec<_>>(),
        [
            ("VARARGS", Some(1)),
            ("RESIZABLE", Some(2)),
            ("TYPE_OF_PROCEDURE", Some(4)),
            ("TYPE_DIRECTIVE", Some(8)),
            ("TYPE_DIRECTIVE_DISTINCT", Some(16)),
            ("TYPE_DIRECTIVE_ISA", Some(32)),
            ("ARRAY_VIEW", Some(64)),
            ("INTERFACE", Some(128)),
        ]
    );
}

#[test]
fn code_node_flags_are_anonymous_u32_flags_and_match_internal_typed_bits() {
    let schema = schema();
    let source = compiler_module_source();
    assert!(source.contains("node_flags: enum_flags u32 {"));
    assert!(source.contains("EXPRESSION_IS_SPREAD :: 1;"));
    assert!(source.contains("NO_ARRAY_BOUNDS_CHECK :: 2;"));
    assert!(source.contains("ALLOWED_BY_CONTEXT :: 4;"));
    assert!(source.contains("STATEMENT_IS_DEFERRED :: 8;"));
    assert!(source.contains("IS_PARENTHESIZED :: 16;"));
    assert!(source.contains("CREATED_BY_DESUGARING :: 256;"));
    assert!(source.contains("EXPRESSION_IS_DEPRECATED :: 2147483648;"));
    assert!(!source.contains("Code_Node_Flags ::"));

    let field = schema
        .code_fields
        .iter()
        .find(|field| field.name == "node_flags" && field.node_kind.is_none())
        .expect("Code_Node.node_flags field");
    let JaiType::InlineEnum {
        backing,
        flags,
        values,
        ..
    } = &field.jai
    else {
        panic!("Code_Node.node_flags is an inline enum_flags field");
    };
    assert_eq!(backing.as_ref(), &JaiType::U32);
    assert!(*flags);
    let schema_members = crate::schema::resolved_enum_discriminants(values)
        .map(|(value, discriminant)| {
            (
                value.name.as_str(),
                u32::try_from(discriminant).expect("flag value fits u32"),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let internal_members = [
        (
            "EXPRESSION_IS_SPREAD",
            jai_codetree::CodeNodeFlags::EXPRESSION_IS_SPREAD.bits(),
        ),
        (
            "NO_ARRAY_BOUNDS_CHECK",
            jai_codetree::CodeNodeFlags::NO_ARRAY_BOUNDS_CHECK.bits(),
        ),
        (
            "ALLOWED_BY_CONTEXT",
            jai_codetree::CodeNodeFlags::ALLOWED_BY_CONTEXT.bits(),
        ),
        (
            "STATEMENT_IS_DEFERRED",
            jai_codetree::CodeNodeFlags::STATEMENT_IS_DEFERRED.bits(),
        ),
        (
            "IS_PARENTHESIZED",
            jai_codetree::CodeNodeFlags::IS_PARENTHESIZED.bits(),
        ),
        (
            "CREATED_BY_DESUGARING",
            jai_codetree::CodeNodeFlags::CREATED_BY_DESUGARING.bits(),
        ),
        (
            "EXPRESSION_IS_DEPRECATED",
            jai_codetree::CodeNodeFlags::EXPRESSION_IS_DEPRECATED.bits(),
        ),
    ]
    .into_iter()
    .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(schema_members, internal_members);

    use jai_codetree::CodeNodeFlags as Flags;
    let unknown = 1u32 << 30;
    let mut flags = Flags::from_bits_retain(unknown);
    let pair = Flags::IS_PARENTHESIZED | Flags::EXPRESSION_IS_SPREAD;
    flags.insert(Flags::IS_PARENTHESIZED);
    assert!(flags.intersects(pair));
    assert!(!flags.contains(pair));
    flags.insert(Flags::EXPRESSION_IS_SPREAD);
    assert!(flags.contains(pair));
    assert_eq!(flags.bits(), unknown | pair.bits());
    let encoded = ron::to_string(&flags).unwrap();
    assert_eq!(encoded, flags.bits().to_string());
    assert_eq!(ron::from_str::<Flags>(&encoded).unwrap(), flags);
    assert!(Flags::default() < flags);
}

#[test]
fn all_code_flag_domains_have_typed_projections() {
    let schema = schema();
    let code = crate::rust_projections::generate_code_node_flags(&schema)
        + &crate::rust_projections::generate_code_node_data_flags(&schema);
    let protocol = generate_compiler_api_enums(&schema);
    for field in &schema.code_fields {
        let has_mask = match &field.jai {
            JaiType::InlineEnum { flags, .. } => *flags,
            JaiType::Named(name) => schema
                .enums
                .iter()
                .any(|e| e.flags && e.qualified_name() == *name),
            _ => false,
        };
        if has_mask {
            let name =
                crate::rust_projections::rust_variant_name(&field.operation.to_ascii_uppercase());
            let declaration = format!("pub struct Code{name}:");
            assert_eq!(
                code.matches(&declaration).count() + protocol.matches(&declaration).count(),
                1,
                "{}",
                field.operation
            );
        }
    }
}

#[test]
fn code_metadata_flag_types_preserve_schema_bits() {
    use jai_codetree::{
        CodeDeclarationFlags, CodeForFlags, CodeIfFlags, CodeProcedureFlags,
        CodeTypeInstantiationFlags,
    };

    assert_eq!(CodeDeclarationFlags::IS_CONSTANT.bits(), 1u32);
    assert_eq!(CodeForFlags::REVERSE.bits(), 2u8);
    assert_eq!(CodeIfFlags::IS_IFX.bits(), 2u32);
    assert_eq!(CodeTypeInstantiationFlags::INTERFACE.bits(), 128u32);
    assert_eq!(CodeProcedureFlags::QUICK.bits(), 8u64);

    let unknown = CodeProcedureFlags::from_bits_retain(1u64 << 63);
    let flags = unknown | CodeProcedureFlags::QUICK;
    let mut retained = CodeProcedureFlags::default();
    assert!(!retained.intersects(flags));
    retained.insert(unknown);
    assert!(retained.intersects(flags));
    assert!(!retained.contains(flags));
    retained.insert(CodeProcedureFlags::QUICK);
    assert!(retained.contains(flags));
    assert_eq!(retained.bits(), (1u64 << 63) | 8);
}

#[test]
fn code_node_flag_schema_rejects_the_old_string_field_and_dropped_bits() {
    let mut string_field = schema();
    let field = string_field
        .code_fields
        .iter_mut()
        .find(|field| field.name == "node_flags")
        .expect("Code_Node node_flags field");
    field.jai = JaiType::String;
    assert!(matches!(
        validate(&string_field),
        Err(ValidationError::CodeFieldShapeMismatch {
            field,
            ..
        }) if field == "node_flags"
    ));

    let mut dropped_bit = schema();
    let field = dropped_bit
        .code_fields
        .iter_mut()
        .find(|field| field.name == "node_flags")
        .expect("Code_Node node_flags field");
    let JaiType::InlineEnum { values, .. } = &mut field.jai else {
        panic!("Code_Node.node_flags is an inline enum_flags field");
    };
    values.pop();
    assert!(matches!(
        validate(&dropped_bit),
        Err(ValidationError::CodeFieldShapeMismatch {
            field,
            ..
        }) if field == "node_flags"
    ));
}

#[test]
fn failed_import_message_has_the_canonical_public_fields() {
    let schema = schema();
    let declaration = schema
        .records
        .iter()
        .find(|record| record.name == "Message_Failed_Import")
        .expect("Message_Failed_Import declaration");
    assert_eq!(
        declaration.fields[0].jai,
        JaiType::MemberType("Message.kind".into())
    );
    assert!(
        declaration
            .fields
            .iter()
            .any(|field| field.name == "workspace")
    );
    assert!(
        declaration
            .fields
            .iter()
            .any(|field| field.name == "target_module_name")
    );
    assert!(
        declaration
            .fields
            .iter()
            .any(|field| field.name == "diagnostic_code")
    );
    assert!(
        declaration
            .fields
            .iter()
            .any(|field| field.name == "location")
    );
}

#[test]
fn compilation_phase_is_a_public_enum_on_message_phase() {
    let source = compiler_module_source();
    // Discriminants are fixed; READY is 5, not pipeline-ordered.
    assert!(source.contains("Compilation_Phase :: enum u32 {"));
    assert!(source.contains("ALL_SOURCE_CODE_PARSED :: 0;"));
    assert!(source.contains("TYPECHECKED_ALL_WE_CAN :: 1;"));
    assert!(source.contains("ALL_TARGET_CODE_BUILT :: 2;"));
    assert!(source.contains("PRE_WRITE_EXECUTABLE :: 3;"));
    assert!(source.contains("POST_WRITE_EXECUTABLE :: 4;"));
    assert!(source.contains("READY_FOR_CUSTOM_LINK_COMMAND :: 5;"));
    assert!(source.contains("phase: Compilation_Phase;"));
    // Message_Phase must not reintroduce phase as a silent string surface.
    assert!(!source.contains("Message_Phase :: struct {\n    kind: type_of(Message.kind);\n    workspace: Workspace;\n    phase: string;"));
}
#[test]
fn generated_engine_build_options_has_schema_fields_and_defaults() {
    let source = generate_engine_build_options(&schema());
    assert!(source.contains("pub output_type: OutputType"));
    assert!(source.contains("pub commonly_propagated: CommonlyPropagated"));
    assert!(source.contains("pub struct CommonlyPropagated"));
    assert!(source.contains("pub os_target: OperatingSystemTag"));
    assert!(source.contains("pub cpu_target: CpuTag"));
    assert!(source.contains("pub dead_code_elimination: DeadCodeElimination"));
    assert!(source.contains("pub maximum_polymorph_depth: i64"));
    assert!(source.contains("maximum_polymorph_depth: 100,"));
    assert!(source.contains(
        "maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast: 5000,"
    ));
    assert!(source.contains("output_type: OutputType::EXECUTABLE"));
    assert!(source.contains("os_target: OperatingSystemTag::LINUX"));
    assert!(source.contains("dead_code_elimination: DeadCodeElimination::MODULES_ONLY"));
}

#[test]
fn modify_procedure_dispatch_has_workspace_qualified_void_signature() {
    let schema = schema();
    let operation = schema
        .operations
        .iter()
        .find(|op| op.name == "compiler_modify_procedure")
        .unwrap();
    assert_eq!(
        operation.signature,
        "(w: Workspace, body: *Code_Procedure_Body)"
    );
    assert_eq!(operation.emitted_target.as_deref(), Some("ModifyProcedure"));
    assert!(generate_jai_module(&schema).contains("#no_context compiler_modify_procedure :: (w: Workspace, body: *Code_Procedure_Body) #compiler;"));
    let entry = dispatch_entry_by_name("compiler_modify_procedure").unwrap();
    assert_eq!(entry.id, DISPATCH_COMPILER_MODIFY_PROCEDURE);
    assert_eq!(entry.signatures, [
        "(w: Workspace, body: *Code_Procedure_Body) #no_context"
    ]);
    assert!(entry.roles.contains(DispatchRole::CompilerAbi));
}
