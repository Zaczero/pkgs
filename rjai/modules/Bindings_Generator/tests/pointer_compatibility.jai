#import "Basic";
#load "../module.jai";

main :: () {
    source_pointer_types_keep_clang_identity();
    source_less_opaque_types_require_identity();
    print("C pointer source identity controls passed\n");
}

source_pointer_types_keep_clang_identity :: () {
    loaded, load_error := load_libclang();
    assert(loaded, load_error);

    generator: Generator;
    generation: Generator_State;
    initialize_pointer_compatibility_operation(
        *generation, *generator, context.allocator,
    );
    generation.c_integer_profile.char_bits = 8;
    generation.c_integer_profile.pointer_width = 64;
    generation.c_integer_profile.pointer_alignment = 8;
    defer release_generation_operation(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    source := #string SOURCE
void pointer_identity_probe(int choose) {
    struct S { int value; };
    typedef _Atomic(struct S) Atomic_S;
    Atomic_S *atomic_alias;
    _Atomic(struct S) *atomic_direct;
    const _Atomic(struct S) *atomic_const;
    struct S *plain;
    void *void_pointer;
    int **nested_plain;
    const int **nested_const;
    int (*function_int)(int);
    int (*function_long)(long);
    (void)(choose ? atomic_alias : atomic_direct);
    (void)(choose ? atomic_alias : atomic_const);
    (void)(choose ? atomic_alias : plain);
    (void)(choose ? nested_plain : nested_const);
    (void)(choose ? function_int : function_long);
    (void)choose;
    {
        struct S { int value; };
        _Atomic(struct S) *atomic_other;
        (void)(choose ? atomic_alias : atomic_other);
        (void)atomic_other;
    }
}
        SOURCE;
    unsaved: CXUnsavedFile;
    unsaved.Filename = cast(*u8) "/__jai_pointer_compatibility.c";
    unsaved.Contents = source.data;
    unsaved.Length = cast(u64) source.count;
    arguments: [..] *u8;
    arguments.allocator = context.allocator;
    defer array_free(arguments);
    array_add(
        *arguments,
        cast(*u8) "-x",
        cast(*u8) "c",
        cast(*u8) "-std=c11",
    );
    generation.parse.unit = clang_parseTranslationUnit(
        generation.index,
        unsaved.Filename,
        arguments.data,
        cast(s32) arguments.count,
        *unsaved,
        1,
        cast(u32) CXTranslationUnit_DetailedPreprocessingRecord,
    );
    assert(generation.parse.unit != null);

    root := clang_getTranslationUnitCursor(generation.parse.unit);
    atomic_alias := find_variable_cursor(*generation, root, "atomic_alias");
    atomic_direct := find_variable_cursor(*generation, root, "atomic_direct");
    atomic_const := find_variable_cursor(*generation, root, "atomic_const");
    atomic_other := find_variable_cursor(*generation, root, "atomic_other");
    plain := find_variable_cursor(*generation, root, "plain");
    void_pointer := find_variable_cursor(*generation, root, "void_pointer");
    nested_plain := find_variable_cursor(*generation, root, "nested_plain");
    nested_const := find_variable_cursor(*generation, root, "nested_const");
    function_int := find_variable_cursor(*generation, root, "function_int");
    function_long := find_variable_cursor(*generation, root, "function_long");
    assert(
        !is_null_cursor(atomic_alias) && !is_null_cursor(atomic_direct)
            && !is_null_cursor(atomic_const) && !is_null_cursor(atomic_other)
            && !is_null_cursor(plain) && !is_null_cursor(void_pointer)
            && !is_null_cursor(nested_plain) && !is_null_cursor(nested_const)
            && !is_null_cursor(function_int) && !is_null_cursor(function_long),
        "source fixture did not expose every pointer declaration",
    );

    alias_pointee := cursor_pointer_pointee(atomic_alias);
    direct_pointee := cursor_pointer_pointee(atomic_direct);
    const_pointee := cursor_pointer_pointee(atomic_const);
    other_pointee := cursor_pointer_pointee(atomic_other);
    plain_pointee := cursor_pointer_pointee(plain);
    void_pointee := cursor_pointer_pointee(void_pointer);
    nested_plain_pointee := cursor_pointer_pointee(nested_plain);
    nested_const_pointee := cursor_pointer_pointee(nested_const);
    function_int_pointee := cursor_pointer_pointee(function_int);
    function_long_pointee := cursor_pointer_pointee(function_long);

    assert(
        c_source_types_same_without_top_qualifiers(
            *generation, alias_pointee, direct_pointee,
        ),
        "typedef spelling changed the identity of the same atomic record type",
    );
    assert(
        !c_source_types_same_without_top_qualifiers(
            *generation, alias_pointee, other_pointee,
        ),
        "block-scope records with identical spelling and layout shared identity",
    );
    assert(
        !c_source_types_same_without_top_qualifiers(
            *generation, alias_pointee, plain_pointee,
        ),
        "an atomic wrapper compared equal to its non-atomic record",
    );
    assert(
        c_source_types_same_without_top_qualifiers(
            *generation, alias_pointee, const_pointee,
        ),
        "top-level pointee const was not ignored for C pointer compatibility",
    );
    assert(
        !c_source_types_same_without_top_qualifiers(
            *generation,
            nested_plain_pointee, nested_const_pointee,
        ),
        "nested pointee const was discarded",
    );
    assert(
        !c_source_types_same_without_top_qualifiers(
            *generation,
            function_int_pointee, function_long_pointee,
        ),
        "different function prototypes compared as one source type",
    );

    same_spelling_left: CType;
    same_spelling_left.unsupported_spelling = "opaque diagnostic spelling";
    same_spelling_right: CType;
    same_spelling_right.unsupported_spelling = "opaque diagnostic spelling";
    left_pointer: CType;
    left_pointer.pointer_to = *same_spelling_left;
    right_pointer: CType;
    right_pointer.pointer_to = *same_spelling_right;

    source_declaration: Declaration;
    source_declaration.type = *left_pointer;
    source_info := New(Declaration_Info, allocator = generation.allocator);
    assert(source_info != null);
    source_info.has_source_type = true;
    source_info.source_type = clang_getCanonicalType(
        clang_getCursorType(atomic_alias),
    );
    source_info.source_type_graph = *left_pointer;
    assert(map_set(
        *generation.info, *source_declaration, source_info,
    ));
    source_pointer_expression: C_Expression_Type;
    source_pointer_expression.kind = .POINTER;
    source_pointer_expression.pointer_type = *left_pointer;
    source_pointer_expression.source_type = alias_pointee;
    source_pointer_expression.source_type_owner = *source_declaration;
    assert(c_pointer_source_type_witness(
        *generation, source_pointer_expression,
    ).kind == alias_pointee.kind);
    replacement_leaf: CType;
    replacement_leaf.unsupported_spelling = "opaque diagnostic spelling";
    replacement_pointer: CType;
    replacement_pointer.pointer_to = *replacement_leaf;
    source_declaration.type = *replacement_pointer;
    assert(c_pointer_source_type_witness(
        *generation, source_pointer_expression,
    ).kind == .Invalid);
    assert(!c_pointer_types_compatible(
        *generation,
        *left_pointer, *replacement_pointer,
        c_pointer_source_type_witness(*generation, source_pointer_expression),
        .{},
    ), "a callback-retyped graph kept the original source witness");

    assert(c_pointer_types_compatible(
        *generation,
        *left_pointer, *right_pointer, alias_pointee, direct_pointee,
    ));
    assert(!c_pointer_types_compatible(
        *generation,
        *left_pointer, *right_pointer, alias_pointee, other_pointee,
    ));
    assert(!c_pointer_types_compatible(
        *generation,
        *left_pointer, *right_pointer, alias_pointee, plain_pointee,
    ));
    assert(c_pointer_types_compatible(
        *generation,
        *left_pointer, *right_pointer, alias_pointee, const_pointee,
    ));

    void_type: CType;
    void_type.size = 0;
    void_pointer_graph: CType;
    void_pointer_graph.pointer_to = *void_type;
    assert(c_pointer_types_compatible(
        *generation,
        *void_pointer_graph, *left_pointer, void_pointee, alias_pointee,
    ), "the existing C object-pointer/void-pointer conversion was lost");

    left_pointer_qualifiers := c_cx_pointer_qualifier_signature(
        *generation, clang_getCanonicalType(clang_getCursorType(atomic_alias)),
    );
    const_pointer_qualifiers := c_cx_pointer_qualifier_signature(
        *generation, clang_getCanonicalType(clang_getCursorType(atomic_const)),
    );
    left_expression_type: C_Expression_Type;
    left_expression_type.kind = .POINTER;
    left_expression_type.pointer_type = *left_pointer;
    left_expression_type.source_type = alias_pointee;
    left_expression_type.pointer_qualifier_signature = left_pointer_qualifiers;
    left_expression_type.pointer_rendered_name = "Atomic_S *";
    const_expression_type: C_Expression_Type;
    const_expression_type.kind = .POINTER;
    const_expression_type.pointer_type = *right_pointer;
    const_expression_type.source_type = const_pointee;
    const_expression_type.pointer_qualifier_signature = const_pointer_qualifiers;
    const_expression_type.pointer_rendered_name = "const Atomic_S *";
    merged := c_pointer_merge_expression_type(
        *generation, left_expression_type, const_expression_type,
    );
    assert(
        merged.status == .VALUE,
        "the conditional-pointer owner rejected a permitted top-level qualification",
    );
    other_pointer_expression: C_Expression_Type;
    other_pointer_expression.kind = .POINTER;
    other_pointer_expression.pointer_type = *right_pointer;
    other_pointer_expression.source_type = other_pointee;
    other_pointer_expression.pointer_qualifier_signature = c_cx_pointer_qualifier_signature(
        *generation, clang_getCanonicalType(clang_getCursorType(atomic_other)),
    );
    other_pointer_expression.pointer_rendered_name = "Atomic_S *";
    distinct_scope_merge := c_pointer_merge_expression_type(
        *generation, left_expression_type, other_pointer_expression,
    );
    assert(
        distinct_scope_merge.status == .INVALID,
        "same-spelling block-scope records merged as one conditional pointer type",
    );

    s32: CType;
    s32.number_flags = Number_Flags._32BIT | .SIGNED;
    s32.size = 4;
    s32.alignment = 4;
    nested_inner: CType;
    nested_inner.pointer_to = *s32;
    nested_const_leaf: CType;
    nested_const_leaf = s32;
    nested_const_leaf.is_const = true;
    nested_const_inner: CType;
    nested_const_inner.pointer_to = *nested_const_leaf;
    nested_left: CType;
    nested_left.pointer_to = *nested_inner;
    nested_right: CType;
    nested_right.pointer_to = *nested_const_inner;
    nested_left_expression: C_Expression_Type;
    nested_left_expression.kind = .POINTER;
    nested_left_expression.pointer_type = *nested_left;
    nested_left_expression.source_type = nested_plain_pointee;
    nested_left_expression.pointer_qualifier_signature = c_cx_pointer_qualifier_signature(
        *generation, clang_getCanonicalType(clang_getCursorType(nested_plain)),
    );
    nested_right_expression: C_Expression_Type;
    nested_right_expression.kind = .POINTER;
    nested_right_expression.pointer_type = *nested_right;
    nested_right_expression.source_type = nested_const_pointee;
    nested_right_expression.pointer_qualifier_signature = c_cx_pointer_qualifier_signature(
        *generation, clang_getCanonicalType(clang_getCursorType(nested_const)),
    );
    nested_merge := c_pointer_merge_expression_type(
        *generation, nested_left_expression, nested_right_expression,
    );
    assert(
        nested_merge.status == .INVALID,
        "the conditional-pointer owner allowed an unsafe nested qualification",
    );
}

source_less_opaque_types_require_identity :: () {
    generator: Generator;
    generation: Generator_State;
    initialize_pointer_compatibility_operation(
        *generation, *generator, context.allocator,
    );
    defer release_generation_operation(*generation);

    first: CType;
    first.unsupported_spelling = "same diagnostic spelling";
    second: CType;
    second.unsupported_spelling = "same diagnostic spelling";
    assert(c_type_same_without_qualifiers(*generation, *first, *first));
    assert(!c_type_same_without_qualifiers(*generation, *first, *second));
    first_pointer: CType;
    first_pointer.pointer_to = *first;
    second_pointer: CType;
    second_pointer.pointer_to = *second;
    assert(c_pointer_types_compatible(*generation, *first_pointer, *first_pointer));
    assert(!c_pointer_types_compatible(*generation, *first_pointer, *second_pointer));

    owner: Struct;
    owner.kind = .STRUCT;
    first_nominal: CType;
    first_nominal.type_of_struct = *owner;
    first_nominal.unsupported_spelling = "opaque nominal";
    same_owner: CType;
    same_owner.type_of_struct = *owner;
    same_owner.unsupported_spelling = "different display text";
    other_owner: Struct;
    other_owner.kind = .STRUCT;
    distinct_owner: CType;
    distinct_owner.type_of_struct = *other_owner;
    distinct_owner.unsupported_spelling = "opaque nominal";
    assert(c_type_same_without_qualifiers(
        *generation, *first_nominal, *same_owner,
    ));
    assert(!c_type_same_without_qualifiers(
        *generation, *first_nominal, *distinct_owner,
    ));
}

initialize_pointer_compatibility_operation :: (
    operation: *Generator_State,
    generator: *Generator,
    allocator: Allocator,
) {
    operation.generator = generator;
    operation.allocator = allocator;
    operation.info.allocator = allocator;
    operation.parse.by_usr.allocator = allocator;
    operation.parse.by_c_name.allocator = allocator;
    operation.parse.placed.allocator = allocator;
    operation.parse.claimed_comments.allocator = allocator;
    operation.parse.source_types.allocator = allocator;
    operation.parse.source_types.by_qualified_name.allocator = allocator;
    operation.parse.source_types.by_tag_qualified_name.allocator = allocator;
    operation.parse.source_types.enum_values_by_qualified_name.allocator = allocator;
    operation.parse.source_types.values_by_qualified_name.allocator = allocator;
    operation.parse.source_types.rows.allocator = allocator;
    operation.parse.source_types.enum_values.allocator = allocator;
    operation.parse.source_types.values.allocator = allocator;
    operation.parse.macro_definition_by_name.allocator = allocator;
    operation.parse.effective_macro_by_name.allocator = allocator;
    operation.parse.float_query_by_token.allocator = allocator;
    operation.parse.source_policy_by_file.allocator = allocator;
    operation.library_symbols.allocator = allocator;
    operation.owned_strings.allocator = allocator;
    operation.cursor_lists.allocator = allocator;
    operation.parse.macros.allocator = allocator;
    operation.parse.macro_definitions.allocator = allocator;
    operation.parse.effective_macros.allocator = allocator;
    operation.parse.source_tokens.allocator = allocator;
    operation.parse.float_lexical_queries.allocator = allocator;
    operation.parse.source_policy_files.allocator = allocator;
    operation.evaluation_sources.allocator = allocator;
    operation.parsed_demands.allocator = allocator;
    operation.private_pointer_types.allocator = allocator;
    operation.emitted_types.allocator = allocator;
    operation.prepared_records.allocator = allocator;
    operation.output.allocator = allocator;
    operation.success = true;
}

cursor_pointer_pointee :: (cursor: CXCursor) -> CXType {
    source := clang_getCanonicalType(clang_getCursorType(cursor));
    if source.kind != .Pointer && source.kind != .LValueReference
        && source.kind != .RValueReference
    {
        return .{};
    }
    return clang_getCanonicalType(clang_getPointeeType(source));
}

find_variable_cursor :: (
    generation: *Generator_State,
    parent: CXCursor,
    name: string,
) -> CXCursor {
    for child: children_of(generation, parent) {
        if clang_getCursorKind(child) == .VarDecl
            && cursor_spelling(generation, child) == name
        {
            return child;
        }
        nested := find_variable_cursor(generation, child, name);
        if !is_null_cursor(nested) return nested;
    }
    return .{};
}
