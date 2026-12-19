#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.log_unsupported = true;
    array_add(*options.source_files, "include/bindings_inline_typedef_fixture.h");
    options.visitor = visitor;
    options.will_print_bindings = churn_temporary_storage;
    if !generate_bindings(options, "generated_inline.jai") exit(1);
}

churn_temporary_storage :: () {
    reset_temporary_storage();
    storage := cast(*u8) alloc(4096, temp);
    if !storage { exit(1); return; }
    for i: 0..4095 storage[i] = 0xff;
}

visitor :: (declaration: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if declaration.kind != .MACRO_DEFINITION return .RECURSE;
    if declaration.name == "FIX_INLINE_STRUCT_LITERAL" {
        typedef := make_inline_typedef("Visitor_Inline_Record", "value", false);
        if !typedef { exit(1); return .STOP; }
        set_struct_literal(declaration, typedef.type, 73, typedef);
    } else if declaration.name == "FIX_OMITTED_INLINE_BODY_STRUCT_LITERAL" {
        typedef := make_inline_typedef("Visitor_Omitted_Body_Record", "value", true);
        if !typedef { exit(1); return .STOP; }
        set_struct_literal(declaration, typedef.type, 29, typedef);
    } else if declaration.name == "FIX_UNPLACED_ANONYMOUS_STRUCT_LITERAL" {
        record := make_inline_record("value", false);
        if !record { exit(1); return .STOP; }
        type := New(CType);
        if !type { exit(1); return .STOP; }
        type.type_of_struct = record;
        type.size = record.type.size;
        type.alignment = record.type.alignment;
        set_struct_literal(declaration, type, 11);
    }
    return .RECURSE;
}

make_inline_record :: (field_name: string, omitted: bool) -> *Struct {
    record := New(Struct);
    if !record return null;
    record.kind = .STRUCT;
    record.decl_flags |= .IS_ANONYMOUS;
    if omitted record.decl_flags |= .OMIT_FROM_OUTPUT;
    record.type = New(CType);
    if !record.type return null;
    record.type.type_of_struct = record;
    record.type.size = size_of(s32);
    record.type.alignment = 4;
    field := New(Declaration);
    if !field return null;
    field.kind = .DECLARATION;
    field.name = field_name;
    field.output_name = field_name;
    field.parent = cast(*Declaration) record;
    field.type = context.generator.type_def_s32;
    array_add(*record.declarations, field);
    return record;
}

make_inline_typedef :: (typedef_name: string, field_name: string, omitted_body: bool) -> *Typedef {
    record := make_inline_record(field_name, omitted_body);
    if !record return null;
    typedef := New(Typedef);
    if !typedef return null;
    typedef.kind = .TYPEDEF;
    typedef.name = typedef_name;
    typedef.output_name = typedef_name;
    typedef.type = New(CType);
    if !typedef.type return null;
    typedef.type.type_of_struct = record;
    typedef.type.size = record.type.size;
    typedef.type.alignment = record.type.alignment;
    array_add(*context.generator.global_scope.members, cast(*Declaration) typedef);
    return typedef;
}

set_struct_literal :: (macro: *Declaration, type: *CType, value: s32, typedef: *Typedef = null) {
    literal := New(Struct_Literal);
    if !literal { exit(1); return; }
    literal.kind = .STRUCT_LITERAL;
    literal.struct_type = New(CType);
    if !literal.struct_type { exit(1); return; }
    if typedef literal.struct_type.type_of_typedef = typedef;
    else literal.struct_type.type_of_struct = type.type_of_struct;
    literal.struct_type.size = type.size;
    literal.struct_type.alignment = type.alignment;
    argument := New(Literal);
    if !argument { exit(1); return; }
    argument.literal_kind = .INTEGER;
    argument.raw_value = tprint("%", value);
    array_add(*literal.arguments, cast(*Expression) argument);
    macro.expression = cast(*Expression) literal;
}
