#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.log_unsupported = true;
    array_add(*options.source_files, "include/bindings_inline_named_hidden_fixture.h");
    options.visitor = visitor;
    if !generate_bindings(options, "generated_hidden.jai") exit(1);
}

visitor :: (declaration: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if declaration.kind != .MACRO_DEFINITION || declaration.name != "FIX_UNEMITTED_NAMED_STRUCT_ALIAS_LITERAL" return .RECURSE;
    hidden_record := New(Struct);
    if !hidden_record { exit(1); return .STOP; }
    hidden_record.kind = .STRUCT;
    hidden_record.name = "Visitor_Hidden_Record";
    hidden_record.output_name = "Visitor_Hidden_Record";
    hidden_record.type = New(CType);
    if !hidden_record.type { exit(1); return .STOP; }
    hidden_record.type.type_of_struct = hidden_record;
    hidden_record.type.size = size_of(s32);
    hidden_record.type.alignment = 4;
    typedef := New(Typedef);
    if !typedef { exit(1); return .STOP; }
    typedef.kind = .TYPEDEF;
    typedef.name = "Visitor_Hidden_Record_Alias";
    typedef.output_name = typedef.name;
    typedef.type = New(CType);
    if !typedef.type { exit(1); return .STOP; }
    typedef.type.type_of_struct = hidden_record;
    typedef.type.size = hidden_record.type.size;
    typedef.type.alignment = hidden_record.type.alignment;
    array_add(*context.generator.global_scope.members, cast(*Declaration) typedef);
    literal := New(Struct_Literal);
    if !literal { exit(1); return .STOP; }
    literal.kind = .STRUCT_LITERAL;
    literal.struct_type = New(CType);
    if !literal.struct_type { exit(1); return .STOP; }
    literal.struct_type.type_of_typedef = typedef;
    literal.struct_type.size = typedef.type.size;
    literal.struct_type.alignment = typedef.type.alignment;
    declaration.expression = cast(*Expression) literal;
    return .RECURSE;
}
