// Only names with a live emitted owner can publish an alias.
#import "Basic";
#import "String";
#import "File";
#import "Bindings_Generator";

hidden_member: *Declaration;
status: *Enum;
replaced_type: *Declaration;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.visitor = omit_private;
    options.will_print_bindings = edit_alias_targets;
    array_add(*options.system_include_paths, "system");
    array_add(*options.source_files, "omitted_macro_alias.h");
    generated, success := generate_bindings(options, log_results = false);
    assert(success);
    text := builder_to_string(*generated);
    assert(!contains(text, "PRIVATE_VALUE"));
    assert(!contains(text, "PRIVATE_ALIAS"));
    assert(contains(text, "PUBLIC_VALUE :: cast(s32) 7;"));
    assert(contains(text, "PUBLIC_ALIAS :: PUBLIC_VALUE;"));
    assert(!contains(text, "READ_PRESET"));
    assert(!contains(text, "READ_CHAIN"));
    assert(!contains(text, "READ_PLUS"));
    assert(contains(text, "LIMIT :: cast(s32) 19;"));
    assert(contains(text, "READ_LIMIT :: LIMIT;"));
    assert(contains(text, "KEEP :: Settings.KEEP;"));
    assert(contains(text, "BARE_SAMPLE :: Settings.SAMPLE;"));
    assert(contains(text, "EXPANDED_READY ::"));
    assert(!contains(text, "EXPANDED_HIDDEN"));
    assert(!contains(text, "STATUS_HIDDEN"));
    assert(!contains(text, "HIDDEN_ENUM_ALIAS"));
    assert(contains(text, "VISIBLE_ENUM_ALIAS :: Status.READY;"));
    assert(contains(text, "// Comment_Only_List :: va_list;"));
    assert(!contains(text, "COMMENT_ONLY_LIST_ALIAS"));
    assert(contains(text, "// Another_List :: va_list;"));
    assert(!contains(text, "ANOTHER_LIST_ALIAS"));
    assert(contains(text, "Opaque_List_Pointer :: *void;"));
    assert(contains(text, "OPAQUE_LIST_POINTER_ALIAS :: Opaque_List_Pointer;"));
    assert(contains(text, "Replaced_List :: *void;"));
    assert(contains(text, "REPLACED_LIST_ALIAS :: Replaced_List;"));
    assert(!contains(text, "External_Flags ::"));
    assert(!contains(text, "OMITTED_FLAGS_ALIAS"));
    assert(contains(text, ") -> External_Flags"));
    assert(contains(text, "Status;"));
    assert(contains(text, "signed_code: [4] u8"));
    assert(!contains(text, "SENSOR_VALUE"));
    assert(!contains(text, "SHIFTED_READING"));
    assert(contains(text, "ADJUSTED_VALUE :: cast(s32) 27;"));
    assert(contains(text, "ADJUSTED_BIAS :: cast(s32) 37;"));
    written := write_entire_file("omitted_generated.jai", text);
    assert(written);
    print("omitted macro alias OK\n");
}

omit_private :: (declaration: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if declaration.kind == .ENUM && declaration.name == "Status" status = cast(*Enum) declaration;
    if parent && parent.name == "Event" && declaration.kind == .DECLARATION {
        // Same size-only reference as SDL's event field visitor. The enum
        // fits the unsigned typedef but not the signed field of equal size.
        replacement := New(CType);
        replacement.type_of_enum = status;
        replacement.size = status.type.size;
        declaration.type = replacement;
    }
    if !parent && declaration.kind == .TYPEDEF && declaration.name == "External_Flags" {
        declaration.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if parent && parent.kind == .ENUM && declaration.name == "STATUS_HIDDEN"
        hidden_member = declaration;
    if !parent && declaration.kind == .TYPEDEF && declaration.name == "Replaced_List"
        replaced_type = declaration;
    if !parent && declaration.kind == .MACRO_DEFINITION {
        assert(declaration.name != "PRIVATE_SENSOR" && declaration.name != "PRIVATE_OFFSET" && declaration.name != "PRIVATE_ARGUMENT");
        if declaration.name == "PUBLIC_BIAS" || declaration.name == "ADJUSTED_VALUE" {
            assert(declaration.expression && declaration.expression.kind == .LITERAL);
            literal := cast(*Literal) declaration.expression;
            if declaration.name == "PUBLIC_BIAS" literal.raw_value = "cast(s32) 11";
            else assert(literal.raw_value == "cast(s32) 21");
        }
        if declaration.name == "PRIVATE_VALUE" || declaration.name == "PRIVATE_ALIAS" {
            declaration.decl_flags |= .OMIT_FROM_OUTPUT;
            return .STOP;
        }
    }
    return .RECURSE;
}

edit_alias_targets :: () {
    assert(hidden_member != null);
    hidden_member.decl_flags |= .OMIT_FROM_OUTPUT;
    replaced := set_external_type(replaced_type, "*void", export_alias = true);
    assert(replaced);
}
