// Removing a named C enumerator initializer uses Jai's implicit sequence.
#import "Basic";
#import "Bindings_Generator";

raw_override_enum: *Enum;
raw_override_member: *Declaration;
raw_override_macro: *Declaration;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.source_files, "include/bindings_null_enum_member.h");
    options.visitor = remove_c_enum_initializer;
    options.will_print_bindings = finish_raw_enum_override;
    if !generate_bindings(options, "generated.jai") exit(1);
}

remove_c_enum_initializer :: (
    declaration: *Declaration,
    parent: *Declaration,
) -> Declaration_Visit_Result {
    if declaration.kind == .ENUM
        && declaration.name == "Null_Initializer_State"
    {
        raw_override_enum = cast(*Enum) declaration;
    } else if declaration.kind == .DECLARATION
        && declaration.name == "NULL_STATE_REMOVED"
        && parent && parent.kind == .ENUM
    {
        declaration.expression = null;
    } else if declaration.kind == .DECLARATION
        && declaration.name == "NULL_STATE_FIRST"
        && parent && parent.kind == .ENUM
        && parent.name == "Null_Initializer_State"
    {
        raw_override_member = declaration;
    } else if declaration.kind == .MACRO_DEFINITION
        && declaration.name == "RAW_ENUM_OVERRIDE"
    {
        raw_override_macro = declaration;
    }
    return .RECURSE;
}

finish_raw_enum_override :: () {
    if !raw_override_enum || !raw_override_member || !raw_override_macro {
        log_error("The raw-first control did not visit its nominal enum owner/member and macro.");
        exit(1);
        return;
    }
    literal := New(Literal);
    if !literal { exit(1); return; }
    literal.kind = .LITERAL;
    literal.literal_kind = .ENUM;
    literal.enum_type = raw_override_enum;
    literal.enum_value = raw_override_member;
    literal.raw_value = "5";
    raw_override_macro.expression = cast(*Expression) literal;
}
