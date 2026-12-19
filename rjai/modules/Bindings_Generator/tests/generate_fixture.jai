// Generates bindings for the fixture headers. Run from a directory holding
// include/ (the fixture headers) and lib/libbindings_fixture.a; writes
// generated.jai there, which must match fixtures/bindings_fixture_expected.jai.

#import "Basic";
#import "Bindings_Generator";

fixture_status: *Enum;
fixture_status_ready: *Declaration;
fixture_status_hidden: *Declaration;
fixture_record: *Struct;
fixture_status_holder: *Struct;
fixture_omitted_record: *Struct;
fixture_global_counter: *Declaration;
status_literal_macro: *Declaration;
hidden_status_literal_macro: *Declaration;
status_alias_macro: *Declaration;
prebound_status_macro: *Declaration;
prebound_conflict_macro: *Declaration;
status_holder_literal_macro: *Declaration;
mutable_struct_literal_macro: *Declaration;
missing_struct_literal_macro: *Declaration;
omitted_struct_literal_macro: *Declaration;
unplaced_type_macro: *Declaration;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.log_unsupported = true;
    array_add(*options.libraries, .{filename = "libbindings_fixture"});
    array_add(*options.library_search_paths, "lib");
    array_add(*options.source_files, "include/bindings_fixture.h", "include/c_slice.h");
    array_add(*options.strip_prefixes, "fix_");
    options.visitor = visitor;
    options.will_print_bindings = finish_fixture_mutations;
    clear_fixture_state();
    if !generate_bindings(options, "generated.jai") exit(1);
    clear_fixture_state();
    options.alias_original_enum_names = false;
    if !generate_bindings(options, "generated_short.jai") exit(1);
}

visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .ENUM && decl.name == "Fix_Status" {
        fixture_status = cast(*Enum) decl;
        decl.output_name = "Fixture_Status";
    }
    if decl.kind == .DECLARATION && parent_decl && parent_decl.kind == .ENUM && parent_decl.name == "Fix_Status" {
        if decl.name == "FIX_STATUS_OK" {
            fixture_status_ready = decl;
            decl.output_name = "READY";
        }
        if decl.name == "FIX_STATUS_HIDDEN" fixture_status_hidden = decl;
    }
    if decl.kind == .STRUCT && decl.name == "Fix_Record" fixture_record = cast(*Struct) decl;
    if decl.kind == .STRUCT && decl.name == "Fix_Status_Holder" fixture_status_holder = cast(*Struct) decl;
    if decl.kind == .STRUCT && decl.name == "Fix_Omitted_Record" {
        fixture_omitted_record = cast(*Struct) decl;
        return .STOP;
    }
    if decl.kind == .ENUM && decl.name == "Fix_Flags" {
        flags := cast(*Enum) decl;
        flags.flags |= .IS_ENUM_FLAGS | .VALUES_IN_HEX;
    }
    if decl.kind == .ENUM && decl.name == "Fix_Omitted_Enum" {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.kind == .TYPEDEF && decl.name == "Fix_Hidden_Compare" {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.kind == .TYPEDEF && decl.name == "Fix_Compare_With_Data" {
        callback_type := cast(*Typedef) decl;
        callback_type.flags |= .DISTINCT;
    }
    if decl.kind == .DECLARATION && !parent_decl && decl.name == "fix_global_counter" fixture_global_counter = decl;
    if decl.kind == .MACRO_DEFINITION {
        if decl.name == "FIX_RAW_BASE" {
            (cast(*Literal) decl.expression).raw_value = "cast(u64) 5";
        }
        if decl.name == "FIX_STATUS_LITERAL_ALIAS" status_literal_macro = decl;
        if decl.name == "FIX_HIDDEN_STATUS_LITERAL_ALIAS" hidden_status_literal_macro = decl;
        if decl.name == "FIX_STATUS_ALIAS" status_alias_macro = decl;
        if decl.name == "FIX_PREBOUND_STATUS_ALIAS" prebound_status_macro = decl;
        if decl.name == "FIX_PREBOUND_CONFLICT_ALIAS" prebound_conflict_macro = decl;
        if decl.name == "FIX_STATUS_HOLDER_LITERAL" status_holder_literal_macro = decl;
        if decl.name == "FIX_STRUCT_LITERAL_MUTABLE_ALIAS" mutable_struct_literal_macro = decl;
        if decl.name == "FIX_STRUCT_LITERAL_MISSING_ALIAS" missing_struct_literal_macro = decl;
        if decl.name == "FIX_STRUCT_LITERAL_OMITTED_TYPE_ALIAS" omitted_struct_literal_macro = decl;
        if decl.name == "FIX_UNPLACED_TYPE_ALIAS" unplaced_type_macro = decl;
    }
    return .RECURSE;
}

clear_fixture_state :: () {
    fixture_status = null;
    fixture_status_ready = null;
    fixture_status_hidden = null;
    fixture_record = null;
    fixture_status_holder = null;
    fixture_omitted_record = null;
    fixture_global_counter = null;
    status_literal_macro = null;
    hidden_status_literal_macro = null;
    status_alias_macro = null;
    prebound_status_macro = null;
    prebound_conflict_macro = null;
    status_holder_literal_macro = null;
    mutable_struct_literal_macro = null;
    missing_struct_literal_macro = null;
    omitted_struct_literal_macro = null;
    unplaced_type_macro = null;
}

finish_fixture_mutations :: () {
    if !fixture_status || !fixture_status_ready || !fixture_status_hidden
        || !fixture_record || !fixture_status_holder || !fixture_omitted_record
        || !fixture_global_counter || !status_literal_macro || !hidden_status_literal_macro
        || !status_alias_macro || !prebound_status_macro || !prebound_conflict_macro || !status_holder_literal_macro
        || !mutable_struct_literal_macro || !missing_struct_literal_macro
        || !omitted_struct_literal_macro || !unplaced_type_macro
    {
        log_error("The alias fixture did not visit every declaration it needs.");
        exit(1);
        return;
    }
    fixture_status_hidden.decl_flags |= .OMIT_FROM_OUTPUT;
    fixture_omitted_record.decl_flags |= .OMIT_FROM_OUTPUT;
    set_enum_literal_alias(status_literal_macro, fixture_status, fixture_status_ready);
    set_enum_literal_alias(hidden_status_literal_macro, fixture_status, fixture_status_hidden);
    set_identifier_alias(prebound_status_macro, "VISITOR_SELECTED_STATUS", fixture_status_ready);
    set_identifier_alias(prebound_conflict_macro, "FIX_OTHER_STATUS_VALUE", fixture_status_ready);
    holder_status := make_fixture_identifier("FIX_STATUS_ALIAS", status_alias_macro);
    if !holder_status { exit(1); return; }
    holder_literal := make_struct_literal(fixture_status_holder.type, cast(*Expression) holder_status);
    if !holder_literal { exit(1); return; }
    status_holder_literal_macro.expression = holder_literal;
    mutable_value := make_fixture_identifier("fix_global_counter", fixture_global_counter);
    if !mutable_value { exit(1); return; }
    mutable_literal := make_struct_literal(fixture_record.type, cast(*Expression) mutable_value);
    if !mutable_literal { exit(1); return; }
    mutable_struct_literal_macro.expression = mutable_literal;
    missing_literal := make_struct_literal(fixture_record.type);
    missing_struct := cast(*Struct_Literal) missing_literal;
    if !missing_struct { exit(1); return; }
    array_add(*missing_struct.arguments, null);
    missing_struct_literal_macro.expression = missing_literal;
    omitted_literal := make_struct_literal(fixture_omitted_record.type);
    if !omitted_literal { exit(1); return; }
    omitted_struct_literal_macro.expression = omitted_literal;
    orphan_type := New(Struct);
    if !orphan_type { exit(1); return; }
    orphan_type.kind = .STRUCT;
    orphan_type.name = "Unplaced_Fixture_Type";
    orphan_type.output_name = "Unplaced_Fixture_Type";
    orphan_type.type = New(CType);
    if !orphan_type.type { exit(1); return; }
    orphan_type.type.type_of_struct = orphan_type;
    set_identifier_alias(unplaced_type_macro, "VISITOR_UNPLACED_TYPE", cast(*Declaration) orphan_type);
}

set_enum_literal_alias :: (macro: *Declaration, owner: *Enum, value: *Declaration) {
    literal := New(Literal);
    if !literal { exit(1); return; }
    literal.literal_kind = .ENUM;
    literal.enum_type = owner;
    literal.enum_value = value;
    macro.expression = cast(*Expression) literal;
}

set_identifier_alias :: (macro: *Declaration, spelling: string, target: *Declaration) {
    identifier := make_fixture_identifier(spelling, target);
    if !identifier { exit(1); return; }
    macro.expression = cast(*Expression) identifier;
}

make_fixture_identifier :: (spelling: string, target: *Declaration) -> *Identifier {
    identifier := New(Identifier);
    if !identifier return null;
    identifier.kind = .IDENTIFIER;
    identifier.name = spelling;
    identifier.declaration = target;
    return identifier;
}

make_struct_literal :: (type: *CType, argument: *Expression = null) -> *Expression {
    literal := New(Struct_Literal);
    if !literal return null;
    literal.kind = .STRUCT_LITERAL;
    literal.struct_type = type;
    if argument array_add(*literal.arguments, argument);
    return cast(*Expression) literal;
}
