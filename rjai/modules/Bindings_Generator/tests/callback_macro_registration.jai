#import "Basic";
#load "module.jai";

source_macro_visits: s64;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.visitor = omit_source_macro;
    array_add(*options.source_files, "include/callback_macro_registration.h");
    options.will_print_bindings = append_recipe_macro;

    auto_release_temp();
    push_allocator(temp);
    generated, success := generate_bindings(options, log_results = false);
    assert(success);
    text := builder_to_string(*generated);
    assert(source_macro_visits == 1);
    assert(contains(text, "RECIPE_ADDED_CONSTANT :: 37;"));
    free_buffers(*generated);
    auto_release_temp();
    print("callback macro was published\n");
}

omit_source_macro :: (declaration: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if !parent && declaration.kind == .MACRO_DEFINITION && declaration.name == "RECIPE_ADDED_CONSTANT" {
        source_macro_visits += 1;
        declaration.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    return .RECURSE;
}

append_recipe_macro :: () {
    declaration := New(Declaration);
    assert(declaration != null);
    declaration.kind = .MACRO_DEFINITION;
    declaration.name = "RECIPE_ADDED_CONSTANT";
    declaration.output_name = declaration.name;
    declaration.type = context.generator.type_def_s32;

    literal := New(Literal);
    assert(literal != null);
    literal.kind = .LITERAL;
    literal.literal_kind = .INTEGER;
    literal.raw_value = "37";
    declaration.expression = cast(*Expression) literal;

    array_add(*context.generator.global_scope.members, cast(*Declaration) declaration);
}
