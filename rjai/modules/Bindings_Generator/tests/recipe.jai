#import "Basic";
#import "Bindings_Generator";

// Both the compile-time and native drivers call this same recipe. The caller
// stages the headers and libraries in its working directory.
generate_c :: () -> bool {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.log_summary = true;
    options.log_unsupported = true;
    options.log_stripped_declarations = true;
    options.header = "#scope_file\nMath :: #import \"Math\";\n#scope_export\n";
    options.footer = "#scope_export\nRecipe_Footer :: 89;\n#scope_file\n";
    options.visitor = recipe_visitor;
    options.visitor_text_lifetime = .PASS;
    array_add(*options.source_files, "recipe_api.h");
    array_add(*options.generate_enums_from_macros_with_prefixes, "RECIPE_API_");
    array_add(*options.extra_clang_arguments, "-std=c23");
    array_add(*options.libraries, .{filename = "libRecipe.a"});
    return generate_bindings(options, "recipe_generated.jai");
}

recipe_visitor :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .MACRO_DEFINITION && decl.name == "RECIPE_FACTOR" {
        assert(decl.expression && decl.expression.kind == .LITERAL);
        (cast(*Literal) decl.expression).raw_value = "cast(u32) 0xb";
    }
    if (decl.kind == .STRUCT || decl.kind == .TYPEDEF) && decl.name == "Recipe_Vec" {
        if !set_external_type(decl, "Math.Vector2", export_alias = true) exit(3);
    }
    if decl.kind == .FUNCTION && decl.name == "recipe_select" decl.output_name = "select_callback";
    return .RECURSE;
}

// Omit the typedef and explicitly replace fields and parameters. Results
// still name the C typedef, and must resolve to the one emitted enum.
Flags_Test :: enum { PAIRED; UNRELATED; WRONG_WIDTH; }
flags_test: Flags_Test;
flags_visitor :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if !parent && decl.kind == .TYPEDEF && (decl.name == "Recipe_Bits" || decl.name == "Recipe_Mode") {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        for context.generator.global_scope.members {
            if it.kind != .ENUM || it.name != tprint("%_", decl.name) continue;
            it.output_name = decl.output_name;
            if decl.name == "Recipe_Bits" {
                (cast(*Enum) it).flags |= .IS_ENUM_FLAGS | .VALUES_IN_HEX;
                if flags_test == .WRONG_WIDTH it.type = context.generator.type_def_u64;
            }
        }
    }
    if flags_test != .UNRELATED && parent && decl.kind == .DECLARATION && decl.type.type_of_typedef {
        name := decl.type.type_of_typedef.name;
        if name == "Recipe_Bits" || name == "Recipe_Mode" {
            if !change_type_to_enum(decl, tprint("%_", name)) exit(2);
        }
    }
    return .RECURSE;
}

generate_cpp :: () -> bool {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.source_files, "recipe_api.hpp");
    array_add(*options.libraries, .{filename = "librecipecpp.a", identifier = "RecipeCpp"});
    options.visitor = flags_visitor;
    array_add(*options.strip_prefixes, "Recipe_");
    flags_test = .PAIRED;
    if !generate_bindings(options, "recipe_cpp_generated.jai") return false;
    flags_test = .UNRELATED;
    if generate_bindings(options, "must-not-be-generated.jai") return false;
    flags_test = .WRONG_WIDTH;
    return !generate_bindings(options, "must-not-be-generated.jai");
}

verify_bad_header :: () -> bool {
    options: Generate_Bindings_Options;
    array_add(*options.source_files, "recipe_bad.h");
    return !generate_bindings(options, "must-not-be-generated.jai");
}
