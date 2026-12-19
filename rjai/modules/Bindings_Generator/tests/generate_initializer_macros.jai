// The recipe at a use can differ from the final exported definition.
#import "Basic";
#import "String";
#import "Bindings_Generator";

checked: int;
main :: () {
    for path: string.["include/use_defaults.hpp", "include/use_defaults.h"] {
        options: Generate_Bindings_Options;
        options.add_generator_command = false;
        options.visitor = check_defaults;
        options.generate_library_declarations = false;
        options.generate_compile_time_struct_checks = false;
        array_add(*options.source_files, path);
        output, success := generate_bindings(options, log_results = false);
        defer free_buffers(*output);
        assert(success);
        text := builder_to_string(*output);
        defer free(text.data);
        assert(!contains(text, "UNRELATED_SYSTEM_CONSTANT"));
        assert(!contains(text, "UnrelatedSystemRecord"));
        assert(!contains(text, "PRIVATE_NULL") && !contains(text, "PRIVATE_LIMIT"));
        assert(contains(text, "PRIVATE_NUMBER :: cast(s32) 19;"));
        if path == "include/use_defaults.h" {
            assert(contains(text, "INITIAL :: 7;"));
            assert(contains(text, "CURRENT :: 19;"));
        } else {
            assert(!contains(text, "PRIVATE_DEPTH") && !contains(text, "PRIVATE_FN"));
            assert(contains(text, "DEPTH_NOW :: cast(s32) 9;"));
            assert(contains(text, "NOW :: cast(u32) 0x101;"));
            options.visitor = null;
            array_add(*options.extra_clang_arguments, "-DVOLATILE_DEPTH");
            rejected, ok := generate_bindings(options, log_results = false);
            assert(!ok && builder_string_length(*rejected) == 0);
            free_buffers(*rejected);
        }
    }
    assert(checked == 9);
    print("initializer macro selection passed\n");
}

check_defaults :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if parent && parent.kind == .FUNCTION {
        assert(decl.expression && decl.expression.kind == .LITERAL);
        raw := (cast(*Literal) decl.expression).raw_value;
        if decl.name == "old_value" assert(raw == "cast(s32) 7");
        else if decl.name == "new_value" assert(raw == "cast(s32) 19");
        else if decl.name == "p" assert(raw == "cast(*void) 0");
        else if decl.name == "limit" assert(raw == "cast(float32) 0h7f7fffff");
        else if decl.name == "packed" assert(raw == "cast(Pixel) 0x803");
        else if decl.name == "prior_depth" assert(raw == "cast(s32) 3");
        else if decl.name == "later_depth" assert(raw == "cast(s32) 9");
        else if decl.name == "earlier_cast" assert(raw == "cast(s32) 1");
        else if decl.name == "overridden" assert(raw == "cast(s32) 0");
        else assert(false);
        checked += 1;
    }
    return .RECURSE;
}
