// A size-four integer with alignment sixteen has no exact Jai typedef form.
#import "Basic";
#import "String";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    array_add(*options.source_files, "include/aligned_typedef.h");

    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);

    // An alias folded into a same-name tag must not lose its alignment.
    array_add(*options.extra_clang_arguments, "-DFOLDED_ALIAS");
    folded, folded_ok := generate_bindings(options, log_results = false);
    assert(!folded_ok && builder_string_length(*folded) == 0);
    free_buffers(*folded);

    // Only the alias changes alignment in the negative case. A record whose
    // definition is aligned can still be emitted once the bad alias is omitted.
    options.visitor = omit_alias;
    kept, kept_ok := generate_bindings(options, log_results = false);
    assert(kept_ok);
    defer free_buffers(*kept);
    text := builder_to_string(*kept);
    defer free(text.data);
    assert(!contains(text, "Required_Aligned_Record"));
    assert(contains(text, "Naturally_Aligned_Record :: struct") && contains(text, "#align 16"));
    print("aligned typedef rejected");
}

omit_alias :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.name == "Required_Aligned_Record" decl.decl_flags |= .OMIT_FROM_OUTPUT;
    return .RECURSE;
}
