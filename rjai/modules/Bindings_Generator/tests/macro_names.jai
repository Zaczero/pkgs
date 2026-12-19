// run_recipe.sh supplies the headers: none has a user macro definition.
#import "Basic";
#import "Bindings_Generator";

reparse: type_of(clang_reparseTranslationUnit);
reparses: int;
count_reparse :: (unit: CXTranslationUnit, n: u32, files: *CXUnsavedFile, flags: u32) -> s32 #c_call {
    reparses += 1;
    return reparse(unit, n, files, flags);
}

reject_second_visit :: (filename: string, contents: string, data: *void) -> bool {
    visits := cast(*int) data;
    visits.* += 1;
    return visits.* == 1;
}

verify_macro_queries :: () -> bool {
    ok, err := load_libclang();
    if !ok { log_error("%", err); return false; }
    reparse = clang_reparseTranslationUnit;
    clang_reparseTranslationUnit = count_reparse;
    defer clang_reparseTranslationUnit = reparse;

    options: Generate_Bindings_Options;
    options.use_host_system_include_fallback = false;
    array_add(*options.source_files, "no_macros.h");
    defer array_free(options.source_files);
    output, generated := generate_bindings(options, log_results = false);
    free_buffers(*output);
    if !generated || reparses != 0 return false;

    // A visitor must still see and be able to refuse the second TU.
    visits: int;
    options.parsed_source_visitor = reject_second_visit;
    options.parsed_source_data = *visits;
    output, generated = generate_bindings(options, log_results = false);
    free_buffers(*output);
    if generated || visits != 2 || reparses != 1 return false;

    // With no user definitions, a system macro used as a pragma operand is
    // nevertheless a query root. A literal operand above needed no query.
    options.parsed_source_visitor = null;
    options.source_files[0] = "macro_pragma.h";
    array_add(*options.system_include_paths, "system");
    defer array_free(options.system_include_paths);
    output, generated = generate_bindings(options, log_results = false);
    free_buffers(*output);
    return generated && reparses == 2;
}
