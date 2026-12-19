#load "recipe.jai";
#load "macro_names.jai";
main :: () {
    if !generate_c() || !generate_cpp() || !verify_bad_header() || !verify_macro_queries() exit(1);

    options: Generate_Bindings_Options;
    array_add(*options.source_files, "recipe_api.h");
    array_add(*options.libraries, .{filename = "libRecipe.a"});
    array_add(*options.system_libraries, .{filename = "librecipe.so.1"});
    if generate_bindings(options, "must-not-be-generated.jai") exit(1);
}
