#import "String";
#load "recipe.jai";
#run {
    if !generate_c() exit(1);

    // Keep unknown symbols so library filtering cannot hide internal objects.
    options: Generate_Bindings_Options;
    options.strip_flags = 0;
    options.generate_library_declarations = false;
    array_add(*options.source_files, "recipe_local.hpp");
    array_add(*options.libraries, .{filename = "libUnindexedLocal", identifier = "RecipeCpp"});
    output, accepted := generate_bindings(options, log_results = false);
    assert(accepted);
    text := builder_to_string(*output);
    defer free(text.data);
    free_buffers(*output);
    assert(contains(text, "LOCAL_COUNT :: cast(u16) 0x7;"));
    assert(contains(text, "NEXT_COUNT :: cast(s32) 8;"));
    assert(contains(text, "NEXT_STEP :: cast(u32) 0x12;"));
    assert(!contains(text, "local_steps:") && !contains(text, "dynamic_local:"));
    assert(contains(text, "provider_limit: s32 #elsewhere"));
    assert(!contains(text, "UNAVAILABLE_"));
}
main :: () {}
