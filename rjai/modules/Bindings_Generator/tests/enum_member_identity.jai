#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    array_add(*generator.options.source_files, "enum_alias.h");
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    init_generator_types(*generation);
    push_context context {
        context.generator = *generator;
        assert(parse_source_files(*generation));
        original := find_by_c_name(*generation, "ALIAS_ORIGINAL");
        alias := find_by_c_name(*generation, "ALIAS_COPY");
        assert(original && alias && original.parent == alias.parent);
        original_info := info_of(*generation, original);
        alias_info := info_of(*generation, alias);
        assert(find_by_usr(*generation, cursor_usr(*generation, original_info.enum_source_cursor)) == original);
        assert(find_by_usr(*generation, cursor_usr(*generation, alias_info.enum_source_cursor)) == alias);
        assert(original_info.enum_constant.bits == 23);
        assert(alias_info.enum_constant.bits == 23);
        assert(generation.success);
    }
    print("enum aliases retain admitted source member identities\n");
}
