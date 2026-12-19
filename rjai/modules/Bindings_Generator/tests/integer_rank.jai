#import "Basic";
#load "../module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    arguments := string.["-x", "c", "-std=c11"];
    generation.success = false;
    failed_valid := init_c_integer_profile(*generation, arguments);
    assert(!failed_valid && !generation.success);
    generation.success = true;
    initialized := init_c_integer_profile(*generation, arguments);
    assert(initialized && generation.success);
    profile := generation.c_integer_profile;
    assert(profile.signed_long_type.rank_known && profile.signed_long_type.rank == .LONG);
    assert(profile.signed_long_long_type.rank_known && profile.signed_long_long_type.rank == .LONG_LONG);

    // Profiles now decode a canonical kind, not one-hot rank macros. Even
    // a known width cannot identify the rank of an unexposed type.
    source: CXType;
    source.kind = .Unexposed;
    _, valid := c_primitive_integer_type(source, 8);
    assert(!valid);
    print("C integer profile ranks remain typed\n");
}
