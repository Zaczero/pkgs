#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    check_profile(false);
    check_profile(true);
    print("target profiles collect facts from enum members\n");
}

check_profile :: (is_cxx: bool) {
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    generation.parse.cxx_input = is_cxx;
    defer release_generation_operation(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    arguments := ifx is_cxx then string.["-x", "c++", "-std=c++17"]
        else string.["-x", "c", "-std=c11"];
    assert(init_c_integer_profile(*generation, arguments));
    assert(generation.success);
    profile := generation.c_integer_profile;
    assert(profile.char_bits == 8 && profile.pointer_width == 64);
    assert(profile.signed_int_type.width == 32 && profile.signed_int_type.is_signed);
    assert(profile.unsigned_int_type.width == 32 && !profile.unsigned_int_type.is_signed);
    assert(profile.signed_long_long_type.width == 64);
    assert(generation.c_float_profile.float_size == 4);
    assert(generation.c_float_profile.double_size == 8);
}
