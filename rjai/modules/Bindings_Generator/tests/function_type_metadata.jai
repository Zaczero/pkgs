#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    init_generator_types(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    assert(init_c_integer_profile(*generation, string.["-x", "c", "-std=c11"]));
    unsaved: CXUnsavedFile;
    source := "typedef int (*Callback)(int tag, const unsigned char *data);";
    unsaved.Filename = operation_c_string(*generation, "/__jai_function_type_metadata.c");
    unsaved.Contents = operation_c_string(*generation, source);
    unsaved.Length = cast(u64) source.count;
    args := (*u8).[operation_c_string(*generation, "-x"), operation_c_string(*generation, "c")];
    generation.parse.unit = clang_parseTranslationUnit(
        generation.index, unsaved.Filename, args.data, cast(s32) args.count, *unsaved, 1, 0,
    );
    assert(generation.parse.unit != null);
    roots := children_of(*generation, clang_getTranslationUnitCursor(generation.parse.unit));
    assert(roots.count == 1);
    converted := convert_type(
        *generation, clang_getTypedefDeclUnderlyingType(roots[0]), .TYPEDEF_TARGET,
    );
    assert(generation.success && converted && converted.pointer_to);
    function := converted.pointer_to.type_of_function;
    assert(function && function.arguments.count == 2);
    assert(function.return_type == generator.type_def_s32);
    for function.arguments assert(info_of(*generation, it) != null);
    assert(function.arguments[0].type == generator.type_def_s32);
    assert(function.arguments[1].type.pointer_to.is_const);
    name_function_parameters(*generation, roots[0], converted);
    assert(function.arguments[0].name == "tag");
    assert(function.arguments[1].name == "data");
    print("function type arguments retain registered metadata and names\n");
}
