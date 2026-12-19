// Callback-edited values without a common enum backing remain separate macros.
#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.generate_enums_from_macros_with_prefixes, "PREFIX_FALLBACK_");
    array_add(*options.source_files, "include/bindings_prefix_fallback.h");
    options.visitor = update_prefix_value;
    if !generate_bindings(options, "generated.jai") exit(1);
}

update_prefix_value :: (
    declaration: *Declaration,
    parent: *Declaration,
) -> Declaration_Visit_Result {
    if declaration.name == "PREFIX_FALLBACK_VALUE"
        && parent && parent.kind == .ENUM
        && parent.name == "PREFIX_FALLBACK"
    {
        literal := New(Literal);
        if !literal { exit(1); return .STOP; }
        literal.kind = .LITERAL;
        literal.literal_kind = .INTEGER;
        literal.raw_value = "cast(u64) 0x8000000000000000";
        declaration.expression = cast(*Expression) literal;
    }
    return .RECURSE;
}
