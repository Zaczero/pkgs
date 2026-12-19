#import "Basic";
#load "module.jai";

main :: () {
    for mode: Arg_Print_Mode.[.FOREIGN_DECLARATION, .OUTER_WRAPPER, .INNER_WRAPPER_CALL] {
        assert(function_emission_decl_flags(null, mode) == 0);
    }
    function: Function;
    function.decl_flags = Declaration_Flags.NEEDS_PRINTF_WRAPPER
        | .NEEDS_ARGUMENT_WRAPPER | .OMIT_FROM_OUTPUT | .IS_STATIC | .IS_CONST;
    foreign_flags := function_emission_decl_flags(*function, .FOREIGN_DECLARATION);
    outer_flags := function_emission_decl_flags(*function, .OUTER_WRAPPER);
    inner_flags := function_emission_decl_flags(*function, .INNER_WRAPPER_CALL);
    assert(foreign_flags == (
        Declaration_Flags.NEEDS_PRINTF_WRAPPER | .NEEDS_ARGUMENT_WRAPPER | .OMIT_FROM_OUTPUT
    ));
    assert(outer_flags == (Declaration_Flags.NEEDS_ARGUMENT_WRAPPER | .OMIT_FROM_OUTPUT));
    assert(inner_flags == outer_flags);
    print("function emission flags preserve mode and null handling\n");
}
