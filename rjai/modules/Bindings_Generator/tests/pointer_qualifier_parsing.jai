#import "Basic";
#load "module.jai";

main :: () {
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    generation.owned_strings.allocator = context.allocator;
    defer {
        for generation.owned_strings free(it.data, generation.allocator);
        array_free(generation.owned_strings);
    }

    parsed: [..] C_Pointer_Qualifiers;
    parsed.allocator = context.allocator;
    defer array_free(parsed);
    assert(c_parse_pointer_qualifiers(
        *generation, "Btrue:false:false;Pfalse:true:false;Pfalse:false:true;", *parsed,
    ));
    assert(parsed.count == 3);
    assert(parsed[0].is_const && !parsed[0].is_volatile && !parsed[0].is_restrict);
    assert(!parsed[1].is_const && parsed[1].is_volatile && !parsed[1].is_restrict);
    assert(!parsed[2].is_const && !parsed[2].is_volatile && parsed[2].is_restrict);

    invalid: [..] C_Pointer_Qualifiers;
    invalid.allocator = context.allocator;
    defer array_free(invalid);
    assert(!c_parse_pointer_qualifiers(*generation, "Btrue:false;", *invalid));
    assert(invalid.count == 0);

    designator, valid := c_parse_pointer_designator(
        *generation, "const volatile int * restrict",
    );
    defer array_free(designator.levels);
    assert(valid && generation.success);
    assert(designator.base_name == "int");
    assert(designator.qualifier_signature == "Btrue:true:false;Pfalse:false:true;");
    assert(c_strip_type_qualifiers("const volatile int") == "int");
    bindings: Current_Bindings;
    assert(current_bindings_lookup_qualified_name(*bindings, "Namespace::Absent").status == .ABSENT);
    print("pointer qualifier parsing releases temporary storage correctly\n");
}
