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

    parts := C_Pointer_Qualifiers.[
        .{is_const = true},
        .{is_volatile = true},
        .{is_restrict = true},
    ];
    signature := c_pointer_qualifier_signature_from_parts(*generation, parts);
    assert(generation.success);
    assert(signature == "Btrue:false:false;Pfalse:true:false;Pfalse:false:true;");

    base_only := C_Pointer_Qualifiers.[.{is_volatile = true, is_restrict = true}];
    other := c_pointer_qualifier_signature_from_parts(*generation, base_only);
    assert(generation.success);
    assert(other == "Bfalse:true:true;");
    assert(signature == "Btrue:false:false;Pfalse:true:false;Pfalse:false:true;");

    print("pointer qualifier signatures preserved\n");
}
