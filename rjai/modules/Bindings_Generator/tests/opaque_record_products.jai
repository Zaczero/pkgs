#import "Basic";
#load "module.jai";

main :: () {
    declaration: Declaration;
    declaration.kind = .STRUCT;
    left, right: Emitted_C_Type;
    left.kind = .NOMINAL;
    left.data.nominal = .{kind = .STRUCT, declaration = *declaration, output_name = "Opaque"};
    right = left;
    left_pointer, right_pointer: Emitted_C_Type;
    left_pointer.kind = .POINTER;
    right_pointer.kind = .POINTER;
    left_pointer.data.pointer_to = *left;
    right_pointer.data.pointer_to = *right;
    assert(emitted_c_type_products_match(*left_pointer, *right_pointer, context.allocator));
    concrete: Prepared_C_Record;
    right.data.nominal.record = *concrete;
    assert(!emitted_c_type_products_match(*left_pointer, *right_pointer, context.allocator));
    left.data.nominal.record = *concrete;
    assert(emitted_c_type_products_match(*left_pointer, *right_pointer, context.allocator));
    different: Prepared_C_Record;
    different.size = 17;
    right.data.nominal.record = *different;
    assert(!emitted_c_type_products_match(*left_pointer, *right_pointer, context.allocator));
    right.data.nominal.record = null;
    left.data.nominal.record = null;
    other: Declaration;
    other.kind = .STRUCT;
    right.data.nominal.declaration = *other;
    assert(!emitted_c_type_products_match(*left_pointer, *right_pointer, context.allocator));
    print("opaque record products compare absent bodies consistently\n");
}
