#import "Basic";
#load "module.jai";

main :: () {
    element: CType;
    element.size = 8;
    pointer_type: CType;
    pointer_type.pointer_to = *element;
    extent: CType;
    extent.size = 32;
    owner: Declaration;
    owner.type = *extent;
    pointer: C_Integer_Result = .{
        status = .VALUE,
        is_pointer = true,
        is_address = true,
        address_declaration = *owner,
        address_displacement = 16,
        pointer_type = *pointer_type,
    };
    offset: C_Integer_Result = .{
        status = .VALUE,
        value = .{
            type = .{rank = .LONG_LONG, width = 64, is_signed = true},
            bits = 1,
        },
    };
    forward := c_pointer_add_offset(pointer, offset, false);
    backward := c_pointer_add_offset(pointer, offset, true);
    assert(forward.status == .VALUE && forward.address_displacement == 24);
    assert(backward.status == .VALUE && backward.address_displacement == 8);
    offset.value.bits = 0xffffffffffffffff;
    negative := c_pointer_add_offset(pointer, offset, false);
    double_negative := c_pointer_add_offset(pointer, offset, true);
    assert(negative.status == .VALUE && negative.address_displacement == 8);
    assert(double_negative.status == .VALUE && double_negative.address_displacement == 24);
    offset.value.bits = 2;
    one_past := c_pointer_add_offset(pointer, offset, false);
    assert(one_past.status == .VALUE && one_past.address_displacement == 32);
    offset.value.bits = 3;
    outside := c_pointer_add_offset(pointer, offset, false);
    assert(outside.status == .INVALID);
    assert(outside.reason == "C pointer arithmetic leaves the selected source object");
    element.size = 1;
    offset.value.bits = 0x8000000000000000;
    minimum := c_pointer_add_offset(pointer, offset, false);
    assert(minimum.status == .INVALID);
    assert(minimum.reason == "C pointer arithmetic leaves the selected source object");
    print("C pointer offsets preserve signed displacement\n");
}
