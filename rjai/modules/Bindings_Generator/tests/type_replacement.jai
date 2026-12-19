#import "Basic";
#import "Bindings_Generator";

main :: () {
    canonical: CType;
    canonical.size = 4;
    canonical.alignment = 4;
    canonical.number_flags = ._32BIT | .SIGNED;
    canonical.is_const = true;

    inner_array: CType;
    inner_array.array_element_type = *canonical;
    inner_array.array_num_elements = 3;
    inner_array.size = 12;
    inner_array.alignment = 4;

    pointer: CType;
    pointer.pointer_to = *inner_array;
    pointer.size = 8;
    pointer.alignment = 8;
    pointer.unsupported_spelling = "pointer restriction";

    original: CType;
    original.array_element_type = *pointer;
    original.array_num_elements = 2;
    original.size = 16;
    original.alignment = 8;
    original.is_const = true;
    original.unsupported_spelling = "array restriction";

    first: Declaration;
    first.type = *original;
    sibling: Declaration;
    sibling.type = *original;

    first_backing: CType;
    first_backing.size = 2;
    first_backing.alignment = 2;
    first_enum: Enum;
    first_enum.type = *first_backing;

    change_type_to_enum(*first, *first_enum);
    first_replacement := first.type;
    first_pointer := first_replacement.array_element_type;
    first_inner_array := first_pointer.pointer_to;
    first_leaf := first_inner_array.array_element_type;

    assert(first_replacement != *original);
    assert(first_pointer != *pointer && first_inner_array != *inner_array);
    assert(first_leaf != *canonical && first_leaf.type_of_enum == *first_enum);
    assert(first_replacement.array_num_elements == 2);
    assert(first_replacement.size == 16 && first_replacement.alignment == 8);
    assert(first_replacement.unsupported_spelling == original.unsupported_spelling);
    assert(first_pointer.size == 8 && first_pointer.alignment == 8);
    assert(first_pointer.unsupported_spelling == pointer.unsupported_spelling);
    assert(first_inner_array.array_num_elements == 3);
    assert(first_inner_array.size == 6 && first_inner_array.alignment == 2);
    assert(first_leaf.size == 2 && first_leaf.alignment == 2 && first_leaf.is_const);
    assert(sibling.type == *original);
    assert(original.array_element_type == *pointer && original.size == 16);
    assert(pointer.pointer_to == *inner_array && pointer.size == 8);
    assert(inner_array.array_element_type == *canonical && inner_array.size == 12);
    assert(canonical.type_of_enum == null && canonical.type_of_typedef == null);
    assert(canonical.number_flags == (Number_Flags._32BIT | .SIGNED));
    assert(canonical.size == 4 && canonical.alignment == 4 && canonical.is_const);
    assert(first_enum.type == *first_backing && first_backing.size == 2);

    second_backing: CType;
    second_backing.size = 1;
    second_backing.alignment = 1;
    second_enum: Enum;
    second_enum.type = *second_backing;

    change_type_to_enum(*sibling, *second_enum);
    second_replacement := sibling.type;
    assert(second_replacement != first_replacement);
    assert(second_replacement.array_element_type.pointer_to.array_element_type.type_of_enum == *second_enum);
    assert(second_replacement.array_element_type.pointer_to.array_element_type.size == 1);
    assert(first_leaf.type_of_enum == *first_enum && first_leaf.size == 2);
    assert(canonical.type_of_enum == null && canonical.number_flags == (Number_Flags._32BIT | .SIGNED));

    print("enum type replacement shared graph controls passed\n");
}
