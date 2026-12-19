#import "Basic";
#load "generated.jai";

main :: () {
    // Array parameters decay once. Explicit pointers keep the array type.
    #assert Incomplete_Array == [0]Array_Element;
    #assert Fixed_Array == [3]Array_Element;
    #assert type_of(read_incomplete_array) == #type (*Array_Element, s32) -> Array_Element #c_call;
    #assert type_of(read_pointer_to_incomplete_array) == #type (*Incomplete_Array, s32) -> Array_Element #c_call;
    values: [3] Array_Element;
    values[0] = 10;
    values[1] = 20;
    values[2] = 30;
    incomplete := read_incomplete_array(cast(*Array_Element) *values, 1);
    fixed := read_fixed_array(cast(*Array_Element) *values, 2);
    pointer_to_incomplete := read_pointer_to_incomplete_array(
        cast(*Incomplete_Array) *values,
        0,
    );
    if incomplete != 20 || fixed != 30 || pointer_to_incomplete != 10 exit(1);
    print("array typedef values % % %\n", incomplete, fixed, pointer_to_incomplete);
}
