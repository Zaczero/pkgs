#ifndef BINDINGS_ARRAY_TYPEDEFS_H
#define BINDINGS_ARRAY_TYPEDEFS_H

typedef int Array_Element;
typedef Array_Element Incomplete_Array[];
typedef Array_Element Fixed_Array[3];

Array_Element read_incomplete_array(Incomplete_Array values, int index);
Array_Element read_fixed_array(Fixed_Array values, int index);
Array_Element read_pointer_to_incomplete_array(Incomplete_Array *values, int index);

#endif
