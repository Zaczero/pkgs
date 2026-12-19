#include "array_typedefs.h"

Array_Element read_incomplete_array(Incomplete_Array values, int index) {
    return values[index];
}

Array_Element read_fixed_array(Fixed_Array values, int index) {
    return values[index];
}

Array_Element read_pointer_to_incomplete_array(Incomplete_Array *values, int index) {
    return (*values)[index];
}

int external_values[3];
