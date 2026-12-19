#include "type_replacement.h"

int replacement_value(int value) {
    return value + 1;
}

int replacement_alias_value(Replacement_Count value) {
    return value + 2;
}

int replacement_plain(int value) {
    return value + 7;
}

int replacement_array_value(int (*values)[3]) {
    return (*values)[0] + (*values)[1] + (*values)[2];
}

int replacement_adjusted_stride(int adjusted[3], int index) {
    return adjusted[index];
}

int replacement_array_stride(int (*arrays)[3], int row, int column) {
    return arrays[row][column];
}

int replacement_matrix_stride(int matrix[2][3], int row, int column) {
    return matrix[row][column];
}

int replacement_typedef_stride(Replacement_Array typed_values, int index) {
    return typed_values[index];
}

int replacement_qualified_stride(const int qualified[3], int index) {
    return qualified[index];
}

int replacement_record_stride(const Replacement_Record *record, int index) {
    return record->fixed_values[index];
}

static int replacement_callback_value(int callback_values[3], int index) {
    return callback_values[index];
}

Replacement_Array_Callback replacement_get_callback(void) {
    return replacement_callback_value;
}
