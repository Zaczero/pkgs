#ifndef BINDINGS_TYPE_REPLACEMENT_H
#define BINDINGS_TYPE_REPLACEMENT_H

enum Replacement_Mode {
    /* The replacement must match the signed int record field and parameters. */
    REPLACEMENT_MODE_INVALID = -1,
    REPLACEMENT_MODE_READY = 7,
    REPLACEMENT_MODE_WAITING = 11,
};

typedef int Replacement_Count;
typedef int Replacement_Array[3];
typedef int (*Replacement_Array_Callback)(int callback_values[3], int index);

typedef struct Replacement_Record {
    int mode;
    int fixed_values[3];
} Replacement_Record;

int replacement_value(int value);
int replacement_alias_value(Replacement_Count value);
int replacement_plain(int value);
int replacement_array_value(int (*values)[3]);
int replacement_adjusted_stride(int adjusted[3], int index);
int replacement_array_stride(int (*arrays)[3], int row, int column);
int replacement_matrix_stride(int matrix[2][3], int row, int column);
int replacement_typedef_stride(Replacement_Array typed_values, int index);
int replacement_qualified_stride(const int qualified[3], int index);
int replacement_record_stride(const Replacement_Record *record, int index);
Replacement_Array_Callback replacement_get_callback(void);

#endif
