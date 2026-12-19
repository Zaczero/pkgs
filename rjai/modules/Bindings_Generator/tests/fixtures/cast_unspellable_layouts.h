#ifndef CAST_UNSPELLABLE_LAYOUTS_H
#define CAST_UNSPELLABLE_LAYOUTS_H

#include <cast_unsupported_system.h>
#include <cast_unspellable_system.h>
#include <stddef.h>

typedef struct Cast_Layout_Long_Double_Record {
    Cast_Unsupported_Long_Double payload;
} Cast_Layout_Long_Double_Record;

typedef union Cast_Layout_Long_Double_Union {
    Cast_Unsupported_Long_Double payload;
    int integer;
} Cast_Layout_Long_Double_Union;

typedef struct Cast_Layout_Float128_Record {
    Cast_Unspellable_Float128 payload;
} Cast_Layout_Float128_Record;

typedef union Cast_Layout_Float128_Union {
    Cast_Unspellable_Float128 payload;
    int integer;
} Cast_Layout_Float128_Union;

typedef struct Cast_Layout_Float16_Record {
    Cast_Unspellable_Float16 payload;
} Cast_Layout_Float16_Record;

typedef union Cast_Layout_Float16_Union {
    Cast_Unspellable_Float16 payload;
    int integer;
} Cast_Layout_Float16_Union;

typedef struct Cast_Layout_FP16_Record {
    Cast_Unspellable_FP16 payload;
} Cast_Layout_FP16_Record;

typedef union Cast_Layout_FP16_Union {
    Cast_Unspellable_FP16 payload;
    int integer;
} Cast_Layout_FP16_Union;

typedef struct Cast_Layout_Vector_Record {
    Cast_Unsupported_Vector payload;
} Cast_Layout_Vector_Record;
typedef Cast_Layout_Vector_Record Cast_Layout_Vector_Alias;

typedef union Cast_Layout_Vector_Union {
    Cast_Unsupported_Vector payload;
    int integer;
} Cast_Layout_Vector_Union;

typedef struct Cast_Layout_Ext_Vector_Record {
    Cast_Unspellable_Ext_Vector payload;
} Cast_Layout_Ext_Vector_Record;

typedef union Cast_Layout_Ext_Vector_Union {
    Cast_Unspellable_Ext_Vector payload;
    int integer;
} Cast_Layout_Ext_Vector_Union;

typedef struct Cast_Layout_M128_Record {
    Cast_Unspellable_M128 payload;
} Cast_Layout_M128_Record;

typedef union Cast_Layout_M128_Union {
    Cast_Unspellable_M128 payload;
    int integer;
} Cast_Layout_M128_Union;

typedef struct Cast_Layout_Atomic_Record {
    Cast_Unsupported_Atomic payload;
} Cast_Layout_Atomic_Record;

typedef union Cast_Layout_Atomic_Union {
    Cast_Unsupported_Atomic payload;
    int integer;
} Cast_Layout_Atomic_Union;

typedef struct Cast_Layout_Nonzero_Offset_Record {
    int prefix;
    Cast_Unspellable_Ext_Vector payload;
    int suffix;
} Cast_Layout_Nonzero_Offset_Record;

#define CAST_ASSERT_LAYOUT(type, expected_size, expected_alignment) \
    _Static_assert(sizeof(type) == expected_size, #type " size");    \
    _Static_assert(_Alignof(type) == expected_alignment, #type " alignment")

CAST_ASSERT_LAYOUT(Cast_Layout_Long_Double_Record, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Long_Double_Union, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Float128_Record, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Float128_Union, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Float16_Record, 2, 2);
CAST_ASSERT_LAYOUT(Cast_Layout_Float16_Union, 4, 4);
CAST_ASSERT_LAYOUT(Cast_Layout_FP16_Record, 2, 2);
CAST_ASSERT_LAYOUT(Cast_Layout_FP16_Union, 4, 4);
CAST_ASSERT_LAYOUT(Cast_Layout_Vector_Record, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Vector_Alias, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Vector_Union, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Ext_Vector_Record, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Ext_Vector_Union, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_M128_Record, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_M128_Union, 16, 16);
CAST_ASSERT_LAYOUT(Cast_Layout_Atomic_Record, 4, 4);
CAST_ASSERT_LAYOUT(Cast_Layout_Atomic_Union, 4, 4);
CAST_ASSERT_LAYOUT(Cast_Layout_Nonzero_Offset_Record, 48, 16);
_Static_assert(
    offsetof(Cast_Layout_Nonzero_Offset_Record, payload) == 16,
    "nonzero payload offset"
);
_Static_assert(
    offsetof(Cast_Layout_Nonzero_Offset_Record, suffix) == 32,
    "nonzero suffix offset"
);

#undef CAST_ASSERT_LAYOUT

#endif
