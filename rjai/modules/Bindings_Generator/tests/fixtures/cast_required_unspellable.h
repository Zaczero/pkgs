#ifndef CAST_REQUIRED_UNSPELLABLE_H
#define CAST_REQUIRED_UNSPELLABLE_H

#include <cast_unsupported_system.h>
#include <cast_unspellable_system.h>

#ifndef CAST_UNSPELLABLE_FAMILY
#define CAST_UNSPELLABLE_FAMILY 0
#endif

#ifndef CAST_UNSPELLABLE_EDGE
#define CAST_UNSPELLABLE_EDGE 0
#endif

#if CAST_UNSPELLABLE_FAMILY == 1
#define CAST_UNSPELLABLE_TYPE Cast_Unsupported_Long_Double
#elif CAST_UNSPELLABLE_FAMILY == 2
#define CAST_UNSPELLABLE_TYPE Cast_Unspellable_Float128
#elif CAST_UNSPELLABLE_FAMILY == 3
#define CAST_UNSPELLABLE_TYPE Cast_Unspellable_Float16
#elif CAST_UNSPELLABLE_FAMILY == 4
#define CAST_UNSPELLABLE_TYPE Cast_Unspellable_FP16
#elif CAST_UNSPELLABLE_FAMILY == 5
#define CAST_UNSPELLABLE_TYPE Cast_Unsupported_Vector
#elif CAST_UNSPELLABLE_FAMILY == 6
#define CAST_UNSPELLABLE_TYPE Cast_Unspellable_Ext_Vector
#elif CAST_UNSPELLABLE_FAMILY == 7
#define CAST_UNSPELLABLE_TYPE Cast_Unspellable_M128
#elif CAST_UNSPELLABLE_FAMILY == 8
#define CAST_UNSPELLABLE_TYPE Cast_Unsupported_Atomic
#endif

#if CAST_UNSPELLABLE_EDGE == 1
int cast_required_parameter(CAST_UNSPELLABLE_TYPE value);
#elif CAST_UNSPELLABLE_EDGE == 2
CAST_UNSPELLABLE_TYPE cast_required_result(void);
#elif CAST_UNSPELLABLE_EDGE == 3
typedef CAST_UNSPELLABLE_TYPE Cast_Required_Typedef;
#elif CAST_UNSPELLABLE_EDGE == 4
typedef CAST_UNSPELLABLE_TYPE Cast_Required_Array[2];
#elif CAST_UNSPELLABLE_EDGE == 5
typedef struct Cast_Required_Record {
    CAST_UNSPELLABLE_TYPE payload;
} Cast_Required_Record;
int cast_required_record(Cast_Required_Record value);
#elif CAST_UNSPELLABLE_EDGE == 6
typedef union Cast_Required_Union {
    CAST_UNSPELLABLE_TYPE payload;
    int integer;
} Cast_Required_Union;
int cast_required_union(Cast_Required_Union value);
#elif CAST_UNSPELLABLE_EDGE == 7
typedef struct Cast_Hidden_Unspellable_Record {
    CAST_UNSPELLABLE_TYPE payload;
    int visible;
} Cast_Hidden_Unspellable_Record;
int cast_required_hidden_record(Cast_Hidden_Unspellable_Record value);
#elif CAST_UNSPELLABLE_EDGE == 8
typedef struct Cast_Unsupported_Pointer_Record {
    Cast_Unsupported_Long_Double *payload;
} Cast_Unsupported_Pointer_Record;
int cast_supported_pointer_record(
    Cast_Unsupported_Pointer_Record value,
    Cast_Unsupported_Long_Double *expected
);
#endif

#endif
