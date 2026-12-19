#ifndef CAST_UNSUPPORTED_C_H
#define CAST_UNSUPPORTED_C_H

#include <cast_unsupported_system.h>

#define CAST_OPTIONAL_LONG_DOUBLE ((long double)1.0L)

#if defined(_WIN32)
_Static_assert(
    sizeof(long double) == sizeof(double),
    "Win64 long double shares double geometry",
);
#endif

void cast_opaque_long_double_pointer(Cast_Unsupported_Long_Double *value);
void cast_opaque_vector_pointer(Cast_Unsupported_Vector *value);
void cast_opaque_atomic_pointer(Cast_Unsupported_Atomic *value);

int cast_required_long_double(Cast_Unsupported_Long_Double value);
Cast_Unsupported_Long_Double cast_required_long_double_result(void);
int cast_required_vector(Cast_Unsupported_Vector value);
int cast_required_atomic(Cast_Unsupported_Atomic value);
int cast_required_no_prototype_callback(Cast_Unsupported_No_Prototype callback);
int cast_required_no_prototype();

#endif
