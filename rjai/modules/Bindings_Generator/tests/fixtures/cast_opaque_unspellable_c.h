#ifndef CAST_OPAQUE_UNSPELLABLE_C_H
#define CAST_OPAQUE_UNSPELLABLE_C_H

#include <cast_unspellable_system.h>

void cast_opaque_float16_pointer(Cast_Unspellable_Float16 *value);
void cast_opaque_fp16_pointer(Cast_Unspellable_FP16 *value);
void cast_opaque_float128_pointer(Cast_Unspellable_Float128 *value);
void cast_opaque_ext_vector_pointer(Cast_Unspellable_Ext_Vector *value);
void cast_opaque_m128_pointer(Cast_Unspellable_M128 *value);
void cast_opaque_direct_long_double(long double *value);
void cast_opaque_direct_float16(_Float16 *value);
void cast_opaque_direct_float128(__float128 *value);
void cast_opaque_direct_atomic(_Atomic(int) *value);

#endif
