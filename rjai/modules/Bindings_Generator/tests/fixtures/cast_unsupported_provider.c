#include "cast_unsupported_c.h"
#include "cast_opaque_unspellable_c.h"
#include "cast_supported_scalars.h"
#include "cast_required_unspellable.h"

void cast_opaque_long_double_pointer(Cast_Unsupported_Long_Double *value) {
    (void)value;
}

void cast_opaque_vector_pointer(Cast_Unsupported_Vector *value) {
    (void)value;
}

void cast_opaque_atomic_pointer(Cast_Unsupported_Atomic *value) {
    (void)value;
}

void cast_opaque_float16_pointer(Cast_Unspellable_Float16 *value) {
    (void)value;
}

void cast_opaque_fp16_pointer(Cast_Unspellable_FP16 *value) {
    (void)value;
}

void cast_opaque_float128_pointer(Cast_Unspellable_Float128 *value) {
    (void)value;
}

void cast_opaque_ext_vector_pointer(Cast_Unspellable_Ext_Vector *value) {
    (void)value;
}

void cast_opaque_m128_pointer(Cast_Unspellable_M128 *value) {
    (void)value;
}

void cast_opaque_direct_long_double(long double *value) {
    (void)value;
}

void cast_opaque_direct_float16(_Float16 *value) {
    (void)value;
}

void cast_opaque_direct_float128(__float128 *value) {
    (void)value;
}

void cast_opaque_direct_atomic(_Atomic(int) *value) {
    (void)value;
}

int cast_supported_integer(int value) {
    return value + 2;
}

float cast_supported_float(float value) {
    return value + 0.5f;
}

double cast_supported_double(double value) {
    return value + 0.25;
}

int cast_supported_pointer_record(
    Cast_Unsupported_Pointer_Record value,
    Cast_Unsupported_Long_Double *expected
) {
    return value.payload != 0 && value.payload == expected;
}
