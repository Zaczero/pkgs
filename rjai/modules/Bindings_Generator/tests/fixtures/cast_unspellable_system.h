#ifndef CAST_UNSPELLABLE_SYSTEM_H
#define CAST_UNSPELLABLE_SYSTEM_H

typedef _Float16 Cast_Unspellable_Float16;
typedef __fp16 Cast_Unspellable_FP16;
typedef __float128 Cast_Unspellable_Float128;
typedef float Cast_Unspellable_Ext_Vector
    __attribute__((ext_vector_type(4)));
typedef float Cast_Unspellable_M128
    __attribute__((vector_size(16), aligned(16)));

#endif
