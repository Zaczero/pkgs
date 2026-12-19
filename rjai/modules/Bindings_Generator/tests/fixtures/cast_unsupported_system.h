#ifndef CAST_UNSUPPORTED_SYSTEM_H
#define CAST_UNSUPPORTED_SYSTEM_H

typedef long double Cast_Unsupported_Long_Double;
typedef float Cast_Unsupported_Vector __attribute__((vector_size(16)));
typedef _Atomic(int) Cast_Unsupported_Atomic;
typedef int (*Cast_Unsupported_No_Prototype)();
typedef int (*Cast_Unsupported_Callback)(long double);

#endif
