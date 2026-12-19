#ifndef CAST_SYSTEM_H
#define CAST_SYSTEM_H
typedef unsigned int System_Count;
typedef unsigned long System_Size;
typedef unsigned int *System_Pointer;
typedef int System_Aligned_Int __attribute__((aligned(16)));
typedef unsigned short Late_Count;
typedef unsigned short Late_Hidden;
typedef unsigned char Ordinary_Only;
typedef unsigned short Selected_Only;
typedef int (*System_Unsupported_Callback)(long double);
typedef unsigned int uint32_t;
typedef unsigned long size_t;
typedef signed long intptr_t;
#endif
