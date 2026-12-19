#ifndef ALIGNED_TYPEDEF_H
#define ALIGNED_TYPEDEF_H

#ifdef FOLDED_ALIAS
typedef struct Required_Aligned_Record {
    int value;
} Required_Aligned_Record __attribute__((aligned(16)));
#else
typedef int Required_Aligned_Int __attribute__((aligned(16)));
#endif

typedef struct __attribute__((aligned(16))) Naturally_Aligned_Record {
    int value;
} Naturally_Aligned_Record;

#endif
