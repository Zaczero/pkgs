#ifndef OPERATION_OUTER_H
#define OPERATION_OUTER_H

#define OPERATION_NUMBER 37
#define OPERATION_ALIAS OPERATION_NUMBER
#define OPERATION_TEXT "outer-lived"

typedef unsigned int Operation_Count;

/* The caller keeps this record after the generation operation ends. */
typedef struct Operation_Record {
    Operation_Count count;
    int (*callback)(Operation_Count value);
} Operation_Record;

typedef struct Operation_Anonymous_Outer {
    unsigned int tag;
    struct {
        unsigned char kind;
        unsigned int value;
    };
} Operation_Anonymous_Outer;

typedef struct Pair {
    double x;
    int y;
} Pair;

int operation_add(Operation_Count value);
Pair operation_pair(Pair value);

#endif
