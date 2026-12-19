#ifndef JAI_BINDINGS_C_SLICE_H
#define JAI_BINDINGS_C_SLICE_H

#define JAI_C_MAGIC 42

typedef struct JaiPair {
    unsigned int tag;
    double value;
    int (*callback)(const char *name, void *user);
} JaiPair;

typedef struct JaiArray {
    int values[4];
} JaiArray;

typedef union JaiUnion {
    int integer;
    double real;
} JaiUnion;

typedef struct JaiBits {
    unsigned first : 3;
    unsigned second : 5;
} JaiBits;

typedef enum JaiKind {
    JAI_KIND_NONE = 0,
    JAI_KIND_PAIR = 3
} JaiKind;

typedef int (*JaiCallback)(JaiPair pair, ...);

/** Consume one pair through the foreign callback. */
int jai_consume_pair(JaiPair pair, JaiCallback callback);

#endif
