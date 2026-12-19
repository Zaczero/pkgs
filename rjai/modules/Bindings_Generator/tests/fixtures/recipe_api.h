#ifndef RECIPE_API_H
#define RECIPE_API_H

#define RECIPE_API_EMPTY /* Intentionally no replacement tokens. */
#define RECIPE_API_EMPTY_ALIAS RECIPE_API_EMPTY
#define RECIPE_API_VALID (RECIPE_API_EMPTY_ALIAS 9)
#define RECIPE_API_MALFORMED 9 + RECIPE_API_EMPTY_ALIAS

#define RECIPE_DECIMAL 42U
#define RECIPE_HEX 0xffUL
#define RECIPE_OCTAL 017LL
#define RECIPE_BINARY 0b110ULL
#define RECIPE_NEGATIVE (-7L)
#define RECIPE_FLAG (1 << 3)
#define RECIPE_MASK (RECIPE_FLAG | RECIPE_BINARY)
#define RECIPE_ALIAS ((RECIPE_MASK))
#define RECIPE_ALIAS_CHAIN RECIPE_ALIAS
#define RECIPE_FLOAT 1.25F
#define RECIPE_CHAR '\x41'
#define RECIPE_TEXT "hi" "!"

extern int recipe_object;
extern int recipe_alias __asm__("recipe_object");
extern int recipe_optional __attribute__((weak));
#define RECIPE_ADDRESS (&recipe_object)
#define RECIPE_ADDRESS_ALIAS RECIPE_ADDRESS
#define RECIPE_ONE_PAST (&recipe_object + 1)
int *recipe_increment(void);
#define RECIPE_ALIAS_EQUAL (&recipe_object == &recipe_alias)
#define RECIPE_END_EQUAL (&recipe_object + 1 == &recipe_optional)
#define RECIPE_PRESENT (&recipe_optional != 0)
#define RECIPE_TRUTH (!!&recipe_optional)
#define RECIPE_CHOICE (&recipe_optional ? 77 : 0)
#define RECIPE_OR (&recipe_optional || 0)
#define RECIPE_AND (1 && &recipe_optional)
#define RECIPE_BITS ((unsigned long)&recipe_object)
#define RECIPE_SAME (&recipe_object == &recipe_object)
#define RECIPE_END (&recipe_object + 1 != &recipe_object)
#define RECIPE_SKIP (0 && &recipe_optional)

#define RECIPE_SCALE(n) ((n) + (n))
#define RECIPE_FACTOR 7U
#define RECIPE_SCALED RECIPE_SCALE(RECIPE_FACTOR)
#define RECIPE_PAIR 2, 5
#define RECIPE_ADD(a, b) ((a) + (b))
#define RECIPE_FORWARD(x) RECIPE_ADD(x)
#define RECIPE_SUM RECIPE_FORWARD(RECIPE_PAIR)
#define RECIPE_DIVISION (1 / 0)
#define RECIPE_PICK(x) (1 ? 17 : (x))
#define RECIPE_CHOSEN RECIPE_PICK(RECIPE_DIVISION)

enum { RECIPE_BASE = 3 };
#define RECIPE_GROUPED ((RECIPE_BASE) + 1)
#define RECIPE_PLAIN (RECIPE_BASE + 1)

#if __has_attribute(deprecated) && __has_builtin(__builtin_trap)
#define RECIPE_CLANG_BUILTINS 1
#endif

typedef struct Recipe_Vec { float x, y; } Recipe_Vec;
typedef struct Recipe_Opaque Recipe_Opaque;
typedef enum Recipe_Status { RECIPE_STATUS_OK = 2, RECIPE_STATUS_ERR = 4 } Recipe_Status;
typedef int (*Recipe_Callback)(int input);

typedef struct Recipe_Record {
    union {
        struct { int x; int y; };
        int xy[2];
    };
    unsigned mode : 3;
    signed tag : 5;
    Recipe_Callback callback;
} Recipe_Record;

typedef struct __attribute__((packed)) Recipe_Packed {
    unsigned char tag;
    unsigned int value;
    unsigned short extra;
} Recipe_Packed;

#pragma pack(push, 2)
typedef struct Recipe_Half_Aligned {
    unsigned char tag;
    unsigned int value;
    unsigned short extra;
} Recipe_Half_Aligned;
#pragma pack(pop)

typedef struct Recipe_Natural {
    unsigned char tag;
    unsigned int value;
    unsigned short extra;
} Recipe_Natural;

int recipe_layout_matches(const Recipe_Packed *packed, const Recipe_Half_Aligned *limited,
                          const Recipe_Natural *natural);
Recipe_Vec recipe_scale(Recipe_Vec value);
Recipe_Callback recipe_select(Recipe_Callback callback);
Recipe_Opaque *recipe_opaque(void);
Recipe_Record recipe_record(void);
int recipe_variadic(int count, ...);
int recipe_not_in_library(void);

#endif
