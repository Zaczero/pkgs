#ifndef BINDINGS_FIXTURE_H
#define BINDINGS_FIXTURE_H

#include <stdint.h>
#include <stddef.h>
#include <stdarg.h>

#define FIX_VERSION_MAJOR 2
#define FIX_VERSION_MINOR 7
#define FIX_NAME "fixture"
#define FIX_MASK 0xFF00u
#define FIX_UNSIGNED_HIGH 0xffffffffffffffffULL
#define FIX_SIGNED_MIN (-9223372036854775807LL - 1LL)
#define FIX_SHIFTED (1 << 4)
#define FIX_VERSION_ALIAS FIX_VERSION_MAJOR
#define FIX_STATUS_ALIAS FIX_STATUS_OK
#define FIX_STATUS_ALIAS_CHAIN ((FIX_STATUS_ALIAS))
#define FIX_OTHER_STATUS_ALIAS FIX_OTHER_STATUS_VALUE
#define FIX_ANON_STATUS_ALIAS FIX_ANON_STATUS_VALUE
#define FIX_STATUS_LITERAL_ALIAS 0
#define FIX_HIDDEN_STATUS_LITERAL_ALIAS 0
#define FIX_COMPARE_ALIAS Fix_Compare
#define FIX_COMPARE_ALIAS_CHAIN ((FIX_COMPARE_ALIAS))
#define FIX_COMPARE_DATA_ALIAS Fix_Compare_With_Data
#define FIX_COMPARE_DATA_ALIAS_CHAIN ((FIX_COMPARE_DATA_ALIAS))
#define FIX_RECORD_TYPE_ALIAS Fix_Record
#define FIX_RECORD_TYPE_ALIAS_CHAIN ((FIX_RECORD_TYPE_ALIAS))
#define FIX_OMITTED_MEMBER_ALIAS FIX_STATUS_HIDDEN
#define FIX_OMITTED_OWNER_ALIAS FIX_OMITTED_OWNER_VALUE
#define FIX_OMITTED_RECORD_TYPE_ALIAS Fix_Omitted_Record
#define FIX_MUTABLE_ALIAS fix_global_counter
#define FIX_CONST_STORAGE_ALIAS fix_const_global
#define FIX_FUNCTION_ALIAS fix_add
#define FIX_UNKNOWN_ALIAS FIX_DOES_NOT_EXIST
#define FIX_HIDDEN_CALLBACK_ALIAS Fix_Hidden_Compare
#define FIX_VA_LIST_ALIAS Fix_Va_List
#define FIX_TYPE_VALUE_ALIAS (Fix_Compare + 1)
#define FIX_TYPE_CAST_VALUE_ALIAS ((int)Fix_Compare)
#define FIX_CAST_VALUE_ALIAS ((Fix_Handle)FIX_VERSION_MAJOR)
#define FIX_STATUS_HOLDER_LITERAL 0
#define FIX_STRUCT_LITERAL_MUTABLE_ALIAS 0
#define FIX_STRUCT_LITERAL_MISSING_ALIAS 0
#define FIX_STRUCT_LITERAL_OMITTED_TYPE_ALIAS 0
#define FIX_PREBOUND_STATUS_ALIAS 0
#define FIX_PREBOUND_CONFLICT_ALIAS 0
#define FIX_UNPLACED_TYPE_ALIAS 0
#define FIX_SELF_CYCLE FIX_SELF_CYCLE
#define FIX_CYCLE_A FIX_CYCLE_B
#define FIX_CYCLE_B FIX_CYCLE_A
#define FIX_SHARED_LEAF 5
#define FIX_SHARED_LEFT (FIX_SHARED_LEAF + 1)
#define FIX_SHARED_RIGHT (FIX_SHARED_LEAF + 2)
#define FIX_SHARED_ROOT (FIX_SHARED_LEFT + FIX_SHARED_RIGHT)
#define FIX_RAW_BASE 2
#define FIX_RAW_DERIVED (FIX_RAW_BASE + 1)
#define FIX_SCALE 1.5f
#define FIX_FLOAT_ALIAS ((Fix_Float)1.25f)
#define FIX_UNSIGNED_WRAP ((uint32_t)0xffffffffU + 1U)
#define FIX_FLOAT_HEX (0x1.8p+1f)
#define FIX_FLOAT32_ROUNDING 1.0000000596046448f
#define FIX_FLOAT64_NEGATIVE_ZERO (-0.0)
#define FIX_CHAR_NEWLINE '\n'
#define FIX_CHAR_HEX '\x41'
#define FIX_STRING_JOINED "fixture " "string"
#define FIX_STRING_EMPTY ""
#define FIX_UNSUPPORTED(x) ((x) + 1)

// Every value the fixture library reports.
typedef enum Fix_Status {
    FIX_STATUS_OK = 0,
    FIX_STATUS_WARNING = 1,
    FIX_STATUS_HIDDEN = 9,

    FIX_STATUS_ERROR = -1
} Fix_Status;

typedef enum Fix_Omitted_Enum {
    FIX_OMITTED_OWNER_VALUE = 17
} Fix_Omitted_Enum;

typedef enum Fix_Other_Status {
    FIX_OTHER_STATUS_VALUE = 0
} Fix_Other_Status;

enum {
    FIX_ANON_STATUS_VALUE = 23
};

typedef enum Fix_Flags {
    FIX_FLAGS_NONE = 0,
    FIX_FLAGS_READ = 1 << 0,
    FIX_FLAGS_WRITE = 1 << 1
} Fix_Flags;

typedef struct Fix_Opaque Fix_Opaque;

typedef struct Fix_Vec3 {
    float x, y, z;
} Fix_Vec3;

typedef struct Fix_Record {
    uint8_t tag;
    int64_t id;
    Fix_Vec3 position;
    char name[16];
    struct Fix_Record *next;
    union {
        int32_t as_int;
        float as_float;
    };
    Fix_Status status;
    void (*on_change)(struct Fix_Record *record, int reason);
} Fix_Record;

typedef struct Fix_Status_Holder {
    Fix_Status status;
} Fix_Status_Holder;

typedef struct Fix_Omitted_Record {
    int value;
} Fix_Omitted_Record;

typedef union Fix_Number {
    int64_t integer;
    double real;
} Fix_Number;

typedef struct Fix_Bits {
    uint32_t enabled : 1;
    uint32_t level : 3;
    uint32_t mode : 4;
} Fix_Bits;

typedef struct __attribute__((aligned(16))) Fix_Aligned {
    uint8_t bytes[4];
} Fix_Aligned;

typedef struct Fix_Packet {
    uint32_t length;
    uint8_t payload[];
} Fix_Packet;

typedef struct __attribute__((packed)) Fix_Packed {
    uint8_t tag;
    uint32_t value;
    uint16_t extra;
} Fix_Packed;

typedef uint32_t Fix_Handle;
typedef float Fix_Float;
typedef int (*Fix_Compare)(const void *left, const void *right);
typedef int (*Fix_Compare_With_Data)(const int *left, const int *right, void *user_data);
typedef int (*Fix_Hidden_Compare)(int value);
typedef va_list Fix_Va_List;

extern int fix_global_counter;
extern const int fix_const_global;

/* Adds two integers. */
int fix_add(int left, int right);
size_t fix_record_size(void);
void fix_fill_record(Fix_Record *record, int64_t id, const char *name);
Fix_Status fix_check(Fix_Handle handle, Fix_Flags flags);
Fix_Status fix_status_roundtrip(Fix_Status status);
double fix_sum(const double *values, size_t count);
void fix_vec3_scale(Fix_Vec3 *vector, float factor);
Fix_Vec3 fix_vec3_make(float x, float y, float z);
int fix_sort_first(int *values, size_t count, Fix_Compare compare);
int fix_compare_with_data(int left, int right, Fix_Compare_With_Data compare, void *user_data);
int fix_format(char *buffer, size_t size, const char *format, ...);
void fix_key(unsigned char key[8]);
uint32_t fix_unsigned_wrap_oracle(void);
uint64_t fix_unsigned_high_oracle(void);
int64_t fix_signed_min_oracle(void);
float fix_float_hex_oracle(void);
float fix_float_alias_oracle(void);
float fix_float32_rounding_oracle(void);
uint64_t fix_float64_negative_zero_bits(void);
int32_t fix_char_newline_oracle(void);
int32_t fix_char_hex_oracle(void);
int32_t fix_string_joined_matches(const char *value);
Fix_Opaque *fix_opaque_create(void);
void fix_opaque_destroy(Fix_Opaque *opaque);

static inline int fix_inline_twice(int value) { return value * 2; }

int fix_not_in_library(void);

#endif
