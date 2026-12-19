#ifndef CAST_FIXTURE_H
#define CAST_FIXTURE_H
#include <cast_system.h>
#define VALUE_SUBTRACT ((FORWARD_VALUE) - 1)
#define VALUE_ADD ((FORWARD_VALUE) + 4)
#define VALUE_MULTIPLY (((FORWARD_VALUE) - 1) * 3)
#define FORWARD_VALUE VALUE_LEAF
#define VALUE_LEAF 7
#define FORWARD_CAST ((FORWARD_TYPE)11)
#define FORWARD_TYPE TYPE_LEAF
#define TYPE_LEAF Base_Count
#define SYSTEM_CAST ((System_Count)13)
#define SIZE_CAST ((System_Size)17)
#define POINTER_CAST ((System_Pointer)0)
#define SYSTEM_TYPE_ALIAS System_Count
#define SYSTEM_TYPE_CHAIN SYSTEM_TYPE_ALIAS
#define FIX_SYNTHETIC_TYPE_ALIAS Base_Count
#define SYNTHETIC_ALIAS_CAST ((FIX_SYNTHETIC_TYPE_ALIAS)61)
#define STANDARD_COUNT_CAST ((uint32_t)43)
#define STANDARD_SIZE_CAST ((size_t)47)
#define STANDARD_SIGNED_CAST ((intptr_t)53)
#define STANDARD_CHAR_CAST ((char)59)
#define STANDARD_LONG_CAST ((long)61)
#define STANDARD_SIGNED_SHORT_INT_CAST ((signed short int)63)
#define STANDARD_SIGNED_LONG_INT_CAST ((signed long int)67)
#define STANDARD_REORDERED_UNSIGNED_LONG_CAST ((long unsigned int)69)
#define STANDARD_SIGNED_LONG_LONG_INT_CAST ((signed long long int)71)
#define STANDARD_KEYWORD_CAST ((unsigned long long)59)
#define STANDARD_POINTER_CAST ((unsigned int *)0)
#define STANDARD_FLOAT_KEYWORD_CAST ((float)2.5f)
#define STANDARD_DOUBLE_KEYWORD_CAST ((double)4.5)
#define STANDARD_TYPE_ALIAS size_t
#define MUTATED_CAST ((MUTATED_TYPE)19)
#define REPLACED_CAST ((Other_Count)29)
#define MUTATED_TYPE Base_Count
#define VALUE_CHANGED_CAST ((VALUE_CHANGED_TYPE)23)
#define VALUE_CHANGED_TYPE Base_Count
#define CAST_CYCLE ((CAST_CYCLE_TYPE)29)
#define CAST_CYCLE_TYPE Base_Count
#define OMITTED_CAST ((Hidden_Count)31)
typedef signed int Base_Count;
typedef unsigned int Captured_Count;
typedef unsigned short Other_Count;
typedef struct Cast_Record {
    unsigned int value;
} Cast_Record;
typedef Cast_Record *Cast_Record_Pointer;
typedef Cast_Record_Pointer Cast_Record_Pointer_Alias;
typedef enum Cast_State {
    CAST_STATE_READY = 1
} Cast_State;
typedef Cast_State *Cast_State_Pointer;
typedef unsigned int Hidden_Count;
typedef struct Hidden_Record { unsigned int value; } Hidden_Record;
typedef Hidden_Record *Hidden_Pointer;
#define OMITTED_POINTER_CAST ((Hidden_Pointer)0)
typedef enum Replacement_Status {
    REPLACEMENT_STATUS_OLD = 5
} Replacement_Status;
#define REPLACEMENT_MEMBER_ALIAS REPLACEMENT_STATUS_OLD
#define CAST_RECORD_POINTER_CAST ((Cast_Record_Pointer_Alias)0)
#define CAST_ENUM_POINTER_CAST ((Cast_State_Pointer)0)
#define CAST_ENUM_TYPE ((Cast_State)1)
#define CAST_ARRAY3_POINTER_CAST ((Cast_Array3_Pointer)0)
#define CAST_OPTIONAL_CALLBACK_CAST ((System_Unsupported_Callback)0)
typedef int (*Cast_Array3_Pointer)[3];

typedef struct Cast_Bit_Overlap {
    unsigned int bits : 3;
    unsigned char tail;
} Cast_Bit_Overlap;

typedef struct Cast_Bit_Wide {
    unsigned int value : 17;
    unsigned char tail;
} Cast_Bit_Wide;

typedef struct Cast_Bit_Units {
    unsigned int first : 32;
    unsigned int second : 32;
} Cast_Bit_Units;

typedef struct Cast_Bit_Signed {
    signed int negative : 3;
    signed int single : 1;
} Cast_Bit_Signed;

typedef struct Cast_Packed_Field {
    unsigned char first;
    unsigned int value __attribute__((packed));
    unsigned char last;
} Cast_Packed_Field;

typedef struct Cast_Omitted_Double {
    double hidden;
    int visible;
} Cast_Omitted_Double;

typedef struct Cast_Retyped_Signed {
    int value;
} Cast_Retyped_Signed;

typedef struct Cast_Anonymous_Outer {
    unsigned int tag;
    struct {
        unsigned int low : 3;
        unsigned int high : 5;
    };
} Cast_Anonymous_Outer;

typedef struct __attribute__((packed)) Cast_Bit_Straddling {
    unsigned int prefix : 3;
    unsigned long long wide : 64;
} Cast_Bit_Straddling;

typedef struct __attribute__((packed, aligned(4))) Cast_Bit_Separator {
    float first;
    unsigned long long : 0;
    float second;
} Cast_Bit_Separator;

typedef struct Cast_Flexible_Packet {
    unsigned int length;
    unsigned char payload[];
} Cast_Flexible_Packet;

typedef struct Cast_Aligned_Field {
    unsigned char first;
    System_Aligned_Int value;
    unsigned char last;
} Cast_Aligned_Field;

#ifdef __cplusplus
extern "C" {
#endif
int cast_function(System_Count value, Ordinary_Only ordinary);
Selected_Only selected_function(Selected_Only value);
Captured_Count retained_type(Captured_Count value);
int cast_pointer_to_array(int (*values)[3], size_t row, size_t column);
int cast_multidimensional_parameter(int values[2][3], size_t row, size_t column);
char cast_char_roundtrip(char value);
long cast_long_roundtrip(long value);
void cast_bit_overlap_write(Cast_Bit_Overlap *value, unsigned int bits, unsigned char tail);
unsigned int cast_bit_overlap_read(const Cast_Bit_Overlap *value);
void cast_bit_wide_write(Cast_Bit_Wide *value, unsigned int bits, unsigned char tail);
unsigned int cast_bit_wide_read(const Cast_Bit_Wide *value);
void cast_bit_units_write(Cast_Bit_Units *value, unsigned int first, unsigned int second);
unsigned int cast_bit_units_read(const Cast_Bit_Units *value);
void cast_bit_signed_write(Cast_Bit_Signed *value);
void cast_packed_field_write(Cast_Packed_Field *value);
unsigned int cast_packed_field_read(const Cast_Packed_Field *value);
Cast_Omitted_Double cast_omitted_double_roundtrip(Cast_Omitted_Double value);
int cast_retyped_signed(Cast_Retyped_Signed value);
void cast_anonymous_write(Cast_Anonymous_Outer *value);
unsigned int cast_anonymous_read(const Cast_Anonymous_Outer *value);
void cast_bit_straddling_write(Cast_Bit_Straddling *value, unsigned long long wide);
unsigned long long cast_bit_straddling_read(const Cast_Bit_Straddling *value);
size_t cast_bit_straddling_size(void);
unsigned int cast_bit_separator_read(const Cast_Bit_Separator *value);
unsigned char cast_packet_byte(const Cast_Flexible_Packet *packet, size_t index);
void cast_aligned_field_write(Cast_Aligned_Field *value, int integer);
int cast_aligned_field_read(const Cast_Aligned_Field *value);
#ifdef __cplusplus
}
#endif
#endif
