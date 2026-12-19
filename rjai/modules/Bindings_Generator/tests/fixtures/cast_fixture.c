#include "cast_fixture.h"
int cast_function(System_Count value, Ordinary_Only ordinary) {
    return (int)value + ordinary;
}
Selected_Only selected_function(Selected_Only value) {
    return value;
}

Captured_Count retained_type(Captured_Count value) {
    return value;
}

int cast_pointer_to_array(int (*values)[3], size_t row, size_t column) {
    return values[row][column];
}

int cast_multidimensional_parameter(int values[2][3], size_t row, size_t column) {
    return values[row][column];
}

char cast_char_roundtrip(char value) {
    return value + 1;
}

long cast_long_roundtrip(long value) {
    return value + 9;
}

void cast_bit_overlap_write(Cast_Bit_Overlap *value, unsigned int bits, unsigned char tail) {
    value->bits = bits;
    value->tail = tail;
}

unsigned int cast_bit_overlap_read(const Cast_Bit_Overlap *value) {
    return value->bits;
}

void cast_bit_wide_write(Cast_Bit_Wide *value, unsigned int bits, unsigned char tail) {
    value->value = bits;
    value->tail = tail;
}

unsigned int cast_bit_wide_read(const Cast_Bit_Wide *value) {
    return value->value;
}

void cast_bit_units_write(Cast_Bit_Units *value, unsigned int first, unsigned int second) {
    value->first = first;
    value->second = second;
}

unsigned int cast_bit_units_read(const Cast_Bit_Units *value) {
    return value->first ^ value->second;
}

void cast_bit_signed_write(Cast_Bit_Signed *value) {
    value->negative = -1;
    value->single = -1;
}

void cast_packed_field_write(Cast_Packed_Field *value) {
    value->first = 3;
    value->value = 0x12345678;
    value->last = 7;
}

unsigned int cast_packed_field_read(const Cast_Packed_Field *value) {
    return value->value;
}

Cast_Omitted_Double cast_omitted_double_roundtrip(Cast_Omitted_Double value) {
    value.hidden += 1.25;
    value.visible += value.hidden > 1.24 && value.hidden < 1.26 ? 10 : 1000;
    return value;
}

int cast_retyped_signed(Cast_Retyped_Signed value) {
    return value.value;
}

void cast_anonymous_write(Cast_Anonymous_Outer *value) {
    value->tag = 0x12345678;
    value->low = 5;
    value->high = 19;
}

unsigned int cast_anonymous_read(const Cast_Anonymous_Outer *value) {
    return value->low | (value->high << 3);
}

void cast_bit_straddling_write(Cast_Bit_Straddling *value, unsigned long long wide) {
    value->prefix = 5;
    value->wide = wide;
}

unsigned long long cast_bit_straddling_read(const Cast_Bit_Straddling *value) {
    return value->wide;
}

size_t cast_bit_straddling_size(void) {
    return sizeof(Cast_Bit_Straddling);
}

unsigned int cast_bit_separator_read(const Cast_Bit_Separator *value) {
    return (unsigned int)(value->first + value->second);
}

unsigned char cast_packet_byte(const Cast_Flexible_Packet *packet, size_t index) {
    return packet->payload[index];
}

void cast_aligned_field_write(Cast_Aligned_Field *value, int integer) {
    value->first = 3;
    value->value = integer;
    value->last = 7;
}

int cast_aligned_field_read(const Cast_Aligned_Field *value) {
    return value->value;
}
