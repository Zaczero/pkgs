#include "bindings_fixture.h"

#include <stdarg.h>
#include <stdio.h>
#include <string.h>

struct Fix_Opaque {
    int value;
};

int fix_global_counter = 41;
const int fix_const_global = 19;

int fix_add(int left, int right) { return left + right; }

size_t fix_record_size(void) { return sizeof(Fix_Record); }

void fix_fill_record(Fix_Record *record, int64_t id, const char *name) {
    record->tag = 7;
    record->id = id;
    record->position.x = 1;
    record->position.y = 2;
    record->position.z = 3;
    strncpy(record->name, name, sizeof(record->name) - 1);
    record->name[sizeof(record->name) - 1] = 0;
    record->next = 0;
    record->as_float = 0.5f;
    record->status = FIX_STATUS_WARNING;
    record->on_change = 0;
}

Fix_Status fix_check(Fix_Handle handle, Fix_Flags flags) {
    if (handle == 0) return FIX_STATUS_ERROR;
    return (flags & FIX_FLAGS_WRITE) ? FIX_STATUS_WARNING : FIX_STATUS_OK;
}

Fix_Status fix_status_roundtrip(Fix_Status status) { return status; }

double fix_sum(const double *values, size_t count) {
    double total = 0;
    for (size_t i = 0; i < count; i++) total += values[i];
    return total;
}

void fix_vec3_scale(Fix_Vec3 *vector, float factor) {
    vector->x *= factor;
    vector->y *= factor;
    vector->z *= factor;
}

Fix_Vec3 fix_vec3_make(float x, float y, float z) {
    Fix_Vec3 result = {x, y, z};
    return result;
}

int fix_sort_first(int *values, size_t count, Fix_Compare compare) {
    int best = 0;
    for (size_t i = 1; i < count; i++) {
        if (compare(&values[i], &values[best]) < 0) best = (int)i;
    }
    return values[best];
}

int fix_compare_with_data(int left, int right, Fix_Compare_With_Data compare, void *user_data) {
    return compare(&left, &right, user_data);
}

int fix_format(char *buffer, size_t size, const char *format, ...) {
    va_list arguments;
    va_start(arguments, format);
    int written = vsnprintf(buffer, size, format, arguments);
    va_end(arguments);
    return written;
}

void fix_key(unsigned char key[8]) {
    for (int i = 0; i < 8; i++) key[i] = (unsigned char)(i * 3);
}

uint32_t fix_unsigned_wrap_oracle(void) { return FIX_UNSIGNED_WRAP; }

uint64_t fix_unsigned_high_oracle(void) { return FIX_UNSIGNED_HIGH; }

int64_t fix_signed_min_oracle(void) { return FIX_SIGNED_MIN; }

float fix_float_hex_oracle(void) { return FIX_FLOAT_HEX; }

float fix_float_alias_oracle(void) { return FIX_FLOAT_ALIAS; }

float fix_float32_rounding_oracle(void) { return FIX_FLOAT32_ROUNDING; }

uint64_t fix_float64_negative_zero_bits(void) {
    double value = FIX_FLOAT64_NEGATIVE_ZERO;
    uint64_t bits;
    memcpy(&bits, &value, sizeof(bits));
    return bits;
}

int32_t fix_char_newline_oracle(void) { return FIX_CHAR_NEWLINE; }

int32_t fix_char_hex_oracle(void) { return FIX_CHAR_HEX; }

int32_t fix_string_joined_matches(const char *value) { return strcmp(value, FIX_STRING_JOINED) == 0; }

static struct Fix_Opaque the_opaque = {5};

Fix_Opaque *fix_opaque_create(void) { return &the_opaque; }

void fix_opaque_destroy(Fix_Opaque *opaque) { (void)opaque; }
