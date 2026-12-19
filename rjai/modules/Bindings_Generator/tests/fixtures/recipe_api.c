#include "recipe_api.h"
#include <stdarg.h>

int recipe_object;
int recipe_optional;
int *recipe_increment(void) {
    ++recipe_object;
    return &recipe_object;
}

int recipe_layout_matches(const Recipe_Packed *packed, const Recipe_Half_Aligned *limited,
                          const Recipe_Natural *natural) {
    // Read the second element to exercise both member placement and record stride.
    return packed[1].value == 111 && packed[1].extra == 112 &&
           limited[1].value == 221 && limited[1].extra == 222 &&
           natural[1].value == 331 && natural[1].extra == 332;
}

Recipe_Vec recipe_scale(Recipe_Vec value) {
    return (Recipe_Vec){value.x * 2, value.y * 3};
}
Recipe_Callback recipe_select(Recipe_Callback callback) { return callback; }
Recipe_Opaque *recipe_opaque(void) { return 0; }
Recipe_Record recipe_record(void) {
    return (Recipe_Record){.x = 21, .y = 34, .mode = 5, .tag = -7};
}
int recipe_variadic(int count, ...) {
    va_list args;
    va_start(args, count);
    int sum = 0;
    for (int i = 0; i < count; ++i) sum += va_arg(args, int);
    va_end(args);
    return sum;
}
