// Use MSVC as an independent consumer of the Windows ARM64 calling convention.
#include <stdarg.h>
#include <stdint.h>

typedef struct { uint64_t x, y; } Pair;
typedef struct { double x, y, z; } Triple;

int check_split(uint64_t a, uint64_t b, uint64_t c, uint64_t d,
                uint64_t e, uint64_t f, uint64_t g, ...) {
    va_list args;
    va_start(args, g);
    // The pair starts in x7 and finishes on the stack.
    Pair p = va_arg(args, Pair);
    uint64_t marker = va_arg(args, uint64_t);
    va_end(args);
    return a == 1 && b == 2 && c == 3 && d == 4 && e == 5 && f == 6 && g == 7 &&
           p.x == 0x1122334455667788ULL && p.y == 0x8877665544332211ULL && marker == 10;
}

Triple fixed_hfa(Triple value, Triple (*callback)(Triple)) {
    return callback(value);
}

// Even with an empty tail, the named HFA parameter is indirect, unlike the result.
Triple variadic_hfa(double offset, Triple value, ...) {
    value.z += offset;
    return value;
}
