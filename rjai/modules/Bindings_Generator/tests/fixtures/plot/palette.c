#include "palette.h"

Ink palette_tint(Ink base, int count, ...) {
    __builtin_va_list args;
    __builtin_va_start(args, count);
    for (int i = 0; i < count; ++i) base.g += __builtin_va_arg(args, int);
    __builtin_va_end(args);
    return base;
}
