#ifndef JAI_FREETYPE_CARRIERS_H
#define JAI_FREETYPE_CARRIERS_H

#include "headers.h"

/* Each enum has one value: signed minima and unsigned maxima never share an
 * enum backing type. The typedef retains the macro expression's own C type,
 * which may be narrower or have different signedness from its enum carrier. */
/* MSVC-target Clang otherwise truncates enumerators to int, even when
 * the initializer is LLONG_MIN. Fix only our private carriers, not the
 * provider's public enums. Unary + yields the promoted integer type. */
#ifdef _MSC_VER
#define JAI_FT_UNDERLYING(expression) : __typeof__(+(expression))
#else
#define JAI_FT_UNDERLYING(expression)
#endif
#define JAI_FT_CONSTANT(name) \
    typedef __typeof__(name) Jai_FT_Type_##name; \
    enum Jai_FT_Constant_##name JAI_FT_UNDERLYING(name) { Jai_FT_Value_##name = (name) };
#include "constants.def"
#undef JAI_FT_CONSTANT
#undef JAI_FT_UNDERLYING

#endif
