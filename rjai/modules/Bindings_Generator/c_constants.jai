// Operation-owned C source inputs, parsed demands, selected types, and values.
// Public expressions are projections only; source tokens never become public
// AST nodes or a second value authority.
#scope_module

C_Integer_Rank :: enum u8 {
    BOOL;
    CHAR;
    SHORT;
    INT;
    LONG;
    LONG_LONG;
}

C_Integer_Special_Kind :: enum u8 {
    ORDINARY;
    WCHAR;
    CHAR8;
    CHAR16;
    CHAR32;
}

C_Integer_Type :: struct {
    rank: C_Integer_Rank;
    rank_known: bool;
    width: u8;
    is_signed: bool;
    special_kind: C_Integer_Special_Kind;
    type_owner: *Declaration;
    enum_owner: *Enum;
    enum_scoped: bool;
    enum_fixed: bool;
    enum_promotion_rank: C_Integer_Rank;
    enum_promotion_width: u8;
    enum_promotion_signed: bool;
    has_enum_promotion: bool;
}

C_Integer_Value :: struct {
    type: C_Integer_Type;
    bits: u64;
}

C_Float64_Representation :: union {
    value: float64;
    bits: u64;
}

C_Integer_Profile :: struct {
    char_bits: u8;
    pointer_width: u8;
    pointer_alignment: u8;
    ptrdiff_type: C_Integer_Type;
    bool_type: C_Integer_Type;
    char_type: C_Integer_Type;
    signed_char_type: C_Integer_Type;
    unsigned_char_type: C_Integer_Type;
    signed_short_type: C_Integer_Type;
    unsigned_short_type: C_Integer_Type;
    signed_int_type: C_Integer_Type;
    unsigned_int_type: C_Integer_Type;
    signed_long_type: C_Integer_Type;
    unsigned_long_type: C_Integer_Type;
    signed_long_long_type: C_Integer_Type;
    unsigned_long_long_type: C_Integer_Type;
    size_type: C_Integer_Type;
    signed_size_type: C_Integer_Type;
    wchar_type: C_Integer_Type;
    char8_type: C_Integer_Type;
    char16_type: C_Integer_Type;
    char32_type: C_Integer_Type;
    has_char8_type: bool;
    has_char16_type: bool;
    has_char32_type: bool;
    signed_right_shift_is_arithmetic: bool;
    unsigned_to_signed_is_modulo: bool;
    signed_conversion_is_modulo: bool;
    is_cxx: bool;
    cxx_epoch: u16;
    c_epoch: u16;
}

C_Float_Profile :: struct {
    float_size: u8;
    double_size: u8;
    radix: u8;
    float_mantissa_digits: u8;
    double_mantissa_digits: u8;
    float_max_exponent: s32;
    double_max_exponent: s32;
    float_min_exponent: s32;
    double_min_exponent: s32;
    float_has_denorm: s32;
    double_has_denorm: s32;
    float_has_infinity: s32;
    double_has_infinity: s32;
    float_has_quiet_nan: s32;
    double_has_quiet_nan: s32;
    float_eval_method: s32;
    fast_math: bool;
    finite_math_only: bool;
    float_operations_supported: bool;
    default_rounding_rn: bool;
    gradual_underflow: bool;
    execution_charset_utf8: bool;
    binary32: bool;
    binary64: bool;
}

C_Float_Option_State :: struct {
    fast_math: bool;
    finite_math_only: bool;
    no_nans: bool;
    no_infinities: bool;
    no_signed_zeros: bool;
    rounding_math: bool;
    trapping_math: bool;
    excess_precision: bool;
    flush_subnormals: bool;
    fast_contraction: bool;
    approximate_functions: bool;
    unsafe_math: bool;
    associative_math: bool;
    reciprocal_math: bool;
    unsupported_fp_model: bool;
    execution_charset_utf8: bool;
}

C_Fast_Math_Group_Flags :: enum_flags u16 {
    FINITE;
    NO_NANS;
    NO_INFINITIES;
    NO_SIGNED_ZEROS;
    FLUSH_SUBNORMALS;
    FAST_CONTRACTION;
    APPROXIMATE_FUNCTIONS;
    ROUNDING_MATH;
    TRAPPING_MATH;
}

C_FAST_MATH_FLAGS :: C_Fast_Math_Group_Flags.FINITE
    | C_Fast_Math_Group_Flags.NO_NANS
    | C_Fast_Math_Group_Flags.NO_INFINITIES
    | C_Fast_Math_Group_Flags.NO_SIGNED_ZEROS
    | C_Fast_Math_Group_Flags.FLUSH_SUBNORMALS
    | C_Fast_Math_Group_Flags.FAST_CONTRACTION
    | C_Fast_Math_Group_Flags.APPROXIMATE_FUNCTIONS;

c_float_options_from_arguments :: (arguments: [] string) -> C_Float_Option_State {
    options: C_Float_Option_State;
    options.execution_charset_utf8 = true;
    group_flags: C_Fast_Math_Group_Flags;
    for arguments {
        arg := it;
        if arg == "-ffast-math" || arg == "-Ofast" {
            options.fast_math = true;
            group_flags |= C_FAST_MATH_FLAGS;
            options.finite_math_only = true;
            options.no_nans = true;
            options.no_infinities = true;
            options.no_signed_zeros = true;
            options.flush_subnormals = true;
            options.fast_contraction = true;
            options.approximate_functions = true;
        } else if arg == "-fno-fast-math" {
            options.fast_math = false;
            if group_flags & .FINITE options.finite_math_only = false;
            if group_flags & .NO_NANS options.no_nans = false;
            if group_flags & .NO_INFINITIES options.no_infinities = false;
            if group_flags & .NO_SIGNED_ZEROS options.no_signed_zeros = false;
            if group_flags & .FLUSH_SUBNORMALS options.flush_subnormals = false;
            if group_flags & .FAST_CONTRACTION options.fast_contraction = false;
            if group_flags & .APPROXIMATE_FUNCTIONS options.approximate_functions = false;
            group_flags &= ~C_FAST_MATH_FLAGS;
        } else if arg == "-ffinite-math-only" {
            options.finite_math_only = true;
            group_flags &= ~C_Fast_Math_Group_Flags.FINITE;
        } else if arg == "-fno-finite-math-only" {
            options.finite_math_only = false;
            group_flags &= ~C_Fast_Math_Group_Flags.FINITE;
        } else if arg == "-fno-honor-nans" {
            options.no_nans = true;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_NANS;
        } else if arg == "-fhonor-nans" {
            options.no_nans = false;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_NANS;
        } else if arg == "-fno-honor-infinities" {
            options.no_infinities = true;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_INFINITIES;
        } else if arg == "-fhonor-infinities" {
            options.no_infinities = false;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_INFINITIES;
        } else if arg == "-fno-signed-zeros" {
            options.no_signed_zeros = true;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_SIGNED_ZEROS;
        } else if arg == "-fsigned-zeros" {
            options.no_signed_zeros = false;
            group_flags &= ~C_Fast_Math_Group_Flags.NO_SIGNED_ZEROS;
        } else if arg == "-fassociative-math" {
            options.associative_math = true;
        } else if arg == "-fno-associative-math" {
            options.associative_math = false;
        } else if arg == "-freciprocal-math" {
            options.reciprocal_math = true;
        } else if arg == "-fno-reciprocal-math" {
            options.reciprocal_math = false;
        } else if arg == "-funsafe-math-optimizations" {
            options.unsafe_math = true;
        } else if arg == "-fno-unsafe-math-optimizations" {
            options.unsafe_math = false;
        }
        else if arg == "-frounding-math" {
            options.rounding_math = true;
            group_flags &= ~C_Fast_Math_Group_Flags.ROUNDING_MATH;
        } else if arg == "-fno-rounding-math" {
            options.rounding_math = false;
            group_flags &= ~C_Fast_Math_Group_Flags.ROUNDING_MATH;
        } else if arg == "-ftrapping-math" {
            options.trapping_math = true;
            group_flags &= ~C_Fast_Math_Group_Flags.TRAPPING_MATH;
        } else if arg == "-fno-trapping-math" {
            options.trapping_math = false;
            group_flags &= ~C_Fast_Math_Group_Flags.TRAPPING_MATH;
        } else if begins_with(arg, "-ffp-exception-behavior=") {
            mode := slice(arg, 24, arg.count - 24);
            options.trapping_math = mode != "ignore";
            group_flags &= ~C_Fast_Math_Group_Flags.TRAPPING_MATH;
        }
        else if begins_with(arg, "-fexcess-precision=")
            options.excess_precision = slice(arg, 19, arg.count - 19) != "standard";
        else if begins_with(arg, "-fdenormal-fp-math=") {
            mode := slice(arg, 19, arg.count - 19);
            options.flush_subnormals = mode != "ieee";
            group_flags &= ~C_Fast_Math_Group_Flags.FLUSH_SUBNORMALS;
        } else if begins_with(arg, "-fdenormal-fp-math-f32=") {
            mode := slice(arg, 23, arg.count - 23);
            options.flush_subnormals = mode != "ieee";
            group_flags &= ~C_Fast_Math_Group_Flags.FLUSH_SUBNORMALS;
        } else if begins_with(arg, "-ffp-contract=") {
            mode := slice(arg, 14, arg.count - 14);
            options.fast_contraction = mode != "off";
            group_flags &= ~C_Fast_Math_Group_Flags.FAST_CONTRACTION;
        } else if begins_with(arg, "-fapprox-func") {
            options.approximate_functions = true;
            group_flags &= ~C_Fast_Math_Group_Flags.APPROXIMATE_FUNCTIONS;
        } else if arg == "-fno-approx-func" {
            options.approximate_functions = false;
            group_flags &= ~C_Fast_Math_Group_Flags.APPROXIMATE_FUNCTIONS;
        }
        else if arg == "-ffp-model=fast" || arg == "-ffp-model=aggressive" {
            options.unsupported_fp_model = true;
            options.fast_math = true;
            options.finite_math_only = true;
            options.no_nans = true;
            options.no_infinities = true;
            options.no_signed_zeros = true;
            options.flush_subnormals = true;
            options.fast_contraction = true;
            options.approximate_functions = true;
            if group_flags & .ROUNDING_MATH options.rounding_math = false;
            if group_flags & .TRAPPING_MATH options.trapping_math = false;
            group_flags &= ~(
                C_Fast_Math_Group_Flags.ROUNDING_MATH
                | .TRAPPING_MATH
            );
            group_flags |= C_FAST_MATH_FLAGS;
        } else if arg == "-ffp-model=precise" {
            options.unsupported_fp_model = false;
            options.fast_math = false;
            if group_flags & .ROUNDING_MATH options.rounding_math = false;
            if group_flags & .TRAPPING_MATH options.trapping_math = false;
            if group_flags & .FINITE options.finite_math_only = false;
            if group_flags & .NO_NANS options.no_nans = false;
            if group_flags & .NO_INFINITIES options.no_infinities = false;
            if group_flags & .NO_SIGNED_ZEROS options.no_signed_zeros = false;
            if group_flags & .FLUSH_SUBNORMALS options.flush_subnormals = false;
            if group_flags & .FAST_CONTRACTION options.fast_contraction = false;
            if group_flags & .APPROXIMATE_FUNCTIONS options.approximate_functions = false;
            group_flags = 0;
        } else if arg == "-ffp-model=strict" {
            options.unsupported_fp_model = true;
            options.rounding_math = true;
            options.trapping_math = true;
            group_flags |= .ROUNDING_MATH | .TRAPPING_MATH;
        } else if begins_with(arg, "-fexec-charset=") {
            charset := slice(arg, 15, arg.count - 15);
            options.execution_charset_utf8 = c_ascii_equal_ignore_case(charset, "UTF-8")
                || c_ascii_equal_ignore_case(charset, "UTF8");
        }
    }
    return options;
}

c_ascii_equal_ignore_case :: (left: string, right: string) -> bool {
    if left.count != right.count return false;
    if !left.count return true;
    for index: 0..left.count - 1
        if to_lower(left[index]) != to_lower(right[index]) return false;
    return true;
}

C_Integer_Status :: enum u8 {
    VALUE;
    NOT_INTEGER;
    UNSUPPORTED;
    INVALID;
    CYCLE;
    NO_VALUE;
}

C_Integer_Result :: struct {
    status: C_Integer_Status;
    value: C_Integer_Value;
    is_float: bool;
    is_string: bool;
    is_null_pointer_constant: bool;
    pointer_is_null: bool;
    float_width: u8;
    float_bits: u64;
    string_value: string;
    float_type_owner: *Declaration;
    is_pointer: bool;
    is_address: bool;
    address_is_function: bool;
    address_declaration: *Declaration;
    address_displacement: s64;
    address_bits: u64;
    pointer_type: *CType;
    pointer_type_owner: *Declaration;
    pointer_rendered_name: string;
    pointer_qualifier_signature: string;
    source_declaration: *Declaration;
    source_signature: string;
    reason: string;
    parsed_demand: *C_Parsed_Demand;
}

preserve_c_source_demand :: (
    destination: *C_Integer_Result,
    source: C_Integer_Result,
) {
    destination.source_signature = source.source_signature;
    destination.parsed_demand = source.parsed_demand;
}

C_Profile_Type_Kind :: enum u8 {
    INTEGER;
    FLOAT;
    POINTER;
}

C_Profile_Integer_Role :: enum u8 {
    STANDARD;
    PTRDIFF;
    SIZE;
}

C_Profile_Type_Query :: struct {
    name: string;
    special_kind: C_Integer_Special_Kind;
    kind: C_Profile_Type_Kind;
    optional: bool;
    integer_role: C_Profile_Integer_Role;
}

C_Profile_Value :: struct {
    name: string;
    value: s64;
}

c_profile_value :: (values: [] C_Profile_Value, name: string) -> value: s64, found: bool {
    for values if it.name == name return it.value, true;
    return 0, false;
}

c_profile_required_value :: (
    generation: *Generator_State,
    values: [] C_Profile_Value,
    name: string,
) -> s64 {
    value, found := c_profile_value(values, name);
    if !found report_error(generation, "Bindings_Generator: target profile omitted required fact %.", name);
    return value;
}

c_signed_integer_type_for_rank :: (
    profile: *C_Integer_Profile,
    rank: C_Integer_Rank,
) -> C_Integer_Type {
    if rank == .CHAR return profile.signed_char_type;
    if rank == .SHORT return profile.signed_short_type;
    if rank == .INT return profile.signed_int_type;
    if rank == .LONG return profile.signed_long_type;
    if rank == .LONG_LONG return profile.signed_long_long_type;
    return .{};
}

c_profile_type_queries :: (generation: *Generator_State) -> [..] C_Profile_Type_Query {
    queries: [..] C_Profile_Type_Query;
    queries.allocator = generation.allocator;
    for row: C_Profile_Type_Query.[
        .{name = "__jai_type_bool"},
        .{name = "__jai_type_char"},
        .{name = "__jai_type_schar"},
        .{name = "__jai_type_uchar"},
        .{name = "__jai_type_short"},
        .{name = "__jai_type_ushort"},
        .{name = "__jai_type_int"},
        .{name = "__jai_type_uint"},
        .{name = "__jai_type_long"},
        .{name = "__jai_type_ulong"},
        .{name = "__jai_type_llong"},
        .{name = "__jai_type_ullong"},
        .{name = "__jai_type_wchar", special_kind = .WCHAR},
        .{name = "__jai_type_char8", special_kind = .CHAR8, optional = true},
        .{name = "__jai_type_char16", special_kind = .CHAR16, optional = true},
        .{name = "__jai_type_char32", special_kind = .CHAR32, optional = true},
        .{name = "__jai_type_ptrdiff", integer_role = .PTRDIFF},
        .{name = "__jai_type_size", integer_role = .SIZE},
        .{name = "__jai_type_float", kind = .FLOAT},
        .{name = "__jai_type_double", kind = .FLOAT},
        .{name = "__jai_type_pointer", kind = .POINTER},
    ] {
        array_add(*queries, row);
    }
    return queries;
}

c_profile_source :: (generation: *Generator_State) -> string {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    append(*builder, "#if defined(__cplusplus)\n");
    append(*builder, "typedef bool __jai_type_bool;\n");
    append(*builder,
        "#elif defined(__STDC_VERSION__) && (__STDC_VERSION__ == 199901L || __STDC_VERSION__ == 201112L || __STDC_VERSION__ == 201710L || __STDC_VERSION__ == 202000L || __STDC_VERSION__ == 202311L)\n"
    );
    append(*builder, "typedef _Bool __jai_type_bool;\n");
    append(*builder, "#else\n");
    append(*builder, "typedef unsigned char __jai_type_bool;\n");
    append(*builder, "#endif\n");
    append(*builder, #string PROFILE
typedef char __jai_type_char;
typedef signed char __jai_type_schar;
typedef unsigned char __jai_type_uchar;
typedef short __jai_type_short;
typedef unsigned short __jai_type_ushort;
typedef int __jai_type_int;
typedef unsigned int __jai_type_uint;
typedef long __jai_type_long;
typedef unsigned long __jai_type_ulong;
typedef long long __jai_type_llong;
typedef unsigned long long __jai_type_ullong;
typedef __WCHAR_TYPE__ __jai_type_wchar;
typedef __PTRDIFF_TYPE__ __jai_type_ptrdiff;
typedef __SIZE_TYPE__ __jai_type_size;
typedef float __jai_type_float;
typedef double __jai_type_double;
typedef void *__jai_type_pointer;
#if defined(__CHAR8_TYPE__)
typedef __CHAR8_TYPE__ __jai_type_char8;
#endif
#if defined(__CHAR16_TYPE__)
typedef __CHAR16_TYPE__ __jai_type_char16;
#endif
#if defined(__CHAR32_TYPE__)
typedef __CHAR32_TYPE__ __jai_type_char32;
#endif
enum {
  __jai_profile_char_bits = __CHAR_BIT__,
  __jai_profile_pointer_width = __SIZEOF_POINTER__ * __CHAR_BIT__,
  __jai_profile_pointer_alignment = __alignof__(void *),
  __jai_profile_twos_complement = ((int)~0 == -1),
  __jai_profile_signed_shift = (((int)-1 >> 1) == -1),
  __jai_profile_ascii_compatible = ('A' == 65),
  __jai_profile_unsigned_to_signed_int = ((int)0xffffffffU == -1),
  __jai_profile_unsigned_to_signed_long = ((long)~0UL == -1),
  __jai_profile_unsigned_to_signed_llong = ((long long)~0ULL == -1),
  __jai_profile_narrow_schar = ((signed char)255 == -1),
  __jai_profile_narrow_short = ((short)65535 == -1),
  __jai_profile_narrow_int = ((int)0xffffffffU == -1),
  __jai_profile_narrow_long = ((long)~0UL == -1),
  __jai_profile_narrow_llong = ((long long)~0ULL == -1),
  __jai_profile_float_radix = __FLT_RADIX__,
  __jai_profile_float_eval_method = __FLT_EVAL_METHOD__,
  __jai_profile_float_mantissa = __FLT_MANT_DIG__,
  __jai_profile_double_mantissa = __DBL_MANT_DIG__,
  __jai_profile_float_max_exponent = __FLT_MAX_EXP__,
  __jai_profile_double_max_exponent = __DBL_MAX_EXP__,
  __jai_profile_float_min_exponent = __FLT_MIN_EXP__,
  __jai_profile_double_min_exponent = __DBL_MIN_EXP__,
  __jai_profile_float_has_denorm = __FLT_HAS_DENORM__,
  __jai_profile_double_has_denorm = __DBL_HAS_DENORM__,
  __jai_profile_float_has_infinity = __FLT_HAS_INFINITY__,
  __jai_profile_double_has_infinity = __DBL_HAS_INFINITY__,
  __jai_profile_float_has_quiet_nan = __FLT_HAS_QUIET_NAN__,
  __jai_profile_double_has_quiet_nan = __DBL_HAS_QUIET_NAN__
};
#if defined(__cplusplus)
# if __cplusplus == 199711L
enum { __jai_profile_cxx_epoch = 98 };
# elif __cplusplus == 201103L
enum { __jai_profile_cxx_epoch = 11 };
# elif __cplusplus == 201402L
enum { __jai_profile_cxx_epoch = 14 };
# elif __cplusplus == 201703L
enum { __jai_profile_cxx_epoch = 17 };
# elif __cplusplus == 202002L
enum { __jai_profile_cxx_epoch = 20 };
# elif __cplusplus == 202302L
enum { __jai_profile_cxx_epoch = 23 };
# else
#  error unsupported C++ language epoch for constant preparation
# endif
enum { __jai_profile_utf8_string = (sizeof("\u00e9") == 3) };
#else
# if !defined(__STDC_VERSION__)
enum { __jai_profile_c_epoch = 90 };
# elif __STDC_VERSION__ == 199901L
enum { __jai_profile_c_epoch = 99 };
# elif __STDC_VERSION__ == 201112L
enum { __jai_profile_c_epoch = 11 };
# elif __STDC_VERSION__ == 201710L
enum { __jai_profile_c_epoch = 17 };
# elif __STDC_VERSION__ == 202000L || __STDC_VERSION__ == 202311L
enum { __jai_profile_c_epoch = 23 };
# else
#  error unsupported C language epoch for constant preparation
# endif
# if __STDC_VERSION__ == 199901L || __STDC_VERSION__ == 201112L
enum { __jai_profile_utf8_string = (sizeof("\u00e9") == 3) };
# elif __STDC_VERSION__ == 201710L || __STDC_VERSION__ == 202000L || __STDC_VERSION__ == 202311L
enum { __jai_profile_utf8_string = (sizeof("\u00e9") == 3) };
# else
enum { __jai_profile_utf8_string = 0 };
# endif
#endif
PROFILE
);
    if builder.failed || !generation.success {
        report_error(generation, "Bindings_Generator: could not build the header-free C target profile.");
        return "";
    }
    return operation_builder_string(generation, *builder);
}

C_Profile_Arguments :: struct {
    values: [..] string;
    fp: C_Float_Option_State;
}

c_build_profile_arguments :: (
    generation: *Generator_State,
    arguments: [] string,
) -> C_Profile_Arguments, bool {
    result: C_Profile_Arguments;
    result.values.allocator = generation.allocator;
    result.fp = c_float_options_from_arguments(arguments);
    position: s64;
    while position < arguments.count && generation.success {
        argument := arguments[position];
        if begins_with(argument, "@") {
            report_error(generation, "Bindings_Generator: response-file Clang options cannot be isolated for the target profile.");
            return result, false;
        }
        if argument == "-D" || argument == "-U" || argument == "-include"
            || argument == "-include-pch" || argument == "-imacros"
            || argument == "-I" || argument == "-isystem" || argument == "-iquote"
            || argument == "-idirafter" || argument == "-F" || argument == "-iframework"
            || argument == "-fmodule-map-file" || argument == "-o" || argument == "-MF"
            || argument == "-MT" || argument == "-MQ"
        {
            if position + 1 >= arguments.count {
                report_error(generation, "Bindings_Generator: Clang option % has no operand.", argument);
                return result, false;
            }
            position += 2;
            continue;
        }
        if begins_with(argument, "-D") || begins_with(argument, "-U")
            || begins_with(argument, "-I") || begins_with(argument, "-F")
            || begins_with(argument, "-include=") || begins_with(argument, "-imacros=")
            || begins_with(argument, "-fmodule-map-file=")
        {
            position += 1;
            continue;
        }
        if begins_with(argument, "-Xclang") || begins_with(argument, "-fplugin")
            || begins_with(argument, "-load")
        {
            report_error(generation, "Bindings_Generator: Clang option % cannot be reproduced by the isolated target profile.", argument);
            return result, false;
        }
        if argument == "-x" || argument == "-target" || argument == "--target"
            || argument == "-arch" || argument == "-mabi" || argument == "-isysroot"
            || argument == "--sysroot"
        {
            if position + 1 >= arguments.count {
                report_error(generation, "Bindings_Generator: semantic Clang option % has no operand.", argument);
                return result, false;
            }
            array_add(*result.values, argument);
            array_add(*result.values, arguments[position + 1]);
            position += 2;
            continue;
        }
        if begins_with(argument, "-std=") || begins_with(argument, "--target=")
            || begins_with(argument, "-target=") || begins_with(argument, "-march=")
            || begins_with(argument, "-mcpu=") || begins_with(argument, "-mabi=")
            || begins_with(argument, "-mtune=") || begins_with(argument, "-resource-dir=")
            || begins_with(argument, "-isysroot") || begins_with(argument, "--sysroot=") || begins_with(argument, "--gcc-toolchain=")
        {
            array_add(*result.values, argument);
            position += 1;
            continue;
        }
        if begins_with(argument, "-I") || begins_with(argument, "-isystem")
            || begins_with(argument, "-iquote") || begins_with(argument, "-idirafter")
            || begins_with(argument, "-F") || begins_with(argument, "-iframework")
        {
            position += 1;
            continue;
        }
        if begins_with(argument, "-W") || begins_with(argument, "-O")
            || begins_with(argument, "-g") || argument == "-fparse-all-comments"
            || begins_with(argument, "-fdiagnostics-") || begins_with(argument, "-fcolor-diagnostics")
            || begins_with(argument, "-fmessage-length=") || begins_with(argument, "-ferror-limit=")
            || argument == "-nostdinc" || argument == "-nostdlibinc"
            || argument == "-fsyntax-only" || argument == "-c"
        {
            position += 1;
            continue;
        }
        if begins_with(argument, "-m") || begins_with(argument, "-f")
            || argument == "-pthread" || begins_with(argument, "-stdlib=")
        {
            array_add(*result.values, argument);
            position += 1;
            continue;
        }
        if begins_with(argument, "-") {
            report_error(generation, "Bindings_Generator: unclassified Clang option % prevents an exact target profile.", argument);
            return result, false;
        }
        report_error(generation, "Bindings_Generator: positional Clang input % cannot be replayed in the header-free target profile.", argument);
        return result, false;
    }
    return result, generation.success;
}

c_profile_diagnostics :: (
    generation: *Generator_State,
    unit: CXTranslationUnit,
) -> bool {
    failed := false;
    for i: 0..cast(s64) clang_getNumDiagnostics(unit) - 1 {
        diagnostic := clang_getDiagnostic(unit, cast(u32) i);
        severity := clang_getDiagnosticSeverity(diagnostic);
        message := take_operation_string(generation,
            clang_formatDiagnostic(diagnostic, clang_defaultDiagnosticDisplayOptions()));
        clang_disposeDiagnostic(diagnostic);
        if !generation.success return false;
        if severity == .Error || severity == .Fatal {
            if !failed report_error(generation, "Bindings_Generator: target profile source was rejected: %", message);
            failed = true;
        }
    }
    return !failed && generation.success;
}

c_profile_epoch :: (generation: *Generator_State, values: [] C_Profile_Value, is_cxx: bool) -> u16, bool {
    if is_cxx {
        value, found := c_profile_value(values, "__jai_profile_cxx_epoch");
        if !found {
            report_error(generation, "Bindings_Generator: profile TU omitted the selected C++ language epoch.");
            return 0, false;
        }
        if value != 98 && value != 11 && value != 14 && value != 17 && value != 20 && value != 23 {
            report_error(generation, "Bindings_Generator: selected C++ language epoch % is not admitted.", value);
            return 0, false;
        }
        return cast(u16) value, true;
    }
    value, found := c_profile_value(values, "__jai_profile_c_epoch");
    if !found {
        report_error(generation, "Bindings_Generator: profile TU omitted the selected C language epoch.");
        return 0, false;
    }
    if value != 90 && value != 99 && value != 11 && value != 17 && value != 23 {
        report_error(generation, "Bindings_Generator: selected C language epoch % is not admitted.", value);
        return 0, false;
    }
    return cast(u16) value, true;
}

init_c_integer_profile :: (generation: *Generator_State, arguments: [] string) -> bool {
    if !generation.success || !generation.index return false;
    profile_arguments, options_ok := c_build_profile_arguments(generation, arguments);
    defer array_free(profile_arguments.values);
    if !options_ok return false;

    source := c_profile_source(generation);
    if !generation.success return false;
    extension := ifx generation.parse.cxx_input then "cpp" else "c";
    filename := format_operation_string(generation, "__Bindings_Generator_target_profile.%", extension);
    filename_c := operation_c_string(generation, filename);
    contents_c := operation_c_string(generation, source);
    if !generation.success return false;
    unsaved: CXUnsavedFile;
    unsaved.Filename = filename_c;
    unsaved.Contents = contents_c;
    if !set_unsaved_length(generation, *unsaved, source.count) return false;
    c_arguments: [..] *u8;
    c_arguments.allocator = generation.allocator;
    defer array_free(c_arguments);
    for profile_arguments.values
        array_add(*c_arguments, operation_c_string(generation, it));
    if !generation.success return false;
    profile_unit := clang_parseTranslationUnit(
        generation.index,
        filename_c,
        c_arguments.data,
        cast(s32) c_arguments.count,
        *unsaved,
        1,
        cast(u32) (CX_Translation_Unit_Options.DETAILED_PREPROCESSING_RECORD | .SKIP_FUNCTION_BODIES),
    );
    if !profile_unit {
        report_error(generation, "Bindings_Generator: libclang could not parse the header-free target profile.");
        return false;
    }
    defer clang_disposeTranslationUnit(profile_unit);
    if !c_profile_diagnostics(generation, profile_unit) return false;
    if !visit_parsed_sources(generation, profile_unit, unsaved.Filename) return false;

    queries: [..] C_Profile_Type_Query;
    defer array_free(queries);
    queries = c_profile_type_queries(generation);
    if !generation.success return false;
    values: [..] C_Profile_Value;
    values.allocator = generation.allocator;
    defer array_free(values);
    float_profile: C_Float_Profile;

    root := clang_getTranslationUnitCursor(profile_unit);
    profile_cursors := children_of(generation, root);
    for cursor: profile_cursors {
        if !generation.success return false;
        kind := clang_getCursorKind(cursor);
        if kind == .EnumDecl {
            for member: children_of(generation, cursor) {
                if clang_getCursorKind(member) != .EnumConstantDecl continue;
                name := cursor_spelling(generation, member);
                if !generation.success return false;
                array_add(*values, .{name, clang_getEnumConstantDeclValue(member)});
            }
        }
    }
    for cursor: profile_cursors {
        if !generation.success return false;
        if clang_getCursorKind(cursor) == .TypedefDecl {
            name := cursor_spelling(generation, cursor);
            if !generation.success return false;
            query := cast(*C_Profile_Type_Query) null;
            for *queries if it.name == name { query = it; break; }
            if !query continue;
            underlying := clang_getCanonicalType(clang_getTypedefDeclUnderlyingType(cursor));
            if query.kind == .FLOAT {
                if name == "__jai_type_float" float_profile.float_size = cast(u8) clang_Type_getSizeOf(underlying);
                else float_profile.double_size = cast(u8) clang_Type_getSizeOf(underlying);
                continue;
            }
            if query.kind == .POINTER {
                generation.c_integer_profile.pointer_width = cast(u8) (clang_Type_getSizeOf(underlying) * 8);
                generation.c_integer_profile.pointer_alignment = cast(u8) clang_Type_getAlignOf(underlying);
                continue;
            }
            size := clang_Type_getSizeOf(underlying);
            if size <= 0 || size > 8 {
                if query.optional continue;
                report_error(generation, "Bindings_Generator: target C type % has unsupported size %.", name, size);
                return false;
            }
            // These typedefs name the target's actual primitive spellings, even
            // when the public C++ types (e.g. wchar_t) are distinct builtins.
            value, valid := c_primitive_integer_type(underlying, size);
            if !valid {
                report_error(generation, "Bindings_Generator: target C type % has no integer representation.", name);
                return false;
            }
            value.special_kind = query.special_kind;
            if query.integer_role == .PTRDIFF {
                if !value.is_signed {
                    report_error(generation, "Bindings_Generator: target ptrdiff_t is not a signed integer type.");
                    return false;
                }
                generation.c_integer_profile.ptrdiff_type = value;
            } else if query.integer_role == .SIZE {
                if value.is_signed || value.rank == .BOOL {
                    report_error(generation, "Bindings_Generator: target size_t is not an unsigned integer type.");
                    return false;
                }
                signed_type := c_signed_integer_type_for_rank(
                    *generation.c_integer_profile, value.rank,
                );
                if !signed_type.width || signed_type.width != value.width {
                    report_error(generation, "Bindings_Generator: target size_t has no corresponding signed integer type.");
                    return false;
                }
                generation.c_integer_profile.size_type = value;
                generation.c_integer_profile.signed_size_type = signed_type;
            }
            // C90 models C's boolean conversion using unsigned-char storage.
            if name == "__jai_type_bool" value.rank = .BOOL;
            if query.kind == .INTEGER {
                if name == "__jai_type_bool" generation.c_integer_profile.bool_type = value;
                else if name == "__jai_type_char" generation.c_integer_profile.char_type = value;
                else if name == "__jai_type_schar" generation.c_integer_profile.signed_char_type = value;
                else if name == "__jai_type_uchar" generation.c_integer_profile.unsigned_char_type = value;
                else if name == "__jai_type_short" generation.c_integer_profile.signed_short_type = value;
                else if name == "__jai_type_ushort" generation.c_integer_profile.unsigned_short_type = value;
                else if name == "__jai_type_int" generation.c_integer_profile.signed_int_type = value;
                else if name == "__jai_type_uint" generation.c_integer_profile.unsigned_int_type = value;
                else if name == "__jai_type_long" generation.c_integer_profile.signed_long_type = value;
                else if name == "__jai_type_ulong" generation.c_integer_profile.unsigned_long_type = value;
                else if name == "__jai_type_llong" generation.c_integer_profile.signed_long_long_type = value;
                else if name == "__jai_type_ullong" generation.c_integer_profile.unsigned_long_long_type = value;
                else if name == "__jai_type_wchar" generation.c_integer_profile.wchar_type = value;
                else if name == "__jai_type_char8" {
                    generation.c_integer_profile.char8_type = value;
                    generation.c_integer_profile.has_char8_type = true;
                } else if name == "__jai_type_char16" {
                    generation.c_integer_profile.char16_type = value;
                    generation.c_integer_profile.has_char16_type = true;
                } else if name == "__jai_type_char32" {
                    generation.c_integer_profile.char32_type = value;
                    generation.c_integer_profile.has_char32_type = true;
                }
            }
        }
    }
    if !generation.success return false;
    if generation.parse.cxx_input {
        epoch, ok := c_profile_epoch(generation, values, true);
        if !ok return false;
        generation.c_integer_profile.cxx_epoch = epoch;
    } else {
        epoch, ok := c_profile_epoch(generation, values, false);
        if !ok return false;
        generation.c_integer_profile.c_epoch = epoch;
    }
    if generation.c_integer_profile.cxx_epoch == 0
        && generation.c_integer_profile.c_epoch == 0
    {
        report_error(generation, "Bindings_Generator: target profile did not select a C or C++ language epoch.");
        return false;
    }
    generation.c_integer_profile.is_cxx = generation.parse.cxx_input;
    char_bits := c_profile_required_value(generation, values, "__jai_profile_char_bits");
    pointer_width := c_profile_required_value(generation, values, "__jai_profile_pointer_width");
    pointer_alignment := c_profile_required_value(generation, values, "__jai_profile_pointer_alignment");
    twos_complement := c_profile_required_value(generation, values, "__jai_profile_twos_complement");
    signed_shift := c_profile_required_value(generation, values, "__jai_profile_signed_shift");
    if !generation.success return false;
    if char_bits != 8 || twos_complement == 0 || (pointer_width != 32 && pointer_width != 64)
        || pointer_alignment <= 0 || pointer_alignment > 64
    {
        report_error(generation, "Bindings_Generator: target C representation is outside the admitted 8-bit/two's-complement/32-or-64-bit model.");
        return false;
    }
    generation.c_integer_profile.char_bits = cast(u8) char_bits;
    generation.c_integer_profile.pointer_width = cast(u8) pointer_width;
    generation.c_integer_profile.pointer_alignment = cast(u8) pointer_alignment;
    generation.c_integer_profile.signed_right_shift_is_arithmetic = signed_shift != 0;
    generation.c_integer_profile.unsigned_to_signed_is_modulo =
        c_profile_required_value(generation, values, "__jai_profile_unsigned_to_signed_int") != 0
        && c_profile_required_value(generation, values, "__jai_profile_unsigned_to_signed_long") != 0
        && c_profile_required_value(generation, values, "__jai_profile_unsigned_to_signed_llong") != 0;
    generation.c_integer_profile.signed_conversion_is_modulo =
        c_profile_required_value(generation, values, "__jai_profile_narrow_schar") != 0
        && c_profile_required_value(generation, values, "__jai_profile_narrow_short") != 0
        && c_profile_required_value(generation, values, "__jai_profile_narrow_int") != 0
        && c_profile_required_value(generation, values, "__jai_profile_narrow_long") != 0
        && c_profile_required_value(generation, values, "__jai_profile_narrow_llong") != 0;
    options := c_float_options_from_arguments(arguments);
    float_profile.radix = cast(u8) c_profile_required_value(generation, values, "__jai_profile_float_radix");
    float_profile.float_mantissa_digits = cast(u8) c_profile_required_value(generation, values, "__jai_profile_float_mantissa");
    float_profile.double_mantissa_digits = cast(u8) c_profile_required_value(generation, values, "__jai_profile_double_mantissa");
    float_profile.float_max_exponent = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_max_exponent");
    float_profile.double_max_exponent = cast(s32) c_profile_required_value(generation, values, "__jai_profile_double_max_exponent");
    float_profile.float_min_exponent = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_min_exponent");
    float_profile.double_min_exponent = cast(s32) c_profile_required_value(generation, values, "__jai_profile_double_min_exponent");
    float_profile.float_has_denorm = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_has_denorm");
    float_profile.double_has_denorm = cast(s32) c_profile_required_value(generation, values, "__jai_profile_double_has_denorm");
    float_profile.float_has_infinity = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_has_infinity");
    float_profile.double_has_infinity = cast(s32) c_profile_required_value(generation, values, "__jai_profile_double_has_infinity");
    float_profile.float_has_quiet_nan = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_has_quiet_nan");
    float_profile.double_has_quiet_nan = cast(s32) c_profile_required_value(generation, values, "__jai_profile_double_has_quiet_nan");
    float_profile.float_eval_method = cast(s32) c_profile_required_value(generation, values, "__jai_profile_float_eval_method");
    float_profile.fast_math = options.fast_math;
    float_profile.finite_math_only = options.finite_math_only;
    float_profile.default_rounding_rn = !options.rounding_math && !options.unsupported_fp_model;
    float_profile.gradual_underflow = !options.flush_subnormals;
    float_profile.execution_charset_utf8 = options.execution_charset_utf8
        && c_profile_required_value(generation, values, "__jai_profile_ascii_compatible") != 0
        && c_profile_required_value(generation, values, "__jai_profile_utf8_string") != 0;
    if !generation.success return false;
    float_profile.binary32 = float_profile.radix == 2 && float_profile.float_size == 4
        && float_profile.float_mantissa_digits == 24 && float_profile.float_max_exponent == 128
        && float_profile.float_min_exponent == -125 && float_profile.float_has_denorm == 1
        && float_profile.float_has_infinity == 1 && float_profile.float_has_quiet_nan == 1;
    float_profile.binary64 = float_profile.radix == 2 && float_profile.double_size == 8
        && float_profile.double_mantissa_digits == 53 && float_profile.double_max_exponent == 1024
        && float_profile.double_min_exponent == -1021 && float_profile.double_has_denorm == 1
        && float_profile.double_has_infinity == 1 && float_profile.double_has_quiet_nan == 1;
    float_profile.float_operations_supported = float_profile.float_eval_method == 0
        && float_profile.default_rounding_rn && float_profile.gradual_underflow
        && !float_profile.fast_math && !float_profile.finite_math_only
        && !options.no_nans && !options.no_infinities && !options.no_signed_zeros
        && !options.trapping_math && !options.excess_precision && !options.fast_contraction
        && !options.approximate_functions && !options.unsafe_math && !options.associative_math
        && !options.reciprocal_math && !options.unsupported_fp_model;
    generation.c_float_profile = float_profile;
    if !generation.c_integer_profile.signed_int_type.width
        || !generation.c_integer_profile.unsigned_int_type.width
        || !generation.c_integer_profile.signed_long_type.width
        || !generation.c_integer_profile.unsigned_long_type.width
        || !generation.c_integer_profile.signed_long_long_type.width
        || !generation.c_integer_profile.unsigned_long_long_type.width
    {
        report_error(generation, "Bindings_Generator: target profile omitted a required standard integer type.");
        return false;
    }
    for type: C_Integer_Type.[
        generation.c_integer_profile.bool_type,
        generation.c_integer_profile.char_type,
        generation.c_integer_profile.signed_char_type,
        generation.c_integer_profile.unsigned_char_type,
        generation.c_integer_profile.signed_short_type,
        generation.c_integer_profile.unsigned_short_type,
        generation.c_integer_profile.signed_int_type,
        generation.c_integer_profile.unsigned_int_type,
        generation.c_integer_profile.signed_long_type,
        generation.c_integer_profile.unsigned_long_type,
        generation.c_integer_profile.signed_long_long_type,
        generation.c_integer_profile.unsigned_long_long_type,
        generation.c_integer_profile.size_type,
        generation.c_integer_profile.signed_size_type,
        generation.c_integer_profile.wchar_type,
        generation.c_integer_profile.ptrdiff_type,
    ] {
        if !c_integer_width_is_admitted(type.width) {
            report_error(generation, "Bindings_Generator: target integer type width % is outside the admitted 8/16/32/64-bit model.", type.width);
            return false;
        }
    }
    if generation.c_integer_profile.has_char8_type
        && !c_integer_width_is_admitted(generation.c_integer_profile.char8_type.width)
        || generation.c_integer_profile.has_char16_type
            && !c_integer_width_is_admitted(generation.c_integer_profile.char16_type.width)
        || generation.c_integer_profile.has_char32_type
            && !c_integer_width_is_admitted(generation.c_integer_profile.char32_type.width)
    {
        report_error(generation, "Bindings_Generator: target character integer width is outside the admitted model.");
        return false;
    }
    if generation.c_integer_profile.bool_type.rank != .BOOL
        || generation.c_integer_profile.signed_char_type.width != generation.c_integer_profile.unsigned_char_type.width
        || generation.c_integer_profile.signed_short_type.width != generation.c_integer_profile.unsigned_short_type.width
        || generation.c_integer_profile.signed_int_type.width != generation.c_integer_profile.unsigned_int_type.width
        || generation.c_integer_profile.signed_long_type.width != generation.c_integer_profile.unsigned_long_type.width
        || generation.c_integer_profile.signed_long_long_type.width != generation.c_integer_profile.unsigned_long_long_type.width
        || generation.c_integer_profile.signed_char_type.rank != .CHAR
        || generation.c_integer_profile.unsigned_char_type.rank != .CHAR
        || generation.c_integer_profile.signed_short_type.rank != .SHORT
        || generation.c_integer_profile.unsigned_short_type.rank != .SHORT
        || generation.c_integer_profile.signed_int_type.rank != .INT
        || generation.c_integer_profile.unsigned_int_type.rank != .INT
        || generation.c_integer_profile.signed_long_type.rank != .LONG
        || generation.c_integer_profile.unsigned_long_type.rank != .LONG
        || generation.c_integer_profile.signed_long_long_type.rank != .LONG_LONG
        || generation.c_integer_profile.unsigned_long_long_type.rank != .LONG_LONG
        || generation.c_integer_profile.size_type.is_signed
        || !generation.c_integer_profile.size_type.rank_known
        || !generation.c_integer_profile.signed_size_type.is_signed
        || generation.c_integer_profile.size_type.width != generation.c_integer_profile.signed_size_type.width
        || generation.c_integer_profile.size_type.rank != generation.c_integer_profile.signed_size_type.rank
        || !generation.c_integer_profile.ptrdiff_type.is_signed
        || !generation.c_integer_profile.ptrdiff_type.rank_known
        || generation.c_integer_profile.char_type.width > generation.c_integer_profile.signed_short_type.width
        || generation.c_integer_profile.signed_short_type.width > generation.c_integer_profile.signed_int_type.width
        || generation.c_integer_profile.signed_int_type.width > generation.c_integer_profile.signed_long_type.width
        || generation.c_integer_profile.signed_long_type.width > generation.c_integer_profile.signed_long_long_type.width
    {
        report_error(generation, "Bindings_Generator: target integer type ranks, signedness, or widths violate the admitted C model.");
        return false;
    }
    return generation.success;
}

c_integer_width_is_admitted :: (width: u8) -> bool {
    return width == 8 || width == 16 || width == 32 || width == 64;
}

c_integer_type_from_cx :: (generation: *Generator_State, source: CXType, bindings: *Current_Bindings = null) -> C_Integer_Type, bool {
    if !generation.success return .{}, false;
    // A fixed C enum can expose the typedef or __typeof__ spelling on both
    // the backing type and each enumerator. Decode the member's own type:
    // ordinary C enumerators need not have the enum's backing type.
    if source.kind == .Typedef || source.kind == .Elaborated || source.kind == .Unexposed
        source = clang_getCanonicalType(source);
    if source.kind == .Char16 {
        char16 := generation.c_integer_profile.char16_type;
        if !generation.c_integer_profile.has_char16_type
            || char16.width != clang_Type_getSizeOf(source) * 8
        {
            return .{}, false;
        }
        return char16, true;
    }
    if source.kind == .Char32 {
        char32 := generation.c_integer_profile.char32_type;
        if !generation.c_integer_profile.has_char32_type
            || char32.width != clang_Type_getSizeOf(source) * 8
        {
            return .{}, false;
        }
        return char32, true;
    }
    if source.kind == .WChar {
        wchar := generation.c_integer_profile.wchar_type;
        if wchar.width != clang_Type_getSizeOf(source) * 8 return .{}, false;
        return wchar, true;
    }
    enum_cursor: CXCursor;
    if source.kind == .Enum {
        enum_cursor = clang_getTypeDeclaration(source);
        // A fixed C++ enum can spell its underlying integer through a typedef.
        source = clang_getCanonicalType(clang_getEnumDeclIntegerType(enum_cursor));
    }
    result, valid := c_primitive_integer_type(source, clang_Type_getSizeOf(source));
    if !valid return .{}, false;
    if enum_cursor.kind == .EnumDecl {
        usr := cursor_usr(generation, enum_cursor);
        owner := cast(*Declaration) map_find(*generation.parse.by_usr, usr);
        if owner && owner.kind == .ENUM result.enum_owner = cast(*Enum) owner;
        if !generation.success return .{}, false;
        result.enum_scoped = clang_EnumDecl_isScoped(enum_cursor) != 0;
        result.enum_fixed = result.enum_scoped || c_enum_has_fixed_underlying_type(generation, enum_cursor, result.enum_owner);
        set_enum_promotion_type(generation, *result, bindings);
        if !generation.success return .{}, false;
    }
    return result, true;
}

// Decode a canonical primitive without depending on an initialized target profile.
c_primitive_integer_type :: (source: CXType, width_bytes: s64) -> C_Integer_Type, bool {
    if width_bytes <= 0 || width_bytes > 8 {
        return .{}, false;
    }
    rank: C_Integer_Rank;
    is_signed := false;
    if source.kind == .Bool rank = .BOOL;
    else if source.kind == .Char_S || source.kind == .Char_U || source.kind == .SChar || source.kind == .UChar rank = .CHAR;
    else if source.kind == .Short || source.kind == .UShort rank = .SHORT;
    else if source.kind == .Int || source.kind == .UInt rank = .INT;
    else if source.kind == .Long || source.kind == .ULong rank = .LONG;
    else if source.kind == .LongLong || source.kind == .ULongLong rank = .LONG_LONG;
    else return .{}, false;
    if source.kind == .Char_S || source.kind == .SChar
        || source.kind == .Short || source.kind == .Int || source.kind == .Long || source.kind == .LongLong
    {
        is_signed = true;
    }
    result: C_Integer_Type;
    result.rank = rank;
    result.rank_known = true;
    result.width = cast(u8) (width_bytes * 8);
    result.is_signed = is_signed;
    return result, true;
}

c_enum_has_fixed_underlying_type :: (generation: *Generator_State, cursor: CXCursor, owner: *Enum) -> bool {
    // Fixedness is source syntax, independent of edits to the graph. Only
    // share it for the same declaration cursor, not other redeclarations.
    info := info_of(generation, cast(*Declaration) owner);
    if !info || !info.has_source_type || clang_equalCursors(cursor, clang_getTypeDeclaration(info.source_type)) == 0
        return c_enum_scan_fixed_underlying_type(generation, cursor);
    if !info.enum_fixed_known {
        info.enum_fixed = c_enum_scan_fixed_underlying_type(generation, cursor);
        info.enum_fixed_known = generation.success;
    }
    return info.enum_fixed;
}

c_enum_scan_fixed_underlying_type :: (generation: *Generator_State, cursor: CXCursor) -> bool {
    if !generation.success return false;
    tokens: *CXToken;
    count: u32;
    clang_tokenize(generation.parse.unit, clang_getCursorExtent(cursor), *tokens, *count);
    defer clang_disposeTokens(generation.parse.unit, tokens, count);
    for i: 0..cast(s64) count - 1 {
        token := tokens[i];
        spelling := take_operation_string(generation, clang_getTokenSpelling(generation.parse.unit, token));
        if !generation.success return false;
        if spelling == "{" return false;
        if spelling == ":" return true;
    }
    return false;
}

set_enum_promotion_type :: (generation: *Generator_State, type: *C_Integer_Type, bindings: *Current_Bindings = null) {
    if !generation.success || !type.enum_owner return;
    promote_to_int := false;
    width := generation.c_integer_profile.signed_int_type.width;
    if generation.parse.cxx_input {
        if !type.enum_fixed {
            range := c_enum_range(generation, type.enum_owner, bindings);
            promote_to_int = range.negative_width <= width && range.positive_bits < width;
        }
    } else {
        below_int := ifx type.rank_known then type.rank < .INT else type.width < width;
        promote_to_int = below_int && (type.is_signed || type.width < width);
    }
    if promote_to_int {
        type.enum_promotion_rank = .INT;
        type.enum_promotion_width = width;
        type.enum_promotion_signed = true;
    } else {
        type.enum_promotion_rank = type.rank;
        type.enum_promotion_width = type.width;
        type.enum_promotion_signed = type.is_signed;
    }
    type.has_enum_promotion = true;
}

c_integer_mask :: (width: u8) -> u64 {
    if width >= 64 return ~cast(u64) 0;
    return (cast(u64) 1 << width) - 1;
}

c_integer_normalize :: (value: C_Integer_Value) -> C_Integer_Value {
    value.bits &= c_integer_mask(value.type.width);
    return value;
}

c_integer_signed_value :: (value: C_Integer_Value) -> s64 {
    bits := value.bits & c_integer_mask(value.type.width);
    if !value.type.is_signed return cast,no_check(s64) bits;
    if value.type.width == 64 return cast,no_check(s64) bits;
    sign := cast(u64) 1 << (value.type.width - 1);
    if bits & sign bits |= ~c_integer_mask(value.type.width);
    return cast,no_check(s64) bits;
}

c_integer_fits :: (magnitude: u64, type: C_Integer_Type) -> bool {
    if !type.width || type.width > 64 return false;
    if !type.is_signed return magnitude <= c_integer_mask(type.width);
    max := ifx type.width == 64 then cast(u64) S64_MAX else (cast(u64) 1 << (type.width - 1)) - 1;
    return magnitude <= max;
}

c_integer_bit_width :: (value: u64) -> u8 {
    width: u8;
    while value {
        width += 1;
        value >>= 1;
    }
    return width;
}

// A binding view fixes membership across lookups, but not across visitor
// edits. Keep the two widths with that view, never on a source declaration.
C_Enum_Range :: struct {
    negative_width: u8; // Including sign; zero if no negative values.
    positive_bits: u8;
    missing_value: bool;
    computed: bool;
}

c_enum_range :: (generation: *Generator_State, enum_owner: *Enum, bindings: *Current_Bindings) -> C_Enum_Range {
    row: *Current_Binding_Row;
    while bindings {
        row = cast(*Current_Binding_Row) map_find(*bindings.by_declaration, enum_owner);
        if row break;
        bindings = bindings.globals;
    }
    if row && row.enum_range.computed return row.enum_range;
    range: C_Enum_Range;
    minimum: s64;
    maximum: u64;
    for enum_owner.enumerates {
        info := info_of(generation, it);
        if !info || !info.has_enum_constant {
            // Promotion skips missing members; checked conversions reject them.
            range.missing_value = true;
            continue;
        }
        member := info.enum_constant;
        if member.type.is_signed {
            signed := c_integer_signed_value(member);
            if signed < 0 minimum = min(minimum, signed);
            else maximum = max(maximum, cast(u64) signed);
        } else maximum = max(maximum, member.bits);
    }
    if minimum < 0 range.negative_width = c_integer_bit_width(cast(u64) (-(minimum + 1))) + 1;
    range.positive_bits = c_integer_bit_width(maximum);
    range.computed = true;
    if row row.enum_range = range;
    return range;
}

c_integer_enum_value_in_range :: (
    generation: *Generator_State,
    enum_owner: *Enum,
    value: C_Integer_Value,
    bindings: *Current_Bindings,
) -> bool {
    if !enum_owner return true;
    range := c_enum_range(generation, enum_owner, bindings);
    if range.missing_value {
        report_error(generation, "Bindings_Generator: C++ enum % has no retained enumerator value.", enum_owner.name);
        return false;
    }
    if !range.negative_width {
        // Unfixed C++ enum values are the whole minimal-width unsigned range,
        // not just the set of named enumerators.
        maximum := c_integer_mask(max(range.positive_bits, cast(u8) 1));
        if value.type.is_signed {
            signed := c_integer_signed_value(value);
            return signed >= 0 && cast(u64) signed <= maximum;
        }
        return value.bits <= maximum;
    }

    width := max(range.negative_width, range.positive_bits + 1);
    if width > 64 return false;
    minimum := ifx width == 64 then S64_MIN else -(cast(s64) 1 << (width - 1));
    maximum := ifx width == 64 then S64_MAX else (cast(s64) 1 << (width - 1)) - 1;
    if value.type.is_signed {
        signed := c_integer_signed_value(value);
        return signed >= minimum && signed <= maximum;
    }
    return value.bits <= cast(u64) maximum;
}

c_integer_signed_fits :: (value: s64, type: C_Integer_Type) -> bool {
    if !type.is_signed || !type.width || type.width > 64 return false;
    if type.width == 64 return true;
    minimum := -(cast(s64) 1 << (type.width - 1));
    maximum := (cast(s64) 1 << (type.width - 1)) - 1;
    return value >= minimum && value <= maximum;
}

c_integer_type_name :: (type: C_Integer_Type) -> string {
    if type.rank == .BOOL return "bool";
    if type.is_signed {
        if type.width == 8 return "s8";
        if type.width == 16 return "s16";
        if type.width == 32 return "s32";
        if type.width == 64 return "s64";
    } else {
        if type.width == 8 return "u8";
        if type.width == 16 return "u16";
        if type.width == 32 return "u32";
        if type.width == 64 return "u64";
    }
    return "";
}

c_integer_signed_jai_value :: (generation: *Generator_State, value: s64) -> string {
    if value == S64_MIN return "(-9223372036854775807 - 1)";
    return format_operation_string(
        generation, "%", formatInt(value, base = 10, digits_per_comma = 0),
    );
}

c_integer_jai_expression :: (
    generation: *Generator_State,
    value: C_Integer_Value,
    bindings: *Current_Bindings = null,
) -> string {
    if !generation.success return "";
    value = c_integer_normalize(value);
    if value.type.rank == .BOOL return ifx value.bits != 0 then "true" else "false";
    target := c_integer_type_name(value.type);
    nominal_owner := value.type.type_owner;
    if !nominal_owner nominal_owner = cast(*Declaration) value.type.enum_owner;
    if !target && !nominal_owner return "";
    number: string;
    if value.type.is_signed number = c_integer_signed_jai_value(generation, c_integer_signed_value(value));
    else number = format_operation_string(
        generation, "0x%", formatInt(value.bits, base = 16, digits_per_comma = 0),
    );
    if !generation.success return "";
    if nominal_owner {
        owner_name := ifx bindings then "" else nominal_owner.output_name;
        if bindings {
            current := current_bindings_lookup_owner(bindings, nominal_owner);
            if current.status == .ALLOCATION_FAILED {
                report_error(generation, current.cause);
                return "";
            }
            if current.status != .FOUND {
                report_error(generation, "Bindings_Generator: selected C type % has no current emitted owner.", nominal_owner.name);
                return "";
            }
            owner_name = current.declaration.output_name;
        }
        if !owner_name return "";
        return format_operation_string(generation, "cast(%) %", owner_name, number);
    }
    if !target return "";
    return format_operation_string(generation, "cast(%) %", target, number);
}

c_pointer_jai_expression :: (
    generation: *Generator_State,
    value: C_Integer_Result,
    bindings: *Current_Bindings = null,
) -> string {
    if !generation.success || !value.is_pointer {
        return "";
    }
    if !value.pointer_type return ifx value.pointer_is_null then "null" else "";
    if !value.pointer_type.pointer_to return "";
    if value.pointer_type.size <= 0 || value.pointer_type.size * 8 != generation.c_integer_profile.pointer_width
        || !value.pointer_type.alignment
    {
        return "";
    }
    owner := value.pointer_type_owner;
    name := ifx owner then owner.output_name else value.pointer_rendered_name;
    if bindings && owner {
        current := current_bindings_lookup_owner(bindings, owner);
        if current.status == .ALLOCATION_FAILED {
            report_error(generation, current.cause);
            return "";
        }
        if current.status != .FOUND return "";
        name = current.declaration.output_name;
    }
    if owner && !name return "";
    if !name name = get_type_name(value.pointer_type);
    if value.is_address {
        if value.address_declaration {
            address_owner := value.address_declaration;
            if bindings {
                current := current_bindings_lookup_owner(bindings, address_owner);
                if current.status == .ALLOCATION_FAILED {
                    report_error(generation, current.cause);
                    return "";
                }
                if current.status != .FOUND return "";
                address_owner = current.declaration;
            }
            address_name := address_owner.output_name;
            if !address_name return "";
            address_expression := ifx value.address_is_function
                then address_name
                else format_operation_string(generation, "*%", address_name);
            if value.address_displacement {
                if value.address_is_function || !value.pointer_type.pointer_to
                    || value.pointer_type.pointer_to.size <= 0
                {
                    return "";
                }
                address_expression = format_operation_string(
                    generation,
                    "(cast(*u8) % + %)",
                    address_expression,
                    value.address_displacement,
                );
            }
            if !generation.success || !address_expression return "";
            if value.address_is_function && !owner return address_expression;
            return format_operation_string(generation, "cast(%) %", name, address_expression);
        }
        if value.address_bits {
            raw := format_operation_string(
                generation, "0x%", formatInt(value.address_bits, base = 16, digits_per_comma = 0),
            );
            return format_operation_string(generation, "cast(%) %", name, raw);
        }
        return format_operation_string(generation, "cast(%) 0", name);
    }
    if value.is_string {
        text := c_jai_string_literal_expression(generation, value.string_value);
        if !generation.success || !text return "";
        return format_operation_string(generation, "cast(%) %", name, text);
    }
    return format_operation_string(generation, "cast(%) 0", name);
}

c_source_value_jai_expression :: (
    generation: *Generator_State,
    value: C_Integer_Result,
    source_demand: *C_Parsed_Demand,
    bindings: *Current_Bindings,
    enum_member := false,
) -> string {
    if value.status != .VALUE return "";
    if value.is_float
        return c_float_jai_expression(
            generation, value.float_width, value.float_bits, value.float_type_owner, bindings,
        );
    if value.is_string return c_jai_string_literal_expression(generation, value.string_value);
    if value.is_pointer return c_pointer_jai_expression(generation, value, bindings);
    if value.value.type.rank == .BOOL
        return ifx value.value.bits != 0 then "true" else "false";
    if source_demand && source_demand.root_is_character {
        return c_typed_character_jai_expression(generation, value.value);
    }
    integer := value.value;
    if enum_member {
        integer.type.enum_owner = null;
        integer.type.enum_scoped = false;
        integer.type.enum_fixed = false;
        integer.type.has_enum_promotion = false;
        integer.type.type_owner = null;
    }
    return c_integer_jai_expression(generation, integer, bindings);
}

c_character_jai_expression :: (generation: *Generator_State, value: u8) -> string {
    if value >= 32 && value < 127 && value != #char "\\" && value != #char "\"" {
        builder: String_Builder;
        builder.allocator = generation.allocator;
        defer free_buffers(*builder);
        character: string;
        character.data = *value;
        character.count = 1;
        append(*builder, "#char \"");
        append(*builder, character);
        append(*builder, "\"");
        return operation_builder_string(generation, *builder);
    }
    escaped: string;
    if value == 0 escaped = "\\0";
    else if value == 7 escaped = "\\a";
    else if value == 8 escaped = "\\b";
    else if value == 9 escaped = "\\t";
    else if value == 10 escaped = "\\n";
    else if value == 11 escaped = "\\v";
    else if value == 12 escaped = "\\f";
    else if value == 13 escaped = "\\r";
    else if value == #char "\\" escaped = "\\\\";
    else if value == #char "\"" escaped = "\\\"";
    else escaped = format_operation_string(
        generation, "\\x%", formatInt(value, base = 16, minimum_digits = 2, digits_per_comma = 0),
    );
    return format_operation_string(generation, "#char \"%\"", escaped);
}

c_typed_character_jai_expression :: (generation: *Generator_State, value: C_Integer_Value) -> string {
    raw := c_character_jai_expression(generation, cast(u8) value.bits);
    target := c_integer_type_name(value.type);
    if !generation.success || !raw || !target return "";
    return format_operation_string(generation, "cast(%) %", target, raw);
}

decode_c_character_constant :: (token: string) -> u64, bool {
    if token.count < 3 || token[0] != #char "'" || token[token.count - 1] != #char "'" return 0, false;
    position: s64 = 1;
    value: u64;
    if token[position] != #char "\\" {
        if position + 1 != token.count - 1 || token[position] >= 128 return 0, false;
        return cast(u64) token[position], true;
    }
    position += 1;
    if position >= token.count - 1 return 0, false;
    escape := token[position];
    position += 1;
    if escape == #char "a" value = 7;
    else if escape == #char "b" value = 8;
    else if escape == #char "f" value = 12;
    else if escape == #char "n" value = 10;
    else if escape == #char "r" value = 13;
    else if escape == #char "t" value = 9;
    else if escape == #char "v" value = 11;
    else if escape == #char "\\" || escape == #char "'" || escape == #char "\"" || escape == #char "?" {
        value = cast(u64) escape;
    } else if escape == #char "x" {
        digits := position;
        while position < token.count - 1 {
            digit, ok := c_digit_value(token[position], 16);
            if !ok break;
            if value > (127 - digit) / 16 return 0, false;
            value = value * 16 + digit;
            position += 1;
        }
        if position == digits return 0, false;
    } else if escape >= #char "0" && escape <= #char "7" {
        value = cast(u64) (escape - #char "0");
        consumed := 1;
        while consumed < 3 && position < token.count - 1 {
            if token[position] < #char "0" || token[position] > #char "7" break;
            value = value * 8 + cast(u64) (token[position] - #char "0");
            position += 1;
            consumed += 1;
            if value > 127 return 0, false;
        }
    } else return 0, false;
    return value, value <= 127 && position == token.count - 1;
}

c_float_jai_expression :: (
    generation: *Generator_State,
    width: u8,
    float_bits: u64,
    type_owner: *Declaration = null,
    bindings: *Current_Bindings = null,
) -> string {
    bits: string;
    if width == 32 {
        if !generation.c_float_profile.binary32 return "";
        bits = format_operation_string(generation, "0h%", formatInt(cast(u32) float_bits, base = 16, minimum_digits = 8, digits_per_comma = 0));
    } else if width == 64 {
        if !generation.c_float_profile.binary64 return "";
        bits = format_operation_string(generation, "0h%", formatInt(float_bits, base = 16, minimum_digits = 16, digits_per_comma = 0));
    } else return "";
    if !generation.success || !bits return "";
    if type_owner {
        owner_name := ifx bindings then "" else type_owner.output_name;
        if bindings {
            current := current_bindings_lookup_owner(bindings, type_owner);
            if current.status == .ALLOCATION_FAILED {
                report_error(generation, current.cause);
                return "";
            }
            if current.status != .FOUND {
                report_error(generation, "Bindings_Generator: required C floating type % has no current emitted owner.", type_owner.name);
                return "";
            }
            owner_name = current.declaration.output_name;
        }
        if !owner_name return "";
        return format_operation_string(generation, "cast(%) %", owner_name, bits);
    }
    // A standalone constant otherwise defaults to float32 even if its raw
    // literal has 16 hex digits.
    return format_operation_string(generation, "cast(float%) %", width, bits);
}

c_unsigned_add :: (a: u64, b: u64) -> u64 {
    mask := cast(u64) 0xffffffff;
    low := (a & mask) + (b & mask);
    high := (a >> 32) + (b >> 32) + (low >> 32);
    return ((high & mask) << 32) | (low & mask);
}

c_unsigned_subtract :: (a: u64, b: u64) -> u64 {
    base := cast(u64) 0x100000000;
    mask := base - 1;
    a_low := a & mask;
    b_low := b & mask;
    borrow := a_low < b_low;
    low := ifx borrow then a_low + base - b_low else a_low - b_low;
    a_high := a >> 32;
    b_high := (b >> 32) + cast(u64) borrow;
    high := ifx a_high < b_high then a_high + base - b_high else a_high - b_high;
    return (high << 32) | low;
}

c_unsigned_multiply :: (a: u64, b: u64) -> u64 {
    mask := cast(u64) 0xffffffff;
    low_product := (a & mask) * (b & mask);
    high := (low_product >> 32)
        + ((a & mask) * (b >> 32) & mask)
        + ((a >> 32) * (b & mask) & mask);
    return ((high & mask) << 32) | (low_product & mask);
}

c_integer_promote :: (profile: *C_Integer_Profile, value: C_Integer_Value) -> C_Integer_Value {
    value = c_integer_normalize(value);
    if value.type.enum_owner {
        if value.type.enum_scoped return value;
        if value.type.has_enum_promotion {
            value.type.rank = value.type.enum_promotion_rank;
            value.type.width = value.type.enum_promotion_width;
            value.type.is_signed = value.type.enum_promotion_signed;
            value.type.enum_owner = null;
            value.type.type_owner = null;
            value.type.enum_scoped = false;
            value.type.enum_fixed = false;
            value.type.has_enum_promotion = false;
            return c_integer_normalize(value);
        }
    }
    value.type.type_owner = null;
    if (value.type.rank_known && value.type.rank >= .INT)
        || (!value.type.rank_known && value.type.width >= profile.signed_int_type.width)
    {
        return value;
    }
    if c_integer_fits(c_integer_mask(value.type.width), profile.signed_int_type) {
        value.type = profile.signed_int_type;
    } else {
        value.type = profile.unsigned_int_type;
    }
    return c_integer_normalize(value);
}

c_integer_usual_type :: (profile: *C_Integer_Profile, left: C_Integer_Type, right: C_Integer_Type) -> C_Integer_Type {
    a := c_integer_promote(profile, .{type = left});
    b := c_integer_promote(profile, .{type = right});
    left = a.type;
    right = b.type;
    if left.is_signed == right.is_signed {
        result := ifx left.rank_known && right.rank_known {
            ifx left.rank >= right.rank then left else right;
        } else ifx left.width >= right.width then left else right;
        result.type_owner = null;
        result.rank_known = left.rank_known && right.rank_known;
        return result;
    }
    unsigned := ifx left.is_signed then right else left;
    signed := ifx left.is_signed then left else right;
    if unsigned.rank_known && signed.rank_known && unsigned.rank >= signed.rank {
        unsigned.type_owner = null;
        return unsigned;
    }
    if signed.width > unsigned.width {
        signed.type_owner = null;
        signed.rank_known &= unsigned.rank_known;
        return signed;
    }
    if signed.rank_known {
        if signed.rank == .LONG return profile.unsigned_long_type;
        if signed.rank == .LONG_LONG return profile.unsigned_long_long_type;
        if signed.width == profile.unsigned_int_type.width return profile.unsigned_int_type;
        if signed.width == profile.unsigned_short_type.width return profile.unsigned_short_type;
        if signed.width == profile.unsigned_char_type.width return profile.unsigned_char_type;
    }
    unsigned.type_owner = null;
    unsigned.rank_known = false;
    return unsigned;
}

c_integer_convert :: (profile: *C_Integer_Profile, value: C_Integer_Value, target: C_Integer_Type) -> C_Integer_Result {
    value = c_integer_normalize(value);
    if !target.width || target.width > 64 return .{.UNSUPPORTED, reason = "target integer width is outside the admitted model"};
    if target.rank == .BOOL return .{status = .VALUE, value = .{target, cast(u64) (value.bits != 0)}};
    if !target.is_signed {
        bits := value.bits;
        if value.type.is_signed bits = cast,no_check(u64) c_integer_signed_value(value);
        return .{status = .VALUE, value = .{target, bits & c_integer_mask(target.width)}};
    }
    if !value.type.is_signed {
        if c_integer_fits(value.bits, target) return .{status = .VALUE, value = .{target, value.bits}};
        if profile.unsigned_to_signed_is_modulo return .{status = .VALUE, value = .{target, value.bits & c_integer_mask(target.width)}};
        return .{.UNSUPPORTED, reason = "target unsigned-to-signed conversion is implementation-defined and not admitted"};
    }
    signed := c_integer_signed_value(value);
    if target.width < value.type.width && !c_integer_signed_fits(signed, target) {
        if profile.signed_conversion_is_modulo {
            return .{status = .VALUE, value = .{target, cast,no_check(u64) signed & c_integer_mask(target.width)}};
        }
        return .{.UNSUPPORTED, reason = "target signed narrowing conversion is implementation-defined and not admitted"};
    }
    return .{status = .VALUE, value = .{target, cast,no_check(u64) signed & c_integer_mask(target.width)}};
}

c_integer_convert_for_expression :: (
    generation: *Generator_State,
    value: C_Integer_Value,
    target: C_Integer_Type,
    bindings: *Current_Bindings,
) -> C_Integer_Result {
    if target.enum_owner && !target.enum_fixed && generation.c_integer_profile.is_cxx
        && !c_integer_enum_value_in_range(generation, target.enum_owner, value, bindings)
    {
        if !generation.success return .{status = .INVALID};
        return .{.INVALID, reason = "source value is outside the value range of an unscoped C++ enum"};
    }
    return c_integer_convert(*generation.c_integer_profile, value, target);
}

c_integer_apply_unary :: (profile: *C_Integer_Profile, operation: string, operand: C_Integer_Value) -> C_Integer_Result {
    if operand.type.enum_scoped return .{.UNSUPPORTED, reason = "scoped C++ enum does not implicitly convert for integer unary operators"};
    operand = c_integer_promote(profile, operand);
    mask := c_integer_mask(operand.type.width);
    if operation == "+" return .{status = .VALUE, value = operand};
    if operation == "~" return .{status = .VALUE, value = .{operand.type, (~operand.bits) & mask}};
    if operation == "!"
        return .{status = .VALUE, value = .{ifx profile.is_cxx then profile.bool_type else profile.signed_int_type, cast(u64) (operand.bits == 0)}};
    if operation == "-" {
        minimum := ifx operand.type.width == 64 then S64_MIN
            else -(cast(s64) 1 << (operand.type.width - 1));
        if operand.type.is_signed && c_integer_signed_value(operand) == minimum
            return .{.INVALID, reason = "signed unary negation overflows"};
        bits := c_unsigned_subtract(0, operand.bits) & mask;
        return .{status = .VALUE, value = .{operand.type, bits}};
    }
    return .{.UNSUPPORTED, reason = "unsupported C integer unary operator"};
}

c_integer_shift_right :: (bits: u64, width: u8, count: u8, arithmetic: bool) -> u64 {
    if count == 0 return bits & c_integer_mask(width);
    value := (bits & c_integer_mask(width)) >> count;
    if arithmetic && (bits & (cast(u64) 1 << (width - 1))) != 0 {
        fill := c_integer_mask(width) ^ c_integer_mask(width - count);
        value |= fill;
    }
    return value & c_integer_mask(width);
}

c_integer_apply_binary :: (profile: *C_Integer_Profile, operation: string, left: C_Integer_Value, right: C_Integer_Value) -> C_Integer_Result {
    if left.type.enum_scoped || right.type.enum_scoped {
        comparison := operation == "==" || operation == "!=" || operation == "<" || operation == ">" || operation == "<=" || operation == ">=";
        same_enum := left.type.enum_scoped && right.type.enum_scoped && left.type.enum_owner == right.type.enum_owner;
        if !comparison || !same_enum return .{.UNSUPPORTED, reason = "scoped C++ enum does not implicitly convert in this integer operation"};
        left.type.enum_owner = null;
        right.type.enum_owner = null;
        left.type.type_owner = null;
        right.type.type_owner = null;
        left.type.enum_scoped = false;
        right.type.enum_scoped = false;
    }
    if operation == "&&" {
        result_type := ifx profile.is_cxx then profile.bool_type else profile.signed_int_type;
        if left.bits == 0 return .{status = .VALUE, value = .{result_type, 0}};
        return .{status = .VALUE, value = .{result_type, cast(u64) (right.bits != 0)}};
    }
    if operation == "||" {
        result_type := ifx profile.is_cxx then profile.bool_type else profile.signed_int_type;
        if left.bits != 0 return .{status = .VALUE, value = .{result_type, 1}};
        return .{status = .VALUE, value = .{result_type, cast(u64) (right.bits != 0)}};
    }

    if operation == "<<" || operation == ">>" {
        left = c_integer_promote(profile, left);
        right = c_integer_promote(profile, right);
        shift: s64;
        if right.type.is_signed {
            shift = c_integer_signed_value(right);
            if shift < 0 return .{.INVALID, reason = "negative shift count"};
        } else {
            if right.bits > 255 return .{.INVALID, reason = "shift count is outside the operand width"};
            shift = cast(s64) right.bits;
        }
        if shift >= left.type.width return .{.INVALID, reason = "shift count is outside the operand width"};
        count := cast(u8) shift;
        mask := c_integer_mask(left.type.width);
        if operation == ">>" {
            arithmetic := left.type.is_signed && profile.signed_right_shift_is_arithmetic;
            return .{status = .VALUE, value = .{left.type, c_integer_shift_right(left.bits, left.type.width, count, arithmetic)}};
        }
        if left.type.is_signed {
            signed := c_integer_signed_value(left);
            if signed < 0 return .{.INVALID, reason = "left shift of a negative signed value"};
            if count > 0 {
                maximum := ifx left.type.width == 64 then cast(u64) S64_MAX else (cast(u64) 1 << (left.type.width - 1)) - 1;
                unsigned_maximum := c_integer_mask(left.type.width);
                shifted := (left.bits << count) & unsigned_maximum;
                if profile.is_cxx && profile.cxx_epoch >= 20
                    return .{status = .VALUE, value = .{left.type, shifted}};
                if left.bits > (unsigned_maximum >> count)
                    return .{.INVALID, reason = "signed left shift overflows the corresponding unsigned type"};
                if left.bits > (maximum >> count) {
                    unsigned_type, has_unsigned_type := c_unsigned_integer_type_for_rank(
                        profile, left.type,
                    );
                    if !has_unsigned_type
                        return .{.UNSUPPORTED, reason = "target signed-shift conversion has no corresponding unsigned type"};
                    return c_integer_convert(profile, .{unsigned_type, shifted}, left.type);
                }
            }
        }
        return .{status = .VALUE, value = .{left.type, (left.bits << count) & mask}};
    }

    result_type := c_integer_usual_type(profile, left.type, right.type);
    left_result := c_integer_convert(profile, left, result_type);
    right_result := c_integer_convert(profile, right, result_type);
    if left_result.status != .VALUE return left_result;
    if right_result.status != .VALUE return right_result;
    a := left_result.value.bits;
    b := right_result.value.bits;
    mask := c_integer_mask(result_type.width);

    if operation == "==" || operation == "!=" || operation == "<" || operation == ">" || operation == "<=" || operation == ">=" {
        less := ifx result_type.is_signed then c_integer_signed_value(left_result.value) < c_integer_signed_value(right_result.value) else a < b;
        equal := a == b;
        answer := ifx operation == "==" then equal else ifx operation == "!=" then !equal else ifx operation == "<" then less else ifx operation == ">" then !less && !equal else ifx operation == "<=" then less || equal else !less;
        return .{status = .VALUE, value = .{ifx profile.is_cxx then profile.bool_type else profile.signed_int_type, cast(u64) answer}};
    }

    if operation == "/" || operation == "%" {
        if b == 0 return .{.INVALID, reason = "division by zero"};
        if result_type.is_signed {
            left_signed := c_integer_signed_value(left_result.value);
            right_signed := c_integer_signed_value(right_result.value);
            minimum := ifx result_type.width == 64 then S64_MIN else -(cast(s64) 1 << (result_type.width - 1));
            if left_signed == minimum && right_signed == -1
                return .{.INVALID, reason = "signed division overflows"};
            quotient := left_signed / right_signed;
            remainder := left_signed % right_signed;
            quotient_bits: u64;
            if operation == "/" quotient_bits = cast,no_check(u64) quotient;
            else quotient_bits = cast,no_check(u64) remainder;
            return .{status = .VALUE, value = .{result_type, quotient_bits & mask}};
        }
        return .{status = .VALUE, value = .{result_type, ifx operation == "/" then a / b else a % b}};
    }

    bits: u64;
    if operation == "+" bits = c_unsigned_add(a, b);
    else if operation == "-" bits = c_unsigned_subtract(a, b);
    else if operation == "*" bits = c_unsigned_multiply(a, b);
    else if operation == "&" bits = a & b;
    else if operation == "|" bits = a | b;
    else if operation == "^" bits = a ^ b;
    else return .{.UNSUPPORTED, reason = "unsupported C integer binary operator"};
    bits &= mask;

    if result_type.is_signed && (operation == "+" || operation == "-" || operation == "*") {
        sign := cast(u64) 1 << (result_type.width - 1);
        overflow := false;
        if operation == "+" overflow = ((a ^ b) & sign) == 0 && ((a ^ bits) & sign) != 0;
        else if operation == "-" overflow = ((a ^ b) & sign) != 0 && ((a ^ bits) & sign) != 0;
        else {
            signed_a := c_integer_signed_value(left_result.value);
            signed_b := c_integer_signed_value(right_result.value);
            max := ifx result_type.width == 64 then cast(s64) S64_MAX else (cast(s64) 1 << (result_type.width - 1)) - 1;
            min := ifx result_type.width == 64 then S64_MIN else -max - 1;
            if signed_a > 0 {
                if signed_b > 0 overflow = signed_a > max / signed_b;
                else if signed_b < 0 overflow = signed_b < min / signed_a;
            } else if signed_a < 0 {
                if signed_b > 0 overflow = signed_a < min / signed_b;
                else if signed_b < 0 overflow = signed_a < max / signed_b;
            }
        }
        if overflow return .{.INVALID, reason = "signed integer arithmetic overflows"};
    }
    return .{status = .VALUE, value = .{result_type, bits}};
}

c_unsigned_integer_type_for_rank :: (
    profile: *C_Integer_Profile,
    type: C_Integer_Type,
) -> unsigned_type: C_Integer_Type, found: bool {
    if !type.rank_known return .{}, false;
    if type.rank == .CHAR return profile.unsigned_char_type, true;
    if type.rank == .SHORT return profile.unsigned_short_type, true;
    if type.rank == .INT return profile.unsigned_int_type, true;
    if type.rank == .LONG return profile.unsigned_long_type, true;
    if type.rank == .LONG_LONG return profile.unsigned_long_long_type, true;
    return .{}, false;
}

parse_c_integer_token :: (generation: *Generator_State, spelling: string) -> C_Integer_Result {
    if !generation.success || !spelling return .{.UNSUPPORTED, reason = "empty C integer literal"};
    profile := *generation.c_integer_profile;
    // GNU C++ __null is a signed integer zero of pointer width, not nullptr_t.
    if spelling == "__null" && profile.is_cxx {
        if profile.pointer_width == profile.signed_int_type.width return .{status = .VALUE, value = .{profile.signed_int_type, 0}};
        if profile.pointer_width == profile.signed_long_type.width return .{status = .VALUE, value = .{profile.signed_long_type, 0}};
        return .{status = .VALUE, value = .{profile.signed_long_long_type, 0}};
    }
    token := spelling;
    suffix_start := token.count;
    while suffix_start > 0 {
        c := to_lower(token[suffix_start - 1]);
        if c == #char "u" || c == #char "l" || c == #char "z" suffix_start -= 1;
        else break;
    }
    digits := slice(token, 0, suffix_start);
    suffix := slice(token, suffix_start, token.count - suffix_start);
    normalized_suffix := ifx suffix then c_lower_ascii(generation, suffix) else "";
    if suffix && !normalized_suffix {
        if !generation.success return .{status = .INVALID};
        return .{.INVALID, reason = "invalid or extended C integer suffix"};
    }
    unsigned_suffix := contains(normalized_suffix, "u");
    size_suffix := contains(normalized_suffix, "z");
    long_count: s64;
    for c: suffix if to_lower(c) == #char "l" long_count += 1;
    allowed_suffix := normalized_suffix == ""
        || normalized_suffix == "u" || normalized_suffix == "l" || normalized_suffix == "ll"
        || normalized_suffix == "ul" || normalized_suffix == "lu"
        || normalized_suffix == "ull" || normalized_suffix == "llu"
        || normalized_suffix == "z" || normalized_suffix == "uz" || normalized_suffix == "zu";
    if !allowed_suffix || contains(normalized_suffix, "uu")
        || contains(suffix, "lL") || contains(suffix, "Ll")
        return .{.UNSUPPORTED, reason = "invalid or extended C integer suffix"};
    if size_suffix && (!profile.is_cxx || profile.cxx_epoch < 23)
        return .{.UNSUPPORTED, reason = "C++ size-type integer suffix requires C++23"};

    is_hex := begins_with(digits, "0x") || begins_with(digits, "0X");
    is_binary := begins_with(digits, "0b") || begins_with(digits, "0B");
    binary_epoch_supported := (profile.is_cxx && (
        profile.cxx_epoch == 14 || profile.cxx_epoch == 17
            || profile.cxx_epoch == 20 || profile.cxx_epoch == 23
    )) || (!profile.is_cxx && profile.c_epoch == 23);
    if is_binary && !binary_epoch_supported
        return .{.UNSUPPORTED, reason = "binary C integer literals require C++14/C23 or an explicitly admitted extension"};
    base: u64 = ifx is_hex then 16 else ifx is_binary then 2 else ifx digits.count > 1 && digits[0] == #char "0" then 8 else 10;
    start := ifx is_hex || is_binary then 2 else 0;
    if start >= digits.count return .{.UNSUPPORTED, reason = "C integer literal has no digits"};
    magnitude: u64;
    for i: start..digits.count - 1 {
        if digits[i] == #char "'" {
            separator_allowed := (generation.c_integer_profile.is_cxx && (
                generation.c_integer_profile.cxx_epoch == 14
                    || generation.c_integer_profile.cxx_epoch == 17
                    || generation.c_integer_profile.cxx_epoch == 20
                    || generation.c_integer_profile.cxx_epoch == 23
            )) || (!generation.c_integer_profile.is_cxx && generation.c_integer_profile.c_epoch == 23);
            previous_ok := false;
            next_ok := false;
            if i > start {
                previous_digit, previous_valid := c_digit_value(digits[i - 1], base);
                previous_ok = previous_valid;
            }
            if i + 1 < digits.count {
                next_digit, next_valid := c_digit_value(digits[i + 1], base);
                next_ok = next_valid;
            }
            if !separator_allowed || !previous_ok || !next_ok
                return .{.UNSUPPORTED, reason = "invalid digit separator in C integer literal"};
            continue;
        }
        digit, valid := c_digit_value(digits[i], base);
        if !valid return .{.UNSUPPORTED, reason = "digit is invalid for the C integer radix"};
        if magnitude > (U64_MAX - digit) / base return .{.UNSUPPORTED, reason = "C integer literal exceeds the admitted 64-bit range"};
        magnitude = magnitude * base + digit;
    }

    candidates: [..] C_Integer_Type;
    candidates.allocator = generation.allocator;
    defer array_free(candidates);
    if size_suffix {
        selected := ifx unsigned_suffix then profile.size_type else profile.signed_size_type;
        add_c_integer_candidates(*candidates, selected);
    } else if long_count == 2 {
        add_c_integer_candidates(
            *candidates,
            ifx unsigned_suffix then profile.unsigned_long_long_type else profile.signed_long_long_type,
        );
        if (unsigned_suffix || !is_decimal_c_integer(digits))
            add_c_integer_candidates(*candidates, profile.unsigned_long_long_type);
    } else if long_count == 1 {
        if unsigned_suffix {
            add_c_integer_candidates(*candidates, profile.unsigned_long_type, profile.unsigned_long_long_type);
        } else if is_decimal_c_integer(digits) {
            add_c_integer_candidates(*candidates, profile.signed_long_type, profile.signed_long_long_type);
        } else {
            add_c_integer_candidates(*candidates,
                profile.signed_long_type, profile.unsigned_long_type,
                profile.signed_long_long_type, profile.unsigned_long_long_type);
        }
    } else if unsigned_suffix {
        add_c_integer_candidates(*candidates, profile.unsigned_int_type,
            profile.unsigned_long_type, profile.unsigned_long_long_type);
    } else if is_decimal_c_integer(digits) {
        add_c_integer_candidates(*candidates, profile.signed_int_type,
            profile.signed_long_type, profile.signed_long_long_type);
    } else {
        add_c_integer_candidates(*candidates, profile.signed_int_type,
            profile.unsigned_int_type, profile.signed_long_type, profile.unsigned_long_type,
            profile.signed_long_long_type, profile.unsigned_long_long_type);
    }
    for candidate: candidates {
        if c_integer_fits(magnitude, candidate) return .{status = .VALUE, value = .{candidate, magnitude}};
    }
    return .{.UNSUPPORTED, reason = "C integer literal has no representable standard integer type"};
}

add_c_integer_candidates :: (output: *[..] C_Integer_Type, values: ..C_Integer_Type) {
    for values array_add(output, it);
}

c_lower_ascii :: (generation: *Generator_State, value: string) -> string {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    for value append(*builder, cast(u8) to_lower(it));
    return operation_builder_string(generation, *builder);
}

is_decimal_c_integer :: (digits: string) -> bool {
    if digits.count == 0 return false;
    return !(digits.count > 1 && digits[0] == #char "0");
}

c_digit_value :: (character: u8, base: u64) -> u64, bool {
    c := to_lower(character);
    digit: u64;
    if c >= #char "0" && c <= #char "9" digit = cast(u64) (c - #char "0");
    else if c >= #char "a" && c <= #char "f" digit = cast(u64) (c - #char "a" + 10);
    else return 0, false;
    return digit, digit < base;
}

c_is_c_string_literal_token :: (text: string) -> bool {
    return begins_with(text, "\"") || begins_with(text, "u8\"") || begins_with(text, "u\"")
        || begins_with(text, "U\"") || begins_with(text, "L\"") || begins_with(text, "R\"")
        || begins_with(text, "u8R\"") || begins_with(text, "uR\"")
        || begins_with(text, "UR\"") || begins_with(text, "LR\"");
}

c_decode_string_literal :: (
    generation: *Generator_State,
    token: string,
    source_context: C_Source_Context,
) -> string, reason: string {
    prefix: s64;
    if begins_with(token, "u8\"") prefix = 2;
    else if begins_with(token, "\"") prefix = 0;
    else return "", "wide or raw C string encoding is outside the admitted byte-string family";
    first := prefix + 1;
    last := token.count - 1;
    if last < first || token[last] != #char "\"" return "", "malformed C string literal";
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    append_byte :: (builder: *String_Builder, byte: u8) -> bool {
        append(builder, byte);
        return !builder.failed;
    }
    append_utf8 :: (builder: *String_Builder, value: u64) -> bool {
        if value <= 0x7f return append_byte(builder, cast(u8) value);
        if value <= 0x7ff {
            return append_byte(builder, cast(u8) (0xc0 | (value >> 6)))
                && append_byte(builder, cast(u8) (0x80 | (value & 0x3f)));
        }
        if value <= 0xffff {
            return append_byte(builder, cast(u8) (0xe0 | (value >> 12)))
                && append_byte(builder, cast(u8) (0x80 | ((value >> 6) & 0x3f)))
                && append_byte(builder, cast(u8) (0x80 | (value & 0x3f)));
        }
        if value <= 0x10ffff {
            return append_byte(builder, cast(u8) (0xf0 | (value >> 18)))
                && append_byte(builder, cast(u8) (0x80 | ((value >> 12) & 0x3f)))
                && append_byte(builder, cast(u8) (0x80 | ((value >> 6) & 0x3f)))
                && append_byte(builder, cast(u8) (0x80 | (value & 0x3f)));
        }
        return false;
    }
    position := first;
    while position < last {
        start := position;
        while position < last && token[position] != #char "\\" {
            if token[position] >= 128 && !c_source_execution_charset_utf8(source_context)
                return "", "source string bytes require an unadmitted execution character set";
            position += 1;
        }
        if position > start {
            append(*builder, token.data + start, position - start);
            if builder.failed return "", "could not decode C string bytes";
        }
        if position == last break;
        position += 1;
        if position >= last return "", "incomplete C string escape";
        escape := token[position];
        position += 1;
        if escape == #char "a" append(*builder, cast(u8) 7);
        else if escape == #char "b" append(*builder, cast(u8) 8);
        else if escape == #char "f" append(*builder, cast(u8) 12);
        else if escape == #char "n" append(*builder, cast(u8) 10);
        else if escape == #char "r" append(*builder, cast(u8) 13);
        else if escape == #char "t" append(*builder, cast(u8) 9);
        else if escape == #char "v" append(*builder, cast(u8) 11);
        else if escape == #char "\\" || escape == #char "'" || escape == #char "\"" || escape == #char "?" {
            append(*builder, escape);
        } else if escape == #char "x" {
            value: u64;
            digit_start := position;
            while position < last {
                digit, valid := c_digit_value(token[position], 16);
                if !valid break;
                if value > (255 - digit) / 16 return "", "hex escape exceeds one byte";
                value = value * 16 + digit;
                position += 1;
            }
            if position == digit_start return "", "hex escape has no digits";
            append(*builder, cast(u8) value);
        } else if escape >= #char "0" && escape <= #char "7" {
            value: u64 = cast(u64) (escape - #char "0");
            consumed := 1;
            while consumed < 3 && position < last {
                if token[position] < #char "0" || token[position] > #char "7" break;
                value = value * 8 + cast(u64) (token[position] - #char "0");
                if value > 255 return "", "octal escape exceeds one byte";
                position += 1;
                consumed += 1;
            }
            append(*builder, cast(u8) value);
        } else if escape == #char "u" || escape == #char "U" {
            if !c_source_execution_charset_utf8(source_context)
                return "", "universal character escape requires the admitted UTF-8 execution character set";
            digit_count := ifx escape == #char "u" then 4 else 8;
            if position + digit_count > last return "", "truncated universal character escape";
            value: u64;
            for 0..digit_count - 1 {
                digit, valid := c_digit_value(token[position], 16);
                if !valid return "", "invalid universal character escape";
                value = value * 16 + digit;
                position += 1;
            }
            if value > 0x10ffff || (value >= 0xd800 && value <= 0xdfff)
                return "", "universal character escape is not a Unicode scalar value";
            if !append_utf8(*builder, value) return "", "could not encode universal character escape as UTF-8";
        } else {
            return "", "unsupported C string escape";
        }
        if builder.failed return "", "could not allocate decoded C string bytes";
    }
    if !generation.success return "", "C string preparation failed";
    return operation_builder_string(generation, *builder), "";
}

c_jai_string_literal_expression :: (generation: *Generator_State, bytes: string) -> string {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    append_jai_string_literal(*builder, bytes);
    return operation_builder_string(generation, *builder);
}

// Render one literal without joining or allocating escaped fragments. The
// escape boundary matters even between a generated path prefix and its file.
append_jai_string_literal :: (builder: *String_Builder, parts: ..string) {
    HEX :: "0123456789abcdef";
    append(builder, "\"");
    previous_hex_escape := false;
    for bytes: parts {
        start := 0;
        for character, index: bytes {
            if character >= 32 && character < 127 && character != #char "\"" && character != #char "\\"
                && !(previous_hex_escape && is_c_hex_digit(character))
            {
                previous_hex_escape = false;
                continue;
            }
            if index > start append(builder, bytes.data + start, index - start);
            start = index + 1;
            previous_hex_escape = false;
            if character == {
                case #char "\""; append(builder, "\\\"");
                case #char "\\"; append(builder, "\\\\");
                case 9; append(builder, "\\t");
                case 10; append(builder, "\\n");
                case 11; append(builder, "\\v");
                case 12; append(builder, "\\f");
                case 13; append(builder, "\\r");
                case;
                    append(builder, "\\x");
                    append(builder, HEX[character >> 4]);
                    append(builder, HEX[character & 15]);
                    previous_hex_escape = true;
            }
        }
        if start < bytes.count append(builder, bytes.data + start, bytes.count - start);
    }
    append(builder, "\"");
}

is_c_hex_digit :: (value: u8) -> bool {
    lowered := to_lower(value);
    return (lowered >= #char "0" && lowered <= #char "9")
        || (lowered >= #char "a" && lowered <= #char "f");
}

parse_c_keyword_type :: (profile: *C_Integer_Profile, name: string) -> C_Integer_Type, bool {
    normalized := c_strip_type_qualifiers(name);
    if normalized == "bool" || normalized == "_Bool" return profile.bool_type, true;
    if profile.is_cxx {
        if normalized == "wchar_t" return profile.wchar_type, true;
        if normalized == "char16_t" && profile.cxx_epoch >= 11 return profile.char16_type, true;
        if normalized == "char32_t" && profile.cxx_epoch >= 11 return profile.char32_type, true;
        if normalized == "char8_t" && profile.cxx_epoch >= 20 return profile.char8_type, true;
    }
    signed: bool;
    unsigned: bool;
    character: bool;
    short_count: s64;
    long_count: s64;
    int_count: s64;
    position: s64;
    while position < normalized.count {
        while position < normalized.count && normalized[position] == #char " " position += 1;
        if position >= normalized.count break;
        first := position;
        while position < normalized.count && normalized[position] != #char " " position += 1;
        word := slice(normalized, first, position - first);
        if word == "signed" {
            if signed || unsigned return .{}, false;
            signed = true;
        } else if word == "unsigned" {
            if unsigned || signed return .{}, false;
            unsigned = true;
        } else if word == "char" {
            if character return .{}, false;
            character = true;
        } else if word == "short" {
            short_count += 1;
        } else if word == "long" {
            long_count += 1;
        } else if word == "int" {
            int_count += 1;
        } else return .{}, false;
    }
    if short_count > 1 || long_count > 2 || int_count > 1 || (short_count && long_count) return .{}, false;
    if character {
        if short_count || long_count || int_count return .{}, false;
        if signed return profile.signed_char_type, true;
        if unsigned return profile.unsigned_char_type, true;
        return profile.char_type, true;
    }
    if short_count {
        result := ifx unsigned then profile.unsigned_short_type else profile.signed_short_type;
        return result, true;
    }
    if long_count == 1 {
        result := ifx unsigned then profile.unsigned_long_type else profile.signed_long_type;
        return result, true;
    }
    if long_count == 2 {
        result := ifx unsigned then profile.unsigned_long_long_type else profile.signed_long_long_type;
        return result, true;
    }
    if unsigned return profile.unsigned_int_type, true;
    if signed || int_count return profile.signed_int_type, true;
    return .{}, false;
}

c_extended_scalar_type_reason :: (name: string) -> string {
    normalized := c_strip_type_qualifiers(name);
    if normalized == "long double" return "long double has no exact Jai floating representation";
    if normalized == "__int128" || normalized == "unsigned __int128"
        || normalized == "__int128_t" || normalized == "__uint128_t"
    {
        return "128-bit C integer has no admitted Jai integer representation";
    }
    if normalized == "__float128" || normalized == "_Float128" || normalized == "__ibm128"
        || normalized == "_Float16" || normalized == "__fp16" || normalized == "__bf16"
    {
        return "extended C floating type has no exact Jai representation";
    }
    return "";
}

C_Pointer_Qualifiers :: struct {
    is_const: bool;
    is_volatile: bool;
    is_restrict: bool;
}

C_Pointer_Designator :: struct {
    base_name: string;
    base_qualifiers: C_Pointer_Qualifiers;
    levels: [..] C_Pointer_Qualifiers;
    qualifier_signature: string;
}

c_pointer_qualifier_kind :: (word: string) -> kind: s32, valid: bool {
    if word == "const" return 1, true;
    if word == "volatile" return 2, true;
    if word == "restrict" || word == "__restrict" || word == "__restrict__" return 3, true;
    return 0, false;
}

c_parse_pointer_designator :: (
    generation: *Generator_State,
    name: string,
) -> C_Pointer_Designator, bool {
    designator: C_Pointer_Designator;
    designator.levels.allocator = generation.allocator;
    parts := split_temporary(trim(name), " ");
    defer free(parts.data, temp);
    base: String_Builder;
    base.allocator = generation.allocator;
    defer free_buffers(*base);
    saw_pointer := false;
    previous: string;
    for part: parts {
        word := part;
        if word == "*" {
            if !builder_string_length(*base) return designator, false;
            array_add(*designator.levels, .{});
            saw_pointer = true;
            previous = word;
            continue;
        }
        qualifier, is_qualifier := c_pointer_qualifier_kind(word);
        if is_qualifier {
            target := ifx saw_pointer then *designator.levels[designator.levels.count - 1]
                else *designator.base_qualifiers;
            if qualifier == 1 target.is_const = true;
            else if qualifier == 2 target.is_volatile = true;
            else target.is_restrict = true;
            previous = word;
            continue;
        }
        if saw_pointer return designator, false;
        if builder_string_length(*base) && word != "::" && previous != "::" append(*base, " ");
        append(*base, word);
        previous = word;
    }
    if !generation.success || !saw_pointer || !builder_string_length(*base) {
        return designator, false;
    }
    designator.base_name = operation_builder_string(generation, *base);
    if !generation.success return designator, false;
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    print_to_builder(
        *signature,
        "B%:%:%;",
        designator.base_qualifiers.is_const,
        designator.base_qualifiers.is_volatile,
        designator.base_qualifiers.is_restrict,
    );
    for level: designator.levels
        print_to_builder(*signature, "P%:%:%;", level.is_const, level.is_volatile, level.is_restrict);
    designator.qualifier_signature = operation_builder_string(generation, *signature);
    return designator, generation.success;
}

c_parse_pointer_qualifiers :: (
    generation: *Generator_State,
    signature: string,
    output: *[..] C_Pointer_Qualifiers,
) -> bool {
    if !signature return false;
    parts := split_temporary(signature, ";");
    defer free(parts.data, temp);
    for part: parts {
        if !part continue;
        if part.count < 2 || (part[0] != #char "B" && part[0] != #char "P") return false;
        values := split_temporary(slice(part, 1, part.count - 1), ":");
        defer free(values.data, temp);
        if values.count != 3 return false;
        row: C_Pointer_Qualifiers;
        if values[0] == "true" row.is_const = true;
        else if values[0] != "false" return false;
        if values[1] == "true" row.is_volatile = true;
        else if values[1] != "false" return false;
        if values[2] == "true" row.is_restrict = true;
        else if values[2] != "false" return false;
        if part[0] == #char "B" {
            if output.count return false;
            array_add(output, row);
        } else {
            if !output.count return false;
            array_add(output, row);
        }
    }
    return output.count > 0;
}

// Parsed parts put the base first, then inner-to-outer pointer levels,
// matching the neighbouring signature producers and generation-owned text.
c_pointer_qualifier_signature_from_parts :: (
    generation: *Generator_State,
    parts: [] C_Pointer_Qualifiers,
) -> string {
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    for part, index: parts {
        append(*signature, ifx index == 0 then "B" else "P");
        print_to_builder(
            *signature,
            "%:%:%;",
            part.is_const,
            part.is_volatile,
            part.is_restrict,
        );
    }
    return operation_builder_string(generation, *signature);
}

c_pointer_qualifier_views_compatible :: (
    generation: *Generator_State,
    left_signature: string,
    right_signature: string,
) -> bool {
    if left_signature == right_signature return true;
    left: [..] C_Pointer_Qualifiers;
    right: [..] C_Pointer_Qualifiers;
    left.allocator = generation.allocator;
    right.allocator = generation.allocator;
    defer array_free(left);
    defer array_free(right);
    if !c_parse_pointer_qualifiers(generation, left_signature, *left)
        || !c_parse_pointer_qualifiers(generation, right_signature, *right)
    {
        return false;
    }
    if left.count != right.count return false;
    for index: 0..left.count - 1 {
        if (left[index].is_const && !right[index].is_const)
            || (left[index].is_volatile && !right[index].is_volatile)
            || (left[index].is_restrict && !right[index].is_restrict)
        {
            return false;
        }
    }
    return true;
}

c_pointer_deepest_pointee :: (pointer_type: *CType) -> *CType {
    current := pointer_type;
    while current && current.pointer_to current = current.pointer_to;
    return current;
}

c_pointer_merge_expression_type :: (
    generation: *Generator_State,
    left: C_Expression_Type,
    right: C_Expression_Type,
) -> C_Expression_Type_Result {
    if left.kind != .POINTER || right.kind != .POINTER
        || !c_pointer_types_compatible(
            generation,
            left.pointer_type, right.pointer_type,
            c_pointer_source_type_witness(generation, left),
            c_pointer_source_type_witness(generation, right),
        )
        return .{.INVALID, reason = "conditional pointer arms have incompatible C types"};
    left_qualifiers: [..] C_Pointer_Qualifiers;
    right_qualifiers: [..] C_Pointer_Qualifiers;
    merged_qualifiers: [..] C_Pointer_Qualifiers;
    left_qualifiers.allocator = generation.allocator;
    right_qualifiers.allocator = generation.allocator;
    merged_qualifiers.allocator = generation.allocator;
    defer array_free(left_qualifiers);
    defer array_free(right_qualifiers);
    defer array_free(merged_qualifiers);
    if !c_parse_pointer_qualifiers(
        generation, left.pointer_qualifier_signature, *left_qualifiers,
    ) || !c_parse_pointer_qualifiers(
        generation, right.pointer_qualifier_signature, *right_qualifiers,
    ) || left_qualifiers.count != right_qualifiers.count
    {
        return .{.UNSUPPORTED, reason = "conditional pointer qualifiers have no exact common type"};
    }
    for index: 0..left_qualifiers.count - 1 {
        left_qualifier := left_qualifiers[index];
        right_qualifier := right_qualifiers[index];
        array_add(*merged_qualifiers, .{
            is_const = left_qualifier.is_const || right_qualifier.is_const,
            is_volatile = left_qualifier.is_volatile || right_qualifier.is_volatile,
            is_restrict = left_qualifier.is_restrict || right_qualifier.is_restrict,
        });
    }
    left_base := c_pointer_deepest_pointee(left.pointer_type);
    right_base := c_pointer_deepest_pointee(right.pointer_type);
    if !left_base || !right_base return .{status = .INVALID};
    base := left_base;
    left_void := left_base.size == 0 && !left_base.number_flags
        && !left_base.type_of_struct && !left_base.type_of_enum && !left_base.type_of_function;
    right_void := right_base.size == 0 && !right_base.number_flags
        && !right_base.type_of_struct && !right_base.type_of_enum && !right_base.type_of_function;
    if right_void base = right_base;
    else if !left_void && !c_type_same_without_qualifiers(
        generation,
        left_base, right_base,
        c_pointer_source_type_witness(generation, left),
        c_pointer_source_type_witness(generation, right),
    ) {
        return .{.INVALID, reason = "conditional pointer arms have incompatible pointee types"};
    }
    if merged_qualifiers[0].is_const && !base.is_const {
        qualified := c_new_private_ctype(generation);
        if !qualified return .{status = .INVALID};
        qualified.* = base.*;
        qualified.is_const = true;
        base = qualified;
    }
    pointer_type := base;
    for index: 1..merged_qualifiers.count - 1 {
        pointer_type = c_new_private_pointer_type(generation, pointer_type, merged_qualifiers[index]);
        if !pointer_type return .{status = .INVALID};
    }
    merged_signature := c_pointer_qualifier_signature_from_parts(generation, merged_qualifiers);
    if !generation.success return .{status = .INVALID};
    use_left := merged_signature == left.pointer_qualifier_signature
        && (left_void || (!left_void && !right_void));
    use_right := merged_signature == right.pointer_qualifier_signature
        && (right_void || (!left_void && !right_void));
    selected := ifx use_right && !use_left then right else left;
    rendered := ifx use_left || use_right then selected.pointer_rendered_name
        else get_type_name(pointer_type);
    if !rendered {
        report_error(generation, "Bindings_Generator: conditional pointer result has no printable Jai type.");
        return .{status = .INVALID};
    }
    return .{status = .VALUE, type = .{
        kind = .POINTER,
        pointer_type = pointer_type,
        type_owner = ifx use_left || use_right then selected.type_owner else null,
        declaration = ifx use_left || use_right then selected.declaration else null,
        pointer_rendered_name = rendered,
        pointer_qualifier_signature = merged_signature,
        source_type = ifx right_void then right.source_type else left.source_type,
        source_type_owner = ifx right_void
            then right.source_type_owner else left.source_type_owner,
    }};
}

c_cx_pointer_qualifier_signature :: (
    generation: *Generator_State,
    source: CXType,
) -> string {
    levels: [..] C_Pointer_Qualifiers;
    levels.allocator = generation.allocator;
    defer array_free(levels);
    current := clang_getCanonicalType(source);
    while current.kind == .Pointer {
        array_add(*levels, .{
            is_const = clang_isConstQualifiedType(current) != 0,
            is_volatile = clang_isVolatileQualifiedType(current) != 0,
            is_restrict = clang_isRestrictQualifiedType(current) != 0,
        });
        current = clang_getPointeeType(current);
        current = clang_getCanonicalType(current);
    }
    base: C_Pointer_Qualifiers = .{
        is_const = clang_isConstQualifiedType(current) != 0,
        is_volatile = clang_isVolatileQualifiedType(current) != 0,
        is_restrict = clang_isRestrictQualifiedType(current) != 0,
    };
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    print_to_builder(
        *signature,
        "B%:%:%;",
        base.is_const,
        base.is_volatile,
        base.is_restrict,
    );
    index := levels.count;
    while index > 0 {
        index -= 1;
        level := levels[index];
        print_to_builder(
            *signature,
            "P%:%:%;",
            level.is_const,
            level.is_volatile,
            level.is_restrict,
        );
    }
    return operation_builder_string(generation, *signature);
}

c_graph_pointer_qualifier_signature :: (
    generation: *Generator_State,
    pointer_type: *CType,
) -> string {
    levels: [..] C_Pointer_Qualifiers;
    levels.allocator = generation.allocator;
    defer array_free(levels);
    current := pointer_type;
    while current && current.pointer_to {
        array_add(*levels, .{is_const = current.is_const});
        current = find_underlying_type(current.pointer_to);
    }
    base: C_Pointer_Qualifiers = .{is_const = ifx current then current.is_const else false};
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    print_to_builder(*signature, "B%:false:false;", base.is_const);
    index := levels.count;
    while index > 0 {
        index -= 1;
        print_to_builder(*signature, "P%:false:false;", levels[index].is_const);
    }
    return operation_builder_string(generation, *signature);
}

c_strip_type_qualifiers :: (name: string) -> string {
    parts := split_temporary(trim(name), " ");
    defer free(parts.data, temp);
    builder: String_Builder;
    builder.allocator = temp;
    defer free_buffers(*builder);
    previous: string;
    for parts {
        if it == "const" || it == "volatile" || it == "restrict"
            || it == "__restrict" || it == "__restrict__"
        {
            continue;
        }
        if builder_string_length(*builder) && it != "::" && previous != "::" append(*builder, " ");
        append(*builder, it);
        previous = it;
    }
    return finish_builder_with_allocator(*builder, temp);
}

cxx_functional_type_name_allowed :: (name: string) -> bool {
    return !contains(name, " ");
}

C_Expression_Node_Kind :: enum u8 {
    LITERAL;
    STRING;
    NULLPTR;
    IDENTIFIER;
    SCALAR;
    ZERO;
    CAST;
    UNARY;
    BINARY;
    GROUP;
    CONDITIONAL;
    ADDRESS;
}

C_Recipe_Index :: struct {
    value: s64;
}

C_Expression_Value_Kind :: enum u8 {
    INTEGER;
    FLOAT;
    POINTER;
    OBJECT;
    FUNCTION;
    STRING;
    VOID;
    EXTENDED;
}

C_Expression_Type :: struct {
    kind: C_Expression_Value_Kind;
    integer: C_Integer_Type;
    float_width: u8;
    string_is_u8: bool;
    type_owner: *Declaration;
    pointer_type: *CType;
    declaration: *Declaration;
    is_null_pointer_constant: bool;
    pointer_rendered_name: string;
    pointer_qualifier_signature: string;
    unsupported_reason: string;
    // Exact source pointee type for a pointer expression; for an object or
    // function expression this is its source type, consumed by address-of.
    // This non-owning CXType stays within its producing TranslationUnit.
    source_type: CXType;
    source_type_owner: *Declaration;
}

C_Expression_Type_Result :: struct {
    status: C_Integer_Status;
    type: C_Expression_Type;
    reason: string;
}

C_Identifier_Classification :: enum u8 {
    ENUM_CONSTANT;
    LOCAL_INTEGER;
    ADDRESSABLE_OBJECT;
    ADDRESSABLE_FUNCTION;
    TYPE_NAME;
    MISSING;
    OMITTED;
    AMBIGUOUS;
    NONADDRESSABLE;
    FAILED;
}

C_Identifier_Result :: struct {
    classification: C_Identifier_Classification;
    lookup: Type_Lookup_Result;
    expression_type: C_Expression_Type;
    constant_value: C_Integer_Result;
    declaration: *Declaration;
    reason: string;
}

C_Expression_Node :: struct {
    kind: C_Expression_Node_Kind;
    text: string;
    left: C_Recipe_Index;
    right: C_Recipe_Index;
    third: C_Recipe_Index;
    list_initialization: bool;
    local_integer: bool;
    // VALUE is the zero status. Only a substituted scalar, a resolved
    // integer identifier or an admitted numeric/character literal stores a value.
    scalar_value: C_Integer_Result = .{status = .INVALID};
    string_value: string;
    string_is_u8: bool;
    selected_type: C_Expression_Type;
    has_selected_type: bool;
    source_owner: *Declaration;
}

C_Operator_Frame_Kind :: enum u8 {
    BINARY;
    UNARY;
    CAST;
    GROUP;
    FUNCTIONAL;
    LIST;
    CONDITIONAL_QUESTION;
    CONDITIONAL_ELSE;
}

C_Operator_Frame :: struct {
    kind: C_Operator_Frame_Kind;
    operation: string;
    type_name: string;
    precedence: s64;
    list_initialization: bool;
    operand_base: s64;
    condition: C_Recipe_Index;
    middle: C_Recipe_Index;
    selected_type: C_Expression_Type;
}

C_Source_FP_Flags :: enum_flags u8 {
    FENV_ACCESS;
    FP_CONTRACT;
    REASSOCIATION;
    DYNAMIC_ROUNDING;
    EXCEPTION_CONTROL;
    UNKNOWN;
    NONE :: 0;
}

C_Source_Context :: struct {
    lookup_scope: string;
    semantic_owner: *Declaration;
    file_name: string;
    source_file: CXFile;
    line: u32;
    column: u32;
    offset: u32;
    cxx: bool;
    macro_output: bool;
    os: Operating_System_Tag;
    cpu: CPU_Tag;
    integer_profile: *C_Integer_Profile;
    float_profile: *C_Float_Profile;
    source_fp_flags: C_Source_FP_Flags;
    source_fp_policy_unknown: bool;
    source_charset_unsupported: bool;
    source_charset_unknown: bool;
    source_charset_utf8_override: bool;
}

C_Source_Policy_Event :: struct {
    offset: u32;
    fp_set: C_Source_FP_Flags;
    fp_clear: C_Source_FP_Flags;
    fp_push: bool;
    fp_pop: bool;
    fp_unknown: bool;
    charset_reset: bool;
    charset_unsupported: bool;
    charset_unknown: bool;
}

C_Source_Policy_Include :: struct {
    offset: u32;
    child: *C_Source_Policy_File;
}

C_Source_Token_Range :: struct {
    start: s64;
    count: s64;
}

C_Source_Policy_Operator :: struct {
    offset: u32;
    tokens: C_Source_Token_Range;
    definition_line: u32;
    macro_name: string;
    malformed: bool;
}

C_Source_Policy_Range :: struct {
    start: u32;
    end: u32;
}

C_Source_Policy_Macro :: struct {
    name: string;
    definition_line: u32;
    event: C_Source_Policy_Event;
}

C_Source_Policy_Prefix :: struct {
    offset: u32;
    state: C_Source_Policy_State;
    saved: s64;
    includes: s64;
}

C_Source_Policy_File :: struct {
    file: CXFile;
    name: string;
    occurrences: u32;
    parent_policy_file: *C_Source_Policy_File;
    parent_offset: u32;
    has_parent: bool;
    parent_ambiguous: bool;
    is_main_file: bool;
    scan_unknown: bool;
    has_inherited_policy: bool;
    inherited_policy: C_Source_Policy_State;
    history: [..] C_Source_Policy_Prefix;
    skipped_ranges: [..] C_Source_Policy_Range;
    directives: [..] C_Source_Policy_Event;
    includes: [..] C_Source_Policy_Include;
    pragma_operators: [..] C_Source_Policy_Operator;
    pragma_macros: [..] C_Source_Policy_Macro;
}

C_Source_Policy_State :: struct {
    fp_flags: C_Source_FP_Flags;
    fp_unknown: bool;
    charset_unsupported: bool;
    charset_unknown: bool;
    charset_utf8_override: bool;
}

c_source_float_operations_supported :: (source: C_Source_Context) -> bool {
    return source.float_profile && source.float_profile.float_operations_supported
        && !source.source_fp_flags && !source.source_fp_policy_unknown;
}

c_source_execution_charset_utf8 :: (source: C_Source_Context) -> bool {
    if source.source_charset_unknown || source.source_charset_unsupported return false;
    if source.source_charset_utf8_override return true;
    return source.float_profile && source.float_profile.execution_charset_utf8;
}

Macro_Token :: struct {
    kind: CXTokenKind;
    text: string;
    has_scalar_value: bool;
    scalar_value: C_Integer_Result;
    macro_disabled: bool;
    macro_lookup: enum u8 { FINAL; INVOCATION; UNPROVEN; }
    initializer_macro: s64; // One-based index into Parse_State.initializer_macros.
}

C_Expression_Workspace :: struct {
    generation: *Generator_State;
    source_context: C_Source_Context;
    nodes: [..] C_Expression_Node;
    node_types: [..] C_Expression_Type_Result;
    operands: [..] C_Recipe_Index;
    operators: [..] C_Operator_Frame;
}

C_Expression_Read_View :: struct {
    nodes: [] C_Expression_Node;
    node_types: [] C_Expression_Type_Result;
    source_context: C_Source_Context;
}

C_Parsed_Demand :: struct {
    allocator: Allocator;
    source_context: C_Source_Context;
    expanded_signature: string;
    // Semantic signature of the current expanded, name-validated, typed input.
    source_signature: string;
    // Nonempty only for an unexpanded recipe independent of name lookup.
    closed_tokens: C_Source_Token_Range;
    closed_owner_signature: string;
    root: C_Recipe_Index;
    root_is_character: bool;
    result: C_Integer_Result;
    nodes: [..] C_Expression_Node;
    node_types: [..] C_Expression_Type_Result;
}

release_c_parsed_demand :: (demand: *C_Parsed_Demand) {
    if !demand return;
    array_free(demand.nodes);
    array_free(demand.node_types);
    free(demand, demand.allocator);
}

c_workspace_read_view :: (
    workspace: *C_Expression_Workspace,
) -> C_Expression_Read_View {
    result: C_Expression_Read_View;
    result.nodes = array_view(workspace.nodes, 0, workspace.nodes.count);
    result.node_types = array_view(
        workspace.node_types, 0, workspace.node_types.count,
    );
    result.source_context = workspace.source_context;
    return result;
}

c_parsed_demand_read_view :: (
    demand: *C_Parsed_Demand,
) -> C_Expression_Read_View {
    result: C_Expression_Read_View;
    result.nodes = array_view(demand.nodes, 0, demand.nodes.count);
    result.node_types = array_view(demand.node_types, 0, demand.node_types.count);
    result.source_context = demand.source_context;
    return result;
}

c_parsed_demand_result :: (demand: *C_Parsed_Demand) -> C_Integer_Result {
    if !demand return .{status = .INVALID};
    result := demand.result;
    result.parsed_demand = demand;
    result.source_signature = ifx result.status == .VALUE then demand.source_signature else "";
    return result;
}

copy_c_expression_type_for_demand :: (
    generation: *Generator_State,
    source: C_Expression_Type,
) -> C_Expression_Type {
    result := source;
    result.pointer_rendered_name = copy_operation_string(
        generation, source.pointer_rendered_name,
    );
    result.pointer_qualifier_signature = copy_operation_string(
        generation, source.pointer_qualifier_signature,
    );
    result.unsupported_reason = copy_operation_string(
        generation, source.unsupported_reason,
    );
    return result;
}

copy_c_integer_result_for_demand :: (
    generation: *Generator_State,
    source: C_Integer_Result,
) -> C_Integer_Result {
    result := source;
    result.string_value = copy_operation_string(generation, source.string_value);
    result.pointer_rendered_name = copy_operation_string(
        generation, source.pointer_rendered_name,
    );
    result.pointer_qualifier_signature = copy_operation_string(
        generation, source.pointer_qualifier_signature,
    );
    result.source_signature = copy_operation_string(
        generation, source.source_signature,
    );
    result.reason = copy_operation_string(generation, source.reason);
    result.parsed_demand = null;
    return result;
}

// Takes the workspace's private node storage. Strings can still borrow
// source or visitor text, so freeze their contents before publication.
freeze_c_parsed_demand :: (
    generation: *Generator_State,
    expanded_signature: string,
    workspace: *C_Expression_Workspace,
    root: C_Recipe_Index,
) -> *C_Parsed_Demand {
    if !generation.success || !workspace return null;
    demand := New(C_Parsed_Demand, allocator = generation.allocator);
    if !demand {
        report_error(generation, "Bindings_Generator: could not allocate a parsed C demand.");
        return null;
    }
    demand.allocator = generation.allocator;
    demand.source_context = workspace.source_context;
    demand.source_context.lookup_scope = copy_operation_string(
        generation, workspace.source_context.lookup_scope,
    );
    demand.source_context.file_name = copy_operation_string(
        generation, workspace.source_context.file_name,
    );
    demand.expanded_signature = copy_operation_string(generation, expanded_signature);
    demand.root = root;
    demand.nodes = workspace.nodes;
    demand.node_types = workspace.node_types;
    workspace.nodes = .{};
    workspace.node_types = .{};
    for * node: demand.nodes {
        if !generation.success break;
        node.text = copy_operation_string(generation, node.text);
        node.string_value = copy_operation_string(generation, node.string_value);
        if node.scalar_value.status == .VALUE && node.kind != .LITERAL
            node.scalar_value = copy_c_integer_result_for_demand(generation, node.scalar_value);
        if node.has_selected_type
            node.selected_type = copy_c_expression_type_for_demand(generation, node.selected_type);
    }
    for * node_type: demand.node_types {
        if !generation.success break;
        node_type.reason = copy_operation_string(generation, node_type.reason);
        node_type.type = copy_c_expression_type_for_demand(generation, node_type.type);
    }
    if !generation.success {
        release_c_parsed_demand(demand);
        return null;
    }
    root_offset := c_recipe_offset(root);
    while root_offset >= 0 && root_offset < demand.nodes.count {
        node := demand.nodes[root_offset];
        if node.kind == .GROUP {
            root_offset = c_recipe_offset(node.left);
            continue;
        }
        demand.root_is_character = node.kind == .LITERAL
            && node.text.count > 0 && node.text[0] == #char "'";
        break;
    }
    generation.parsed_demands.allocator = generation.allocator;
    array_add(*generation.parsed_demands, demand);
    return demand;
}

Macro_Expansion_Frame :: struct {
    name: string;
    // Borrow from the captured source or the caller for this expansion only.
    tokens: [] Macro_Token;
    position: s64;
    // Only a substituted invocation owns its token storage.
    substitution: [..] Macro_Token;
}

// Only the top frame can be retired: another frame may borrow its tokens.
c_pop_macro_expansion_frame :: (frames: *[..] Macro_Expansion_Frame) {
    top := frames.count - 1;
    if frames.*[top].substitution.data array_free(frames.*[top].substitution);
    frames.count = top;
}

c_effective_macro :: (generation: *Generator_State, name: string) -> *Effective_Macro {
    return cast(*Effective_Macro) map_find(*generation.parse.effective_macro_by_name, name);
}

c_enum_member_is_current :: (member: *Declaration) -> bool {
    if !member || !member.parent || member.parent.kind != .ENUM return false;
    for (cast(*Enum) member.parent).enumerates if it == member return true;
    return false;
}

// Operation-local equality records, never printed or persisted. Each tag has
// a fixed sequence of scalar fields; strings carry their byte counts. No
// formatting policy, struct padding, pointer bytes or hash enters the proof.
c_signature_record :: (builder: *String_Builder, tag: u8, fields: ..Any) {
    append(builder, tag);
    for fields {
        if it.type.type == .STRING {
            text := (cast(*string) it.value_pointer).*;
            append(builder, cast(*u8) *text.count, size_of(s64));
            append(builder, text);
        } else if it.type.type == .INTEGER || it.type.type == .ENUM || it.type.type == .BOOL {
            append(builder, cast(*u8) it.value_pointer, it.type.runtime_size);
        } else {
            builder.failed = true;
            return;
        }
    }
}

c_append_source_token_signature :: (
    generation: *Generator_State,
    builder: *String_Builder,
    macro: *Effective_Macro,
) {
    // Each definition owns an append-only private token range, including
    // those captured before reparse. An empty range cannot identify a
    // definition, so retain its original source identity instead.
    range := macro.replacement_tokens;
    if range.count || is_null_cursor(macro.cursor) {
        c_signature_record(builder, #char "M", macro.name, range.start, range.count);
    } else {
        location, _ := location_of(macro.cursor);
        c_signature_record(builder, #char "E", macro.name, cursor_usr(generation, macro.cursor),
            file_name_of(generation, location.file), location.offset);
    }
}

c_append_integer_signature :: (builder: *String_Builder, type: C_Integer_Type, bits: u64) {
    c_signature_record(builder, #char "I", type.rank, type.rank_known, type.width,
        type.is_signed, type.special_kind, type.enum_scoped, type.enum_fixed, bits);
    owner := ifx type.type_owner then type.type_owner else cast(*Declaration) type.enum_owner;
    c_append_declaration_signature(builder, owner);
}

c_append_scalar_signature :: (
    generation: *Generator_State,
    builder: *String_Builder,
    value: C_Integer_Result,
) {
    c_signature_record(builder, #char "V", value.status, value.is_float, value.is_pointer,
        value.is_string, value.is_null_pointer_constant);
    if value.is_float {
        c_signature_record(builder, #char "F", value.float_width, value.float_bits);
        c_append_declaration_signature(builder, value.float_type_owner);
    } else if value.is_pointer {
        owner_name := ifx value.pointer_type_owner then value.pointer_type_owner.name else "";
        rendered_name := ifx value.pointer_type_owner
            then value.pointer_type_owner.output_name
            else value.pointer_rendered_name;
        pointer_size := ifx value.pointer_type then value.pointer_type.size else -1;
        c_signature_record(builder, #char "P", owner_name, rendered_name, pointer_size,
            value.pointer_qualifier_signature, value.pointer_is_null, value.is_address,
            value.address_is_function, value.address_displacement, value.address_bits);
        c_append_declaration_signature(builder, value.address_declaration);
    } else if value.is_string {
        c_signature_record(builder, #char "S", value.string_value);
    } else if value.status == .VALUE {
        c_append_integer_signature(builder, value.value.type, value.value.bits);
    }
    if value.source_declaration c_append_declaration_signature(builder, value.source_declaration);
    if value.source_signature c_signature_record(builder, #char "X", value.source_signature);
    if builder.failed && generation.success
        report_error(generation, "Bindings_Generator: could not capture C expression meaning.");
}

c_authored_macro_expansion_value :: (
    generation: *Generator_State,
    macro: *Effective_Macro,
    bindings: *Current_Bindings,
) -> C_Integer_Result {
    if !macro || !macro.declaration return .{status = .INVALID};
    info := info_of(generation, macro.declaration);
    if !info {
        report_error(generation, "Bindings_Generator: source macro % lost its operation receipt.", macro.name);
        return .{status = .INVALID};
    }
    declaration := macro.declaration;
    expected := ifx info.enum_source_type.width then *info.enum_source_type else null;
    if info.enum_projection_member {
        member := info.enum_projection_member;
        member_info := info_of(generation, member);
        if !member_info {
            report_error(generation, "Bindings_Generator: generated enum projection lost its member receipt.");
            return .{status = .INVALID};
        }
        if !source_projection_matches(generation, member_info, member.expression) {
            declaration = member;
            expected = ifx member_info.enum_source_type.width
                then *member_info.enum_source_type else null;
        }
    }
    value := prepare_authored_scalar_value(generation, declaration, bindings, expected);
    if value.status != .VALUE return value;
    value.source_declaration = declaration;
    if macro.function_like return .{status = .INVALID};
    c_source_token_range_view(generation, macro.replacement_tokens);
    if !generation.success return .{status = .INVALID};
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    c_append_source_token_signature(generation, *signature, macro);
    c_append_scalar_signature(generation, *signature, value);
    value.source_signature = operation_builder_string(generation, *signature);
    if !generation.success return .{status = .INVALID};
    return value;
}

// Admit a function-like identity wrapper only as a compound literal's type
// head. The captured definition must be exactly `(parameter) (parameter)`;
// arbitrary substitution, stringification and pasting remain unsupported.
c_compound_type_forwarder :: (
    generation: *Generator_State,
    definition: *Effective_Macro,
    invocation: [] Macro_Token,
    first: s64,
) -> s64 {
    if first + 3 >= invocation.count || invocation[first].text != "(" return 0;
    last := first + 1;
    while last < invocation.count && (invocation[last].kind == .Identifier || invocation[last].kind == .Keyword) {
        last += 1;
    }
    if last <= first + 1 || last + 1 >= invocation.count
        || invocation[last].text != ")" || invocation[last + 1].text != "{"
        return 0;
    recipe := c_source_token_range_view(generation, definition.replacement_tokens);
    if recipe.count != 6 || recipe[0].text != "(" || recipe[1].kind != .Identifier
        || recipe[2].text != ")" || recipe[3].text != "(" || recipe[4].text != recipe[1].text
        || recipe[5].text != ")"
        return 0;
    return last + 1;
}

// Substitute a fixed-arity invocation, preserving preprocessing token
// boundaries. Prescan used arguments once, then rescan the substituted body
// on the normal stack. Never evaluate an argument as an expression here.
c_substitute_function_macro :: (
    generation: *Generator_State,
    recipe: [] Macro_Token,
    frames: [] Macro_Expansion_Frame,
    bindings: *Current_Bindings,
    signature: *String_Builder,
    result: *[..] Macro_Token,
) -> bool {
    if recipe.count < 2 || recipe[0].text != "(" return false;
    Argument :: struct {
        tokens: [] Macro_Token;
        needs_prescan: bool;
        expanded: [..] Macro_Token;
    }
    caller := *frames[frames.count - 1];
    arguments: [..] Argument;
    arguments.allocator = generation.allocator;
    defer array_free(arguments);
    defer for arguments array_free(it.expanded);
    position := caller.position + 1;
    parameter := 1;
    while parameter < recipe.count && recipe[parameter].kind == .Identifier {
        start := position;
        argument: Argument;
        depth := 0;
        while position < caller.tokens.count {
            token := caller.tokens[position];
            if token.text == "(" depth += 1;
            else if token.text == ")" {
                if depth == 0 break;
                depth -= 1;
            } else if token.text == "," && depth == 0 break;
            if token.kind == .Identifier && !token.macro_disabled
                && (token.initializer_macro || c_effective_macro(generation, token.text)) {
                // A captured initializer or pragma may predate the final dictionary.
                if !frames[0].name return false;
                argument.needs_prescan = true;
            }
            position += 1;
        }
        if position >= caller.tokens.count || parameter + 1 >= recipe.count return false;
        if caller.tokens[position].text != recipe[parameter + 1].text return false;
        argument.tokens = array_view(caller.tokens, start, position - start);
        array_add(*arguments, argument);
        parameter += 1;
        if recipe[parameter].text == ")" break;
        parameter += 1;
        position += 1;
    }
    if parameter >= recipe.count || recipe[parameter].text != ")"
        || position >= caller.tokens.count || caller.tokens[position].text != ")" return false;
    caller.position = position + 1;
    for i: parameter + 1..recipe.count - 1 {
        token := recipe[i];
        if token.text == "#" || token.text == "##" || token.text == "%:" || token.text == "%:%:" return false;
        replaced := false;
        if token.kind == .Identifier {
            for * argument: arguments {
                if token.text != recipe[1 + 2 * it_index].text continue;
                if argument.needs_prescan {
                    argument.expanded.allocator = generation.allocator;
                    scanned := expand_c_token_sequence(
                        generation, argument.tokens, "", *argument.expanded, bindings,
                        record_signature = signature != null, prescan_parents = frames,
                    );
                    if scanned.status != .VALUE return false;
                    if signature c_signature_record(signature, #char "P", scanned.source_signature);
                    argument.tokens = argument.expanded;
                    argument.needs_prescan = false;
                }
                for argument.tokens array_add(result, it);
                replaced = true;
                break;
            }
        }
        if !replaced array_add(result, token);
    }
    return true;
}

// Token-only consumers (type names, pragmas and lexical queries) need no
// provenance string. Semantic consumers request it for demand validation.
expand_c_macro_tokens :: (
    generation: *Generator_State,
    macro: *Effective_Macro,
    output: *[..] Macro_Token,
    bindings: *Current_Bindings = null,
    compound_type_forwarding := false,
    record_signature := false,
) -> C_Integer_Result {
    if !generation.success || !macro return .{status = .INVALID};
    if macro.declaration {
        info := info_of(generation, macro.declaration);
        if !info {
            report_error(generation, "Bindings_Generator: source macro % lost its operation receipt.", macro.name);
            return .{status = .INVALID};
        }
        root_edited := !source_projection_matches(generation, info, macro.declaration.expression);
        member_edited: bool;
        if info.enum_projection_member {
            member := info.enum_projection_member;
            if c_enum_member_is_current(member) {
                member_info := info_of(generation, member);
                if !member_info {
                    report_error(generation, "Bindings_Generator: generated enum projection lost its member receipt.");
                    return .{status = .INVALID};
                }
                member_edited = !source_projection_matches(generation, member_info, member.expression);
            }
        }
        if root_edited || member_edited {
            value := c_authored_macro_expansion_value(generation, macro, bindings);
            if value.status != .VALUE return value;
            array_add(output, .{kind = .Literal, has_scalar_value = true, scalar_value = value});
            return .{status = .VALUE};
        }
    }
    if macro.function_like return .{status = .INVALID};
    root_tokens := c_source_token_range_view(generation, macro.replacement_tokens);
    if !generation.success return .{status = .INVALID};
    return expand_c_token_sequence(
        generation, root_tokens, macro.name, output, bindings, compound_type_forwarding, record_signature,
    );
}

c_has_expandable_identifier :: (tokens: [] Macro_Token) -> bool {
    for * tokens if (it.kind == .Identifier || it.kind == .Keyword) && !it.macro_disabled return true;
    return false;
}

expand_c_token_sequence :: (
    generation: *Generator_State,
    source_tokens: [] Macro_Token,
    root_name: string,
    output: *[..] Macro_Token,
    bindings: *Current_Bindings = null,
    compound_type_forwarding := false,
    record_signature := false,
    prescan_parents: [] Macro_Expansion_Frame = .{},
) -> C_Integer_Result {
    if !generation.success return .{status = .INVALID};
    frames: [..] Macro_Expansion_Frame;
    frames.allocator = generation.allocator;
    signature: String_Builder;
    signature.allocator = generation.allocator;
    defer free_buffers(*signature);
    if record_signature && root_name {
        root_definition := c_effective_macro(generation, root_name);
        if root_definition c_append_source_token_signature(generation, *signature, root_definition);
    }
    defer array_free(frames);
    defer for frames array_free(it.substitution);
    if c_has_expandable_identifier(source_tokens) {
        array_add(*frames, .{name = root_name, tokens = source_tokens, position = 0});
    } else {
        for source_tokens array_add(output, it);
    }
    result: C_Integer_Result;
    result.status = .VALUE;
    while frames.count && generation.success {
        frame_index := frames.count - 1;
        if frames[frame_index].position >= frames[frame_index].tokens.count {
            c_pop_macro_expansion_frame(*frames);
            continue;
        }
        frame := *frames[frame_index];
        token := frame.tokens[frame.position];
        frame.position += 1;
        if token.kind == .Keyword && !token.macro_disabled && c_effective_macro(generation, token.text)
            return .{.UNSUPPORTED, reason = format_operation_string(generation, "macro replaces keyword %", token.text)};
        if token.macro_lookup == .UNPROVEN return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "cannot prove nested macro % at this initializer", token.text,
        )};
        if token.kind == .Identifier && !token.macro_disabled {
            definition := ifx token.macro_lookup == .INVOCATION then *generation.parse.initializer_macros[token.initializer_macro - 1]
                else c_effective_macro(generation, token.text);
            if definition {
                if prescan_parents.count {
                    // A closed object replacement cannot introduce another name,
                    // require caller tokens, or recursively start a prescan.
                    if definition.function_like return .{status = .UNSUPPORTED};
                    for prescan_parents if it.name == definition.name return .{status = .UNSUPPORTED};
                    replacement := c_source_token_range_view(generation, definition.replacement_tokens);
                    for * replacement if !c_token_is_closed(it) || it.text == "##" || it.text == "%:%:"
                        return .{status = .UNSUPPORTED};
                }
                active := false;
                for frames if it.name == definition.name { active = true; break; }
                if active {
                    // Preprocessing suppresses an active name; ordinary C lookup sees it afterward.
                    token.macro_disabled = true;
                    array_add(output, token);
                    continue;
                }
                if definition.function_like {
                    // A replacement ending in a macro name can consume caller
                    // tokens. Look at the first unexpanded token only; a later
                    // macro that produces "(" does not create an invocation.
                    caller_index := frame_index;
                    while caller_index > 0 && frames[caller_index].position == frames[caller_index].tokens.count
                        caller_index -= 1;
                    caller := *frames[caller_index];
                    if caller.position < caller.tokens.count && caller.tokens[caller.position].text == "(" {
                        // Suppression and definition provenance were checked on
                        // the original stack. The close must be in the caller's
                        // frame, so the exhausted expansions do not suppress
                        // names during argument prescan or replacement rescanning.
                        while frames.count - 1 > caller_index c_pop_macro_expansion_frame(*frames);
                        frame = *frames[caller_index];
                        recipe := c_source_token_range_view(generation, definition.replacement_tokens);
                        if record_signature c_append_source_token_signature(generation, *signature, definition);
                        if compound_type_forwarding {
                            end := c_compound_type_forwarder(generation, definition, frame.tokens, frame.position);
                            if end {
                                forwarded := array_view(frame.tokens, frame.position, end - frame.position);
                                frame.position = end;
                                array_add(*frames, .{name = definition.name, tokens = forwarded, position = 0});
                                continue;
                            }
                        }
                        invocation: Macro_Expansion_Frame;
                        invocation.name = definition.name;
                        invocation.substitution.allocator = generation.allocator;
                        if !c_substitute_function_macro(
                            generation, recipe, frames, bindings, ifx record_signature then *signature else null,
                            *invocation.substitution,
                        ) {
                            array_free(invocation.substitution);
                            result = .{.UNSUPPORTED, reason = format_operation_string(generation, "unsupported argument substitution in function-like macro %", token.text)};
                            break;
                        }
                        invocation.tokens = invocation.substitution;
                        array_add(*frames, invocation);
                        continue;
                    }
                } else {
                    if definition.declaration {
                        info := info_of(generation, definition.declaration);
                        if !info {
                            result = .{status = .INVALID};
                            report_error(generation, "Bindings_Generator: source macro % lost its operation receipt.", definition.name);
                            break;
                        }
                        edited := !source_projection_matches(generation, info, definition.declaration.expression);
                        member := info.enum_projection_member;
                        if !edited && c_enum_member_is_current(member) {
                            member_info := info_of(generation, member);
                            if !member_info {
                                result = .{status = .INVALID};
                                report_error(generation, "Bindings_Generator: generated enum projection lost its member receipt.");
                                break;
                            }
                            edited = !source_projection_matches(generation, member_info, member.expression);
                        }
                        if edited && bindings && definition.declaration.expression
                            && definition.declaration.expression.kind == .IDENTIFIER
                        {
                            alias := current_bindings_resolve_declaration(bindings, definition.declaration);
                            if alias.status == .ALLOCATION_FAILED {
                                report_error(generation, alias.cause);
                                break;
                            }
                            if alias.status == .FOUND && alias.declaration.kind == .TYPEDEF
                                && !alias.declaration.parent && alias.declaration.name
                            {
                                // A replaced typedef alias contributes a type token,
                                // not an authored integer literal. Require its C name
                                // to select exactly this owner before substitution.
                                selected := current_bindings_lookup_name(bindings, alias.declaration.name);
                                if selected.status == .FOUND && selected.declaration == alias.declaration {
                                    if prescan_parents.count return .{status = .UNSUPPORTED};
                                    token.text = alias.declaration.name;
                                    if record_signature c_signature_record(*signature, #char "T", token.text);
                                    array_add(output, token);
                                    continue;
                                }
                            }
                        }
                        if edited {
                            value := c_authored_macro_expansion_value(generation, definition, bindings);
                            if value.status != .VALUE {
                                result = value;
                                break;
                            }
                            if record_signature {
                                c_signature_record(*signature, #char "A", value.source_signature);
                            }
                            array_add(output, .{kind = .Literal, has_scalar_value = true, scalar_value = value});
                            continue;
                        }
                    }
                    nested := c_source_token_range_view(generation, definition.replacement_tokens);
                    if !generation.success break;
                    if record_signature c_append_source_token_signature(generation, *signature, definition);
                    array_add(*frames, .{name = definition.name, tokens = nested, position = 0});
                    continue;
                }
            }
        }
        array_add(output, token);
    }
    if !generation.success return .{status = .INVALID};
    if record_signature result.source_signature = operation_builder_string(generation, *signature);
    if !generation.success return .{status = .INVALID};
    return result;
}

prepare_authored_scalar_value :: (
    generation: *Generator_State,
    declaration: *Declaration,
    bindings: *Current_Bindings,
    expected_integer_type: *C_Integer_Type = null,
) -> C_Integer_Result {
    // Only explicit scalar raw syntax supplies a typed operand to
    // unchanged C expressions; otherwise a numeric Declaration.type supplies
    // context. Other authored Jai text remains opaque output.
    if !declaration || !declaration.expression || declaration.expression.kind != .LITERAL
        return .{.UNSUPPORTED, reason = "an edited C macro is not a scalar Literal raw_value"};
    literal := cast(*Literal) declaration.expression;
    raw := literal.raw_value;
    if raw == "true" || raw == "false" {
        value_type := ifx expected_integer_type then expected_integer_type.* else generation.c_integer_profile.bool_type;
        return .{status = .VALUE, value = .{value_type, cast(u64) (raw == "true")}};
    }
    if begins_with(raw, "0h") {
        value := parse_jai_float_bit_literal(generation, raw);
        if value.status != .VALUE return value;
        if !c_float_format_is_admitted(generation, value.float_width)
            return .{.UNSUPPORTED, reason = "authored Jai floating bits do not match an admitted target C floating format"};
        return value;
    }
    if begins_with(raw, "#char \"") {
        character, ok := parse_jai_ascii_character(raw);
        if !ok return .{.UNSUPPORTED, reason = "authored #char replacement is not one admitted ASCII character"};
        char_type := ifx generation.c_integer_profile.is_cxx
            then generation.c_integer_profile.char_type
            else generation.c_integer_profile.signed_int_type;
        if expected_integer_type char_type = expected_integer_type.*;
        return .{status = .VALUE, value = .{char_type, cast(u64) character}};
    }
    ordinary_prefix := "cast(";
    truncating_prefix := "cast,trunc(";
    truncating := begins_with(raw, truncating_prefix);
    prefix := ifx truncating then truncating_prefix else ordinary_prefix;
    has_explicit_cast := begins_with(raw, prefix);
    target_name: string;
    value_text: string;
    if has_explicit_cast {
        close: s64 = -1;
        for index: prefix.count..raw.count - 1 {
            if raw[index] == #char ")" { close = index; break; }
        }
        if close <= prefix.count || close + 1 >= raw.count
            return .{.INVALID, reason = "malformed explicitly typed integer raw_value"};
        target_name = slice(raw, prefix.count, close - prefix.count);
        value_text = trim(slice(raw, close + 1, raw.count - close - 1));
    } else {
        if expected_integer_type {
            target_name = c_integer_type_name(expected_integer_type.*);
        } else if declaration.type {
            target_name = get_type_name(declaration.type);
        } else {
            return .{.UNSUPPORTED, reason = "an untyped authored raw integer has no numeric declaration type for C expression use"};
        }
        value_text = trim(raw);
        if !target_name
            return .{.UNSUPPORTED, reason = "an untyped authored raw integer has no numeric declaration type for C expression use"};
    }
    if !value_text return .{.INVALID, reason = "explicit integer raw_value has no operand"};

    sign: s64 = 1;
    if value_text[0] == #char "-" {
        sign = -1;
        value_text = trim(slice(value_text, 1, value_text.count - 1));
    } else if value_text[0] == #char "+" {
        value_text = trim(slice(value_text, 1, value_text.count - 1));
    }
    if !value_text return .{.INVALID, reason = "explicit integer raw_value has no digits"};
    float_width, float_owner := jai_float_type_for_raw_cast(generation, bindings, target_name);
    if float_width {
        if !c_float_format_is_admitted(generation, float_width)
            return .{.UNSUPPORTED, reason = "authored cast target uses a non-IEEE C floating format"};
        value := parse_jai_float_bit_literal(generation, value_text);
        if value.status == .VALUE {
            if !value.is_float return .{.INVALID, reason = "Jai floating bit literal has no floating representation"};
            if !c_float_format_is_admitted(generation, value.float_width)
                return .{.UNSUPPORTED, reason = "authored Jai floating bits do not match an admitted target C floating format"};
            if sign < 0 value.float_bits = c_float_negate(value.float_width, value.float_bits);
            converted := c_float_result_convert(value.float_width, value.float_bits, float_width, float_owner);
            return converted;
        }
        integer := parse_authored_integer_atom(
            generation, value_text, negative_operand = sign < 0,
        );
        if integer.status != .VALUE return .{integer.status, reason = integer.reason};
        if !c_float_format_is_admitted(generation, float_width)
            return .{.UNSUPPORTED, reason = "authored cast target uses a non-IEEE C floating format"};
        if sign < 0 {
            if integer.value.type.is_signed {
                signed := c_integer_signed_value(integer.value);
                if signed == S64_MIN
                    return .{.INVALID, reason = "authored signed-minimum negation overflows"};
                signed = -signed;
                integer.value.bits = cast,no_check(u64) signed;
            } else {
                if integer.value.bits > cast(u64) 0x8000000000000000
                    return .{.INVALID, reason = "negative authored integer raw_value exceeds the signed range"};
                integer.value.type.is_signed = true;
                integer.value.bits = ifx integer.value.bits == cast(u64) 0x8000000000000000
                    then cast,no_check(u64) S64_MIN
                    else cast,no_check(u64) (-cast(s64) integer.value.bits);
            }
        }
        return c_float_result_from_integer(float_width, integer.value, float_owner);
    }

    target: C_Integer_Type;
    target_result: C_Integer_Result;
    if !has_explicit_cast && expected_integer_type {
        target = expected_integer_type.*;
        target_result = .{status = .VALUE, value = .{type = target}};
    } else {
        target, target_result = jai_integer_type_for_raw_cast(generation, bindings, target_name);
    }
    if target_result.status != .VALUE return target_result;
    source := parse_authored_numeric_atom(
        generation, value_text, *target, negative_operand = sign < 0,
    );
        if source.status != .VALUE return .{source.status, reason = source.reason};
        if source.is_float {
            if sign < 0 source.float_bits = c_float_negate(source.float_width, source.float_bits);
            return c_float_to_integer(
                generation, source.float_width, source.float_bits, target, bindings,
            );
        }
    if sign < 0 && source.value.type.is_signed
        && c_integer_signed_value(source.value) == S64_MIN
    {
        return .{.INVALID, reason = "authored signed-minimum negation overflows"};
    }
    if source.value.type.is_signed source.value.bits = cast,no_check(u64) c_integer_signed_value(source.value);
    if sign < 0 {
        if source.value.bits > cast(u64) 0x8000000000000000
            return .{.INVALID, reason = "negative authored integer raw_value exceeds the signed range"};
        source.value.type = generation.c_integer_profile.signed_long_long_type;
        if source.value.bits == cast(u64) 0x8000000000000000 source.value.bits = cast,no_check(u64) S64_MIN;
        else source.value.bits = cast,no_check(u64) (-cast(s64) source.value.bits);
        source.value = c_integer_normalize(source.value);
    }
    source.value.type.enum_owner = null;
    source.value.type.enum_scoped = false;
    source.value.type.enum_fixed = false;

    if target.rank == .BOOL return .{status = .VALUE, value = .{target, cast(u64) (source.value.bits != 0)}};
    result: C_Integer_Value;
    result.type = target;
    if truncating {
        result.bits = source.value.bits & c_integer_mask(target.width);
    } else if target.is_signed {
        if source.value.type.is_signed {
            signed := c_integer_signed_value(source.value);
            if !c_integer_signed_fits(signed, target)
                return .{.INVALID, reason = "authored integer cast value is outside its signed target range"};
            result.bits = cast,no_check(u64) signed;
        } else {
            if source.value.bits > cast(u64) S64_MAX
                return .{.INVALID, reason = "authored integer cast value is outside its signed target range"};
            signed := cast(s64) source.value.bits;
            if !c_integer_signed_fits(signed, target)
                return .{.INVALID, reason = "authored integer cast value is outside its signed target range"};
            result.bits = cast(u64) signed;
        }
    } else {
        if source.value.type.is_signed && c_integer_signed_value(source.value) < 0
            return .{.INVALID, reason = "authored negative integer cast is outside its unsigned target range"};
        if !c_integer_fits(source.value.bits, target)
            return .{.INVALID, reason = "authored integer cast value is outside its unsigned target range"};
        result.bits = source.value.bits;
    }
    if target.enum_owner && !target.enum_fixed && generation.c_integer_profile.is_cxx
        && !c_integer_enum_value_in_range(generation, target.enum_owner, result, bindings)
    {
        if !generation.success return .{status = .INVALID};
        return .{.INVALID, reason = "authored integer cast is outside the value range of an unscoped enum"};
    }
    return .{status = .VALUE, value = result};
}

c_float_format_is_admitted :: (generation: *Generator_State, width: u8) -> bool {
    if width == 32 return generation.c_float_profile.binary32;
    if width == 64 return generation.c_float_profile.binary64;
    return false;
}

jai_float_type_for_raw_cast :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
) -> u8, *Declaration {
    if name == "float" return 32, null;
    if name == "float64" return 64, null;
    if !bindings return 0, null;
    lookup := current_bindings_resolve_type(bindings, name);
    if lookup.status == .ALLOCATION_FAILED {
        report_error(generation, lookup.cause);
        return 0, null;
    }
    if lookup.status != .FOUND || !lookup.declaration return 0, null;
    type := find_underlying_type(lookup.declaration.type);
    if type && type.number_flags & .FLOAT && (type.size == 4 || type.size == 8)
        return cast(u8) (type.size * 8), lookup.declaration;
    return 0, null;
}

parse_jai_ascii_character :: (raw: string) -> u8, bool {
    if raw.count < 9 || !ends_with(raw, "\"") return 0, false;
    body := slice(raw, 7, raw.count - 8);
    if body.count == 1 && body[0] != #char "\\" return body[0], body[0] < 128;
    if body.count == 2 && body[0] == #char "\\" {
        if body[1] == #char "n" return 10, true;
        if body[1] == #char "r" return 13, true;
        if body[1] == #char "t" return 9, true;
        if body[1] == #char "0" return 0, true;
        if body[1] == #char "\\" return #char "\\", true;
        if body[1] == #char "\"" return #char "\"", true;
        if body[1] == #char "'" return #char "'", true;
    }
    if begins_with(body, "\\x") {
        digits := slice(body, 2, body.count - 2);
        if !digits return 0, false;
        value: u64;
        for digits {
            digit, ok := c_digit_value(it, 16);
            if !ok || value > (127 - digit) / 16 return 0, false;
            value = value * 16 + digit;
        }
        return cast(u8) value, true;
    }
    return 0, false;
}

parse_authored_integer_atom :: (
    generation: *Generator_State,
    text: string,
    target_context: *C_Integer_Type = null,
    negative_operand := false,
) -> C_Integer_Result {
    if text == "(-9223372036854775807 - 1)" {
        return .{status = .VALUE, value = .{
            generation.c_integer_profile.signed_long_long_type,
            cast, no_check(u64) S64_MIN,
        }};
    }
    if text == "true" || text == "false" {
        return .{status = .VALUE, value = .{
            generation.c_integer_profile.bool_type,
            cast(u64) (text == "true"),
        }};
    }
    if begins_with(text, "#char ") {
        value, ok := parse_jai_ascii_character(text);
        if !ok return .{.INVALID, reason = "malformed or non-ASCII Jai #char atom"};
        type := generation.c_integer_profile.signed_int_type;
        if target_context && target_context.rank != .BOOL type = target_context.*;
        type.width = 64;
        type.rank_known = false;
        type.enum_owner = null;
        type.enum_scoped = false;
        type.enum_fixed = false;
        type.type_owner = null;
        return .{status = .VALUE, value = .{type, cast(u64) value}};
    }
    base: u64 = 10;
    position: s64;
    if begins_with(text, "0x") || begins_with(text, "0X") {
        base = 16;
        position = 2;
    } else if begins_with(text, "0b") || begins_with(text, "0B") {
        base = 2;
        position = 2;
    }
    if position >= text.count
        return .{.INVALID, reason = "authored Jai integer atom has no digits"};
    magnitude: u64;
    for index: position..text.count - 1 {
        character := text[index];
        if character == #char "_" {
            previous_valid: bool;
            next_valid: bool;
            if index > position {
                previous_digit, previous_is_digit := c_digit_value(text[index - 1], base);
                previous_valid = previous_is_digit;
            }
            if index + 1 < text.count {
                next_digit, next_is_digit := c_digit_value(text[index + 1], base);
                next_valid = next_is_digit;
            }
            if !previous_valid || !next_valid
                return .{.INVALID, reason = "misplaced separator in authored Jai integer atom"};
            continue;
        }
        digit, valid := c_digit_value(character, base);
        if !valid return .{.INVALID, reason = "invalid digit in authored Jai integer atom"};
        if magnitude > (U64_MAX - digit) / base
            return .{.INVALID, reason = "authored Jai integer atom exceeds 64 bits"};
        magnitude = magnitude * base + digit;
    }
    type: C_Integer_Type;
    if target_context && target_context.rank != .BOOL {
        type = target_context.*;
        if type.is_signed && magnitude > cast(u64) S64_MAX
            && !(negative_operand && magnitude == cast(u64) 0x8000000000000000)
        {
            return .{.INVALID, reason = "authored Jai integer atom is outside its signed contextual range"};
        }
    } else {
        if magnitude > cast(u64) S64_MAX
            && !(negative_operand && magnitude == cast(u64) 0x8000000000000000)
        {
            return .{.INVALID, reason = "authored Jai integer atom has no default signed 64-bit representation"};
        }
        type = generation.c_integer_profile.signed_long_long_type;
    }
    type.width = 64;
    type.rank_known = false;
    type.enum_owner = null;
    type.enum_scoped = false;
    type.enum_fixed = false;
    type.type_owner = null;
    type.has_enum_promotion = false;
    return .{status = .VALUE, value = .{type, magnitude}};
}

parse_authored_numeric_atom :: (
    generation: *Generator_State,
    text: string,
    target_context: *C_Integer_Type = null,
    negative_operand := false,
) -> C_Integer_Result {
    value := parse_jai_float_bit_literal(generation, text);
    if value.status == .VALUE {
        if !c_float_format_is_admitted(generation, value.float_width)
            return .{.UNSUPPORTED, reason = "authored Jai floating bits do not match an admitted target C floating format"};
        return value;
    }
    if begins_with(text, "0h") return value;
    return parse_authored_integer_atom(
        generation, text, target_context, negative_operand,
    );
}

parse_jai_float_bit_literal :: (generation: *Generator_State, raw: string) -> C_Integer_Result {
    if !begins_with(raw, "0h") return .{status = .NOT_INTEGER};
    digits := slice(raw, 2, raw.count - 2);
    if digits.count != 8 && digits.count != 16
        return .{.INVALID, reason = "Jai floating bit literal must contain 32 or 64 bits"};
    bits: u64;
    for digits {
        digit, valid := c_digit_value(it, 16);
        if !valid return .{.INVALID, reason = "Jai floating bit literal has a non-hexadecimal digit"};
        bits = (bits << 4) | digit;
    }
    result: C_Integer_Result;
    result.status = .VALUE;
    result.is_float = true;
    if digits.count == 8 {
        result.float_width = 32;
        result.float_bits = cast(u32) bits;
    } else {
        result.float_width = 64;
        result.float_bits = bits;
    }
    return result;
}

jai_integer_type_for_raw_cast :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
) -> C_Integer_Type, C_Integer_Result {
    if name == "bool" return generation.c_integer_profile.bool_type, .{status = .VALUE};
    direct: C_Integer_Type;
    if name == "s8" direct = .{rank = .CHAR, width = 8, is_signed = true};
    else if name == "u8" direct = .{rank = .CHAR, width = 8};
    else if name == "s16" direct = .{rank = .SHORT, width = 16, is_signed = true};
    else if name == "u16" direct = .{rank = .SHORT, width = 16};
    else if name == "s32" direct = generation.c_integer_profile.signed_int_type;
    else if name == "u32" direct = generation.c_integer_profile.unsigned_int_type;
    else if name == "s64" direct = generation.c_integer_profile.signed_long_long_type;
    else if name == "u64" direct = generation.c_integer_profile.unsigned_long_long_type;
    else {
        if !bindings
            return .{}, .{.UNSUPPORTED, reason = "authored cast target is not an admitted physical Jai integer"};
        lookup := current_bindings_resolve_type(bindings, name);
        if lookup.status == .ALLOCATION_FAILED {
            report_error(generation, lookup.cause);
            return .{}, .{status = .INVALID};
        }
        if lookup.status != .FOUND || !lookup.declaration
            return .{}, .{.UNSUPPORTED, reason = "authored cast target has no unique current Jai type owner"};
        owner := lookup.declaration;
        if owner.kind == .ENUM {
            for generation.parse.source_types.rows {
                source_declaration := find_by_usr(generation, it.usr);
                if source_declaration != owner || it.kind != .EnumDecl continue;
                enum_result := c_integer_enum_type_from_cursor(generation, it.cursor, bindings);
                if enum_result.status == .VALUE {
                    result := enum_result.value.type;
                    result.type_owner = owner;
                    return result, .{status = .VALUE};
                }
                return .{}, enum_result;
            }
            type := find_underlying_type(owner.type);
            if !type || type.size <= 0 || type.size > 8 || type.number_flags & .FLOAT
                return .{}, .{.UNSUPPORTED, reason = "authored enum cast target has no admitted integer backing"};
            direct.width = cast(u8) (type.size * 8);
            direct.is_signed = (type.number_flags & .SIGNED) != 0;
            direct.rank = ifx direct.width <= 8 then .CHAR
                else ifx direct.width <= 16 then .SHORT
                else ifx direct.width <= 32 then .INT
                else .LONG_LONG;
            direct.enum_owner = cast(*Enum) owner;
            direct.enum_fixed = true;
            direct.type_owner = owner;
            return direct, .{status = .VALUE};
        }
        type := find_underlying_type(owner.type);
        if !type || type.size <= 0 || type.size > 8 || type.number_flags & .FLOAT
            return .{}, .{.UNSUPPORTED, reason = "authored cast target is not an admitted integer type"};
        if type.type_of_enum {
            enum_owner := type.type_of_enum;
            for generation.parse.source_types.rows {
                source_declaration := find_by_usr(generation, it.usr);
                if source_declaration != cast(*Declaration) enum_owner || it.kind != .EnumDecl continue;
                enum_result := c_integer_enum_type_from_cursor(generation, it.cursor, bindings);
                if enum_result.status != .VALUE return .{}, enum_result;
                result := enum_result.value.type;
                result.type_owner = owner;
                return result, .{status = .VALUE};
            }
            direct.width = cast(u8) (type.size * 8);
            direct.is_signed = (type.number_flags & .SIGNED) != 0;
            direct.rank = ifx direct.width <= 8 then .CHAR
                else ifx direct.width <= 16 then .SHORT
                else ifx direct.width <= 32 then .INT
                else .LONG_LONG;
            direct.enum_owner = enum_owner;
            direct.enum_fixed = true;
            direct.type_owner = owner;
            return direct, .{status = .VALUE};
        }
        direct.width = cast(u8) (type.size * 8);
        direct.is_signed = (type.number_flags & .SIGNED) != 0;
        direct.rank = ifx direct.width <= 8 then .CHAR
            else ifx direct.width <= 16 then .SHORT
            else ifx direct.width <= 32 then .INT
            else .LONG_LONG;
        direct.type_owner = owner;
    }
    return direct, .{status = .VALUE};
}

c_workspace_init :: (
    generation: *Generator_State,
    workspace: *C_Expression_Workspace,
    source_context: C_Source_Context = .{},
) {
    workspace.generation = generation;
    workspace.source_context = source_context;
    workspace.nodes.allocator = generation.allocator;
    workspace.node_types.allocator = generation.allocator;
    workspace.operands.allocator = generation.allocator;
    workspace.operators.allocator = generation.allocator;
}

c_workspace_dispose :: (workspace: *C_Expression_Workspace) {
    if !workspace return;
    array_free(workspace.nodes);
    array_free(workspace.node_types);
    array_free(workspace.operands);
    array_free(workspace.operators);
    workspace.* = .{};
}

add_c_expression_node :: (
    workspace: *C_Expression_Workspace,
    node: C_Expression_Node,
) -> index: C_Recipe_Index, success: bool {
    if !workspace.generation.success return .{}, false;
    array_add(*workspace.nodes, node);
    array_add(*workspace.node_types, .{.UNSUPPORTED, reason = "C expression type has not been checked"});
    return .{workspace.nodes.count - 1}, true;
}

push_c_operator :: (workspace: *C_Expression_Workspace, frame: C_Operator_Frame) -> bool {
    if !workspace.generation.success return false;
    array_add(*workspace.operators, frame);
    return true;
}

c_designator_name :: (tokens: [] Macro_Token, first: s64, last: s64) -> string {
    builder: String_Builder;
    defer free_buffers(*builder);
    for i: first..last - 1 {
        token := tokens[i];
        if i > first {
            previous := tokens[i - 1];
            if token.text != "::" && previous.text != "::" append(*builder, " ");
        }
        append(*builder, token.text);
    }
    return finish_builder_with_allocator(*builder, temp);
}

// System scalar typedefs need not appear in the generated graph. Explicitly
// requested system types and user types still depend on their emitted owner.
c_scalar_type_requires_emitted_owner :: (generation: *Generator_State, row: *Source_Type_Row, name: string) -> bool {
    return is_user_cursor(generation, row.cursor)
        || array_find(generation.generator.options.system_types_to_include, name);
}

c_integer_designator_known :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> bool {
    pointer_designator, is_pointer := c_parse_pointer_designator(generation, name);
    defer array_free(pointer_designator.levels);
    if is_pointer {
        base := c_strip_type_qualifiers(pointer_designator.base_name);
        keyword := c_keyword_type(generation, base);
        if keyword.status == .FOUND || c_extended_scalar_type_reason(base) return true;
        tag_prefix: s64;
        if begins_with(base, "enum ") || begins_with(base, "class ") tag_prefix = 5;
        else if begins_with(base, "struct ") || begins_with(base, "union ") tag_prefix = 7;
        candidate := ifx tag_prefix > 0 then slice(base, tag_prefix, base.count - tag_prefix) else base;
        row := ifx tag_prefix > 0
            then source_type_lookup_tag(generation, *generation.parse.source_types, candidate, lookup_scope)
            else source_type_lookup(generation, *generation.parse.source_types, candidate, lookup_scope);
        if row.status == .AMBIGUOUS {
            report_error(generation, "Bindings_Generator: pointer type designator % has multiple source owners.", name);
            return false;
        }
        if row.status == .FOUND && row.source_owner {
            if row.source_owner.kind == .StructDecl || row.source_owner.kind == .UnionDecl
                || row.source_owner.kind == .ClassDecl || row.source_owner.kind == .EnumDecl
            {
                return true;
            }
            if row.source_owner.kind == .TypedefDecl || row.source_owner.kind == .TypeAliasDecl {
                underlying := clang_getCanonicalType(
                    clang_getTypedefDeclUnderlyingType(row.source_owner.cursor),
                );
                return underlying.kind == .Pointer || underlying.kind == .FunctionProto
                    || underlying.kind == .FunctionNoProto || underlying.kind == .Record
                    || underlying.kind == .Enum;
            }
        }
        if bindings {
            current := current_bindings_resolve_type(bindings, candidate);
            if current.status == .ALLOCATION_FAILED report_error(generation, current.cause);
            return current.status == .FOUND && current.declaration && current.declaration.type;
        }
        return false;
    }
    name = c_strip_type_qualifiers(name);
    if c_extended_scalar_type_reason(name) return true;
    keyword := c_keyword_type(generation, name);
    if keyword.status == .FOUND return true;
    is_enum_tag := begins_with(name, "enum ");
    candidate := ifx is_enum_tag then slice(name, 5, name.count - 5) else name;
    source := ifx is_enum_tag
        then source_type_lookup_enum_tag(generation, *generation.parse.source_types, candidate, lookup_scope)
        else source_type_lookup(generation, *generation.parse.source_types, candidate, lookup_scope);
    if source.status == .AMBIGUOUS {
        report_error(generation, "Bindings_Generator: scalar type designator % has multiple source owners.", name);
        return false;
    }
    if source.status != .FOUND return false;
    row := source.source_owner;
    if !row return false;
    if !contains(candidate, "::") && !source_type_is_global_unqualified(row, candidate) return false;
    if row.kind == .EnumDecl return true;
    if row.kind != .TypedefDecl && row.kind != .TypeAliasDecl return false;
    if bindings && c_scalar_type_requires_emitted_owner(generation, row, candidate) {
        current := current_bindings_resolve_type(bindings, candidate);
        if current.status == .ALLOCATION_FAILED report_error(generation, current.cause);
        // Recognize a requested but not yet admitted typedef as syntax so
        // its cast contributes a demand. Evaluation still needs the owner.
        if current.status == .ABSENT && array_find(generation.generator.options.system_types_to_include, candidate)
            return true;
        if current.status != .FOUND || !current.declaration return false;
        type := find_underlying_type(current.declaration.type);
        if type && type.pointer_to return true;
        return type && type.size > 0 && !type.pointer_to && !type.array_element_type
            && (type.number_flags & (.FLOAT | ._8BIT | ._16BIT | ._32BIT | ._64BIT)) != 0;
    }
    underlying := clang_getTypedefDeclUnderlyingType(row.cursor);
    underlying = clang_getCanonicalType(underlying);
    if underlying.kind == .Pointer return true;
    if underlying.kind == .Float || underlying.kind == .Double || underlying.kind == .LongDouble return true;
    _, ok := c_integer_type_from_cx(generation, underlying);
    return ok;
}

c_new_private_ctype :: (generation: *Generator_State) -> *CType {
    if !generation.success return null;
    result := New(CType, allocator = generation.allocator);
    if !result {
        report_error(generation, "Bindings_Generator: could not allocate a private pointer CType.");
        return null;
    }
    array_add(*generation.private_pointer_types, result);
    return result;
}

c_new_private_pointer_type :: (
    generation: *Generator_State,
    pointee: *CType,
    qualifiers: C_Pointer_Qualifiers,
) -> *CType {
    if !pointee return null;
    result := c_new_private_ctype(generation);
    if !result return null;
    result.pointer_to = pointee;
    result.size = cast(s64) (generation.c_integer_profile.pointer_width / 8);
    result.alignment = generation.c_integer_profile.pointer_alignment;
    result.is_const = qualifiers.is_const;
    return result;
}

// These tokens have already been preprocessed. Re-expanding a type here
// would reinterpret earlier defaults using the final macro dictionary.
c_type_designator_ahead :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    tokens: [] Macro_Token,
    start: s64,
    lookup_scope: string = "",
) -> s64, string {
    end := start;
    while end < tokens.count {
        token := tokens[end];
        if token.text == "(" || token.text == "{" break;
        if token.kind != .Identifier && token.kind != .Keyword
            && token.text != "::" && token.text != "*"
        {
            return start, "";
        }
        end += 1;
    }
    if end == start || end >= tokens.count return start, "";
    name := c_designator_name(tokens, start, end);
    if c_integer_designator_known(generation, bindings, name, lookup_scope) return end, name;
    enum_tag := begins_with(name, "enum ");
    lookup_name := ifx enum_tag then slice(name, 5, name.count - 5) else name;
    row := ifx enum_tag
        then source_type_lookup_enum_tag(generation, *generation.parse.source_types, lookup_name, lookup_scope)
        else source_type_lookup(generation, *generation.parse.source_types, lookup_name, lookup_scope);
    if row.status == .FOUND return end, name;
    return start, "";
}

c_cast_type_ahead :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    tokens: [] Macro_Token,
    start: s64,
    lookup_scope: string = "",
) -> s64, string {
    end := start + 1;
    while end < tokens.count && tokens[end].text != ")" {
        token := tokens[end];
        if token.kind != .Identifier && token.kind != .Keyword
            && token.text != "::" && token.text != "*"
        {
            return start, "";
        }
        end += 1;
    }
    if end >= tokens.count || end == start + 1 return start, "";
    name := c_designator_name(tokens, start + 1, end);
    if !c_integer_designator_known(generation, bindings, name, lookup_scope) return start, "";
    return end + 1, name;
}

c_binary_precedence :: (operation: string) -> s64 {
    if operation == {
        case "||"; return 2;
        case "&&"; return 3;
        case "|"; return 4;
        case "^"; return 5;
        case "&"; return 6;
        case "=="; return 7;
        case "!="; return 7;
        case "<"; return 8;
        case ">"; return 8;
        case "<="; return 8;
        case ">="; return 8;
        case "<<"; return 9;
        case ">>"; return 9;
        case "+"; return 10;
        case "-"; return 10;
        case "*"; return 11;
        case "/"; return 11;
        case "%"; return 11;
    }
    return -1;
}

c_recipe_offset :: (index: C_Recipe_Index) -> s64 {
    return index.value;
}

c_apply_operator :: (workspace: *C_Expression_Workspace, frame: C_Operator_Frame) -> bool {
    if frame.kind == .UNARY || frame.kind == .CAST {
        if !workspace.operands.count return false;
        operand := workspace.operands[workspace.operands.count - 1];
        workspace.operands.count -= 1;
        node_kind: C_Expression_Node_Kind = ifx frame.kind == .CAST then .CAST
            else ifx frame.operation == "&" then .ADDRESS else .UNARY;
        node, added := add_c_expression_node(workspace, .{
            kind = node_kind,
            text = ifx frame.kind == .CAST then frame.type_name else frame.operation,
            left = operand,
            list_initialization = frame.list_initialization,
            selected_type = frame.selected_type,
        });
        if !added return false;
        array_add(*workspace.operands, node);
        return true;
    }
    if frame.kind == .CONDITIONAL_ELSE {
        if !workspace.operands.count return false;
        otherwise := workspace.operands[workspace.operands.count - 1];
        workspace.operands.count -= 1;
        node, added := add_c_expression_node(workspace, .{
            kind = .CONDITIONAL,
            text = "?:",
            left = frame.condition,
            right = frame.middle,
            third = otherwise,
        });
        if !added return false;
        array_add(*workspace.operands, node);
        return true;
    }
    if frame.kind != .BINARY || workspace.operands.count < 2 return false;
    right := workspace.operands[workspace.operands.count - 1];
    left := workspace.operands[workspace.operands.count - 2];
    workspace.operands.count -= 2;
    node, added := add_c_expression_node(workspace, .{kind = .BINARY, text = frame.operation, left = left, right = right});
    if !added return false;
    array_add(*workspace.operands, node);
    return true;
}

c_apply_pending_until_marker :: (workspace: *C_Expression_Workspace) -> bool {
    while workspace.operators.count {
        frame := workspace.operators[workspace.operators.count - 1];
        if frame.kind == .GROUP || frame.kind == .FUNCTIONAL || frame.kind == .LIST
            || frame.kind == .CONDITIONAL_QUESTION
        {
            return true;
        }
        workspace.operators.count -= 1;
        if !c_apply_operator(workspace, frame) return false;
    }
    return false;
}

c_finish_delimiter :: (workspace: *C_Expression_Workspace, close: string) -> bool {
    if !workspace.operators.count return false;
    marker := workspace.operators[workspace.operators.count - 1];
    if marker.kind == .GROUP {
        if close != ")" || workspace.operands.count != marker.operand_base + 1 return false;
        workspace.operators.count -= 1;
        operand := workspace.operands[workspace.operands.count - 1];
        workspace.operands.count -= 1;
        node, added := add_c_expression_node(workspace, .{kind = .GROUP, left = operand});
        if !added return false;
        array_add(*workspace.operands, node);
        return true;
    }
    if marker.kind != .FUNCTIONAL && marker.kind != .LIST return false;
    expected_close := ifx marker.kind == .FUNCTIONAL then ")" else "}";
    if close != expected_close || workspace.operands.count != marker.operand_base + 1 return false;
    workspace.operators.count -= 1;
    return c_apply_operator(workspace, .{
        kind = .CAST,
        type_name = marker.type_name,
        list_initialization = marker.kind == .LIST,
        selected_type = marker.selected_type,
    });
}

// A published macro has global lookup, not the lexical context at the
// definition. An unadorned C++ tag can be hidden by an object of the same
// name; require an explicit tag or an actual typedef/alias. Never resolve a
// value here: sizeof an expression need not evaluate it.
c_named_type_size :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    name: string, tag: string, array_element: bool,
) -> u64 {
    types := *generation.parse.source_types;
    source := ifx tag then source_type_lookup_tag(generation, types, name)
        else source_type_lookup(generation, types, name);
    row := source.source_owner;
    if source.status != .FOUND || !source_type_is_global_unqualified(row, name) return 0;
    if !tag {
        if row.kind != .TypedefDecl && row.kind != .TypeAliasDecl return 0;
    } else if (tag == "enum" && row.kind != .EnumDecl)
        || (tag == "struct" && row.kind != .StructDecl)
        || (tag == "union" && row.kind != .UnionDecl) return 0;

    canonical := clang_getCanonicalType(source.source_type);
    if canonical.kind == .Invalid || canonical.kind == .Void
        || canonical.kind == .FunctionProto || canonical.kind == .FunctionNoProto
        || canonical.kind == .LValueReference || canonical.kind == .RValueReference
        || canonical.kind == .VariableArray || canonical.kind == .IncompleteArray
        || canonical.kind == .DependentSizedArray return 0;
    // Do not synthesize arrays of records (e.g. flexible members), arrays
    // of over-aligned aliases, or complex declarators. A typedef for an
    // already complete array gets its whole layout directly from Clang.
    if array_element && (canonical.kind == .Record || canonical.kind == .ConstantArray
        || clang_Type_getAlignOf(clang_getCursorType(row.cursor)) != clang_Type_getAlignOf(canonical)) return 0;
    bytes := clang_Type_getSizeOf(source.source_type);
    if bytes <= 0 return 0;
    if bindings && c_scalar_type_requires_emitted_owner(generation, row, name) {
        declaration := find_by_usr(generation, row.usr);
        if !declaration return 0;
        current := current_cast_owner(generation, bindings, row, declaration);
        if current.status == .ALLOCATION_FAILED report_error(generation, current.cause);
        if current.status != .FOUND || !current.type || current.type.size != bytes return 0;
    }
    return cast(u64) bytes;
}

// Parse a fixed bound in a transient workspace. Don't freeze a second
// demand on every replay. The outer recipe records both the expanded bound
// and the resulting size_t scalar; every replay rechecks current owners.
c_fixed_array_bound :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    tokens: [] Macro_Token, source_context: C_Source_Context,
) -> u64 {
    // Only integer literals, enumerators and their arithmetic. In particular
    // reject nested sizeof before parsing, to keep parser depth bounded.
    if !tokens.count return 0;
    for tokens {
        if it.kind == .Keyword return 0;
        if it.kind == .Identifier {
            // In C++ even arithmetic on enum values can call user code.
            if generation.c_integer_profile.is_cxx return 0;
            _, status := source_enum_value_lookup(generation, *generation.parse.source_types, it.text, "");
            if status != .FOUND return 0;
        }
        if it.has_scalar_value && (it.scalar_value.is_float || it.scalar_value.is_pointer || it.scalar_value.is_string) return 0;
        if it.has_scalar_value && generation.c_integer_profile.is_cxx && it.scalar_value.value.type.enum_owner return 0;
    }
    workspace: C_Expression_Workspace;
    workspace.source_context = source_context;
    root, parsed := parse_c_expression_tokens(generation, bindings, tokens, *workspace);
    defer c_workspace_dispose(*workspace);
    if parsed.status != .VALUE return 0;
    validated := validate_c_expression_names(generation, bindings, *workspace, root);
    if validated.status != .VALUE return 0;
    checked := check_c_expression_types(generation, bindings, *workspace, root);
    if checked.status != .VALUE || checked.type.integer.enum_scoped return 0;
    for workspace.node_types if it.status != .VALUE || it.type.kind != .INTEGER return 0;
    result := evaluate_c_expression(generation, bindings, c_workspace_read_view(*workspace), root);
    if result.status != .VALUE || !result.value.type.width return 0;
    if result.value.type.is_signed && c_integer_signed_value(result.value) <= 0 return 0;
    return result.value.bits;
}

c_type_sizeof :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    tokens: [] Macro_Token, start: s64, source_context: C_Source_Context,
) -> C_Integer_Result, s64 {
    unsupported := C_Integer_Result.{.UNSUPPORTED, reason = "sizeof requires a complete supported type name"};
    if start + 1 >= tokens.count || tokens[start + 1].text != "(" return unsupported, start;
    // Keep source initializers on the keyword-only path: named operands
    // there require point-of-use scope and declaration visibility.
    end := start + 2;
    identifier: string;
    tag: string;
    builtin := false;
    while end < tokens.count {
        token := tokens[end];
        if token.kind == .Keyword {
            // A tag keyword must be followed immediately by its identifier.
            if tag && !identifier return unsupported, start;
            // This grammar admits cv qualifiers, not restrict declarators.
            qualifier, is_qualifier := c_pointer_qualifier_kind(token.text);
            if is_qualifier && qualifier == 3 return unsupported, start;
            if token.text == "struct" || token.text == "union" || token.text == "enum" {
                if tag || identifier return unsupported, start;
                tag = token.text;
            } else if token.text != "const" && token.text != "volatile" builtin = true;
        } else if source_context.macro_output && token.kind == .Identifier {
            if identifier return unsupported, start;
            identifier = token.text;
        } else break;
        end += 1;
    }
    if end == start + 2 || end >= tokens.count return unsupported, start;
    array_element := source_context.macro_output && tokens[end].text == "[";
    if !array_element && tokens[end].text != ")" return unsupported, start;
    profile := *generation.c_integer_profile;
    size: u64;
    if identifier {
        if builtin return unsupported, start;
        size = c_named_type_size(generation, bindings, identifier, tag, array_element);
    } else {
        name := c_strip_type_qualifiers(c_designator_name(tokens, start + 2, end));
        if name == "float" size = generation.c_float_profile.float_size;
        else if name == "double" size = generation.c_float_profile.double_size;
        else {
            integer, known := parse_c_keyword_type(profile, name);
            if !known || !profile.char_bits return unsupported, start;
            size = integer.width / profile.char_bits;
        }
    }
    if !size return unsupported, start;
    if array_element {
        first := end + 1;
        end = first;
        while end < tokens.count && tokens[end].text != "]" end += 1;
        if end + 1 >= tokens.count || tokens[end + 1].text != ")" return unsupported, start;
        count := c_fixed_array_bound(generation, bindings, array_view(tokens, first, end - first), source_context);
        // Bound both the target signed address range and Clang's layout
        // expressed in bits. Reject oversized objects before multiplication.
        maximum := c_integer_mask(min(profile.pointer_width, cast(u8) 61) - 1);
        if !count || count > maximum / size return unsupported, start;
        size *= count;
        end += 1;
    }
    return .{status = .VALUE, value = .{profile.size_type, size}}, end + 1;
}

parse_c_expression_tokens :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    tokens: [] Macro_Token,
    workspace: *C_Expression_Workspace,
) -> root: C_Recipe_Index, parsed: C_Integer_Result {
    c_workspace_init(generation, workspace, workspace.source_context);
    expect_operand := true;
    position: s64;
    while position < tokens.count && generation.success {
        token := tokens[position];
        if token.kind == .Comment {
            position += 1;
            continue;
        }
        if token.has_scalar_value || (token.kind == .Keyword && token.text == "sizeof") {
            if !expect_operand return .{}, .{.UNSUPPORTED, reason = "adjacent C constant operands"};
            value := token.scalar_value;
            if token.has_scalar_value position += 1;
            else {
                value, position = c_type_sizeof(generation, bindings, tokens, position, workspace.source_context);
                if value.status != .VALUE return .{}, value;
            }
            node, added := add_c_expression_node(workspace, .{kind = .SCALAR, scalar_value = value});
            if !added return .{}, .{status = .INVALID};
            array_add(*workspace.operands, node);
            expect_operand = false;
            continue;
        }
        if expect_operand && generation.c_integer_profile.is_cxx
            && generation.c_integer_profile.cxx_epoch >= 11
            && token.kind == .Keyword && token.text == "nullptr"
        {
            node, added := add_c_expression_node(workspace, .{kind = .NULLPTR, text = token.text});
            if !added return .{}, .{status = .INVALID};
            array_add(*workspace.operands, node);
            position += 1;
            expect_operand = false;
            continue;
        }
        if token.kind == .Literal || (token.kind == .Keyword && (token.text == "true" || token.text == "false"
            || (generation.c_integer_profile.is_cxx && token.text == "__null"))) {
            if !expect_operand return .{}, .{.UNSUPPORTED, reason = "adjacent C constant operands"};
            if c_is_c_string_literal_token(token.text) {
                builder: String_Builder;
                builder.allocator = generation.allocator;
                defer free_buffers(*builder);
                utf8_encoded := begins_with(token.text, "u8\"");
                while position < tokens.count && tokens[position].kind == .Literal
                    && c_is_c_string_literal_token(tokens[position].text)
                {
                    next_utf8 := begins_with(tokens[position].text, "u8\"");
                    if next_utf8 != utf8_encoded
                        return .{}, .{.UNSUPPORTED, reason = "adjacent strings with different character element types are not admitted"};
                    decoded, reason := c_decode_string_literal(
                        generation, tokens[position].text, workspace.source_context,
                    );
                    if reason return .{}, .{.UNSUPPORTED, reason = reason};
                    append(*builder, decoded);
                    if builder.failed {
                        report_error(generation, "Bindings_Generator: could not retain adjacent C string tokens.");
                        return .{}, .{status = .INVALID};
                    }
                    position += 1;
                }
                bytes := operation_builder_string(generation, *builder);
                node, added := add_c_expression_node(workspace, .{
                    kind = .STRING,
                    string_value = bytes,
                    string_is_u8 = utf8_encoded,
                });
                if !added return .{}, .{status = .INVALID};
                array_add(*workspace.operands, node);
            } else {
                node, added := add_c_expression_node(workspace, .{kind = .LITERAL, text = token.text});
                if !added return .{}, .{status = .INVALID};
                array_add(*workspace.operands, node);
                position += 1;
            }
            expect_operand = false;
            continue;
        }
        if token.text == "(" && expect_operand {
            end, type_name := c_cast_type_ahead(
                generation, bindings, tokens, position, workspace.source_context.lookup_scope,
            );
            if type_name && end < tokens.count
                && (tokens[end].kind == .Literal || tokens[end].kind == .Identifier
                    || tokens[end].kind == .Keyword || tokens[end].text == "("
                    || tokens[end].text == "-" || tokens[end].text == "+"
                    || tokens[end].text == "~" || tokens[end].text == "!")
            {
                if !push_c_operator(workspace, .{kind = .CAST, type_name = type_name, precedence = 12})
                    return .{}, .{status = .INVALID};
                position = end;
                continue;
            }
            if !push_c_operator(workspace, .{
                kind = .GROUP,
                operation = ")",
                operand_base = workspace.operands.count,
            }) return .{}, .{status = .INVALID};
            position += 1;
            continue;
        }
        if (token.kind == .Identifier || token.kind == .Keyword || token.text == "::")
            && expect_operand
        {
            end, type_name := c_type_designator_ahead(
                generation, bindings, tokens, position, workspace.source_context.lookup_scope,
            );
            if type_name && tokens[end].text == "{" {
                if !generation.c_integer_profile.is_cxx
                    || !(generation.c_integer_profile.cxx_epoch == 11
                        || generation.c_integer_profile.cxx_epoch == 14
                        || generation.c_integer_profile.cxx_epoch == 17
                        || generation.c_integer_profile.cxx_epoch == 20
                        || generation.c_integer_profile.cxx_epoch == 23)
                {
                    return .{}, .{.UNSUPPORTED, reason = "C++ list initialization requires C++11 or later"};
                }
                if !cxx_functional_type_name_allowed(type_name)
                    return .{}, .{.UNSUPPORTED, reason = "list target is not an admitted scalar type"};
                marker: C_Operator_Frame;
                marker.kind = .LIST;
                marker.type_name = type_name;
                marker.operand_base = workspace.operands.count;
                if !push_c_operator(workspace, marker) return .{}, .{status = .INVALID};
                position = end + 1;
                if position < tokens.count && tokens[position].text == "}" {
                    zero, added := add_c_expression_node(workspace, .{kind = .ZERO, text = type_name});
                    if !added return .{}, .{status = .INVALID};
                    array_add(*workspace.operands, zero);
                    position += 1;
                    if !c_finish_delimiter(workspace, "}")
                        return .{}, .{.UNSUPPORTED, reason = "malformed zero list initialization"};
                    expect_operand = false;
                }
                continue;
            }
            if type_name && tokens[end].text == "(" {
                if !generation.c_integer_profile.is_cxx
                    return .{}, .{.UNSUPPORTED, reason = "C++ functional scalar casts are not valid in C mode"};
                if !cxx_functional_type_name_allowed(type_name)
                    return .{}, .{.UNSUPPORTED, reason = "multiword parenthesized functional cast is not admitted"};
                marker: C_Operator_Frame;
                marker.kind = .FUNCTIONAL;
                marker.type_name = type_name;
                marker.operand_base = workspace.operands.count;
                if !push_c_operator(workspace, marker) return .{}, .{status = .INVALID};
                position = end + 1;
                if position < tokens.count && tokens[position].text == ")" {
                    zero, added := add_c_expression_node(workspace, .{kind = .ZERO, text = type_name});
                    if !added return .{}, .{status = .INVALID};
                    array_add(*workspace.operands, zero);
                    position += 1;
                    if !c_finish_delimiter(workspace, ")")
                        return .{}, .{.UNSUPPORTED, reason = "malformed zero functional cast"};
                    expect_operand = false;
                }
                continue;
            }
        }
        if token.text == ")" || token.text == "}" {
            if expect_operand return .{}, .{.UNSUPPORTED, reason = "empty or incomplete C expression"};
            if !c_apply_pending_until_marker(workspace) return .{}, .{.UNSUPPORTED, reason = "unmatched C closing delimiter"};
            if !c_finish_delimiter(workspace, token.text)
                return .{}, .{.UNSUPPORTED, reason = "malformed grouped or functional expression"};
            position += 1;
            expect_operand = false;
            continue;
        }
        if expect_operand && (token.kind == .Identifier || token.text == "::") {
            start := position;
            end := position + 1;
            if token.text == "::" {
                if end >= tokens.count
                    || (tokens[end].kind != .Identifier && tokens[end].kind != .Keyword)
                {
                    return .{}, .{.UNSUPPORTED, reason = "global C name has no designator"};
                }
                end += 1;
            }
            while end + 1 < tokens.count && tokens[end].text == "::"
                && (tokens[end + 1].kind == .Identifier || tokens[end + 1].kind == .Keyword)
            {
                end += 2;
            }
            if end < tokens.count && tokens[end].text == "("
                return .{}, .{.UNSUPPORTED, reason = "arbitrary C procedure calls are outside admitted constant expressions"};
            name := c_designator_name(tokens, start, end);
            node, added := add_c_expression_node(workspace, .{kind = .IDENTIFIER, text = name});
            if !added return .{}, .{status = .INVALID};
            array_add(*workspace.operands, node);
            position = end;
            expect_operand = false;
            continue;
        }
        if expect_operand && token.kind == .Punctuation
            && (token.text == "-" || token.text == "+" || token.text == "~"
                || token.text == "!" || token.text == "&")
        {
            if !push_c_operator(workspace, .{kind = .UNARY, operation = token.text, precedence = 12})
                return .{}, .{status = .INVALID};
            position += 1;
            continue;
        }
        if !expect_operand && token.text == "?" {
            while workspace.operators.count {
                top := workspace.operators[workspace.operators.count - 1];
                if top.kind == .GROUP || top.kind == .FUNCTIONAL || top.kind == .LIST
                    || top.kind == .CONDITIONAL_QUESTION || top.precedence <= 1
                {
                    break;
                }
                workspace.operators.count -= 1;
                if !c_apply_operator(workspace, top) return .{}, .{status = .INVALID};
            }
            if !workspace.operands.count return .{}, .{.UNSUPPORTED, reason = "conditional has no condition"};
            condition := workspace.operands[workspace.operands.count - 1];
            workspace.operands.count -= 1;
            if !push_c_operator(workspace, .{
                kind = .CONDITIONAL_QUESTION,
                condition = condition,
                operand_base = workspace.operands.count,
                precedence = 1,
            }) return .{}, .{status = .INVALID};
            position += 1;
            expect_operand = true;
            continue;
        }
        if !expect_operand && token.text == ":" {
            if !c_apply_pending_until_marker(workspace)
                || !workspace.operators.count
            {
                return .{}, .{.UNSUPPORTED, reason = "conditional has no matching question mark"};
            }
            marker_index := workspace.operators.count - 1;
            marker := workspace.operators[marker_index];
            if marker.kind != .CONDITIONAL_QUESTION
                || workspace.operands.count != marker.operand_base + 1
            {
                return .{}, .{.UNSUPPORTED, reason = "conditional middle expression is malformed"};
            }
            marker.middle = workspace.operands[workspace.operands.count - 1];
            workspace.operands.count -= 1;
            marker.kind = .CONDITIONAL_ELSE;
            workspace.operators[marker_index] = marker;
            position += 1;
            expect_operand = true;
            continue;
        }
        if !expect_operand && token.kind == .Punctuation {
            precedence := c_binary_precedence(token.text);
            if precedence < 0 return .{}, .{.UNSUPPORTED, reason = format_operation_string(generation, "unsupported C operator %", token.text)};
            while workspace.operators.count {
                top := workspace.operators[workspace.operators.count - 1];
                if top.kind == .GROUP || top.kind == .FUNCTIONAL || top.kind == .LIST
                    || top.kind == .CONDITIONAL_QUESTION || top.precedence < precedence
                {
                    break;
                }
                workspace.operators.count -= 1;
                if !c_apply_operator(workspace, top) return .{}, .{.UNSUPPORTED, reason = "malformed C operator stack"};
            }
            if !push_c_operator(workspace, .{
                kind = .BINARY,
                operation = token.text,
                precedence = precedence,
            }) return .{}, .{status = .INVALID};
            position += 1;
            expect_operand = true;
            continue;
        }
        if token.text == ","
            return .{}, .{.UNSUPPORTED, reason = "comma-separated calls or initializer lists are outside scalar constant expressions"};
        return .{}, .{.UNSUPPORTED, reason = format_operation_string(generation, "unsupported C constant token %", token.text)};
    }
    if expect_operand return .{}, .{.UNSUPPORTED, reason = "C expression ends with an operator"};
    while workspace.operators.count {
        frame := workspace.operators[workspace.operators.count - 1];
        workspace.operators.count -= 1;
        if frame.kind == .GROUP || frame.kind == .FUNCTIONAL || frame.kind == .LIST
            || frame.kind == .CONDITIONAL_QUESTION
        {
            return .{}, .{.UNSUPPORTED, reason = "unmatched C expression delimiter or conditional"};
        }
        if !c_apply_operator(workspace, frame) return .{}, .{.UNSUPPORTED, reason = "malformed C expression"};
    }
    if workspace.operands.count != 1
        return .{}, .{.UNSUPPORTED, reason = "C expression does not reduce to one recipe"};
    return workspace.operands[0], .{status = .VALUE};
}

append_c_source_tokens :: (
    generation: *Generator_State,
    tokens: [] Macro_Token,
) -> C_Source_Token_Range {
    result: C_Source_Token_Range;
    if !generation.success return result;
    result.start = generation.parse.source_tokens.count;
    result.count = tokens.count;
    for tokens array_add(*generation.parse.source_tokens, it);
    return result;
}

c_source_token_range_view :: (
    generation: *Generator_State,
    range: C_Source_Token_Range,
) -> [] Macro_Token {
    if range.start < 0 || range.count < 0
        || range.start > generation.parse.source_tokens.count
        || range.count > generation.parse.source_tokens.count - range.start
    {
        report_error(
            generation,
            "Bindings_Generator: a captured source token range is outside its owner.",
        );
        return .[];
    }
    if range.count == 0 return .[];
    return array_view(
        generation.parse.source_tokens,
        range.start,
        range.count,
    );
}

c_source_tokens_trim_groups :: (
    tokens: [] Macro_Token,
) -> s64, s64 {
    start, count: s64;
    start = 0;
    count = tokens.count;
    while count >= 2 && tokens[start].text == "("
        && tokens[start + count - 1].text == ")"
    {
        depth: s64;
        closes_at_end := false;
        for offset: 0..count - 1 {
            token := tokens[start + offset];
            if token.text == "(" depth += 1;
            else if token.text == ")" {
                depth -= 1;
                if depth == 0 {
                    closes_at_end = offset == count - 1;
                    break;
                }
            }
            if depth < 0 break;
        }
        if !closes_at_end break;
        start += 1;
        count -= 2;
    }
    return start, count;
}

c_source_tokens_identifier :: (
    tokens: [] Macro_Token,
) -> string, s64, bool {
    parentheses: s64;
    start, count := c_source_tokens_trim_groups(tokens);
    if count <= 0 return "", 0, false;
    parentheses = start;
    token_index := start;
    if tokens[token_index].text == "::" token_index += 1;
    if token_index >= start + count
        || (tokens[token_index].kind != .Identifier
            && tokens[token_index].kind != .Keyword)
    {
        return "", 0, false;
    }
    token_index += 1;
    while token_index < start + count {
        if token_index + 1 >= start + count
            || tokens[token_index].text != "::"
            || (tokens[token_index + 1].kind != .Identifier
                && tokens[token_index + 1].kind != .Keyword)
        {
            return "", 0, false;
        }
        token_index += 2;
    }
    return c_designator_name(tokens, start, start + count), parentheses, true;
}

C_Evaluation_Frame :: struct {
    node: C_Recipe_Index;
    stage: u8;
    left: C_Integer_Result;
}

C_Type_Frame :: struct {
    node: C_Recipe_Index;
    stage: u8;
    left: C_Expression_Type_Result;
    middle: C_Expression_Type_Result;
}

c_float_type_from_name :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> C_Expression_Type_Result {
    normalized := c_strip_type_qualifiers(name);
    if normalized == "float" return .{status = .VALUE, type = .{kind = .FLOAT, float_width = 32}};
    if normalized == "double" return .{status = .VALUE, type = .{kind = .FLOAT, float_width = 64}};
    extended_reason := c_extended_scalar_type_reason(normalized);
    if extended_reason return .{.UNSUPPORTED, reason = extended_reason};
    candidate := normalized;
    if begins_with(candidate, "enum ") candidate = slice(candidate, 5, candidate.count - 5);
    source := source_type_lookup(generation, *generation.parse.source_types, candidate, lookup_scope);
    if source.status == .ABSENT return .{.UNSUPPORTED, reason = format_operation_string(generation, "C floating type % has no source owner", name)};
    if source.status == .AMBIGUOUS return .{.UNSUPPORTED, reason = format_operation_string(generation, "C floating type % has multiple owners", name)};
    if !source.source_owner return .{.UNSUPPORTED, reason = format_operation_string(generation, "C floating type % has no source owner", name)};
    if !contains(candidate, "::") && !source_type_is_global_unqualified(source.source_owner, candidate)
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C floating type % is not visible in the global macro context", name)};
    required_owner := c_scalar_type_requires_emitted_owner(generation, source.source_owner, candidate);
    type_owner: *Declaration;
    if bindings && required_owner {
        current := current_bindings_resolve_type(bindings, candidate);
        if current.status == .ALLOCATION_FAILED { report_error(generation, current.cause); return .{status = .INVALID}; }
        if current.status != .FOUND return .{.UNSUPPORTED, reason = format_operation_string(generation, "C floating typedef % has no current emitted owner", name)};
        type_owner = current.declaration;
    } else if required_owner {
        type_owner = find_by_usr(generation, source.source_owner.usr);
        if !generation.success return .{status = .INVALID};
    }
    if source.source_owner.kind != .TypedefDecl && source.source_owner.kind != .TypeAliasDecl
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C type % is not a floating scalar", name)};
    underlying := clang_getCanonicalType(clang_getTypedefDeclUnderlyingType(source.source_owner.cursor));
    width: u8;
    if underlying.kind == .Float width = 32;
    else if underlying.kind == .Double width = 64;
    if underlying.kind == .LongDouble || underlying.kind == .Float128 || underlying.kind == .Float16
        || underlying.kind == .Half || underlying.kind == .BFloat16 || underlying.kind == .Ibm128
    {
        return .{.UNSUPPORTED, reason = "extended C floating type has no exact Jai representation"};
    }
    if width {
        if type_owner {
            current_type := find_underlying_type(type_owner.type);
            if !current_type || !(current_type.number_flags & .FLOAT)
                return .{.UNSUPPORTED, reason = format_operation_string(generation, "current C floating owner % no longer has a floating representation", type_owner.name)};
            if current_type.size != 4 && current_type.size != 8
                return .{.UNSUPPORTED, reason = format_operation_string(generation, "current C floating owner % has an unsupported Jai width", type_owner.name)};
            width = cast(u8) (current_type.size * 8);
        }
        return .{status = .VALUE, type = .{kind = .FLOAT, float_width = width, type_owner = type_owner}};
    }
    return .{.UNSUPPORTED, reason = format_operation_string(generation, "C typedef % is not a floating scalar", name)};
}

c_pointer_type_from_name :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> C_Expression_Type_Result {
    if !generation.success return .{status = .INVALID};
    if !bindings return .{.UNSUPPORTED, reason = "C pointer target has no current emitted type owner"};
    designator, is_pointer_declarator := c_parse_pointer_designator(generation, name);
    defer array_free(designator.levels);
    lookup := resolve_c_cast_target(generation, bindings, name, lookup_scope);
    if lookup.status == .ALLOCATION_FAILED {
        report_error(generation, lookup.cause);
        return .{status = .INVALID};
    }
    if lookup.status != .FOUND || !lookup.type || !lookup.rendered_name {
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C pointer type % has no unique current emitted owner: %",
            name, lookup.cause,
        )};
    }
    pointer_type := ifx is_pointer_declarator
        then lookup.type
        else find_underlying_type(lookup.type);
    if !pointer_type || !pointer_type.pointer_to || pointer_type.array_element_type {
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C type % is not an emitted pointer typedef", name,
        )};
    }
    if pointer_type.size <= 0 || pointer_type.size * 8 != generation.c_integer_profile.pointer_width
        || !pointer_type.alignment
    {
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C pointer type % has no admitted target pointer layout", name,
        )};
    }
    qualifier_signature: string;
    source_pointee_type: CXType;
    if is_pointer_declarator {
        qualifier_signature = designator.qualifier_signature;
        source_pointee_type = lookup.source_pointee_type;
    } else {
        source_type := lookup.source_type;
        if source_type.kind != .Invalid {
            source_type = clang_getCanonicalType(source_type);
        }
        if source_type.kind == .Pointer || source_type.kind == .LValueReference
            || source_type.kind == .RValueReference
        {
            source_pointee_type = clang_getPointeeType(source_type);
        }
        source_row := source_type_lookup(
            generation, *generation.parse.source_types, name, lookup_scope,
        );
        if source_row.status == .ALLOCATION_FAILED {
            report_error(generation, source_row.cause);
            return .{status = .INVALID};
        }
        qualifier_signature = ifx source_row.status == .FOUND && source_row.source_owner
            && (source_row.source_owner.kind == .TypedefDecl || source_row.source_owner.kind == .TypeAliasDecl)
            then c_cx_pointer_qualifier_signature(
                generation, clang_getTypedefDeclUnderlyingType(source_row.source_owner.cursor),
            )
            else c_graph_pointer_qualifier_signature(generation, pointer_type);
    }
    if !generation.success return .{status = .INVALID};
    return .{status = .VALUE, type = .{
        kind = .POINTER,
        pointer_type = pointer_type,
        type_owner = lookup.declaration,
        declaration = lookup.declaration,
        pointer_rendered_name = lookup.rendered_name,
        pointer_qualifier_signature = qualifier_signature,
        source_type = source_pointee_type,
        source_type_owner = ifx source_pointee_type.kind != .Invalid
            then lookup.declaration else null,
    }};
}

c_source_types_same_without_top_qualifiers :: (
    generation: *Generator_State,
    left: CXType,
    right: CXType,
) -> bool {
    // Pointer witnesses in one recipe are borrowed from its operation's
    // retained primary TranslationUnit, never compared as cross-world handles.
    if !generation || !generation.parse.unit
        || left.kind == .Invalid || right.kind == .Invalid
    {
        return false;
    }
    left = clang_getCanonicalType(clang_getUnqualifiedType(left));
    right = clang_getCanonicalType(clang_getUnqualifiedType(right));
    if left.kind == .Invalid || right.kind == .Invalid return false;
    return clang_equalTypes(left, right) != 0;
}

c_pointer_source_type_witness :: (
    generation: *Generator_State,
    type: C_Expression_Type,
) -> CXType {
    if type.source_type.kind == .Invalid return .{};
    // Parsed demands can outlive a visitor edit in the same operation. The
    // source CXType remains valid, but it no longer describes a replaced
    // declaration graph root.
    if type.source_type_owner
        && source_type_witness_for_declaration(
            generation, type.source_type_owner,
        ).kind == .Invalid
    {
        return .{};
    }
    return type.source_type;
}

c_type_same_without_qualifiers :: (
    generation: *Generator_State,
    left: *CType,
    right: *CType,
    left_source_type: CXType = .{},
    right_source_type: CXType = .{},
    ignore_top_qualifiers: bool = true,
) -> bool {
    left_has_source_type := left_source_type.kind != .Invalid;
    right_has_source_type := right_source_type.kind != .Invalid;
    if left_has_source_type && right_has_source_type {
        return c_source_types_same_without_top_qualifiers(
            generation, left_source_type, right_source_type,
        );
    }
    if left == right return true;
    if (left_has_source_type != right_has_source_type)
        && ((left && left.unsupported_spelling)
            || (right && right.unsupported_spelling))
    {
        if left && right && left.type_of_struct
            && left.type_of_struct == right.type_of_struct
        {
            return true;
        }
        if left && right && left.type_of_enum
            && left.type_of_enum == right.type_of_enum
        {
            return true;
        }
        return false;
    }
    while left && right {
        if left == right return true;
        left_const := left.is_const;
        right_const := right.is_const;
        while left.type_of_typedef && left.type_of_typedef.type {
            left = left.type_of_typedef.type;
            left_const = left_const || left.is_const;
        }
        while right.type_of_typedef && right.type_of_typedef.type {
            right = right.type_of_typedef.type;
            right_const = right_const || right.is_const;
        }
        if !ignore_top_qualifiers && left_const != right_const return false;
        if left.type_of_struct || right.type_of_struct
            return left.type_of_struct && left.type_of_struct == right.type_of_struct;
        if left.type_of_enum || right.type_of_enum
            return left.type_of_enum && left.type_of_enum == right.type_of_enum;
        if left.unsupported_spelling || right.unsupported_spelling return false;
        if left.pointer_to || right.pointer_to {
            if !left.pointer_to || !right.pointer_to return false;
            return c_type_same_without_qualifiers(
                generation,
                left.pointer_to,
                right.pointer_to,
                ignore_top_qualifiers = false,
            );
        }
        if left.type_of_struct || right.type_of_struct
            return left.type_of_struct && left.type_of_struct == right.type_of_struct;
        if left.type_of_enum || right.type_of_enum
            return left.type_of_enum && left.type_of_enum == right.type_of_enum;
        if left.type_of_function || right.type_of_function
            return left.type_of_function && left.type_of_function == right.type_of_function;
        if left.number_flags || right.number_flags
            return left.number_flags == right.number_flags && left.size == right.size
                && (ignore_top_qualifiers || left_const == right_const);
        return left.size == right.size && left.alignment == right.alignment
            && (ignore_top_qualifiers || left_const == right_const);
    }
    return !left && !right;
}

c_pointer_types_compatible :: (
    generation: *Generator_State,
    left: *CType,
    right: *CType,
    left_source_type: CXType = .{},
    right_source_type: CXType = .{},
) -> bool {
    if !left || !right || !left.pointer_to || !right.pointer_to return false;
    if c_type_same_without_qualifiers(
        generation,
        left.pointer_to, right.pointer_to, left_source_type, right_source_type,
    ) return true;
    left_pointee := find_underlying_type(left.pointer_to);
    right_pointee := find_underlying_type(right.pointer_to);
    if !left_pointee || !right_pointee return false;
    left_void := left_pointee.size == 0 && !left_pointee.number_flags
        && !left_pointee.pointer_to && !left_pointee.type_of_function
        && !left_pointee.type_of_struct && !left_pointee.type_of_enum;
    right_void := right_pointee.size == 0 && !right_pointee.number_flags
        && !right_pointee.pointer_to && !right_pointee.type_of_function
        && !right_pointee.type_of_struct && !right_pointee.type_of_enum;
    return (left_void && !right_pointee.type_of_function)
        || (right_void && !left_pointee.type_of_function);
}

c_pointer_result_value :: (
    generation: *Generator_State,
    type: C_Expression_Type,
) -> C_Integer_Result {
    if type.kind != .POINTER return .{status = .INVALID};
    result: C_Integer_Result;
    result.status = .VALUE;
    result.is_pointer = true;
    if !type.pointer_type {
        if type.is_null_pointer_constant {
            result.pointer_is_null = true;
            result.is_null_pointer_constant = true;
            return result;
        }
        return .{status = .INVALID};
    }
    result.pointer_is_null = true;
    result.pointer_type = type.pointer_type;
    result.pointer_type_owner = type.type_owner;
    result.source_declaration = type.declaration;
    result.pointer_qualifier_signature = type.pointer_qualifier_signature;
    if !type.type_owner {
        rendered_name := ifx type.pointer_rendered_name
            then type.pointer_rendered_name
            else get_type_name(type.pointer_type);
        rendered := copy_operation_string(generation, rendered_name);
        if !generation.success return .{status = .INVALID};
        result.pointer_rendered_name = rendered;
    }
    return result;
}

c_retarget_pointer_value :: (
    generation: *Generator_State,
    value: C_Integer_Result,
    target: C_Expression_Type,
) -> C_Integer_Result {
    if !value.is_pointer || target.kind != .POINTER || !target.pointer_type return .{status = .INVALID};
    result := value;
    result.pointer_type = target.pointer_type;
    result.pointer_type_owner = target.type_owner;
    result.pointer_rendered_name = target.pointer_rendered_name;
    result.pointer_qualifier_signature = target.pointer_qualifier_signature;
    if !result.pointer_type_owner && !result.pointer_rendered_name {
        result.pointer_rendered_name = copy_operation_string(generation, get_type_name(target.pointer_type));
    }
    return result;
}

// Keep the decoded value on the node. Its target profile and lexical
// spelling (e.g. C++ 0u versus false) determine the expression type.
c_admit_literal :: (
    generation: *Generator_State,
    node: *C_Expression_Node,
) -> C_Expression_Type_Result {
    if node.kind == .STRING
        return .{status = .VALUE, type = .{kind = .STRING, string_is_u8 = node.string_is_u8}};
    token := node.text;
    literal := c_literal_integer_value(generation, token);
    if literal.status != .VALUE return .{literal.status, reason = literal.reason};
    node.scalar_value = literal;
    if literal.is_float return .{status = .VALUE, type = .{kind = .FLOAT, float_width = literal.float_width}};
    return .{status = .VALUE, type = .{
        kind = .INTEGER,
        integer = literal.value.type,
        is_null_pointer_constant = literal.value.bits == 0
            && (token == "0" || (generation.c_integer_profile.is_cxx
                && token != "false" && !begins_with(token, "'"))),
    }};
}

c_addressable_declaration_type_from_source_row :: (
    generation: *Generator_State,
    name: string,
    row: *Source_Value_Row,
    declaration: *Declaration,
) -> C_Expression_Type_Result {
    if !generation.success return .{status = .INVALID};
    if !row || !declaration || !declaration.type
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C address designator % has no current declaration owner", name,
        )};
    if row.kind == .CXXMethod && clang_CXXMethod_isStatic(row.cursor) == 0
        return .{.UNSUPPORTED, reason = "non-static C++ member functions require a pointer-to-member value"};
    if row.kind != .FunctionDecl && row.kind != .CXXMethod && row.kind != .VarDecl
        return .{.UNSUPPORTED, reason = "C address designator is not an object or function"};
    kind := ifx row.kind == .FunctionDecl || row.kind == .CXXMethod
        then C_Expression_Value_Kind.FUNCTION else C_Expression_Value_Kind.OBJECT;
    return c_addressable_expression_type_for_declaration(
        generation, name, kind, declaration,
    );
}

c_addressable_expression_type_for_declaration :: (
    generation: *Generator_State,
    name: string,
    kind: C_Expression_Value_Kind,
    declaration: *Declaration,
) -> C_Expression_Type_Result {
    if !generation.success return .{status = .INVALID};
    if !declaration || !declaration.type
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C address designator % has no current declaration owner", name,
        )};
    type := find_underlying_type(declaration.type);
    if !type return .{.UNSUPPORTED, reason = "C address declaration has no live CType"};
    result: C_Expression_Type;
    result.kind = kind;
    result.declaration = declaration;
    result.type_owner = c_initializer_type_owner(declaration);
    result.source_type = source_type_witness_for_declaration(generation, declaration);
    if result.source_type.kind != .Invalid
        result.source_type_owner = declaration;
    return .{status = .VALUE, type = result};
}

c_expression_type_is_arithmetic :: (type: C_Expression_Type) -> bool {
    return type.kind == .FLOAT || type.kind == .INTEGER;
}

// The expanded tokens don't identify the selected C++ operator. An enum
// (even unscoped) can select a function before any built-in promotion.
// Address-of also accepts named objects, including records with operator&.
cxx_operand_can_overload :: (type: C_Expression_Type) -> bool {
    if type.kind == .INTEGER return type.integer.enum_owner != null || type.integer.enum_scoped;
    if type.kind != .OBJECT return false;
    if type.source_type.kind == .Invalid return true;
    source := clang_getCanonicalType(type.source_type);
    if source.kind == .LValueReference || source.kind == .RValueReference
        source = clang_getCanonicalType(clang_getPointeeType(source));
    return source.kind == .Enum || source.kind == .Record || source.kind == .Invalid || source.kind == .Unexposed;
}

c_expression_common_type :: (profile: *C_Integer_Profile, left: C_Expression_Type, right: C_Expression_Type) -> C_Expression_Type {
    if left.kind == .FLOAT || right.kind == .FLOAT {
        width := max(ifx left.kind == .FLOAT then left.float_width else 0, ifx right.kind == .FLOAT then right.float_width else 0);
        return .{kind = .FLOAT, float_width = width};
    }
    return .{kind = .INTEGER, integer = c_integer_usual_type(profile, left.integer, right.integer)};
}

c_type_store :: (workspace: *C_Expression_Workspace, node: C_Recipe_Index, value: C_Expression_Type_Result) {
    workspace.node_types[c_recipe_offset(node)] = value;
}

// A parameter has a bound expression, unlike an exported macro. Recognize a
// binary operation on two promoted enumerators only when the entire current
// recipe matches it. Recheck before demand reuse, including after a visitor.
cxx_bound_enum_operand :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    workspace: *C_Expression_Workspace, index: C_Recipe_Index, cursor: CXCursor,
) -> bool {
    node := workspace.nodes[c_recipe_offset(index)];
    if node.kind != .IDENTIFIER || !node.source_owner || node.local_integer return false;
    member := node.source_owner;
    info := info_of(generation, member);
    if !info || info.enum_source_cursor.kind != .EnumConstantDecl return false;
    value := node.scalar_value.value;
    if !value.type.enum_owner || value.type.enum_scoped
        || member.parent != cast(*Declaration) value.type.enum_owner
        || member.type != member.parent.type return false;
    if cursor.kind != .UnexposedExpr || clang_getCursorType(cursor).kind != .Int return false;
    children := children_of(generation, cursor);
    if children.count != 1 || children[0].kind != .DeclRefExpr
        || !clang_equalCursors(clang_getCursorReferenced(children[0]), info.enum_source_cursor) return false;
    source := source_type_witness_for_declaration(generation, member.parent);
    if source.kind != .Enum || !clang_equalTypes(source, clang_getCursorType(children[0])) return false;
    original, ok := c_integer_type_from_cx(generation, source, bindings);
    if !ok || !c_integer_type_facts_match(original, value.type) return false;
    promoted := c_integer_promote(*generation.c_integer_profile, value);
    return promoted.type.rank == .INT && promoted.type.is_signed
        && promoted.type.width == generation.c_integer_profile.signed_int_type.width
        && value.bits == (clang_getEnumConstantDeclUnsignedValue(info.enum_source_cursor) & c_integer_mask(original.width));
}

cxx_bound_enum_binary :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    workspace: *C_Expression_Workspace, root: C_Recipe_Index, current: C_Recipe_Index,
    parameter: *Declaration,
) -> bool {
    if !parameter || parameter != workspace.source_context.semantic_owner
        || !clang_getCursorBinaryOperatorKind return false;
    while workspace.nodes[c_recipe_offset(root)].kind == .GROUP
        root = workspace.nodes[c_recipe_offset(root)].left;
    if c_recipe_offset(root) != c_recipe_offset(current) return false;
    node := workspace.nodes[c_recipe_offset(root)];
    info := info_of(generation, parameter);
    if !info || info.source_initializer_cursor.kind != .ParmDecl
        || source_type_witness_for_declaration(generation, parameter).kind != .Int return false;
    if info.source_projection_snapshot && !source_projection_matches(generation, info, parameter.expression) return false;
    cursor := initializer_expression(info.source_initializer_cursor);
    while cursor.kind == .ParenExpr {
        grouped := children_of(generation, cursor);
        if grouped.count != 1 return false;
        cursor = grouped[0];
    }
    if cursor.kind != .BinaryOperator || !clang_getCursorBinaryOperatorKind(cursor)
        || clang_getCursorType(cursor).kind != .Int
        || take_operation_string(generation, clang_getCursorSpelling(cursor)) != node.text return false;
    operands := children_of(generation, cursor);
    return operands.count == 2
        && cxx_bound_enum_operand(generation, bindings, workspace, node.left, operands[0])
        && cxx_bound_enum_operand(generation, bindings, workspace, node.right, operands[1]);
}

check_c_expression_types :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    workspace: *C_Expression_Workspace,
    root: C_Recipe_Index,
    initializer_owner: *Declaration = null,
) -> C_Expression_Type_Result {
    frames: [..] C_Type_Frame;
    frames.allocator = generation.allocator;
    defer array_free(frames);
    values: [..] C_Expression_Type_Result;
    values.allocator = generation.allocator;
    defer array_free(values);
    array_add(*frames, .{node = root});
    while frames.count && generation.success {
        frame_index := frames.count - 1;
        frame := *frames[frame_index];
        node := workspace.nodes[c_recipe_offset(frame.node)];
        if frame.stage == 0 {
            if node.kind == .SCALAR {
                scalar := node.scalar_value;
                result: C_Expression_Type_Result;
                if scalar.status != .VALUE {
                    result = .{scalar.status, reason = scalar.reason};
                } else if scalar.is_float {
                    result = .{status = .VALUE, type = .{kind = .FLOAT, float_width = scalar.float_width}};
                } else {
                    result = .{status = .VALUE, type = .{kind = .INTEGER, integer = scalar.value.type}};
                }
                c_type_store(workspace, frame.node, result);
                frames.count -= 1;
                array_add(*values, result);
                continue;
            }
            if node.kind == .NULLPTR {
                result := C_Expression_Type_Result.{status = .VALUE, type = .{
                    kind = .POINTER, is_null_pointer_constant = true,
                }};
                c_type_store(workspace, frame.node, result);
                frames.count -= 1;
                array_add(*values, result);
                continue;
            }
            if node.kind == .IDENTIFIER || node.kind == .LITERAL || node.kind == .STRING {
                // Validation already selected the source type and owner.
                result := workspace.node_types[c_recipe_offset(frame.node)];
                frames.count -= 1;
                array_add(*values, result);
                continue;
            }
            if node.kind == .ZERO || node.kind == .CAST {
                target := resolve_c_integer_type_name(
                    generation, bindings, node.text, workspace.source_context.lookup_scope,
                );
                target_type: C_Expression_Type;
                if target.status == .VALUE {
                    target_type = .{kind = .INTEGER, integer = target.value.type};
                } else {
                    float_target := c_float_type_from_name(
                        generation, bindings, node.text, workspace.source_context.lookup_scope,
                    );
                    if float_target.status != .VALUE {
                        pointer_target := c_pointer_type_from_name(
                            generation, bindings, node.text, workspace.source_context.lookup_scope,
                        );
                        if pointer_target.status != .VALUE {
                            c_type_store(workspace, frame.node, pointer_target);
                            frames.count -= 1;
                            array_add(*values, pointer_target);
                            continue;
                        }
                        target_type = pointer_target.type;
                    } else {
                        target_type = float_target.type;
                    }
                }
                workspace.nodes[c_recipe_offset(frame.node)].selected_type = target_type;
                workspace.nodes[c_recipe_offset(frame.node)].has_selected_type = true;
                if node.kind == .ZERO {
                    c_type_store(workspace, frame.node, .{status = .VALUE, type = target_type});
                    frames.count -= 1;
                    array_add(*values, .{status = .VALUE, type = target_type});
                } else {
                    frame.left = .{status = .VALUE, type = target_type};
                    frame.stage = 1;
                    array_add(*frames, .{node = node.left});
                }
                continue;
            }
            if node.kind == .UNARY || node.kind == .ADDRESS || node.kind == .GROUP {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
            if node.kind == .BINARY {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
            if node.kind == .CONDITIONAL {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
        }

        if node.kind == .CONDITIONAL {
            if !values.count return .{status = .INVALID};
            child := values[values.count - 1];
            values.count -= 1;
            if frame.stage == 1 {
                frame.left = child;
                frame.stage = 2;
                array_add(*frames, .{node = node.right});
                continue;
            }
            if frame.stage == 2 {
                frame.middle = child;
                frame.stage = 3;
                array_add(*frames, .{node = node.third});
                continue;
            }
            condition := frame.left;
            middle := frame.middle;
            otherwise := child;
            frames.count -= 1;
            result: C_Expression_Type_Result;
            if condition.status != .VALUE {
                result = condition;
            } else if middle.status != .VALUE {
                result = middle;
            } else if otherwise.status != .VALUE {
                result = otherwise;
            } else {
                if middle.type.kind == .INTEGER && !middle.type.is_null_pointer_constant
                    && c_is_null_pointer_constant(generation, bindings, workspace, node.right, middle.type)
                {
                    middle.type.is_null_pointer_constant = true;
                    c_type_store(workspace, node.right, middle);
                }
                if otherwise.type.kind == .INTEGER && !otherwise.type.is_null_pointer_constant
                    && c_is_null_pointer_constant(generation, bindings, workspace, node.third, otherwise.type)
                {
                    otherwise.type.is_null_pointer_constant = true;
                    c_type_store(workspace, node.third, otherwise);
                }
            }
            // ?: cannot be overloaded, but a scoped enum has no implicit conversion to bool.
            if condition.status == .VALUE && condition.type.kind == .INTEGER && condition.type.integer.enum_scoped
                return .{.INVALID, reason = "scoped C++ enum requires explicit conversion in a conditional condition"};
            if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && condition.type.kind != .INTEGER && condition.type.kind != .FLOAT
                && condition.type.kind != .POINTER
                && condition.type.kind != .STRING
            {
                result = .{.INVALID, reason = "C conditional condition is not scalar"};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && c_expression_type_is_arithmetic(middle.type)
                && c_expression_type_is_arithmetic(otherwise.type)
            {
                if generation.c_integer_profile.is_cxx
                    && middle.type.kind == .INTEGER && otherwise.type.kind == .INTEGER
                    && middle.type.integer.enum_owner
                    && middle.type.integer.enum_owner == otherwise.type.integer.enum_owner
                {
                    result = .{status = .VALUE, type = middle.type};
                } else if (middle.type.kind == .INTEGER && middle.type.integer.enum_scoped)
                    || (otherwise.type.kind == .INTEGER && otherwise.type.integer.enum_scoped)
                {
                    result = .{.INVALID, reason = "conditional arms have incompatible scoped C++ enum types"};
                } else {
                    result = .{status = .VALUE, type = c_expression_common_type(
                        *generation.c_integer_profile, middle.type, otherwise.type,
                    )};
                }
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && middle.type.kind == .VOID && otherwise.type.kind == .VOID
            {
                result = .{status = .VALUE, type = .{kind = .VOID}};
            } else if condition.status == .VALUE && middle.status == .VALUE
                && otherwise.status == .VALUE
                && middle.type.kind == .STRING && otherwise.type.kind == .STRING
                && middle.type.string_is_u8 == otherwise.type.string_is_u8
            {
                result = .{status = .VALUE, type = middle.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && middle.type.kind == .POINTER && otherwise.type.kind == .POINTER
                && middle.type.is_null_pointer_constant && otherwise.type.is_null_pointer_constant
            {
                result = .{status = .VALUE, type = middle.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && middle.type.kind == .POINTER && otherwise.type.kind == .INTEGER
                && otherwise.type.is_null_pointer_constant
            {
                result = .{status = .VALUE, type = middle.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && otherwise.type.kind == .POINTER && middle.type.kind == .INTEGER
                && middle.type.is_null_pointer_constant
            {
                result = .{status = .VALUE, type = otherwise.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && middle.type.kind == .POINTER && otherwise.type.kind == .POINTER
                && otherwise.type.is_null_pointer_constant
            {
                result = .{status = .VALUE, type = middle.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && otherwise.type.kind == .POINTER && middle.type.kind == .POINTER
                && middle.type.is_null_pointer_constant
            {
                result = .{status = .VALUE, type = otherwise.type};
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE
                && middle.type.kind == .POINTER && otherwise.type.kind == .POINTER
                && !middle.type.is_null_pointer_constant && !otherwise.type.is_null_pointer_constant
            {
                result = c_pointer_merge_expression_type(generation, middle.type, otherwise.type);
            } else if condition.status == .VALUE && middle.status == .VALUE && otherwise.status == .VALUE {
                result = .{.INVALID, reason = "conditional arms have no compatible C type"};
            }
            c_type_store(workspace, frame.node, result);
            array_add(*values, result);
            continue;
        }

        if node.kind == .CAST {
            if !values.count return .{status = .INVALID};
            operand := values[values.count - 1];
            values.count -= 1;
            frames.count -= 1;
            if operand.status != .VALUE {
                c_type_store(workspace, frame.node, operand);
                array_add(*values, operand);
                continue;
            }
            if frame.left.type.kind == .POINTER {
                source_type := workspace.node_types[c_recipe_offset(node.left)];
                if source_type.status == .VALUE && source_type.type.kind == .INTEGER
                    && !source_type.type.is_null_pointer_constant
                    && !generation.c_integer_profile.is_cxx
                    && c_is_null_pointer_constant(
                        generation, bindings, workspace, node.left, source_type.type,
                    )
                {
                    source_type.type.is_null_pointer_constant = true;
                    c_type_store(workspace, node.left, source_type);
                }
                compatible_pointer_cast := source_type.status == .VALUE
                    && source_type.type.kind == .POINTER
                    && source_type.type.pointer_type
                    && frame.left.type.pointer_type
                    && c_pointer_types_compatible(
                        generation,
                        source_type.type.pointer_type, frame.left.type.pointer_type,
                        c_pointer_source_type_witness(generation, source_type.type),
                        c_pointer_source_type_witness(generation, frame.left.type),
                    );
                if (source_type.status == .VALUE && source_type.type.kind == .INTEGER
                    && source_type.type.is_null_pointer_constant)
                    || (source_type.status == .VALUE && source_type.type.kind == .POINTER
                        && source_type.type.is_null_pointer_constant)
                    || compatible_pointer_cast
                {
                    c_type_store(workspace, frame.node, frame.left);
                    array_add(*values, frame.left);
                    continue;
                }
                result := C_Expression_Type_Result.{.UNSUPPORTED,
                    reason = "C pointer cast requires a null pointer constant or compatible selected pointer type"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            if node.list_initialization && frame.left.type.kind == .INTEGER && operand.type.kind == .FLOAT {
                result := C_Expression_Type_Result.{.INVALID, reason = "C++ list initialization narrows a floating-to-integer conversion"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            if node.list_initialization && frame.left.type.kind == .INTEGER
                && frame.left.type.integer.enum_owner && !frame.left.type.integer.enum_fixed
            {
                result := C_Expression_Type_Result.{.INVALID, reason = "C++ list initialization requires an enum with a fixed underlying type"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            c_type_store(workspace, frame.node, frame.left);
            array_add(*values, frame.left);
            continue;
        }
        if frame.stage == 1 {
            if !values.count return .{status = .INVALID};
            left := values[values.count - 1];
            values.count -= 1;
            if node.kind == .GROUP {
                frames.count -= 1;
                c_type_store(workspace, frame.node, left);
                array_add(*values, left);
                continue;
            }
            // Only unary, address-of and binary nodes reach this point.
            if node.kind != .BINARY && left.status == .VALUE && generation.c_integer_profile.is_cxx
                && cxx_operand_can_overload(left.type)
                return .{.UNSUPPORTED, reason = "cannot establish that the C++ operator is built in"};
            if node.kind == .ADDRESS {
                frames.count -= 1;
                if left.status != .VALUE
                    || (left.type.kind != .OBJECT && left.type.kind != .FUNCTION)
                    || !left.type.declaration || !left.type.declaration.type
                {
                    result := C_Expression_Type_Result.{.UNSUPPORTED,
                        reason = "C address-of requires an admitted object or function declaration"};
                    c_type_store(workspace, frame.node, result);
                    array_add(*values, result);
                    continue;
                }
                pointer_type := c_new_private_pointer_type(
                    generation, left.type.declaration.type, .{},
                );
                if !pointer_type return .{status = .INVALID};
                pointer_type_expression: C_Expression_Type;
                pointer_type_expression.kind = .POINTER;
                pointer_type_expression.pointer_type = pointer_type;
                pointer_type_expression.declaration = left.type.declaration;
                pointer_type_expression.source_type = left.type.source_type;
                pointer_type_expression.source_type_owner = left.type.source_type_owner;
                pointer_type_expression.pointer_qualifier_signature =
                    c_graph_pointer_qualifier_signature(generation, pointer_type);
                pointer_type_expression.pointer_rendered_name =
                    copy_operation_string(generation, get_type_name(pointer_type));
                if !generation.success return .{status = .INVALID};
                workspace.nodes[c_recipe_offset(frame.node)].source_owner = left.type.declaration;
                workspace.nodes[c_recipe_offset(frame.node)].selected_type = pointer_type_expression;
                workspace.nodes[c_recipe_offset(frame.node)].has_selected_type = true;
                result := C_Expression_Type_Result.{status = .VALUE, type = pointer_type_expression};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            if node.kind == .UNARY {
                frames.count -= 1;
                if left.status != .VALUE {
                    c_type_store(workspace, frame.node, left);
                    array_add(*values, left);
                    continue;
                }
                if node.text == "!" {
                    if !c_expression_type_is_arithmetic(left.type)
                        && left.type.kind != .POINTER && left.type.kind != .STRING
                    {
                        left = .{.INVALID, reason = "C logical-not requires a scalar operand"};
                        c_type_store(workspace, frame.node, left);
                        array_add(*values, left);
                        continue;
                    }
                    left = .{status = .VALUE, type = .{kind = .INTEGER,
                        integer = ifx generation.c_integer_profile.is_cxx
                            then generation.c_integer_profile.bool_type
                            else generation.c_integer_profile.signed_int_type}};
                    c_type_store(workspace, frame.node, left);
                    array_add(*values, left);
                    continue;
                }
                if !c_expression_type_is_arithmetic(left.type) {
                    left = .{.UNSUPPORTED, reason = "C unary operator requires an arithmetic operand"};
                    c_type_store(workspace, frame.node, left);
                    array_add(*values, left);
                    continue;
                }
                if node.text == "~" && left.type.kind != .INTEGER {
                    left = .{.INVALID, reason = "bitwise complement of a floating operand"};
                } else if left.type.kind == .INTEGER {
                    left.type.integer = c_integer_promote(
                        *generation.c_integer_profile, .{type = left.type.integer},
                    ).type;
                }
                left.type.is_null_pointer_constant = false;
                c_type_store(workspace, frame.node, left);
                array_add(*values, left);
                continue;
            }
            if left.status != .VALUE {
                frames.count -= 1;
                c_type_store(workspace, frame.node, left);
                array_add(*values, left);
                continue;
            }
            frame.left = left;
            frame.stage = 2;
            array_add(*frames, .{node = node.right});
            continue;
        }

        if !values.count return .{status = .INVALID};
        right := values[values.count - 1];
        values.count -= 1;
        left := frame.left;
        frames.count -= 1;
        if left.status != .VALUE {
            c_type_store(workspace, frame.node, left);
            array_add(*values, left);
            continue;
        }
        if right.status != .VALUE {
            c_type_store(workspace, frame.node, right);
            array_add(*values, right);
            continue;
        }
        // Even a seemingly short-circuited RHS participates in overload resolution.
        if generation.c_integer_profile.is_cxx
            && (cxx_operand_can_overload(left.type) || cxx_operand_can_overload(right.type))
            && !cxx_bound_enum_binary(generation, bindings, workspace, root, frame.node, initializer_owner)
            return .{.UNSUPPORTED, reason = "cannot establish that the C++ operator is built in"};
        comparison := node.text == "==" || node.text == "!=" || node.text == "<" || node.text == ">" || node.text == "<=" || node.text == ">=";
        logical := node.text == "&&" || node.text == "||";
        boolean_type := ifx generation.c_integer_profile.is_cxx
            then generation.c_integer_profile.bool_type
            else generation.c_integer_profile.signed_int_type;
        scalar_left := c_expression_type_is_arithmetic(left.type)
            || left.type.kind == .POINTER || left.type.kind == .STRING;
        scalar_right := c_expression_type_is_arithmetic(right.type)
            || right.type.kind == .POINTER || right.type.kind == .STRING;
        if logical {
            if !scalar_left || !scalar_right {
                result := C_Expression_Type_Result.{.INVALID, reason = "C logical operator requires scalar operands"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            result := C_Expression_Type_Result.{status = .VALUE, type = .{kind = .INTEGER, integer = boolean_type}};
            c_type_store(workspace, frame.node, result);
            array_add(*values, result);
            continue;
        }
        if comparison {
            both_arithmetic := c_expression_type_is_arithmetic(left.type)
                && c_expression_type_is_arithmetic(right.type);
            compatible_pointers := left.type.kind == .POINTER && right.type.kind == .POINTER
                && c_pointer_merge_expression_type(generation, left.type, right.type).status == .VALUE;
            null_pointer_pair := (left.type.kind == .POINTER && right.type.kind == .INTEGER)
                || (right.type.kind == .POINTER && left.type.kind == .INTEGER);
            if null_pointer_pair {
                if left.type.kind == .INTEGER && !left.type.is_null_pointer_constant
                    && c_is_null_pointer_constant(generation, bindings, workspace, node.left, left.type)
                {
                    left.type.is_null_pointer_constant = true;
                    c_type_store(workspace, node.left, left);
                }
                if right.type.kind == .INTEGER && !right.type.is_null_pointer_constant
                    && c_is_null_pointer_constant(generation, bindings, workspace, node.right, right.type)
                {
                    right.type.is_null_pointer_constant = true;
                    c_type_store(workspace, node.right, right);
                }
                null_pointer_pair = ifx left.type.kind == .INTEGER
                    then left.type.is_null_pointer_constant
                    else right.type.is_null_pointer_constant;
            }
            relational := node.text != "==" && node.text != "!=";
            pointer_comparison := compatible_pointers
                || (!relational && null_pointer_pair)
                || (!relational && (left.type.kind == .POINTER && right.type.kind == .POINTER
                    && (left.type.is_null_pointer_constant || right.type.is_null_pointer_constant)));
            if relational && compatible_pointers
                && ((left.type.pointer_type.pointer_to && left.type.pointer_type.pointer_to.type_of_function)
                    || (right.type.pointer_type.pointer_to && right.type.pointer_type.pointer_to.type_of_function))
            {
                pointer_comparison = false;
            }
            if (left.type.kind == .POINTER || right.type.kind == .POINTER)
                && !pointer_comparison
            {
                result := C_Expression_Type_Result.{.INVALID, reason = "C pointer comparison has incompatible selected pointer operands"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            if !both_arithmetic && !pointer_comparison {
                result := C_Expression_Type_Result.{.INVALID, reason = "C comparison operands have no compatible scalar type"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            result := C_Expression_Type_Result.{status = .VALUE, type = .{kind = .INTEGER, integer = boolean_type}};
            c_type_store(workspace, frame.node, result);
            array_add(*values, result);
            continue;
        }
        if node.text == "+" || node.text == "-" {
            if node.text == "-" && left.type.kind == .POINTER
                && right.type.kind == .POINTER
            {
                left_pointee := ifx left.type.pointer_type
                    then left.type.pointer_type.pointer_to else null;
                right_pointee := ifx right.type.pointer_type
                    then right.type.pointer_type.pointer_to else null;
                result: C_Expression_Type_Result;
                if !c_pointer_types_compatible(
                    generation,
                    left.type.pointer_type, right.type.pointer_type,
                    c_pointer_source_type_witness(generation, left.type),
                    c_pointer_source_type_witness(generation, right.type),
                )
                    || !left_pointee || !right_pointee
                    || left_pointee.size <= 0 || left_pointee.type_of_function
                    || right_pointee.size <= 0 || right_pointee.type_of_function
                    || !c_type_same_without_qualifiers(
                        generation,
                        left_pointee, right_pointee,
                        c_pointer_source_type_witness(generation, left.type),
                        c_pointer_source_type_witness(generation, right.type),
                    )
                {
                    result = C_Expression_Type_Result.{.INVALID,
                        reason = "C pointer subtraction requires compatible complete object pointers"};
                } else {
                    result = C_Expression_Type_Result.{status = .VALUE, type = .{
                        kind = .INTEGER,
                        integer = generation.c_integer_profile.ptrdiff_type,
                    }};
                }
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            pointer_and_integer := (left.type.kind == .POINTER && right.type.kind == .INTEGER)
                || (node.text == "+" && left.type.kind == .INTEGER && right.type.kind == .POINTER);
            if pointer_and_integer {
                pointer_operand := ifx left.type.kind == .POINTER then left.type else right.type;
                pointee := ifx pointer_operand.pointer_type
                    then pointer_operand.pointer_type.pointer_to else null;
                result: C_Expression_Type_Result;
                if !pointee || pointee.size <= 0 || pointee.type_of_function
                    || (pointee.size == 0 && !pointee.number_flags)
                {
                    result = C_Expression_Type_Result.{.UNSUPPORTED, reason = "C pointer arithmetic requires a complete object pointee"};
                } else {
                    result = C_Expression_Type_Result.{status = .VALUE, type = pointer_operand};
                }
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
        }
        if !c_expression_type_is_arithmetic(left.type) || !c_expression_type_is_arithmetic(right.type) {
            result := C_Expression_Type_Result.{.UNSUPPORTED, reason = "C binary operator requires arithmetic operands"};
            c_type_store(workspace, frame.node, result);
            array_add(*values, result);
            continue;
        }
        if node.text == "<<" || node.text == ">>" {
            if left.type.kind != .INTEGER || right.type.kind != .INTEGER {
                result := C_Expression_Type_Result.{.INVALID, reason = "C shift operands must be integers"};
                c_type_store(workspace, frame.node, result);
                array_add(*values, result);
                continue;
            }
            left.type.integer = c_integer_promote(
                *generation.c_integer_profile, .{type = left.type.integer},
            ).type;
            c_type_store(workspace, frame.node, left);
            array_add(*values, left);
            continue;
        }
        if (node.text == "%" || node.text == "&" || node.text == "|" || node.text == "^")
            && (left.type.kind != .INTEGER || right.type.kind != .INTEGER)
        {
            result := C_Expression_Type_Result.{.INVALID, reason = "C remainder and bitwise operators require integer operands"};
            c_type_store(workspace, frame.node, result);
            array_add(*values, result);
            continue;
        }
        result := C_Expression_Type_Result.{status = .VALUE, type = c_expression_common_type(
            *generation.c_integer_profile, left.type, right.type,
        )};
        c_type_store(workspace, frame.node, result);
        array_add(*values, result);
    }
    if !generation.success || values.count != 1 return .{status = .INVALID};
    return values[0];
}

resolve_c_integer_type_name :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> C_Integer_Result {
    if !generation.success return .{status = .INVALID};
    name = c_strip_type_qualifiers(name);
    if name == "float" || name == "double" return .{.NOT_INTEGER, reason = "C floating type"};
    extended_reason := c_extended_scalar_type_reason(name);
    if extended_reason return .{.UNSUPPORTED, reason = extended_reason};
    if begins_with(name, "enum ") {
        candidate := slice(name, 5, name.count - 5);
        row_result := source_type_lookup_enum_tag(generation, *generation.parse.source_types, candidate, lookup_scope);
        if row_result.status != .FOUND || !row_result.source_owner || row_result.source_owner.kind != .EnumDecl
            return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enum type % has no unique source owner", name)};
        if !contains(candidate, "::") && !lookup_scope
            && !source_type_is_global_unqualified(row_result.source_owner, candidate)
            return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enum type % is not visible in its source context", name)};
        required_owner := c_scalar_type_requires_emitted_owner(generation, row_result.source_owner, candidate);
        current_owner: *Declaration;
        if bindings && required_owner {
            source_declaration := find_by_usr(generation, row_result.source_owner.usr);
            current := ifx source_declaration
                then current_bindings_lookup_owner(bindings, source_declaration)
                else type_lookup_absent();
            if current.status == .ALLOCATION_FAILED {
                report_error(generation, current.cause);
                return .{status = .INVALID};
            }
            if current.status != .FOUND
                return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enum type % has no current emitted owner", name)};
            current_owner = current.declaration;
        }
        result := c_integer_enum_type_from_cursor(generation, row_result.source_owner.cursor, bindings);
        if result.status != .VALUE || !current_owner return result;
        return c_integer_type_from_graph_owner(generation, current_owner, result.value.type, bindings);
    }

    primitive, primitive_found := parse_c_keyword_type(*generation.c_integer_profile, name);
    if primitive_found return .{status = .VALUE, value = .{type = primitive}};

    row_result := source_type_lookup(generation, *generation.parse.source_types, name, lookup_scope);
    if row_result.status == .AMBIGUOUS
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C type % has multiple source owners", name)};
    if row_result.status != .FOUND || !row_result.source_owner
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C type % has no source owner", name)};
    row := row_result.source_owner;
    if !contains(name, "::") && !lookup_scope && !source_type_is_global_unqualified(row, name)
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C type % is not visible in its source context", name)};
    if row.kind == .EnumDecl {
        required_owner := c_scalar_type_requires_emitted_owner(generation, row, name);
        current_owner: *Declaration;
        if bindings && required_owner {
            source_declaration := find_by_usr(generation, row.usr);
            current := ifx source_declaration
                then current_bindings_lookup_owner(bindings, source_declaration)
                else type_lookup_absent();
            if current.status == .ALLOCATION_FAILED {
                report_error(generation, current.cause);
                return .{status = .INVALID};
            }
            if current.status != .FOUND
                return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enum type % has no current emitted owner", name)};
            current_owner = current.declaration;
        }
        result := c_integer_enum_type_from_cursor(generation, row.cursor, bindings);
        if result.status != .VALUE || !current_owner return result;
        return c_integer_type_from_graph_owner(generation, current_owner, result.value.type, bindings);
    }
    if row.kind != .TypedefDecl && row.kind != .TypeAliasDecl
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C type % is not a scalar typedef or enum", name)};

    required_owner := c_scalar_type_requires_emitted_owner(generation, row, name);
    type_owner: *Declaration;
    current_owner: *Declaration;
    if bindings && required_owner {
        source_declaration := find_by_usr(generation, row.usr);
        current := ifx source_declaration
            then current_cast_owner(generation, bindings, row, source_declaration)
            else type_lookup_absent();
        if current.status == .ALLOCATION_FAILED {
            report_error(generation, current.cause);
            return .{status = .INVALID};
        }
        if current.status != .FOUND
            return .{.UNSUPPORTED, reason = format_operation_string(generation, "C cast type % has no current emitted owner", name)};
        type_owner = current.declaration;
        current_owner = current.declaration;
    } else if required_owner {
        type_owner = find_by_usr(generation, row.usr);
        if !generation.success return .{status = .INVALID};
        current_owner = type_owner;
    }
    underlying := clang_getTypedefDeclUnderlyingType(row.cursor);
    underlying = clang_getCanonicalType(underlying);
    if underlying.kind == .Float || underlying.kind == .Double return .{.NOT_INTEGER, reason = "C floating typedef"};
    value, ok := c_integer_type_from_cx(generation, underlying, bindings);
    if !generation.success return .{status = .INVALID};
    if !ok return .{.UNSUPPORTED, reason = format_operation_string(generation, "C typedef % does not name an admitted integer type", name)};
    if generation.c_integer_profile.is_cxx && underlying.kind == .Enum && !value.enum_owner
        return .{.UNSUPPORTED, reason = "C++ enum typedef has no retained enum identity"};
    value.type_owner = type_owner;
    if current_owner return c_integer_type_from_graph_owner(generation, current_owner, value, bindings);
    return .{status = .VALUE, value = .{type = value}};
}

c_scalar_cast_type_reason :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> string {
    integer := resolve_c_integer_type_name(generation, bindings, name, lookup_scope);
    if integer.status == .VALUE return "";
    if integer.status == .INVALID return integer.reason;
    floating := c_float_type_from_name(generation, bindings, name, lookup_scope);
    if floating.status == .VALUE return "";
    if !generation.success return "";
    extended := c_extended_scalar_type_reason(name);
    if extended return extended;
    if integer.reason return integer.reason;
    return floating.reason;
}

c_integer_type_from_graph_owner :: (
    generation: *Generator_State,
    owner: *Declaration,
    source_type: C_Integer_Type,
    bindings: *Current_Bindings,
) -> C_Integer_Result {
    if !owner return .{status = .VALUE, value = .{type = source_type}};
    graph_type := ifx owner.kind == .ENUM then (cast(*Enum) owner).type else owner.type;
    graph_type = find_underlying_type(graph_type);
    enum_owner := ifx owner.kind == .ENUM
        then cast(*Enum) owner
        else ifx graph_type then graph_type.type_of_enum else null;
    numeric_type := ifx enum_owner then find_underlying_type(enum_owner.type) else graph_type;
    if !numeric_type || numeric_type.size <= 0 || numeric_type.size > 8
        || numeric_type.pointer_to || numeric_type.array_element_type || numeric_type.number_flags & .FLOAT
    {
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "current C type owner % is not an admitted integer type", owner.name)};
    }
    result := source_type;
    width := cast(u8) (numeric_type.size * 8);
    is_signed := (numeric_type.number_flags & .SIGNED) != 0;
    if result.width != width || result.is_signed != is_signed {
        result.width = width;
        result.is_signed = is_signed;
        result.rank_known = false;
        result.special_kind = .ORDINARY;
        result.rank = ifx width <= 8 then .CHAR
            else ifx width <= 16 then .SHORT
            else ifx width <= 32 then .INT
            else .LONG_LONG;
        result.has_enum_promotion = false;
    }
    if generation.c_integer_profile.is_cxx && source_type.enum_owner && !enum_owner
        return .{.UNSUPPORTED, reason = "current type no longer preserves C++ enum identity"};
    result.type_owner = owner;
    result.enum_owner = enum_owner;
    if enum_owner {
        set_enum_promotion_type(generation, *result, bindings);
        if !generation.success return .{status = .INVALID};
    } else {
        result.enum_scoped = false;
        result.enum_fixed = false;
        result.enum_promotion_rank = result.rank;
        result.enum_promotion_width = result.width;
        result.enum_promotion_signed = result.is_signed;
        result.has_enum_promotion = false;
    }
    return .{status = .VALUE, value = .{type = result}};
}

c_integer_enum_type_from_cursor :: (generation: *Generator_State, cursor: CXCursor, bindings: *Current_Bindings) -> C_Integer_Result {
    if !generation.success return .{status = .INVALID};
    underlying := clang_getEnumDeclIntegerType(cursor);
    value, ok := c_integer_type_from_cx(generation, underlying, bindings);
    if !generation.success return .{status = .INVALID};
    if !ok return .{.UNSUPPORTED, reason = "C enum has no admitted integer backing type"};
    type: C_Integer_Type;
    type.rank = value.rank;
    type.width = value.width;
    type.is_signed = value.is_signed;
    type.enum_scoped = clang_EnumDecl_isScoped(cursor) != 0;
    usr := cursor_usr(generation, cursor);
    owner := cast(*Declaration) map_find(*generation.parse.by_usr, usr);
    if !owner {
        owner = cast(*Declaration) get_enum(generation, cursor);
        if !generation.success return .{status = .INVALID};
    }
    if owner && owner.kind == .ENUM type.enum_owner = cast(*Enum) owner;
    type.enum_fixed = type.enum_scoped || c_enum_has_fixed_underlying_type(generation, cursor, type.enum_owner);
    if type.enum_owner set_enum_promotion_type(generation, *type, bindings);
    if !generation.success return .{status = .INVALID};
    return .{status = .VALUE, value = .{type = type}};
}

resolve_c_enum_member_owner :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
) -> Type_Lookup_Result {
    source_member, source_status := source_enum_value_lookup(
        generation, *generation.parse.source_types, name, lookup_scope,
    );
    if source_status == .ALLOCATION_FAILED {
        report_error(generation, "Bindings_Generator: source enumerator lookup allocation failed.");
        return type_lookup_allocation_failed(
            "source enumerator lookup allocation failed",
        );
    }
    if source_status == .AMBIGUOUS
        return type_lookup_ambiguous();
    if source_status != .FOUND || !source_member
        return type_lookup_absent();

    if !bindings {
        target := find_by_usr(generation, source_member.usr);
        if !generation.success
            return type_lookup_allocation_failed(
                "could not resolve the source enumerator declaration",
            );
        return ifx target then type_lookup_found(target) else type_lookup_absent();
    }

    current_enum := current_bindings_resolve_source_enum(
        generation, bindings, source_member.enum_owner,
    );
    if current_enum.status == .ALLOCATION_FAILED {
        report_error(generation, current_enum.cause);
        return current_enum;
    }
    if current_enum.status != .FOUND {
        if current_enum.status == .ABSENT return type_lookup_blocked();
        return current_enum;
    }
    member := current_bindings_lookup_enum_member(
        bindings, current_enum.declaration, source_member.name,
    );
    if member.status == .ALLOCATION_FAILED {
        report_error(generation, member.cause);
        return member;
    }
    if member.status == .ABSENT return type_lookup_blocked();
    return member;
}

evaluate_c_enum_constant_value :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    target: *Declaration,
    name: string,
    source_context: C_Source_Context,
) -> C_Integer_Result {
    if !target || !target.parent || target.parent.kind != .ENUM
        return .{.INVALID, reason = "selected C enumerator has no enum owner"};
    info := info_of(generation, target);
    if !info || !info.has_enum_constant
        return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enumerator % has no retained typed value", name)};
    if info.source_macro_owner {
        if source_projection_matches(generation, info, target.expression) {
            result := evaluate_c_macro_integer(
                generation, info.source_macro_owner, bindings, source_context,
            );
            result.source_declaration = target;
            return result;
        }
        expected := ifx info.enum_source_type.width then *info.enum_source_type else null;
        result := prepare_authored_scalar_value(generation, target, bindings, expected);
        if result.status == .VALUE result.source_declaration = target;
        return result;
    }
    if info.has_source_input {
        if source_projection_matches(generation, info, target.expression) {
            prepared := evaluate_c_source_initializer(generation, target, bindings);
            if !generation.success return .{status = .INVALID};
            if prepared.status != .VALUE return prepared;
            if prepared.is_float || prepared.is_pointer || prepared.is_string
                return .{.UNSUPPORTED, reason = "enum initializer is not an integer value"};
            converted := c_integer_convert(
                *generation.c_integer_profile, prepared.value, info.enum_constant.type,
            );
            if converted.status != .VALUE return converted;
            converted.source_declaration = target;
            preserve_c_source_demand(*converted, prepared);
            return converted;
        }
        edited := prepare_authored_scalar_value(generation, target, bindings);
        if edited.status != .VALUE return edited;
        if info.enum_constant.type.enum_owner
            && !info.enum_constant.type.enum_fixed
            && generation.c_integer_profile.is_cxx
            && !c_integer_enum_value_in_range(
                generation,
                info.enum_constant.type.enum_owner,
                edited.value, bindings,
            )
        {
            if !generation.success return .{status = .INVALID};
            return .{.INVALID, reason = "authored enum value is outside the current enum value range"};
        }
        converted := c_integer_convert(*generation.c_integer_profile, edited.value, info.enum_constant.type);
        if converted.status != .VALUE return converted;
        converted.source_declaration = target;
        return converted;
    }
    if target.expression && target.expression.kind == .LITERAL {
        literal := cast(*Literal) target.expression;
        if literal.raw_value != info.enum_preview
            return .{.UNSUPPORTED, reason = format_operation_string(generation, "C enumerator % was replaced by authored Jai text", name)};
    }
    return .{.VALUE, info.enum_constant, source_declaration = target};
}

// A root C++ macro replacement may name a declaration from a namespace without
// carrying that namespace in its replacement tokens. The current name selects
// a candidate only; the source index and owner identity must confirm it.
c_current_binding_identifier :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    source_context: C_Source_Context,
) -> C_Identifier_Result {
    current := current_bindings_lookup_name(bindings, name);
    if current.status == .ALLOCATION_FAILED {
        report_error(generation, current.cause);
        return .{classification = .FAILED, lookup = current};
    }
    if current.status == .AMBIGUOUS
        return .{classification = .AMBIGUOUS, lookup = current};
    if current.status == .BLOCKED
        return .{classification = .OMITTED, lookup = current};
    if current.status == .ABSENT
        return .{classification = .MISSING, lookup = current};
    if current.status != .FOUND || !current.declaration
        return .{classification = .FAILED, lookup = type_lookup_malformed()};

    target := current.declaration;
    if target.kind == .NAMESPACE {
        return .{
            classification = .NONADDRESSABLE,
            lookup = current,
            reason = format_operation_string(
                generation, "C++ namespace % is not a value", name,
            ),
        };
    }
    if target.kind == .MACRO_DEFINITION {
        effective := c_effective_macro(generation, name);
        if !generation.success
            return .{classification = .FAILED, lookup = type_lookup_malformed()};
        if !effective || !effective.declaration
            return .{classification = .MISSING, lookup = type_lookup_absent()};
        source_macro := current_bindings_lookup_owner(bindings, effective.declaration);
        if source_macro.status == .ALLOCATION_FAILED {
            report_error(generation, source_macro.cause);
            return .{classification = .FAILED, lookup = source_macro};
        }
        if source_macro.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = source_macro};
        if source_macro.status == .BLOCKED
            return .{classification = .OMITTED, lookup = source_macro};
        if source_macro.status == .FOUND && source_macro.declaration == target
            return .{classification = .NONADDRESSABLE, lookup = current};
        return .{classification = .MISSING, lookup = type_lookup_absent()};
    }

    target_info := info_of(generation, target);
    if target.kind == .DECLARATION && target.parent
        && target.parent.kind == .ENUM
        && target_info && !is_null_cursor(target_info.enum_source_cursor)
    {
        enum_info := info_of(generation, target.parent);
        if !enum_info
            return .{classification = .FAILED, lookup = type_lookup_malformed()};
        enum_owner := resolve_c_enum_member_owner(
            generation, bindings, name, enum_info.source_context.lookup_scope,
        );
        if enum_owner.status == .ALLOCATION_FAILED {
            return .{
                classification = .FAILED,
                lookup = enum_owner,
                reason = enum_owner.cause,
            };
        }
        if enum_owner.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = enum_owner};
        if enum_owner.status == .BLOCKED
            return .{classification = .OMITTED, lookup = enum_owner};
        if enum_owner.status != .FOUND
            return .{classification = .MISSING, lookup = enum_owner};
        if enum_owner.declaration != target
            return .{classification = .AMBIGUOUS, lookup = enum_owner};
        constant := evaluate_c_enum_constant_value(
            generation, bindings, target, name, source_context,
        );
        return .{
            classification = .ENUM_CONSTANT,
            lookup = enum_owner,
            constant_value = constant,
            declaration = target,
        };
    }

    if target.kind == .TYPEDEF || target.kind == .STRUCT || target.kind == .ENUM
    {
        if !target_info || !target_info.has_source_type
            return .{classification = .MISSING, lookup = type_lookup_absent()};
        source := source_type_lookup(
            generation,
            *generation.parse.source_types,
            name,
            target_info.source_context.lookup_scope,
        );
        if source.status == .ALLOCATION_FAILED {
            report_error(generation, source.cause);
            return .{classification = .FAILED, lookup = source};
        }
        if source.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = source};
        if source.status != .FOUND || !source.source_owner
            return .{classification = .MISSING, lookup = source};
        source_declaration := find_by_usr(generation, source.source_owner.usr);
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "could not resolve the current C type's source owner",
                ),
            };
        owner := ifx source_declaration
            then current_bindings_resolve_source_owner(
                generation, bindings, source_declaration,
            )
            else current_bindings_resolve_type(bindings, name);
        if owner.status == .ALLOCATION_FAILED {
            report_error(generation, owner.cause);
            return .{classification = .FAILED, lookup = owner};
        }
        if owner.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = owner};
        if owner.status == .BLOCKED || owner.status == .ABSENT
            return .{classification = .OMITTED, lookup = owner};
        if owner.status != .FOUND
            return .{classification = .FAILED, lookup = owner};
        if owner.declaration != target
            return .{classification = .AMBIGUOUS, lookup = owner};
        return .{
            classification = .TYPE_NAME,
            lookup = owner,
            declaration = target,
        };
    }

    if target.kind == .FUNCTION || target.kind == .DECLARATION {
        if !target_info || !target_info.has_source_type
            return .{classification = .MISSING, lookup = type_lookup_absent()};
        source, source_status := source_value_lookup(
            generation,
            *generation.parse.source_types,
            name,
            target_info.source_context.lookup_scope,
        );
        if source_status == .ALLOCATION_FAILED {
            report_error(generation, "Bindings_Generator: scoped C value lookup allocation failed.");
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "scoped C value lookup allocation failed",
                ),
            };
        }
        if source_status == .AMBIGUOUS
            return .{
                classification = .AMBIGUOUS,
                lookup = type_lookup_ambiguous(),
            };
        if source_status != .FOUND || !source
            return .{classification = .MISSING, lookup = type_lookup_absent()};
        source_declaration := find_by_usr(generation, source.usr);
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "could not resolve the current C value's source owner",
                ),
            };
        owner := ifx source_declaration
            then current_bindings_lookup_owner(bindings, source_declaration)
            else type_lookup_absent();
        if owner.status == .ALLOCATION_FAILED {
            report_error(generation, owner.cause);
            return .{classification = .FAILED, lookup = owner};
        }
        if owner.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = owner};
        if owner.status == .BLOCKED || owner.status == .ABSENT
            return .{classification = .OMITTED, lookup = owner};
        if owner.status != .FOUND
            return .{classification = .FAILED, lookup = owner};
        if owner.declaration != target
            return .{classification = .AMBIGUOUS, lookup = owner};
        addressable := c_addressable_declaration_type_from_source_row(
            generation, name, source, target,
        );
        if addressable.status != .VALUE
            return .{
                classification = .NONADDRESSABLE,
                lookup = owner,
                reason = addressable.reason,
            };
        return .{
            classification = ifx addressable.type.kind == .FUNCTION
                then .ADDRESSABLE_FUNCTION else .ADDRESSABLE_OBJECT,
            lookup = owner,
            expression_type = addressable.type,
            declaration = target,
        };
    }

    return .{classification = .NONADDRESSABLE, lookup = current};
}

// Only closed integer initializers: no references, calls, addresses, floating
// conversions, or operators with undefined behavior on some input. Inspect
// the final TU, after preprocessing and implicit target conversions. A failed
// proof merely leaves the local unavailable; it isn't a required default.
closed_integer_child :: (child: CXCursor, parent: CXCursor, data: CXClientData) -> CXChildVisitResult #c_call {
    if child.kind == .TypeRef return .Continue;
    type := clang_getCanonicalType(clang_getCursorType(child));
    if type.kind < .Bool || type.kind > .LongLong || type.kind == .UInt128 return .Break;
    leaves := cast(*s64) data;
    if child.kind == .IntegerLiteral {
        leaves.* -= 1;
        return .Continue;
    }
    if child.kind == .UnexposedExpr || child.kind == .ParenExpr || child.kind == .CStyleCastExpr
        return .Recurse;
    if child.kind == .BinaryOperator && (type.kind == .UInt || type.kind == .ULong || type.kind == .ULongLong) {
        leaves.* += 1;
        if !clang_getCursorBinaryOperatorKind return .Break;
        op := clang_getCursorBinaryOperatorKind(child);
        if op == CXBinaryOperator_Add || op == CXBinaryOperator_Sub || op == CXBinaryOperator_Mul return .Recurse;
    }
    return .Break;
}

local_integer_value :: (generation: *Generator_State, cursor: CXCursor) -> C_Integer_Result {
    // The target AST records the exact macro history, but can't replay an
    // edited graph. Don't bake through any callback that can make edits.
    options := *generation.generator.options;
    if options.visitor || options.will_print_bindings || options.get_func_args_for_printing
        || cursor.kind != .VarDecl || clang_getCursorLinkage(cursor) != CXLinkage_Internal
        || clang_getCursorSemanticParent(cursor).kind != .TranslationUnit
        || !clang_isCursorDefinition(cursor) || clang_getCursorTLSKind(cursor)
        || !is_user_cursor(generation, cursor) return .{status = .UNSUPPORTED};
    type := clang_getCanonicalType(clang_getCursorType(cursor));
    if !clang_isConstQualifiedType(type) || clang_isVolatileQualifiedType(type)
        || type.kind == .Enum return .{status = .UNSUPPORTED};
    integer, supported := c_integer_type_from_cx(generation, type);
    if !supported return .{status = .UNSUPPORTED};
    // Each binary operation requires one more leaf. Do not accept an
    // opaque UnexposedExpr in place of a literal.
    leaves := 1;
    if clang_visitChildren(cursor, closed_integer_child, *leaves) || leaves return .{status = .UNSUPPORTED};
    result := clang_Cursor_Evaluate(cursor);
    if !result return .{status = .UNSUPPORTED};
    defer clang_EvalResult_dispose(result);
    if clang_EvalResult_getKind(result) != CXEval_Int return .{status = .UNSUPPORTED};
    bits := ifx clang_EvalResult_isUnsignedInt(result) then clang_EvalResult_getAsUnsigned(result)
        else cast,no_check(u64) clang_EvalResult_getAsLongLong(result);
    return .{status = .VALUE, value = c_integer_normalize(.{integer, bits})};
}

resolve_c_identifier :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    lookup_scope: string = "",
    source_context: C_Source_Context = .{},
) -> C_Identifier_Result {
    enum_owner := resolve_c_enum_member_owner(
        generation, bindings, name, lookup_scope,
    );
    if enum_owner.status == .ALLOCATION_FAILED {
        return .{
            classification = .FAILED,
            lookup = enum_owner,
            reason = enum_owner.cause,
        };
    }
    if enum_owner.status == .AMBIGUOUS
        return .{classification = .AMBIGUOUS, lookup = enum_owner};
    if enum_owner.status == .BLOCKED {
        return .{classification = .OMITTED, lookup = enum_owner};
    }
    if enum_owner.status == .MALFORMED
        return .{classification = .FAILED, lookup = enum_owner};
    if enum_owner.status == .FOUND {
        constant := evaluate_c_enum_constant_value(
            generation,
            bindings,
            enum_owner.declaration,
            name,
            source_context,
        );
        return .{
            classification = .ENUM_CONSTANT,
            lookup = enum_owner,
            constant_value = constant,
        };
    }

    source_value, value_status := source_value_lookup(
        generation, *generation.parse.source_types, name, lookup_scope,
    );
    if value_status == .ALLOCATION_FAILED {
        report_error(generation, "Bindings_Generator: source value lookup allocation failed.");
        return .{
            classification = .FAILED,
            lookup = type_lookup_allocation_failed(
                "source value lookup allocation failed",
            ),
        };
    }
    if value_status == .AMBIGUOUS
        return .{
            classification = .AMBIGUOUS,
            lookup = type_lookup_ambiguous(),
        };
    if value_status == .FOUND && source_value {
        declaration := find_by_usr(generation, source_value.usr);
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "could not resolve the source value declaration",
                ),
            };
        if !declaration && source_context.macro_output {
            value := local_integer_value(generation, source_value.cursor);
            if value.status == .VALUE return .{classification = .LOCAL_INTEGER, constant_value = value};
        }
        if !declaration
            return .{
                classification = .MISSING,
                lookup = type_lookup_absent(),
            };
        current := ifx bindings
            then current_bindings_lookup_owner(bindings, declaration)
            else type_lookup_found(declaration);
        if current.status == .ALLOCATION_FAILED {
            report_error(generation, current.cause);
            return .{classification = .FAILED, lookup = current};
        }
        if current.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = current};
        if current.status == .BLOCKED || current.status == .ABSENT
            return .{classification = .OMITTED, lookup = current};
        if current.status != .FOUND
            return .{classification = .FAILED, lookup = current};
        addressable := c_addressable_declaration_type_from_source_row(
            generation, name, source_value, current.declaration,
        );
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "could not classify the source value declaration",
                ),
            };
        if addressable.status != .VALUE
            return .{
                classification = .NONADDRESSABLE,
                lookup = current,
                reason = addressable.reason,
            };
        result: C_Identifier_Result;
        result.lookup = current;
        result.expression_type = addressable.type;
        result.declaration = current.declaration;
        result.classification = ifx addressable.type.kind == .FUNCTION
            then .ADDRESSABLE_FUNCTION
            else ifx addressable.type.kind == .OBJECT then .ADDRESSABLE_OBJECT
            else .NONADDRESSABLE;
        if result.classification == .NONADDRESSABLE
            result.reason = "C source value is not an addressable object or function";
        return result;
    }

    source_type := source_type_lookup(
        generation, *generation.parse.source_types, name, lookup_scope,
    );
    if source_type.status == .ALLOCATION_FAILED {
        report_error(generation, source_type.cause);
        return .{classification = .FAILED, lookup = source_type};
    }
    if source_type.status == .AMBIGUOUS
        return .{classification = .AMBIGUOUS, lookup = source_type};
    if source_type.status == .FOUND && source_type.source_owner {
        source_declaration := find_by_usr(
            generation, source_type.source_owner.usr,
        );
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = type_lookup_allocation_failed(
                    "could not resolve the source type declaration",
                ),
            };
        current := ifx bindings
            then ifx source_declaration
                then current_bindings_resolve_source_owner(
                    generation, bindings, source_declaration,
                )
                else current_bindings_resolve_type(
                    bindings, source_type.source_owner.qualified_name,
                )
            else ifx source_declaration
                then type_lookup_found(source_declaration)
                else type_lookup_absent();
        if current.status == .ALLOCATION_FAILED {
            report_error(generation, current.cause);
            return .{classification = .FAILED, lookup = current};
        }
        if current.status == .AMBIGUOUS
            return .{classification = .AMBIGUOUS, lookup = current};
        if current.status == .BLOCKED || current.status == .ABSENT
            return .{classification = .OMITTED, lookup = current};
        if current.status != .FOUND
            return .{classification = .FAILED, lookup = current};
        return .{
            classification = .TYPE_NAME,
            lookup = current,
            declaration = current.declaration,
        };
    }

    if bindings {
        current := c_current_binding_identifier(
            generation, bindings, name, source_context,
        );
        if !generation.success
            return .{
                classification = .FAILED,
                lookup = current.lookup,
                reason = current.reason,
            };
        if current.classification != .MISSING return current;
    }
    effective := c_effective_macro(generation, name);
    if effective && effective.declaration
        return .{
            classification = .NONADDRESSABLE,
            lookup = type_lookup_absent(),
        };
    return .{
        classification = .MISSING,
        lookup = type_lookup_absent(),
    };
}

c_identifier_expression_type :: (
    generation: *Generator_State,
    name: string,
    identifier: C_Identifier_Result,
) -> C_Expression_Type_Result {
    if identifier.classification == .ENUM_CONSTANT || identifier.classification == .LOCAL_INTEGER {
        if identifier.constant_value.status != .VALUE
            return .{
                identifier.constant_value.status,
                reason = identifier.constant_value.reason,
            };
        return .{status = .VALUE, type = .{
            kind = .INTEGER,
            integer = identifier.constant_value.value.type,
        }};
    }
    if identifier.classification == .ADDRESSABLE_OBJECT
        || identifier.classification == .ADDRESSABLE_FUNCTION
    {
        return .{status = .VALUE, type = identifier.expression_type};
    }
    reason := identifier.reason;
    if !reason {
        if identifier.classification == .TYPE_NAME {
            reason = format_operation_string(
                generation, "C type name % is used as a value", name,
            );
        } else if identifier.classification == .MISSING {
            reason = format_operation_string(
                generation, "C identifier % has no current canonical C declaration", name,
            );
        } else if identifier.classification == .OMITTED {
            reason = format_operation_string(
                generation, "C identifier % is omitted from the current emitted graph", name,
            );
        } else if identifier.classification == .AMBIGUOUS {
            reason = format_operation_string(
                generation, "C identifier % has multiple current owners", name,
            );
        } else if identifier.classification == .NONADDRESSABLE {
            reason = format_operation_string(
                generation, "C identifier % is not an addressable object or function", name,
            );
        } else if identifier.classification == .FAILED {
            reason = ifx identifier.lookup.cause then identifier.lookup.cause
                else "C identifier resolution failed";
        } else if identifier.classification == .ENUM_CONSTANT {
            reason = "C enumerator has no current value";
        } else {
            reason = "C addressable identifier has no C type";
        }
    }
    if !generation.success return .{.INVALID, reason = reason};
    if identifier.classification == .FAILED
        return .{.INVALID, reason = reason};
    return .{.UNSUPPORTED, reason = reason};
}

c_identifier_constant_value :: (
    generation: *Generator_State,
    name: string,
    identifier: C_Identifier_Result,
) -> C_Integer_Result {
    if identifier.classification == .ENUM_CONSTANT || identifier.classification == .LOCAL_INTEGER
        return identifier.constant_value;
    if identifier.classification == .ADDRESSABLE_OBJECT {
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C object % is not a compile-time scalar constant", name,
        )};
    }
    if identifier.classification == .ADDRESSABLE_FUNCTION {
        return .{.UNSUPPORTED, reason = format_operation_string(
            generation, "C function % is not a compile-time scalar constant", name,
        )};
    }
    typed := c_identifier_expression_type(generation, name, identifier);
    return .{typed.status, reason = typed.reason};
}

c_literal_integer_value :: (generation: *Generator_State, token: string) -> C_Integer_Result {
    if token == "true" return .{status = .VALUE, value = .{generation.c_integer_profile.bool_type, 1}};
    if token == "false" return .{status = .VALUE, value = .{generation.c_integer_profile.bool_type, 0}};
    if token.count && token[0] == #char "'" {
        value, ok := decode_c_character_constant(token);
        if !ok return .{.UNSUPPORTED, reason = "multicharacter or non-ASCII C character constant is not admitted"};
        type := ifx generation.parse.cxx_input then generation.c_integer_profile.char_type else generation.c_integer_profile.signed_int_type;
        return .{status = .VALUE, value = .{type, value}};
    }
    if is_c_float_token(token) {
        query := cast(*Float_Lexical_Query) map_find(*generation.parse.float_query_by_token, token);
        if !query || !query.ready {
            reason := ifx query then query.reason else "C floating token has no target-format lexical result";
            return .{ifx query && query.status != .VALUE then query.status else .UNSUPPORTED, reason = reason};
        }
        result: C_Integer_Result;
        result.status = .VALUE;
        result.is_float = true;
        result.float_width = query.width;
        result.float_bits = query.bits;
        return result;
    }
    return parse_c_integer_token(generation, token);
}

c_integer_exact_in_float :: (value: C_Integer_Value, float_width: u8) -> bool {
    value = c_integer_normalize(value);
    magnitude := value.bits;
    if value.type.is_signed {
        signed := c_integer_signed_value(value);
        if signed < 0 magnitude = cast,no_check(u64) (-(signed + 1)) + 1;
        else magnitude = cast(u64) signed;
    }
    if magnitude == 0 return true;
    precision := ifx float_width == 32 then 24 else 53;
    bit_count: u8;
    trailing_zeroes: u8;
    shifted := magnitude;
    while shifted {
        if shifted & 1 { break; }
        trailing_zeroes += 1;
        shifted >>= 1;
    }
    while magnitude {
        bit_count += 1;
        magnitude >>= 1;
    }
    return bit_count - trailing_zeroes <= precision;
}

c_float_to_integer :: (
    generation: *Generator_State,
    width: u8,
    bits: u64,
    target: C_Integer_Type,
    bindings: *Current_Bindings,
    source_context: C_Source_Context = .{},
) -> C_Integer_Result {
    float_policy_supported := ifx source_context.float_profile
        then c_source_float_operations_supported(source_context)
        else generation.c_float_profile.float_operations_supported;
    if !float_policy_supported
        return .{.UNSUPPORTED, reason = "selected target floating conversion policy is not admitted"};
    profile := *generation.c_integer_profile;
    if target.enum_owner && !target.enum_fixed && profile.is_cxx {
        negative := ifx width == 32
            then (bits & cast(u64) 0x80000000) != 0
            else (bits & cast(u64) 0x8000000000000000) != 0;
        intermediate_type := ifx negative
            then profile.signed_long_long_type
            else profile.unsigned_long_long_type;
        original := c_float_convert_to_integer(width, bits, intermediate_type);
        if original.status != .VALUE return original;
        if !c_integer_enum_value_in_range(generation, target.enum_owner, original.value, bindings) {
            if !generation.success return .{status = .INVALID};
            return .{.INVALID, reason = "C++ floating conversion is outside the value range of an unscoped enum"};
        }
        return c_integer_convert(profile, original.value, target);
    }
    result := c_float_convert_to_integer(width, bits, target);
    return result;
}

// A symbolic address is printable as a relocation, not proof of non-nullness:
// an undefined weak object or function can resolve to null. Only demand truth
// when evaluating a selected operand, not when constructing the address.
c_result_truth :: (
    generation: *Generator_State,
    source: C_Source_Context,
    value: C_Integer_Result,
) -> C_Integer_Result {
    if value.status != .VALUE return value;
    if value.address_declaration
        return .{.UNSUPPORTED, reason = "C address truth depends on symbol resolution"};
    if value.is_float && !c_source_float_operations_supported(source)
        return .{.UNSUPPORTED, reason = "selected target floating truth policy is not admitted"};
    truth := ifx value.is_pointer then !value.pointer_is_null
        else ifx value.is_string then true else c_float_result_truth(value);
    result_type := ifx generation.c_integer_profile.is_cxx
        then generation.c_integer_profile.bool_type
        else generation.c_integer_profile.signed_int_type;
    return .{status = .VALUE, value = .{result_type, cast(u64) truth}};
}

c_pointer_add_offset :: (
    pointer: C_Integer_Result,
    integer: C_Integer_Result,
    subtract: bool,
) -> C_Integer_Result {
    object_address := pointer.is_address && pointer.address_declaration
        && !pointer.address_is_function;
    if !pointer.is_pointer || pointer.pointer_is_null || !object_address
        || integer.status != .VALUE || integer.is_float || integer.is_pointer || integer.is_string
        || !pointer.pointer_type || !pointer.pointer_type.pointer_to
    {
        return .{.UNSUPPORTED, reason = "C pointer arithmetic requires a selected object address and integer offset"};
    }
    pointee := pointer.pointer_type.pointer_to;
    if pointee.size <= 0 || pointee.type_of_function
        return .{.UNSUPPORTED, reason = "C pointer arithmetic has no complete object layout"};
    offset_type := integer.value.type;
    if offset_type.enum_scoped
        return .{.INVALID, reason = "scoped C++ enum is not a pointer offset"};
    magnitude := c_integer_normalize(integer.value).bits;
    negative := false;
    if offset_type.is_signed {
        signed := c_integer_signed_value(integer.value);
        negative = signed < 0;
        if negative magnitude = cast,no_check(u64) (-(signed + 1)) + 1;
    }
    if subtract negative = !negative;
    limit := ifx negative then cast(u64) 0x8000000000000000 else cast(u64) S64_MAX;
    if cast(u64) pointee.size > limit
        || magnitude > limit / cast(u64) pointee.size
    {
        return .{.INVALID, reason = "C pointer offset exceeds the admitted address range"};
    }
    byte_magnitude := magnitude * cast(u64) pointee.size;
    delta := ifx negative {
        ifx byte_magnitude == cast(u64) 0x8000000000000000
            then S64_MIN
            else -cast(s64) byte_magnitude;
    } else cast(s64) byte_magnitude;
    combined: s64;
    if delta > 0 && pointer.address_displacement > S64_MAX - delta
        || delta < 0 && pointer.address_displacement < S64_MIN - delta
    {
        return .{.INVALID, reason = "C pointer displacement overflows the admitted range"};
    }
    combined = pointer.address_displacement + delta;
    extent_type := find_underlying_type(pointer.address_declaration.type);
    if !extent_type || extent_type.size < 0 || combined < 0 || combined > extent_type.size
        return .{.INVALID, reason = "C pointer arithmetic leaves the selected source object"};
    result := pointer;
    result.address_displacement = combined;
    return result;
}

c_pointer_difference :: (
    generation: *Generator_State,
    left: C_Integer_Result,
    right: C_Integer_Result,
    left_source_type: CXType = .{},
    right_source_type: CXType = .{},
) -> C_Integer_Result {
    if !left.is_pointer || !right.is_pointer
        || !left.is_address || !right.is_address
        || !left.address_declaration || left.address_declaration != right.address_declaration
        || left.address_is_function || right.address_is_function
        || !left.pointer_type || !right.pointer_type
        || !left.pointer_type.pointer_to || !right.pointer_type.pointer_to
    {
        return .{.UNSUPPORTED, reason = "C pointer subtraction has no admitted same-array address identity"};
    }
    left_pointee := left.pointer_type.pointer_to;
    right_pointee := right.pointer_type.pointer_to;
    if !c_type_same_without_qualifiers(
        generation,
        left_pointee, right_pointee, left_source_type, right_source_type,
    )
        || left_pointee.size <= 0 || left_pointee.type_of_function
        || right_pointee.size <= 0 || right_pointee.type_of_function
    {
        return .{.INVALID, reason = "C pointer subtraction requires compatible complete object pointees"};
    }
    element_size := left_pointee.size;
    byte_difference := left.address_displacement - right.address_displacement;
    if byte_difference % element_size != 0
        return .{.INVALID, reason = "C pointer difference is not an integral element count"};
    difference := byte_difference / element_size;
    result_type := generation.c_integer_profile.ptrdiff_type;
    if !result_type.width || !result_type.is_signed
        return .{.UNSUPPORTED, reason = "target ptrdiff_t has no admitted signed representation"};
    if result_type.width < 64 {
        limit := cast(s64) (cast(u64) 1 << (result_type.width - 1));
        if difference < -limit || difference >= limit
            return .{.INVALID, reason = "C pointer difference is outside the target ptrdiff_t range"};
    }
    return .{status = .VALUE, value = .{
        result_type,
        cast,no_check(u64) difference & c_integer_mask(result_type.width),
    }};
}

c_compare_pointer_values :: (
    generation: *Generator_State,
    operation: string,
    left: C_Integer_Result,
    right: C_Integer_Result,
) -> C_Integer_Result {
    if !left.is_pointer || !right.is_pointer
        return .{.INVALID, reason = "C pointer comparison has no pointer value"};
    order: s32;
    if left.pointer_is_null || right.pointer_is_null {
        if left.address_declaration || right.address_declaration
            return .{.UNSUPPORTED, reason = "C address comparison with null depends on symbol resolution"};
        if !left.pointer_is_null order = 1;
        else if !right.pointer_is_null order = -1;
    } else if left.is_address && right.is_address
        && left.address_declaration && right.address_declaration
    {
        // Distinct declarations may alias. An end pointer can also coincide
        // with the beginning of an adjacent object.
        if left.address_declaration != right.address_declaration
            return .{.UNSUPPORTED, reason = "comparison of distinct C symbols depends on address resolution"};
        order = ifx left.address_displacement < right.address_displacement then -1
            else ifx left.address_displacement > right.address_displacement then 1 else 0;
    } else if left.is_address && right.is_address
        && left.address_bits && right.address_bits
    {
        order = ifx left.address_bits < right.address_bits then -1
            else ifx left.address_bits > right.address_bits then 1 else 0;
    } else if operation == "==" || operation == "!=" {
        return .{.UNSUPPORTED, reason = "C pointer comparison has no admitted address identity"};
    } else {
        return .{.UNSUPPORTED, reason = "relational C pointer comparison has no admitted address identity"};
    }
    answer := ifx operation == "==" then order == 0
        else ifx operation == "!=" then order != 0
        else ifx operation == "<" then order < 0
        else ifx operation == ">" then order > 0
        else ifx operation == "<=" then order <= 0
        else order >= 0;
    return .{status = .VALUE, value = .{
        ifx generation.c_integer_profile.is_cxx
            then generation.c_integer_profile.bool_type
            else generation.c_integer_profile.signed_int_type,
        cast(u64) answer,
    }};
}

c_leaf_value :: (node: *C_Expression_Node) -> C_Integer_Result {
    if node.kind == .STRING return .{.VALUE, is_string = true, string_value = node.string_value};
    return node.scalar_value;
}

evaluate_c_expression :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    workspace: C_Expression_Read_View,
    root: C_Recipe_Index,
) -> C_Integer_Result {
    if !generation.success || c_recipe_offset(root) >= workspace.nodes.count return .{status = .INVALID};
    frames: [..] C_Evaluation_Frame;
    frames.allocator = generation.allocator;
    defer array_free(frames);
    values: [..] C_Integer_Result;
    values.allocator = generation.allocator;
    defer array_free(values);
    array_add(*frames, .{node = root});
    while frames.count && generation.success {
        frame_index := frames.count - 1;
        frame := *frames[frame_index];
        node := workspace.nodes[c_recipe_offset(frame.node)];
        if frame.stage == 0 {
            if node.kind == .SCALAR || node.kind == .LITERAL || node.kind == .STRING {
                frames.count -= 1;
                array_add(*values, c_leaf_value(*node));
                continue;
            }
            if node.kind == .NULLPTR {
                result := C_Integer_Result.{
                    .VALUE,
                    is_pointer = true,
                    is_null_pointer_constant = true,
                    pointer_is_null = true,
                };
                frames.count -= 1;
                array_add(*values, result);
                continue;
            }
            if node.kind == .ADDRESS {
                typed := workspace.node_types[c_recipe_offset(frame.node)];
                frames.count -= 1;
                if typed.status != .VALUE || typed.type.kind != .POINTER
                    || !node.source_owner
                {
                    array_add(*values,
                        .{.UNSUPPORTED, reason = "C address expression has no selected declaration identity"});
                    continue;
                }
                result := c_pointer_result_value(generation, typed.type);
                if result.status == .VALUE {
                    result.is_address = true;
                    result.pointer_is_null = false;
                    result.address_declaration = node.source_owner;
                    result.address_is_function =
                        workspace.node_types[c_recipe_offset(node.left)].type.kind == .FUNCTION;
                }
                array_add(*values, result);
                continue;
            }
            if node.kind == .IDENTIFIER {
                typed := workspace.node_types[c_recipe_offset(frame.node)];
                frames.count -= 1;
                if typed.status != .VALUE {
                    array_add(*values, .{typed.status, reason = typed.reason});
                } else if typed.type.kind == .INTEGER {
                    if node.scalar_value.status == .VALUE
                        array_add(*values, node.scalar_value)
                    else
                        array_add(*values, .{.INVALID, reason = "C enumerator has no retained scalar value"});
                } else if typed.type.kind == .OBJECT || typed.type.kind == .FUNCTION {
                    identifier: C_Identifier_Result;
                    identifier.classification = ifx typed.type.kind == .OBJECT
                        then .ADDRESSABLE_OBJECT else .ADDRESSABLE_FUNCTION;
                    identifier.expression_type = typed.type;
                    array_add(*values,
                        c_identifier_constant_value(generation, node.text, identifier));
                } else {
                    array_add(*values, .{.UNSUPPORTED, reason = format_operation_string(
                        generation,
                        "C identifier % is not a compile-time scalar constant",
                        node.text,
                    )});
                }
                continue;
            }
            if node.kind == .ZERO {
                target := resolve_c_integer_type_name(
                    generation, bindings, node.text, workspace.source_context.lookup_scope,
                );
                frames.count -= 1;
                if target.status == .VALUE {
                    array_add(*values, .{status = .VALUE, value = .{target.value.type, 0}});
                } else {
                    float_target := c_float_type_from_name(
                        generation, bindings, node.text, workspace.source_context.lookup_scope,
                    );
                    if float_target.status == .VALUE {
                        result := C_Integer_Result.{.VALUE, is_float = true, float_width = float_target.type.float_width, float_type_owner = float_target.type.type_owner};
                        array_add(*values, result);
                    } else {
                        pointer_target := c_pointer_type_from_name(
                            generation, bindings, node.text, workspace.source_context.lookup_scope,
                        );
                        if pointer_target.status == .VALUE {
                            result := c_pointer_result_value(generation, pointer_target.type);
                            array_add(*values, result);
                        } else {
                            failure: C_Integer_Result;
                            failure.status = pointer_target.status;
                            failure.reason = pointer_target.reason;
                            array_add(*values, failure);
                        }
                    }
                }
                continue;
            }
            if node.kind == .UNARY || node.kind == .CAST || node.kind == .GROUP {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
            if node.kind == .BINARY {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
            if node.kind == .CONDITIONAL {
                frame.stage = 1;
                array_add(*frames, .{node = node.left});
                continue;
            }
            frames.count -= 1;
            array_add(*values, .{.UNSUPPORTED, reason = "unsupported C constant node"});
            continue;
        }

        if node.kind == .CONDITIONAL {
            if !values.count return .{status = .INVALID};
            value := values[values.count - 1];
            values.count -= 1;
            if frame.stage == 1 {
                frame.left = c_result_truth(generation, workspace.source_context, value);
                if frame.left.status != .VALUE {
                    frames.count -= 1;
                    array_add(*values, frame.left);
                    continue;
                }
                frame.stage = 2;
                selected := ifx frame.left.value.bits then node.right else node.third;
                array_add(*frames, .{node = selected});
                continue;
            }
            frames.count -= 1;
            if value.status != .VALUE {
                array_add(*values, value);
                continue;
            }
            result_type := workspace.node_types[c_recipe_offset(frame.node)];
            selected_node := ifx frame.left.value.bits then node.right else node.third;
            selected_type := workspace.node_types[c_recipe_offset(selected_node)];
            if result_type.status != .VALUE {
                array_add(*values,
                    .{result_type.status, reason = result_type.reason});
                continue;
            }
            if result_type.type.kind == .FLOAT {
                if value.is_float {
                    value = c_float_result_convert(
                        value.float_width, value.float_bits, result_type.type.float_width,
                        result_type.type.type_owner,
                    );
                } else {
                    value = c_float_result_from_integer(
                        result_type.type.float_width, value.value, result_type.type.type_owner,
                    );
                }
            } else if result_type.type.kind == .INTEGER && selected_type.status == .VALUE
                && selected_type.type.kind == .INTEGER && value.is_float == false
            {
                value = c_integer_convert_for_expression(
                    generation, value.value, result_type.type.integer, bindings,
                );
            } else if result_type.type.kind == .POINTER {
                if value.is_pointer && value.is_null_pointer_constant {
                    value = c_pointer_result_value(generation, result_type.type);
                } else if value.is_pointer
                    && c_pointer_types_compatible(
                        generation,
                        value.pointer_type, result_type.type.pointer_type,
                        c_pointer_source_type_witness(generation, selected_type.type),
                        c_pointer_source_type_witness(generation, result_type.type),
                    )
                    && c_pointer_qualifier_views_compatible(
                        generation,
                        value.pointer_qualifier_signature,
                        result_type.type.pointer_qualifier_signature,
                    )
                {
                    value = c_retarget_pointer_value(generation, value, result_type.type);
                } else if selected_type.status == .VALUE
                    && selected_type.type.kind == .INTEGER
                    && selected_type.type.is_null_pointer_constant
                    && !value.is_float && value.value.bits == 0
                {
                    value = c_pointer_result_value(generation, result_type.type);
                } else {
                    value = .{.UNSUPPORTED, reason = "selected conditional pointer arm has no admitted address representation"};
                }
            } else if result_type.type.kind == .STRING {
                if !value.is_string || selected_type.type.kind != .STRING
                    || selected_type.type.string_is_u8 != result_type.type.string_is_u8
                {
                    value = .{.UNSUPPORTED, reason = "selected conditional string arm has no admitted byte representation"};
                }
            } else if result_type.type.kind == .VOID {
                value = .{status = .VALUE};
            } else if result_type.type.kind != .INTEGER {
                value = .{.UNSUPPORTED, reason = "selected conditional value has no admitted C result representation"};
            }
            array_add(*values, value);
            continue;
        }

        if node.kind == .UNARY || node.kind == .CAST || node.kind == .GROUP {
            if !values.count return .{status = .INVALID};
            operand := values[values.count - 1];
            values.count -= 1;
            frames.count -= 1;
            if operand.status != .VALUE {
                array_add(*values, operand);
                continue;
            }
            if node.kind == .GROUP {
                array_add(*values, operand);
                continue;
            }
            result: C_Integer_Result;
            if node.kind == .UNARY {
                if node.text == "!" && (operand.is_pointer || operand.is_string || operand.is_float) {
                    result = c_result_truth(generation, workspace.source_context, operand);
                    if result.status == .VALUE result.value.bits = cast(u64) (result.value.bits == 0);
                } else if operand.is_float {
                    if node.text == "+" {
                        result = operand;
                        result.float_type_owner = null;
                    } else if node.text == "-" {
                        result = operand;
                        result.float_bits = c_float_negate(result.float_width, result.float_bits);
                        result.float_type_owner = null;
                    } else result = .{.INVALID, reason = "bitwise complement of a floating operand"};
                } else result = c_integer_apply_unary(
                    *generation.c_integer_profile, node.text, operand.value,
                );
            }
            else {
                target := resolve_c_integer_type_name(
                    generation, bindings, node.text, workspace.source_context.lookup_scope,
                );
                if target.status == .VALUE && (operand.is_pointer || operand.is_string) {
                    if target.value.type.rank != .BOOL || node.list_initialization {
                        result = .{.UNSUPPORTED, reason = "C address has no admitted integer representation"};
                    } else {
                        result = c_result_truth(generation, workspace.source_context, operand);
                        if result.status == .VALUE result.value.type = target.value.type;
                    }
                } else if target.status == .VALUE {
                    if node.list_initialization && operand.is_float
                        return .{.INVALID, reason = "C++ list initialization narrows a floating-to-integer conversion"};
                    if operand.is_float result = c_float_to_integer(
                        generation, operand.float_width, operand.float_bits,
                        target.value.type, bindings, workspace.source_context,
                    );
                    else result = c_integer_convert_for_expression(
                        generation, operand.value, target.value.type, bindings,
                    );
                    if node.list_initialization && result.status == .VALUE && !operand.is_float {
                        source_signed := operand.value.type.is_signed;
                        target_signed := target.value.type.is_signed;
                        source_value := ifx source_signed then c_integer_signed_value(operand.value) else 0;
                        preserved: bool;
                        if source_signed {
                            if target_signed preserved = source_value == c_integer_signed_value(result.value);
                            else preserved = source_value >= 0 && cast(u64) source_value == result.value.bits;
                        } else if target_signed {
                            preserved = c_integer_fits(operand.value.bits, target.value.type)
                                && operand.value.bits == result.value.bits;
                        } else {
                            preserved = operand.value.bits == result.value.bits;
                        }
                        if !preserved return .{.INVALID, reason = "C++ list initialization would narrow the integer value"};
                    } else if node.list_initialization && result.status == .UNSUPPORTED {
                        return .{.INVALID, reason = "C++ list initialization cannot use this implementation-defined integer conversion"};
                    }
                } else {
                    source_type := workspace.node_types[c_recipe_offset(node.left)];
                    if source_type.status != .VALUE {
                        result = .{source_type.status, reason = source_type.reason};
                        array_add(*values, result);
                        continue;
                    }
                    float_target := c_float_type_from_name(
                        generation, bindings, node.text, workspace.source_context.lookup_scope,
                    );
                    if float_target.status != .VALUE {
                        pointer_target := c_pointer_type_from_name(
                            generation, bindings, node.text, workspace.source_context.lookup_scope,
                        );
                        if pointer_target.status != .VALUE {
                            result = .{pointer_target.status, reason = pointer_target.reason};
                        } else if operand.is_pointer && operand.is_null_pointer_constant {
                            result = c_pointer_result_value(generation, pointer_target.type);
                        } else if operand.is_pointer {
                            if !c_pointer_types_compatible(
                                generation,
                                operand.pointer_type, pointer_target.type.pointer_type,
                                c_pointer_source_type_witness(generation, source_type.type),
                                c_pointer_source_type_witness(generation, pointer_target.type),
                            ) {
                                result = .{.UNSUPPORTED, reason = "C pointer cast changes an unadmitted pointer type"};
                            } else {
                                result = c_retarget_pointer_value(
                                    generation, operand, pointer_target.type,
                                );
                            }
                        } else if !operand.is_float
                            && (operand.value.bits == 0
                                || source_type.type.is_null_pointer_constant)
                        {
                            result = c_pointer_result_value(generation, pointer_target.type);
                        } else {
                            result = .{.UNSUPPORTED, reason = "C integer-to-pointer conversion has no established target mapping"};
                        }
                    } else {
                        target_width := float_target.type.float_width;
                        if node.list_initialization && source_type.status == .VALUE && source_type.type.kind == .FLOAT
                            && source_type.type.float_width > target_width
                        {
                            narrowed := c_float_convert_format(
                                operand.float_width, operand.float_bits, target_width,
                            );
                            restored := c_float_convert_format(target_width, narrowed.bits, operand.float_width);
                            if restored.bits != operand.float_bits
                                return .{.INVALID, reason = "C++ list initialization narrows an inexact floating value"};
                        } else if node.list_initialization && source_type.status == .VALUE
                            && source_type.type.kind == .INTEGER && !c_integer_exact_in_float(operand.value, target_width)
                        {
                            return .{.INVALID, reason = "C++ list initialization narrows an inexact integer-to-floating conversion"};
                        }
                        if operand.is_float {
                            if !c_source_float_operations_supported(workspace.source_context) {
                                result = .{.UNSUPPORTED, reason = "selected target floating conversion policy is not admitted"};
                                array_add(*values, result);
                                continue;
                            }
                            result = c_float_result_convert(
                                operand.float_width,
                                operand.float_bits,
                                target_width,
                                float_target.type.type_owner,
                            );
                        } else {
                            if !c_source_float_operations_supported(workspace.source_context) {
                                result = .{.UNSUPPORTED, reason = "selected target floating conversion policy is not admitted"};
                                array_add(*values, result);
                                continue;
                            }
                            result = c_float_result_from_integer(
                                target_width, operand.value, float_target.type.type_owner,
                            );
                        }
                    }
                }
            }
            array_add(*values, result);
            continue;
        }

        if frame.stage == 1 {
            if !values.count return .{status = .INVALID};
            frame.left = values[values.count - 1];
            values.count -= 1;
            frame.stage = 2;
            if node.text == "&&" || node.text == "||" {
                frame.left = c_result_truth(generation, workspace.source_context, frame.left);
                if frame.left.status != .VALUE
                    || (node.text == "&&" && frame.left.value.bits == 0)
                    || (node.text == "||" && frame.left.value.bits != 0)
                {
                    frames.count -= 1;
                    array_add(*values, frame.left);
                    continue;
                }
            }
            array_add(*frames, .{node = node.right});
            continue;
        }

        if !values.count return .{status = .INVALID};
        right := values[values.count - 1];
        values.count -= 1;
        left := frame.left;
        frames.count -= 1;
        if left.status != .VALUE {
            array_add(*values, left);
        } else if right.status != .VALUE {
            array_add(*values, right);
        } else {
            result: C_Integer_Result;
            left_type := workspace.node_types[c_recipe_offset(node.left)];
            right_type := workspace.node_types[c_recipe_offset(node.right)];
            operation_type := workspace.node_types[c_recipe_offset(frame.node)];
            if node.text == "&&" || node.text == "||" {
                result = c_result_truth(generation, workspace.source_context, right);
            } else if (node.text == "+" || node.text == "-")
                && (left.is_pointer || right.is_pointer)
            {
                if node.text == "-" && left.is_pointer && right.is_pointer {
                    result = c_pointer_difference(
                        generation, left, right,
                        c_pointer_source_type_witness(generation, left_type.type),
                        c_pointer_source_type_witness(generation, right_type.type),
                    );
                } else if node.text == "-" && right.is_pointer {
                    result = .{.INVALID, reason = "C integer-minus-pointer is not a valid operation"};
                } else {
                    pointer := ifx left.is_pointer then left else right;
                    offset := ifx left.is_pointer then right else left;
                    result = c_pointer_add_offset(pointer, offset, node.text == "-");
                }
            } else if (node.text == "==" || node.text == "!=" || node.text == "<"
                || node.text == ">" || node.text == "<=" || node.text == ">=")
                && (left_type.type.kind == .POINTER || right_type.type.kind == .POINTER)
            {
                if !left.is_pointer && left_type.type.kind == .INTEGER
                    && left_type.type.is_null_pointer_constant && left.value.bits == 0
                {
                    left = .{
                        .VALUE,
                        is_pointer = true,
                        is_null_pointer_constant = true,
                        pointer_is_null = true,
                    };
                }
                if !right.is_pointer && right_type.type.kind == .INTEGER
                    && right_type.type.is_null_pointer_constant && right.value.bits == 0
                {
                    right = .{
                        .VALUE,
                        is_pointer = true,
                        is_null_pointer_constant = true,
                        pointer_is_null = true,
                    };
                }
                result = c_compare_pointer_values(generation, node.text, left, right);
            } else if left.is_float || right.is_float {
                if !c_source_float_operations_supported(workspace.source_context) {
                    result = .{.UNSUPPORTED, reason = "selected target floating operation policy is not admitted"};
                    array_add(*values, result);
                    continue;
                }
                common := c_expression_common_type(
                    *generation.c_integer_profile,
                    left_type.type,
                    right_type.type,
                );
                left_value := ifx left.is_float
                    then c_float_result_convert(left.float_width, left.float_bits, common.float_width)
                    else c_float_result_from_integer(common.float_width, left.value);
                right_value := ifx right.is_float
                    then c_float_result_convert(right.float_width, right.float_bits, common.float_width)
                    else c_float_result_from_integer(common.float_width, right.value);
                if node.text == "==" || node.text == "!=" || node.text == "<" || node.text == ">" || node.text == "<=" || node.text == ">=" {
                    order, unordered := c_float_compare(common.float_width, left_value.float_bits, right_value.float_bits);
                    answer := ifx node.text == "==" then !unordered && order == 0
                        else ifx node.text == "!=" then unordered || order != 0
                        else ifx node.text == "<" then !unordered && order < 0
                        else ifx node.text == ">" then !unordered && order > 0
                        else ifx node.text == "<=" then !unordered && order <= 0
                        else !unordered && order >= 0;
                    result = .{status = .VALUE, value = .{generation.c_integer_profile.signed_int_type, cast(u64) answer}};
                } else if operation_type.status == .VALUE && operation_type.type.kind == .FLOAT {
                    float_result := c_float_result_operation(
                        node.text,
                        operation_type.type.float_width,
                        left_value.float_bits,
                        right_value.float_bits,
                    );
                    result = .{
                        .VALUE,
                        is_float = true,
                        float_width = operation_type.type.float_width,
                        float_bits = float_result.bits,
                    };
                } else result = .{.UNSUPPORTED, reason = "C floating operation has no admitted result type"};
            } else result = c_integer_apply_binary(
                *generation.c_integer_profile, node.text, left.value, right.value,
            );
            array_add(*values, result);
        }
    }
    if !generation.success || values.count != 1 return .{status = .INVALID};
    return values[0];
}

c_is_null_pointer_constant :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    workspace: C_Expression_Read_View,
    root: C_Recipe_Index,
    type: C_Expression_Type,
    evaluated: *C_Integer_Result = null,
) -> bool {
    if type.kind != .INTEGER return false;
    if generation.c_integer_profile.is_cxx {
        node_index := root;
        while workspace.nodes[c_recipe_offset(node_index)].kind == .GROUP
            node_index = workspace.nodes[c_recipe_offset(node_index)].left;
        index := c_recipe_offset(node_index);
        return workspace.nodes[index].kind == .LITERAL
            && workspace.node_types[index].type.is_null_pointer_constant;
    }
    value := ifx evaluated then evaluated.* else evaluate_c_expression(generation, bindings, workspace, root);
    if !generation.success || value.status != .VALUE || value.is_float
        || value.is_pointer || c_integer_normalize(value.value).bits != 0 return false;
    // An ordinary const object read in C isn't an integer constant
    // expression. Even a known zero cannot establish a null pointer.
    if workspace.source_context.macro_output for * workspace.nodes if it.local_integer return false;
    return true;
}

c_is_null_pointer_constant :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    workspace: *C_Expression_Workspace,
    root: C_Recipe_Index,
    type: C_Expression_Type,
) -> bool {
    return c_is_null_pointer_constant(
        generation, bindings, c_workspace_read_view(workspace), root, type,
    );
}

c_append_declaration_signature :: (
    builder: *String_Builder,
    declaration: *Declaration,
) {
    if !declaration {
        append(builder, #char "0");
        return;
    }
    parent_name := ifx declaration.parent then declaration.parent.name else "";
    parent_output := ifx declaration.parent then declaration.parent.output_name else "";
    c_signature_record(builder, #char "D", declaration.kind, declaration.name,
        declaration.output_name, parent_name, parent_output);
}

c_append_expression_type_signature :: (
    builder: *String_Builder,
    result: C_Expression_Type_Result,
) {
    c_signature_record(builder, #char "Y", result.status, result.reason);
    if result.status != .VALUE return;
    type := result.type;
    c_signature_record(builder, #char "K", type.kind, type.float_width, type.string_is_u8, type.is_null_pointer_constant);
    if type.kind == .INTEGER {
        c_append_integer_signature(builder, type.integer, 0);
    } else if type.kind == .FLOAT {
        c_append_declaration_signature(builder, type.type_owner);
        c_append_declaration_signature(builder, type.declaration);
    } else if type.kind == .POINTER {
        pointer_name := ifx type.type_owner then type.type_owner.output_name
            else ifx type.pointer_type then get_type_name(type.pointer_type) else "";
        pointer_size := ifx type.pointer_type then type.pointer_type.size else -1;
        pointer_alignment := ifx type.pointer_type then type.pointer_type.alignment else -1;
        c_signature_record(builder, #char "Q", pointer_name, pointer_size,
            type.pointer_qualifier_signature, pointer_alignment);
        c_append_declaration_signature(builder, type.type_owner);
    }
}

string_builder_matches :: (
    builder: *String_Builder,
    expected: string,
) -> bool {
    if !builder || !builder.initialized || builder.failed
        || builder_string_length(builder) != expected.count
    {
        return false;
    }
    offset: s64;
    buffer := get_base_buffer(builder);
    while buffer {
        data := get_buffer_data(buffer);
        if buffer.count > 0 {
            bytes := string.{count = buffer.count, data = data};
            if bytes != slice(expected, offset, buffer.count) return false;
            offset += buffer.count;
        }
        buffer = buffer.next;
    }
    return offset == expected.count;
}

c_token_is_closed :: (token: *Macro_Token) -> bool {
    return !token.has_scalar_value && (token.kind == .Literal || token.kind == .Punctuation);
}

c_append_parsed_demand_semantic_signature :: (
    generation: *Generator_State,
    builder: *String_Builder,
    expanded_signature: string,
    tokens: [] Macro_Token,
    workspace: C_Expression_Read_View,
) -> bool {
    if !generation.success || !builder return false;
    c_signature_record(builder, #char "X", expanded_signature);
    source := workspace.source_context;
    c_signature_record(builder, #char "C", source.file_name, source.line, source.column,
        source.offset, source.lookup_scope, source.cxx, source.macro_output, source.os, source.cpu,
        source.source_fp_flags, source.source_fp_policy_unknown, source.source_charset_unsupported,
        source.source_charset_unknown, source.source_charset_utf8_override);
    c_append_declaration_signature(builder, source.semantic_owner);
    closed := true;
    for * token: tokens {
        c_signature_record(builder, #char "L", token.kind, token.text, token.macro_disabled);
        if token.has_scalar_value c_append_scalar_signature(generation, builder, token.scalar_value);
        if !c_token_is_closed(token) closed = false;
    }
    // With no names or injected values, the expanded spellings and policy
    // above determine every node and type under this operation's target.
    // This does not make the original recipe safe to replay without expansion.
    if !closed for index: 0..workspace.nodes.count - 1 {
        node := workspace.nodes[index];
        c_signature_record(builder, #char "N", node.kind, node.text);
        c_append_expression_type_signature(builder, workspace.node_types[index]);
        if node.source_owner c_append_declaration_signature(builder, node.source_owner);
        // Literal values are determined by the recorded spelling and target type.
        if node.kind != .LITERAL && node.scalar_value.status == .VALUE
            c_append_scalar_signature(generation, builder, node.scalar_value);
        if node.has_selected_type {
            c_append_expression_type_signature(
                builder, .{status = .VALUE, type = node.selected_type},
            );
        }
    }
    if builder.failed report_error(generation, "Bindings_Generator: could not capture selected C expression types.");
    return generation.success;
}

c_parsed_demand_semantic_signature :: (
    generation: *Generator_State,
    expanded_signature: string,
    tokens: [] Macro_Token,
    workspace: C_Expression_Read_View,
) -> string {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    if !c_append_parsed_demand_semantic_signature(
        generation, *builder, expanded_signature, tokens, workspace,
    ) return "";
    return operation_builder_string(generation, *builder);
}

c_parsed_demand_semantic_signature_matches :: (
    generation: *Generator_State,
    expanded_signature: string,
    tokens: [] Macro_Token,
    workspace: C_Expression_Read_View,
    expected: string,
) -> bool {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    if !c_append_parsed_demand_semantic_signature(
        generation, *builder, expanded_signature, tokens, workspace,
    ) return false;
    return string_builder_matches(*builder, expected);
}

c_integer_type_facts_match :: (
    left: C_Integer_Type,
    right: C_Integer_Type,
) -> bool {
    return left.rank == right.rank
        && left.rank_known == right.rank_known
        && left.width == right.width
        && left.is_signed == right.is_signed
        && left.special_kind == right.special_kind
        && left.type_owner == right.type_owner
        && left.enum_owner == right.enum_owner
        && left.enum_scoped == right.enum_scoped
        && left.enum_fixed == right.enum_fixed
        && left.enum_promotion_rank == right.enum_promotion_rank
        && left.enum_promotion_width == right.enum_promotion_width
        && left.enum_promotion_signed == right.enum_promotion_signed
        && left.has_enum_promotion == right.has_enum_promotion;
}

c_expression_type_owner_facts_match :: (
    left: C_Expression_Type,
    right: C_Expression_Type,
) -> bool {
    source_types_match := ifx left.source_type.kind == .Invalid
        then right.source_type.kind == .Invalid
        else right.source_type.kind != .Invalid
            && clang_equalTypes(left.source_type, right.source_type) != 0;
    return left.type_owner == right.type_owner
        && left.declaration == right.declaration
        && left.source_type_owner == right.source_type_owner
        && c_integer_type_facts_match(left.integer, right.integer)
        && source_types_match;
}

c_expression_value_owner_facts_match :: (
    left: C_Integer_Result,
    right: C_Integer_Result,
) -> bool {
    return left.address_declaration == right.address_declaration
        && left.float_type_owner == right.float_type_owner
        && left.pointer_type_owner == right.pointer_type_owner
        && left.source_declaration == right.source_declaration
        && c_integer_type_facts_match(left.value.type, right.value.type);
}

c_source_context_matches :: (
    left: C_Source_Context,
    right: C_Source_Context,
) -> bool {
    return left.lookup_scope == right.lookup_scope
        && left.semantic_owner == right.semantic_owner
        && left.file_name == right.file_name
        && left.source_file == right.source_file
        && left.line == right.line
        && left.column == right.column
        && left.offset == right.offset
        && left.cxx == right.cxx
        && left.macro_output == right.macro_output
        && left.os == right.os
        && left.cpu == right.cpu
        && left.integer_profile == right.integer_profile
        && left.float_profile == right.float_profile
        && left.source_fp_flags == right.source_fp_flags
        && left.source_fp_policy_unknown == right.source_fp_policy_unknown
        && left.source_charset_unsupported == right.source_charset_unsupported
        && left.source_charset_unknown == right.source_charset_unknown
        && left.source_charset_utf8_override == right.source_charset_utf8_override;
}

// The semantic signature records owner spellings; the cached C
// demand is reusable only when its selected declaration identities also match.
c_parsed_demand_owner_facts_match :: (
    demand: *C_Parsed_Demand,
    workspace: *C_Expression_Workspace,
) -> bool {
    if !demand || !workspace
        || demand.nodes.count != workspace.nodes.count
        || demand.node_types.count != workspace.node_types.count
    {
        return false;
    }
    for demand.nodes {
        current := workspace.nodes[it_index];
        if it.source_owner != current.source_owner
            || !c_expression_value_owner_facts_match(
                it.scalar_value, current.scalar_value,
            )
            || it.has_selected_type != current.has_selected_type
            || !c_expression_type_owner_facts_match(
                it.selected_type, current.selected_type,
            )
        {
            return false;
        }
    }
    for demand.node_types {
        current := workspace.node_types[it_index];
        if !c_expression_type_owner_facts_match(it.type, current.type)
            || it.status != current.status
        {
            return false;
        }
    }
    return true;
}

c_parsed_demand_matches_current_input :: (
    generation: *Generator_State,
    demand: *C_Parsed_Demand,
    expanded_signature: string,
    source_context: C_Source_Context,
    tokens: [] Macro_Token,
    workspace: *C_Expression_Workspace,
) -> bool {
    if !generation.success || !demand || !workspace
        || demand.expanded_signature != expanded_signature
        || !c_source_context_matches(demand.source_context, source_context)
    {
        return false;
    }
    return c_parsed_demand_semantic_signature_matches(
        generation, expanded_signature, tokens,
        c_workspace_read_view(workspace), demand.source_signature,
    )
        && c_parsed_demand_owner_facts_match(demand, workspace);
}

c_initializer_type_owner :: (declaration: *Declaration) -> *Declaration {
    if !declaration || !declaration.type return null;
    type := declaration.type;
    if type.type_of_typedef return cast(*Declaration) type.type_of_typedef;
    if type.type_of_enum return cast(*Declaration) type.type_of_enum;
    return null;
}

c_convert_source_initializer :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    declaration: *Declaration,
    cursor: CXCursor,
    value: C_Integer_Result,
    source_context: C_Source_Context = .{},
) -> C_Integer_Result {
    if !generation.success || !declaration || !declaration.type return .{status = .INVALID};
    target_source_pointee: CXType;
    target_source_type := source_type_witness_for_declaration(
        generation, declaration,
    );
    if target_source_type.kind != .Invalid {
        target_source_type = clang_getCanonicalType(target_source_type);
    }
    if target_source_type.kind == .Pointer || target_source_type.kind == .LValueReference
        || target_source_type.kind == .RValueReference
    {
        target_source_pointee = clang_getPointeeType(target_source_type);
    }
    target_cx := ifx is_null_cursor(cursor) then target_source_type
        else clang_getCanonicalType(clang_getCursorType(cursor));
    type_owner := c_initializer_type_owner(declaration);
    float_policy_supported := ifx source_context.float_profile
        then c_source_float_operations_supported(source_context)
        else generation.c_float_profile.float_operations_supported;
    if target_cx.kind == .Pointer {
        pointer_type := find_underlying_type(declaration.type);
        if !pointer_type || !pointer_type.pointer_to || pointer_type.size <= 0
            || pointer_type.size * 8 != generation.c_integer_profile.pointer_width
            || pointer_type.alignment <= 0
        {
            return .{.UNSUPPORTED, reason = "source pointer initializer has no admitted target layout"};
        }
        target: C_Expression_Type;
        target.kind = .POINTER;
        target.pointer_type = pointer_type;
        target.type_owner = type_owner;
        target.pointer_rendered_name = ifx type_owner then type_owner.output_name
            else type_name_in_view(pointer_type, bindings);
        target.pointer_qualifier_signature = c_graph_pointer_qualifier_signature(
            generation, pointer_type,
        );
        if value.is_string {
            result := c_pointer_result_value(generation, target);
            result.is_string = true;
            result.pointer_is_null = false;
            result.string_value = value.string_value;
            preserve_c_source_demand(*result, value);
            return result;
        }
        if value.is_pointer && value.is_null_pointer_constant {
            result := c_pointer_result_value(generation, target);
            preserve_c_source_demand(*result, value);
            return result;
        }
        target_qualifiers := target.pointer_qualifier_signature;
        if value.is_pointer && c_pointer_types_compatible(
            generation,
            value.pointer_type, pointer_type,
            c_parsed_demand_pointer_source_type(generation, value.parsed_demand),
            target_source_pointee,
        )
            && c_pointer_qualifier_views_compatible(
                generation, value.pointer_qualifier_signature, target_qualifiers,
            )
        {
            result := c_retarget_pointer_value(generation, value, target);
            preserve_c_source_demand(*result, value);
            return result;
        }
        if !value.is_float && !value.is_pointer && !value.is_string
            && value.value.bits == 0 && value.is_null_pointer_constant
        {
            result := c_pointer_result_value(generation, target);
            preserve_c_source_demand(*result, value);
            return result;
        }
        return .{.UNSUPPORTED, reason = "source integer-to-pointer initializer has no admitted null/address mapping"};
    }
    if target_cx.kind == .Float || target_cx.kind == .Double {
        width: u8 = ifx target_cx.kind == .Float then 32 else 64;
        if value.is_pointer || value.is_string
            return .{.UNSUPPORTED, reason = "source initializer is not convertible to a floating parameter type"};
        if value.is_float {
            if value.float_width == width {
                value.float_type_owner = type_owner;
                return value;
            }
            if !float_policy_supported
                return .{.UNSUPPORTED, reason = "selected target floating initializer conversion policy is not admitted"};
            result := c_float_result_convert(value.float_width, value.float_bits, width, type_owner);
            preserve_c_source_demand(*result, value);
            return result;
        }
        // A lexical pragma with unknown effects cannot change an exactly
        // representable integer into a different binary32/64 value. Still
        // require an admitted target model; never assume a rounding mode.
        if !float_policy_supported {
            profile := source_context.float_profile;
            if !profile || !profile.float_operations_supported || source_context.source_fp_flags
                || !(ifx width == 32 then profile.binary32 else profile.binary64)
                || !c_integer_exact_in_float(value.value, width)
                return .{.UNSUPPORTED, reason = "selected target floating initializer conversion policy is not admitted"};
        }
        result := c_float_result_from_integer(width, value.value, type_owner);
        preserve_c_source_demand(*result, value);
        return result;
    }
    target_integer, target_ok := c_integer_type_from_cx(generation, target_cx, bindings);
    if !generation.success return .{status = .INVALID};
    if !target_ok return .{.UNSUPPORTED, reason = "source initializer target type has no admitted scalar representation"};
    target_integer.type_owner = type_owner;
    if value.is_pointer || value.is_string
        return .{.UNSUPPORTED, reason = "source initializer has no conversion to the declared scalar type"};
    converted: C_Integer_Result;
    if value.is_float {
        converted = c_float_to_integer(
            generation, value.float_width, value.float_bits, target_integer, bindings, source_context,
        );
    } else {
        converted = c_integer_convert_for_expression(
            generation, value.value, target_integer, bindings,
        );
    }
    preserve_c_source_demand(*converted, value);
    return converted;
}

c_source_value_type_owner :: (value: C_Integer_Result) -> *Declaration {
    if value.float_type_owner return value.float_type_owner;
    if value.pointer_type_owner return value.pointer_type_owner;
    if value.value.type.type_owner return value.value.type.type_owner;
    return cast(*Declaration) value.value.type.enum_owner;
}

c_parsed_demand_pointer_source_type :: (
    generation: *Generator_State,
    demand: *C_Parsed_Demand,
) -> CXType {
    if !demand return .{};
    offset := c_recipe_offset(demand.root);
    if offset < 0 || offset >= demand.node_types.count return .{};
    root := demand.node_types[offset];
    if root.status != .VALUE || root.type.kind != .POINTER return .{};
    return c_pointer_source_type_witness(generation, root.type);
}

c_source_value_matches :: (
    generation: *Generator_State,
    left: C_Integer_Result,
    right: C_Integer_Result,
) -> bool {
    if left.status != right.status || left.is_float != right.is_float
        || left.is_pointer != right.is_pointer || left.is_string != right.is_string
        || left.pointer_is_null != right.pointer_is_null || left.is_address != right.is_address
        || left.address_is_function != right.address_is_function
        || left.address_declaration != right.address_declaration
        || left.address_displacement != right.address_displacement
        || left.address_bits != right.address_bits
        || left.is_null_pointer_constant != right.is_null_pointer_constant
        || left.source_signature != right.source_signature
    {
        return false;
    }
    if left.is_float return left.float_width == right.float_width && left.float_bits == right.float_bits;
    if left.is_pointer {
        return c_pointer_types_compatible(
            generation,
            left.pointer_type,
            right.pointer_type,
            c_parsed_demand_pointer_source_type(generation, left.parsed_demand),
            c_parsed_demand_pointer_source_type(generation, right.parsed_demand),
        )
            && left.pointer_qualifier_signature == right.pointer_qualifier_signature
            && left.pointer_type_owner == right.pointer_type_owner
            && left.pointer_rendered_name == right.pointer_rendered_name
            && left.is_string == right.is_string
            && left.string_value == right.string_value;
    }
    if left.is_string return left.string_value == right.string_value;
    left_type := left.value.type;
    right_type := right.value.type;
    return left.value.bits == right.value.bits
        && left_type.rank == right_type.rank
        && left_type.rank_known == right_type.rank_known
        && left_type.width == right_type.width
        && left_type.is_signed == right_type.is_signed
        && left_type.special_kind == right_type.special_kind
        && left_type.enum_owner == right_type.enum_owner
        && left_type.enum_scoped == right_type.enum_scoped
        && left_type.enum_fixed == right_type.enum_fixed
        && left_type.type_owner == right_type.type_owner
}

validate_c_expression_names :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    workspace: *C_Expression_Workspace,
    root: C_Recipe_Index,
) -> C_Integer_Result {
    pending: [..] s64;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    visited: Address_Map;
    visited.allocator = generation.allocator;
    defer dispose_address_map(*visited);
    array_add(*pending, c_recipe_offset(root));
    while pending.count {
        index := pending[pending.count - 1];
        pending.count -= 1;
        if index < 0 || index >= workspace.nodes.count return .{status = .INVALID};
        key := cast(*void) (workspace.nodes.data + index);
        if map_contains(*visited, key) continue;
        if !map_set(*visited, key, key) {
            report_error(generation, "Bindings_Generator: could not track C constant name validation.");
            return .{status = .INVALID};
        }
        node := workspace.nodes[index];
        if node.kind == .LITERAL || node.kind == .STRING {
            typed := c_admit_literal(generation, *workspace.nodes[index]);
            if typed.status != .VALUE return .{typed.status, reason = typed.reason};
            c_type_store(workspace, .{index}, typed);
        } else if node.kind == .IDENTIFIER {
            identifier := resolve_c_identifier(
                generation,
                bindings,
                node.text,
                workspace.source_context.lookup_scope,
                workspace.source_context,
            );
            if !generation.success
                return .{.INVALID, reason = "C identifier resolution failed"};
            typed := c_identifier_expression_type(
                generation, node.text, identifier,
            );
            if !generation.success return .{status = .INVALID};
            c_type_store(workspace, .{index}, typed);
            if typed.status != .VALUE
                return .{typed.status, reason = typed.reason};
            if identifier.classification == .ENUM_CONSTANT || identifier.classification == .LOCAL_INTEGER {
                workspace.nodes[index].source_owner =
                    identifier.constant_value.source_declaration;
                workspace.nodes[index].scalar_value = identifier.constant_value;
                workspace.nodes[index].local_integer = identifier.classification == .LOCAL_INTEGER;
            } else if identifier.classification == .ADDRESSABLE_OBJECT
                || identifier.classification == .ADDRESSABLE_FUNCTION
            {
                workspace.nodes[index].source_owner = identifier.declaration;
            }
        } else if node.kind == .SCALAR {
            if node.scalar_value.status != .VALUE return node.scalar_value;
        } else if node.kind == .CAST || node.kind == .ZERO {
            value := resolve_c_integer_type_name(
                generation, bindings, node.text, workspace.source_context.lookup_scope,
            );
            if value.status != .VALUE && value.status != .NOT_INTEGER {
                floating := c_float_type_from_name(
                    generation, bindings, node.text, workspace.source_context.lookup_scope,
                );
                if floating.status != .VALUE {
                    pointer := c_pointer_type_from_name(
                        generation, bindings, node.text, workspace.source_context.lookup_scope,
                    );
                    if pointer.status != .VALUE return .{pointer.status, reason = pointer.reason};
                }
            }
        }
        if (node.kind == .CAST || node.kind == .UNARY || node.kind == .GROUP
            || node.kind == .ADDRESS)
        {
            array_add(*pending, c_recipe_offset(node.left));
        } else if node.kind == .BINARY {
            array_add(*pending, c_recipe_offset(node.left));
            array_add(*pending, c_recipe_offset(node.right));
        } else if node.kind == .CONDITIONAL {
            array_add(*pending, c_recipe_offset(node.left));
            array_add(*pending, c_recipe_offset(node.right));
            array_add(*pending, c_recipe_offset(node.third));
        }
    }
    return .{status = .VALUE};
}

evaluate_expanded_c_tokens :: (
    generation: *Generator_State,
    tokens: [] Macro_Token,
    source_context: C_Source_Context,
    bindings: *Current_Bindings,
    expanded_signature: string = "",
    cached_demand: *C_Parsed_Demand = null,
    cycle_source: *Declaration = null,
) -> C_Integer_Result {
    if !generation.success return .{status = .INVALID};
    workspace: C_Expression_Workspace;
    workspace.source_context = source_context;
    root, parsed := parse_c_expression_tokens(
        generation, bindings, tokens, *workspace,
    );
    defer c_workspace_dispose(*workspace);
    if parsed.status != .VALUE return parsed;
    // Decide after expansion and parsing: visitor edits, adjacent strings and
    // charset checks still apply. A literal root needs no traversal stacks,
    // but must keep the same typed recipe and input signature as any demand.
    node := *workspace.nodes[c_recipe_offset(root)];
    literal := node.kind == .LITERAL || node.kind == .STRING;
    expression_type: C_Expression_Type_Result;
    if literal {
        expression_type = c_admit_literal(generation, node);
        c_type_store(*workspace, root, expression_type);
    } else {
        validated := validate_c_expression_names(generation, bindings, *workspace, root);
        if validated.status != .VALUE return validated;
        expression_type = check_c_expression_types(generation, bindings, *workspace, root, cycle_source);
    }
    if expression_type.status != .VALUE {
        return .{expression_type.status, reason = expression_type.reason};
    }
    if cached_demand && c_parsed_demand_matches_current_input(
        generation, cached_demand, expanded_signature, source_context,
        tokens, *workspace,
    )
    {
        return c_parsed_demand_result(cached_demand);
    }
    source_signature := c_parsed_demand_semantic_signature(
        generation, expanded_signature, tokens,
        c_workspace_read_view(*workspace),
    );
    if !generation.success || !source_signature return .{status = .INVALID};
    if cycle_source {
        for generation.evaluation_sources if it == cycle_source {
            info := info_of(generation, cycle_source);
            return .{.CYCLE, reason = format_operation_string(
                generation, "cyclic C source initializer in %",
                ifx info then info.source_context.file_name else "",
            )};
        }
    }
    cycle_source_pushed := false;
    if cycle_source {
        array_add(*generation.evaluation_sources, cycle_source);
        cycle_source_pushed = true;
    }
    defer if cycle_source_pushed generation.evaluation_sources.count -= 1;
    demand := freeze_c_parsed_demand(
        generation, expanded_signature, *workspace, root,
    );
    if !demand return .{status = .INVALID};
    demand.source_signature = source_signature;
    demand_view := c_parsed_demand_read_view(demand);
    result := ifx literal then c_leaf_value(*demand_view.nodes[c_recipe_offset(root)])
        else evaluate_c_expression(generation, bindings, demand_view, root);
    if result.status == .VALUE && expression_type.type.kind == .INTEGER
        && c_is_null_pointer_constant(
            generation, bindings, demand_view, root, expression_type.type, *result,
        )
    {
        result.is_null_pointer_constant = true;
    }
    result.source_signature = ifx result.status == .VALUE then source_signature else "";
    stored_result := result;
    stored_result.parsed_demand = null;
    stored_result.source_signature = "";
    demand.result = copy_c_integer_result_for_demand(generation, stored_result);
    if !generation.success return .{status = .INVALID};
    result.parsed_demand = demand;
    result.source_signature = demand.source_signature;
    return result;
}

// Source token ranges are append-only and private to this operation. Inspect
// the original recipe, not its expansion: an identifier can expand to just a
// literal today and select another macro, enum, type or overload tomorrow.
c_record_closed_source :: (
    generation: *Generator_State,
    demand: *C_Parsed_Demand,
    range: C_Source_Token_Range,
) {
    if !demand || demand.result.status != .VALUE return;
    tokens := c_source_token_range_view(generation, range);
    for * tokens if !c_token_is_closed(it) return;
    if demand.source_context.semantic_owner {
        builder: String_Builder;
        builder.allocator = generation.allocator;
        defer free_buffers(*builder);
        c_append_declaration_signature(*builder, demand.source_context.semantic_owner);
        demand.closed_owner_signature = operation_builder_string(generation, *builder);
    }
    demand.closed_tokens = range;
}

c_closed_source_matches :: (
    generation: *Generator_State,
    demand: *C_Parsed_Demand,
    range: C_Source_Token_Range,
    source_context: C_Source_Context,
) -> bool {
    if !demand || !demand.closed_tokens.count
        || demand.closed_tokens.start != range.start || demand.closed_tokens.count != range.count
        || !c_source_context_matches(demand.source_context, source_context) return false;
    // The initializer's owner can be renamed in place. Its spelling (and
    // parent's spelling) participates in captured default signatures.
    if !source_context.semantic_owner return true;
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    c_append_declaration_signature(*builder, source_context.semantic_owner);
    return string_builder_matches(*builder, demand.closed_owner_signature);
}

evaluate_c_source_initializer :: (
    generation: *Generator_State,
    declaration: *Declaration,
    bindings: *Current_Bindings,
) -> C_Integer_Result {
    if !generation.success || !declaration return .{status = .INVALID};
    info := info_of(generation, declaration);
    if !info || !info.has_source_input return .{status = .INVALID};
    source_projection_is_current := !info.source_projection_snapshot
        || source_projection_matches(generation, info, declaration.expression);
    cached_demand := ifx source_projection_is_current then info.source_demand else null;
    if c_closed_source_matches(generation, cached_demand, info.source_tokens, info.source_context)
        return c_parsed_demand_result(cached_demand);
    if info.source_demand && !source_projection_is_current {
        info.source_demand = null;
    }
    if !cached_demand {
        for generation.evaluation_sources if it == declaration {
            return .{.CYCLE, reason = format_operation_string(
                generation, "cyclic C source initializer in %", info.source_context.file_name,
            )};
        }
    }
    tokens := c_source_token_range_view(generation, info.source_tokens);
    if !generation.success return .{status = .INVALID};
    expanded_tokens: [..] Macro_Token;
    expanded_tokens.allocator = generation.allocator;
    defer array_free(expanded_tokens);
    expanded := expand_c_token_sequence(
        generation, tokens, "", *expanded_tokens, bindings, record_signature = true,
    );
    if expanded.status != .VALUE {
        if cached_demand info.source_demand = null;
        return expanded;
    }
    value := evaluate_expanded_c_tokens(
        generation, expanded_tokens, info.source_context, bindings,
        expanded.source_signature, cached_demand, declaration,
    );
    if value.parsed_demand && value.parsed_demand != cached_demand
        c_record_closed_source(generation, value.parsed_demand, info.source_tokens);
    if value.parsed_demand info.source_demand = value.parsed_demand;
    else if cached_demand info.source_demand = null;
    return value;
}

// A published macro value has no lexical expansion site.
c_macro_output_context :: (source_context: C_Source_Context) -> C_Source_Context {
    source_context.macro_output = true;
    source_context.source_file = null;
    source_context.line = 0;
    source_context.column = 0;
    source_context.offset = 0;
    source_context.lookup_scope = "";
    source_context.semantic_owner = null;
    source_context.source_fp_flags = .NONE;
    source_context.source_fp_policy_unknown = false;
    source_context.source_charset_unsupported = false;
    source_context.source_charset_unknown = false;
    source_context.source_charset_utf8_override = false;
    return source_context;
}

// Resolve and expand an active object-like source macro. The returned source
// is borrowed; callers own the expansion array they supply.
expand_c_object_macro :: (
    generation: *Generator_State,
    macro: *Declaration,
    tokens: *[..] Macro_Token,
    bindings: *Current_Bindings,
    compound_type_forwarding := false,
) -> *Effective_Macro, C_Integer_Result {
    if !generation.success || !macro return null, .{status = .INVALID};
    source := c_effective_macro(generation, macro.name);
    if !source || source.function_like
        return null, .{.UNSUPPORTED, reason = "macro has no active object-like C definition"};
    first_token := tokens.count;
    expanded := expand_c_macro_tokens(
        generation, source, tokens, bindings, compound_type_forwarding, record_signature = true,
    );
    // An empty replacement still participates in preprocessing. Only a
    // standalone binding has no value to project when expansion is empty.
    if expanded.status == .VALUE && tokens.count == first_token
        return source, .{.NO_VALUE, reason = "C macro expands to no tokens"};
    return source, expanded;
}

// Both preview and final scalar consumers replay the same source-demand rules
// against their selected bindings; an aggregate preview can use the expansion
// without admitting initializer lists into scalar expression evaluation.
evaluate_expanded_c_object_macro :: (
    generation: *Generator_State,
    macro: *Declaration,
    source: *Effective_Macro,
    tokens: [] Macro_Token,
    expanded: C_Integer_Result,
    bindings: *Current_Bindings,
    consumer_context: C_Source_Context = .{},
) -> C_Integer_Result {
    if !source return expanded;
    info := info_of(generation, macro);
    source_is_current := info
        && source_projection_matches(generation, info, macro.expression);
    cached_demand: *C_Parsed_Demand;
    if source_is_current && !consumer_context.integer_profile {
        cached_demand = info.source_demand;
    } else if info && !source_is_current {
        // An authored root is no longer the C recipe represented by its preview demand.
        info.source_demand = null;
    }
    if expanded.status != .VALUE {
        if cached_demand info.source_demand = null;
        return expanded;
    }
    source_context := ifx consumer_context.integer_profile
        then consumer_context
        else ifx info && info.has_source_input then info.source_context
        else source.source_context;
    if !consumer_context.integer_profile {
        source_context = c_macro_output_context(source_context);
    }
    value := evaluate_expanded_c_tokens(
        generation, tokens, source_context, bindings, expanded.source_signature,
        cached_demand,
    );
    if value.parsed_demand && source_is_current && !consumer_context.integer_profile {
        if value.parsed_demand != cached_demand && source.declaration == macro && !info.enum_projection_member
            c_record_closed_source(generation, value.parsed_demand, source.replacement_tokens);
        info.source_demand = value.parsed_demand;
    } else if cached_demand && !value.parsed_demand info.source_demand = null;
    return value;
}

evaluate_c_macro_integer :: (
    generation: *Generator_State,
    macro: *Declaration,
    bindings: *Current_Bindings = null,
    consumer_context: C_Source_Context = .{},
) -> C_Integer_Result {
    if generation.success && macro && !consumer_context.integer_profile {
        info := info_of(generation, macro);
        if info && info.has_source_input && !info.enum_projection_member
            && info.source_demand && info.source_demand.closed_tokens.count
        {
            source := c_effective_macro(generation, macro.name);
            if source && !source.function_like && source.declaration == macro
                && c_closed_source_matches(generation, info.source_demand, source.replacement_tokens,
                    c_macro_output_context(info.source_context))
                && source_projection_matches(generation, info, macro.expression)
                return c_parsed_demand_result(info.source_demand);
        }
    }
    tokens: [..] Macro_Token;
    tokens.allocator = generation.allocator;
    defer array_free(tokens);
    source, expanded := expand_c_object_macro(generation, macro, *tokens, bindings);
    return evaluate_expanded_c_object_macro(generation, macro, source, tokens, expanded, bindings, consumer_context);
}
