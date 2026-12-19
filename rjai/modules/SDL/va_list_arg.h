/* Clang's builtin va_list has no direct Jai spelling. Map only function
 * parameters after stdarg.h has defined it. SysV AMD64 passes the array's
 * decayed pointer; AAPCS64 passes the argument cursor record by value. */
#include <stdarg.h>
#include <stdio.h>
#include <wchar.h>
#if (defined(_WIN32) && (defined(_M_X64) || defined(_M_ARM64))) || (defined(__APPLE__) && defined(__aarch64__))
/* Win64 and Darwin arm64 pass a char pointer, not a cursor record. */
typedef char *C_Va_List_Arg;
_Static_assert(__builtin_types_compatible_p(C_Va_List_Arg, va_list), "pointer va_list");
#elif defined(__x86_64__)
typedef struct { unsigned gp_offset, fp_offset; void *overflow_arg_area, *reg_save_area; } C_Va_List_Cursor;
typedef C_Va_List_Cursor *C_Va_List_Arg;
_Static_assert(sizeof(C_Va_List_Cursor) == sizeof(va_list), "SysV AMD64 va_list");
#elif defined(__aarch64__)
typedef struct { void *stack, *gr_top, *vr_top; int gr_offs, vr_offs; } C_Va_List_Arg;
_Static_assert(sizeof(C_Va_List_Arg) == sizeof(va_list), "AAPCS64 va_list");
#else
#error Unsupported va_list ABI
#endif
#define va_list C_Va_List_Arg
