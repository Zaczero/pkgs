typedef unsigned long long u64;
typedef unsigned __int128 u128;
typedef __int128 s128;

typedef struct {
    u64 low;
    u64 high;
} U128_Words;

static U128_Words words_from_u128(u128 value) {
    U128_Words words;
    words.low = (u64)value;
    words.high = (u64)(value >> 64);
    return words;
}

static u128 u128_from_words(U128_Words words) {
    return ((u128)words.high << 64) | words.low;
}

static int words_ge(U128_Words left, U128_Words right) {
    return left.high > right.high || (left.high == right.high && left.low >= right.low);
}

static U128_Words words_sub(U128_Words left, U128_Words right) {
    U128_Words result;
    result.low = left.low - right.low;
    result.high = left.high - right.high - (left.low < right.low);
    return result;
}

static U128_Words words_shl1_add(U128_Words value, u64 bit) {
    U128_Words result;
    result.high = (value.high << 1) | (value.low >> 63);
    result.low = (value.low << 1) | bit;
    return result;
}

static u64 u128_bit(U128_Words value, unsigned bit) {
    return bit < 64 ? (value.low >> bit) & 1 : (value.high >> (bit - 64)) & 1;
}

#if defined(__x86_64__)
__attribute__((noreturn)) static void divide_by_zero(void) {
    __asm__ volatile("xor %%edx, %%edx\n\tdivq %%rdx" ::: "rax", "rdx", "cc");
    __builtin_unreachable();
}
#elif defined(__aarch64__) && defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>

/* ARM64 integer division does not fault. Raise the same SEH exception as
 * the x64 divide instruction, without allowing a handler to resume here. */
__attribute__((noreturn)) static void divide_by_zero(void) {
    RaiseException(EXCEPTION_INT_DIVIDE_BY_ZERO, EXCEPTION_NONCONTINUABLE, 0, NULL);
    ExitProcess(EXCEPTION_INT_DIVIDE_BY_ZERO);
}
#elif defined(__aarch64__) && defined(__APPLE__)
#include <signal.h>
#include <unistd.h>

__attribute__((noreturn)) static void divide_by_zero(void) {
    raise(SIGFPE);
    _exit(1); /* blocked, ignored or handled-and-returned */
}
#elif defined(__aarch64__) && defined(__linux__)
/* Linux AArch64 integer division returns a value for divisor zero.
 * Preserve the established SIGFPE failure class without depending on libc.
 * SI_TKILL is not the hardware FPE_INTDIV code. */
__attribute__((noreturn)) static void divide_by_zero(void) {
    register u64 x8 __asm__("x8") = 172; /* getpid */
    register u64 x0 __asm__("x0");
    __asm__ volatile("svc 0" : "=r"(x0) : "r"(x8) : "memory", "cc");
    u64 process = x0;

    x8 = 178; /* gettid */
    __asm__ volatile("svc 0" : "=r"(x0) : "r"(x8) : "memory", "cc");
    u64 thread = x0;

    x8 = 131; /* tgkill */
    x0 = process;
    register u64 x1 __asm__("x1") = thread;
    register u64 x2 __asm__("x2") = 8; /* SIGFPE */
    __asm__ volatile("svc 0"
                     : "+r"(x0)
                     : "r"(x8), "r"(x1), "r"(x2)
                     : "memory", "cc");

    /* A blocked, ignored, handled-and-returned, or undeliverable signal must
     * never turn division by zero into a numeric result. */
    x8 = 94; /* exit_group */
    x0 = 1;
    __asm__ volatile("svc 0" : : "r"(x8), "r"(x0) : "memory", "cc");
    __builtin_unreachable();
}
#else
#error "i128_builtins.c has no divide-by-zero failure for this architecture"
#endif

static u128 udivmod(u128 dividend, u128 divisor, u128 *remainder_out) {
    U128_Words divisor_words = words_from_u128(divisor);
    U128_Words remainder = {0, 0};
    U128_Words quotient = {0, 0};
    unsigned bit;

    if (divisor == 0) {
        divide_by_zero();
    }
    for (bit = 128; bit != 0; --bit) {
        unsigned index = bit - 1;
        remainder = words_shl1_add(remainder, u128_bit(words_from_u128(dividend), index));
        if (words_ge(remainder, divisor_words)) {
            remainder = words_sub(remainder, divisor_words);
            if (index < 64) quotient.low |= (u64)1 << index;
            else quotient.high |= (u64)1 << (index - 64);
        }
    }
    if (remainder_out) *remainder_out = u128_from_words(remainder);
    return u128_from_words(quotient);
}

u128 __udivti3(u128 dividend, u128 divisor) {
    return udivmod(dividend, divisor, (u128 *)0);
}

u128 __umodti3(u128 dividend, u128 divisor) {
    u128 remainder;
    (void)udivmod(dividend, divisor, &remainder);
    return remainder;
}

s128 __divti3(s128 dividend, s128 divisor) {
    u128 left = (u128)dividend;
    u128 right = (u128)divisor;
    int left_negative = dividend < 0;
    int right_negative = divisor < 0;
    u128 quotient;

    if (left_negative) left = (u128)0 - left;
    if (right_negative) right = (u128)0 - right;
    quotient = udivmod(left, right, (u128 *)0);
    if (left_negative != right_negative) quotient = (u128)0 - quotient;
    return (s128)quotient;
}

s128 __modti3(s128 dividend, s128 divisor) {
    u128 left = (u128)dividend;
    u128 right = (u128)divisor;
    int left_negative = dividend < 0;
    u128 remainder;

    if (left_negative) left = (u128)0 - left;
    if (divisor < 0) right = (u128)0 - right;
    (void)udivmod(left, right, &remainder);
    if (left_negative) remainder = (u128)0 - remainder;
    return (s128)remainder;
}
