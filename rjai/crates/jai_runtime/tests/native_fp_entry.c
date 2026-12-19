/* Exercise the actual linked runtime entry from a native caller. */
#define _GNU_SOURCE
#include <errno.h>
#include <fenv.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <signal.h>
#include <string.h>
#if defined(__linux__)
#include <sys/wait.h>
#include <ucontext.h>
#include <unistd.h>

#if defined(__aarch64__)
#include <asm/sigcontext.h>
#endif
#else
#pragma STDC FENV_ACCESS ON
#endif

#ifndef JAI_EXPECTED_RUNTIME_ABI_VERSION
#error "the runtime ABI version must be supplied by the test harness"
#endif

extern void *jai_runtime_default_allocator_proc(int64_t, int64_t, int64_t,
                                                void *, void *);
extern int jai_runtime_abi_version(void);
extern int jai_runtime_hosted_argc(void);
extern uintptr_t jai_runtime_hosted_argv(void);
extern uintptr_t jai_runtime_hosted_envp(void);
extern void jai_runtime_init(int, char **, char **);
extern void jai_runtime_default_allocator_reset(void);
#if defined(__linux__) || defined(_WIN32)
extern void **jai_runtime_thread_group_slot(void);
#endif
extern void mi_register_deferred_free(void (*)(bool, unsigned long long, void *), void *);

/* Use the generic allocation path: deferred frees run periodically on
   generic allocations, not on allocations served by the small-page cache. */
enum { callback_allocation_size = 2048 };
static int callback_count;
static int callback_round;

#if defined(__linux__)
static int image_storage;

static void failed_allocator(int signal_number, siginfo_t *info, void *raw_context) {
    (void)info;
    ucontext_t *context = raw_context;
#if defined(__x86_64__)
    unsigned int mxcsr = context->uc_mcontext.fpregs->mxcsr;
    unsigned int control = context->uc_mcontext.fpregs->cwd;
    _exit(signal_number == SIGABRT && (mxcsr & 0x6000) == 0x2000 &&
          (control & 0x0c00) == 0x0400 ? 0 : 1);
#elif defined(__aarch64__)
    /* Linux places aligned, size-tagged records in sigcontext.__reserved.
       Inspect the interrupted FPSIMD record, not the handler's live FPCR. */
    const unsigned char *next = context->uc_mcontext.__reserved;
    const unsigned char *end = next + sizeof(context->uc_mcontext.__reserved);
    while ((size_t)(end - next) >= sizeof(struct _aarch64_ctx)) {
        struct _aarch64_ctx header;
        memcpy(&header, next, sizeof(header));
        if (header.magic == 0 && header.size == 0) break;
        if (header.size < sizeof(header) || (header.size & 15) != 0 ||
            header.size > (size_t)(end - next)) _exit(26);
        if (header.magic == FPSIMD_MAGIC) {
            if (header.size < sizeof(struct fpsimd_context)) _exit(26);
            uint32_t fpcr, fpsr;
            memcpy(&fpcr, next + offsetof(struct fpsimd_context, fpcr), sizeof(fpcr));
            memcpy(&fpsr, next + offsetof(struct fpsimd_context, fpsr), sizeof(fpsr));
            _exit(signal_number == SIGABRT &&
                  (fpcr & (FE_UPWARD | FE_DOWNWARD)) == FE_DOWNWARD &&
                  (fpsr & FE_INVALID) != 0 ? 0 : 1);
        }
        next += header.size;
    }
    /* A missing or malformed record is a failed observation, never a skip. */
    _exit(27);
#else
#error "native runtime floating-point control requires x86-64 or AArch64"
#endif
}

#endif

#if !defined(__linux__)
extern void jai_runtime_push_context(void *);
extern void jai_runtime_pop_context(void);
extern void *jai_runtime_current_context(void);

/* Independent C contribution, including a null slot and two directories. */
static _Alignas(16) unsigned char storage[64] = {0x5a, 0x37, 0xa5};
typedef struct { void *base; int64_t extent; } Block;
static Block rows[] = {
    {storage, 3}, {storage + 16, 8}, {storage + 32, 8}
};
typedef struct { int64_t count; Block *rows; } Directory;
static const Directory directories[] = {
    {2, rows}, {1, rows + 2}
};
#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#define BLOCK_SECTION ".jaib1$M"
#else
#define BLOCK_SECTION "__DATA,__jai_blocks1,regular,no_dead_strip"
#endif
__attribute__((section(BLOCK_SECTION), used, aligned(8)))
static const Directory *const slots[] = {directories + 1, NULL, directories};
#endif

static void deferred_free(bool force, unsigned long long heartbeat, void *argument) {
    (void)force;
    (void)heartbeat;
    (void)argument;
    if (callback_count++ == 0) {
        callback_round = fegetround();
        fesetround(FE_UPWARD);
    }
}

int main(int argc, char **argv, char **envp) {
    void *(*allocator)(int64_t, int64_t, int64_t, void *, void *) =
        jai_runtime_default_allocator_proc;
    void *blocks[4096] = {0};
    int result = 0;

    unsigned char *normal = allocator(0, 16, 0, NULL, NULL);
    if (!normal) return 14;
    normal[0] = 0x37;
    if (allocator(2, 0, 16, normal, NULL) != NULL) return 15;
    mi_register_deferred_free(deferred_free, NULL);
    for (int i = 0; i < 4096; ++i) {
        blocks[i] = allocator(0, callback_allocation_size, 0, NULL, NULL);
        if (!blocks[i]) { result = 16; break; }
        if (callback_count) break;
    }
    if (!result && (!callback_count || callback_round != FE_TONEAREST)) result = 17;
    if (!result && fegetround() != FE_UPWARD) result = 18;
    mi_register_deferred_free(NULL, NULL);
    for (int i = 0; i < 4096; ++i) {
        if (blocks[i]) allocator(2, 0, callback_allocation_size, blocks[i], NULL);
        blocks[i] = NULL;
    }
    if (fesetround(FE_TONEAREST) != 0) return 19;
    if (result) return result;
    callback_count = 0;
    callback_round = -1;
    if (fesetround(FE_DOWNWARD) != 0) return 1;
    if (feraiseexcept(FE_INVALID) != 0) return 2;
    jai_runtime_init(argc, argv, envp);
    if (jai_runtime_abi_version() != JAI_EXPECTED_RUNTIME_ABI_VERSION ||
        jai_runtime_hosted_argc() != argc ||
        jai_runtime_hosted_argv() != (uintptr_t)argv ||
        jai_runtime_hosted_envp() != (uintptr_t)envp) return 3;
    jai_runtime_default_allocator_reset();
#if defined(__linux__) || defined(_WIN32)
    void **group = jai_runtime_thread_group_slot();
    if (!group || *group) return 31;
    *group = argv;
    if (jai_runtime_thread_group_slot() != group || *group != argv) return 32;
    *group = NULL;
#endif
    if (fegetround() != FE_DOWNWARD || !fetestexcept(FE_INVALID)) return 4;

    unsigned char *p = allocator(0, 16, 0, NULL, NULL);
    if (!p) return 5;
    p[0] = 0x5a;
    p[15] = 0xa5;
    p = allocator(1, 64, 16, p, NULL);
    if (!p || p[0] != 0x5a || p[15] != 0xa5) return 6;
    if (allocator(2, 0, 64, p, NULL) != NULL) return 7;
    if (allocator(999, 0, 0, NULL, NULL) != NULL) return 8;
    if (fegetround() != FE_DOWNWARD || !fetestexcept(FE_INVALID)) return 9;
    errno = EDOM;
    if ((uintptr_t)allocator(10, 0, 0, NULL, NULL) != 87 || errno != EDOM) return 25;

    mi_register_deferred_free(deferred_free, NULL);
    for (int i = 0; i < 4096; ++i) {
        /* RESIZE with a null source, including the Linux Rust slow path,
           must return the native callback's changed controls. */
        blocks[i] = allocator(1, callback_allocation_size, 0, NULL, NULL);
        if (!blocks[i]) { result = 10; break; }
        if (callback_count) break;
    }
    if (!result && (!callback_count || callback_round != FE_DOWNWARD)) result = 11;
    if (!result && fegetround() != FE_UPWARD) result = 12;
    mi_register_deferred_free(NULL, NULL);
    for (int i = 0; i < 4096; ++i) {
        if (blocks[i]) allocator(2, 0, callback_allocation_size, blocks[i], NULL);
    }
#if defined(__linux__)
    pid_t child = fork();
    if (child < 0) return 20;
    if (child == 0) {
        struct sigaction action = {0};
        action.sa_sigaction = failed_allocator;
        action.sa_flags = SA_SIGINFO;
        sigemptyset(&action.sa_mask);
        if (sigaction(SIGABRT, &action, NULL) != 0) _exit(21);
        if (fesetround(FE_DOWNWARD) != 0) _exit(22);
        if (feclearexcept(FE_ALL_EXCEPT) != 0 || feraiseexcept(FE_INVALID) != 0) _exit(28);
        allocator(2, 0, 0, &image_storage, NULL);
        _exit(23);
    }
    int status;
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status)) result = 24;
    else if (WEXITSTATUS(status) != 0) result = WEXITSTATUS(status);
#else
    if (result) return result;
    if (jai_runtime_current_context()) return 38;
    /* The stack borrows its entries. Keep the allocation live through the
       final pop, then release it through the same provider. */
    p = allocator(0, 64 * 16, 0, NULL, NULL);
    if (!p || (uintptr_t)p % 16 || allocator(9, 0, 0, p, NULL) != p) return 39;
    for (int i = 0; i < 64; ++i) {
        jai_runtime_push_context(p + i * 16);
        if (jai_runtime_current_context() != p + i * 16) return 40;
    }
    if (argc == 2 && !strcmp(argv[1], "context-overflow")) {
        jai_runtime_push_context(p);
        return 41;
    }
    for (int i = 63; i >= 0; --i) {
        jai_runtime_pop_context();
        if (jai_runtime_current_context() != (i ? p + (i - 1) * 16 : NULL)) return 42;
    }
    if (allocator(1, INT64_MIN, 64 * 16, p, NULL)) return 43;
    if (allocator(9, 0, 0, storage, NULL) != storage ||
        allocator(9, 0, 0, storage + 1, NULL) || allocator(9, 0, 0, storage + 8, NULL) ||
        allocator(9, 0, 0, storage + 32, NULL) != storage + 32) return 32;
    if (allocator(1, INT64_MAX, 0, storage, NULL) ||
        allocator(9, 0, 0, storage, NULL) != storage) return 33;
    p = allocator(1, 32, 1, storage, NULL);
    if (!p || (uintptr_t)p % 16 || memcmp(p, storage, 3) ||
        allocator(9, 0, 0, storage, NULL)) return 34;
    allocator(2, 0, 0, p, NULL);
    if (allocator(1, -1, 0, storage + 16, NULL) ||
        allocator(9, 0, 0, storage + 16, NULL)) return 35;
    if (allocator(2, 0, 0, storage + 32, NULL) ||
        allocator(9, 0, 0, storage + 32, NULL)) return 36;
    if (fegetround() != FE_UPWARD) return 37;
    /* Also exercise the two separate archives under the platform calling
       convention, including bytes no console or text conversion can carry. */
    typedef unsigned __int128 u128;
    extern u128 __udivti3(u128, u128);
    extern __int128 __modti3(__int128, __int128);
    if (__udivti3((u128)1 << 100, (u128)1 << 64) != ((u128)1 << 36)) return 29;
    if (__modti3(-7, 3) != -1) return 30;
#if defined(_WIN32)
    __try {
        (void)__udivti3(1, 0);
        return 38;
    } __except (GetExceptionCode() == EXCEPTION_INT_DIVIDE_BY_ZERO
                    ? EXCEPTION_EXECUTE_HANDLER : EXCEPTION_CONTINUE_SEARCH) {
        /* Integer division by zero must fault on ARM64 as well as x64. */
    }
#endif
    extern int64_t __jai_write_bytes(int64_t, const uint8_t *, int64_t);
    const uint8_t bytes[] = {'A', 0, 0xff, '\n'};
    if (__jai_write_bytes(1, bytes, 4) != 4) return 31;
#endif
    if (fesetround(FE_TONEAREST) != 0) return 13;
    return result;
}
