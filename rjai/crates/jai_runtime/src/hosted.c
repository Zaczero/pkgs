/* Native-only entry for Windows and macOS. Keep all
 * operations integer-only and outside Rust: a client may change FP controls
 * before entry and a mimalloc hook may change them again during a call. */
#include <stdint.h>
#include <mimalloc.h>
#include "allocator_abi.h"
#include "hosted_blocks.h"
#include <stdlib.h>
#include <string.h>

/* Storage lives in lib.rs. These accesses match Rust's relaxed atomic loads
 * and stores; startup completes before the application starts other threads. */
extern int32_t jai_runtime_hosted_argc_storage;
extern uintptr_t jai_runtime_hosted_argv_storage;
extern uintptr_t jai_runtime_hosted_envp_storage;

void jai_runtime_init(int32_t argc, char **argv, char **envp) {
    __atomic_store_n(&jai_runtime_hosted_argc_storage, argc, __ATOMIC_RELAXED);
    __atomic_store_n(&jai_runtime_hosted_argv_storage, (uintptr_t)argv, __ATOMIC_RELAXED);
    __atomic_store_n(&jai_runtime_hosted_envp_storage, (uintptr_t)envp, __ATOMIC_RELAXED);
    /* As on Linux, only values above one skip automatic heap destruction. */
    mi_option_set(mi_option_destroy_on_exit, 2);
}

int32_t jai_runtime_hosted_argc(void) {
    return __atomic_load_n(&jai_runtime_hosted_argc_storage, __ATOMIC_RELAXED);
}

uintptr_t jai_runtime_hosted_argv(void) {
    return __atomic_load_n(&jai_runtime_hosted_argv_storage, __ATOMIC_RELAXED);
}

uintptr_t jai_runtime_hosted_envp(void) {
    return __atomic_load_n(&jai_runtime_hosted_envp_storage, __ATOMIC_RELAXED);
}

typedef struct {
    int64_t count;
    const unsigned char *data;
} JaiString;

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
/* Plain non-COMDAT contributions. Use integer bounds, not pointer iteration
 * past a C object or subtraction of unrelated sentinel addresses. */
__attribute__((section(JAI_COFF_BEGIN), used, aligned(8)))
static const ImageSlot first_slot = NULL;
__attribute__((section(JAI_COFF_END), used, aligned(8)))
static const ImageSlot last_slot = NULL;
#define SLOT_BEGIN ((uintptr_t)&first_slot + sizeof(ImageSlot))
#define SLOT_END ((uintptr_t)&last_slot)
#else
#include <signal.h>
#include <pthread.h>
#include <unistd.h>
__attribute__((section(JAI_MACHO_SECTION), used, aligned(8)))
static const ImageSlot anchor = NULL;
extern const ImageSlot slots_start[] __asm("section$start$__DATA$" JAI_MACHO_NAME);
extern const ImageSlot slots_end[] __asm("section$end$__DATA$" JAI_MACHO_NAME);
#define SLOT_BEGIN ((uintptr_t)slots_start)
#define SLOT_END ((uintptr_t)slots_end)
#endif

static char *append_number(char *out, uint64_t value, unsigned radix) {
    char digits[20];
    unsigned n = 0;
    do {
        digits[n++] = "0123456789abcdef"[value % radix];
        value /= radix;
    } while (value);
    while (n) *out++ = digits[--n];
    return out;
}

/* Best effort, even before CRT startup. No formatting library, allocator,
 * or return through a caller that interprets NULL as successful release. */
static _Noreturn void refuse_block(int64_t mode, int64_t size, void *memory, const char *reason) {
    char text[256] = "runtime error: default allocator refused to ";
    char *out = text + strlen(text);
    const char *operation = mode == JAI_FREE ? "free 0x" : "resize 0x";
    while (*operation) *out++ = *operation++;
    out = append_number(out, (uintptr_t)memory, 16);
    if (mode == JAI_RESIZE) {
        memcpy(out, " to ", 4);
        out += 4;
        if (size < 0) *out++ = '-';
        out = append_number(out, size < 0 ? 0 - (uint64_t)size : (uint64_t)size, 10);
        memcpy(out, " bytes", 6);
        out += 6;
    }
    *out++ = ':';
    *out++ = ' ';
    while (*reason && out < text + sizeof(text) - 1) *out++ = *reason++;
    *out++ = '\n';
#if defined(_WIN32)
    DWORD written;
    WriteFile(GetStdHandle(STD_ERROR_HANDLE), text, (DWORD)(out - text), &written, NULL);
    TerminateProcess(GetCurrentProcess(), 1);
    __builtin_trap();
#else
    sigset_t mask;
    if (!sigemptyset(&mask) && !sigaddset(&mask, SIGPIPE) &&
        !pthread_sigmask(SIG_BLOCK, &mask, NULL))
        (void)write(STDERR_FILENO, text, (size_t)(out - text));
    abort();
#endif
}

static void *image_allocation(int64_t mode, int64_t size, void *memory) {
    ImageLookup live = lookup_image_block(SLOT_BEGIN, SLOT_END, (uintptr_t)memory);
    if (mode == JAI_IS_THIS_YOURS) return live.block ? memory : NULL;
    if (!live.block) refuse_block(mode, size, memory, live.refusal);

    void *replacement = NULL;
    if (mode == JAI_RESIZE && size > 0) {
        replacement = mi_malloc_aligned((size_t)size, 16);
        if (!replacement) return NULL;
        memcpy(replacement, memory, (size_t)(live.extent < size ? live.extent : size));
    }
    if (!retire_image_block(live))
        refuse_block(mode, size, memory, replacement ? "could not commit the resized allocation"
                                                     : "allocation was already freed");
    return replacement;
}

void *jai_runtime_default_allocator_proc(int64_t mode, int64_t size, int64_t old_size,
                                         void *memory, void *proc_data) {
    (void)old_size;
    (void)proc_data;
    if (memory && (mode == JAI_FREE || mode == JAI_RESIZE || mode == JAI_IS_THIS_YOURS) &&
        !mi_is_in_heap_region(memory))
        return image_allocation(mode, size, memory);
    switch (mode) {
    case JAI_ALLOCATE:
        return size > 0 ? mi_malloc_aligned((size_t)size, 16) : NULL;
    case JAI_RESIZE:
        if (size > 0) return mi_realloc_aligned(memory, (size_t)size, 16);
        /* fall through */
    case JAI_FREE:
        mi_free(memory);
        return NULL;
    case JAI_IS_THIS_YOURS:
        return memory && mi_check_owned(memory) ? memory : NULL;
    case JAI_CAPS:
        if (memory) {
            JaiString *name = memory;
            name->count = sizeof(allocator_name);
            name->data = allocator_name;
        }
        return (void *)(uintptr_t)JAI_DEFAULT_CAPS;
    default:
        return NULL;
    }
}
