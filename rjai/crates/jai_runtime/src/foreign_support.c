/* The output writer (freestanding on Linux). Linked separately so images that only need
 * output do not pull the full Rust `libjai_runtime.a`.
 */

#include <stdint.h>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>

/* A real console consumes UTF-16, independently of the active code page.
 * Bound the stack allocation and never split a UTF-8 scalar between chunks.
 * Malformed input is an output error, not a successful lossy conversion. */
static void write_console(HANDLE stream, const uint8_t *data, int64_t count) {
    enum { capacity = 1024 };
    WCHAR text[capacity];
    while (count > 0) {
        int bytes = count < capacity ? (int)count : capacity;
        if (bytes < count) {
            while (bytes && (data[bytes] & 0xc0) == 0x80) --bytes;
        }
        int units = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS,
                                        (const char *)data, bytes, text, capacity);
        if (units <= 0) ExitProcess(1);
        DWORD done = 0;
        while (done < (DWORD)units) {
            DWORD wrote;
            if (!WriteConsoleW(stream, text + done, (DWORD)units - done, &wrote, NULL)
                || !wrote) ExitProcess(1);
            done += wrote;
        }
        data += bytes;
        count -= bytes;
    }
}

int64_t __jai_write_bytes(int64_t fd, const uint8_t *data, int64_t count) {
    if (count <= 0) return 0;
    if (fd != 1 && fd != 2) ExitProcess(1);
    HANDLE stream = GetStdHandle(fd == 1 ? STD_OUTPUT_HANDLE : STD_ERROR_HANDLE);
    DWORD mode;
    if (GetFileType(stream) == FILE_TYPE_CHAR && GetConsoleMode(stream, &mode)) {
        write_console(stream, data, count);
        return count;
    }
    /* Redirection is binary, including embedded NUL, LF and invalid UTF-8. */
    int64_t done = 0;
    while (done < count) {
        int64_t left = count - done;
        DWORD bytes = left > INT32_MAX ? INT32_MAX : (DWORD)left;
        DWORD wrote;
        if (!WriteFile(stream, data + done, bytes, &wrote, NULL)) {
            DWORD error = GetLastError();
            if (error == ERROR_BROKEN_PIPE || error == ERROR_NO_DATA) return count;
            ExitProcess(1);
        }
        if (!wrote) ExitProcess(1);
        done += wrote;
    }
    return count;
}
#elif defined(__APPLE__)
#include <errno.h>
#include <unistd.h>

/* The hosted startup ignores SIGPIPE. Darwin limits a single write to
 * INT_MAX bytes, even though its size_t is wider. */
int64_t __jai_write_bytes(int64_t fd, const uint8_t *data, int64_t count) {
    if (count <= 0) return 0;
    if (fd < 0 || fd > INT32_MAX) _exit(1);
    int64_t done = 0;
    while (done < count) {
        int64_t left = count - done;
        ssize_t wrote = write((int)fd, data + done, left > INT32_MAX ? INT32_MAX : (size_t)left);
        if (wrote < 0 && errno == EINTR) continue;
        if (wrote < 0 && errno == EPIPE && (fd == 1 || fd == 2)) return count;
        if (wrote <= 0) _exit(1);
        done += wrote;
    }
    return count;
}
#elif defined(__linux__)
#if defined(__x86_64__)
#define SYS_write 1
#define SYS_exit_group 231
#elif defined(__aarch64__)
#define SYS_write 64
#define SYS_exit_group 94
#else
#error "foreign_support.c has no syscall ABI for this Linux architecture"
#endif
#define EPIPE 32

#if defined(__x86_64__)
static long syscall1(long n, long a1) {
    long ret;
    __asm__ volatile("syscall" : "=a"(ret) : "a"(n), "D"(a1) : "rcx", "r11", "memory");
    return ret;
}
static long syscall3(long n, long a1, long a2, long a3) {
    long ret;
    __asm__ volatile("syscall"
                     : "=a"(ret)
                     : "a"(n), "D"(a1), "S"(a2), "d"(a3)
                     : "rcx", "r11", "memory");
    return ret;
}

#elif defined(__aarch64__)
static long syscall1(long n, long a1) {
    register long x8 __asm__("x8") = n;
    register long x0 __asm__("x0") = a1;
    __asm__ volatile("svc 0" : "+r"(x0) : "r"(x8) : "memory", "cc");
    return x0;
}

static long syscall3(long n, long a1, long a2, long a3) {
    register long x8 __asm__("x8") = n;
    register long x0 __asm__("x0") = a1;
    register long x1 __asm__("x1") = a2;
    register long x2 __asm__("x2") = a3;
    __asm__ volatile("svc 0"
                     : "+r"(x0)
                     : "r"(x8), "r"(x1), "r"(x2)
                     : "memory", "cc");
    return x0;
}

#endif

static void exit_output_failure(void) {
    (void)syscall1(SYS_exit_group, 1);
    __builtin_unreachable();
}

/*
 * The byte writer both native backends call: LLVM's runtime output and
 * runtime-check reports, and the MachineIR path when a function with `#asm`
 * also prints. A closed stdout or stderr (EPIPE) counts as written, so a
 * program piped into `head` still exits normally; any other failure exits 1.
 */
int64_t __jai_write_bytes(int64_t fd, const uint8_t *data, int64_t count) {
    if (count <= 0) return 0;
    int64_t done = 0;
    while (done < count) {
        long wrote = syscall3(SYS_write, fd, (long)(data + done), count - done);
        if (wrote == -4) continue; /* EINTR */
        if (wrote == -EPIPE && (fd == 1 || fd == 2)) return count;
        if (wrote <= 0) exit_output_failure();
        done += wrote;
    }
    return count;
}
#else
#error "no output writer for this target"
#endif
