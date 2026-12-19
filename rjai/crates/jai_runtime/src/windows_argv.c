/* The MSVC CRT already parsed the command line for wmain. Keep its argument
 * boundaries; encode paired surrogates as one scalar and isolated ones as
 * their three-byte WTF-8 sequences, without consulting the ANSI code page. */
#include <stdio.h>
#include <stdlib.h>

static unsigned char *encode_argument(unsigned char *out, const wchar_t *in) {
    while (*in) {
        unsigned c = *in++;
        if (c >= 0xd800 && c <= 0xdbff && *in >= 0xdc00 && *in <= 0xdfff) {
            c = 0x10000 + ((c - 0xd800) << 10) + (*in++ - 0xdc00);
        }
        if (c < 0x80) {
            *out++ = (unsigned char)c;
            continue;
        }
        if (c < 0x800) {
            *out++ = (unsigned char)(0xc0 | (c >> 6));
        } else {
            if (c < 0x10000) {
                *out++ = (unsigned char)(0xe0 | (c >> 12));
            } else {
                *out++ = (unsigned char)(0xf0 | (c >> 18));
                *out++ = (unsigned char)(0x80 | ((c >> 12) & 63));
            }
            *out++ = (unsigned char)(0x80 | ((c >> 6) & 63));
        }
        *out++ = (unsigned char)(0x80 | (c & 63));
    }
    *out++ = 0;
    return out;
}

/* Called once by the generated wmain, never by DLLs or raw entry points.
 * Runtime_Support borrows both the pointers and the bytes. They remain valid
 * through CRT exit handlers, even after the Jai entry has returned. */
int jai_runtime_windows_main(int argc, wchar_t **wide, int (*entry)(int, unsigned char **)) {
    /* The Windows command line fits in 32767 UTF-16 units. Each unit needs
     * at most three bytes, plus a terminator for each argument. */
    size_t count = (size_t)argc;
    size_t size = (count + 1) * sizeof(unsigned char *) + count;
    for (int i = 0; i < argc; ++i) {
        for (const wchar_t *p = wide[i]; *p; ++p) size += 3;
    }
    unsigned char **argv = malloc(size);
    if (!argv) {
        perror("Runtime_Support: allocating Windows process arguments");
        return EXIT_FAILURE;
    }
    unsigned char *next = (unsigned char *)(argv + count + 1);
    for (int i = 0; i < argc; ++i) {
        argv[i] = next;
        next = encode_argument(next, wide[i]);
    }
    argv[count] = NULL;
    return entry(argc, argv);
}
