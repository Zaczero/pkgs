// The pinned image headers' built-in UTF-8 conversion substitutes invalid
// sequences and uses a 1024-unit buffer. Vorbis opens narrow filenames.
// Route their two binary modes through the same strict, wide UCRT operation.
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static errno_t stb_utf8_open(FILE **stream, const char *path, const char *mode) {
    *stream = NULL;
    if (!path || !*path || (strcmp(mode, "rb") && strcmp(mode, "wb")))
        return EINVAL;
    int units = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, NULL, 0);
    if (!units)
        return EILSEQ;
    wchar_t *wide = malloc((size_t)units * sizeof(*wide));
    if (!wide)
        return ENOMEM;
    errno_t result = EILSEQ;
    if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path, -1, wide, units))
        result = _wfopen_s(stream, wide, mode[0] == 'r' ? L"rb" : L"wb");
    free(wide);
    return result;
}

static inline FILE *stb_utf8_fopen(const char *path, const char *mode) {
    FILE *stream;
    errno = stb_utf8_open(&stream, path, mode);
    return stream;
}

#define fopen_s stb_utf8_open
#define fopen stb_utf8_fopen
