/* Independent C observations of the selected FreeType provider. */
#define _GNU_SOURCE
#if defined(_WIN32) && defined(JAI_SHARED_PROVIDER)
/* Observe the imported address, not a linker thunk in the executable. */
#define DLL_IMPORT
#endif
#include "../headers.h"
#include FT_FREETYPE_H
#include <stddef.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#elif defined(JAI_SHARED_PROVIDER)
#include <dlfcn.h>
#endif
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define JAI_FT_RECORD(type) \
    printf("record\t%s\t%zu\t%zu\n", #type, sizeof(type), _Alignof(type));
#define JAI_FT_FIELD(type, member) \
    printf("field\t%s\t%s\t%zu\t%zu\n", #type, #member, \
           offsetof(type, member), sizeof(((type *)0)->member));

static int bitmap_observation(const char *name, FT_Bitmap *bitmap) {
    size_t nonzero = 0;
    int pitch = bitmap->pitch < 0 ? -bitmap->pitch : bitmap->pitch;
    unsigned int row_bytes =
        bitmap->pixel_mode == FT_PIXEL_MODE_MONO ? (bitmap->width + 7) / 8 : bitmap->width;
    if (!bitmap->buffer || !bitmap->rows || !bitmap->width ||
        pitch < 1 || (unsigned int)pitch < row_bytes) {
        fprintf(stderr, "%s: invalid bitmap rows=%u width=%u pitch=%d\n",
                name, bitmap->rows, bitmap->width, bitmap->pitch);
        return 1;
    }
    for (unsigned int y = 0; y < bitmap->rows; ++y) {
        unsigned int source_y = bitmap->pitch < 0 ? bitmap->rows - y - 1 : y;
        const unsigned char *row = bitmap->buffer + (size_t)source_y * pitch;
        for (unsigned int x = 0; x < bitmap->width; ++x) {
            unsigned char pixel = bitmap->pixel_mode == FT_PIXEL_MODE_MONO
                                      ? (unsigned char)((row[x >> 3] >> (7 - (x & 7))) & 1)
                                      : row[x];
            nonzero += pixel != 0;
        }
    }
    printf("bitmap\t%s\t%u\t%u\t%d\t%u\t%zu\n",
           name, bitmap->rows, bitmap->width, bitmap->pitch,
           bitmap->pixel_mode, nonzero);
    return nonzero == 0;
}

static int glyph_observation(FT_Face face, FT_ULong code, const char *name,
                             FT_Render_Mode mode, FT_Int32 flags) {
    FT_UInt glyph = FT_Get_Char_Index(face, code);
    if (!glyph) {
        fprintf(stderr, "%s: no glyph for U+%04lx\n", name, code);
        return 1;
    }
    FT_Error error = FT_Load_Char(face, code, flags);
    if (error) {
        fprintf(stderr, "%s: FT_Load_Char returned %d\n", name, error);
        return 1;
    }
    FT_Glyph_Metrics metrics = face->glyph->metrics;
    if (metrics.width <= 0 || metrics.height <= 0 || metrics.horiAdvance <= 0) {
        fprintf(stderr, "%s: invalid glyph metrics\n", name);
        return 1;
    }
    error = FT_Render_Glyph(face->glyph, mode);
    if (error) {
        fprintf(stderr, "%s: FT_Render_Glyph returned %d\n", name, error);
        return 1;
    }
    printf("glyph\t%s\t%lu\t%u\t%ld\t%ld\t%ld\n", name, code, glyph,
           (long)metrics.width, (long)metrics.height, (long)metrics.horiAdvance);
    return bitmap_observation(name, &face->glyph->bitmap);
}

static unsigned long read_memory_stream(FT_Stream stream, unsigned long offset,
                                        unsigned char *buffer, unsigned long count) {
    if (offset > stream->size)
        return 0;
    if (count > stream->size - offset)
        count = stream->size - offset;
    if (buffer && count)
        memcpy(buffer, (const unsigned char *)stream->descriptor.pointer + offset, count);
    return count;
}

int main(int argc, char **argv) {
    _Static_assert(sizeof(void *) == 8, "64-bit provider");
#ifdef _WIN32
    _Static_assert(sizeof(long) == 4, "Windows LLP64");
#else
    _Static_assert(sizeof(long) == 8, "LP64");
#endif
    _Static_assert(sizeof(FT_Long) == sizeof(long), "FT_Long");
    _Static_assert(sizeof(FT_Pos) == sizeof(long), "FT_Pos");
    _Static_assert(sizeof(FT_Fixed) == sizeof(long), "FT_Fixed");
    _Static_assert(sizeof(FT_F26Dot6) == sizeof(long), "FT_F26Dot6");
    _Static_assert(sizeof(FT_Int32) == 4, "FT_Int32");
    _Static_assert(sizeof(FT_Tag) == 4, "FT_Tag");
    _Static_assert(sizeof(FT_Error) == 4, "FT_Error");
    _Static_assert(sizeof(FT_Bool) == 1, "FT_Bool");

    setvbuf(stdout, NULL, _IONBF, 0);
#include "layout.def"

    if (argc != 2) {
        fprintf(stderr, "usage: provider-oracle FONT\n");
        return 2;
    }
#ifdef _WIN32
    HMODULE provider;
    if (!GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                            GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                            (LPCWSTR)FT_Init_FreeType, &provider)) {
        fprintf(stderr, "GetModuleHandleExW failed: %lu\n", GetLastError());
        return 1;
    }
#endif
#ifdef JAI_SHARED_PROVIDER
#ifdef _WIN32
    static WCHAR path[32768];
    DWORD length = GetModuleFileNameW(provider, path, ARRAYSIZE(path));
    if (!length || length >= ARRAYSIZE(path)) {
        fprintf(stderr, "GetModuleFileNameW failed: %lu\n", GetLastError());
        return 1;
    }
    /* Preserve native path units, independent of the CRT code page. */
    printf("provider\tshared\t");
    for (DWORD i = 0; i < length; ++i)
        printf("%04x", (unsigned)path[i]);
    putchar('\n');
#else
    Dl_info loaded;
    if (!dladdr((void *)FT_Init_FreeType, &loaded) || !loaded.dli_fname) {
        fprintf(stderr, "cannot identify loaded FreeType provider\n");
        return 1;
    }
    printf("provider\tshared\t%s\n", loaded.dli_fname);
#endif
#else
#ifdef _WIN32
    if (provider != GetModuleHandleW(NULL)) {
        fprintf(stderr, "archive observer resolved FreeType outside the executable\n");
        return 1;
    }
#endif
    printf("provider\tarchive\n");
#endif

    FT_Library library = NULL;
    FT_Error error = FT_Init_FreeType(&library);
    printf("init\t%d\t%d\n", error, error == 0 && library != NULL);
    if (error || !library)
        return 1;
    FT_Int major = 0, minor = 0, patch = 0;
    FT_Library_Version(library, &major, &minor, &patch);
    printf("version\t%d\t%d\t%d\n", major, minor, patch);

    FT_Face face = NULL;
    error = FT_New_Face(library, argv[1], 0, &face);
    printf("face_file\t%d\t%d\n", error, error == 0 && face != NULL);
    if (error) {
        face = NULL;
        goto fail_library;
    }
    if (!face)
        goto fail_library;
    printf("face_metrics\t%ld\t%ld\t%ld\t%ld\n",
           (long)face->num_glyphs, (long)face->units_per_EM,
           (long)face->ascender, (long)face->descender);
    if (face->num_glyphs <= 0 || !face->units_per_EM ||
        FT_Select_Charmap(face, FT_ENCODING_UNICODE) != 0 ||
        FT_Set_Pixel_Sizes(face, 0, 32) != 0 ||
        glyph_observation(face, 'A', "normal", FT_RENDER_MODE_NORMAL, FT_LOAD_DEFAULT) ||
        glyph_observation(face, 0x00e9, "mono", FT_RENDER_MODE_MONO,
                          FT_LOAD_TARGET_MONO | FT_LOAD_MONOCHROME) ||
        glyph_observation(face, 'A', "sdf", FT_RENDER_MODE_SDF, FT_LOAD_NO_BITMAP)) {
        FT_Done_Face(face);
        face = NULL;
        goto fail_library;
    }
    error = FT_Done_Face(face);
    face = NULL;
    printf("done_face\t%d\n", error);
    if (error)
        goto fail_library;

    char missing_path[4096];
    int missing_length = snprintf(missing_path, sizeof(missing_path), "%s.missing", argv[1]);
    if (missing_length < 0 || (size_t)missing_length >= sizeof(missing_path))
        goto fail_library;
    FT_Face missing = NULL;
    error = FT_New_Face(library, missing_path, 0, &missing);
    printf("missing_face_error\t%d\n", error);
    if (!error)
        goto fail_library;

    static const FT_Byte malformed[] = {0, 1, 2, 3, 4, 5, 6, 7};
    FT_Face malformed_face = NULL;
    error = FT_New_Memory_Face(library, malformed, sizeof(malformed), 0, &malformed_face);
    printf("malformed_memory_error\t%d\n", error);
    if (!error)
        goto fail_library;

    FILE *font = fopen(argv[1], "rb");
    if (!font)
        goto fail_library;
    if (fseek(font, 0, SEEK_END) != 0) {
        fclose(font);
        goto fail_library;
    }
    long font_size = ftell(font);
    if (font_size <= 0 || fseek(font, 0, SEEK_SET) != 0) {
        fclose(font);
        goto fail_library;
    }
    FT_Byte *font_bytes = malloc((size_t)font_size);
    if (!font_bytes || fread(font_bytes, 1, (size_t)font_size, font) != (size_t)font_size) {
        free(font_bytes);
        fclose(font);
        goto fail_library;
    }
    fclose(font);
    FT_Face memory_face = NULL;
    error = FT_New_Memory_Face(library, font_bytes, (FT_Long)font_size, 0, &memory_face);
    printf("face_memory\t%d\t%d\t%ld\n",
           error, error == 0 && memory_face != NULL, font_size);
    if (error || !memory_face) {
        free(font_bytes);
        goto fail_library;
    }
    error = FT_Done_Face(memory_face);
    printf("done_memory_face\t%d\n", error);
    FT_StreamRec stream = {0};
    stream.size = (unsigned long)font_size;
    stream.descriptor.pointer = font_bytes;
    stream.read = read_memory_stream;
    FT_Open_Args stream_args = {0};
    stream_args.flags = FT_OPEN_STREAM;
    stream_args.stream = &stream;
    FT_Face stream_face = NULL;
    FT_Error stream_error = FT_Open_Face(library, &stream_args, 0, &stream_face);
    printf("face_stream\t%d\t%d\n", stream_error, stream_error == 0 && stream_face != NULL);
    if (!stream_error && stream_face)
        stream_error = FT_Done_Face(stream_face);
    free(font_bytes);
    if (error || stream_error)
        goto fail_library;

    error = FT_Done_FreeType(library);
    printf("done_library\t%d\n", error);
    return error != 0;

fail_library:
    if (face)
        FT_Done_Face(face);
    FT_Done_FreeType(library);
    return 1;
}
