#ifdef _WIN32
#include "windows/utf8_stdio.h"
#else
#include <alloca.h>
#endif
#include <stb_vorbis.c>

// Release a decode_memory/decode_filename result with the allocating provider.
void stb_vorbis_free_pcm(short *samples) { free(samples); }
