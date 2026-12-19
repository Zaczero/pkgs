// Compile as C11 against the target's SDL2 headers, not the compiler host's.
#define SDL_MAIN_HANDLED
#include <SDL.h>
#include <SDL_syswm.h>
#include <stddef.h>

_Static_assert(sizeof(SDL_Event) == 56, "event");
_Static_assert(sizeof(SDL_SysWMinfo) == 72, "window info");
_Static_assert(sizeof(SDL_AudioSpec) == 32, "audio spec");
#ifdef _WIN32
_Static_assert(sizeof(SDL_SysWMmsg) == 40, "Win32 event");
_Static_assert(sizeof(SDL_threadID) == 4, "thread ID");
_Static_assert(sizeof(SDL_RWops) == 88, "Windows file operations");
_Static_assert(sizeof(SDL_AudioCVT) == 136, "MSVC conversion");
_Static_assert(offsetof(SDL_AudioCVT, len_ratio) == 40, "MSVC double");
#else
_Static_assert(sizeof(SDL_threadID) == 8, "thread ID");
_Static_assert(sizeof(SDL_RWops) == 72, "file operations");
_Static_assert(sizeof(SDL_AudioCVT) == 128, "packed conversion");
_Static_assert(offsetof(SDL_AudioCVT, len_ratio) == 36, "packed double");
#ifdef __APPLE__
_Static_assert(sizeof(SDL_SysWMmsg) == 12, "Cocoa event");
#endif
#endif
