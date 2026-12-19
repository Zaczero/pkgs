#include <SDL.h>
#include <stddef.h>
#include <stdio.h>

#define TYPE(T) printf("type|%s|%zu|%zu\n", #T, sizeof(T), _Alignof(T))
#define FIELD(T, F) printf("field|%s|%s|%zu\n", #T, #F, offsetof(T, F))
#define PATH(N, O) printf("path|%s|%zu\n", #N, (size_t)(O))
#define VALUE(N) printf("value|%s|%lld\n", #N, (long long)(N))

int main(void) {
    TYPE(SDL_Window *);
    TYPE(SDL_AudioCVT);
    FIELD(SDL_AudioCVT, len_ratio);
    FIELD(SDL_AudioCVT, filters);
    TYPE(SDL_Keysym);
    FIELD(SDL_Keysym, scancode);
    FIELD(SDL_Keysym, sym);
    FIELD(SDL_Keysym, mod);
    FIELD(SDL_Keysym, unused);
    TYPE(SDL_CommonEvent);
    FIELD(SDL_CommonEvent, type);
    FIELD(SDL_CommonEvent, timestamp);
    TYPE(SDL_WindowEvent);
    FIELD(SDL_WindowEvent, type);
    FIELD(SDL_WindowEvent, timestamp);
    FIELD(SDL_WindowEvent, windowID);
    FIELD(SDL_WindowEvent, event);
    FIELD(SDL_WindowEvent, data1);
    FIELD(SDL_WindowEvent, data2);
    TYPE(SDL_KeyboardEvent);
    FIELD(SDL_KeyboardEvent, type);
    FIELD(SDL_KeyboardEvent, timestamp);
    FIELD(SDL_KeyboardEvent, windowID);
    FIELD(SDL_KeyboardEvent, state);
    FIELD(SDL_KeyboardEvent, repeat);
    FIELD(SDL_KeyboardEvent, keysym);
    TYPE(SDL_Event);
    FIELD(SDL_Event, type);
    FIELD(SDL_Event, common);
    FIELD(SDL_Event, window);
    FIELD(SDL_Event, key);
    FIELD(SDL_Event, padding);
    PATH(SDL_Event.key.keysym.sym,
         offsetof(SDL_Event, key) + offsetof(SDL_KeyboardEvent, keysym) +
             offsetof(SDL_Keysym, sym));
    PATH(SDL_Event.window.event,
         offsetof(SDL_Event, window) + offsetof(SDL_WindowEvent, event));
    PATH(SDL_Event.window.data1,
         offsetof(SDL_Event, window) + offsetof(SDL_WindowEvent, data1));
    PATH(SDL_Event.window.data2,
         offsetof(SDL_Event, window) + offsetof(SDL_WindowEvent, data2));
    VALUE(SDL_MAJOR_VERSION);
    VALUE(SDL_MINOR_VERSION);
    VALUE(SDL_PATCHLEVEL);
    VALUE(SDL_INIT_VIDEO);
    VALUE(SDL_WINDOWPOS_UNDEFINED);
    VALUE(SDL_QUIT);
    VALUE(SDL_WINDOWEVENT);
    VALUE(SDL_WINDOWEVENT_SIZE_CHANGED);
    VALUE(SDL_KEYUP);
    VALUE(SDLK_ESCAPE);
    VALUE(SDL_WINDOW_OPENGL);
    VALUE(SDL_WINDOW_SHOWN);
    VALUE(SDL_WINDOW_RESIZABLE);
    VALUE(SDL_GL_CONTEXT_PROFILE_MASK);
    VALUE(SDL_GL_CONTEXT_PROFILE_CORE);
    return 0;
}
