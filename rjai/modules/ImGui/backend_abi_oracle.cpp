#include "backends/imgui_impl_opengl3.h"
#include "backends/imgui_impl_sdl2.h"

#include <cstdio>
#include <type_traits>

using Sdl2InitForOpenGl = bool (*)(SDL_Window *, void *);
using Sdl2ProcessEvent = bool (*)(const SDL_Event *);
using OpenGl3Init = bool (*)(const char *);
using OpenGl3RenderDrawData = void (*)(ImDrawData *);

static_assert(std::is_same<
                  decltype(&ImGui_ImplSDL2_InitForOpenGL),
                  Sdl2InitForOpenGl>::value,
              "SDL2 OpenGL initialization ABI changed");
static_assert(std::is_same<
                  decltype(&ImGui_ImplSDL2_ProcessEvent),
                  Sdl2ProcessEvent>::value,
              "SDL2 event ABI changed");
static_assert(std::is_same<
                  decltype(&ImGui_ImplOpenGL3_Init),
                  OpenGl3Init>::value,
              "OpenGL3 initialization ABI changed");
static_assert(std::is_same<
                  decltype(&ImGui_ImplOpenGL3_RenderDrawData),
                  OpenGl3RenderDrawData>::value,
              "OpenGL3 render ABI changed");

Sdl2InitForOpenGl volatile sdl2_init_for_opengl =
    &ImGui_ImplSDL2_InitForOpenGL;
Sdl2ProcessEvent volatile sdl2_process_event =
    &ImGui_ImplSDL2_ProcessEvent;
OpenGl3Init volatile opengl3_init = &ImGui_ImplOpenGL3_Init;
OpenGl3RenderDrawData volatile opengl3_render_draw_data =
    &ImGui_ImplOpenGL3_RenderDrawData;

#ifndef IMGUI_BACKEND_LINK_ONLY
int main() {
    std::printf("SDL2_InitForOpenGL|%d\n", sdl2_init_for_opengl != nullptr);
    std::printf("SDL2_ProcessEvent|%d\n", sdl2_process_event != nullptr);
    std::printf("OpenGL3_Init|%d\n", opengl3_init != nullptr);
    std::printf("OpenGL3_RenderDrawData|%d\n",
                opengl3_render_draw_data != nullptr);
}
#endif
