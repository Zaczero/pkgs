// Requires a display with OpenGL support (Xvfb with Mesa works).
S :: #import "SDL";
I :: #import "ImGui";
#import "Basic";
error :: () -> s32 { print("SDL: %\n", to_string(cast(*u8) S.SDL_GetError())); return 1; }
main :: () -> s32 {
    S.SDL_SetMainReady();
    if S.SDL_Init(S.SDL_INIT_VIDEO) != 0 return error();
    defer S.SDL_Quit();
    #if OS == .MACOS {
        if S.SDL_GL_SetAttribute(S.SDL_GL_CONTEXT_PROFILE_MASK, xx S.SDL_GL_CONTEXT_PROFILE_CORE) != 0 return error();
        if S.SDL_GL_SetAttribute(S.SDL_GL_CONTEXT_MAJOR_VERSION, 3) != 0 return error();
        if S.SDL_GL_SetAttribute(S.SDL_GL_CONTEXT_MINOR_VERSION, 2) != 0 return error();
    }
    window := S.SDL_CreateWindow(xx "GL backend".data, 0, 0, 320, 240, xx S.SDL_WINDOW_OPENGL);
    if !window return error();
    defer S.SDL_DestroyWindow(window);
    gl := S.SDL_GL_CreateContext(window);
    if !gl return error();
    defer S.SDL_GL_DeleteContext(gl);
    ctx := I.CreateContext();
    if !ctx return 2;
    defer I.DestroyContext(ctx);
    io := I.GetIO();
    io.IniFilename = null;
    if !I.SDL2_InitForOpenGL(window, gl) return 3;
    defer I.SDL2_Shutdown();
    if !I.OpenGL3_Init() return 4;
    defer I.OpenGL3_Shutdown();
    handled := false;
    for 0..1 {
        event: S.SDL_Event;
        while S.SDL_PollEvent(*event) == 1 {
            if I.SDL2_ProcessEvent(*event) handled = true;
        }
        I.OpenGL3_NewFrame(); I.SDL2_NewFrame(); I.NewFrame();
        if I.Begin(xx "Backend".data) I.Button(xx "Visible button".data);
        I.End(); I.Render();
        I.OpenGL3_RenderDrawData(I.GetDrawData());
        S.SDL_GL_SwapWindow(window);
    }
    if !handled || I.GetDrawData().TotalVtxCount == 0 return 5;
    return 0;
}
