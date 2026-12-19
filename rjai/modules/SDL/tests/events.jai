#import "Basic";
#import "SDL";
#assert type_of(SDL_CreateWindow(null, 0, 0, 320, 240, 0)) == *SDL_Window;
#assert type_of(SDL_DestroyWindow(null)) == void;
#assert type_of(SDL_CreateRenderer(null, -1, 0)) == *SDL_Renderer;
#assert type_of(SDL_GL_CreateContext(null)) == SDL_GLContext;
#assert type_of(SDL_OpenAudioDevice(null, 0, null, null, 0)) == SDL_AudioDeviceID;
#assert type_of(SDL_GameControllerOpen(0)) == *SDL_GameController;

main :: () -> s32 {
    SDL_SetMainReady();
    result := check_events();
    if result != 0 return result;
    check_window();
    return 0;
}

check_events :: () -> s32 {
    v: SDL_version;
    SDL_GetVersion(*v);
    if v.major != 2 return 1;
    if SDL_Init(SDL_INIT_EVENTS) != 0 return 2;
    defer SDL_Quit();
    kind := SDL_RegisterEvents(1);
    if kind == 0xffffffff return 3;
    event: SDL_Event;
    event.user.type = kind;
    event.user.code = 42;
    if SDL_PushEvent(*event) != 1 return 4;
    while SDL_PollEvent(*event) == 1 {
        if event.type == kind && event.user.code == 42 return 0;
    }
    return 5;
}

#assert type_of(SDL_WINDOW_HIDDEN | SDL_WINDOW_RESIZABLE) == Uint32;
#assert type_of(SDL_WindowFlags.HIDDEN) == SDL_WindowFlags;
#assert type_of(SDL_EventType.SDL_WINDOWEVENT) == SDL_EventType;
#assert type_of(SDL_WINDOWEVENT_SIZE_CHANGED) == Uint8;
#assert type_of(SDLK_ESCAPE) == SDL_Keycode;
#assert type_of(SDL_GetError()) == *u8;
#assert type_of(SDL_GL_GetProcAddress(temp_c_string("glClear"))) == *void;
#assert #run SDL_WINDOWPOS_CENTERED_DISPLAY(1) == 0x2fff0001;

check_window :: () {
    // Use real SDL2 video and events without a compositor or user input.
    hint := SDL_SetHintWithPriority("SDL_VIDEODRIVER", "dummy", SDL_HINT_OVERRIDE);
    assert(hint == SDL_TRUE);
    ret := SDL_Init(SDL_INIT_VIDEO);
    assert(ret == 0, "SDL_Init: %", to_string(SDL_GetError()));
    defer SDL_Quit();

    width: s32 = 120;
    height: s32 = 80;
    display: s32 = 0;
    center := SDL_WINDOWPOS_CENTERED_DISPLAY(display);
    flags := SDL_WINDOW_HIDDEN | SDL_WINDOW_RESIZABLE;
    window := SDL_CreateWindow("SDL2 test", center, center, width, height, flags);
    assert(window != null, "SDL_CreateWindow: %", to_string(SDL_GetError()));
    defer SDL_DestroyWindow(window);
    assert((SDL_GetWindowFlags(window) & flags) == flags);

    bounds: SDL_Rect;
    ret = SDL_GetDisplayBounds(display, *bounds);
    assert(ret == 0, "SDL_GetDisplayBounds: %", to_string(SDL_GetError()));
    x, y: s32;
    SDL_GetWindowPosition(window, *x, *y);
    assert(x == bounds.x + (bounds.w - width) / 2 && y == bounds.y + (bounds.h - height) / 2);
    SDL_SetWindowTitle(window, temp_c_string("Renamed"));
    assert(to_string(SDL_GetWindowTitle(window)) == "Renamed");

    event: SDL_Event;
    event.window.type = SDL_WINDOWEVENT;
    event.window.event = SDL_WINDOWEVENT_SIZE_CHANGED;
    event.window.data1 = width;
    event.window.data2 = height;
    ret = SDL_PushEvent(*event);
    assert(ret == 1, "SDL_PushEvent(window): %", to_string(SDL_GetError()));
    event = .{};
    event.key.type = SDL_KEYUP;
    event.key.keysym.sym = SDLK_ESCAPE;
    ret = SDL_PushEvent(*event);
    assert(ret == 1, "SDL_PushEvent(key): %", to_string(SDL_GetError()));

    size_event, key_event := false;
    while SDL_PollEvent(*event) {
        if event.type == {
            case SDL_WINDOWEVENT;
                if event.window.event == SDL_WINDOWEVENT_SIZE_CHANGED {
                    size_event = event.window.data1 == width && event.window.data2 == height;
                }
            case SDL_KEYUP;
                key_event = event.key.keysym.sym == SDLK_ESCAPE;
        }
    }
    assert(size_event && key_event);
}
