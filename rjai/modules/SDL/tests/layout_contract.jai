#import "Basic";
#import "SDL";

#assert size_of(*SDL_Window) == 8;
#assert align_of(*SDL_Window) == 8;
#assert size_of(SDL_Keysym) == 16;
#assert align_of(SDL_Keysym) == 4;
#assert size_of(SDL_CommonEvent) == 8;
#assert align_of(SDL_CommonEvent) == 4;
#assert size_of(SDL_WindowEvent) == 24;
#assert align_of(SDL_WindowEvent) == 4;
#assert size_of(SDL_KeyboardEvent) == 32;
#assert align_of(SDL_KeyboardEvent) == 4;
#assert size_of(SDL_Event) == 56;
#assert align_of(SDL_Event) == 8;

#assert SDL_MAJOR_VERSION == 2;
#assert SDL_MINOR_VERSION == 32;
#assert SDL_PATCHLEVEL == 68;
#assert SDL_INIT_VIDEO == 32;
#assert SDL_WINDOWPOS_UNDEFINED == 536805376;
#assert SDL_QUIT == 256;
#assert SDL_WINDOWEVENT == 512;
#assert SDL_WINDOWEVENT_SIZE_CHANGED == 6;
#assert SDL_KEYUP == 769;
#assert SDLK_ESCAPE == 27;
#assert SDL_WINDOW_OPENGL == 2;
#assert SDL_WINDOW_SHOWN == 4;
#assert SDL_WINDOW_RESIZABLE == 32;
#assert SDL_GL_CONTEXT_PROFILE_MASK == 21;
#assert SDL_GL_CONTEXT_PROFILE_CORE == 1;

#run {
    keysym_info := cast(*Type_Info_Struct) type_info(SDL_Keysym);
    assert_offset(keysym_info, "scancode", 0);
    assert_offset(keysym_info, "sym", 4);
    assert_offset(keysym_info, "mod", 8);
    assert_offset(keysym_info, "unused", 12);

    common_info := cast(*Type_Info_Struct) type_info(SDL_CommonEvent);
    assert_offset(common_info, "type", 0);
    assert_offset(common_info, "timestamp", 4);

    window_event_info := cast(*Type_Info_Struct) type_info(SDL_WindowEvent);
    assert_offset(window_event_info, "type", 0);
    assert_offset(window_event_info, "timestamp", 4);
    assert_offset(window_event_info, "windowID", 8);
    assert_offset(window_event_info, "event", 12);
    assert_offset(window_event_info, "data1", 16);
    assert_offset(window_event_info, "data2", 20);

    keyboard_info := cast(*Type_Info_Struct) type_info(SDL_KeyboardEvent);
    assert_offset(keyboard_info, "type", 0);
    assert_offset(keyboard_info, "timestamp", 4);
    assert_offset(keyboard_info, "windowID", 8);
    assert_offset(keyboard_info, "state", 12);
    assert_offset(keyboard_info, "repeat", 13);
    assert_offset(keyboard_info, "keysym", 16);

    event_info := cast(*Type_Info_Struct) type_info(SDL_Event);
    assert_offset(event_info, "type", 0);
    assert_offset(event_info, "common", 0);
    assert_offset(event_info, "window", 0);
    assert_offset(event_info, "key", 0);
    assert_offset(event_info, "padding", 0);
}

assert_offset :: (info: *Type_Info_Struct, name: string, expected: s64) {
    member, offset := get_field(info, name);
    assert(member != null && offset == expected,
        "SDL layout mismatch: %.% offset %, wanted %", info.name, name, offset, expected);
}

main :: () {}
