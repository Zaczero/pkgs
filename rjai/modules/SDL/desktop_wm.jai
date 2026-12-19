// SDL_syswm.h: only SDL_SysWMinfo reserves a fixed 64-byte union.
SDL_SysWMinfo :: struct {
    version: SDL_version;
    subsystem: SDL_SYSWM_TYPE;
    info: union {
        #if OS == .WINDOWS {
            win: struct { window, hdc, hinstance: *void; };
        } else {
            cocoa: struct { window: *void; };
        }
        dummy: [64] Uint8;
    };
}

SDL_SysWMmsg :: struct {
    version: SDL_version;
    subsystem: SDL_SYSWM_TYPE;
    msg: union {
        #if OS == .WINDOWS {
            win: struct { hwnd: *void; msg: u32; wParam: u64; lParam: s64; };
        } else {
            cocoa: struct { dummy: s32; };
        }
        dummy: s32;
    };
}

SDL_GetWindowWMInfo :: (window: *SDL_Window, info: *SDL_SysWMinfo) -> SDL_bool #foreign libSDL2;
