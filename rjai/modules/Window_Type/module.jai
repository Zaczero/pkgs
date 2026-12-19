#scope_export;

#if OS == .WINDOWS {
    #scope_module;
    Windows :: #import "Windows";
    #scope_export;
    Window_Type :: Windows.HWND;
    INVALID_WINDOW: Window_Type : null;
} else #if OS == .LINUX {
    #scope_module;
    X11 :: #import "X11";
    #scope_export;
    Window_Type :: X11.Window;
    INVALID_WINDOW: Window_Type : 0;
} else #if OS == .MACOS {
    #scope_module;
    Cocoa :: #import "Objective_C/AppKit";
    #scope_export;
    Window_Type :: *Cocoa.NSWindow;
    INVALID_WINDOW: Window_Type : null;
} else {
    // Unhosted targets expose an opaque handle with a null invalid value.
    Window_Type :: *void;
    INVALID_WINDOW: Window_Type : null;
}
