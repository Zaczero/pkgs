// Build and run against the relocated installation, on each native target.
ImGui :: #import "ImGui";
#import "Basic";

// ImGui's public C++ header declares GetVersion as returning const char *.
// Linux AArch64 defaults to unsigned char, unlike macOS and Windows ARM64.
#if CPU == .X64 || OS == .MACOS || OS == .WINDOWS {
    #assert type_of(ImGui.GetVersion()) == *s8;
} else #if CPU == .ARM64 {
    #assert type_of(ImGui.GetVersion()) == *u8;
} else {
    #assert false, "Unsupported ImGui target.";
}

#if OS == .WINDOWS || (OS == .MACOS && CPU == .ARM64) {
    #assert ImGui.C_Va_List_Arg == *s8;
} else #if CPU == .X64 {
    #assert ImGui.C_Va_List_Arg == *ImGui.C_Va_List_Cursor;
}

// Release installation includes both backends, not just ImGui core.
SDL :: #import "SDL";
#assert type_of(ImGui.SDL2_InitForOpenGL(cast(*SDL.SDL_Window) null, null)) == bool;
#assert type_of(ImGui.OpenGL3_RenderDrawData(cast(*ImGui.ImDrawData) null)) == void;

main :: () {
    print("%\n", to_string(cast(*u8) ImGui.GetVersion()));
}
