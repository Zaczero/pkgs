// Dear ImGui 1.91.9b core, SDL2 platform and OpenGL3 renderer C ABI.
#scope_export
#if OS == .LINUX && CPU == .X64 {
    libImGui :: #library "linux-x64/libImGuiBridge.a";
    #load "linux_x64.jai";
} else #if OS == .LINUX && CPU == .ARM64 {
    libImGui :: #library "linux-arm64/libImGuiBridge.a";
    #load "linux_arm64.jai";
} else #if OS == .WINDOWS && CPU == .X64 {
    libImGui :: #library "windows-x64/ImGuiBridge.lib";
    #load "windows_x64.jai";
} else #if OS == .WINDOWS && CPU == .ARM64 {
    libImGui :: #library "windows-arm64/ImGuiBridge.lib";
    #load "windows_arm64.jai";
} else #if OS == .MACOS && CPU == .X64 {
    libImGui :: #library "macos-x64/libImGuiBridge.a";
    #load "macos_x64.jai";
} else #if OS == .MACOS && CPU == .ARM64 {
    libImGui :: #library "macos-arm64/libImGuiBridge.a";
    #load "macos_arm64.jai";
} else {
    #assert false, "ImGui requires Linux, macOS or Windows on x64 or ARM64.";
}

#load "call_defaults.jai";

#scope_module
imgui_core :: #library,system,link_always "imgui";
#if OS == .LINUX {
    imgui_cpp_runtime :: #library,system,link_always "libstdc++.so.6";
    imgui_sdl_runtime :: #library,system,link_always "libSDL2-2.0.so.0";
} else {
    // The MSVC objects carry their runtime and Win32 default libraries.
    #if OS == .MACOS {
        imgui_cpp_runtime :: #library,system,link_always "c++";
    }
    imgui_sdl_runtime :: #library,system,link_always "SDL2";
}
