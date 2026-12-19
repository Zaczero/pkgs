#scope_export

// Each target pairs generated declarations with its own FreeType build.
#if OS == .LINUX && CPU == .X64 {
    #load "linux_x64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .LINUX && CPU == .ARM64 {
    #load "linux_arm64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .WINDOWS && CPU == .X64 {
    #load "windows_x64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .WINDOWS && CPU == .ARM64 {
    #load "windows_arm64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .MACOS && CPU == .X64 {
    #load "macos_x64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .MACOS && CPU == .ARM64 {
    #load "macos_arm64.jai";
    freetype :: #library "linux/freetype";
} else #if OS == .WASM {
    #load "wasm64.jai";
    freetype :: #library "linux/freetype";
} else {
    #assert false, "freetype requires generated declarations and a provider for this target.";
}

#load "helpers.jai";
