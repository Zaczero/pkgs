// System SDL2; target provider and ABI details are in provider.md.
#scope_module
libSDL2 :: #library,system "SDL2";
#if OS == .WINDOWS {
    SDL_Long :: s32;
    SDL_ULong :: u32;
    SDL_WChar :: u16;
    #load "windows.jai";
} else {
    SDL_Long :: s64;
    SDL_ULong :: u64;
    SDL_WChar :: s32;
}
#scope_export
#if (OS == .LINUX && CPU == .X64) ||
    ((OS == .MACOS || OS == .WINDOWS) && (CPU == .X64 || CPU == .ARM64)) {
    #load "generated.jai";
} else #if OS == .LINUX && CPU == .ARM64 {
    #load "linux_arm64.jai";
} else {
    #load "../POSIX/requires_linux.jai";
}
SDL_WINDOWPOS_UNDEFINED :: cast(s32) SDL_WINDOWPOS_UNDEFINED_MASK;
SDL_WINDOWPOS_CENTERED :: cast(s32) SDL_WINDOWPOS_CENTERED_MASK;

// Use as a window coordinate to center on the zero-based SDL display index.
SDL_WINDOWPOS_CENTERED_DISPLAY :: (display_index: s32) -> s32 {
    return SDL_WINDOWPOS_CENTERED | display_index;
}

#scope_module
// SDL_audio.h packs SDL_AudioCVT with GCC-compatible compilers, not MSVC.
#if OS == .WINDOWS {
    Packed_AudioCVT :: struct {
        needed: s32;
        src_format, dst_format: SDL_AudioFormat;
        rate_incr: float64;
        buf: *Uint8;
        len, len_cvt, len_mult: s32;
        len_ratio: float64;
        filters: [10] SDL_AudioFilter;
        filter_index: s32;
    }
} else {
    Packed_AudioCVT :: struct {
        needed: s32;
        src_format, dst_format: SDL_AudioFormat;
        rate_incr: float64;
        buf: *Uint8;
        len, len_cvt, len_mult: s32;
        len_ratio: float64;
        filters: [10] SDL_AudioFilter;
        filter_index: s32;
    } #no_padding;
}
