#import "Basic";
#import "SDL";

#assert size_of(SDL_SysWMinfo) == 72;
#assert size_of(SDL_AudioSpec) == 32;
#assert size_of(SDL_Event) == 56;
#if OS == .WINDOWS {
    #assert size_of(SDL_SysWMmsg) == 40;
    #assert size_of(SDL_threadID) == 4;
    #assert size_of(SDL_RWops) == 88;
    #assert size_of(SDL_AudioCVT) == 136;
} else {
    #assert size_of(SDL_threadID) == 8;
    #assert size_of(SDL_RWops) == 72;
    #assert size_of(SDL_AudioCVT) == 128;
}
#if OS == .MACOS { #assert size_of(SDL_SysWMmsg) == 12; }

#run {
    SDL_SetMainReady();
    assert(SDL_InitSubSystem(SDL_INIT_EVENTS) == 0);
    defer SDL_QuitSubSystem(SDL_INIT_EVENTS);
    assert(SDL_WasInit(SDL_INIT_EVENTS) == SDL_INIT_EVENTS);
}

main :: () {
    SDL_SetMainReady();
    for 0..1 {
        assert(SDL_Init(SDL_INIT_EVENTS) == 0);
        defer SDL_Quit();
        data: [4] u8 = .[1, 2, 3, 4];
        rw := SDL_RWFromConstMem(data.data, 4);
        assert(rw != null);
        assert(SDL_ReadLE32(rw) == 0x04030201);
        assert(SDL_RWclose(rw) == 0);
        cvt: SDL_AudioCVT;
        assert(SDL_BuildAudioCVT(*cvt, cast(SDL_AudioFormat) AUDIO_U8, 1, 44100, cast(SDL_AudioFormat) AUDIO_S16LSB, 1, 44100) == 1);
        assert(cvt.len_ratio == 2.0);
    }
}
