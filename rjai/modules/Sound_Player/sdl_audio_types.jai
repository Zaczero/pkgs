// Private declarations shared by SDL2 desktop providers (SDL_audio.h).
#scope_module;

SDL_AudioDeviceID :: u32;
SDL_AudioFormat :: u16;
SDL_AUDIO_ALLOW_FREQUENCY_CHANGE :: 1;
SDL_AUDIO_S16LSB :: cast(SDL_AudioFormat) 0x8010;
SDL_INIT_AUDIO :: 0x0000_0010;
SDL_INIT_VIDEO :: 0x0000_0020;

SDL_AudioSpec :: struct {
    freq: s32;
    format: SDL_AudioFormat;
    channels: u8;
    silence: u8;
    samples: u16;
    padding: u16;
    size: u32;
    callback: *void;
    userdata: *void;
}

#assert size_of(SDL_AudioFormat) == 2;
#assert size_of(SDL_AudioSpec) == 32;
#assert align_of(SDL_AudioSpec) == 8;
