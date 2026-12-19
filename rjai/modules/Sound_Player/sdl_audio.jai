// Native playback uses the SDL2 provider described in ../SDL/provider.md.
// Queue mode copies each mixed block; SDL never invokes a Jai callback thread.
#scope_file
#import "Basic";

#scope_module;

SDL2 :: #library,system "SDL2";
#load "sdl_audio_types.jai";

SDL_SetMainReady :: () #foreign SDL2;
SDL_InitSubSystem :: (flags: u32) -> s32 #foreign SDL2;
SDL_QuitSubSystem :: (flags: u32) #foreign SDL2;
SDL_OpenAudioDevice :: (device: *u8, capture: s32, desired: *SDL_AudioSpec,
    obtained: *SDL_AudioSpec, allowed_changes: s32) -> SDL_AudioDeviceID #foreign SDL2;
SDL_CloseAudioDevice :: (device: SDL_AudioDeviceID) #foreign SDL2;
SDL_PauseAudioDevice :: (device: SDL_AudioDeviceID, pause: s32) #foreign SDL2;
SDL_QueueAudio :: (device: SDL_AudioDeviceID, data: *void, length: u32) -> s32 #foreign SDL2;
SDL_GetQueuedAudioSize :: (device: SDL_AudioDeviceID) -> u32 #foreign SDL2;
SDL_ClearQueuedAudio :: (device: SDL_AudioDeviceID) #foreign SDL2;
SDL_GetError :: () -> *u8 #foreign SDL2;
SDL_WasInit :: (flags: u32) -> u32 #foreign SDL2;
SDL_GetKeyboardFocus :: () -> *void #foreign SDL2;

sound_open_device :: (player: *Sound_Player) -> Sound_Error {
    #if OS == .WINDOWS { SDL_SetMainReady(); }
    if SDL_InitSubSystem(SDL_INIT_AUDIO) != 0 {
        sound_store_sdl_error(player);
        return .AUDIO_DEVICE;
    }
    player.audio_subsystem_acquired = true;
    desired: SDL_AudioSpec;
    desired.freq = player.sampling_rate;
    desired.format = SDL_AUDIO_S16LSB;
    desired.channels = 2;
    desired.samples = cast(u16) player.buffer_frames;
    obtained: SDL_AudioSpec;
    device := SDL_OpenAudioDevice(
        null, 0, *desired, *obtained, SDL_AUDIO_ALLOW_FREQUENCY_CHANGE);
    if device == 0 {
        sound_store_sdl_error(player);
        SDL_QuitSubSystem(SDL_INIT_AUDIO);
        player.audio_subsystem_acquired = false;
        return .AUDIO_DEVICE;
    }
    if obtained.freq <= 0 || obtained.channels != 2 || obtained.format != SDL_AUDIO_S16LSB {
        SDL_CloseAudioDevice(device);
        SDL_QuitSubSystem(SDL_INIT_AUDIO);
        player.audio_subsystem_acquired = false;
        free(player.error_detail.data, player.allocator);
        player.error_detail = copy_string(
            "SDL2 device did not provide stereo signed-16 output", player.allocator);
        return .AUDIO_DEVICE;
    }
    player.device = device;
    player.sampling_rate = obtained.freq;
    SDL_PauseAudioDevice(device, 0);
    return .NONE;
}

sound_close_device :: (device: SDL_AudioDeviceID) #no_context #no_aoc {
    SDL_CloseAudioDevice(device);
}

sound_pause_device :: (device: SDL_AudioDeviceID) #no_context #no_aoc {
    SDL_PauseAudioDevice(device, 1);
}

sound_clear_device :: (device: SDL_AudioDeviceID) #no_context #no_aoc {
    SDL_ClearQueuedAudio(device);
}

sound_queue_bytes :: (device: SDL_AudioDeviceID, bytes: *void,
    count: u32) -> s32 #no_context #no_aoc {
    return SDL_QueueAudio(device, bytes, count);
}

sound_queued_bytes :: (device: SDL_AudioDeviceID) -> u32 #no_context #no_aoc {
    return SDL_GetQueuedAudioSize(device);
}

sound_quit_device :: () #no_context #no_aoc {
    SDL_QuitSubSystem(SDL_INIT_AUDIO);
}

sound_device_should_play_in_background :: (player: *Sound_Player) -> bool {
    if player.audible_when_window_is_not_in_focus return true;
    if SDL_WasInit(SDL_INIT_VIDEO) == 0 return true;
    return SDL_GetKeyboardFocus() != null;
}

sound_store_sdl_error :: (player: *Sound_Player) {
    message := SDL_GetError();
    if message {
        free(player.error_detail.data, player.allocator);
        player.error_detail = copy_string(to_string(message), player.allocator);
    }
}
