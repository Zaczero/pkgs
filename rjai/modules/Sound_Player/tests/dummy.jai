// Native SDL queue control. Select dummy for SDL2 and its SDL3 compatibility backend.
#import "Basic";
#import "Sound_Player";
SDL :: #import "SDL";

main :: () -> s32 {
    if SDL.SDL_setenv("SDL_AUDIODRIVER", "dummy", 1) != 0 ||
        SDL.SDL_setenv("SDL_AUDIO_DRIVER", "dummy", 1) != 0 return 1;

    values: [2]s16 = .[200, -500];
    clip: Mixer_Sound_Data;
    clip.nchannels = 1;
    clip.sampling_rate = 48000;
    clip.samples = values.data;
    clip.nsamples_times_nchannels = values.count;
    player: Sound_Player;
    player.update_history = true;
    stream := make_stream(*player, *clip);
    if !stream return 2;
    stream.flags |= .REPEATING;
    if init(*player, null, false, true) || player.error != .UNSUPPORTED_MODE return 3;
    if init(*player, null, true, false) || player.error != .UNSUPPORTED_MODE return 4;
    if player.device || !init(*player, null, true, true) return 5;
    if to_string(cast(*u8) SDL.SDL_GetCurrentAudioDriver()) != "dummy" return 6;
    pre_entity_update(*player);
    stream.marked = true;
    if post_entity_update(*player, 0.1) != .NONE return 7;
    if !stream.playing || player.mix_buffer.count != player.buffer_frames * 4 || player.mix_buffer[0] != 200 return 8;
    sound_player_shutdown(*player);
    if free_sound_data(*clip) != .NONE return 9;
    // A one-shot is retired after queueing, even before SDL drains it.
    if sound_player_init(.{update_from_a_thread = true}) return 10;
    if !sound_player_init(.{sampling_rate = 48000}) return 11;
    if get_audio_sampling_rate() != 48000 return 12;
    set_master_volume(0.5);
    mix_levels[Sound_Category.MUSIC] = 0.5;
    if master_volume != 0.5 return 13;
    clip.nchannels = 2;
    clip.sampling_rate = 48000;
    clip.samples = values.data;
    clip.nsamples_times_nchannels = values.count;
    pre_entity_update();
    one := make_stream(*clip, .MUSIC);
    if !one || !start_playing(one) return 14;
    if update(0.016) != .NONE || clip.references != 0 return 15;
    shutdown();
    if free_sound_data(*clip) != .NONE return 16;
    return 0;
}
