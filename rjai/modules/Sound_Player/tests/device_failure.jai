// Run separately: SDL selects its driver at subsystem initialization.
#import "Sound_Player";
SDL :: #import "SDL";

main :: () -> s32 {
    if SDL.SDL_setenv("SDL_AUDIODRIVER", "not-a-driver", 1) != 0 ||
        SDL.SDL_setenv("SDL_AUDIO_DRIVER", "not-a-driver", 1) != 0 return 1;
    player: Sound_Player;
    if sound_player_init(*player) || player.error != .AUDIO_DEVICE return 2;
    if player.device || player.audio_subsystem_acquired || !player.error_detail.count return 3;
    sound_player_shutdown(*player);
    if player.error_detail.count || player.error_detail.data || player.state != .CLOSED return 4;
    sound_player_shutdown(*player);
    return 0;
}
