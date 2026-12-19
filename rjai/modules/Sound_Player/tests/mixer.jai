// Device-free: exercise caller-filled and loader-owned clips through one player.
#import "Sound_Player";
#import "Wav_File";

main :: () -> s32 {
    player: Sound_Player;
    player.sampling_rate = 8000;
    defer sound_player_shutdown(*player);

    // Mono signed 16-bit PCM, two frames. Keep the sample view aligned.
    pcm: [48]u8 #align 2 = .[
        82,73,70,70, 40,0,0,0, 87,65,86,69, 102,109,116,32, 16,0,0,0,
        1,0, 1,0, 64,31,0,0, 128,62,0,0, 2,0, 16,0,
        100,97,116,97, 4,0,0,0, 200,0, 12,254,
    ];
    clip: Mixer_Sound_Data;
    clip.name = "sfx/test.wav";
    clip.buffer = .{pcm.count, pcm.data};
    format, samples, ok, _ := get_wav_header(clip.buffer);
    if !ok || clip.full_path != "sfx/test.wav" return 1;
    modern: *Sound_Data = *clip;
    modern.full_path = "sfx/pulse.wav";
    if clip.name != "sfx/pulse.wav" return 2;
    clip.sampling_rate = cast(u32) format.nSamplesPerSec;
    clip.nchannels = cast(u16) format.nChannels;
    clip.samples = cast(*s16) samples.data;
    clip.nsamples_times_nchannels = samples.count / 2;
    stream := make_stream(*player, *clip);
    if !stream || stream.sound_data != modern || stream.repeat_end_position != 2 return 3;
    if free_sound_data(modern) != .DATA_IN_USE return 4;
    output: [4]s16;
    if !mix_sound_player(*player, output) || output[0] != 200 || output[3] != -500 return 5;
    if release_stream(stream) != .NONE || free_sound_data(modern) != .NONE return 6;
    if clip.full_path.count || pcm[44] != 200 return 7;

    owned := load_audio_data("tone.wav", .{pcm.count, pcm.data});
    if !owned.loaded || owned.full_path != "tone.wav" ||
        owned.nsamples_times_nchannels != 2 || owned.samples[1] != -500 return 8;
    if free_sound_data(*owned) != .NONE || owned.name.count return 9;

    // One IMA block. The descriptor borrows the file but owns decoded PCM.
    ima: [68]u8 = .[
        82,73,70,70, 60,0,0,0, 87,65,86,69, 102,109,116,32, 20,0,0,0,
        17,0, 1,0, 64,31,0,0, 199,27,0,0, 8,0, 4,0, 2,0, 9,0,
        102,97,99,116, 4,0,0,0, 3,0,0,0, 100,97,116,97, 8,0,0,0,
        23,0,0,0, 0,0,0,0,
    ];
    clip.buffer = .{ima.count, ima.data};
    header, encoded, valid, extra := get_wav_header(clip.buffer);
    if !valid return 10;
    clip.type = .ADPCM_COMPRESSED;
    clip.nchannels = cast(u16) header.nChannels;
    clip.nBlockAlign = header.nBlockAlign;
    clip.wSamplesPerBlock = extra.wSamplesPerBlock;
    clip.nsamples_times_nchannels = extra.wSamplesAccordingToFactChunk * clip.nchannels;
    clip.samples = cast(*s16) encoded.data;
    if prepare_sound_data(modern) != .NONE || clip.nsamples_times_nchannels != 3 ||
        clip.samples[2] != 23 return 11;
    if clip.samples_ownership != .OWNED || clip.storage_ownership != .BORROWED return 12;
    if free_sound_data(*clip) != .NONE || ima[60] != 23 return 13;
    // Two stereo float frames at 8 kHz, loaded by asset key. Check both
    // conversion and interpolation across the repeat seam at half speed.
    stereo: [60]u8 = .[
        82,73,70,70, 52,0,0,0, 87,65,86,69, 102,109,116,32, 16,0,0,0,
        3,0, 2,0, 64,31,0,0, 0,250,0,0, 8,0, 32,0,
        100,97,116,97, 16,0,0,0,
        0,0,128,63, 0,0,128,191, 0,0,0,191, 0,0,0,63,
    ];
    tone := load_audio_data("pulse", .{stereo.count, stereo.data});
    if !tone.loaded || tone.nchannels != 2 || tone.nsamples_times_nchannels != 4 return 14;
    stereo[47] = 0;
    if tone.buffer[47] != 63 || tone.samples[0] != 32767 || tone.samples[1] != -32768 ||
        tone.samples[2] != -16383 || tone.samples[3] != 16383 return 15;
    looped := make_stream(*player, *tone);
    if !looped || looped.repeat_end_position != 2 return 16;
    set_repeating(looped, true);
    looped.rate_scale = 0.5;
    mixed: [8]s16;
    if !mix_sound_player(*player, mixed) return 17;
    expected: [8]s16 = .[32767,-32768,8192,-8192,-16383,16383,8192,-8192];
    for mixed if it != expected[it_index] return 18;
    // Disable looping exactly at the exclusive end between mix calls.
    other := make_stream(*player, *tone, .MUSIC);
    if !other || tone.references != 2 return 22;
    player.mix_levels[Sound_Category.MUSIC] = 0.5;
    set_repeating(looped, false);
    if !mix_sound_player(*player, output) || !looped.completed || looped.playing return 23;
    if output[1] != -16384 || !other.completed return 24;
    if release_stream(other) != .NONE || tone.references != 1 return 25;
    if release_stream(looped) != .NONE || free_sound_data(*tone) != .NONE return 19;
    bad := load_audio_data("pulse", "RIFF");
    if bad.loaded || bad.error != .INVALID_DATA || bad.buffer.data || bad.samples return 20;
    invalid := load_audio_data("music", "OggS");
    if invalid.loaded || invalid.error != .DECODER || invalid.buffer.data return 21;
    return 0;
}
