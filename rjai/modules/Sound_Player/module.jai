// Sound_Player keeps decoded samples in caller-owned Jai storage. After native
// sound_player_init, player operations share `sound_mutex`; before initialization,
// and on other targets, in-memory use is caller-serialized on one owner thread.
// Returned stream pointers remain borrowed and are not kept alive by the mutex.
// SDL2 owns queued bytes and never calls back into Jai.
#scope_file
#import "Basic";
#import "Wav_File";
#import "stb_vorbis";
Math :: #import "Math";
#if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
    #import "File";
    Thread :: #import "Thread";
}

#scope_export

#if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
    Sound_Mutex :: Thread.Mutex;
}

#scope_export

Sound_Category :: enum {
    GENERAL_SFX;
    MUSIC;
    AMBIENT;
    COUNT;
}

Sound_Data_Type :: enum {
    LINEAR_SAMPLE_ARRAY;
    ADPCM_COMPRESSED;
    OGG_COMPRESSED;
}

// Encoded name/buffer storage and decoded samples have independent ownership.
Sound_Storage_Ownership :: enum u8 {
    BORROWED;
    OWNED;
}

Sound_Stream_Flags :: enum_flags {
    REPEATING;
}

// Both spellings share one storage bit.
Sound_Stream_Flag_Aliases :: union {
    flags: Sound_Stream_Flags;
    user_flags: Sound_Stream_Flags;
}

Sound_Stream_Internal_Flags :: enum_flags {
    FADING_OUT;
}

Sound_Error :: enum u8 {
    NONE;
    FILE_READ;
    UNSUPPORTED_FORMAT;
    INVALID_DATA;
    DECODER;
    OUT_OF_MEMORY;
    AUDIO_DEVICE;
    AUDIO_QUEUE;
    INVALID_ARGUMENT;
    DATA_IN_USE;
    SYNCHRONIZATION;
    UNSUPPORTED_MODE;
}

// The caller owns this move-only descriptor and must keep its address stable
// while streams borrow it. `samples` is interleaved s16 with
// `nsamples_times_nchannels` elements; borrowed descriptors may supply encoded
// `buffer` or decoded `samples` without transferring them. The loader owns
// `name`/`buffer`; decoders own their sample arrays. `make_stream` admits an
// unloaded descriptor once. Borrowed storage must outlive the descriptor and
// every stream. Destruction is refused while streams retain it.
Sound_Data :: struct {
    name: string;
    buffer: string;
    samples: *s16;
    // OWNED name/buffer storage is released through `allocator`; BORROWED is caller-owned.
    storage_ownership: Sound_Storage_Ownership;
    // OWNED samples are released through `allocator`; BORROWED stays caller-owned.
    samples_ownership: Sound_Storage_Ownership;
    // The exact allocator for every storage member marked OWNED.
    allocator: Allocator;
    type: Sound_Data_Type;
    sampling_rate: u32;
    nchannels: s32;
    nsamples_times_nchannels: s64;
    // Normalized Wav_Extra and Wav_Format metadata, not packed header fields.
    wSamplesPerBlock: int;
    nBlockAlign: int;
    references: s64;
    loaded: bool;
    // NONE when loaded; otherwise the decode or input failure.
    error: Sound_Error;
    // Legacy mixers set name to the input path and diagnose errors
    // through full_path. One string, one owner; neither spelling resolves paths.
    #overlay(name) full_path: string;
}

// The mixer and Sound_Data APIs name the same
// ordinary data representation.
Mixer_Sound_Data :: Sound_Data;

Sound_Stream :: struct {
    // A stream borrows its Sound_Data through a counted reference. The player
    // owns the stable stream allocation until release_stream or shutdown.
    player: *Sound_Player;
    sound_data: *Sound_Data;
    allocator: Allocator;
    category: Sound_Category;
    using stream_flags: Sound_Stream_Flag_Aliases;
    internal_flags: Sound_Stream_Internal_Flags;
    play_cursor: float64;                // Source frames, not interleaved samples.
    repeat_start_position: s64;          // Source frames.
    repeat_end_position: s64;            // Exclusive source-frame endpoint.
    user_volume_scale: float32 = 1.0;
    // Legacy base-rate control; combined multiplicatively with rate_scale.
    desired_rate: float32 = 1.0;
    rate_scale: float32 = 1.0;
    playing: bool;
    completed: bool;
    fade_out_frames_total: s64;
    fade_out_frames_remaining: s64;
    marked: bool;
    manager_id: s64;
    entity_id: s64;
}

Sound_Player_Options :: struct {
    sampling_rate: s32 = 48000;
    // SDL queue block size in frames, not bytes.
    buffer_frames: s32 = 512;
    audible_when_window_is_not_in_focus: bool = true;
    // Queue mode requires application updates, not a background mixer.
    update_from_a_thread: bool;
}

Sound_Player_State :: enum u8 {
    NEW;
    OPEN;
    CLOSED;
}

Sound_Player :: struct {
    streams: [..] *Sound_Stream;
    mix_levels: [Sound_Category.COUNT] float32 = .[1.0, 1.0, 1.0];
    master_volume: float32 = 1.0;
    sampling_rate: s32 = 48000;
    buffer_frames: s32 = 512;
    device: u32;
    audio_subsystem_acquired: bool;
    audible_when_window_is_not_in_focus: bool = true;
    // Retain completed stream records and sample references for
    // inspection; otherwise update reclaims them after queueing final PCM.
    update_history: bool;
    error: Sound_Error;
    error_detail: string;
    allocator: Allocator;
    mix_buffer: [..] s16;
    state: Sound_Player_State;
}

#if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
    // Shared by every player. Initialized on the creating thread and retained
    // for module lifetime. Direct field writes may hold it, but must not call a
    // mutex-taking Sound_Player operation while holding it.
    sound_mutex: Sound_Mutex;
}

// Decoded WAV and Vorbis data use interleaved signed-16 source frames.
// WAV DVI-ADPCM and supported PCM/IEEE-float data normalize to the same view.
// Mixer_Sound_Data is an alias so storage and ownership have one representation.

#if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
    #load "sdl_audio.jai";
} else {
    #scope_module;

    sound_open_device :: (player: *Sound_Player) -> Sound_Error {
        player.error_detail = copy_string(
            "SDL2 playback is unavailable on this target", player.allocator);
        return .AUDIO_DEVICE;
    }

    sound_close_device :: (_device: u32) #no_context #no_aoc {}
    sound_pause_device :: (_device: u32) #no_context #no_aoc {}
    sound_clear_device :: (_device: u32) #no_context #no_aoc {}
    sound_queue_bytes :: (_device: u32, _bytes: *void, _count: u32) -> s32 #no_context #no_aoc {
        return -1;
    }
    sound_queued_bytes :: (_device: u32) -> u32 #no_context #no_aoc { return 0; }
    sound_quit_device :: () #no_context #no_aoc {}
    sound_device_should_play_in_background :: (_player: *Sound_Player) -> bool { return true; }
    sound_store_sdl_error :: (player: *Sound_Player) {
        free(player.error_detail.data, player.allocator);
        player.error_detail = copy_string(
            "SDL2 playback is unavailable on this target", player.allocator);
    }
}

#scope_module
default_sound_player: Sound_Player;

#scope_export
// Owner-thread controls; these are the actual fields read by the mixer.
using,only(master_volume, mix_levels) default_sound_player;

set_master_volume :: (volume: float32) {
    sound_lock();
    default_sound_player.master_volume = volume;
    sound_unlock();
}

get_audio_sampling_rate :: () -> s32 {
    sound_lock();
    rate := default_sound_player.sampling_rate;
    sound_unlock();
    return rate;
}

#scope_file

sound_mutex_init :: () -> bool {
    #if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
        if sound_mutex.initted return true;
        return Thread.init(*sound_mutex, "Sound_Player");
    }
    return true;
}

sound_lock :: () {
    #if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
        if sound_mutex.initted Thread.lock(*sound_mutex);
    }
}

sound_unlock :: () {
    #if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
        if sound_mutex.initted Thread.unlock(*sound_mutex);
    }
}

#scope_export

#if OS == .LINUX || OS == .WINDOWS || OS == .MACOS {
    // Loads and decodes a file. On failure the returned value is unloaded and its
    // `error` identifies file-read, format, decoder, or allocation failure.
    load_audio_file :: (path: string, allocator: Allocator = .{}) -> Sound_Data {
        actual_allocator := sound_allocator(allocator);
        bytes, success := read_entire_file(path, log_errors = false, allocator = actual_allocator);
        if !success return .{error = .FILE_READ};
        return load_audio_owned(path, bytes, actual_allocator);
    }
}

// Decodes an owned copy of the supplied bytes; callers may release the input
// immediately. A failed result is unloaded and reports its cause in `error`.
load_audio_data :: (name: string, bytes: string,
    allocator: Allocator = .{}) -> Sound_Data {
    actual_allocator := sound_allocator(allocator);
    owned := copy_string(bytes, actual_allocator);
    if bytes.count > 0 && !owned.data return .{error = .OUT_OF_MEMORY};
    data := load_audio_owned(name, owned, actual_allocator);
    return data;
}

#scope_file

load_audio_owned :: (name: string, bytes: string, allocator: Allocator) -> Sound_Data #no_aoc {
    if !bytes.data || bytes.count == 0 {
        free(bytes.data, allocator);
        return .{error = .INVALID_DATA};
    }
    data: Sound_Data;
    data.allocator = allocator;
    data.buffer = bytes;
    data.storage_ownership = .OWNED;
    data.name = copy_string(name, allocator);
    if name.count > 0 && !data.name.data {
        free_sound_data_storage(*data);
        return .{error = .OUT_OF_MEMORY};
    }

    extension := sound_extension(name);
    // Embedded assets often have a logical name instead of a filename.
    if extension != "wav" && extension != "ogg" && bytes.count >= 4 {
        signature := sound_read_u32(bytes, 0);
        if signature == 0x4646_4952 extension = "wav"; // RIFF
        if signature == 0x5367_674f extension = "ogg"; // OggS
    }
    result: Sound_Error;
    if extension == "wav" {
        result = decode_wav(*data);
    } else if extension == "ogg" {
        result = decode_ogg(*data);
    } else {
        result = .UNSUPPORTED_FORMAT;
    }
    if result != .NONE {
        free_sound_data_storage(*data);
        return .{error = result};
    }
    data.loaded = true;
    data.error = .NONE;
    return data;
}

prepare_sound_data_locked :: (data: *Sound_Data) -> Sound_Error {
    if data.loaded return .NONE;
    if data.type == .LINEAR_SAMPLE_ARRAY {
        if data.nchannels <= 0 || data.nchannels > 2 ||
            data.sampling_rate == 0 || data.nsamples_times_nchannels < 0 ||
            data.nsamples_times_nchannels % data.nchannels != 0 ||
            (data.nsamples_times_nchannels > 0 && !data.samples) {
            data.error = .INVALID_DATA;
            return data.error;
        }
        data.loaded = true;
        data.error = .NONE;
        return .NONE;
    }

    if data.buffer.count == 0 || !data.buffer.data {
        data.error = .INVALID_DATA;
        return data.error;
    }
    if !data.allocator.proc data.allocator = sound_allocator(.{});
    result := ifx data.type == .ADPCM_COMPRESSED
        then decode_wav(data)
        else ifx data.type == .OGG_COMPRESSED
            then decode_ogg(data)
            else Sound_Error.UNSUPPORTED_FORMAT;
    data.error = result;
    if result == .NONE data.loaded = true;
    return result;
}

#scope_export

// Admits an application-filled descriptor. Borrowed PCM is validated in place
// using its declared sample count; compressed WAVE/Ogg bytes are decoded into
// separately owned samples while the encoded storage remains caller-owned.
prepare_sound_data :: (data: *Sound_Data) -> Sound_Error {
    if !data return .INVALID_ARGUMENT;
    sound_lock();
    result := prepare_sound_data_locked(data);
    sound_unlock();
    return result;
}

// Releases decoded and encoded storage; returns DATA_IN_USE until all streams
// release their references. Borrowed name/buffer/sample pointers remain owned
// by the caller, including when an unadmitted descriptor is reset.
free_sound_data :: (data: *Sound_Data) -> Sound_Error {
    if !data return .INVALID_ARGUMENT;
    sound_lock();
    if data.references != 0 {
        sound_unlock();
        return .DATA_IN_USE;
    }
    free_sound_data_storage(data);
    data.* = .{};
    sound_unlock();
    return .NONE;
}

free_sound_data_storage :: (data: *Sound_Data) #no_aoc {
    allocator := data.allocator;
    if data.samples_ownership == .OWNED free(data.samples, allocator);
    if data.storage_ownership == .OWNED {
        free(data.buffer.data, allocator);
        free(data.name.data, allocator);
    }
    data.samples = null;
    data.buffer = "";
    data.name = "";
}

sound_data_duration_seconds :: (data: *Sound_Data) -> float64 #no_aoc {
    if !data || !data.loaded || data.sampling_rate == 0 || data.nchannels <= 0 return 0;
    return cast(float64) data.nsamples_times_nchannels /
        cast(float64) data.nchannels / cast(float64) data.sampling_rate;
}

// Initialize serially on the application owner thread before using the shared
// mutex from another thread. Failure preserves an unloaded/device-closed player.
sound_player_init :: (player: *Sound_Player, options: Sound_Player_Options = .{}) -> bool {
    if !player return false;
    if !sound_mutex_init() {
        player.error = .SYNCHRONIZATION;
        return false;
    }
    sound_lock();
    if options.update_from_a_thread {
        player.error = .UNSUPPORTED_MODE;
        sound_unlock();
        return false;
    }
    if player.state == .OPEN || options.sampling_rate <= 0 ||
        options.buffer_frames <= 0 || options.buffer_frames > 65535 {
        player.error = .INVALID_ARGUMENT;
        sound_unlock();
        return false;
    }
    free(player.error_detail.data, player.allocator);
    player.error_detail = .{};
    player.allocator = sound_allocator(.{});
    player.sampling_rate = options.sampling_rate;
    player.buffer_frames = options.buffer_frames;
    player.audible_when_window_is_not_in_focus =
        options.audible_when_window_is_not_in_focus;
    device_error := sound_open_device(player);
    if device_error != .NONE {
        player.error = device_error;
        sound_unlock();
        return false;
    }
    player.state = .OPEN;
    player.error = .NONE;
    sound_unlock();
    return true;
}

// Initializes the module-owned player used by make_stream(data, category).
sound_player_init :: (options: Sound_Player_Options = .{}) -> bool {
    return sound_player_init(*default_sound_player, options);
}

// Legacy explicit-player form. SDL owns the device thread, not a
// Jai mixer thread: the caller must keep calling post_entity_update or
// sound_player_update. Queued audio cannot follow the supplied native window's
// focus or provide synchronous playback; reject those modes before opening.
init :: (player: *Sound_Player, _window: *void, audible_when_window_is_not_in_focus: bool,
    threaded_playback: bool) -> bool {
    if !player return false;
    if !audible_when_window_is_not_in_focus || !threaded_playback {
        sound_lock();
        player.error = .UNSUPPORTED_MODE;
        sound_unlock();
        return false;
    }
    return sound_player_init(player, .{audible_when_window_is_not_in_focus = true});
}

#scope_file

sound_player_shutdown_locked :: (player: *Sound_Player) {
    if !player return;
    if player.device != 0 {
        sound_pause_device(player.device);
        sound_clear_device(player.device);
        sound_close_device(player.device);
        player.device = 0;
    }
    for player.streams sound_stream_release_reference(it);
    array_free(player.streams);
    player.streams = .{};
    array_free(player.mix_buffer);
    player.mix_buffer = .{};
    if player.audio_subsystem_acquired {
        sound_quit_device();
        player.audio_subsystem_acquired = false;
    }
    free(player.error_detail.data, player.allocator);
    player.error_detail = .{};
    player.state = .CLOSED;
}

#scope_export

sound_player_shutdown :: (player: *Sound_Player) {
    if !player return;
    sound_lock();
    sound_player_shutdown_locked(player);
    sound_unlock();
}

// Shuts down the module-owned player and releases its remaining streams.
sound_player_shutdown :: () {
    sound_player_shutdown(*default_sound_player);
}

sound_player_reset :: (player: *Sound_Player) {
    if !player return;
    sound_lock();
    sound_player_shutdown_locked(player);
    player.* = .{};
    sound_unlock();
}

#scope_file

make_stream_locked :: (player: *Sound_Player, data: *Sound_Data,
    category: Sound_Category = .GENERAL_SFX) -> *Sound_Stream {
    if !player || player.state == .CLOSED || !data {
        if player player.error = .INVALID_ARGUMENT;
        return null;
    }
    admission_error := prepare_sound_data_locked(data);
    if admission_error != .NONE {
        player.error = admission_error;
        return null;
    }
    if data.nchannels <= 0 ||
        data.nchannels > 2 || data.sampling_rate == 0 ||
        data.nsamples_times_nchannels < 0 ||
        data.nsamples_times_nchannels % data.nchannels != 0 ||
        (data.nsamples_times_nchannels > 0 && !data.samples) ||
        cast(s32) category < 0 || cast(s32) category >= cast(s32) Sound_Category.COUNT {
        player.error = .INVALID_ARGUMENT;
        return null;
    }
    stream_allocator := sound_allocator(.{});
    stream := New(Sound_Stream, allocator = stream_allocator);
    if !stream {
        player.error = .OUT_OF_MEMORY;
        return null;
    }
    stream.player = player;
    stream.sound_data = data;
    stream.allocator = stream_allocator;
    stream.category = category;
    stream.repeat_end_position = data.nsamples_times_nchannels / data.nchannels;
    stream.playing = stream.repeat_end_position > 0;
    stream.completed = !stream.playing;
    // Stream references and all player mutations belong to the calling thread.
    data.references += 1;
    array_add(*player.streams, stream);
    return stream;
}

#scope_export

// Admits owned loader results or caller-borrowed descriptors, then returns a
// stable stream pointer owned by the player. It remains valid until release,
// shutdown, or completion cleanup in update (unless update_history).
make_stream :: (player: *Sound_Player, data: *Sound_Data,
    category: Sound_Category = .GENERAL_SFX) -> *Sound_Stream {
    if !player return null;
    sound_lock();
    stream := make_stream_locked(player, data, category);
    sound_unlock();
    return stream;
}

// Creates a stream on the module-owned player; before device initialization it
// is single-owner-thread use, and remains independent of an opened device.
make_stream :: (data: *Sound_Data,
    category: Sound_Category = .GENERAL_SFX) -> *Sound_Stream {
    return make_stream(*default_sound_player, data, category);
}

start_playing :: (stream: *Sound_Stream) -> bool {
    if !stream return false;
    sound_lock();
    if !stream.sound_data || !stream.sound_data.loaded {
        sound_unlock();
        return false;
    }
    if stream.play_cursor != stream.play_cursor || stream.play_cursor < 0 ||
        stream.play_cursor >= stream.repeat_end_position stream.play_cursor = 0;
    stream.playing = stream.repeat_end_position > 0;
    stream.completed = !stream.playing;
    stream.internal_flags &= ~Sound_Stream_Internal_Flags.FADING_OUT;
    stream.fade_out_frames_total = 0;
    stream.fade_out_frames_remaining = 0;
    result := stream.playing;
    sound_unlock();
    return result;
}

stop_playing :: (stream: *Sound_Stream) {
    if !stream return;
    sound_lock();
    stream.playing = false;
    sound_unlock();
}

set_repeating :: (stream: *Sound_Stream, repeat: bool) {
    if !stream return;
    sound_lock();
    if repeat {
        stream.user_flags |= .REPEATING;
        stream.internal_flags &= ~Sound_Stream_Internal_Flags.FADING_OUT;
        stream.fade_out_frames_total = 0;
        stream.fade_out_frames_remaining = 0;
    }
    else stream.user_flags &= ~Sound_Stream_Flags.REPEATING;
    sound_unlock();
}

#scope_file

release_stream_locked :: (stream: *Sound_Stream) -> Sound_Error {
    if !stream || !stream.player return .INVALID_ARGUMENT;
    player := stream.player;
    stream.playing = false;
    index: s64 = 0;
    while index < player.streams.count && player.streams[index] != stream index += 1;
    if index == player.streams.count return .INVALID_ARGUMENT;
    if index + 1 < player.streams.count {
        for move: index..player.streams.count-2 {
            player.streams[move] = player.streams[move + 1];
        }
    }
    player.streams.count -= 1;
    sound_stream_release_reference(stream);
    return .NONE;
}

#scope_export

release_stream :: (stream: *Sound_Stream) -> Sound_Error {
    if !stream return .INVALID_ARGUMENT;
    sound_lock();
    error := release_stream_locked(stream);
    sound_unlock();
    return error;
}

#scope_file

find_locked :: (player: *Sound_Player, entity_id: s64, manager_id: s64) -> *Sound_Stream {
    if !player return null;
    for player.streams {
        if it.entity_id == entity_id && it.manager_id == manager_id return it;
    }
    return null;
}

#scope_export

// Returns a borrowed pointer, not a lifetime lease. On the update-owning thread,
// use it before the next update/release. Native cross-thread callers hold
// sound_mutex through lookup and direct field access; portable in-memory callers
// use one owner thread. Never retain the pointer across retirement.
find :: (player: *Sound_Player, entity_id: s64, manager_id: s64 = 0) -> *Sound_Stream {
    return find_locked(player, entity_id, manager_id);
}

find :: (entity_id: s64, manager_id: s64 = 0) -> *Sound_Stream {
    return find(*default_sound_player, entity_id, manager_id);
}

// Removes the identified stream and stops future mixing. Audio already copied
// into SDL's shared queue drains normally, so this is not an instant cut.
stop_stream :: (player: *Sound_Player, entity_id: s64, manager_id: s64 = 0) -> Sound_Error {
    sound_lock();
    stream := find_locked(player, entity_id, manager_id);
    error := ifx stream then release_stream_locked(stream) else Sound_Error.INVALID_ARGUMENT;
    sound_unlock();
    return error;
}

stop_stream :: (entity_id: s64, manager_id: s64 = 0) -> Sound_Error {
    return stop_stream(*default_sound_player, entity_id, manager_id);
}

// Abruptly removes a stream from future mixes. SDL has already copied queued
// blocks, so those samples drain before the device is silent for this stream.
stop_stream_abruptly :: (player: *Sound_Player, entity_id: s64,
    manager_id: s64 = 0) -> Sound_Error {
    return stop_stream(player, entity_id, manager_id);
}

stop_stream_abruptly :: (entity_id: s64, manager_id: s64 = 0) -> Sound_Error {
    return stop_stream(*default_sound_player, entity_id, manager_id);
}

#scope_file

sound_stream_release_reference :: (stream: *Sound_Stream) #no_aoc {
    if stream.sound_data && stream.sound_data.references > 0 {
        stream.sound_data.references -= 1;
    }
    free(stream, stream.allocator);
}

#scope_export

pre_entity_update :: (player: *Sound_Player) {
    if !player return;
    sound_lock();
    for player.streams it.marked = false;
    sound_unlock();
}

// Default-player streams are not entity-marked for fading. Retire completed
// records before an owner looks up streams for the next game update.
pre_entity_update :: () {
    sound_lock();
    sound_release_completed_streams(*default_sound_player);
    sound_unlock();
}

post_entity_update :: (player: *Sound_Player, _delta_seconds: float32) -> Sound_Error {
    if !player return .INVALID_ARGUMENT;
    sound_lock();
    for player.streams {
        if !it.marked {
            sound_begin_fade_out(it, player.sampling_rate);
        }
        else {
            it.marked = false;
            if it.fade_out_frames_total > 0 {
                it.fade_out_frames_total = 0;
                it.fade_out_frames_remaining = 0;
                it.internal_flags &= ~Sound_Stream_Internal_Flags.FADING_OUT;
            }
        }
    }
    error := sound_player_update_locked(player);
    sound_unlock();
    return error;
}

// Mixes device-free into interleaved stereo signed-16 output. The player sample
// rate determines output frame timing; source positions and repeat bounds are
// measured in frames.
#scope_file

mix_sound_player_locked :: (player: *Sound_Player, output: []s16) -> bool {
    if !player || output.count % 2 != 0 || player.sampling_rate <= 0 return false;
    for *output it.* = 0;
    frames := output.count / 2;
    if frames == 0 return true;
    for output_frame: 0..frames-1 {
        left: float64 = 0;
        right: float64 = 0;
        for player.streams {
            stream := it;
            if !stream.playing || !stream.sound_data || !stream.sound_data.loaded continue;
            data := stream.sound_data;
            frame_count := data.nsamples_times_nchannels / data.nchannels;
            if frame_count <= 0 {
                stream.playing = false;
                continue;
            }
            end_frame := stream.repeat_end_position;
            if end_frame <= 0 || end_frame > frame_count end_frame = frame_count;
            repeat_start := stream.repeat_start_position;
            if repeat_start < 0 || repeat_start >= end_frame repeat_start = 0;
            if stream.play_cursor != stream.play_cursor || stream.play_cursor < 0 {
                stream.playing = false;
                continue;
            }
            if stream.play_cursor >= cast(float64) end_frame {
                if stream.user_flags & .REPEATING {
                    loop_frames := end_frame - repeat_start;
                    overshoot := stream.play_cursor - cast(float64) end_frame;
                    // Modulo preserves fractional phase and skips whole loops
                    // in bounded work even when the requested rate is large.
                    wrapped := Math.fmod_cycling(overshoot, cast(float64) loop_frames);
                    if wrapped != wrapped {
                        stream.playing = false;
                        stream.completed = true;
                        continue;
                    }
                    stream.play_cursor = cast(float64) repeat_start + wrapped;
                } else {
                    // Looping can be disabled between blocks with the cursor
                    // already at (or past) the exclusive end.
                    stream.completed = true;
                    stream.playing = false;
                    continue;
                }
            }
            rate := cast(float64) stream.desired_rate *
                cast(float64) stream.rate_scale;
            if rate != rate || rate <= 0 {
                stream.playing = false;
                continue;
            }
            source_advance := cast(float64) data.sampling_rate /
                cast(float64) player.sampling_rate * rate;
            fade_gain: float64 = 1;
            if stream.fade_out_frames_total > 0 {
                if stream.fade_out_frames_remaining <= 0 {
                    stream.playing = false;
                    stream.completed = true;
                    continue;
                }
                fade_gain = cast(float64) stream.fade_out_frames_remaining /
                    cast(float64) stream.fade_out_frames_total;
            } else if !(stream.user_flags & .REPEATING) {
                // Finite one-shots use a 10 ms linear tail to avoid
                // clicks; streams shorter than the window use their full length.
                fade_output_frames := player.sampling_rate / 100;
                if fade_output_frames < 1 fade_output_frames = 1;
                fade_source_frames := source_advance * cast(float64) fade_output_frames;
                frames_to_end := cast(float64) end_frame - stream.play_cursor;
                if fade_source_frames > 0 && fade_source_frames < cast(float64) end_frame &&
                    frames_to_end <= fade_source_frames {
                    stream.internal_flags |= .FADING_OUT;
                    fade_gain = frames_to_end / fade_source_frames;
                } else if fade_source_frames >= cast(float64) end_frame &&
                    frames_to_end <= source_advance {
                    stream.internal_flags |= .FADING_OUT;
                }
            }
            first_frame := cast(s64) stream.play_cursor;
            second_frame := first_frame + 1;
            if second_frame >= end_frame {
                second_frame = ifx stream.user_flags & .REPEATING
                    then repeat_start else end_frame - 1;
            }
            if second_frame < 0 || second_frame >= frame_count second_frame = first_frame;
            fraction := stream.play_cursor - cast(float64) first_frame;
            source_left := sound_sample(data, first_frame, 0);
            next_left := sound_sample(data, second_frame, 0);
            source_right := ifx data.nchannels == 1
                then source_left else sound_sample(data, first_frame, 1);
            next_right := ifx data.nchannels == 1
                then next_left else sound_sample(data, second_frame, 1);
            source_left_f64 := cast(float64) source_left;
            next_left_f64 := cast(float64) next_left;
            source_right_f64 := cast(float64) source_right;
            next_right_f64 := cast(float64) next_right;
            gain := cast(float64) player.master_volume *
                cast(float64) player.mix_levels[stream.category] *
                cast(float64) stream.user_volume_scale * fade_gain;
            left += (source_left_f64 +
                (next_left_f64 - source_left_f64) * fraction) * gain;
            right += (source_right_f64 +
                (next_right_f64 - source_right_f64) * fraction) * gain;
            stream.play_cursor += source_advance;
            if stream.fade_out_frames_total > 0 {
                stream.fade_out_frames_remaining -= 1;
                if stream.fade_out_frames_remaining <= 0 {
                    stream.fade_out_frames_remaining = 0;
                    stream.playing = false;
                    stream.completed = true;
                }
            }
            if !(stream.user_flags & .REPEATING) &&
                stream.play_cursor >= cast(float64) end_frame {
                stream.playing = false;
                stream.completed = true;
            }
        }
        output[output_frame * 2] = sound_clamp_s16(left);
        output[output_frame * 2 + 1] = sound_clamp_s16(right);
    }
    return true;
}

#scope_export

mix_sound_player :: (player: *Sound_Player, output: []s16) -> bool {
    if !player return false;
    sound_lock();
    result := mix_sound_player_locked(player, output);
    sound_unlock();
    return result;
}

#scope_file

sound_player_update_locked :: (player: *Sound_Player) -> Sound_Error {
    if !player return .AUDIO_DEVICE;
    if player.state != .OPEN || !player.device {
        player.error = .AUDIO_DEVICE;
        return player.error;
    }
    if !sound_device_should_play_in_background(player) return .NONE;
    bytes_per_frame := 2 * size_of(s16);
    // Keep two device blocks queued to tolerate one delayed frame
    // update while limiting the shared queue's control-response tail.
    target_bytes := cast(s64) player.buffer_frames * 2 * bytes_per_frame;
    queued := cast(s64) sound_queued_bytes(player.device);
    if queued >= target_bytes return .NONE;
    // Fill the entire deficit. One 512-frame block per 60 Hz update would
    // supply only 30,720 frames/s to a 48,000 Hz device.
    frames := (target_bytes - queued + bytes_per_frame - 1) / bytes_per_frame;
    samples := frames * 2;
    array_resize(*player.mix_buffer, samples, initialize = false);
    output: []s16;
    output.data = player.mix_buffer.data;
    output.count = samples;
    if !mix_sound_player_locked(player, output) return .INVALID_ARGUMENT;
    status := sound_queue_bytes(
        player.device,
        cast(*void) player.mix_buffer.data,
        cast(u32) (samples * size_of(s16)),
    );
    if status != 0 {
        player.error = .AUDIO_QUEUE;
        sound_store_sdl_error(player);
        return player.error;
    }
    sound_release_completed_streams(player);
    free(player.error_detail.data, player.allocator);
    player.error_detail = .{};
    player.error = .NONE;
    return .NONE;
}

#scope_export

sound_player_update :: (player: *Sound_Player) -> Sound_Error {
    if !player return .AUDIO_DEVICE;
    sound_lock();
    error := sound_player_update_locked(player);
    sound_unlock();
    return error;
}

sound_player_update :: () -> Sound_Error {
    return sound_player_update(*default_sound_player);
}

update :: () -> Sound_Error {
    return sound_player_update(*default_sound_player);
}

// The device queue, not game time, determines the number of frames due.
update :: (_delta_seconds: float32) -> Sound_Error {
    return sound_player_update(*default_sound_player);
}

shutdown :: () {
    sound_player_shutdown(*default_sound_player);
}

#scope_file

sound_begin_fade_out :: (stream: *Sound_Stream, sampling_rate: s32) {
    if !stream.playing || stream.completed || stream.fade_out_frames_total > 0 return;
    frames := sampling_rate / 100;
    if frames < 1 frames = 1;
    stream.fade_out_frames_total = frames;
    stream.fade_out_frames_remaining = frames;
    stream.internal_flags |= .FADING_OUT;
}

sound_release_completed_streams :: (player: *Sound_Player) {
    if player.update_history return;
    index := player.streams.count;
    while index > 0 {
        index -= 1;
        stream := player.streams[index];
        if stream.completed release_stream_locked(stream);
    }
}

sound_allocator :: (allocator: Allocator) -> Allocator {
    return ifx allocator.proc then allocator else context.allocator;
}

sound_extension :: (path: string) -> string #no_aoc {
    if path.count < 4 return "";
    dot: s64 = -1;
    for index: 0..path.count-1 {
        if path[index] == #char "." dot = index;
    }
    if dot < 0 return "";
    result: string;
    result.data = path.data + dot + 1;
    result.count = path.count - dot - 1;
    if result.count == 3 {
        first := sound_ascii_lower(cast(u8) result[0]);
        second := sound_ascii_lower(cast(u8) result[1]);
        third := sound_ascii_lower(cast(u8) result[2]);
        if first == #char "w" && second == #char "a" && third == #char "v" return "wav";
        if first == #char "o" && second == #char "g" && third == #char "g" return "ogg";
    }
    return result;
}

sound_ascii_lower :: (value: u8) -> u8 #no_aoc {
    if value >= #char "A" && value <= #char "Z" return value + 32;
    return value;
}

decode_wav :: (data: *Sound_Data) -> Sound_Error {
    wav := load_wav_file(data.buffer);
    if !wav.success return .INVALID_DATA;
    channels := cast(s32) wav.format.nChannels;
    rate := cast(u32) wav.format.nSamplesPerSec;
    if channels < 1 || channels > 2 || rate == 0 return .UNSUPPORTED_FORMAT;
    if wav.format.subformat_tag == WAVE_FORMAT_PCM ||
        wav.format.subformat_tag == WAVE_FORMAT_IEEE_FLOAT {
        return decode_wav_pcm(data, wav, channels, rate);
    }
    if wav.format.wFormatTag == WAVE_FORMAT_DVI_ADPCM {
        return decode_wav_ima(data, wav, channels, rate);
    }
    return .UNSUPPORTED_FORMAT;
}

decode_wav_pcm :: (data: *Sound_Data, wav: Wav_File, channels: s32, rate: u32) -> Sound_Error {
    // Signed PCM is normalized by dropping low precision; IEEE float
    // is clamped to [-1, 1] and scaled into signed-16 output.
    bits := wav.format.wBitsPerSample;
    if bits != 8 && bits != 16 && bits != 20 && bits != 24 &&
        bits != 32 && bits != 64 {
        return .UNSUPPORTED_FORMAT;
    }
    is_float := wav.format.subformat_tag == WAVE_FORMAT_IEEE_FLOAT;
    if is_float && bits != 32 && bits != 64 return .UNSUPPORTED_FORMAT;
    bytes_per_sample := (bits + 7) / 8;
    frame_bytes := cast(s64) wav.format.nBlockAlign;
    if frame_bytes <= 0 || wav.samples.count % frame_bytes != 0 return .INVALID_DATA;
    frames := wav.samples.count / frame_bytes;
    sample_count := frames * channels;
    samples := NewArray(sample_count, s16, allocator = data.allocator);
    if sample_count > 0 && !samples.data return .OUT_OF_MEMORY;
    if sample_count > 0 {
        for frame: 0..frames-1 {
            for channel: 0..channels-1 {
                sample_index := frame * channels + channel;
                if bits == 20 {
                    bit_offset := frame * frame_bytes * 8 + channel * bits;
                    samples[sample_index] = decode_pcm_20(wav.samples, bit_offset);
                } else {
                    offset := frame * frame_bytes + channel * bytes_per_sample;
                    samples[sample_index] = decode_pcm_sample(wav.samples, offset, bits, is_float);
                }
            }
        }
    }
    data.samples = samples.data;
    data.samples_ownership = .OWNED;
    data.sampling_rate = rate;
    data.nchannels = channels;
    data.nsamples_times_nchannels = sample_count;
    data.type = .LINEAR_SAMPLE_ARRAY;
    return .NONE;
}

decode_pcm_sample :: (bytes: string, offset: s64, bits: int, is_float: bool) -> s16 #no_aoc {
    if is_float {
        value: float64;
        if bits == 32 {
            raw := sound_read_u32(bytes, offset);
            value = cast(float64) (cast(*float32) *raw).*;
        } else {
            raw := sound_read_u64(bytes, offset);
            value = (cast(*float64) *raw).*;
        }
        if value != value return 0;
        if value <= -1 return -32768;
        if value >= 1 return 32767;
        return cast(s16) (value * 32767.0);
    }
    if bits == 8 return cast(s16) ((cast(s32) bytes[offset] - 128) << 8);
    if bits == 16 return cast,no_check(s16) sound_read_u16(bytes, offset);
    if bits == 24 {
        raw := sound_read_u24(bytes, offset);
        signed: s32 = cast(s32) raw;
        if raw & 0x0080_0000 signed -= 0x0100_0000;
        return cast(s16) (signed >> 8);
    }
    if bits == 32 {
        raw := sound_read_u32(bytes, offset);
        signed := cast,no_check(s32) raw;
        return cast(s16) (signed >> 16);
    }
    raw := sound_read_u64(bytes, offset);
    signed := cast,no_check(s64) raw;
    return cast(s16) (signed >> 48);
}

// Classic packed 20-bit PCM lays each channel's signed word
// consecutively in a little-endian frame; Wav_File validates frame byte size.
decode_pcm_20 :: (bytes: string, bit_offset: s64) -> s16 #no_aoc {
    byte_offset := bit_offset / 8;
    bit_shift := bit_offset % 8;
    raw := (sound_read_u24(bytes, byte_offset) >> bit_shift) & 0x000f_ffff;
    signed: s32 = cast(s32) raw;
    if raw & 0x0008_0000 signed -= 0x0010_0000;
    return cast(s16) (signed >> 4);
}

decode_wav_ima :: (data: *Sound_Data, wav: Wav_File, channels: s32, rate: u32) -> Sound_Error {
    // WAVE DVI/IMA blocks contain one predictor/index/reserved header
    // per channel, then low-nibble-first groups of four bytes per channel.
    if channels > 2 || wav.format.nBlockAlign < channels * 4 ||
        wav.extra.wSamplesPerBlock < 1 || wav.extra.wSamplesAccordingToFactChunk < 0 {
        return .UNSUPPORTED_FORMAT;
    }
    bytes_per_group := channels * 4;
    payload_bytes := wav.format.nBlockAlign - bytes_per_group;
    if payload_bytes % bytes_per_group != 0 ||
        wav.samples.count % wav.format.nBlockAlign != 0 {
        return .INVALID_DATA;
    }
    maximum_block_frames := 1 + payload_bytes * 2 / channels;
    if wav.extra.wSamplesPerBlock > maximum_block_frames return .INVALID_DATA;
    frame_count := cast(s64) wav.extra.wSamplesAccordingToFactChunk;
    block_count := wav.samples.count / wav.format.nBlockAlign;
    if frame_count > block_count * wav.extra.wSamplesPerBlock return .INVALID_DATA;
    sample_count := frame_count * channels;
    samples := NewArray(sample_count, s16, allocator = data.allocator);
    if sample_count > 0 && !samples.data return .OUT_OF_MEMORY;
    output_frame: s64 = 0;
    source_offset: s64 = 0;
    step_table := sound_ima_step_table();
    index_table := sound_ima_index_table();
    while output_frame < frame_count {
        available := wav.samples.count - source_offset;
        block_available := ifx available < wav.format.nBlockAlign
            then available else wav.format.nBlockAlign;
        if block_available < channels * 4 {
            free(samples.data, data.allocator);
            return .INVALID_DATA;
        }
        block_frames := ifx frame_count - output_frame < wav.extra.wSamplesPerBlock
            then frame_count - output_frame else wav.extra.wSamplesPerBlock;
        predictors: [2] s32;
        indices: [2] s32;
        for channel: 0..channels-1 {
            header := source_offset + channel * 4;
            predictors[channel] = cast,no_check(s16) sound_read_u16(wav.samples, header);
            indices[channel] = cast(s32) wav.samples[header + 2];
            if indices[channel] > 88 || cast(u8) wav.samples[header + 3] != 0 {
                free(samples.data, data.allocator);
                return .INVALID_DATA;
            }
            samples[output_frame * channels + channel] = cast(s16) predictors[channel];
        }
        remaining: [2] s64;
        for channel: 0..channels-1 remaining[channel] = block_frames - 1;
        cursor := source_offset + channels * 4;
        while remaining[0] > 0 || (channels == 2 && remaining[1] > 0) {
            for channel: 0..channels-1 {
                if remaining[channel] <= 0 continue;
                if cursor + 4 > source_offset + block_available {
                    free(samples.data, data.allocator);
                    return .INVALID_DATA;
                }
                for byte_index: 0..3 {
                    byte := cast(u8) wav.samples[cursor];
                    cursor += 1;
                    for half: 0..1 {
                        if remaining[channel] <= 0 continue;
                        nibble := ifx half == 0 then byte & 15 else byte >> 4;
                        diff := step_table[indices[channel]] >> 3;
                        if nibble & 1 diff += step_table[indices[channel]] >> 2;
                        if nibble & 2 diff += step_table[indices[channel]] >> 1;
                        if nibble & 4 diff += step_table[indices[channel]];
                        if nibble & 8 predictors[channel] -= diff;
                        else predictors[channel] += diff;
                        if predictors[channel] > 32767 predictors[channel] = 32767;
                        if predictors[channel] < -32768 predictors[channel] = -32768;
                        indices[channel] += index_table[nibble];
                        if indices[channel] < 0 indices[channel] = 0;
                        if indices[channel] > 88 indices[channel] = 88;
                        sample_position := block_frames - remaining[channel] + output_frame;
                        samples[sample_position * channels + channel] =
                            cast(s16) predictors[channel];
                        remaining[channel] -= 1;
                    }
                }
            }
        }
        block_bytes := ifx available < wav.format.nBlockAlign
            then available else wav.format.nBlockAlign;
        if cursor > source_offset + block_bytes {
            free(samples.data, data.allocator);
            return .INVALID_DATA;
        }
        source_offset += block_bytes;
        output_frame += block_frames;
    }
    data.samples = samples.data;
    data.samples_ownership = .OWNED;
    data.sampling_rate = rate;
    data.nchannels = channels;
    data.nsamples_times_nchannels = sample_count;
    data.wSamplesPerBlock = wav.extra.wSamplesPerBlock;
    data.nBlockAlign = wav.format.nBlockAlign;
    data.type = .ADPCM_COMPRESSED;
    return .NONE;
}

decode_ogg :: (data: *Sound_Data) -> Sound_Error {
    // The selected stb_vorbis channel coercion normalizes any input
    // layout to stereo; its returned count is frames per output channel.
    if data.buffer.count > 0x7fff_ffff return .INVALID_ARGUMENT;
    decoder_error: s32;
    decoder := stb_vorbis_open_memory(
        cast(*u8) data.buffer.data,
        cast(s32) data.buffer.count,
        *decoder_error,
        null,
    );
    if !decoder return .DECODER;
    info := stb_vorbis_get_info(decoder);
    frame_count := cast(s64) stb_vorbis_stream_length_in_samples(decoder);
    if info.sample_rate == 0 || info.channels <= 0 ||
        frame_count > 0x7fff_ffff_ffff_ffc0 / 2 {
        stb_vorbis_close(decoder);
        return .INVALID_DATA;
    }
    sample_count := frame_count * 2;
    samples := NewArray(sample_count, s16, allocator = data.allocator);
    if sample_count > 0 && !samples.data {
        stb_vorbis_close(decoder);
        return .OUT_OF_MEMORY;
    }
    written_frames: s64 = 0;
    while written_frames < frame_count {
        frames_remaining := frame_count - written_frames;
        request_frames := ifx frames_remaining > 32768 then 32768 else frames_remaining;
        destination := samples.data + written_frames * 2;
        decoded := stb_vorbis_get_samples_short_interleaved(
            decoder,
            2,
            destination,
            cast(s32) (request_frames * 2),
        );
        if decoded <= 0 break;
        written_frames += decoded;
    }
    decoder_error = stb_vorbis_get_error(decoder);
    stb_vorbis_close(decoder);
    if decoder_error != 0 && written_frames == 0 {
        free(samples.data, data.allocator);
        return .DECODER;
    }
    if decoder_error != 0 || written_frames != frame_count {
        free(samples.data, data.allocator);
        return .DECODER;
    }
    samples.count = written_frames * 2;
    data.samples = samples.data;
    data.samples_ownership = .OWNED;
    data.sampling_rate = info.sample_rate;
    data.nchannels = 2;
    data.nsamples_times_nchannels = sample_count;
    data.type = .OGG_COMPRESSED;
    return .NONE;
}

sound_sample :: (data: *Sound_Data, frame: s64, channel: s32) -> s16 #no_aoc {
    source_channel := ifx data.nchannels == 1 then 0 else channel;
    return data.samples[frame * data.nchannels + source_channel];
}

sound_clamp_s16 :: (value: float64) -> s16 #no_aoc {
    if value != value return 0;
    if value >= 32767 return 32767;
    if value <= -32768 return -32768;
    return cast(s16) value;
}

sound_read_u16 :: (bytes: string, offset: s64) -> u16 #no_aoc {
    return cast(u16) bytes[offset] | cast(u16) (cast(u16) bytes[offset + 1] << 8);
}

sound_read_u24 :: (bytes: string, offset: s64) -> u32 #no_aoc {
    return cast(u32) bytes[offset] |
        (cast(u32) bytes[offset + 1] << 8) |
        (cast(u32) bytes[offset + 2] << 16);
}

sound_read_u32 :: (bytes: string, offset: s64) -> u32 #no_aoc {
    return cast(u32) bytes[offset] |
        (cast(u32) bytes[offset + 1] << 8) |
        (cast(u32) bytes[offset + 2] << 16) |
        (cast(u32) bytes[offset + 3] << 24);
}

sound_read_u64 :: (bytes: string, offset: s64) -> u64 #no_aoc {
    low := cast(u64) sound_read_u32(bytes, offset);
    high := cast(u64) sound_read_u32(bytes, offset + 4);
    return low | (high << 32);
}

sound_ima_step_table :: () -> [89] s32 #no_aoc {
    return .[
        7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 19, 21, 23, 25, 28, 31, 34, 37,
        41, 45, 50, 55, 60, 66, 73, 80, 88, 97, 107, 118, 130, 143, 157, 173,
        190, 209, 230, 253, 279, 307, 337, 371, 408, 449, 494, 544, 598, 658,
        724, 796, 876, 963, 1060, 1166, 1282, 1411, 1552, 1707, 1878, 2066,
        2272, 2499, 2749, 3024, 3327, 3660, 4026, 4428, 4871, 5358, 5894, 6484,
        7132, 7845, 8630, 9493, 10442, 11487, 12635, 13899, 15289, 16818, 18500,
        20350, 22385, 24623, 27086, 29794, 32767,
    ];
}

sound_ima_index_table :: () -> [16] s32 #no_aoc {
    return .[-1, -1, -1, -1, 2, 4, 6, 8, -1, -1, -1, -1, 2, 4, 6, 8];
}
