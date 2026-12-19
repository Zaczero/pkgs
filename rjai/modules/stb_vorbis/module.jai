// In-memory Ogg Vorbis decoding. Keep the input bytes (and optional allocation
// buffer) live until close. Frame and comment pointers borrow the decoder.
#scope_export

vorbis :: #library "linux/stb_vorbis";
stb_vorbis :: struct {}  // Opaque decoder, used only through pointers.
stb_vorbis_alloc :: struct {
    alloc_buffer: *u8;
    alloc_buffer_length_in_bytes: s32;
}
stb_vorbis_info :: struct {
    sample_rate: u32;
    channels: s32;
    setup_memory_required, setup_temp_memory_required, temp_memory_required: u32;
    max_frame_size: s32;
}
stb_vorbis_comment :: struct {
    vendor: *u8;
    comment_list_length: s32;
    comment_list: **u8;
}

stb_vorbis_open_memory :: (data: *u8, len: s32, error: *s32, alloc_buffer: *stb_vorbis_alloc = null) -> *stb_vorbis #foreign vorbis;
stb_vorbis_get_info :: (f: *stb_vorbis) -> stb_vorbis_info #foreign vorbis;
stb_vorbis_get_comment :: (f: *stb_vorbis) -> stb_vorbis_comment #foreign vorbis;
stb_vorbis_get_error :: (f: *stb_vorbis) -> s32 #foreign vorbis;
stb_vorbis_close :: (f: *stb_vorbis) #foreign vorbis;
stb_vorbis_get_sample_offset :: (f: *stb_vorbis) -> s32 #foreign vorbis;
stb_vorbis_get_file_offset :: (f: *stb_vorbis) -> u32 #foreign vorbis;
stb_vorbis_seek_frame :: (f: *stb_vorbis, sample_number: u32) -> s32 #foreign vorbis;
stb_vorbis_seek :: (f: *stb_vorbis, sample_number: u32) -> s32 #foreign vorbis;
stb_vorbis_seek_start :: (f: *stb_vorbis) -> s32 #foreign vorbis;
stb_vorbis_stream_length_in_samples :: (f: *stb_vorbis) -> u32 #foreign vorbis;
stb_vorbis_stream_length_in_seconds :: (f: *stb_vorbis) -> float32 #foreign vorbis;
stb_vorbis_get_frame_float :: (f: *stb_vorbis, channels: *s32, output: ***float32) -> s32 #foreign vorbis;
stb_vorbis_get_frame_short_interleaved :: (f: *stb_vorbis, channels: s32, buffer: *s16, num_shorts: s32) -> s32 #foreign vorbis;
stb_vorbis_get_frame_short :: (f: *stb_vorbis, channels: s32, buffer: **s16, num_samples: s32) -> s32 #foreign vorbis;
stb_vorbis_get_samples_float_interleaved :: (f: *stb_vorbis, channels: s32, buffer: *float32, num_floats: s32) -> s32 #foreign vorbis;
stb_vorbis_get_samples_float :: (f: *stb_vorbis, channels: s32, buffer: **float32, num_samples: s32) -> s32 #foreign vorbis;
stb_vorbis_get_samples_short_interleaved :: (f: *stb_vorbis, channels: s32, buffer: *s16, num_shorts: s32) -> s32 #foreign vorbis;
stb_vorbis_get_samples_short :: (f: *stb_vorbis, channels: s32, buffer: **s16, num_samples: s32) -> s32 #foreign vorbis;

// Returns frames per channel; release the interleaved output with free_pcm.
stb_vorbis_decode_memory :: (mem: *u8, len: s32, channels: *s32, sample_rate: *s32, output: **s16) -> s32 #foreign vorbis;
stb_vorbis_free_pcm :: (samples: *s16) #foreign vorbis;
stb_vorbis_open_pushdata :: (data: *u8, len: s32, consumed: *s32, error: *s32, alloc_buffer: *stb_vorbis_alloc = null) -> *stb_vorbis #foreign vorbis;
stb_vorbis_decode_frame_pushdata :: (f: *stb_vorbis, data: *u8, len: s32, channels: *s32, output: ***float32, samples: *s32) -> s32 #foreign vorbis;
stb_vorbis_flush_pushdata :: (f: *stb_vorbis) #foreign vorbis;

#if OS == .LINUX || OS == .MACOS || OS == .WINDOWS {
    stb_vorbis_open_filename :: (filename: *u8, error: *s32, alloc_buffer: *stb_vorbis_alloc = null) -> *stb_vorbis #foreign vorbis;
    stb_vorbis_decode_filename :: (filename: *u8, channels: *s32, sample_rate: *s32, output: **s16) -> s32 #foreign vorbis;
    stb_vorbis_open_file :: (file: *void, close_handle_on_close: s32, error: *s32, alloc_buffer: *stb_vorbis_alloc = null) -> *stb_vorbis #foreign vorbis;
    stb_vorbis_open_file_section :: (file: *void, close_handle_on_close: s32, error: *s32, alloc_buffer: *stb_vorbis_alloc, len: u32) -> *stb_vorbis #foreign vorbis;
}

// Integer codes returned by get_error or written by open.
VORBIS__no_error :: cast(s32) 0;
VORBIS_need_more_data :: cast(s32) 1;
VORBIS_invalid_api_mixing :: cast(s32) 2;
VORBIS_outofmem :: cast(s32) 3;
VORBIS_feature_not_supported :: cast(s32) 4;
VORBIS_too_many_channels :: cast(s32) 5;
VORBIS_file_open_failure :: cast(s32) 6;
VORBIS_seek_without_length :: cast(s32) 7;
VORBIS_unexpected_eof :: cast(s32) 10;
VORBIS_seek_invalid :: cast(s32) 11;
VORBIS_invalid_setup :: cast(s32) 20;
VORBIS_invalid_stream :: cast(s32) 21;
VORBIS_missing_capture_pattern :: cast(s32) 30;
VORBIS_invalid_stream_structure_version :: cast(s32) 31;
VORBIS_continued_packet_flag_invalid :: cast(s32) 32;
VORBIS_incorrect_stream_serial_number :: cast(s32) 33;
VORBIS_invalid_first_page :: cast(s32) 34;
VORBIS_bad_packet_type :: cast(s32) 35;
VORBIS_cant_find_last_page :: cast(s32) 36;
VORBIS_seek_failed :: cast(s32) 37;
VORBIS_ogg_skeleton_not_supported :: cast(s32) 38;
