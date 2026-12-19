#scope_export;

WAVE_FORMAT_PCM :: 1;
WAVE_FORMAT_ADPCM :: 2; // standard Microsoft ADPCM format tag.
WAVE_FORMAT_IEEE_FLOAT :: 3; // standard IEEE-float format tag.
WAVE_FORMAT_DVI_ADPCM :: 17;
WAVE_FORMAT_IMA_ADPCM :: WAVE_FORMAT_DVI_ADPCM; // standard synonym.
WAVE_FORMAT_EXTENSIBLE :: 0xfffe; // standard extensible format tag.

// WAVEFORMATEX is exposed as a packed native ABI record, separately
// from Wav_Format's normalized metadata projection.
Waveformatex :: struct {
    wFormatTag: u16 #align 1;
    nChannels: u16 #align 1;
    nSamplesPerSec: u32 #align 1;
    nAvgBytesPerSec: u32 #align 1;
    nBlockAlign: u16 #align 1;
    wBitsPerSample: u16 #align 1;
    // Jai zero-initialization supplies the ordinary PCM cbSize value.
    cbSize: u16 #align 1;
}

// Normalized metadata, not the packed WAVEFORMATEX layout.
Wav_Format :: struct {
    wFormatTag: int;
    // the normalized PCM/float subtype for WAVE_FORMAT_EXTENSIBLE;
    // otherwise the original tag. Unknown extensible subformats map to zero.
    subformat_tag: int;
    nChannels: int;
    nBlockAlign: int;
    nSamplesPerSec: int;
    nAvgBytesPerSec: int;
    wBitsPerSample: int;
    cbSize: int;
}

// the fact count and samples-per-block are frames per channel.
Wav_Extra :: struct {
    wSamplesPerBlock: int;
    wSamplesAccordingToFactChunk: int;
}

// samples is a borrowed byte view into the caller's RIFF buffer.
Wav_File :: struct {
    format: Wav_Format;
    samples: string;
    extra: Wav_Extra;
    success: bool;
}

// this parser accepts counted-memory WAVE headers, including tolerated
// data-before-fmt order, and publishes the result only after scanning all chunks.
// Success means bounded RIFF metadata and sample view. PCM and IEEE float also
// have checked frame size, byte rate and whole frames; compressed payloads are not decoded.
load_wav_file :: (buffer: string) -> Wav_File {
    result: Wav_File;
    if buffer.count < 12 return result;
    if !fourcc(buffer, 0, 82, 73, 70, 70) || !fourcc(buffer, 8, 87, 65, 86, 69) return result;

    riff_size := cast(int) read_u32(buffer, 4);
    if riff_size < 4 || riff_size > buffer.count - 8 return result;
    riff_end := 8 + riff_size;

    offset := 12;
    has_format := false;
    format_start := 0;
    format_count := 0;
    has_data := false;
    data_start := 0;
    data_count := 0;
    has_fact := false;
    fact_start := 0;
    fact_count := 0;

    while offset < riff_end {
        if riff_end - offset < 8 return result;
        payload := offset + 8;
        chunk_size := cast(int) read_u32(buffer, offset + 4);
        if chunk_size > riff_end - payload return result;

        next := payload + chunk_size;
        if chunk_size % 2 != 0 {
            if next == riff_end return result;
            next += 1;
        }

        if fourcc(buffer, offset, 102, 109, 116, 32) {
            // fmt is a singleton in the projected header.
            if has_format return result;
            has_format = true;
            format_start = payload;
            format_count = chunk_size;
        } else if fourcc(buffer, offset, 100, 97, 116, 97) {
            // duplicate singleton chunks are rejected rather than last-one-wins.
            if has_data return result;
            has_data = true;
            data_start = payload;
            data_count = chunk_size;
        } else if fourcc(buffer, offset, 102, 97, 99, 116) {
            // one fact record is needed for an unambiguous projection.
            if has_fact return result;
            has_fact = true;
            fact_start = payload;
            fact_count = chunk_size;
        } else if fourcc(buffer, offset, 76, 73, 83, 84) && chunk_size >= 4 {
            // wavl's segmented audio cannot be represented by one borrowed string.
            if fourcc(buffer, payload, 119, 97, 118, 108) return result;
        }
        offset = next;
    }

    if !has_format || !has_data || format_count < 16 return result;
    if has_fact && fact_count < 4 return result;

    format: Wav_Format;
    format.wFormatTag = cast(int) read_u16(buffer, format_start);
    format.subformat_tag = format.wFormatTag;
    format.nChannels = cast(int) read_u16(buffer, format_start + 2);
    format.nSamplesPerSec = cast(int) read_u32(buffer, format_start + 4);
    format.nAvgBytesPerSec = cast(int) read_u32(buffer, format_start + 8);
    format.nBlockAlign = cast(int) read_u16(buffer, format_start + 12);
    format.wBitsPerSample = cast(int) read_u16(buffer, format_start + 14);
    if format_count >= 18 {
        format.cbSize = cast(int) read_u16(buffer, format_start + 16);
    }

    if format.wFormatTag == 0 || format.nChannels == 0 || format.nSamplesPerSec == 0 || format.nBlockAlign == 0 {
        return result;
    }

    extra: Wav_Extra;
    if has_fact {
        extra.wSamplesAccordingToFactChunk = cast(int) read_u32(buffer, fact_start);
    }

    extensible_subformat := 0;
    if format.wFormatTag == WAVE_FORMAT_EXTENSIBLE {
        if format_count < 40 || format.cbSize < 22 || format.cbSize > format_count - 18 return result;
        valid_bits := cast(int) read_u16(buffer, format_start + 18);
        if !guid_is_wave_format(buffer, format_start + 24, WAVE_FORMAT_PCM) &&
           !guid_is_wave_format(buffer, format_start + 24, WAVE_FORMAT_IEEE_FLOAT) {
            // Unknown subformats remain extensible; their data is not relabeled as PCM.
            extensible_subformat = 0;
        } else if guid_is_wave_format(buffer, format_start + 24, WAVE_FORMAT_PCM) {
            extensible_subformat = WAVE_FORMAT_PCM;
            if valid_bits == 0 || valid_bits > format.wBitsPerSample || format.wBitsPerSample % 8 != 0 return result;
        } else {
            extensible_subformat = WAVE_FORMAT_IEEE_FLOAT;
            if valid_bits == 0 || valid_bits > format.wBitsPerSample || format.wBitsPerSample % 8 != 0 return result;
        }
        format.subformat_tag = extensible_subformat;
    } else if format.wFormatTag != WAVE_FORMAT_PCM {
        // old IEEE-float fmt chunks with only the 16 common bytes remain accepted.
        if format.wFormatTag != WAVE_FORMAT_IEEE_FLOAT || format_count != 16 {
            if format_count < 18 || format.cbSize > format_count - 18 return result;
        }
    }

    if format.wFormatTag == WAVE_FORMAT_PCM ||
       (format.wFormatTag == WAVE_FORMAT_EXTENSIBLE && extensible_subformat == WAVE_FORMAT_PCM) {
        if !pcm_data_matches_format(format, data_count, format.wFormatTag == WAVE_FORMAT_EXTENSIBLE) return result;
    } else if format.wFormatTag == WAVE_FORMAT_IEEE_FLOAT ||
              (format.wFormatTag == WAVE_FORMAT_EXTENSIBLE && extensible_subformat == WAVE_FORMAT_IEEE_FLOAT) {
        if !float_data_matches_format(format, data_count) return result;
    } else if format.wFormatTag == WAVE_FORMAT_DVI_ADPCM {
        if format.nBlockAlign < 4 * format.nChannels return result;
        if !has_fact || format.cbSize < 2 || format_count < 20 return result;
        extra.wSamplesPerBlock = cast(int) read_u16(buffer, format_start + 18);
        if extra.wSamplesPerBlock == 0 return result;
    } else if format.wFormatTag == WAVE_FORMAT_ADPCM {
        if format.nBlockAlign < 7 * format.nChannels return result;
        if !has_fact || format.cbSize < 4 || format_count < 22 return result;
        extra.wSamplesPerBlock = cast(int) read_u16(buffer, format_start + 18);
        coefficient_count := cast(int) read_u16(buffer, format_start + 20);
        // the MS ADPCM coefficient table contains at least one pair.
        if extra.wSamplesPerBlock == 0 || coefficient_count == 0 return result;
        coefficient_bytes := coefficient_count * 4;
        if coefficient_bytes > format.cbSize - 4 return result;
    } else if format.wFormatTag != WAVE_FORMAT_EXTENSIBLE {
        if format_count < 18 || format.cbSize > format_count - 18 return result;
    }

    // fact counts remain metadata; codec decoding owns partial-block capacity.
    result.format = format;
    result.extra = extra;
    result.samples.data = buffer.data + data_start;
    result.samples.count = data_count;
    result.success = true;
    return result;
}

get_wav_header :: (buffer: string) -> Wav_Format, string, bool, Wav_Extra {
    file := load_wav_file(buffer);
    return file.format, file.samples, file.success, file.extra;
}

#scope_file

fourcc :: (value: string, offset: int, a: int, b: int, c: int, d: int) -> bool {
    if offset < 0 || offset > value.count || value.count - offset < 4 return false;
    if cast(int) value[offset] != a return false;
    if cast(int) value[offset + 1] != b return false;
    if cast(int) value[offset + 2] != c return false;
    if cast(int) value[offset + 3] != d return false;
    return true;
}

read_u16 :: (value: string, offset: int) -> u16 {
    lo := cast(u16) value[offset];
    hi := cast(u16) value[offset + 1];
    return lo | cast(u16) (hi << 8);
}

read_u32 :: (value: string, offset: int) -> u32 {
    b0 := cast(u32) value[offset];
    b1 := cast(u32) value[offset + 1];
    b2 := cast(u32) value[offset + 2];
    b3 := cast(u32) value[offset + 3];
    return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
}

guid_is_wave_format :: (value: string, offset: int, format_tag: int) -> bool {
    return cast(int) read_u32(value, offset) == format_tag &&
           read_u16(value, offset + 4) == 0 &&
           read_u16(value, offset + 6) == 16 &&
           cast(int) value[offset + 8] == 128 &&
           value[offset + 9] == 0 &&
           value[offset + 10] == 0 &&
           cast(int) value[offset + 11] == 170 &&
           value[offset + 12] == 0 &&
           cast(int) value[offset + 13] == 56 &&
           cast(int) value[offset + 14] == 155 &&
           cast(int) value[offset + 15] == 113;
}

pcm_data_matches_format :: (format: Wav_Format, data_count: int, extensible: bool) -> bool {
    bits_per_sample := format.wBitsPerSample;
    if bits_per_sample == 0 return false;
    if extensible && bits_per_sample % 8 != 0 return false;
    expected_block_align := format.nChannels * ((bits_per_sample + 7) / 8);
    if expected_block_align != format.nBlockAlign return false;
    if data_count % format.nBlockAlign != 0 return false;
    return format.nAvgBytesPerSec == format.nSamplesPerSec * format.nBlockAlign;
}

float_data_matches_format :: (format: Wav_Format, data_count: int) -> bool {
    if format.wBitsPerSample != 32 && format.wBitsPerSample != 64 return false;
    bytes_per_sample := format.wBitsPerSample / 8;
    if format.nChannels * bytes_per_sample != format.nBlockAlign return false;
    if data_count % format.nBlockAlign != 0 return false;
    return format.nAvgBytesPerSec == format.nSamplesPerSec * format.nBlockAlign;
}
