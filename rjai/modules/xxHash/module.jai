// Non-cryptographic XXH32 and XXH64, from Yann Collet's xxHash algorithm
// specification 0.2.0 (doc/xxhash_spec.md, XXH32 and XXH64 descriptions).
// Pass a readable span of len bytes (null is fine for zero). For streaming,
// reset first, then update with spans disjoint from state. No input is retained.
// Digest is a snapshot: updates may continue, or copy the state to fork a stream.

#scope_export

XXH_PRIME32_1 :: cast(u32) 0x9E3779B1;
XXH_PRIME32_2 :: cast(u32) 0x85EBCA77;
XXH_PRIME32_3 :: cast(u32) 0xC2B2AE3D;
XXH_PRIME32_4 :: cast(u32) 0x27D4EB2F;
XXH_PRIME32_5 :: cast(u32) 0x165667B1;

XXH_PRIME64_1 :: cast(u64) 0x9E3779B185EBCA87;
XXH_PRIME64_2 :: cast(u64) 0xC2B2AE3D27D4EB4F;
XXH_PRIME64_3 :: cast(u64) 0x165667B19E3779F9;
XXH_PRIME64_4 :: cast(u64) 0x85EBCA77C2B2AE63;
XXH_PRIME64_5 :: cast(u64) 0x27D4EB2F165667C5;

XXH32_state_t :: struct {
    total_len_32: u32;
    large_len: u32;
    v1, v2, v3, v4: u32;
    mem32: [4] u32;
    memsize: u32;
}

XXH64_state_t :: struct {
    total_len: u64;
    v1, v2, v3, v4: u64;
    mem64: [4] u64;
    memsize: u32;
}

XXH32 :: (input: *u8, len: u32, seed: u32 = 0) -> u32 #no_aoc {
    state: XXH32_state_t;
    XXH32_reset(*state, seed);
    state.total_len_32 = len;
    p, n := stripes(*state, input, len);
    return finish(*state, p, n);
}

XXH64 :: (input: *u8, len: u32, seed: u64 = 0) -> u64 #no_aoc {
    state: XXH64_state_t;
    XXH64_reset(*state, seed);
    state.total_len = len;
    p, n := stripes(*state, input, len);
    return finish(*state, p, n);
}

XXH32_reset :: (state: *XXH32_state_t, seed: u32) #no_aoc {
    state.* = .{v1 = seed + XXH_PRIME32_2 + XXH_PRIME32_1, v2 = seed + XXH_PRIME32_2,
                v3 = seed, v4 = seed - XXH_PRIME32_1};
}

XXH64_reset :: (state: *XXH64_state_t, seed: u64) #no_aoc {
    state.* = .{v1 = seed + XXH_PRIME64_2 + XXH_PRIME64_1, v2 = seed + XXH_PRIME64_2,
                v3 = seed, v4 = seed - XXH_PRIME64_1};
}

XXH32_update :: (state: *XXH32_state_t, input: *u8, len: u32) #no_aoc {
    state.total_len_32 += len;
    append(state, cast(*u8) state.mem32.data, input, len);
}

XXH64_update :: (state: *XXH64_state_t, input: *u8, len: u32) #no_aoc {
    state.total_len += len;
    append(state, cast(*u8) state.mem64.data, input, len);
}

XXH32_digest :: (state: *XXH32_state_t) -> u32 #no_aoc {
    return finish(state, cast(*u8) state.mem32.data, state.memsize);
}

XXH64_digest :: (state: *XXH64_state_t) -> u64 #no_aoc {
    return finish(state, cast(*u8) state.mem64.data, state.memsize);
}

xxh32_rotl :: (x: u32, r: u32) -> u32 #no_aoc {
    return (x << (r & 31)) | (x >> ((32 - r) & 31));
}

xxh64_rotl :: (x: u64, r: u64) -> u64 #no_aoc {
    return (x << (r & 63)) | (x >> ((64 - r) & 63));
}

xxh32_round :: (acc: u32, input: u32) -> u32 #no_aoc {
    return XXH_PRIME32_1 * xxh32_rotl(acc + XXH_PRIME32_2 * input, 13);
}

xxh64_round :: (acc: u64, input: u64) -> u64 #no_aoc {
    return XXH_PRIME64_1 * xxh64_rotl(acc + XXH_PRIME64_2 * input, 31);
}

copy_bytes :: (dst: *u8, src: *u8, count: int) {
    for i: 0..count-1 dst[i] = src[i];
}

#scope_file

// A stripe split between calls passes through the buffer once. Read whole
// stripes from the caller directly; only the unfinished suffix stays in state.
append :: (s: *$State, buffer: *u8, input: *u8, len: u32) {
    width :: cast(u32) (4 * size_of(type_of(s.v1)));
    if !len return;
    p := input;
    n := len;
    if s.memsize {
        take := width - s.memsize;
        if n < take take = n;
        copy_bytes(buffer + s.memsize, p, take);
        s.memsize += take;
        if s.memsize < width return;
        stripe(s, buffer);
        p += take;
        n -= take;
    }
    p, n = stripes(s, p, n);
    s.memsize = n;
    copy_bytes(buffer, p, n);
}

// One-shot callers finish directly from the returned suffix. Streaming
// callers must save it because the input expires when update returns.
stripes :: (s: *$State, input: *u8, len: u32) -> *u8, u32 {
    width :: cast(u32) (4 * size_of(type_of(s.v1)));
    p := input;
    n := len;
    while n >= width {
        stripe(s, p);
        p += width;
        n -= width;
    }
    return p, n;
}

stripe :: (s: *XXH32_state_t, p: *u8) {
    // Remember stripe processing independently of the wrapping byte count.
    s.large_len = 1;
    s.v1 = xxh32_round(s.v1, le32(p));
    s.v2 = xxh32_round(s.v2, le32(p+4));
    s.v3 = xxh32_round(s.v3, le32(p+8));
    s.v4 = xxh32_round(s.v4, le32(p+12));
}

stripe :: (s: *XXH64_state_t, p: *u8) {
    s.v1 = xxh64_round(s.v1, le64(p));
    s.v2 = xxh64_round(s.v2, le64(p+8));
    s.v3 = xxh64_round(s.v3, le64(p+16));
    s.v4 = xxh64_round(s.v4, le64(p+24));
}

merge :: (h: u64, lane: u64) -> u64 #no_aoc {
    return (h ^ xxh64_round(0, lane)) * XXH_PRIME64_1 + XXH_PRIME64_4;
}

// Read little-endian lanes without assuming pointer alignment.
le32 :: (p: *u8) -> u32 {
    return cast(u32) p[0] | (cast(u32) p[1] << 8) | (cast(u32) p[2] << 16) | (cast(u32) p[3] << 24);
}

le64 :: (p: *u8) -> u64 {
    return cast(u64) le32(p) | (cast(u64) le32(p+4) << 32);
}

finish :: (state: *XXH32_state_t, tail: *u8, count: u32) -> u32 #no_aoc {
    h := state.v3 + XXH_PRIME32_5;
    if state.large_len {
        h = xxh32_rotl(state.v1, 1) + xxh32_rotl(state.v2, 7)
          + xxh32_rotl(state.v3, 12) + xxh32_rotl(state.v4, 18);
    }
    h += state.total_len_32;
    p := tail;
    n := count;
    while n >= 4 {
        h = xxh32_rotl(h + le32(p) * XXH_PRIME32_3, 17) * XXH_PRIME32_4;
        n -= 4;
        p += 4;
    }
    while n > 0 {
        h = xxh32_rotl(h + cast(u32) p.* * XXH_PRIME32_5, 11) * XXH_PRIME32_1;
        n -= 1;
        p += 1;
    }
    h = (h ^ (h >> 15)) * XXH_PRIME32_2;
    h = (h ^ (h >> 13)) * XXH_PRIME32_3;
    return h ^ (h >> 16);
}

finish :: (state: *XXH64_state_t, tail: *u8, count: u32) -> u64 #no_aoc {
    h := state.v3 + XXH_PRIME64_5;
    if state.total_len >= 32 {
        h = xxh64_rotl(state.v1, 1) + xxh64_rotl(state.v2, 7)
          + xxh64_rotl(state.v3, 12) + xxh64_rotl(state.v4, 18);
        h = merge(merge(h, state.v1), state.v2);
        h = merge(merge(h, state.v3), state.v4);
    }
    h += state.total_len;
    p := tail;
    n := count;
    while n >= 8 {
        h = xxh64_rotl(h ^ xxh64_round(0, le64(p)), 27) * XXH_PRIME64_1 + XXH_PRIME64_4;
        n -= 8;
        p += 8;
    }
    if n >= 4 {
        h = xxh64_rotl(h ^ (cast(u64) le32(p) * XXH_PRIME64_1), 23) * XXH_PRIME64_2 + XXH_PRIME64_3;
        n -= 4;
        p += 4;
    }
    while n > 0 {
        h = xxh64_rotl(h ^ (cast(u64) p.* * XXH_PRIME64_5), 11) * XXH_PRIME64_1;
        n -= 1;
        p += 1;
    }
    h = (h ^ (h >> 33)) * XXH_PRIME64_2;
    h = (h ^ (h >> 29)) * XXH_PRIME64_3;
    return h ^ (h >> 32);
}
