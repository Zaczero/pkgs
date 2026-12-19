// Portable Meow Hash 0.5/calico (Molly Rocket). Non-cryptographic: not a MAC.
// A digest is two little-endian 64-bit words. Copy the state to fork a stream.
#scope_export;

meow_u128 :: [2]u64;
meow_state :: struct {
    lanes: [8]meow_u128;
    total: u64;
    tail: [256]u8;
}

// The first 256 hexadecimal digits of pi, starting at its integer part.
MeowDefaultSeed :: u8.[
    0x32, 0x43, 0xF6, 0xA8, 0x88, 0x5A, 0x30, 0x8D, 0x31, 0x31, 0x98, 0xA2, 0xE0, 0x37, 0x07, 0x34,
    0x4A, 0x40, 0x93, 0x82, 0x22, 0x99, 0xF3, 0x1D, 0x00, 0x82, 0xEF, 0xA9, 0x8E, 0xC4, 0xE6, 0xC8,
    0x94, 0x52, 0x82, 0x1E, 0x63, 0x8D, 0x01, 0x37, 0x7B, 0xE5, 0x46, 0x6C, 0xF3, 0x4E, 0x90, 0xC6,
    0xCC, 0x0A, 0xC2, 0x9B, 0x7C, 0x97, 0xC5, 0x0D, 0xD3, 0xF8, 0x4D, 0x5B, 0x5B, 0x54, 0x70, 0x91,
    0x79, 0x21, 0x6D, 0x5D, 0x98, 0x97, 0x9F, 0xB1, 0xBD, 0x13, 0x10, 0xBA, 0x69, 0x8D, 0xFB, 0x5A,
    0xC2, 0xFF, 0xD7, 0x2D, 0xBD, 0x01, 0xAD, 0xFB, 0x7B, 0x8E, 0x1A, 0xFE, 0xD6, 0xA2, 0x67, 0xE9,
    0x6B, 0xA7, 0xC9, 0x04, 0x5F, 0x12, 0xC7, 0xF9, 0x92, 0x4A, 0x19, 0x94, 0x7B, 0x39, 0x16, 0xCF,
    0x70, 0x80, 0x1F, 0x2E, 0x28, 0x58, 0xEF, 0xC1, 0x66, 0x36, 0x92, 0x0D, 0x87, 0x15, 0x74, 0xE6
];

// Begin starts a new stream; the caller need not initialize the old state.
MeowBegin :: (s: *meow_state, seed: [128]u8) {
    s.total = 0;
    for i: 0..7 s.lanes[i] = load_lane(seed.data + i * 16);
}

// Borrow count readable bytes for this call only. A null source is valid for zero bytes.
MeowAbsorb :: (s: *meow_state, count: u64, source: *void) #no_aoc {
    p := cast(*u8) source;
    left := count;
    used := cast(int) (s.total & 255);
    s.total += count;
    if used != 0 {
        take := cast(u64) (256 - used);
        if left < take take = left;
        for i: 0..cast(int) take - 1 s.tail[used + i] = p[i];
        if used + cast(int) take != 256 return;
        block(s, s.tail.data);
        p += take;
        left -= take;
    }
    while left >= 256 {
        block(s, p);
        p += 256;
        left -= 256;
    }
    for i: 0..cast(int) left - 1 s.tail[i] = p[i];
}

// A signed slice length is also accepted. It must be nonnegative. Keeping the
// u64 overload concrete gives an inferred cast (xx count) a destination type.
MeowAbsorb :: (s: *meow_state, count: $T, source: *void) {
    #assert T == s64;
    MeowAbsorb(s, cast(u64) count, source);
}

// End takes a snapshot. Repeated reads and subsequent absorbs remain valid.
MeowEnd :: (s: *meow_state) -> meow_u128 {
    a := s.lanes;
    used := cast(int) (s.total & 255);
    residual: [32]u8;
    whole := used / 32;
    for i: 0..(used & 31) - 1 residual[i] = s.tail[whole * 32 + i];
    first := load_lane(residual.data);
    second := load_lane(residual.data + 16);
    mix_suffix(*a, 0, first, second);
    zero: meow_u128;
    mix_suffix(*a, 1, zero, u64.[s.total, 0]);
    for i: 0..whole - 1 mix_bytes(*a, (i + 2) & 7, s.tail.data + 32 * i);
    for step: 0..11 {
        i := step & 7;
        b := (i + 1) & 7; c := (i + 2) & 7;
        d := (i + 4) & 7; e := (i + 5) & 7; f := (i + 6) & 7;
        a[i] = aes_dec(a[i], a[d]);
        a[b] = add_lane(a[b], a[e]);
        a[d] = aes_dec(xor_lane(a[d], a[f]), a[b]);
        a[e] = add_lane(a[e], a[f]);
        a[b] = xor_lane(a[b], a[c]);
    }
    return add_lane(xor_lane(add_lane(a[0], a[2]), add_lane(a[1], a[3])),
                    xor_lane(add_lane(a[4], a[6]), add_lane(a[5], a[7])));
}

MeowHash :: (seed: [128]u8, count: u64, source: *void) -> meow_u128 {
    s: meow_state;
    MeowBegin(*s, seed);
    MeowAbsorb(*s, count, source);
    return MeowEnd(*s);
}

// Destination form: supply a writable two-word digest. A fixed meow_u128
// converts to a borrowed view; no pointer-to-register or assembly is needed.
MeowHash :: (seed: [128]u8, count: u64, source: *void, dest: []u64) {
    h := MeowHash(seed, count, source);
    dest[0] = h[0]; dest[1] = h[1];
}
MeowEnd :: (s: *meow_state, dest: []u64) {
    h := MeowEnd(s);
    dest[0] = h[0]; dest[1] = h[1];
}

// Read the entire digest as a little-endian integer.
MeowU128From :: (hash: meow_u128) -> u128 {
    return cast(u128) hash[0] | (cast(u128) hash[1] << 64);
}

// Extract little-endian words in digest order. Index must be 0..1 or 0..3.
MeowU64From :: (hash: meow_u128, index: int) -> u64 {
    return hash[index];
}
MeowU32From :: (hash: meow_u128, index: int) -> u32 {
    return cast(u32) ((MeowU64From(hash, index >> 1) >> ((index & 1) * 32)) & 0xffffffff);
}
MeowHashesAreEqual :: (a: meow_u128, b: meow_u128) -> bool {
    return a[0] == b[0] && a[1] == b[1];
}

#if CPU == .X64 {
    // A caller's #asm vec holds the same two words as meow_u128. Only the
    // transfer needs assembly; snapshot and indexing stay portable.
    MeowEnd :: (s: *meow_state, dest: __reg) #expand {
        digest := MeowEnd(s);
        #asm { movdqu.x dest, digest; }
    }
    MeowU64From :: (hash: __reg, index: int) -> u64 #expand {
        digest: meow_u128 = ---;
        #asm { movdqu.x digest, hash; }
        return MeowU64From(digest, index);
    }
}

#scope_file;

load_word :: (p: *u8) -> u64 {
    result: u64;
    for i: 0..7 result |= cast(u64) p[i] << (8 * i);
    return result;
}
load_lane :: (p: *u8) -> meow_u128 { return u64.[load_word(p), load_word(p + 8)]; }
add_lane :: (a: meow_u128, b: meow_u128) -> meow_u128 #no_aoc {
    return u64.[a[0] + b[0], a[1] + b[1]];
}
xor_lane :: (a: meow_u128, b: meow_u128) -> meow_u128 {
    return u64.[a[0] ^ b[0], a[1] ^ b[1]];
}

// td[x] combines AES inverse substitution with the first column of the inverse
// MixColumns matrix (0e,09,0d,0b). Rotations supply the other three columns.
// All table indices are masked bytes, including after inverse ShiftRows.
aes_column :: (a: u32, b: u32, c: u32, d: u32) -> u32 #no_abc {
    x := td[(b >> 8) & 255];
    y := td[(c >> 16) & 255];
    z := td[d >> 24];
    return td[a & 255] ^ ((x << 8) | (x >> 24)) ^ ((y << 16) | (y >> 16)) ^ ((z << 24) | (z >> 8));
}
aes_dec :: (v: meow_u128, key: meow_u128) -> meow_u128 {
    a := cast(u32) (v[0] & 0xffffffff); b := cast(u32) (v[0] >> 32);
    c := cast(u32) (v[1] & 0xffffffff); d := cast(u32) (v[1] >> 32);
    lo := cast(u64) aes_column(a, d, c, b) | (cast(u64) aes_column(b, a, d, c) << 32);
    hi := cast(u64) aes_column(c, b, a, d) | (cast(u64) aes_column(d, c, b, a) << 32);
    return u64.[lo ^ key[0], hi ^ key[1]];
}

// Each mix starts at one of eight lanes and rotates the same update pattern.
mix :: (lanes: *[8]meow_u128, i: int, x: meow_u128, y: meow_u128, z: meow_u128, w: meow_u128) #no_abc {
    a := lanes.data;
    b := (i + 4) & 7; c := (i + 6) & 7; d := (i + 1) & 7; e := (i + 2) & 7;
    a[i] = aes_dec(a[i], a[b]);
    a[b] = aes_dec(xor_lane(a[b], y), a[d]);
    a[c] = add_lane(a[c], x);
    a[e] = add_lane(a[e], z);
    a[d] = xor_lane(a[d], w);
}
mix_bytes :: (a: *[8]meow_u128, i: int, p: *u8) {
    mix(a, i, load_lane(p + 15), load_lane(p), load_lane(p + 1), load_lane(p + 16));
}
// Suffix rounds form the two sliding windows over second || first, not first || second.
mix_suffix :: (a: *[8]meow_u128, i: int, first: meow_u128, second: meow_u128) {
    at15 := u64.[(second[1] >> 56) | (first[0] << 8), (first[0] >> 56) | (first[1] << 8)];
    at1 := u64.[(second[0] >> 8) | (second[1] << 56), (second[1] >> 8) | (first[0] << 56)];
    mix(a, i, at15, first, at1, second);
}
block :: (s: *meow_state, p: *u8) {
    for i: 0..7 mix_bytes(*s.lanes, i, p + 32 * i);
}

td :: u32.[
    0x50a7f451, 0x5365417e, 0xc3a4171a, 0x965e273a, 0xcb6bab3b, 0xf1459d1f, 0xab58faac, 0x9303e34b,
    0x55fa3020, 0xf66d76ad, 0x9176cc88, 0x254c02f5, 0xfcd7e54f, 0xd7cb2ac5, 0x80443526, 0x8fa362b5,
    0x495ab1de, 0x671bba25, 0x980eea45, 0xe1c0fe5d, 0x02752fc3, 0x12f04c81, 0xa397468d, 0xc6f9d36b,
    0xe75f8f03, 0x959c9215, 0xeb7a6dbf, 0xda595295, 0x2d83bed4, 0xd3217458, 0x2969e049, 0x44c8c98e,
    0x6a89c275, 0x78798ef4, 0x6b3e5899, 0xdd71b927, 0xb64fe1be, 0x17ad88f0, 0x66ac20c9, 0xb43ace7d,
    0x184adf63, 0x82311ae5, 0x60335197, 0x457f5362, 0xe07764b1, 0x84ae6bbb, 0x1ca081fe, 0x942b08f9,
    0x58684870, 0x19fd458f, 0x876cde94, 0xb7f87b52, 0x23d373ab, 0xe2024b72, 0x578f1fe3, 0x2aab5566,
    0x0728ebb2, 0x03c2b52f, 0x9a7bc586, 0xa50837d3, 0xf2872830, 0xb2a5bf23, 0xba6a0302, 0x5c8216ed,
    0x2b1ccf8a, 0x92b479a7, 0xf0f207f3, 0xa1e2694e, 0xcdf4da65, 0xd5be0506, 0x1f6234d1, 0x8afea6c4,
    0x9d532e34, 0xa055f3a2, 0x32e18a05, 0x75ebf6a4, 0x39ec830b, 0xaaef6040, 0x069f715e, 0x51106ebd,
    0xf98a213e, 0x3d06dd96, 0xae053edd, 0x46bde64d, 0xb58d5491, 0x055dc471, 0x6fd40604, 0xff155060,
    0x24fb9819, 0x97e9bdd6, 0xcc434089, 0x779ed967, 0xbd42e8b0, 0x888b8907, 0x385b19e7, 0xdbeec879,
    0x470a7ca1, 0xe90f427c, 0xc91e84f8, 0x00000000, 0x83868009, 0x48ed2b32, 0xac70111e, 0x4e725a6c,
    0xfbff0efd, 0x5638850f, 0x1ed5ae3d, 0x27392d36, 0x64d90f0a, 0x21a65c68, 0xd1545b9b, 0x3a2e3624,
    0xb1670a0c, 0x0fe75793, 0xd296eeb4, 0x9e919b1b, 0x4fc5c080, 0xa220dc61, 0x694b775a, 0x161a121c,
    0x0aba93e2, 0xe52aa0c0, 0x43e0223c, 0x1d171b12, 0x0b0d090e, 0xadc78bf2, 0xb9a8b62d, 0xc8a91e14,
    0x8519f157, 0x4c0775af, 0xbbdd99ee, 0xfd607fa3, 0x9f2601f7, 0xbcf5725c, 0xc53b6644, 0x347efb5b,
    0x7629438b, 0xdcc623cb, 0x68fcedb6, 0x63f1e4b8, 0xcadc31d7, 0x10856342, 0x40229713, 0x2011c684,
    0x7d244a85, 0xf83dbbd2, 0x1132f9ae, 0x6da129c7, 0x4b2f9e1d, 0xf330b2dc, 0xec52860d, 0xd0e3c177,
    0x6c16b32b, 0x99b970a9, 0xfa489411, 0x2264e947, 0xc48cfca8, 0x1a3ff0a0, 0xd82c7d56, 0xef903322,
    0xc74e4987, 0xc1d138d9, 0xfea2ca8c, 0x360bd498, 0xcf81f5a6, 0x28de7aa5, 0x268eb7da, 0xa4bfad3f,
    0xe49d3a2c, 0x0d927850, 0x9bcc5f6a, 0x62467e54, 0xc2138df6, 0xe8b8d890, 0x5ef7392e, 0xf5afc382,
    0xbe805d9f, 0x7c93d069, 0xa92dd56f, 0xb31225cf, 0x3b99acc8, 0xa77d1810, 0x6e639ce8, 0x7bbb3bdb,
    0x097826cd, 0xf418596e, 0x01b79aec, 0xa89a4f83, 0x656e95e6, 0x7ee6ffaa, 0x08cfbc21, 0xe6e815ef,
    0xd99be7ba, 0xce366f4a, 0xd4099fea, 0xd67cb029, 0xafb2a431, 0x31233f2a, 0x3094a5c6, 0xc066a235,
    0x37bc4e74, 0xa6ca82fc, 0xb0d090e0, 0x15d8a733, 0x4a9804f1, 0xf7daec41, 0x0e50cd7f, 0x2ff69117,
    0x8dd64d76, 0x4db0ef43, 0x544daacc, 0xdf0496e4, 0xe3b5d19e, 0x1b886a4c, 0xb81f2cc1, 0x7f516546,
    0x04ea5e9d, 0x5d358c01, 0x737487fa, 0x2e410bfb, 0x5a1d67b3, 0x52d2db92, 0x335610e9, 0x1347d66d,
    0x8c61d79a, 0x7a0ca137, 0x8e14f859, 0x893c13eb, 0xee27a9ce, 0x35c961b7, 0xede51ce1, 0x3cb1477a,
    0x59dfd29c, 0x3f73f255, 0x79ce1418, 0xbf37c773, 0xeacdf753, 0x5baafd5f, 0x146f3ddf, 0x86db4478,
    0x81f3afca, 0x3ec468b9, 0x2c342438, 0x5f40a3c2, 0x72c31d16, 0x0c25e2bc, 0x8b493c28, 0x41950dff,
    0x7101a839, 0xdeb30c08, 0x9ce4b4d8, 0x90c15664, 0x6184cb7b, 0x70b632d5, 0x745c6c48, 0x4257b8d0
];
