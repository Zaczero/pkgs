#import "Basic";
M :: #import "md5"; C :: #import "Crc"; B :: #import "Base64"; X :: #import "xxHash";

// v0.8.3 xsum_sanity_check vectors, including seeds and unaligned data.
xx_vectors :: () -> s32 #no_aoc {
    buffer: [224] u8;
    p := buffer.data + 1;
    v: u64 = 2654435761;
    for i: 0..221 {
        p[i] = cast(u8) (v >> 56);
        v *= 11400714785074694797;
    }
    Lens32 :: u32.[0,0,1,1,14,14,222,222];
    Gold32 :: u32.[0x02cc5d05,0x36b78ae7,0xcf65b03e,0xb4545aa4,0x1208e7e2,0x6af1d1fe,0x5bd11dbd,0x58803c5f];
    Lens64 :: u32.[0,0,1,1,4,14,14,222,222];
    Seed64 :: u64.[0,2654435761,0,2654435761,0,0,2654435761,0,2654435761];
    Gold64 :: u64.[0xef46db3751d8e999,0xac75fda2929b17ef,0xe934a84adb052768,0x5014607643a9b4c3,0x9136a0dca57457ee,0x8282dcc4994e35c8,0xc3bd6bf63deb6df0,0xb641ae8cb691c174,0x20cb8ab7ae10c14a];
    for n,i: Lens32 {
        seed := cast(u32) Seed64[ifx i < 4 then i else i+1];
        if X.XXH32(p, n, seed) != Gold32[i] return 1;
    }
    for n,i: Lens64 if X.XXH64(p, n, Seed64[i]) != Gold64[i] return 2;
    // Force wrap at the stripe transition without reading 4 GiB in a test.
    state: X.XXH32_state_t;
    X.XXH32_reset(*state, 0); X.XXH32_update(*state, p, 15);
    state.total_len_32 = 0xffffffff;
    X.XXH32_update(*state, p+15, 1);
    if state.large_len != 1 || state.total_len_32 != 0 return 3;
    return xx_stream();
}

// Prefix digests from libxxhash 0.8.4. Digesting a buffered tail must not
// consume it: the next update completes that stripe and starts another.
xx_stream :: () -> s32 {
    text := "One short prefix, then two full stripes and a final partial word for the streaming reader.";
    seed32 :: cast(u32) 0xd37f1219;
    seed64 :: cast(u64) 0xa544f5be723f1012;
    ends :: u32.[15,16,31,32,33,90];
    expected32 :: u32.[0xe2758005,0xa4117cb7,0xfcf26e93,0x9923de8a,0x16020bb3,0x4786e6af];
    expected64 :: u64.[0x569e56d0601d57fb,0x44d2aa3186ac77c9,0xbddfece05f68c9ac,
                        0x5ad6f98106e91d20,0x8ae8194e114a3c49,0xf2290eea1eb6cf9b];
    a: X.XXH32_state_t;
    b: X.XXH64_state_t;
    X.XXH32_reset(*a, seed32);
    X.XXH64_reset(*b, seed64);
    start: u32;
    for stop,i: ends {
        X.XXH32_update(*a, text.data + start, stop - start);
        X.XXH64_update(*b, text.data + start, stop - start);
        if X.XXH32_digest(*a) != expected32[i] || X.XXH32(text.data, stop, seed32) != expected32[i] return 19;
        if X.XXH64_digest(*b) != expected64[i] || X.XXH64(text.data, stop, seed64) != expected64[i] return 20;
        start = stop;
    }
    X.XXH32_reset(*a, 0);
    X.XXH64_reset(*b, 0);
    if X.XXH32_digest(*a) != 0x02cc5d05 || X.XXH64_digest(*b) != 0xef46db3751d8e999 return 21;
    return 0;
}

vectors :: () -> s32 {
    if C.crc32("123456789") != 0xcbf43926 || C.crc32("456789", C.crc32("123")) != 0xcbf43926 return 4;
    inputs :: string.["", "a", "abc", "message digest", "abcdefghijklmnopqrstuvwxyz",
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789", "12345678901234567890123456789012345678901234567890123456789012345678901234567890"];
    expected :: string.["d41d8cd98f00b204e9800998ecf8427e", "0cc175b9c0f1b6a831c399e269772661", "900150983cd24fb0d6963f7d28e17f72",
        "f96b697d7cb7938d525a2f31aaf161d0", "c3fcd3d76192e4007dfb496cca67e13b", "d174ab98d277d9f5a5611c2c9f419d9f", "57edf4a22be3c955ac49da2e2107b67a"];
    for val,i: inputs { h := M.md5(val); if h != expected[i] return 5; free(h); }
    lengths :: int.[55,56,64];
    edges :: string.["ef1772b6dff9a122358552954ad0df65", "3b0c8ac703f828b04c6c197006d17218", "014842d480b571495a4a0363793f7367"];
    bytes: [64]u8; for i: 0..63 bytes[i] = 97;
    for n,i: lengths { h := M.md5(.{n,bytes.data}); if h != edges[i] return 6; free(h); }
    for string.["Zh==", "Zm9=", "abc", "A===", "a=bc", "Z g=", "----", "===="] {
        _, ok := B.base64_decode(it); if ok return 7;
    }
    for string.["Zh", "Zm9", "++//", "Zg==", "Z"] { _, ok := B.base64url_decode(it); if ok return 8; }
    decoded, ok := B.base64_decode("Zm9vYmFy"); if !ok || decoded != "foobar" return 9; free(decoded);
    url, uok := B.base64url_decode("-___"); if !uok || url.count != 3 || url[0] != 251 || url[1] != 255 || url[2] != 255 return 10; free(url);
    // Reversed alphabet encodes a zero sextet as '/'. Duplicate alphabet member is invalid.
    Reverse :: "/+9876543210zyxwvutsrqponmlkjihgfedcbaZYXWVUTSRQPONMLKJIHGFEDCBA";
    Duplicate :: "AACDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    custom, cok := B.base64_decode_with_alphabet("//==", Reverse, true);
    if !cok || custom.count != 1 || custom[0] != 0 return 11; free(custom);
    _, cok = B.base64_decode_with_alphabet("", Duplicate, true); if cok return 12;
    encoded := B.base64_encode("fooba"); if encoded != "Zm9vYmE=" return 15; free(encoded);
    raw := u8.[251,255,255,251];
    short := B.base64url_encode(.{4,raw.data}); if short != "-___-w" return 16; free(short);
    reversed := B.base64_encode_with_alphabet("f", Reverse, false);
    if reversed != "mf" return 17; free(reversed);
    if B.base64_encode_with_alphabet("a", Duplicate, true) != "" return 18;
    return xx_vectors();
}

parent: Allocator;
allocated, released, resized, bytes_requested: int;
watch :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .ALLOCATE { allocated += 1; bytes_requested += size; }
    if mode == .RESIZE resized += 1;
    if mode == .FREE released += 1;
    return parent.proc(mode, size, old_size, old, parent.data);
}
CHECK :: #run vectors();
#assert CHECK == 0;
main :: () -> s32 {
    code := vectors(); if code != 0 return code;
    count :: 16*1024*1024;
    input := cast(*u8) alloc(count); defer free(input);
    memset(input, 0, count);
    parent = context.allocator; c := context; c.allocator = .{watch,null};
    push_context c {
        a := M.md5(.{count,input}); b := M.md5("abc");
        if a.data == b.data || a != "2c7ab85a893283e98c931e9511add182" || b != "900150983cd24fb0d6963f7d28e17f72" return 13;
        free(a); free(b);
    }
    if allocated != 2 || released != 2 || resized != 0 || bytes_requested != 64 return 14;
    return 0;
}
