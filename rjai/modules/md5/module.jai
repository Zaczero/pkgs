#scope_export;

#import "Basic";

MD5_S :: u32.[
    7, 12, 17, 22,  7, 12, 17, 22,  7, 12, 17, 22,  7, 12, 17, 22,
    5,  9, 14, 20,  5,  9, 14, 20,  5,  9, 14, 20,  5,  9, 14, 20,
    4, 11, 16, 23,  4, 11, 16, 23,  4, 11, 16, 23,  4, 11, 16, 23,
    6, 10, 15, 21,  6, 10, 15, 21,  6, 10, 15, 21,  6, 10, 15, 21
];

MD5_K :: u32.[
    cast(u32) 0xd76aa478, cast(u32) 0xe8c7b756, cast(u32) 0x242070db, cast(u32) 0xc1bdceee,
    cast(u32) 0xf57c0faf, cast(u32) 0x4787c62a, cast(u32) 0xa8304613, cast(u32) 0xfd469501,
    cast(u32) 0x698098d8, cast(u32) 0x8b44f7af, cast(u32) 0xffff5bb1, cast(u32) 0x895cd7be,
    cast(u32) 0x6b901122, cast(u32) 0xfd987193, cast(u32) 0xa679438e, cast(u32) 0x49b40821,
    cast(u32) 0xf61e2562, cast(u32) 0xc040b340, cast(u32) 0x265e5a51, cast(u32) 0xe9b6c7aa,
    cast(u32) 0xd62f105d, cast(u32) 0x02441453, cast(u32) 0xd8a1e681, cast(u32) 0xe7d3fbc8,
    cast(u32) 0x21e1cde6, cast(u32) 0xc33707d6, cast(u32) 0xf4d50d87, cast(u32) 0x455a14ed,
    cast(u32) 0xa9e3e905, cast(u32) 0xfcefa3f8, cast(u32) 0x676f02d9, cast(u32) 0x8d2a4c8a,
    cast(u32) 0xfffa3942, cast(u32) 0x8771f681, cast(u32) 0x6d9d6122, cast(u32) 0xfde5380c,
    cast(u32) 0xa4beea44, cast(u32) 0x4bdecfa9, cast(u32) 0xf6bb4b60, cast(u32) 0xbebfbc70,
    cast(u32) 0x289b7ec6, cast(u32) 0xeaa127fa, cast(u32) 0xd4ef3085, cast(u32) 0x04881d05,
    cast(u32) 0xd9d4d039, cast(u32) 0xe6db99e5, cast(u32) 0x1fa27cf8, cast(u32) 0xc4ac5665,
    cast(u32) 0xf4292244, cast(u32) 0x432aff97, cast(u32) 0xab9423a7, cast(u32) 0xfc93a039,
    cast(u32) 0x655b59c3, cast(u32) 0x8f0ccc92, cast(u32) 0xffeff47d, cast(u32) 0x85845dd1,
    cast(u32) 0x6fa87e4f, cast(u32) 0xfe2ce6e0, cast(u32) 0xa3014314, cast(u32) 0x4e0811a1,
    cast(u32) 0xf7537e82, cast(u32) 0xbd3af235, cast(u32) 0x2ad7d2bb, cast(u32) 0xeb86d391
];

// The returned lowercase hex digest owns 32 bytes; free its data with allocator.
// Returns empty on allocation failure. For legacy checksums, not authentication.
md5 :: (input: string) -> string { return md5(input, context.allocator); }

md5 :: (input: string, allocator: Allocator) -> string {
    out := cast(*u8) alloc(32, allocator = allocator);
    if out == null return "";
    digest := md5_raw(input);
    hex :: "0123456789abcdef";
    for byte, i: digest {
        out[2*i] = hex[byte >> 4];
        out[2*i+1] = hex[byte & 15];
    }
    return .{32, out};
}

// Return the binary digest by value, without allocating or modifying the input.
md5_raw :: (input: string) -> [16]u8 #no_aoc {
    state: [4]u32 = .[0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    offset := 0;
    while input.count - offset >= 64 {
        md5_block(state.data, input.data + offset);
        offset += 64;
    }
    tail: [128]u8;
    n := input.count - offset;
    for i: 0..n-1 tail[i] = input[offset+i];
    tail[n] = 0x80;
    size := ifx n < 56 then 64 else 128;
    bits := cast(u64) input.count * 8;
    for i: 0..7 tail[size-8+i] = cast(u8) ((bits >> (i*8)) & 255);
    md5_block(state.data, tail.data);
    if size == 128 md5_block(state.data, tail.data + 64);
    digest: [16]u8;
    for word, j: state {
        for i: 0..3 digest[4*j+i] = cast(u8) ((word >> (8*i)) & 255);
    }
    return digest;
}

#scope_file

md5_block :: (state: *u32, block: *u8) #no_abc #no_aoc {
    words: [16]u32;
    for j: 0..15 {
        index := j * 4;
        words[j] = cast(u32) block[index]
                 | (cast(u32) block[index + 1] << 8)
                 | (cast(u32) block[index + 2] << 16)
                 | (cast(u32) block[index + 3] << 24);
    }

    a := state[0];
    b := state[1];
    c := state[2];
    d := state[3];
    for i: 0..63 {
        f: u32;
        g: int;
        if i < 16 {
            f = (b & c) | ((~b) & d);
            g = i;
        } else if i < 32 {
            f = (d & b) | ((~d) & c);
            g = (5 * i + 1) % 16;
        } else if i < 48 {
            f = b ^ c ^ d;
            g = (3 * i + 5) % 16;
        } else {
            f = c ^ (b | (~d));
            g = (7 * i) % 16;
        }
        f += a + MD5_K[i] + words[g];
        a = d;
        d = c;
        c = b;
        b += (f << MD5_S[i]) | (f >> (32 - MD5_S[i]));
    }
    state[0] += a;
    state[1] += b;
    state[2] += c;
    state[3] += d;
}
