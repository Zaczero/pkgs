// Hash functions over values and byte sequences. Every function is a pure
// function of its inputs, so equal inputs hash equally at compile time and at
// run time.
//
// get_hash mixes up to 64-bit integers, enums and pointers with Knuth's multiplier and
// hashes strings by content with 64-bit FNV-1a. Arrays fold elements in order;
// other values hash their own bytes. The keyed siphash13 overloads
// provide SipHash-1-3, used by explicitly keyed tables.

#scope_export

FNV_64_OFFSET_BIAS : u64 : 14695981039346656037;

// Use literal seed values: a default naming this file's constants is
// resolved in the caller's scope when the caller is another module's generic
// body, where those names are not visible.

fnv1a_hash :: (val: u64, h: u64 = 14695981039346656037) -> u64 #no_aoc {
    return (h ^ val) * FNV_64_PRIME;
}

fnv1a_hash :: (data: *void, size: int, h: u64 = 14695981039346656037) -> u64 #no_aoc {
    bytes := cast(*u8) data;
    for i: 0..size-1  h = fnv1a_hash(bytes[i], h);
    return h;
}

// 32-bit FNV-1a.
fnv :: (data: *u8, count: int, seed: u32 = 2166136261) -> u32 #no_aoc {
    hash := seed;
    for i: 0..count-1  hash = (hash ^ data[i]) * FNV_32_PRIME;
    return hash;
}

sdbm_hash :: (data: *void, size: int, h: u32 = 0) -> u32 #no_aoc {
    bytes := cast(*u8) data;
    for i: 0..size-1  h = bytes[i] + (h << 6) + (h << 16) - h;
    return h;
}

djb2_hash :: (s: string) -> u32 #no_aoc {
    hash: u32 = 5381;
    for i: 0..s.count-1  hash = (hash * 33) ^ s[i];
    return hash;
}

djb :: (s: string) -> u32 { return djb2_hash(s); }

knuth_hash :: (x: u64) -> u64 #no_aoc {
    return x * KNUTH_GOLDEN_RATIO_64;
}

get_hash :: (s: string, h: u32 = 5381) -> u32 #no_aoc {
    return cast,trunc(u32) fnv1a_hash(s.data, s.count, h);
}

get_hash :: (x: $T, h: u32 = ifx (#run hash_as_word(T)) then 5381 else 2166136261) -> u32 #no_aoc {
    WORD :: #run hash_as_word(T);
    #if WORD {
        word := cast,no_check(u64) x;
        return cast(u32) (knuth_hash(word ^ cast(u64) h) >> 32);
    } else #if type_info(T).type == .ARRAY {
        for x  h = hash_element(it, h);
        return h;
    } else {
        return hash_element(x, h);
    }
}

siphash13 :: (data: *void, count: int, key: [2] u64) -> u64 #no_aoc {
    v0 := key[0] ^ 0x736f6d6570736575;
    v1 := key[1] ^ 0x646f72616e646f6d;
    v2 := key[0] ^ 0x6c7967656e657261;
    v3 := key[1] ^ 0x7465646279746573;

    length: u64 = 0;
    tail: u64 = 0;
    if count > 0 {
        bytes := cast(*u8) data;
        length = cast(u64) count;
        cursor: s64 = 0;
        while cursor + 8 <= count {
            message := siphash13_load_word(bytes + cursor);
            v3 ^= message;
            v0 += v1;
            v1 = v1 <<< 13;
            v1 ^= v0;
            v0 = v0 <<< 32;

            v2 += v3;
            v3 = v3 <<< 16;
            v3 ^= v2;

            v0 += v3;
            v3 = v3 <<< 21;
            v3 ^= v0;

            v2 += v1;
            v1 = v1 <<< 17;
            v1 ^= v2;
            v2 = v2 <<< 32;
            v0 ^= message;
            cursor += 8;
        }

        while cursor < count {
            tail |= cast(u64) bytes[cursor]
                << cast(u64) ((cursor & 7) * 8);
            cursor += 1;
        }
    }

    last_word := tail | ((length & 0xff) << 56);
    v3 ^= last_word;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= last_word;

    v2 ^= 0xff;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    return v0 ^ v1 ^ v2 ^ v3;
}

siphash13 :: (s: string, key: [2] u64) -> u64 #no_aoc {
    return siphash13(cast(*void) s.data, s.count, key);
}

// Match get_hash's byte sequence for arrays while hashing each segment as one
// SipHash message. Strings contribute their contents; other elements contribute
// their in-memory representation.
siphash13 :: (value: $T, key: [2] u64) -> u64 #no_aoc {
    #if type_info(T).type == .ARRAY {
        state := siphash13_state_init(key);
        for value  siphash13_state_update_element(*state, it);
        return siphash13_state_finish(*state);
    } else {
        value_copy := value;
        #if size_of(T) == 8 {
            return siphash13_fast_8(cast(*void) *value_copy, key);
        } else #if size_of(T) == 16 {
            return siphash13_fast_16(cast(*void) *value_copy, key);
        } else {
            return siphash13(cast(*void) *value_copy, size_of(T), key);
        }
    }
}

#scope_file

FNV_64_PRIME       : u64 : 1099511628211;
FNV_32_PRIME       : u32 : 16777619;
KNUTH_GOLDEN_RATIO_64 : u64 : 11400714819323198485;

SipHash13_State :: struct {
    v0: u64;
    v1: u64;
    v2: u64;
    v3: u64;
    total_bytes: u64;
    tail: u64;
    tail_count: s64;
}

SipHash13_Unaligned_U64 :: struct {
    value: u64 #align 1;
}

siphash13_state_init :: (key: [2] u64) -> SipHash13_State #no_aoc {
    return .{
        v0 = key[0] ^ 0x736f6d6570736575,
        v1 = key[1] ^ 0x646f72616e646f6d,
        v2 = key[0] ^ 0x6c7967656e657261,
        v3 = key[1] ^ 0x7465646279746573,
    };
}

siphash13_fast_8 :: (data: *void, key: [2] u64) -> u64 #no_aoc {
    v0 := key[0] ^ 0x736f6d6570736575;
    v1 := key[1] ^ 0x646f72616e646f6d;
    v2 := key[0] ^ 0x6c7967656e657261;
    v3 := key[1] ^ 0x7465646279746573;

    message := siphash13_load_word(cast(*u8) data);
    v3 ^= message;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= message;

    message = 0x0800000000000000;
    v3 ^= message;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= message;

    v2 ^= 0xff;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    return v0 ^ v1 ^ v2 ^ v3;
}

siphash13_fast_16 :: (data: *void, key: [2] u64) -> u64 #no_aoc {
    bytes := cast(*u8) data;
    v0 := key[0] ^ 0x736f6d6570736575;
    v1 := key[1] ^ 0x646f72616e646f6d;
    v2 := key[0] ^ 0x6c7967656e657261;
    v3 := key[1] ^ 0x7465646279746573;

    message := siphash13_load_word(bytes);
    v3 ^= message;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= message;

    message = siphash13_load_word(bytes + 8);
    v3 ^= message;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= message;

    message = 0x1000000000000000;
    v3 ^= message;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    v0 ^= message;

    v2 ^= 0xff;
    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;

    v0 += v1;
    v1 = v1 <<< 13;
    v1 ^= v0;
    v0 = v0 <<< 32;

    v2 += v3;
    v3 = v3 <<< 16;
    v3 ^= v2;

    v0 += v3;
    v3 = v3 <<< 21;
    v3 ^= v0;

    v2 += v1;
    v1 = v1 <<< 17;
    v1 ^= v2;
    v2 = v2 <<< 32;
    return v0 ^ v1 ^ v2 ^ v3;
}

siphash13_load_word :: (bytes: *u8) -> u64 #no_aoc {
    word := cast(*SipHash13_Unaligned_U64) bytes;
    return word.value;
}

siphash13_state_update :: (state: *SipHash13_State,
    data: *void, count: int) #no_aoc {
    if count <= 0  return;

    bytes := cast(*u8) data;
    state.total_bytes += cast(u64) count;
    cursor: s64 = 0;

    while cursor < count && state.tail_count < 8 {
        state.tail |= cast(u64) bytes[cursor]
            << cast(u64) (state.tail_count * 8);
        state.tail_count += 1;
        cursor += 1;
    }
    if state.tail_count == 8 {
        message := state.tail;
        state.v3 ^= message;
        state.v0 += state.v1;
        state.v1 = state.v1 <<< 13;
        state.v1 ^= state.v0;
        state.v0 = state.v0 <<< 32;

        state.v2 += state.v3;
        state.v3 = state.v3 <<< 16;
        state.v3 ^= state.v2;

        state.v0 += state.v3;
        state.v3 = state.v3 <<< 21;
        state.v3 ^= state.v0;

        state.v2 += state.v1;
        state.v1 = state.v1 <<< 17;
        state.v1 ^= state.v2;
        state.v2 = state.v2 <<< 32;
        state.v0 ^= message;
        state.tail = 0;
        state.tail_count = 0;
    }

    while cursor + 8 <= count {
        message := siphash13_load_word(bytes + cursor);
        state.v3 ^= message;
        state.v0 += state.v1;
        state.v1 = state.v1 <<< 13;
        state.v1 ^= state.v0;
        state.v0 = state.v0 <<< 32;

        state.v2 += state.v3;
        state.v3 = state.v3 <<< 16;
        state.v3 ^= state.v2;

        state.v0 += state.v3;
        state.v3 = state.v3 <<< 21;
        state.v3 ^= state.v0;

        state.v2 += state.v1;
        state.v1 = state.v1 <<< 17;
        state.v1 ^= state.v2;
        state.v2 = state.v2 <<< 32;
        state.v0 ^= message;
        cursor += 8;
    }

    while cursor < count {
        state.tail |= cast(u64) bytes[cursor]
            << cast(u64) (state.tail_count * 8);
        state.tail_count += 1;
        cursor += 1;
    }
}

siphash13_state_update_element :: (state: *SipHash13_State,
    s: string) #no_aoc {
    siphash13_state_update(state, cast(*void) s.data, s.count);
}

siphash13_state_update_element :: (state: *SipHash13_State,
    value: $T) #no_aoc {
    value_copy := value;
    siphash13_state_update(state, cast(*void) *value_copy, size_of(T));
}

siphash13_state_finish :: (state: *SipHash13_State) -> u64 #no_aoc {
    last_word := state.tail | ((state.total_bytes & 0xff) << 56);
    state.v3 ^= last_word;
    state.v0 += state.v1;
    state.v1 = state.v1 <<< 13;
    state.v1 ^= state.v0;
    state.v0 = state.v0 <<< 32;

    state.v2 += state.v3;
    state.v3 = state.v3 <<< 16;
    state.v3 ^= state.v2;

    state.v0 += state.v3;
    state.v3 = state.v3 <<< 21;
    state.v3 ^= state.v0;

    state.v2 += state.v1;
    state.v1 = state.v1 <<< 17;
    state.v1 ^= state.v2;
    state.v2 = state.v2 <<< 32;
    state.v0 ^= last_word;

    state.v2 ^= 0xff;
    state.v0 += state.v1;
    state.v1 = state.v1 <<< 13;
    state.v1 ^= state.v0;
    state.v0 = state.v0 <<< 32;

    state.v2 += state.v3;
    state.v3 = state.v3 <<< 16;
    state.v3 ^= state.v2;

    state.v0 += state.v3;
    state.v3 = state.v3 <<< 21;
    state.v3 ^= state.v0;

    state.v2 += state.v1;
    state.v1 = state.v1 <<< 17;
    state.v1 ^= state.v2;
    state.v2 = state.v2 <<< 32;

    state.v0 += state.v1;
    state.v1 = state.v1 <<< 13;
    state.v1 ^= state.v0;
    state.v0 = state.v0 <<< 32;

    state.v2 += state.v3;
    state.v3 = state.v3 <<< 16;
    state.v3 ^= state.v2;

    state.v0 += state.v3;
    state.v3 = state.v3 <<< 21;
    state.v3 ^= state.v0;

    state.v2 += state.v1;
    state.v1 = state.v1 <<< 17;
    state.v1 ^= state.v2;
    state.v2 = state.v2 <<< 32;

    state.v0 += state.v1;
    state.v1 = state.v1 <<< 13;
    state.v1 ^= state.v0;
    state.v0 = state.v0 <<< 32;

    state.v2 += state.v3;
    state.v3 = state.v3 <<< 16;
    state.v3 ^= state.v2;

    state.v0 += state.v3;
    state.v3 = state.v3 <<< 21;
    state.v3 ^= state.v0;

    state.v2 += state.v1;
    state.v1 = state.v1 <<< 17;
    state.v1 ^= state.v2;
    state.v2 = state.v2 <<< 32;
    return state.v0 ^ state.v1 ^ state.v2 ^ state.v3;
}

hash_as_word :: ($T: Type) -> bool {
    tag := type_info(T).type;
    return size_of(T) <= 8 && (tag == .INTEGER || tag == .ENUM || tag == .POINTER);
}

// Array elements are folded through these rather than through get_hash itself,
// and a string is told apart by overload rather than by #if: the current
// compiler binds a generic procedure's call to itself to its own instance, and
// lowers the unselected arm of an #if in an imported generic body. An array of
// arrays therefore hashes each inner array's descriptor, not its elements.
hash_element :: (s: string, h: u32) -> u32 #no_aoc {
    return fnv(s.data, s.count, h);
}

hash_element :: (x: $T, h: u32) -> u32 #no_aoc {
    value := x;
    return fnv(cast(*u8) *value, size_of(T), h);
}
