#import "Basic";
#scope_export;

BASE64_ALPHABET    :: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
BASE64URL_ALPHABET :: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

// Standard Base64 is RFC 4648's alphabet with required canonical padding.
// The returned non-empty string owns bytes allocated from `allocator`; callers
// release `result.data` through that same allocator. An empty result is the
// encoder's failure value, so empty input is the only successful empty result.
base64_encode :: (input: string, allocator := context.allocator) -> string {
    return encode_base64(input, BASE64_ALPHABET, true, allocator);
}

// Base64url uses RFC 4648's URL-safe alphabet and never emits padding.
base64url_encode :: (input: string, allocator := context.allocator) -> string {
    return encode_base64(input, BASE64URL_ALPHABET, false, allocator);
}

// Standard decoding requires canonical padding and rejects whitespace.
base64_decode :: (text: string, allocator := context.allocator) -> string, bool {
    return decode_base64(text, STANDARD_INVERSE.data, true, allocator);
}

// Base64url decoding requires the unpadded form and rejects whitespace.
base64url_decode :: (text: string, allocator := context.allocator) -> string, bool {
    return decode_base64(text, URL_INVERSE.data, false, allocator);
}

// `padding` is explicit: true requires canonical `=` padding and false rejects
// it. The alphabet must contain exactly 64 unique bytes; `=` is reserved for
// padding and therefore cannot be an alphabet member.
base64_encode_with_alphabet :: (input: string, alphabet: string, padding: bool, allocator := context.allocator) -> string {
    inverse: [256]u8;
    if !make_inverse(alphabet, inverse.data) return "";
    return encode_base64(input, alphabet, padding, allocator);
}

// Decode only after the shape is known to be safe. If a later character or
// canonical-bit check fails, release the same caller-owned allocation before
// returning the only failure result `(empty, false)`.
base64_decode_with_alphabet :: (text: string, alphabet: string, padding: bool, allocator := context.allocator) -> string, bool {
    inverse: [256]u8;
    if !make_inverse(alphabet, inverse.data) return "", false;
    return decode_base64(text, inverse.data, padding, allocator);
}

#scope_file
// Only caller-supplied alphabets need validation at runtime.
encode_base64 :: (input: string, alphabet: string, padding: bool, allocator: Allocator) -> string {
    if !base64_valid_string(input) || input.count == 0 return "";
    groups := input.count / 3;
    rem := input.count % 3;
    tail := ifx rem == 0 then 0 else ifx padding then 4 else rem + 1;
    if groups > (S64_MAX - tail) / 4 return "";
    size := groups * 4 + tail;
    out := cast(*u8) alloc(size, allocator = allocator);
    if out == null return "";

    i, j: int;
    while input.count-i >= 3 {
        a := input[i]; b := input[i+1]; c := input[i+2];
        out[j] = alphabet[a >> 2];
        out[j+1] = alphabet[((a & 3) << 4) | (b >> 4)];
        out[j+2] = alphabet[((b & 15) << 2) | (c >> 6)];
        out[j+3] = alphabet[c & 63];
        i += 3; j += 4;
    }
    if rem != 0 {
        a := input[i];
        b: u8;
        if rem == 2 b = input[i+1];
        out[j] = alphabet[a >> 2];
        out[j+1] = alphabet[((a & 3) << 4) | (b >> 4)];
        if rem == 2 out[j+2] = alphabet[(b & 15) << 2];
        else if padding out[j+2] = #char "=";
        if padding out[j+3] = #char "=";
    }
    return .{size, out};
}

// Store sextet+1: zero is an invalid byte for both static and custom alphabets.
make_inverse :: (alphabet: string, inverse: *u8) -> bool {
    if alphabet.count != 64 || alphabet.data == null return false;
    for byte, i: alphabet {
        if byte == #char "=" || inverse[byte] != 0 return false;
        inverse[byte] = cast(u8) (i+1);
    }
    return true;
}

inverse_for :: (alphabet: string) -> [256]u8 {
    inverse: [256]u8;
    make_inverse(alphabet, inverse.data);
    return inverse;
}
STANDARD_INVERSE :: #run inverse_for(BASE64_ALPHABET);
URL_INVERSE :: #run inverse_for(BASE64URL_ALPHABET);

decode_base64 :: (text: string, inverse: *u8, padding: bool, allocator: Allocator) -> string, bool {
    if !base64_valid_string(text) return "", false;
    count := text.count;
    if padding {
        if count % 4 != 0 return "", false;
        if count > 0 && text[count-1] == #char "=" {
            count -= 1;
            if text[count-1] == #char "=" count -= 1;
        }
    }
    rem := count % 4;
    if rem == 1 return "", false;
    if count == 0 return "", true;
    size := count / 4 * 3 + (ifx rem == 0 then 0 else rem - 1);
    out := cast(*u8) alloc(size, allocator = allocator);
    if out == null return "", false;
    i, j: int;
    while count-i >= 4 {
        a := inverse[text[i]]; b := inverse[text[i+1]];
        c := inverse[text[i+2]]; d := inverse[text[i+3]];
        if a == 0 || b == 0 || c == 0 || d == 0 { free(out, allocator = allocator); return "", false; }
        a -= 1; b -= 1; c -= 1; d -= 1;
        out[j] = (a << 2) | (b >> 4);
        out[j+1] = (b << 4) | (c >> 2);
        out[j+2] = (c << 6) | d;
        i += 4; j += 3;
    }
    if rem != 0 {
        a := inverse[text[i]]; b := inverse[text[i+1]];
        if a == 0 || b == 0 { free(out, allocator = allocator); return "", false; }
        a -= 1; b -= 1;
        out[j] = (a << 2) | (b >> 4);
        if rem == 3 {
            c := inverse[text[i+2]];
            if c == 0 || ((c-1) & 3) != 0 { free(out, allocator = allocator); return "", false; }
            out[j+1] = (b << 4) | ((c-1) >> 2);
        } else if (b & 15) != 0 { free(out, allocator = allocator); return "", false; }
    }
    return .{size, out}, true;
}

base64_valid_string :: (value: string) -> bool {
    return value.count >= 0 && (value.count == 0 || value.data != null);
}
