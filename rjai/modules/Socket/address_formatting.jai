#scope_file

// These helpers produce one deterministic numeric representation
// without depending on a host resolver or the caller's print style.
Address_Text :: struct {
    bytes: [58] u8;
    count: s64;
}

HEX_DIGITS :: "0123456789abcdef";

append_byte :: (text: *Address_Text, byte: u8) {
    text.bytes[text.count] = byte;
    text.count += 1;
}

append_bytes :: (text: *Address_Text, bytes: string) {
    for bytes append_byte(text, it);
}

append_decimal :: (text: *Address_Text, value: u32) {
    if value == 0 {
        append_byte(text, #char "0");
        return;
    }

    digits: [10] u8;
    digit_count: s64 = 0;
    remaining := value;
    while remaining > 0 {
        digit := cast(u8) ((remaining % 10) + cast(u32) #char "0");
        digits[digit_count] = digit;
        digit_count += 1;
        remaining /= 10;
    }

    while digit_count > 0 {
        digit_count -= 1;
        append_byte(text, digits[digit_count]);
    }
}

append_hex_group :: (text: *Address_Text, value: u16) {
    digit_count: s32 = 0;
    shift: s32 = 12;
    while shift >= 0 {
        digit := cast(s32) ((value >> shift) & 0xf);
        if digit_count > 0 || digit != 0 {
            append_byte(text, HEX_DIGITS[digit]);
            digit_count += 1;
        }
        shift -= 4;
    }
    if digit_count == 0 append_byte(text, #char "0");
}

append_ipv4_address :: (text: *Address_Text, bytes: *u8) {
    for 0..3 {
        if it > 0 append_byte(text, #char ".");
        append_decimal(text, cast(u32) bytes[it]);
    }
}

append_ipv6_address :: (text: *Address_Text, bytes: *u8) {
    groups: [8] u16;
    for 0..7 {
        high := cast(u32) bytes[it * 2];
        low := cast(u32) bytes[it * 2 + 1];
        groups[it] = cast(u16) ((high << 8) | low);
    }

    // Follow Linux inet_ntop's mixed form for mapped and
    // IPv4-compatible addresses while retaining RFC 5952 compression.
    mapped := true;
    for 0..4 if groups[it] != 0 mapped = false;
    if mapped && groups[5] == 0xffff {
        append_bytes(text, "::ffff:");
        append_ipv4_address(text, bytes + 12);
        return;
    }

    compatible := true;
    for 0..5 if groups[it] != 0 compatible = false;
    if compatible && groups[6] != 0 {
        append_bytes(text, "::");
        append_ipv4_address(text, bytes + 12);
        return;
    }

    best_start: s64 = -1;
    best_length: s64 = 0;
    run_start: s64 = -1;
    run_length: s64 = 0;
    for i: 0..7 {
        if groups[i] == 0 {
            if run_length == 0 run_start = i;
            run_length += 1;
        } else {
            if run_length > best_length {
                best_start = run_start;
                best_length = run_length;
            }
            run_length = 0;
        }
    }
    if run_length > best_length {
        best_start = run_start;
        best_length = run_length;
    }
    if best_length < 2 best_start = -1;

    index: s64 = 0;
    while index < 8 {
        if index == best_start {
            append_byte(text, #char ":");
            append_byte(text, #char ":");
            index += best_length;
        } else {
            if index > 0 && index != best_start + best_length {
                append_byte(text, #char ":");
            }
            append_hex_group(text, groups[index]);
            index += 1;
        }
    }
}

finish_address_text :: (text: *Address_Text) -> string {
    source: string;
    source.data = text.bytes.data;
    source.count = text.count;
    return copy_string(source);
}

copy_sockaddr_in :: (source: *u8) -> sockaddr_in {
    result: sockaddr_in;
    destination := cast(*u8) *result;
    for 0..SOCKADDR_IN_SIZE-1 destination[it] = source[it];
    return result;
}

copy_sockaddr_in6 :: (source: *u8) -> sockaddr_in6 {
    result: sockaddr_in6;
    destination := cast(*u8) *result;
    for 0..SOCKADDR_IN6_SIZE-1 destination[it] = source[it];
    return result;
}

network_port :: (port: *u16) -> u32 {
    bytes := cast(*u8) port;
    return (cast(u32) bytes[0] << 8) | cast(u32) bytes[1];
}

#scope_export

// Addresses and ports are read from network-order bytes; scope is
// a host-order number. IPv4 uses dotted decimal. IPv6 uses lowercase,
// zero-suppressed groups and compresses the longest zero run (first on ties),
// with Linux-compatible and mapped addresses in dotted mixed notation.
// Address records omit endpoint data; socket-address records always include
// their decimal port, including zero, and IPv6 endpoints use brackets with
// an optional numeric %scope suffix. Concrete records select by type; erased
// sockaddr records select by family. Null pointers and unsupported families
// return an empty string. Successful results are caller-owned strings from
// the effective Context allocator; allocation failure also returns empty.
to_string :: (address: in_addr) -> string {
    text: Address_Text;
    append_ipv4_address(*text, cast(*u8) *address);
    return finish_address_text(*text);
}

to_string :: (address: *in_addr) -> string {
    if address == null return .{};
    return to_string(address.*);
}

to_string :: (address: in6_addr) -> string {
    text: Address_Text;
    append_ipv6_address(*text, cast(*u8) *address);
    return finish_address_text(*text);
}

to_string :: (address: *in6_addr) -> string {
    if address == null return .{};
    return to_string(address.*);
}

to_string :: (address: sockaddr_in) -> string {
    text: Address_Text;
    append_ipv4_address(*text, cast(*u8) *address.sin_addr);
    append_byte(*text, #char ":");
    append_decimal(*text, network_port(*address.sin_port));
    return finish_address_text(*text);
}

to_string :: (address: *sockaddr_in) -> string {
    if address == null return .{};
    return to_string(address.*);
}

to_string :: (address: sockaddr_in6) -> string {
    text: Address_Text;
    append_byte(*text, #char "[");
    append_ipv6_address(*text, cast(*u8) *address.sin6_addr);
    if address.sin6_scope_id != 0 {
        append_byte(*text, #char "%");
        append_decimal(*text, address.sin6_scope_id);
    }
    append_bytes(*text, "]:");
    append_decimal(*text, network_port(*address.sin6_port));
    return finish_address_text(*text);
}

to_string :: (address: *sockaddr_in6) -> string {
    if address == null return .{};
    return to_string(address.*);
}

to_string :: (address: sockaddr_storage) -> string {
    return to_string(cast(*sockaddr_storage) *address);
}

to_string :: (address: *sockaddr_storage) -> string {
    return to_string(cast(*sockaddr) address, size_of(sockaddr_storage));
}

to_string :: (address: sockaddr) -> string {
    return to_string(*address, size_of(sockaddr));
}

// Pass the length actually returned by the kernel for an erased address.
// Both the 16-bit family and Darwin’s length/family pair require two bytes.
// A bare sockaddr pointer establishes only sizeof(sockaddr) accessible bytes.
to_string :: (address: *sockaddr, extent: socklen_t = size_of(sockaddr)) -> string {
    if !address || extent < 2 return .{};
    if address.sa_family == AF_INET && extent >= SOCKADDR_IN_SIZE {
        return to_string(copy_sockaddr_in(cast(*u8) address));
    }
    if address.sa_family == AF_INET6 && extent >= SOCKADDR_IN6_SIZE {
        return to_string(copy_sockaddr_in6(cast(*u8) address));
    }
    return .{};
}
