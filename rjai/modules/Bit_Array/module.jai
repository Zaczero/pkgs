#scope_file;
Bit_Ops :: #import "Bit_Operations";
#scope_export;

#import "Basic";

// `count` is in bits. Supply `slots` directly to borrow packed storage, or
// use init_bit_array to own it. Only an owner may resize or release storage.
// A shallow copy shares the bits and does not create another owner.
Bit_Array :: struct {
    slots: []s64;
    count: int;
    generation: int;
    allocator: Allocator;
    allocation: *s64; // Never infer ownership from a caller-supplied slots pointer.
}

BIT_ARRAY_MAX_INT :: 9223372036854775807;

bit_array_word_count_for_bits :: (bit_count: int) -> int, bool {
    if bit_count < 0 || bit_count > BIT_ARRAY_MAX_INT - 63 return 0, false;
    words := (bit_count + 63) / 64;
    if words > BIT_ARRAY_MAX_INT / size_of(u64) return 0, false;
    return words, true;
}

#scope_file;
// A caller may provide a larger view than the logical bit span. Never walk
// surplus slots, and reject short, null or malformed views before any access.
logical_slot_count :: (bits: *Bit_Array) -> int {
    if !bits return -1;
    n, valid := bit_array_word_count_for_bits(bits.count);
    if !valid || n > bits.slots.count return -1;
    if !bits.slots.data && (bits.slots.count != 0 || !bits.allocator.proc) return -1;
    return n;
}

owns_slots :: (bits: *Bit_Array) -> bool {
    if !bits || !bits.allocator.proc || bits.slots.data != bits.allocation return false;
    return bits.allocation || (bits.slots.count == 0 && bits.count == 0);
}

#scope_export;
bit_array_is_live :: (bits: *Bit_Array) -> bool {
    return logical_slot_count(bits) >= 0;
}

bit_array_generation :: (bits: *Bit_Array) -> int {
    if !bit_array_is_live(bits) return -1;
    return bits.generation;
}

bit_array_last_word_mask :: (bit_count: int) -> s64 {
    remainder := bit_count % 64;
    if remainder == 0 return -1;
    return cast(s64)((cast(u64)1 << remainder) - 1);
}

bit_array_mask_unused_bits :: (bits: *Bit_Array) -> bool {
    n := logical_slot_count(bits);
    if n < 0 return false;
    if n > 0 bits.slots[n-1] &= bit_array_last_word_mask(bits.count);
    return true;
}

init_bit_array :: (bits: *Bit_Array, bit_count: int, allocator := context.allocator) -> bool {
    if !bits return false;
    if !owns_slots(bits) && (bits.allocation || bits.slots.data || bits.slots.count || bits.count) return false;
    n, valid := bit_array_word_count_for_bits(bit_count);
    if !valid return false;
    owner := ifx allocator.proc then allocator else context.allocator;
    slots := NewArray(n, s64, allocator = owner);
    if slots.count != n return false;
    if bits.allocation free(bits.allocation, allocator = bits.allocator);
    bits.slots = slots;
    bits.allocation = slots.data;
    bits.count = bit_count;
    bits.allocator = owner;
    bits.generation += 1;
    return true;
}

deinit :: (bits: *Bit_Array) -> bool {
    if !owns_slots(bits) return false;
    if bits.allocation free(bits.allocation, allocator = bits.allocator);
    bits.slots = .{};
    bits.allocation = null;
    bits.count = 0;
    bits.generation += 1;
    bits.allocator = .{};
    return true;
}

reset :: (bits: *Bit_Array) -> bool {
    n := logical_slot_count(bits);
    if n < 0 return false;
    if n == 0 return true;
    // Borrowed padding can belong to the caller.
    if !owns_slots(bits) && bits.count % 64 != 0 {
        n -= 1;
        bits.slots[n] &= ~bit_array_last_word_mask(bits.count);
    }
    if n > 0 memset(bits.slots.data, 0, n * size_of(s64));
    return true;
}

resize_bit_array :: (bits: *Bit_Array, bit_count: int) -> bool {
    if !owns_slots(bits) || bits.slots.count < 0 || logical_slot_count(bits) != bits.slots.count return false;
    n, valid := bit_array_word_count_for_bits(bit_count);
    if !valid return false;
    previous := bits.slots;
    prefix := min(previous.count, n);
    if n != previous.count {
        slots := NewArray(n, s64, initialized = false, allocator = bits.allocator);
        if slots.count != n return false;
        if prefix > 0 memcpy(slots.data, previous.data, prefix * size_of(s64));
        if prefix < n memset(slots.data + prefix, 0, (n-prefix) * size_of(s64));
        if bits.allocation free(bits.allocation, allocator = bits.allocator);
        bits.slots = slots;
        bits.allocation = slots.data;
    }
    // Clear both discarded bits and any dirty padding about to become live.
    if prefix > 0 bits.slots[prefix-1] &= bit_array_last_word_mask(min(bits.count, bit_count));
    bits.count = bit_count;
    bits.generation += 1;
    return true;
}

bit_index_in_range :: (bits: *Bit_Array, index: int) -> bool {
    return bit_array_is_live(bits) && index >= 0 && index < bits.count;
}

set_bit :: (bits: *Bit_Array, index: int) -> bool {
    if !bit_index_in_range(bits, index) return false;
    bits.slots[index/64] |= cast(s64)1 << (index%64);
    return true;
}

clear_bit :: (bits: *Bit_Array, index: int) -> bool {
    if !bit_index_in_range(bits, index) return false;
    bits.slots[index/64] &= ~(cast(s64)1 << (index%64));
    return true;
}

toggle_bit :: (bits: *Bit_Array, index: int) -> bool {
    if !bit_index_in_range(bits, index) return false;
    bits.slots[index/64] ^= cast(s64)1 << (index%64);
    return true;
}

set_bit_to :: (bits: *Bit_Array, index: int, value: bool) -> bool {
    if value return set_bit(bits, index);
    return clear_bit(bits, index);
}

get_bit :: (bits: *Bit_Array, index: int) -> bool {
    if !bit_index_in_range(bits, index) return false;
    return (bits.slots[index/64] & (cast(s64)1 << (index%64))) != 0;
}

make_bit_array :: (count: int, allocator := context.allocator) -> Bit_Array {
    bits: Bit_Array;
    if !init_bit_array(*bits, count, allocator) assert(false, "Cannot allocate Bit_Array");
    return bits;
}

clear_all_bits :: (bits: *Bit_Array) -> bool { return reset(bits); }
operator [] :: (bits: Bit_Array, index: int) -> bool { return get_bit(*bits, index); }
operator []= :: (bits: *Bit_Array, index: int, value: bool) { set_bit_to(bits, index, value); }

count_set_bits :: (bits: *Bit_Array) -> int #no_aoc {
    n := logical_slot_count(bits);
    if n <= 0 return 0;
    result := 0;
    for i: 0..n-1 {
        w := bits.slots[i];
        if i == n-1 w &= bit_array_last_word_mask(bits.count);
        result += Bit_Ops.popcount(w);
    }
    return result;
}

// Read each bit at visit time. Edits to bits do not invalidate traversal;
// replacing or releasing storage ends the iteration before the next read.
for_expansion :: (bits: *Bit_Array, body: Code, flags: For_Flags) #expand {
    #assert(!(flags & .POINTER)); // A packed bit has no address.
    if bit_array_is_live(bits) {
        epoch := bits.generation;
        length := bits.count;
        backing := bits.slots;
        for step: 0..length-1 {
            if bits.generation != epoch || bits.count != length break;
            if bits.slots.data != backing.data || bits.slots.count != backing.count break;
            `it_index := ifx flags & .REVERSE then length-1-step else step;
            `it := get_bit(bits, it_index);
            #insert body;
        }
    }
}
