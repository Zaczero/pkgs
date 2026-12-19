// Stable slots in separately allocated buckets. The two directories move,
// never the payloads. Removing a full bucket's first slot makes it eligible
// for insertion again; the slot stack avoids rescanning occupied prefixes.
#scope_export;
#import "Basic";

// Both coordinates must be supplied to address the current occupant. Locators
// returned by insertion also identify that particular insertion across reuse.
Bucket_Locator :: struct {
    bucket_index: int = -1;
    slot_index: int = -1;
    index: int = -1;
    array_generation: int;
    slot_generation: int;
}

// Read occupancy by physical slot, without copying the packed words.
Bucket_Occupancy :: struct(N: int) {
    words: [(N+63)/64]u64;
}

operator [] :: (occupied: *Bucket_Occupancy($N), slot: int) -> bool {
    if slot < 0 || slot >= N return false;
    return (occupied.words[slot/64] & (cast(u64)1 << (slot%64))) != 0;
}

Bucket_Array_Bucket :: struct(T: Type, BUCKET_SIZE: int) {
    data: [BUCKET_SIZE]T;
    occupied: Bucket_Occupancy(BUCKET_SIZE);
    slot_generations: [BUCKET_SIZE]int;
    #if BUCKET_SIZE <= 256 { free_slots: [BUCKET_SIZE]u8; }
    else #if BUCKET_SIZE <= 65536 { free_slots: [BUCKET_SIZE]u16; }
    else #if BUCKET_SIZE <= 0x100000000 { free_slots: [BUCKET_SIZE]u32; }
    else { free_slots: [BUCKET_SIZE]int; }
    free_count: int;
    index: int;
}

Bucket_Array :: struct(type: Type, BUCKET_SIZE: int) {
    all_buckets: [..]*Bucket_Array_Bucket(type, BUCKET_SIZE);
    unfull_buckets: [..]*Bucket_Array_Bucket(type, BUCKET_SIZE);
    count: int;
    generation: int;
    allocator: Allocator;
}

find_and_occupy_empty_slot :: (array: *Bucket_Array($T, $N), initialize := true) -> *T, Bucket_Locator {
    invalid: Bucket_Locator;
    if !array || N <= 0 return null, invalid;
    if !array.unfull_buckets.count {
        if !array.allocator.proc array.allocator = context.allocator;
        bucket := New(Bucket_Array_Bucket(T, N), allocator = array.allocator);
        if !bucket return null, invalid;
        bucket.index = array.all_buckets.count;
        bucket.free_count = N;
        for i: 0..N-1 bucket.free_slots[i] = xx (N-1-i);
        array.all_buckets.allocator = array.allocator;
        array.unfull_buckets.allocator = array.allocator;
        array_add(*array.all_buckets, bucket);
        array_add(*array.unfull_buckets, bucket);
    }
    bucket := array.unfull_buckets[array.unfull_buckets.count-1];
    bucket.free_count -= 1;
    slot := cast(int) bucket.free_slots[bucket.free_count];
    if !bucket.free_count array.unfull_buckets.count -= 1;
    bucket.occupied.words[slot/64] |= cast(u64)1 << (slot%64);
    bucket.slot_generations[slot] += 1;
    array.count += 1;
    pointer := *bucket.data[slot];
    if initialize { initial: T; pointer.* = initial; }
    locator: Bucket_Locator;
    locator.index = bucket.index*N + slot;
    locator.bucket_index = bucket.index;
    locator.slot_index = slot;
    locator.array_generation = array.generation;
    locator.slot_generation = bucket.slot_generations[slot];
    return pointer, locator;
}

bucket_array_add :: (array: *Bucket_Array($T, $N), value: T) -> Bucket_Locator, *T {
    pointer, locator := find_and_occupy_empty_slot(array, false);
    if pointer pointer.* = value;
    return locator, pointer;
}

bucket_array_find_pointer :: (array: *Bucket_Array($T, $N), locator: Bucket_Locator) -> *T {
    if !array || locator.bucket_index < 0 || locator.bucket_index >= array.all_buckets.count return null;
    bucket := array.all_buckets[locator.bucket_index];
    slot := locator.slot_index;
    if !bucket.occupied[slot] return null;
    if locator.index == -1 {
        if locator.array_generation != 0 || locator.slot_generation != 0 return null;
    } else {
        if locator.index != bucket.index*N + slot || locator.array_generation != array.generation return null;
        if locator.slot_generation == 0 || locator.slot_generation != bucket.slot_generations[slot] return null;
    }
    return *bucket.data[slot];
}

bucket_array_find :: (array: *Bucket_Array($T, $N), locator: Bucket_Locator) -> T {
    pointer := bucket_array_find_pointer(array, locator);
    if pointer return pointer.*;
    empty: T;
    return empty;
}

bucket_array_remove :: (array: *Bucket_Array($T, $N), locator: Bucket_Locator) {
    if !bucket_array_find_pointer(array, locator) return;
    bucket := array.all_buckets[locator.bucket_index];
    if !bucket.free_count array_add(*array.unfull_buckets, bucket);
    bucket.occupied.words[locator.slot_index/64] &= ~(cast(u64)1 << (locator.slot_index%64));
    bucket.free_slots[bucket.free_count] = xx locator.slot_index;
    bucket.free_count += 1;
    array.count -= 1;
}

bucket_array_reset :: (array: *Bucket_Array($T, $N)) {
    if !array return;
    for array.all_buckets free(it, array.allocator);
    array_reset(*array.unfull_buckets);
    array_reset(*array.all_buckets);
    array.count = 0;
    array.generation += 1;
}

uninit :: (array: *Bucket_Array($T, $N)) { bucket_array_reset(array); array.allocator = .{}; }

for_expansion :: (array: *Bucket_Array($T, $N), body: Code, flags: For_Flags) #expand {
    extent := array.all_buckets.count * N;
    for step: 0..extent-1 {
        `it_index := ifx flags & .REVERSE then extent-1-step else step;
        bucket := array.all_buckets[it_index / N];
        slot := it_index % N;
        if !bucket.occupied[slot] continue;
        #if flags & .POINTER { `it := *bucket.data[slot]; }
        else { `it := bucket.data[slot]; }
        // Removal leaves a hole, so the physical cursor advances as usual.
        #insert (remove = {
            bucket_array_remove(array, .{bucket_index = bucket.index, slot_index = slot});
        }) body;
    }
}
