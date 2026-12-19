// An open-addressing hash table with deterministic default hashes.
// Each entry stores its key's 32-bit hash beside the key and value. Two hash
// values are reserved: NEVER_OCCUPIED_HASH marks a slot nothing has used, and
// REMOVED_HASH marks one whose entry was removed, so a probe continues past it.
// A computed hash below FIRST_VALID_HASH is moved up past the reserved values.
// The slot count is a power of two and probing steps by triangular numbers,
// which visits every slot of such a table.
//
// A zero-initialized table is valid: the first insertion allocates SIZE_MIN
// slots from the context allocator current at that moment, and the table keeps
// using that allocator. table_add does not look for an existing key; adding a
// key twice keeps both entries, and table_find_multiple returns them all.
//
// Use init_keyed on an empty table to request a process-random SipHash key.
// A comparator or a struct without a declared hash mode or explicit hash uses one
// collision chain: O(n) per probe. Supply a matching given_hash_function for
// distributed probes. init_keyed requires default hashing and comparison.
// By-value reads never detach a baked table. For address or custom hashes
// they scan its slots; call table_ensure_space(table, 0) once for many reads.

#module_parameters (COUNT_COLLISIONS := false);

// For the key and value bindings when iterating a table, see for_expansion.
Table :: struct (Key_Type: Type, Value_Type: Type,
                 given_hash_function: (Key_Type) -> u32 = null,
                 given_compare_function: (Key_Type, Key_Type) -> bool = null,
                 LOAD_FACTOR_PERCENT: u32 = 70,
                 REFILL_REMOVED := true) {
    count:        int;  // The number of valid items in the table.
    allocated:    int;  // The number of slots for which we have allocated memory.
    slots_filled: int;  // The number of slots that cannot take a new item: valid items plus removed ones.

    allocator: Allocator;
    baked_storage: bool;
    keyed: bool;
    hash_key: [2]u64;

    entries: [] Table_Entry(Key_Type, Value_Type);

    #if COUNT_COLLISIONS {
        add_collisions:  s64;  // Occupied slots passed over while adding.
        find_collisions: s64;  // Occupied slots passed over while looking up a key.
    }
}

Table_Entry :: struct (Key_Type: Type, Value_Type: Type) {
    hash:  u32;
    key:   Key_Type;
    value: Value_Type;
}

NEVER_OCCUPIED_HASH :: 0;
REMOVED_HASH        :: 1;
FIRST_VALID_HASH    :: 2;

// Visits occupied entries in unspecified order. it is the value; it_index
// is the key, not a slot number. Named loops bind value first, key second.
// for * yields a pointer to the stored value, valid while the entry stays
// in place. To remove the current entry, use remove it (or the value's name
// in a named loop). Reverse iteration is not supported.
for_expansion :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), body: Code, flags: For_Flags) #expand {
    #assert(!(flags & .REVERSE));  // Slots have no meaningful order to reverse.

    // The expansion exposes removal, so detach baked storage before its entry pointers escape.
    table_check_state(table, "Hash_Table.for");
    ensure_owned_storage(table, "Hash_Table.for");
    for * entry: table.entries {
        if entry.hash < FIRST_VALID_HASH  continue;

        #if flags & .POINTER {
            `it := *entry.value;
        } else {
            `it := entry.value;
        }

        `it_index := entry.key;

        #insert (remove = {
            if entry.hash < FIRST_VALID_HASH
                __storage_failure("Hash_Table.for", "current entry was already removed");
            mark_removed(entry);
            table.count -= 1;
        }) body;
    }
}

// Allocates slots_to_allocate slots, rounded up to a power of two and to at
// least SIZE_MIN. Calling init is optional.
init :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), slots_to_allocate: s64 = 0) {
    table_resize(table, slots_to_allocate);
}

// The native runtime obtains a fresh key before publishing the keyed table. CTFE and
// freestanding targets have no OS entropy source for this operation.
init_keyed :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) -> bool #must {
    if table.allocated || #compile_time return false;
    #if HASH || COMPARE return false;
    MODE :: #run key_hash_mode(K);
    #if MODE == .SINGLE_CHAIN return false;
    key: [2]u64;
    if !system_entropy(*key) return false;
    table.hash_key = key;
    table.keyed = true;
    return true;
}

// End all entry borrows and forget any keyed hash. Keys and values are shallow.
deinit :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) {
    table_reset(table);
    table.keyed = false;
    table.hash_key = .[0, 0];
}

// Release the slots, keeping the hash policy and the allocator for reuse.
// A borrowed compile-time image has no runtime allocation to free.
table_reset :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) {
    table_check_state(table, "Hash_Table.table_reset");
    if needs_owned_storage(table) {
        table.allocator = .{};
    } else if table.entries.data {
        owner := table.allocator;
        if !owner.proc owner = context.default_allocator;
        free(table.entries.data, owner);
    }
    table.baked_storage = false;
    table.entries.data  = null;
    table.entries.count = 0;
    table.allocated     = 0;
    table.count         = 0;
    table.slots_filled  = 0;
}

// Keep capacity for refilling. Do not retain slots across an arena release.
table_reset_keeping_memory :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) {
    table_check_state(table, "Hash_Table.table_reset_keeping_memory");
    if needs_owned_storage(table) {
        // Reserve the same capacity without copying or hashing discarded keys.
        table_resize(table, table.allocated);
        return;
    }
    table.count        = 0;
    table.slots_filled = 0;
    if #compile_time {
        // Baked storage serializes all slots, including inactive key/value fields.
        if table.entries.count memset(table.entries.data, 0, table.entries.count * size_of(type_of(table.entries.data.*)));
    } else {
        for * table.entries  it.hash = NEVER_OCCUPIED_HASH;
    }
}

// Replaces the entries with an empty array of the given size, rounded up to a
// power of two and to at least SIZE_MIN. The caller owns the old array and
// any entries in it.
table_resize :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), slots_to_allocate: s64 = 0) {
    table_check_state(table, "Hash_Table.table_resize");
    capacity := table_capacity(
        slots_to_allocate, size_of(type_of(table.entries.data.*)),
        "Hash_Table.table_resize");

    replacement := table.*;
    allocate_entries(*replacement, capacity, "Hash_Table.table_resize");
    table.* = replacement;
}

// Rehashes into a table twice the size, or into one of the same size when
// removed entries make up enough of the filled slots.
expand :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) {
    table_check_state(table, "Hash_Table.expand");
    table_expand(table, "Hash_Table.expand");
}

// Makes room for items more insertions without a rehash, so pointers into the
// table stay valid across them.
table_ensure_space :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), items: s64) {
    table_check_state(table, "Hash_Table.table_ensure_space");
    table_ensure_capacity(table, items, "Hash_Table.table_ensure_space");
}

// Adds an entry without looking for an existing one with the same key.
// Capacity and count arithmetic are checked before allocation or probing.
table_add :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K, value: V) -> *V #no_aoc {
    table_check_state(table, "Hash_Table.table_add");
    table_prepare_insert(table, true, "Hash_Table.table_add");

    return insert_entry(table, table_key_hash(table, key), key, value);
}

// Replaces the value of an existing key, or adds the key.
table_set :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K, value: V) -> *V {
    entry := locate_for_write(table, key, "Hash_Table.table_set");
    entry.* = value;
    return entry;
}

table_contains :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> bool {
    return find_index(table, key) >= 0;
}

table_find_pointer :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> *V {
    ensure_owned_storage(table, "Hash_Table.table_find_pointer");
    index := find_index(table, key);
    if index < 0  return null;
    return *table.entries[index].value;
}

table_find :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> (success: bool, value: V) {
    index := find_index(table, key);
    if index >= 0  return true, table.entries[index].value;

    dummy: V;
    return false, dummy;
}

table_find_new :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> (success: bool, value: V) {
    success, value := table_find(table, key);
    return success, value;
}

// Returns the values of every entry with this key, in a view allocated from the
// temporary allocator.
table_find_multiple :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> [] V #no_aoc {
    results: [..] V;
    results.allocator = temp;
    if !table.allocated  return results;

    if needs_rehash(table) {
        table_check_state(table, "Hash_Table.table_find_multiple");
        for * table.entries {
            if it.hash >= FIRST_VALID_HASH && table_key_equal(table, it.key, key)
                array_add(*results, it.value);
        }
        return results;
    }
    hash := table_key_hash(table, key);
    mask := cast(u32) (table.allocated - 1);
    index := hash & mask;
    probe_increment: u32 = 1;

    while true {
        entry := *table.entries.data[index];
        if entry.hash == NEVER_OCCUPIED_HASH  break;
        if entry.hash == hash && table_key_equal(table, entry.key, key)  array_add(*results, entry.value);

        index = (index + probe_increment) & mask;
        probe_increment += 1;
    }

    return results;
}

// Removes the first entry with this key.
table_remove :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> (success: bool, value: V) {
    table_check_state(table, "Hash_Table.table_remove");
    ensure_owned_storage(table, "Hash_Table.table_remove");
    index := find_index(table, key);
    if index < 0 {
        dummy: V;
        return false, dummy;
    }

    entry := *table.entries[index];
    value := entry.value;
    mark_removed(entry);
    table.count -= 1;
    return true, value;
}

// Returns a pointer to the value for this key, adding a default-initialized
// value when the key is absent.
find_or_add :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> (entry: *V, newly_added: bool) {
    entry, added := locate_for_write(table, key, "Hash_Table.find_or_add");
    if added { initial: V; entry.* = initial; }
    return entry, added;
}

#scope_file

#import "Basic";
#import "Hash";
#import "Runtime_Support";
#load "../Basic/entropy.jai";

SIZE_MIN :: 32;

// The u32 probe mask addresses at most 2^32 power-of-two slots.
MAX_TABLE_SLOTS :: 0x1_0000_0000;

table_check_state :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    operation: string) {
    #assert table.LOAD_FACTOR_PERCENT > 0;
    #assert table.LOAD_FACTOR_PERCENT < 100;  // A full table would probe forever.

    if table.count < 0 || table.allocated < 0 || table.allocated > MAX_TABLE_SLOTS
        || table.slots_filled < table.count
        || table.slots_filled > table.allocated
        || (table.allocated > 0
            && (table.allocated < SIZE_MIN
                || (table.allocated & (table.allocated - 1)) != 0))
        || table.entries.count != table.allocated
        || (table.allocated == 0 && table.entries.data != null)
        || (table.allocated > 0 && table.entries.data == null) {
        __storage_failure(operation, "table count, capacity, or backing storage is invalid");
    }
}

table_max_capacity :: (entry_size: s64, operation: string) -> s64 {
    if entry_size <= 0
        __storage_failure(operation, "entry size is not positive");
    max_slots := S64_MAX / entry_size;
    if max_slots > MAX_TABLE_SLOTS max_slots = MAX_TABLE_SLOTS;
    if max_slots < SIZE_MIN
        __storage_failure(operation, "entry size exceeds the allocator range");
    return max_slots;
}

table_capacity :: (requested: s64, entry_size: s64, operation: string) -> s64 {
    if requested < 0
        __storage_failure(operation, "requested capacity is negative");

    max_slots := table_max_capacity(entry_size, operation);
    capacity := SIZE_MIN;
    while capacity < requested {
        if capacity > max_slots / 2
            __storage_failure(operation, "requested capacity overflows the allocator size");
        capacity *= 2;
    }
    if capacity > max_slots
        __storage_failure(operation, "requested capacity overflows the allocator size");
    return capacity;
}

table_fill_limit :: (capacity: s64, load_factor: s64) -> s64 {
    return (capacity * load_factor - 1) / 100;
}

table_capacity_for_count :: (minimum_capacity: s64, required_count: s64,
    entry_size: s64, load_factor: s64, operation: string) -> s64 {
    if required_count < 0 || required_count > MAX_TABLE_SLOTS
        __storage_failure(operation, "required item count exceeds the table capacity");

    capacity := table_capacity(minimum_capacity, entry_size, operation);
    max_slots := table_max_capacity(entry_size, operation);
    while required_count > table_fill_limit(capacity, load_factor) {
        if capacity > max_slots / 2
            __storage_failure(operation, "required item count exceeds the table capacity");
        capacity *= 2;
    }
    return capacity;
}

// Aliases can wrap a float or an aggregate without changing its equality.
key_base :: (key: Type) -> Type {
    info := cast(*Type_Info)key;
    while info.type == .VARIANT info = (cast(*Type_Info_Variant)info).variant_of;
    return cast(Type)info;
}

key_tag :: (key: Type) -> Type_Info_Tag {
    return (cast(*Type_Info)key_base(key)).type;
}

key_hash_mode :: ($K: Type) -> Table_Hash_Mode {
    if key_tag(K) != .STRUCT return .BYTES;
    return table_hash_mode(K);
}

table_key_hash :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K) -> u32 {
    hash: u32;
    #if HASH {
        hash = HASH(key);
    } else #if COMPARE {
        hash = FIRST_VALID_HASH;
    } else {
        TAG :: #run key_tag(K);
        // An arbitrary operator == need not observe all fields, padding or
        // pointer identity. Only its author can supply a distributed hash.
        MODE :: #run key_hash_mode(K);
        #if MODE == .SINGLE_CHAIN return FIRST_VALID_HASH;
        #if MODE == .PROJECT key = K.table_hash_key(key);
        #if TAG == .FLOAT {
            if key == 0 key = 0;
        }
        if table.keyed hash = cast,trunc(u32) siphash13(key, table.hash_key);
        else hash = get_hash(key);
    }
    if hash < FIRST_VALID_HASH  hash += FIRST_VALID_HASH;
    return hash;
}

table_key_equal :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), a: K, b: K) -> bool {
    #if COMPARE {
        return COMPARE(a, b);
    } else {
        return a == b;
    }
}

// Keep the probe chain intact, but do not retain discarded CTFE references.
mark_removed :: (entry: *Table_Entry($K, $V)) {
    if #compile_time memset(entry, 0, size_of(type_of(entry.*)));
    entry.hash = REMOVED_HASH;
}

needs_owned_storage :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) -> bool {
    return !#compile_time && table.baked_storage;
}

allocate_entries :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), capacity: s64, operation: string) {
    // Do not embed the compiler's allocator procedure in a baked table.
    if needs_owned_storage(table) table.allocator = context.allocator;
    if !table.allocator.proc && (!#compile_time || context.allocator.proc != context.default_allocator.proc
        || context.allocator.data != context.default_allocator.data)
        table.allocator = context.allocator;
    bytes := capacity * size_of(Table_Entry(K, V));
    owner := table.allocator;
    if !owner.proc owner = context.default_allocator;
    entries := NewArray(capacity, Table_Entry(K, V), initialized = false, allocator = owner);
    if !entries.data __storage_failure(operation, "allocator could not allocate table entries");
    memset(entries.data, 0, bytes);
    table.baked_storage = #compile_time;
    // This routine receives a private replacement descriptor, never the live table.
    table.entries = entries;
    table.allocated = capacity;
    table.count = 0;
    table.slots_filled = 0;
}

ensure_owned_storage :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    operation: string) {
    if !needs_owned_storage(table) return;
    table_check_state(table, operation);
    table_rehash_for_count(
        table, table.allocated, table.count, operation);
}

// Relocation can change address hashes, including those hidden in a user
// hash. Borrowed slots stay immutable: scan by equality until detachment.
needs_rehash :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED)) -> bool {
    #if HASH {
        return needs_owned_storage(table);
    } else #if COMPARE {
        return false;
    } else {
        TAG :: #run key_tag(K);
        #if TAG == .TYPE || TAG == .POINTER || TAG == .PROCEDURE {
            return needs_owned_storage(table);
        } else return false;
    }
}

table_rehash_for_count :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    minimum_capacity: s64, required_count: s64,
    operation: string) {
    capacity := table_capacity_for_count(
        minimum_capacity, required_count,
        size_of(Table_Entry(K, V)), table.LOAD_FACTOR_PERCENT, operation);
    rehash(table, capacity, operation);
}

// The caller has checked 0 <= count <= slots_filled <= allocated <= MAX_TABLE_SLOTS.
// A write adds at most one entry; a hit in baked storage still needs a copy.
table_prepare_insert :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    adding: bool, operation: string) -> bool {
    if adding && table.slots_filled == MAX_TABLE_SLOTS {
        __storage_failure(operation, "item count exceeds the table capacity");
    }

    growth_needed := !table.allocated
        || (adding && table.slots_filled >= table_fill_limit(table.allocated, table.LOAD_FACTOR_PERCENT));
    if !growth_needed && !needs_owned_storage(table) {
        return false;
    }

    minimum_capacity := table.allocated;
    if minimum_capacity < SIZE_MIN minimum_capacity = SIZE_MIN;
    if table.allocated && growth_needed {
        projected_fill := table.count * 2 + 1;
        if projected_fill > table_fill_limit(table.allocated, table.LOAD_FACTOR_PERCENT) {
            max_capacity := table_max_capacity(
                size_of(Table_Entry(K, V)), operation);
            if table.allocated > max_capacity / 2
                __storage_failure(operation, "expanded capacity exceeds the allocator size");
            minimum_capacity = table.allocated * 2;
        }
    }
    required_count := table.count + (ifx adding then 1 else 0);
    table_rehash_for_count(
        table, minimum_capacity, required_count, operation);
    return true;
}

table_ensure_capacity :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    items: s64, operation: string) {
    if items < 0 {
        __storage_failure(operation, "requested space is negative");
    }
    if items > S64_MAX - table.count
        || items > MAX_TABLE_SLOTS - table.count
        || items > MAX_TABLE_SLOTS - table.slots_filled {
        __storage_failure(operation, "requested space exceeds the table capacity");
    }

    required_count := table.count + items;
    required_filled := table.slots_filled + items;
    must_copy := needs_owned_storage(table);
    if table.allocated && !must_copy
        && required_filled <= table_fill_limit(table.allocated, table.LOAD_FACTOR_PERCENT) {
        return;
    }

    minimum_capacity := table.allocated;
    if minimum_capacity < SIZE_MIN minimum_capacity = SIZE_MIN;
    table_rehash_for_count(
        table, minimum_capacity, required_count, operation);
}

table_expand :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    operation: string) {
    minimum_capacity := SIZE_MIN;
    if table.allocated {
        minimum_capacity = table.allocated;
        projected_fill := table.count * 2 + 1;
        if projected_fill > table_fill_limit(table.allocated, table.LOAD_FACTOR_PERCENT) {
            max_capacity := table_max_capacity(
                size_of(Table_Entry(K, V)), operation);
            if table.allocated > max_capacity / 2
                __storage_failure(operation, "expanded capacity exceeds the allocator size");
            minimum_capacity = table.allocated * 2;
        }
    }

    table_rehash_for_count(
        table, minimum_capacity, table.count, operation);
}

// A failed allocation leaves the live descriptor and entries intact.
// Build the replacement completely before publishing it.
rehash :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    capacity: s64, operation: string) {
    old_entries := table.entries;
    old_allocator := table.allocator;
    if !old_allocator.proc old_allocator = context.default_allocator;
    borrowed := needs_owned_storage(table);
    replacement := table.*;
    allocate_entries(*replacement, capacity, operation);

    #if HASH {
        SINGLE_CHAIN :: false;
    } else #if COMPARE {
        SINGLE_CHAIN :: true;
    } else {
        MODE :: #run key_hash_mode(K);
        SINGLE_CHAIN :: MODE == .SINGLE_CHAIN;
    }
    #if SINGLE_CHAIN {
        // Every live entry has the same probe sequence. Populate its prefix
        // directly rather than walking it again for each successive entry.
        index: s64 = FIRST_VALID_HASH;
        for * old_entries {
            if it.hash < FIRST_VALID_HASH continue;
            replacement.entries[index] = it.*;
            replacement.count += 1;
            index = (index + replacement.count) & (capacity - 1);
        }
        replacement.slots_filled = replacement.count;
    } else {
        recompute := needs_rehash(table);
        for * old_entries {
            if it.hash >= FIRST_VALID_HASH {
                hash := it.hash;
                if recompute hash = table_key_hash(*replacement, it.key);
                insert_entry(*replacement, hash, it.key, it.value);
            }
        }
    }

    table.* = replacement;
    if old_entries.data && !borrowed {
        free(old_entries.data, old_allocator);
    }
}

// The slot of the first entry with this key, or -1.
// Probes wrap before masking. The power-of-two mask keeps every address within
// the allocation, and a never-occupied slot terminates a complete probe.
find_index :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED),
    key: K) -> s64 {
    if !table.allocated return -1;
    if needs_rehash(table) {
        table_check_state(table, "Hash_Table.lookup");
        for * table.entries {
            if it.hash >= FIRST_VALID_HASH && table_key_equal(table, it.key, key) return it_index;
        }
        return -1;
    }
    index := probe_key(table, key, table_key_hash(table, key), false, !needs_owned_storage(table));
    return index;
}

// A tombstone is an insertion candidate, not the end of lookup: an equal
// key can still occur later in this probe sequence.
probe_key :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K, hash: u32, $for_insert: bool, count_collisions := true) -> s64, s64 #no_aoc {
    if !table.allocated return -1, -1;
    vacant: s64 = -1;
    mask := cast(u32) (table.allocated - 1);
    index := hash & mask;
    probe_increment: u32 = 1;

    while true {
        entry := *table.entries.data[index];
        if entry.hash == NEVER_OCCUPIED_HASH return -1, ifx vacant >= 0 then vacant else cast(s64)index;
        #if for_insert && table.REFILL_REMOVED {
            if vacant < 0 && entry.hash == REMOVED_HASH vacant = index;
        }
        if entry.hash == hash && table_key_equal(table, entry.key, key)  return index, -1;

        #if COUNT_COLLISIONS {
            if count_collisions table.find_collisions += 1;
        }
        index = (index + probe_increment) & mask;
        probe_increment += 1;
    }

    return -1, -1;
}

// A hit must not grow the table. On a miss retain the candidate across
// capacity preparation unless the backing changed (including baked detach).
locate_for_write :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), key: K, operation: string) -> *V, bool {
    table_check_state(table, operation);
    hash := table_key_hash(table, key);
    index: s64 = -1;
    vacant: s64;
    if !needs_owned_storage(table) {
        index, vacant = probe_key(table, key, hash, true);
        if index >= 0 return *table.entries[index].value, false;
    } else if table.slots_filled >= table_fill_limit(table.allocated, table.LOAD_FACTOR_PERCENT) {
        // Only at the load limit can a hit affect the size of the copy.
        index = find_index(table, key);
    }
    if table_prepare_insert(table, index < 0, operation) {
        index, vacant = probe_key(table, key, hash, true);
        if index >= 0 return *table.entries[index].value, false;
    }
    return occupy_slot(table, vacant, hash, key), true;
}

occupy_slot :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), index: s64, hash: u32, key: K) -> *V {
    entry := *table.entries[index];
    if entry.hash == NEVER_OCCUPIED_HASH table.slots_filled += 1;
    table.count += 1;
    entry.hash = hash;
    entry.key = key;
    return *entry.value;
}

// Stores an entry in the first free slot of its probe sequence. The caller has
// made room: at least one slot is never-occupied.
insert_entry :: (table: *Table($K, $V, $HASH, $COMPARE, $LOAD_FACTOR_PERCENT, $REFILL_REMOVED), hash: u32, key: K, value: V) -> *V #no_aoc {
    mask := cast(u32) (table.allocated - 1);
    index := hash & mask;
    probe_increment: u32 = 1;
    entry: *Table_Entry(K, V);

    while true {
        entry = *table.entries.data[index];
        if entry.hash == NEVER_OCCUPIED_HASH  break;
        #if table.REFILL_REMOVED {
            if entry.hash == REMOVED_HASH break;
        }

        #if COUNT_COLLISIONS  table.add_collisions += 1;
        index = (index + probe_increment) & mask;
        probe_increment += 1;
    }

    slot := occupy_slot(table, index, hash, key);
    slot.* = value;
    return slot;
}
