// Open-addressing maps from names and from addresses, for the lookups one
// generation performs per declaration and per library symbol.

#scope_module

Hash :: #import "Hash";

Name_Map :: struct {
    keys:     [] string;
    values:   [] *void;
    occupied: [] bool;
    count:    s64;
    allocator: Allocator; // Bucket storage only; keys and values are borrowed.
}

Address_Map :: struct {
    keys:   [] *void;
    values: [] *void;
    count:  s64;
    allocator: Allocator; // Bucket storage only; pointees are borrowed.
}

map_find :: (map: *Name_Map, key: string) -> *void, bool {
    found, slot := find_name_slot(map, key);
    if !found return null, false;
    return map.values[slot], true;
}

find_name_slot :: (map: *Name_Map, key: string) -> bool, s64 {
    if !map.keys.count return false, -1;
    mask := map.keys.count - 1;
    slot := cast,no_check(s64) (hash_name(key) & cast(u64) mask);
    while map.occupied[slot] {
        if map.keys[slot] == key return true, slot;
        slot = (slot + 1) & mask;
    }
    return false, slot;
}

map_contains :: (map: *Name_Map, key: string) -> bool {
    _, found := map_find(map, key);
    return found;
}

map_set :: (map: *Name_Map, key: string, value: *void) -> bool {
    found, slot := find_name_slot(map, key);
    if found {
        map.values[slot] = value;
        return true;
    }
    if map.count == S64_MAX return false;
    if !map.keys.count || map.count >= map.keys.count / 2 return grow(map, key, value);
    return insert_at(map, slot, key, value);
}

insert_name_without_growth :: (map: *Name_Map, key: string, value: *void) -> bool {
    if !map.keys.count || map.count == S64_MAX return false;
    found, slot := find_name_slot(map, key);
    if found {
        map.values[slot] = value;
        return true;
    }
    return insert_at(map, slot, key, value);
}

insert_at :: (map: *Name_Map, slot: s64, key: string, value: *void) -> bool {
    map.occupied[slot] = true;
    map.keys[slot] = key;
    map.values[slot] = value;
    map.count += 1;
    return true;
}

map_find :: (map: *Address_Map, key: *void) -> *void, bool {
    found, slot := find_address_slot(map, key);
    if !found return null, false;
    return map.values[slot], true;
}

find_address_slot :: (map: *Address_Map, key: *void) -> bool, s64 {
    if !key || !map.keys.count return false, -1;
    mask := map.keys.count - 1;
    slot := cast,no_check(s64) (hash_address(key) & cast(u64) mask);
    while map.keys[slot] {
        if map.keys[slot] == key return true, slot;
        slot = (slot + 1) & mask;
    }
    return false, slot;
}

map_contains :: (map: *Address_Map, key: *void) -> bool {
    found, _ := find_address_slot(map, key);
    return found;
}

map_set :: (map: *Address_Map, key: *void, value: *void) -> bool {
    if !key return false;
    found, slot := find_address_slot(map, key);
    if found {
        map.values[slot] = value;
        return true;
    }
    return insert_missing_address(map, slot, key, value);
}

// A visited set needs only keys. Don't overwrite a previous visit or
// duplicate the borrowed pointer in the value array.
Address_Visit :: enum { FAILED; NEW; REPEAT; }
map_visit :: (map: *Address_Map, key: *void) -> Address_Visit {
    if !key return .FAILED;
    found, slot := find_address_slot(map, key);
    if found return .REPEAT;
    if !insert_missing_address(map, slot, key, null) return .FAILED;
    return .NEW;
}

insert_missing_address :: (map: *Address_Map, slot: s64, key: *void, value: *void) -> bool {
    if map.count == S64_MAX return false;
    if !map.keys.count || map.count >= map.keys.count / 2 return grow(map, key, value);
    return insert_at(map, slot, key, value);
}

insert_address_without_growth :: (map: *Address_Map, key: *void, value: *void) -> bool {
    if !key || !map.keys.count || map.count == S64_MAX return false;
    found, slot := find_address_slot(map, key);
    if found {
        map.values[slot] = value;
        return true;
    }
    return insert_at(map, slot, key, value);
}

insert_at :: (map: *Address_Map, slot: s64, key: *void, value: *void) -> bool {
    map.keys[slot] = key;
    // Fresh or cleared slots have null values until first insertion.
    if value map.values[slot] = value;
    map.count += 1;
    return true;
}

capacity_for_growth :: (old_capacity: s64, first_size: s64, second_size: s64, third_size: s64 = 0) -> s64, bool {
    if old_capacity < 0 || old_capacity > S64_MAX / 2 return 0, false;
    capacity := ifx old_capacity == 0 then 64 else old_capacity * 2;
    if first_size <= 0 || capacity > S64_MAX / first_size return 0, false;
    if second_size <= 0 || capacity > S64_MAX / second_size return 0, false;
    if third_size < 0 return 0, false;
    if third_size > 0 && capacity > S64_MAX / third_size return 0, false;
    return capacity, true;
}

grow :: (map: *Name_Map, key: string, value: *void) -> bool {
    capacity, valid := capacity_for_growth(map.keys.count, size_of(string), size_of(*void), size_of(bool));
    if !valid return false;
    owner := map.allocator;
    candidate: Name_Map;
    candidate.allocator = owner;
    candidate.keys = NewArray(capacity, string, allocator = owner);
    if !candidate.keys.data return false;
    candidate.values = NewArray(capacity, *void, allocator = owner);
    if !candidate.values.data {
        dispose_name_map(*candidate);
        return false;
    }
    candidate.occupied = NewArray(capacity, bool, allocator = owner);
    if !candidate.occupied.data {
        dispose_name_map(*candidate);
        return false;
    }
    for i: 0..map.keys.count - 1 {
        if map.occupied[i] && !insert_name_without_growth(*candidate, map.keys[i], map.values[i]) {
            dispose_name_map(*candidate);
            return false;
        }
    }
    if !insert_name_without_growth(*candidate, key, value) {
        dispose_name_map(*candidate);
        return false;
    }
    old := map.*;
    map.* = candidate;
    dispose_name_map(*old);
    return true;
}

grow :: (map: *Address_Map, key: *void, value: *void) -> bool {
    capacity, valid := capacity_for_growth(map.keys.count, size_of(*void), size_of(*void));
    if !valid return false;
    owner := map.allocator;
    candidate: Address_Map;
    candidate.allocator = owner;
    candidate.keys = NewArray(capacity, *void, allocator = owner);
    if !candidate.keys.data return false;
    candidate.values = NewArray(capacity, *void, allocator = owner);
    if !candidate.values.data {
        dispose_address_map(*candidate);
        return false;
    }
    for i: 0..map.keys.count - 1 {
        if map.keys[i] && !insert_address_without_growth(*candidate, map.keys[i], map.values[i]) {
            dispose_address_map(*candidate);
            return false;
        }
    }
    if !insert_address_without_growth(*candidate, key, value) {
        dispose_address_map(*candidate);
        return false;
    }
    old := map.*;
    map.* = candidate;
    dispose_address_map(*old);
    return true;
}

dispose_name_map :: (map: *Name_Map) {
    owner := map.allocator;
    free(map.occupied.data, owner);
    free(map.values.data, owner);
    free(map.keys.data, owner);
    map.* = .{allocator = owner};
}

// End every borrow, retaining only the buckets and their allocator.
clear_address_map :: (map: *Address_Map) {
    if !map.count return;
    memset(map.keys.data, 0, map.keys.count * size_of(*void));
    memset(map.values.data, 0, map.values.count * size_of(*void));
    map.count = 0;
}

dispose_address_map :: (map: *Address_Map) {
    owner := map.allocator;
    free(map.values.data, owner);
    free(map.keys.data, owner);
    map.* = .{allocator = owner};
}

hash_name :: (key: string) -> u64 {
    return Hash.fnv(key.data, key.count);
}

hash_address :: (key: *void) -> u64 {
    value := cast(u64) key;
    return (value >> 4) ^ (value >> 17) ^ (value >> 31);
}
