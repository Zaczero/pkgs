// Buckets use ALLOCATE/FREE, not RESIZE; key receipts and snapshots use fixed
// or separately owned storage, not the operation's resizable string ledger.
#import "Basic";
#load "../maps.jai";

NAME_MAP_KEYS :: string.[
    "map-key-004", "map-key-138", "map-key-185", "map-key-000",
    "map-key-001", "map-key-002", "map-key-003", "map-key-005",
    "map-key-006", "map-key-007", "map-key-008", "map-key-009",
    "map-key-010", "map-key-011", "map-key-012", "map-key-013",
    "map-key-014", "map-key-015", "map-key-016", "map-key-017",
    "map-key-018", "map-key-019", "map-key-020", "map-key-021",
    "map-key-022", "map-key-023", "map-key-024", "map-key-025",
    "map-key-026", "map-key-027", "map-key-028", "map-key-029",
];

Allocation_Control :: struct {
    base: Allocator;
    allocations: s64;
    frees: s64;
    fail_at: s64;
    live_pointers: [128] *void;
    invalid_free: bool;
}

controlled_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    control := cast(*Allocation_Control) allocator_data;
    if mode == .RESIZE {
        control.invalid_free = true;
        return null;
    }
    if mode == .ALLOCATE {
        control.allocations += 1;
        if control.fail_at == control.allocations return null;
    }
    if mode == .FREE && old_memory {
        control.frees += 1;
        found := false;
        for * control.live_pointers {
            if it.* != old_memory continue;
            it.* = null;
            found = true;
            break;
        }
        if !found {
            control.invalid_free = true;
            return null;
        }
    }
    result := control.base.proc(mode, size, old_size, old_memory, control.base.data);
    if mode == .ALLOCATE && result {
        stored := false;
        for * control.live_pointers {
            if it.* continue;
            it.* = result;
            stored = true;
            break;
        }
        if !stored control.invalid_free = true;
    }
    return result;
}

owner_for :: (control: *Allocation_Control) -> Allocator {
    return .{controlled_allocator_proc, control};
}

is_live :: (control: *Allocation_Control, memory: *void) -> bool {
    for control.live_pointers if it == memory return true;
    return false;
}

assert_released :: (control: *Allocation_Control) {
    assert(!control.invalid_free, "unexpected free or resize escaped the receipt");
    for control.live_pointers assert(it == null, "an exact allocation pointer leaked");
}

Name_Snapshot :: struct {
    descriptor: Name_Map;
    keys: [] string;
    values: [] *void;
    occupied: [] bool;
    owner: Allocator;
}

snapshot_names :: (map: *Name_Map) -> Name_Snapshot {
    result: Name_Snapshot;
    result.descriptor = map.*;
    result.owner = context.default_allocator;
    result.keys = NewArray(map.keys.count, string, allocator = result.owner);
    result.values = NewArray(map.values.count, *void, allocator = result.owner);
    result.occupied = NewArray(map.occupied.count, bool, allocator = result.owner);
    assert(result.keys.data && result.values.data && result.occupied.data);
    for map.keys result.keys[it_index] = it;
    for map.values result.values[it_index] = it;
    for map.occupied result.occupied[it_index] = it;
    return result;
}

free_name_snapshot :: (snapshot: Name_Snapshot) {
    free(snapshot.keys.data, snapshot.owner);
    free(snapshot.values.data, snapshot.owner);
    free(snapshot.occupied.data, snapshot.owner);
}

assert_names_unchanged :: (map: *Name_Map, snapshot: Name_Snapshot) {
    old := snapshot.descriptor;
    assert(map.count == old.count && map.allocator.proc == old.allocator.proc && map.allocator.data == old.allocator.data);
    assert(map.keys.data == old.keys.data && map.keys.count == old.keys.count);
    assert(map.values.data == old.values.data && map.values.count == old.values.count);
    assert(map.occupied.data == old.occupied.data && map.occupied.count == old.occupied.count);
    for map.keys {
        assert(it.data == snapshot.keys[it_index].data && it.count == snapshot.keys[it_index].count);
        assert(map.values[it_index] == snapshot.values[it_index]);
        assert(map.occupied[it_index] == snapshot.occupied[it_index]);
    }
}

fill_names :: (map: *Name_Map, values: [] s64) {
    for NAME_MAP_KEYS {
        values[it_index] = it_index + 1;
        assert(map_set(map, it, *values[it_index]));
    }
    assert(map.count == map.keys.count / 2, "fixture did not reach the actual growth threshold");
    mask := cast(u64) (map.keys.count - 1);
    assert((hash_name(NAME_MAP_KEYS[0]) & mask) == (hash_name(NAME_MAP_KEYS[1]) & mask));
    assert((hash_name(NAME_MAP_KEYS[1]) & mask) == (hash_name(NAME_MAP_KEYS[2]) & mask));
}

test_name_duplicates_and_disposal :: () {
    buckets: Allocation_Control;
    keys: Allocation_Control;
    buckets.base = context.default_allocator;
    keys.base = context.default_allocator;
    map: Name_Map;
    map.allocator = owner_for(*buckets);
    key_owner := owner_for(*keys);
    values: [32] s64;
    fill_names(*map, values);
    allocations := buckets.allocations;
    stored_slot_found, stored_slot := find_name_slot(*map, NAME_MAP_KEYS[0]);
    assert(stored_slot_found);
    stored_key := map.keys[stored_slot];
    old_value := values[0];
    replacement_literal: s64 = 901;
    replacement_first: s64 = 902;
    replacement_second: s64 = 903;
    replacement_repeat: s64 = 904;
    old_keys := map.keys.data;
    old_values := map.values.data;
    old_capacity := map.keys.count;
    old_frees := buckets.frees;
    assert(map_set(*map, NAME_MAP_KEYS[0], *replacement_literal));
    value, found := map_find(*map, NAME_MAP_KEYS[0]);
    assert(found && value == *replacement_literal && (cast(*s64) value).* == 901);
    assert(map.keys[stored_slot].data == stored_key.data && map.count == 32);
    assert(map.keys.data == old_keys && map.values.data == old_values && map.keys.count == old_capacity);
    assert(buckets.frees == old_frees && values[0] == old_value);
    assert(buckets.allocations == allocations && map.count == 32);
    first := copy_string(NAME_MAP_KEYS[0], key_owner);
    assert(first.data && is_live(*keys, first.data));
    allocations_before_copy := keys.allocations;
    second := copy_string(NAME_MAP_KEYS[0], key_owner);
    assert(second.data && second.data != first.data && keys.allocations == allocations_before_copy + 1);
    assert(map_set(*map, first, *replacement_first));
    value, found = map_find(*map, first);
    assert(found && value == *replacement_first && (cast(*s64) value).* == 902);
    assert(map.keys[stored_slot].data == stored_key.data && map.count == 32);
    assert(map.keys.data == old_keys && map.values.data == old_values && map.keys.count == old_capacity);
    assert(buckets.allocations == allocations && buckets.frees == old_frees);
    assert(map_set(*map, second, *replacement_second));
    value, found = map_find(*map, second);
    assert(found && value == *replacement_second && (cast(*s64) value).* == 903);
    assert(map.keys[stored_slot].data == stored_key.data && map.count == 32);
    assert(map.keys.data == old_keys && map.values.data == old_values && map.keys.count == old_capacity);
    assert(buckets.allocations == allocations && buckets.frees == old_frees);
    assert(map_set(*map, first, *replacement_repeat), "same-pointer borrowed duplicate failed");
    value, found = map_find(*map, first);
    assert(found && value == *replacement_repeat && (cast(*s64) value).* == 904);
    assert(is_live(*keys, first.data) && is_live(*keys, second.data));
    assert(map.keys[stored_slot].data == stored_key.data && map.keys[stored_slot].count == stored_key.count);
    assert(buckets.allocations == allocations && map.count == 32);
    assert(values[0] == old_value);
    assert(map.keys.data == old_keys && map.values.data == old_values && map.keys.count == old_capacity);
    assert(buckets.frees == old_frees);
    assert(map.allocator.proc == controlled_allocator_proc && map.allocator.data == *buckets);
    assert(map_set(*map, NAME_MAP_KEYS[1], null));
    value, found = map_find(*map, NAME_MAP_KEYS[1]);
    assert(found && value == null);
    dispose_name_map(*map);
    assert_released(*buckets);
    assert(is_live(*keys, first.data) && is_live(*keys, second.data));
    free(first.data, key_owner);
    free(second.data, key_owner);
    assert_released(*keys);
    _, found = map_find(*map, "valid literal after owner end");
    assert(!found, "cleared table consulted released backing");
}

test_name_growth_failure :: (fail_at: s64) {
    buckets: Allocation_Control;
    keys: Allocation_Control;
    buckets.base = context.default_allocator;
    keys.base = context.default_allocator;
    map: Name_Map;
    map.allocator = owner_for(*buckets);
    key_owner := owner_for(*keys);
    values: [32] s64;
    fill_names(*map, values);
    keys.fail_at = keys.allocations + 1;
    failed_key := copy_string("prepared-failure", key_owner);
    assert(!failed_key.data);
    keys.fail_at = 0;
    prepared := copy_string("prepared-new-key", key_owner);
    assert(prepared.data && is_live(*keys, prepared.data));
    before := snapshot_names(*map);
    defer free_name_snapshot(before);
    old_live := buckets.live_pointers;
    buckets.allocations = 0;
    buckets.fail_at = fail_at;
    new_value: s64 = 77;
    assert(!map_set(*map, prepared, *new_value));
    assert(buckets.allocations == fail_at);
    assert_names_unchanged(*map, before);
    for buckets.live_pointers assert(it == old_live[it_index], "candidate failure changed the exact live-pointer set");
    assert(is_live(*keys, prepared.data));
    _, missing_found := map_find(*map, prepared);
    assert(!missing_found);
    buckets.fail_at = 0;
    assert(map_set(*map, prepared, *new_value));
    value, found := map_find(*map, prepared);
    assert(found && (cast(*s64) value).* == 77);
    for NAME_MAP_KEYS {
        value, found = map_find(*map, it);
        assert(found && (cast(*s64) value).* == it_index + 1);
    }
    dispose_name_map(*map);
    assert_released(*buckets);
    assert(is_live(*keys, prepared.data));
    free(prepared.data, key_owner);
    assert_released(*keys);
}

address_keys :: (base: *u8, capacity: s64) -> [32] *void {
    seen: [128] *void;
    result: [32] *void;
    mask := cast(u64) (capacity - 1);
    for i: 1..2047 {
        candidate := cast(*void) (base + i);
        slot := cast(s64) (hash_address(candidate) & mask);
        if seen[slot] {
            result[0] = seen[slot];
            result[1] = candidate;
            break;
        }
        seen[slot] = candidate;
    }
    assert(result[0] && result[1]);
    count := 2;
    for i: 0..2047 {
        if count == result.count break;
        candidate := cast(*void) (base + i);
        if candidate == result[0] || candidate == result[1] continue;
        result[count] = candidate;
        count += 1;
    }
    assert(count == result.count);
    return result;
}

test_address_growth_failure :: (fail_at: s64) {
    buckets: Allocation_Control;
    buckets.base = context.default_allocator;
    map: Address_Map;
    map.allocator = owner_for(*buckets);
    assert(!map_set(*map, null, null));
    assert(map.allocator.data == *buckets && !map.keys.count && !buckets.allocations);
    bytes: [2048] u8;
    values: [32] s64;
    base := cast(*u8) *bytes;
    assert(map_set(*map, base, null));
    keys := address_keys(base, map.keys.count);
    // Replace the seed with the first key so exactly 32 distinct keys fill it.
    dispose_address_map(*map);
    for keys {
        values[it_index] = it_index + 1;
        assert(map_set(*map, it, ifx it_index == 1 then null else cast(*void) *values[it_index]));
    }
    assert(map.count == map.keys.count / 2);
    old := map;
    old_keys := NewArray(map.keys.count, *void, allocator = context.default_allocator);
    old_values := NewArray(map.values.count, *void, allocator = context.default_allocator);
    defer free(old_keys.data, context.default_allocator);
    defer free(old_values.data, context.default_allocator);
    assert(old_keys.data && old_values.data);
    for map.keys old_keys[it_index] = it;
    for map.values old_values[it_index] = it;
    old_live := buckets.live_pointers;
    buckets.allocations = 0;
    buckets.fail_at = fail_at;
    extra: s64 = 88;
    assert(map_visit(*map, *extra) == .FAILED);
    assert(buckets.allocations == fail_at);
    buckets.allocations = 0;
    assert(!map_set(*map, *extra, *extra));
    assert(buckets.allocations == fail_at);
    assert(map.count == old.count && map.keys.data == old.keys.data && map.values.data == old.values.data);
    assert(map.keys.count == old.keys.count && map.values.count == old.values.count);
    assert(map.allocator.proc == old.allocator.proc && map.allocator.data == old.allocator.data);
    for map.keys {
        assert(it == old_keys[it_index] && map.values[it_index] == old_values[it_index]);
    }
    for buckets.live_pointers assert(it == old_live[it_index]);
    buckets.fail_at = 0;
    assert(map_set(*map, *extra, *extra));
    value, found := map_find(*map, *extra);
    assert(found && value == *extra);
    for keys {
        value, found = map_find(*map, it);
        assert(found);
        if it_index == 1 assert(value == null);
        else assert((cast(*s64) value).* == it_index + 1);
    }
    allocations := buckets.allocations;
    old_value := values[0];
    replacement: s64 = 902;
    count_before := map.count;
    keys_before := map.keys.data;
    values_before := map.values.data;
    capacity_before := map.keys.count;
    frees_before := buckets.frees;
    assert(map_set(*map, keys[0], *replacement));
    assert(map_visit(*map, keys[0]) == .REPEAT);
    value, found = map_find(*map, keys[0]);
    assert(found && value == *replacement && (cast(*s64) value).* == 902);
    assert(values[0] == old_value && map.count == count_before);
    assert(map.keys.data == keys_before && map.values.data == values_before && map.keys.count == capacity_before);
    assert(buckets.allocations == allocations && buckets.frees == frees_before);
    assert(map.allocator.proc == controlled_allocator_proc && map.allocator.data == *buckets);
    assert(!map_set(*map, null, null));

    clear_address_map(*map);
    assert(map.count == 0 && map.keys.data == keys_before && map.values.data == values_before);
    for map.keys assert(!it && !map.values[it_index]);
    assert(map_visit(*map, null) == .FAILED);
    assert(map_visit(*map, keys[0]) == .NEW);
    assert(map_visit(*map, keys[0]) == .REPEAT && map.count == 1);
    value, found = map_find(*map, keys[0]);
    assert(found && !value);
    assert(buckets.allocations == allocations && buckets.frees == frees_before);
    dispose_address_map(*map);
    assert_released(*buckets);
}

test_fixed_owner_and_reset :: () {
    original := context.allocator;
    defer context.allocator = original;
    first: Allocation_Control;
    second: Allocation_Control;
    first.base = context.default_allocator;
    second.base = context.default_allocator;
    context.allocator = owner_for(*first);
    names: Name_Map;
    names.allocator = context.allocator;
    addresses: Address_Map;
    addresses.allocator = context.allocator;
    values: [32] s64;
    fill_names(*names, values);
    bytes: [2048] u8;
    assert(map_set(*addresses, cast(*u8) *bytes, null));
    keys := address_keys(cast(*u8) *bytes, addresses.keys.count);
    dispose_address_map(*addresses);
    for keys assert(map_set(*addresses, it, null));
    context.allocator = owner_for(*second);
    owned_key := copy_string("later-owner-key", context.allocator);
    assert(owned_key.data != null);
    assert(map_set(*names, owned_key, null));
    extra: s64 = 44;
    assert(map_set(*addresses, *extra, *extra));
    assert(second.allocations == 1 && is_live(*second, owned_key.data));
    dispose_name_map(*names);
    dispose_address_map(*addresses);
    assert_released(*first);
    assert(is_live(*second, owned_key.data));
    assert(names.allocator.data == *first && addresses.allocator.data == *first);
    assert(map_set(*names, "reset reuse", null));
    assert(map_set(*addresses, *extra, null));
    assert(second.allocations == 1);
    dispose_name_map(*names);
    dispose_address_map(*addresses);
    assert_released(*first);
    free(owned_key.data, owner_for(*second));
    assert_released(*second);
}

main :: () -> s32 {
    capacity, valid := capacity_for_growth(0, size_of(*void), size_of(*void));
    assert(valid && capacity > 0);
    _, valid = capacity_for_growth(S64_MAX, size_of(*void), size_of(*void));
    assert(!valid);
    _, valid = capacity_for_growth(0, S64_MAX, 1);
    assert(!valid);
    test_name_duplicates_and_disposal();
    for fail_at: 1..3 test_name_growth_failure(fail_at);
    for fail_at: 1..2 test_address_growth_failure(fail_at);
    test_fixed_owner_and_reset();
    print("binding maps passed\n");
    return 0;
}

#run { assert(main() == 0); }
