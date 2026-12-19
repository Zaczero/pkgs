// Exercise each fresh binding against the fixture archive. The selected C ABI
// uses signed char; convert only at the boundary with Jai byte strings.

#import "Basic";
#load "generated.jai";

#assert type_of(FIX_STATUS_ALIAS_CHAIN) == Fixture_Status;
#assert FIX_STATUS_ALIAS_CHAIN == Fixture_Status.READY;
#assert type_of(FIX_STATUS_LITERAL_ALIAS) == Fixture_Status;
#assert FIX_STATUS_LITERAL_ALIAS == Fixture_Status.READY;
#assert type_of(FIX_PREBOUND_STATUS_ALIAS) == Fixture_Status;
#assert FIX_PREBOUND_STATUS_ALIAS == Fixture_Status.READY;
#assert type_of(FIX_STATUS_HOLDER_LITERAL) == Fix_Status_Holder;
#assert FIX_STATUS_HOLDER_LITERAL.status == Fixture_Status.READY;
#assert type_of(FIX_OTHER_STATUS_ALIAS) == Fix_Other_Status;
#assert type_of(FIX_STATUS_ALIAS_CHAIN) != type_of(FIX_OTHER_STATUS_ALIAS);
#assert FIX_COMPARE_ALIAS_CHAIN == Fix_Compare;
#assert FIX_COMPARE_DATA_ALIAS_CHAIN == Fix_Compare_With_Data;
#assert FIX_RECORD_TYPE_ALIAS_CHAIN == Fix_Record;
#assert size_of(FIX_RECORD_TYPE_ALIAS_CHAIN) == size_of(Fix_Record);
#assert FIX_SHARED_ROOT == 13;
#assert FIX_RAW_BASE == 5;
#assert FIX_RAW_DERIVED == 6;
#assert FIX_ANON_STATUS_ALIAS == 23;
#assert FIX_CAST_VALUE_ALIAS == FIX_VERSION_MAJOR;
#assert type_of(FIX_VERSION_MAJOR) == s32;
#assert type_of(FIX_MASK) == u32;
#assert type_of(FIX_FLOAT32_ROUNDING) == float;
#assert type_of(FIX_FLOAT64_NEGATIVE_ZERO) == float64;
#assert type_of(FIX_FLOAT_ALIAS) == Fix_Float;
#assert FIX_UNSIGNED_WRAP == 0;
FIXTURE_ALIAS_RUN_STATUS :: #run cast(s32) FIX_STATUS_ALIAS_CHAIN;
#assert FIXTURE_ALIAS_RUN_STATUS == 0;

compare_ints :: (left: *void, right: *void) -> s32 #c_call {
    a := (cast(*s32) left).*;
    b := (cast(*s32) right).*;
    if a < b return -1;
    if a > b return 1;
    return 0;
}

compare_with_data_impl :: (left: *s32, right: *s32, user_data: *void) -> s32 #c_call {
    bias := (cast(*s32) user_data).*;
    return left.* + bias - right.*;
}

reject_overflow :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    return null;
}

check_format_wrapper :: () {
    payload: [8192] u8;
    memset(payload.data, #char "a", payload.count);
    text := string.{payload.count, payload.data};
    buffer: [8200] u8;
    written := format(xx buffer.data, buffer.count, "%:%", text, "%s");
    assert(written == text.count + 3 && buffer[written] == 0);
    assert(to_string(buffer.data, text.count) == text);
    assert(to_string(buffer.data + text.count) == ":%s");
    written = format(xx buffer.data, buffer.count, "");
    assert(written == 0 && buffer[0] == 0);

    // Deny both short-result flattening and long-result builder growth.
    storage: Temporary_Storage_Paged_Alloc;
    storage.overflow_allocator = .{reject_overflow, null};
    previous := context.temporary_storage;
    context.temporary_storage = *storage.base;
    copy := temp_c_string("text");
    short_count := format(xx buffer.data, buffer.count, "text");
    buffer[0] = 1;
    long_count := format(xx buffer.data, buffer.count, "%", text);
    context.temporary_storage = previous;
    assert(copy == null);
    assert(short_count == 0 && long_count == 0 && buffer[0] == 0);
}

main :: () {
    assert(FIX_UNSIGNED_WRAP == unsigned_wrap_oracle());
    assert(FIX_UNSIGNED_HIGH == unsigned_high_oracle());
    assert(FIX_SIGNED_MIN == signed_min_oracle());
    assert(FIX_FLOAT_HEX == float_hex_oracle());
    assert(FIX_FLOAT_ALIAS == float_alias_oracle());
    assert(FIX_FLOAT32_ROUNDING == float32_rounding_oracle());
    negative_zero: float64 = FIX_FLOAT64_NEGATIVE_ZERO;
    assert((cast(*u64) *negative_zero).* == float64_negative_zero_bits());
    assert(FIX_CHAR_NEWLINE == char_newline_oracle());
    assert(FIX_CHAR_HEX == char_hex_oracle());
    assert(string_joined_matches(xx FIX_STRING_JOINED.data) != 0);
    assert(FIX_STRING_EMPTY.count == 0);
    print("add %\n", add(2, 3));
    print("record size % %\n", record_size(), size_of(Fix_Record));
    record: FIX_RECORD_TYPE_ALIAS_CHAIN;
    fill_record(*record, 77, "hello");
    print("record % % % % %\n", record.tag, record.id, to_string(cast(*u8) record.name.data), record.status, record.as_float);
    print("position % % %\n", record.position.x, record.position.y, record.position.z);
    print("check % % %\n", check(0, .NONE), check(1, .READ), check(1, .READ | .WRITE));
    values := float64.[1.5, 2.5, 3.0];
    print("sum %\n", sum(values.data, xx values.count));
    vector := vec3_make(1, 2, 3);
    vec3_scale(*vector, 2);
    print("vector % % %\n", vector.x, vector.y, vector.z);
    numbers := s32.[9, 4, 7, 1, 8];
    compare: FIX_COMPARE_ALIAS_CHAIN = compare_ints;
    print("sort_first %\n", sort_first(numbers.data, xx numbers.count, compare));
    compare_data: FIX_COMPARE_DATA_ALIAS_CHAIN = cast(Fix_Compare_With_Data) compare_with_data_impl;
    bias: s32 = 3;
    print("callback data %\n", compare_with_data(4, 9, compare_data, *bias));
    bytes: [8] u8;
    key(bytes.data);
    print("key % %\n", bytes[1], bytes[7]);
    check_format_wrapper();
    buffer: [64] u8;
    written := format(xx buffer.data, buffer.count, "% and %", 12, "text");
    print("format % %\n", written, to_string(buffer.data));
    opaque := opaque_create();
    print("opaque %\n", opaque != null);
    opaque_destroy(opaque);
    print("global %\n", global_counter);
    print("macros % % % % % % %\n", FIX_VERSION_MAJOR, FIX_VERSION_MINOR, FIX_NAME, FIX_MASK, FIX_SHIFTED, FIX_VERSION_ALIAS, FIX_SCALE);
    print("aliases % % % %\n", cast(s32) FIX_STATUS_ALIAS_CHAIN, FIX_SHARED_ROOT, cast(s32) FIX_OTHER_STATUS_ALIAS, FIX_ANON_STATUS_ALIAS);
    print("status alias %\n", status_roundtrip(FIX_STATUS_ALIAS_CHAIN));
    print("literal status %\n", FIX_STATUS_HOLDER_LITERAL.status);
    bits: Fix_Bits;
    set_enabled(*bits, true);
    set_level(*bits, 5);
    set_mode(*bits, 9);
    // Inspect the physical first byte independently of the generated accessors.
    print("bits % % % %\n", get_enabled(bits), get_level(bits), get_mode(bits), (cast(*u8) *bits).*);
    print("sizes % % % % %\n", size_of(Fix_Aligned), size_of(Fix_Number), size_of(JaiPair), size_of(Fix_Packet), size_of(Fix_Packed));

    print("enum % % %\n", cast(s32) Fixture_Status.ERROR, Fix_Flags.WRITE, Fixture_Status.WARNING);
}
