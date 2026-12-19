// Consumes generated_cast.jai and calls its C and C++ provider functions.
#import "Basic";
#load "generated_cast.jai";
#assert VALUE_SUBTRACT == 6;
#assert VALUE_ADD == 11;
#assert VALUE_MULTIPLY == 18;
#assert FORWARD_CAST == 11;
#assert SYSTEM_CAST == 13;
#assert SIZE_CAST == 17;
#assert POINTER_CAST == null;
#assert MUTATED_CAST == 19;
#assert REPLACED_CAST == 29;
#assert type_of(REPLACED_CAST) == Other_Count;
#assert REPLACEMENT_MEMBER_ALIAS == 9;
#assert type_of(MUTATED_CAST) == Other_Count;
#assert type_of(SYSTEM_CAST) == System_Count;
#assert type_of(SIZE_CAST) == System_Size;
#assert SYSTEM_TYPE_CHAIN == System_Count;
#assert STANDARD_COUNT_CAST == 43;
#assert STANDARD_SIZE_CAST == 47;
#assert STANDARD_SIGNED_CAST == 53;
#assert STANDARD_CHAR_CAST == 59;
#assert size_of(type_of(STANDARD_CHAR_CAST)) == 1;
#assert STANDARD_LONG_CAST == 61;
#assert STANDARD_SIGNED_SHORT_INT_CAST == 63;
#assert type_of(STANDARD_SIGNED_SHORT_INT_CAST) == s16;
#assert STANDARD_SIGNED_LONG_INT_CAST == 67;
#assert STANDARD_REORDERED_UNSIGNED_LONG_CAST == 69;
#assert STANDARD_SIGNED_LONG_LONG_INT_CAST == 71;
#if OS == .WINDOWS {
    #assert type_of(STANDARD_LONG_CAST) == s32;
    #assert type_of(STANDARD_SIGNED_LONG_INT_CAST) == s32;
    #assert type_of(STANDARD_REORDERED_UNSIGNED_LONG_CAST) == u32;
} else {
    #assert type_of(STANDARD_LONG_CAST) == s64;
    #assert type_of(STANDARD_SIGNED_LONG_INT_CAST) == s64;
    #assert type_of(STANDARD_REORDERED_UNSIGNED_LONG_CAST) == u64;
}
#assert type_of(STANDARD_SIGNED_LONG_LONG_INT_CAST) == s64;
#assert STANDARD_KEYWORD_CAST == 59;
#assert type_of(STANDARD_KEYWORD_CAST) == u64;
#assert STANDARD_POINTER_CAST == null;
#assert type_of(STANDARD_POINTER_CAST) == *u32;
#assert STANDARD_FLOAT_KEYWORD_CAST == 2.5;
#assert type_of(STANDARD_FLOAT_KEYWORD_CAST) == float;
#assert STANDARD_DOUBLE_KEYWORD_CAST == 4.5;
#assert type_of(STANDARD_DOUBLE_KEYWORD_CAST) == float64;
#assert STANDARD_TYPE_ALIAS == size_t;
#assert SYNTHETIC_ALIAS_CAST == 61;
#assert type_of(SYNTHETIC_ALIAS_CAST) == Base_Count;
#assert CAST_RECORD_POINTER_CAST == null;
#assert CAST_ENUM_POINTER_CAST == null;
#assert CAST_ENUM_TYPE == .CAST_STATE_READY;
#assert type_of(CAST_RECORD_POINTER_CAST) == Cast_Record_Pointer_Alias;
#assert type_of(CAST_ENUM_POINTER_CAST) == Cast_State_Pointer;
#assert type_of(CAST_ENUM_TYPE) == Cast_State;
#assert CAST_ARRAY3_POINTER_CAST == null;
#assert type_of(CAST_ARRAY3_POINTER_CAST) == Cast_Array3_Pointer;

#assert size_of(Cast_Bit_Straddling) == 9;
#assert size_of(Cast_Packed_Field) == 6;
#assert align_of(Cast_Packed_Field) == 1;
#assert size_of(Cast_Omitted_Double) == 16;
#assert align_of(Cast_Omitted_Double) == 8;
#assert size_of(Cast_Aligned_Field) == 32;
#assert align_of(Cast_Aligned_Field) == 16;
#assert size_of(Cast_Int_Reference) == 8;
#assert align_of(Cast_Int_Reference) == 8;
#assert size_of(Cast_Aligned_Reference) == 8;
#assert align_of(Cast_Aligned_Reference) == 8;
#assert size_of(Cast_Aligned_Reference_Object) == 32;
#assert align_of(Cast_Aligned_Reference_Object) == 32;
#assert size_of(Cast_Reference_Record) == 32;
#assert align_of(Cast_Reference_Record) == 8;
#assert size_of(Cast_Forward_Reference_Holder) == 16;
#assert align_of(Cast_Forward_Reference_Holder) == 8;

#run {
    // The aligned outer record exposes the packed fields through its view.
    #assert size_of(Cast_Bit_Separator) == 12 && align_of(Cast_Bit_Separator) == 4;
    separated: Cast_Bit_Separator;
    info := type_info(type_of(separated.view));
    has_first := false;
    has_second := false;
    for info.members {
        if it.name == "first" has_first = it.offset_in_bytes == 0;
        if it.name == "second" has_second = it.offset_in_bytes == 8;
    }
    assert(has_first && has_second);
}
#run {
    info := cast(*Type_Info_Struct) type_info(Cast_Reference_Record);
    offsets: [4] s64 = .[-1, -1, -1, -1];
    for info.members {
        if it.name == "direct" offsets[0] = it.offset_in_bytes;
        if it.name == "typedefd" offsets[1] = it.offset_in_bytes;
        if it.name == "aligned_direct" offsets[2] = it.offset_in_bytes;
        if it.name == "aligned_typedefd" offsets[3] = it.offset_in_bytes;
    }
    assert(offsets[0] == 0 && offsets[1] == 8);
    assert(offsets[2] == 16 && offsets[3] == 24);
}
#run {
    info := cast(*Type_Info_Struct) type_info(Cast_Forward_Reference_Holder);
    direct_offset := -1;
    typedef_offset := -1;
    for info.members {
        if it.name == "direct" direct_offset = it.offset_in_bytes;
        if it.name == "typedef_chain" typedef_offset = it.offset_in_bytes;
    }
    assert(direct_offset == 0 && typedef_offset == 8);
}
main :: () {
    overlap: Cast_Bit_Overlap;
    cast_bit_overlap_write(*overlap, 5, 0xa4);
    assert(get_bits(overlap) == 5 && overlap.tail == 0xa4);
    set_bits(*overlap, 2);
    assert(cast_bit_overlap_read(*overlap) == 2 && overlap.tail == 0xa4);

    wide: Cast_Bit_Wide;
    cast_bit_wide_write(*wide, 0x1abcd, 0x72);
    assert(get_value(wide) == 0x1abcd && wide.tail == 0x72);
    set_value(*wide, 0x12345);
    assert(cast_bit_wide_read(*wide) == 0x12345 && wide.tail == 0x72);

    units: Cast_Bit_Units;
    cast_bit_units_write(*units, 0x12345678, 0x9abcdef0);
    assert(get_first(units) == 0x12345678);
    assert(get_second(units) == 0x9abcdef0);
    assert(cast_bit_units_read(*units) == (0x12345678 ^ 0x9abcdef0));

    signed_bits: Cast_Bit_Signed;
    cast_bit_signed_write(*signed_bits);
    assert(get_negative(signed_bits) == -1);
    assert(get_single(signed_bits) == -1);

    packed_field: Cast_Packed_Field;
    cast_packed_field_write(*packed_field);
    assert(
        packed_field.first == 3
            && packed_field.value == 0x12345678
            && packed_field.last == 7
            && cast_packed_field_read(*packed_field) == 0x12345678
    );

    retyped: Cast_Retyped_Signed;
    retyped.value = -17;
    assert(cast_retyped_signed(retyped) == -17);

    omitted_double: Cast_Omitted_Double;
    omitted_double.visible = 7;
    omitted_result := cast_omitted_double_roundtrip(omitted_double);
    assert(omitted_result.visible == 17);

    anonymous: Cast_Anonymous_Outer;
    cast_anonymous_write(*anonymous);
    assert(anonymous.tag == 0x12345678);
    assert(get_low(anonymous.view) == 5);
    assert(get_high(anonymous.view) == 19);
    set_high(*anonymous.view, 3);
    assert(cast_anonymous_read(*anonymous) == (5 | (3 << 3)));

    straddling: Cast_Bit_Straddling;
    wide_value: u64 = 0xfedcba9876543210;
    assert(cast_bit_straddling_size() == 9);
    assert(cast_bit_straddling_size() == size_of(Cast_Bit_Straddling));
    cast_bit_straddling_write(*straddling, wide_value);
    assert(get_prefix(straddling) == 5 && get_wide(straddling) == wide_value);
    set_wide(*straddling, 0x0123456789abcdef);
    assert(
        get_prefix(straddling) == 5
            && get_wide(straddling) == 0x0123456789abcdef
            && cast_bit_straddling_read(*straddling) == 0x0123456789abcdef
    );

    separated: Cast_Bit_Separator;
    separated.first = 1.5;
    separated.second = 2.5;
    assert(cast_bit_separator_read(*separated) == 4);

    packet_storage: [2] u64;
    packet := cast(*Cast_Flexible_Packet) *packet_storage;
    packet.length = 1;
    get_payload_data(packet).* = 0x5a;
    assert(cast_packet_byte(packet, 0) == 0x5a);

    aligned_field: Cast_Aligned_Field;
    cast_aligned_field_write(*aligned_field, 0x1234);
    assert(aligned_field.first == 3 && aligned_field.value == 0x1234);
    assert(aligned_field.last == 7 && cast_aligned_field_read(*aligned_field) == 0x1234);

    reference_value: s32 = 31;
    assert(cast_reference_roundtrip(*reference_value) == 33);
    assert(reference_value == 33);
    record_reference: Cast_Record;
    record_reference.value = 10;
    assert(cast_record_reference_roundtrip(*record_reference) == 13);
    assert(record_reference.value == 13);
    typedef_reference_value: s32 = 41;
    assert(cast_typedef_reference_roundtrip(*typedef_reference_value) == 45);
    assert(typedef_reference_value == 45);

    aligned_reference_object: Cast_Aligned_Reference_Object;
    aligned_reference_object.values[0] = 50;
    assert(cast_aligned_reference_roundtrip(*aligned_reference_object) == 51);
    assert(aligned_reference_object.values[0] == 51);
    typedef_aligned_reference_object: Cast_Aligned_Reference_Object;
    typedef_aligned_reference_object.values[0] = 60;
    assert(
        cast_typedef_aligned_reference_roundtrip(*typedef_aligned_reference_object)
            == 62
    );
    assert(typedef_aligned_reference_object.values[0] == 62);

    reference_direct: s32 = 10;
    reference_typedefd: s32 = 20;
    reference_aligned_direct: Cast_Aligned_Reference_Object;
    reference_aligned_direct.values[0] = 30;
    reference_aligned_typedefd: Cast_Aligned_Reference_Object;
    reference_aligned_typedefd.values[0] = 40;
    reference_record: Cast_Reference_Record;
    reference_record.direct = *reference_direct;
    reference_record.typedefd = *reference_typedefd;
    reference_record.aligned_direct = *reference_aligned_direct;
    reference_record.aligned_typedefd = *reference_aligned_typedefd;
    assert(cast_reference_record_roundtrip(*reference_record) == 110);
    assert(reference_direct == 11 && reference_typedefd == 22);
    assert(reference_aligned_direct.values[0] == 33);
    assert(reference_aligned_typedefd.values[0] == 44);

    incomplete_direct: s32 = 71;
    incomplete_alias_target: s32 = 82;
    incomplete_reference_holder: Cast_Forward_Reference_Holder;
    incomplete_reference_holder.direct =
        cast(*Cast_Forward_Reference_Target) *incomplete_direct;
    incomplete_reference_holder.typedef_chain =
        cast(*Cast_Forward_Reference_Target) *incomplete_alias_target;
    assert(cast_forward_reference_holder_roundtrip(
        *incomplete_reference_holder,
        cast(*void) *incomplete_direct,
        cast(*void) *incomplete_alias_target,
    ) == 1);
    #if OS == .WINDOWS {
        assert(cast_wchar_roundtrip(cast(u16) 0xfffe) == 0xffff);
    } else {
        assert(cast_wchar_roundtrip(-2) == -1);
    }
    #if OS == .LINUX && CPU == .X64 {
        assert(cast_sysv_roundtrip(12) == 15);
    }
    matrix: [2][3] s32;
    matrix[0][2] = 29;
    matrix[1][2] = 67;
    assert(cast_pointer_to_array(*matrix[0], 1, 2) == 67);
    assert(cast_multidimensional_parameter(*matrix[0], 1, 2) == 67);

    print(
        "cast values % % % % % % %",
        VALUE_SUBTRACT, VALUE_MULTIPLY, SYSTEM_CAST, SIZE_CAST, MUTATED_CAST,
        cast_char_roundtrip(cast(s8) -7), cast_long_roundtrip(13),
    );
}
