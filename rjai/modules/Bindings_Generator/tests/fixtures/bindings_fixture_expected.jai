FIX_VERSION_MAJOR :: cast(s32) 2;
FIX_VERSION_MINOR :: cast(s32) 7;
FIX_NAME :: "fixture";
FIX_MASK :: cast(u32) 0xff00;
FIX_UNSIGNED_HIGH :: cast(u64) 0xffffffffffffffff;
FIX_SIGNED_MIN :: cast(s64) (-9223372036854775807 - 1);
FIX_SHIFTED :: cast(s32) 16;
FIX_VERSION_ALIAS :: FIX_VERSION_MAJOR;
FIX_STATUS_ALIAS :: Fixture_Status.READY;
FIX_STATUS_ALIAS_CHAIN :: (FIX_STATUS_ALIAS);
FIX_OTHER_STATUS_ALIAS :: Fix_Other_Status.FIX_OTHER_STATUS_VALUE;
FIX_ANON_STATUS_ALIAS :: FIX_ANON_STATUS_VALUE;
FIX_STATUS_LITERAL_ALIAS :: Fixture_Status.READY;

FIX_COMPARE_ALIAS :: Fix_Compare;
FIX_COMPARE_ALIAS_CHAIN :: (FIX_COMPARE_ALIAS);
FIX_COMPARE_DATA_ALIAS :: Fix_Compare_With_Data;
FIX_COMPARE_DATA_ALIAS_CHAIN :: (FIX_COMPARE_DATA_ALIAS);
FIX_RECORD_TYPE_ALIAS :: Fix_Record;
FIX_RECORD_TYPE_ALIAS_CHAIN :: (FIX_RECORD_TYPE_ALIAS);

FIX_CAST_VALUE_ALIAS :: cast(Fix_Handle) 0x2;
FIX_STATUS_HOLDER_LITERAL :: Fix_Status_Holder.{FIX_STATUS_ALIAS};

FIX_PREBOUND_STATUS_ALIAS :: Fixture_Status.READY;

FIX_SHARED_LEAF :: cast(s32) 5;
FIX_SHARED_LEFT :: cast(s32) 6;
FIX_SHARED_RIGHT :: cast(s32) 7;
FIX_SHARED_ROOT :: cast(s32) 13;
FIX_RAW_BASE :: cast(u64) 5;
FIX_RAW_DERIVED :: cast(u64) 0x6;
FIX_SCALE :: cast(float32) 0h3fc00000;
FIX_FLOAT_ALIAS :: cast(Fix_Float) 0h3fa00000;
FIX_UNSIGNED_WRAP :: cast(u32) 0x0;
FIX_FLOAT_HEX :: cast(float32) 0h40400000;
FIX_FLOAT32_ROUNDING :: cast(float32) 0h3f800001;
FIX_FLOAT64_NEGATIVE_ZERO :: cast(float64) 0h8000000000000000;
FIX_CHAR_NEWLINE :: cast(s32) #char "\n";
FIX_CHAR_HEX :: cast(s32) #char "A";
FIX_STRING_JOINED :: "fixture string";
FIX_STRING_EMPTY :: "";

JAI_C_MAGIC :: cast(s32) 42;

// Every value the fixture library reports.
Fixture_Status :: enum s32 {
    READY   :: 0;
    WARNING :: 1;

    ERROR   :: -1;

    FIX_STATUS_OK      :: READY;
    FIX_STATUS_WARNING :: WARNING;

    FIX_STATUS_ERROR   :: ERROR;
}

Fix_Other_Status :: enum u32 {
    FIX_OTHER_STATUS_VALUE :: 0;
}

FIX_ANON_STATUS_VALUE :: 23;

Fix_Flags :: enum_flags u32 {
    NONE  :: 0x0;
    READ  :: 0x1;
    WRITE :: 0x2;

    FIX_FLAGS_NONE  :: NONE;
    FIX_FLAGS_READ  :: READ;
    FIX_FLAGS_WRITE :: WRITE;
}

Fix_Opaque :: struct {}

Fix_Vec3 :: struct {
    x: float32;
    y: float32;
    z: float32;
}

Fix_Record :: struct {
    tag:       u8;
    id:        s64;
    position:  Fix_Vec3;
    name:      [16] s8;
    next:      *Fix_Record;
    union {
        as_int:   s32;
        as_float: float32;
    };
    status:    Fixture_Status;
    on_change: #type (record: *Fix_Record, reason: s32) -> void #c_call;
}

Fix_Status_Holder :: struct {
    status: Fixture_Status;
}

Fix_Number :: union {
    integer: s64;
    real:    float64;
}

Fix_Bits :: struct {
    #scope_module
    __bindings_generator_bit_byte_0: u8;
    #scope_export

    #scope_module
    _: [0] u8 #align 4; // Force Fix_Bits alignment to match the C/C++ equivalent
    #scope_export
}

set_enabled :: (fields: *Fix_Bits, value: bool) {
    if value fields.__bindings_generator_bit_byte_0 |= cast(u8)(1 << 0);
    else     fields.__bindings_generator_bit_byte_0 &= ~cast(u8)(1 << 0);
}
get_enabled :: (fields: Fix_Bits) -> bool {
    return (fields.__bindings_generator_bit_byte_0 & (1 << 0)) != 0;
}

set_level :: (fields: *Fix_Bits, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0xe)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0x7) << 1);
}
get_level :: (fields: Fix_Bits) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 1) & 0x7) << 0;
    return cast,no_check(u32) raw;
}

set_mode :: (fields: *Fix_Bits, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0xf0)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0xf) << 4);
}
get_mode :: (fields: Fix_Bits) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 4) & 0xf) << 0;
    return cast,no_check(u32) raw;
}

Fix_Aligned :: struct {
    bytes: [4] u8;

    #scope_module
    _:     [0] u8 #align 16; // Force Fix_Aligned alignment to match the C/C++ equivalent
    #scope_export
}

Fix_Packet :: struct {
    length:  u32;
    payload: [0] u8;
}

get_payload_data :: (fields: *Fix_Packet) -> *u8 {
    return cast(*u8) *fields.payload;
}

Fix_Packed :: struct {
    tag:   u8;
    value: u32 #align 1;
    extra: u16 #align 1;
}

Fix_Handle :: u32;
Fix_Float :: float32;
Fix_Compare :: #type (left: *void, right: *void) -> s32 #c_call;
Fix_Compare_With_Data :: #type,distinct #type (left: *s32, right: *s32, user_data: *void) -> s32 #c_call;

// Fix_Va_List :: va_list;

global_counter: s32 #elsewhere libbindings_fixture "fix_global_counter";
const_global: s32 #elsewhere libbindings_fixture "fix_const_global";

/* Adds two integers. */
add :: (left: s32, right: s32) -> s32 #foreign libbindings_fixture "fix_add";
record_size :: () -> u64 #foreign libbindings_fixture "fix_record_size";
fill_record :: (record: *Fix_Record, id: s64, name: *s8) #foreign libbindings_fixture "fix_fill_record";
check :: (handle: Fix_Handle, flags: Fix_Flags) -> Fixture_Status #foreign libbindings_fixture "fix_check";
status_roundtrip :: (status: Fixture_Status) -> Fixture_Status #foreign libbindings_fixture "fix_status_roundtrip";
sum :: (values: *float64, count: u64) -> float64 #foreign libbindings_fixture "fix_sum";
vec3_scale :: (vector: *Fix_Vec3, factor: float32) #foreign libbindings_fixture "fix_vec3_scale";
vec3_make :: (x: float32, y: float32, z: float32) -> Fix_Vec3 #foreign libbindings_fixture "fix_vec3_make";
sort_first :: (values: *s32, count: u64, compare: Fix_Compare) -> s32 #foreign libbindings_fixture "fix_sort_first";
compare_with_data :: (left: s32, right: s32, compare: Fix_Compare_With_Data, user_data: *void) -> s32 #foreign libbindings_fixture "fix_compare_with_data";
format_CFormat :: (buffer: *s8, size: u64, format: *s8, __args: ..Any) -> s32 #foreign libbindings_fixture "fix_format";
format :: (buffer: *s8, size: u64, format: string, __args: ..Any) -> s32 {
    __bindings_generator_Basic :: #import "Basic";
    return format_CFormat(buffer, size, "%s", __bindings_generator_Basic.tprint_c_string(format, ..__args));
} @PrintLike
key :: (key: *u8) #foreign libbindings_fixture "fix_key";
unsigned_wrap_oracle :: () -> u32 #foreign libbindings_fixture "fix_unsigned_wrap_oracle";
unsigned_high_oracle :: () -> u64 #foreign libbindings_fixture "fix_unsigned_high_oracle";
signed_min_oracle :: () -> s64 #foreign libbindings_fixture "fix_signed_min_oracle";
float_hex_oracle :: () -> float32 #foreign libbindings_fixture "fix_float_hex_oracle";
float_alias_oracle :: () -> float32 #foreign libbindings_fixture "fix_float_alias_oracle";
float32_rounding_oracle :: () -> float32 #foreign libbindings_fixture "fix_float32_rounding_oracle";
float64_negative_zero_bits :: () -> u64 #foreign libbindings_fixture "fix_float64_negative_zero_bits";
char_newline_oracle :: () -> s32 #foreign libbindings_fixture "fix_char_newline_oracle";
char_hex_oracle :: () -> s32 #foreign libbindings_fixture "fix_char_hex_oracle";
string_joined_matches :: (value: *s8) -> s32 #foreign libbindings_fixture "fix_string_joined_matches";
opaque_create :: () -> *Fix_Opaque #foreign libbindings_fixture "fix_opaque_create";
opaque_destroy :: (opaque: *Fix_Opaque) #foreign libbindings_fixture "fix_opaque_destroy";

JaiPair :: struct {
    tag:      u32;
    value:    float64;
    callback: #type (name: *s8, user: *void) -> s32 #c_call;
}

JaiArray :: struct {
    values: [4] s32;
}

JaiUnion :: union {
    integer: s32;
    real:    float64;
}

JaiBits :: struct {
    #scope_module
    __bindings_generator_bit_byte_0: u8;
    #scope_export

    #scope_module
    _: [0] u8 #align 4; // Force JaiBits alignment to match the C/C++ equivalent
    #scope_export
}

set_first :: (fields: *JaiBits, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0x7)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0x7) << 0);
}
get_first :: (fields: JaiBits) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 0) & 0x7) << 0;
    return cast,no_check(u32) raw;
}

set_second :: (fields: *JaiBits, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0xf8)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0x1f) << 3);
}
get_second :: (fields: JaiBits) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 3) & 0x1f) << 0;
    return cast,no_check(u32) raw;
}

JaiKind :: enum u32 {
    NONE :: 0;
    PAIR :: 3;

    JAI_KIND_NONE :: NONE;
    JAI_KIND_PAIR :: PAIR;
}

JaiCallback :: #type (pair: JaiPair, __args: ..Any) -> s32 #c_call;

#scope_file

#import "Basic"; // For assert

libbindings_fixture :: #library,no_dll "lib/libbindings_fixture";

__bindings_generator_HT :: #import "Hash_Table";
#run {
    // Expand Basic.assert once per diagnostic shape, not once per record.
    __bindings_generator_check_layout :: (valid: bool, failure: string, loc := #caller_location) {
        assert(valid, failure, loc = loc);
    }
    __bindings_generator_check_dimension :: (actual: s64, expected: s64, message: string, loc := #caller_location) {
        assert(actual == expected, message, actual, loc = loc);
    }
    __bindings_generator_row :: struct { name: string; offset, size: s64; }
    __bindings_generator_check_rows :: (info: *Type_Info_Struct, expected: []__bindings_generator_row, slots: []s64) -> string {
        // Match ordinary fields in order without allocating. Keep the original
        // indices for nested checks, even when constants precede a field.
        matched: s64;
        trailing: *Type_Info_Struct_Member;
        ordered := true;
        for * member, j: info.members {
            if member.flags & .CONSTANT continue;
            if matched == expected.count {
                if trailing { ordered = false; break; }
                trailing = member;
                continue;
            }
            row := expected[matched];
            if member.name != row.name { ordered = false; break; }
            if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                return tprint("% has an unexpected reflected offset or size.", row.name);
            slots[matched] = j;
            matched += 1;
        }
        // Allow one alignment-only tail, but still detect duplicate names.
        if ordered && matched == expected.count {
            if !trailing return "";
            duplicate := false;
            for expected if it.name == trailing.name { duplicate = true; break; }
            if !duplicate return "";
        }
        // Anonymous promotions and synthetic fields need a lookup by name.
        // Index only the expected names, counting duplicate matches as errors.
        by_name: __bindings_generator_HT.Table(string, s64);
        defer __bindings_generator_HT.deinit(*by_name);
        for row, i: expected { __bindings_generator_HT.table_add(*by_name, row.name, i); slots[i] = -1; }
        for * member, j: info.members {
            if member.flags & .CONSTANT continue;
            found, i := __bindings_generator_HT.table_find(*by_name, member.name);
            if !found continue;
            row := expected[i];
            if slots[i] >= 0 return tprint("% is duplicated in Type_Info.", row.name);
            if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                return tprint("% has an unexpected reflected offset or size.", row.name);
            slots[i] = j;
        }
        for slots if it < 0 return tprint("% is missing in Type_Info.", expected[it_index].name);
        return "";
    }
    {
        __bindings_generator_check_dimension(size_of(Fix_Vec3), 12, "Fix_Vec3 has size % instead of 12");
        __bindings_generator_check_dimension(align_of(Fix_Vec3), 4, "Fix_Vec3 has alignment % instead of 4");
        __bindings_generator_record_info_0 := cast(*Type_Info_Struct) type_info(Fix_Vec3);
        __bindings_generator_record_layout_valid_1 := true;
        __bindings_generator_record_layout_failure_2: string = "";
        __bindings_generator_member_slots_3: [3]s64;
        __bindings_generator_record_layout_failure_2 = __bindings_generator_check_rows(__bindings_generator_record_info_0, .[
            .{"x", 0, 4},
            .{"y", 4, 4},
            .{"z", 8, 4},
        ], __bindings_generator_member_slots_3);
        if __bindings_generator_record_layout_failure_2 __bindings_generator_record_layout_valid_1 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_1, __bindings_generator_record_layout_failure_2);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Record), 72, "Fix_Record has size % instead of 72");
        __bindings_generator_check_dimension(align_of(Fix_Record), 8, "Fix_Record has alignment % instead of 8");
        __bindings_generator_record_info_4 := cast(*Type_Info_Struct) type_info(Fix_Record);
        __bindings_generator_record_layout_valid_5 := true;
        __bindings_generator_record_layout_failure_6: string = "";
        __bindings_generator_member_slots_7: [7]s64;
        __bindings_generator_record_layout_failure_6 = __bindings_generator_check_rows(__bindings_generator_record_info_4, .[
            .{"tag", 0, 1},
            .{"id", 8, 8},
            .{"position", 16, 12},
            .{"name", 28, 16},
            .{"next", 48, 8},
            .{"status", 60, 4},
            .{"on_change", 64, 8},
        ], __bindings_generator_member_slots_7);
        if __bindings_generator_record_layout_failure_6 __bindings_generator_record_layout_valid_5 = false;
__bindings_generator_anonymous_record_count_8: s64 = 0;
for __bindings_generator_record_info_4.members {
    if it.flags & .CONSTANT continue;
    if it.offset_in_bytes == 56 && it.type.runtime_size == 4 && it.type.type == .STRUCT {
        __bindings_generator_anonymous_record_info_9 := cast(*Type_Info_Struct) it.type;
        __bindings_generator_anonymous_record_valid_10 := true;
        __bindings_generator_anonymous_record_failure_11: string = "";
        __bindings_generator_member_slots_12: [2]s64;
        __bindings_generator_anonymous_record_failure_11 = __bindings_generator_check_rows(__bindings_generator_anonymous_record_info_9, .[
            .{"as_int", 0, 4},
            .{"as_float", 0, 4},
        ], __bindings_generator_member_slots_12);
        if __bindings_generator_anonymous_record_failure_11 __bindings_generator_anonymous_record_valid_10 = false;
        if __bindings_generator_anonymous_record_valid_10 __bindings_generator_anonymous_record_count_8 += 1;
    }
}
if __bindings_generator_anonymous_record_count_8 == 0 {
    __bindings_generator_flattened_record_valid_13 := true;
    __bindings_generator_flattened_record_failure_14: string = "";
        __bindings_generator_member_slots_15: [2]s64;
        __bindings_generator_flattened_record_failure_14 = __bindings_generator_check_rows(__bindings_generator_record_info_4, .[
            .{"as_int", 56, 4},
            .{"as_float", 56, 4},
        ], __bindings_generator_member_slots_15);
        if __bindings_generator_flattened_record_failure_14 __bindings_generator_flattened_record_valid_13 = false;
    if !__bindings_generator_flattened_record_valid_13 {
        __bindings_generator_record_layout_valid_5 = false;
        __bindings_generator_record_layout_failure_6 = __bindings_generator_flattened_record_failure_14;
    }
}
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_5, __bindings_generator_record_layout_failure_6);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Status_Holder), 4, "Fix_Status_Holder has size % instead of 4");
        __bindings_generator_check_dimension(align_of(Fix_Status_Holder), 4, "Fix_Status_Holder has alignment % instead of 4");
        __bindings_generator_record_info_16 := cast(*Type_Info_Struct) type_info(Fix_Status_Holder);
        __bindings_generator_record_layout_valid_17 := true;
        __bindings_generator_record_layout_failure_18: string = "";
        __bindings_generator_member_slots_19: [1]s64;
        __bindings_generator_record_layout_failure_18 = __bindings_generator_check_rows(__bindings_generator_record_info_16, .[
            .{"status", 0, 4},
        ], __bindings_generator_member_slots_19);
        if __bindings_generator_record_layout_failure_18 __bindings_generator_record_layout_valid_17 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_17, __bindings_generator_record_layout_failure_18);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Number), 8, "Fix_Number has size % instead of 8");
        __bindings_generator_check_dimension(align_of(Fix_Number), 8, "Fix_Number has alignment % instead of 8");
        __bindings_generator_record_info_20 := cast(*Type_Info_Struct) type_info(Fix_Number);
        __bindings_generator_record_layout_valid_21 := true;
        __bindings_generator_record_layout_failure_22: string = "";
        __bindings_generator_member_slots_23: [2]s64;
        __bindings_generator_record_layout_failure_22 = __bindings_generator_check_rows(__bindings_generator_record_info_20, .[
            .{"integer", 0, 8},
            .{"real", 0, 8},
        ], __bindings_generator_member_slots_23);
        if __bindings_generator_record_layout_failure_22 __bindings_generator_record_layout_valid_21 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_21, __bindings_generator_record_layout_failure_22);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Bits), 4, "Fix_Bits has size % instead of 4");
        __bindings_generator_check_dimension(align_of(Fix_Bits), 4, "Fix_Bits has alignment % instead of 4");
        __bindings_generator_record_info_24 := cast(*Type_Info_Struct) type_info(Fix_Bits);
        __bindings_generator_record_layout_valid_25 := true;
        __bindings_generator_record_layout_failure_26: string = "";
        __bindings_generator_member_slots_27: [1]s64;
        __bindings_generator_record_layout_failure_26 = __bindings_generator_check_rows(__bindings_generator_record_info_24, .[
            .{"__bindings_generator_bit_byte_0", 0, 1},
        ], __bindings_generator_member_slots_27);
        if __bindings_generator_record_layout_failure_26 __bindings_generator_record_layout_valid_25 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_25, __bindings_generator_record_layout_failure_26);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Aligned), 16, "Fix_Aligned has size % instead of 16");
        __bindings_generator_check_dimension(align_of(Fix_Aligned), 16, "Fix_Aligned has alignment % instead of 16");
        __bindings_generator_record_info_28 := cast(*Type_Info_Struct) type_info(Fix_Aligned);
        __bindings_generator_record_layout_valid_29 := true;
        __bindings_generator_record_layout_failure_30: string = "";
        __bindings_generator_member_slots_31: [1]s64;
        __bindings_generator_record_layout_failure_30 = __bindings_generator_check_rows(__bindings_generator_record_info_28, .[
            .{"bytes", 0, 4},
        ], __bindings_generator_member_slots_31);
        if __bindings_generator_record_layout_failure_30 __bindings_generator_record_layout_valid_29 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_29, __bindings_generator_record_layout_failure_30);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Packet), 4, "Fix_Packet has size % instead of 4");
        __bindings_generator_check_dimension(align_of(Fix_Packet), 4, "Fix_Packet has alignment % instead of 4");
        __bindings_generator_record_info_32 := cast(*Type_Info_Struct) type_info(Fix_Packet);
        __bindings_generator_record_layout_valid_33 := true;
        __bindings_generator_record_layout_failure_34: string = "";
        __bindings_generator_member_slots_35: [2]s64;
        __bindings_generator_record_layout_failure_34 = __bindings_generator_check_rows(__bindings_generator_record_info_32, .[
            .{"length", 0, 4},
            .{"payload", 4, 0},
        ], __bindings_generator_member_slots_35);
        if __bindings_generator_record_layout_failure_34 __bindings_generator_record_layout_valid_33 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_33, __bindings_generator_record_layout_failure_34);
    }

    {
        __bindings_generator_check_dimension(size_of(Fix_Packed), 7, "Fix_Packed has size % instead of 7");
        __bindings_generator_check_dimension(align_of(Fix_Packed), 1, "Fix_Packed has alignment % instead of 1");
        __bindings_generator_record_info_36 := cast(*Type_Info_Struct) type_info(Fix_Packed);
        __bindings_generator_record_layout_valid_37 := true;
        __bindings_generator_record_layout_failure_38: string = "";
        __bindings_generator_member_slots_39: [3]s64;
        __bindings_generator_record_layout_failure_38 = __bindings_generator_check_rows(__bindings_generator_record_info_36, .[
            .{"tag", 0, 1},
            .{"value", 1, 4},
            .{"extra", 5, 2},
        ], __bindings_generator_member_slots_39);
        if __bindings_generator_record_layout_failure_38 __bindings_generator_record_layout_valid_37 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_37, __bindings_generator_record_layout_failure_38);
    }

    {
        __bindings_generator_check_dimension(size_of(JaiPair), 24, "JaiPair has size % instead of 24");
        __bindings_generator_check_dimension(align_of(JaiPair), 8, "JaiPair has alignment % instead of 8");
        __bindings_generator_record_info_40 := cast(*Type_Info_Struct) type_info(JaiPair);
        __bindings_generator_record_layout_valid_41 := true;
        __bindings_generator_record_layout_failure_42: string = "";
        __bindings_generator_member_slots_43: [3]s64;
        __bindings_generator_record_layout_failure_42 = __bindings_generator_check_rows(__bindings_generator_record_info_40, .[
            .{"tag", 0, 4},
            .{"value", 8, 8},
            .{"callback", 16, 8},
        ], __bindings_generator_member_slots_43);
        if __bindings_generator_record_layout_failure_42 __bindings_generator_record_layout_valid_41 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_41, __bindings_generator_record_layout_failure_42);
    }

    {
        __bindings_generator_check_dimension(size_of(JaiArray), 16, "JaiArray has size % instead of 16");
        __bindings_generator_check_dimension(align_of(JaiArray), 4, "JaiArray has alignment % instead of 4");
        __bindings_generator_record_info_44 := cast(*Type_Info_Struct) type_info(JaiArray);
        __bindings_generator_record_layout_valid_45 := true;
        __bindings_generator_record_layout_failure_46: string = "";
        __bindings_generator_member_slots_47: [1]s64;
        __bindings_generator_record_layout_failure_46 = __bindings_generator_check_rows(__bindings_generator_record_info_44, .[
            .{"values", 0, 16},
        ], __bindings_generator_member_slots_47);
        if __bindings_generator_record_layout_failure_46 __bindings_generator_record_layout_valid_45 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_45, __bindings_generator_record_layout_failure_46);
    }

    {
        __bindings_generator_check_dimension(size_of(JaiUnion), 8, "JaiUnion has size % instead of 8");
        __bindings_generator_check_dimension(align_of(JaiUnion), 8, "JaiUnion has alignment % instead of 8");
        __bindings_generator_record_info_48 := cast(*Type_Info_Struct) type_info(JaiUnion);
        __bindings_generator_record_layout_valid_49 := true;
        __bindings_generator_record_layout_failure_50: string = "";
        __bindings_generator_member_slots_51: [2]s64;
        __bindings_generator_record_layout_failure_50 = __bindings_generator_check_rows(__bindings_generator_record_info_48, .[
            .{"integer", 0, 4},
            .{"real", 0, 8},
        ], __bindings_generator_member_slots_51);
        if __bindings_generator_record_layout_failure_50 __bindings_generator_record_layout_valid_49 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_49, __bindings_generator_record_layout_failure_50);
    }

    {
        __bindings_generator_check_dimension(size_of(JaiBits), 4, "JaiBits has size % instead of 4");
        __bindings_generator_check_dimension(align_of(JaiBits), 4, "JaiBits has alignment % instead of 4");
        __bindings_generator_record_info_52 := cast(*Type_Info_Struct) type_info(JaiBits);
        __bindings_generator_record_layout_valid_53 := true;
        __bindings_generator_record_layout_failure_54: string = "";
        __bindings_generator_member_slots_55: [1]s64;
        __bindings_generator_record_layout_failure_54 = __bindings_generator_check_rows(__bindings_generator_record_info_52, .[
            .{"__bindings_generator_bit_byte_0", 0, 1},
        ], __bindings_generator_member_slots_55);
        if __bindings_generator_record_layout_failure_54 __bindings_generator_record_layout_valid_53 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_53, __bindings_generator_record_layout_failure_54);
    }
}

