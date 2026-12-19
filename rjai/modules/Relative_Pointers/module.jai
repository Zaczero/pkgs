#scope_export;

Basic :: #import "Basic";

// The stored signed displacement is measured from its own field
// address, so copying or relocating the containing bytes keeps the target
// relationship intact. A zero displacement is reserved for null.
Relative_Pointer :: struct(Offset_Type: Type, Target_Type: Type) {
    offset: Offset_Type;
}

// The count and the self-relative byte pointer use the same integer
// width, as in file records using Relative_String(s16).
Relative_String :: struct(Count_Type: Type) {
    count: Count_Type;
    data: Relative_Pointer(Count_Type, u8);
}

relative_pointer_get :: (relative: *Relative_Pointer($Offset_Type, $Target_Type)) -> *Target_Type {
    if relative.offset == 0 return null;
    common_info := type_info(Offset_Type);
    if common_info.type != .INTEGER return null;
    info := cast(*Type_Info_Integer) type_info(Offset_Type);
    if info.signed {
        displacement := cast(s64) relative.offset;
        return cast(*Target_Type) (cast(*u8) relative + displacement);
    }
    displacement := cast(u64) relative.offset;
    if displacement > 0x7fff_ffff_ffff_ffff return null;
    return cast(*Target_Type) (cast(*u8) relative + displacement);
}

relative_pointer_set :: (
    relative: *Relative_Pointer($Offset_Type, $Target_Type),
    target: *Target_Type
) -> bool #must {
    if target == null {
        relative.offset = 0;
        return true;
    }

    if cast(u64) target % align_of(Target_Type) != 0 return false;
    displacement := cast(*u8) target - cast(*u8) relative;
    if !relative_offset_fits(Offset_Type, displacement) return false;
    if displacement == 0 return false;

    relative.offset = cast(Offset_Type) displacement;
    return true;
}

// Store a target address relative to the relative-pointer field. The explicit
// offset type matches the compact on-disk call form.
write_relative_pointer :: (
    $Offset_Type: Type,
    relative: *Relative_Pointer(Offset_Type, $Target_Type),
    target: *Target_Type
) -> bool #must {
    return relative_pointer_set(relative, target);
}

decode :: (relative: *Relative_String($Count_Type)) -> string {
    if relative.count < 0 || cast,no_check(u64) relative.count > 0x7fff_ffff_ffff_ffff {
        Basic.assert(false, "Relative_String count does not fit s64.");
        return "";
    }
    if relative.data.offset == 0 {
        Basic.assert(relative.count == 0, "Null Relative_String data has a nonzero count.");
        return .{data = null, count = 0};
    }

    data := relative_pointer_get(*relative.data);
    if data == null {
        Basic.assert(false, "Relative_String displacement does not fit s64.");
        return "";
    }
    return .{
        data = data,
        count = cast(s64) relative.count,
    };
}

#scope_module;

relative_offset_fits :: ($Offset_Type: Type, displacement: s64) -> bool {
    common_info := type_info(Offset_Type);
    if common_info.type != .INTEGER return false;
    info := cast(*Type_Info_Integer) common_info;

    bits := info.runtime_size * 8;
    if info.signed {
        if bits >= 64 return true;
        maximum := (cast(s64) 1 << (bits - 1)) - 1;
        minimum := -maximum - 1;
        return displacement >= minimum && displacement <= maximum;
    }

    if displacement < 0 return false;
    if bits >= 64 return true;
    maximum := (cast(u64) 1 << bits) - 1;
    return cast(u64) displacement <= maximum;
}
