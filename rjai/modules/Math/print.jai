#scope_file;
Basic :: #import "Basic";
using,only(String_Builder, append, print_to_builder) Basic;

#scope_export;

print_matrix :: (builder: *String_Builder, any: Any, user_data: *void) -> bool {
    if !any.type || any.type.type != .STRUCT || !any.value_pointer return false;
    info := cast(*Type_Info_Struct) any.type;
    coef: *Type_Info_Struct_Member;
    marker_found := false;
    is_matrix := false;
    for * member: info.members {
        if member.name == "IsMatrixFromMathModule" {
            if marker_found return false;
            marker_found = true;
            if !(member.flags & .CONSTANT) || member.type != type_info(bool) return false;
            if info.constant_storage.count <= 0 || !info.constant_storage.data return false;
            offset := member.offset_into_constant_storage;
            if offset < 0 || offset >= info.constant_storage.count return false;
            is_matrix = (cast(*bool) (info.constant_storage.data + offset)).*;
        } else if member.name == "coef" {
            if coef return false;
            coef = member;
        }
    }
    if !marker_found || !is_matrix || !coef || (coef.flags & (.CONSTANT | .IMPORTED)) return false;
    if !coef.type || coef.type.type != .ARRAY return false;
    rows := cast(*Type_Info_Array) coef.type;
    if rows.array_type != .FIXED || !rows.element_type || rows.element_type.type != .ARRAY return false;
    columns := cast(*Type_Info_Array) rows.element_type;
    if columns.array_type != .FIXED || columns.element_type != type_info(float) return false;

    // Require nonempty, aligned, fully contained fixed-array storage
    // before writing; the marker alone does not establish a matrix layout.
    if rows.array_count <= 0 || columns.array_count <= 0 return false;
    if columns.runtime_size <= 0 || columns.runtime_size % size_of(float) != 0 return false;
    if columns.array_count != columns.runtime_size / size_of(float) return false;
    if rows.runtime_size <= 0 || rows.runtime_size % columns.runtime_size != 0 return false;
    if rows.array_count != rows.runtime_size / columns.runtime_size return false;
    if coef.offset_in_bytes < 0 || coef.offset_in_bytes > info.runtime_size return false;
    if coef.offset_in_bytes % size_of(float) != 0 return false;
    if rows.runtime_size > info.runtime_size - coef.offset_in_bytes return false;

    value := cast(*float) (cast(*u8) any.value_pointer + coef.offset_in_bytes);
    for row: 0..rows.array_count-1 {
        if row append(builder, ", ");
        append(builder, "(");
        for column: 0..columns.array_count-1 {
            if column append(builder, ", ");
            print_to_builder(builder, "%", value.*);
            value += 1;
        }
        append(builder, ")");
    }
    // A handled value must not fall through to Basic's printer after a partial
    // append. Allocation failure remains owned by the caller's builder.
    return true;
}

math_struct_printer :: (builder: *String_Builder, any: Any, user_data: *void) -> bool {
    if !any.type || !any.value_pointer return false;
    if any.type == type_info(Vector2) {
        value := cast(*Vector2) any.value_pointer;
        print_to_builder(builder, "(%, %)", value.x, value.y);
        return true;
    }
    if any.type == type_info(Vector3) {
        value := cast(*Vector3) any.value_pointer;
        print_to_builder(builder, "(%, %, %)", value.x, value.y, value.z);
        return true;
    }
    if any.type == type_info(Vector4) {
        value := cast(*Vector4) any.value_pointer;
        print_to_builder(builder, "(%, %, %, %)", value.x, value.y, value.z, value.w);
        return true;
    }
    return print_matrix(builder, any, user_data);
}

#scope_file;
