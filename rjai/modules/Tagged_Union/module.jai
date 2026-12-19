#import "Basic";

#scope_file

contains_type :: (types: []Type, value_type: Type) -> bool #compile_time {
    for types if it == value_type return true;
    return false;
}

payload_size :: (types: []Type) -> int #compile_time {
    largest := 0;
    for types {
        info := cast(*Type_Info) it;
        if info.runtime_size > largest largest = info.runtime_size;
    }
    return largest;
}

// A Type-valued local's align_of is the alignment of Type itself. Reflection
// supplies the denoted aggregate alignment and the element/backing types.
type_alignment :: (info: *Type_Info) -> int #compile_time {
    if info.type == {
        case .STRUCT;
            return cast(int) (cast(*Type_Info_Struct) info).alignment;
        case .ARRAY;
            array := cast(*Type_Info_Array) info;
            if array.array_type == .FIXED return type_alignment(array.element_type);
            return align_of(*void);
        case .ENUM;
            return type_alignment(cast(*Type_Info) (cast(*Type_Info_Enum) info).internal_type);
        case .VARIANT;
            return type_alignment((cast(*Type_Info_Variant) info).variant_of);
        case .INTEGER;
            return info.runtime_size;
        case .FLOAT;
            return info.runtime_size;
        case .BOOL;
            return align_of(bool);
        case .VOID;
            return 1;
        case .STRING;
            return align_of(string);
        case .ANY;
            return align_of(Any);
        case;
            return align_of(*void);
    }
}

payload_alignment :: (types: []Type) -> int #compile_time {
    largest := 1;
    for types {
        alignment := type_alignment(cast(*Type_Info) it);
        if alignment > largest largest = alignment;
    }
    return largest;
}

#scope_export

// A type tag selects one of the allowed types in the aligned inline payload.
// Assignment is shallow: pointed-to allocations still belong to their owners.
Tagged_Union :: struct (types: ..Type) {
    tag: Type;
    bytes: [#run payload_size(types)]u8 #align (#run payload_alignment(types));
}

set :: (u: *Tagged_Union, value: $T) {
    U :: type_of(u.*);
    #assert #run contains_type(U.types, T), "type is not a member of Tagged_Union";
    (cast(*T) u.bytes.data).* = value;
    u.tag = T;
}

// A borrowed pointer is available only for the active member type.
// It names inline storage and observes subsequent writes to that storage.
get_pointer :: (u: *Tagged_Union, $T: Type) -> *T {
    U :: type_of(u.*);
    #assert #run contains_type(U.types, T), "type is not a member of Tagged_Union";
    if u.tag != T return null;
    return cast(*T) u.bytes.data;
}

// Value access returns a shallow copy and a match flag; a mismatch
// returns the requested type's default value without reading inactive bytes.
get :: (u: Tagged_Union, $T: Type) -> T, bool {
    pointer := get_pointer(*u, T);
    if pointer == null {
        value: T;
        return value, false;
    }
    return pointer.*, true;
}

// Resetting removes the tag without freeing any member-owned memory.
reset :: (u: *Tagged_Union) {
    empty_tag: Type;
    u.tag = empty_tag;
}

// default-initialized and reset values have no active member.
is_set :: (u: Tagged_Union) -> bool {
    empty_tag: Type;
    return u.tag != empty_tag;
}
