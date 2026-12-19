// Builds a declaration-local replacement for an enum's pointer/array path.
// The public graph can outlive its generation operation, so every staged and
// published node uses the allocator explicitly supplied by the caller.

#scope_module

Enum_Type_Replacement_Error :: enum u8 {
    NONE;
    ALLOCATION_FAILED;
    INVALID_TYPE_PATH;
    INVALID_ENUM_LAYOUT;
    EXTENT_OVERFLOW;
}

enum_type_replacement_next :: (type: *CType) -> *CType, bool {
    if !type return null, false;

    has_pointer := type.pointer_to != null;
    has_array := type.array_element_type != null;
    if has_pointer && has_array return null, false;
    if !has_pointer && !has_array return null, true;

    // unsupported_spelling remains a borrowed wrapper marker, not a shape edge.
    if type.number_flags != 0 || type.type_of_struct || type.type_of_enum
        || type.type_of_typedef || type.type_of_function
        || type.template_instantiation_params.count > 0
    {
        return null, false;
    }

    if has_pointer {
        if type.size <= 0 || type.alignment <= 0 return null, false;
        return type.pointer_to, true;
    }

    if type.array_num_elements < 0 return null, false;
    return type.array_element_type, true;
}

enum_type_replacement_path_is_valid :: (source: *CType) -> bool {
    slow := source;
    fast := source;
    valid: bool;

    while true {
        slow, valid = enum_type_replacement_next(slow);
        if !valid || !slow return valid;

        fast, valid = enum_type_replacement_next(fast);
        if !valid || !fast return valid;
        fast, valid = enum_type_replacement_next(fast);
        if !valid || !fast return valid;

        if slow == fast return false;
    }
}

// Frees only a root returned by prepare_enum_type_path and its copied path;
// enum declarations and shallow-copied auxiliary metadata remain borrowed.
discard_prepared_enum_type_path :: (root: *CType, allocator: Allocator) {
    while root {
        child := root.pointer_to;
        if !child child = root.array_element_type;
        free(root, allocator);
        root = child;
    }
}

// Produces an owned replacement without changing the source graph. Refusal
// returns no root and releases scratch plus every node allocated so far.
prepare_enum_type_path :: (
    source: *CType,
    enum_decl: *Enum,
    allocator: Allocator
) -> *CType, Enum_Type_Replacement_Error {
    if !source return null, .INVALID_TYPE_PATH;
    if !enum_decl || !enum_decl.type
        || enum_decl.type.size <= 0 || enum_decl.type.alignment <= 0
    {
        return null, .INVALID_ENUM_LAYOUT;
    }
    if !enum_type_replacement_path_is_valid(source) {
        return null, .INVALID_TYPE_PATH;
    }

    wrapper_count: s64;
    leaf := source;
    while true {
        child, valid := enum_type_replacement_next(leaf);
        if !valid return null, .INVALID_TYPE_PATH;
        if !child break;
        if wrapper_count == S64_MAX return null, .EXTENT_OVERFLOW;
        wrapper_count += 1;
        leaf = child;
    }

    scratch: []*CType;
    defer free(scratch.data, allocator);
    if wrapper_count > 0 {
        pointer_size := size_of(*CType);
        if pointer_size <= 0 || wrapper_count > S64_MAX / pointer_size {
            return null, .EXTENT_OVERFLOW;
        }

        scratch_bytes := wrapper_count * pointer_size;
        scratch.data = cast(**CType) alloc(scratch_bytes, allocator = allocator);
        if !scratch.data return null, .ALLOCATION_FAILED;
        scratch.count = wrapper_count;

        old_wrapper := source;
        index: s64;
        while index < wrapper_count {
            scratch[index] = old_wrapper;
            next_wrapper, valid := enum_type_replacement_next(old_wrapper);
            if !valid || !next_wrapper return null, .INVALID_TYPE_PATH;
            old_wrapper = next_wrapper;
            index += 1;
        }
    }

    replacement := New(CType, allocator = allocator);
    if !replacement return null, .ALLOCATION_FAILED;
    replacement.size = enum_decl.type.size;
    replacement.alignment = enum_decl.type.alignment;
    replacement.is_const = leaf.is_const;
    replacement.type_of_enum = enum_decl;

    index := wrapper_count;
    while index > 0 {
        index -= 1;
        old_wrapper := scratch[index];
        child := replacement;
        wrapper := New(CType, allocator = allocator);
        if !wrapper {
            discard_prepared_enum_type_path(replacement, allocator);
            return null, .ALLOCATION_FAILED;
        }
        // Preserve whole-form restrictions, including unsupported_spelling.
        wrapper.* = old_wrapper.*;

        if old_wrapper.pointer_to {
            wrapper.pointer_to = child;
        } else {
            count := old_wrapper.array_num_elements;
            if count > 0 && child.size > S64_MAX / count {
                free(wrapper, allocator);
                discard_prepared_enum_type_path(child, allocator);
                return null, .EXTENT_OVERFLOW;
            }
            wrapper.array_element_type = child;
            wrapper.size = count * child.size;
            if count == 0 wrapper.size = 0;
            wrapper.alignment = child.alignment;
        }
        replacement = wrapper;
    }

    return replacement, .NONE;
}

enum_type_replacement_failed :: (error: Enum_Type_Replacement_Error) {
    if error == .ALLOCATION_FAILED {
        write_string("Bindings_Generator: could not allocate enum type replacement.\n", to_standard_error = true);
        exit(1);
        return;
    }
    if error == .INVALID_TYPE_PATH {
        write_string("Bindings_Generator: declaration has an invalid enum replacement type path.\n", to_standard_error = true);
        exit(1);
        return;
    }
    if error == .INVALID_ENUM_LAYOUT {
        write_string("Bindings_Generator: enum replacement requires a valid enum layout.\n", to_standard_error = true);
        exit(1);
        return;
    }
    if error == .EXTENT_OVERFLOW {
        write_string("Bindings_Generator: enum replacement array extent overflows s64.\n", to_standard_error = true);
        exit(1);
        return;
    }
    write_string("Bindings_Generator: enum type replacement failed.\n", to_standard_error = true);
    exit(1);
}

enum_type_replacement_invalid_context :: () {
    write_string("Bindings_Generator: enum name replacement requires an active generator.\n", to_standard_error = true);
    exit(1);
    return;
}
