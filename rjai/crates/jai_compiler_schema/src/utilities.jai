// Helpers over the public Compiler types, bundled with the generated declarations.
#no_context copy_commonly_propagated_fields :: (from: Build_Options, to: *Build_Options) {
    to.Commonly_Propagated = from.Commonly_Propagated;
}

// Edit only the caller's copy. Publish it with set_build_options when ready.
#no_context set_optimization :: (options: *Build_Options, optimization: Optimization_Type, preserve_debug_info := false) {
    debug := optimization == .DEBUG || optimization == .VERY_DEBUG;
    if !debug && optimization != .OPTIMIZED && optimization != .VERY_OPTIMIZED {
        compiler_reject_input("set_optimization: invalid Optimization_Type", cast(s64) optimization);
        return;
    }

    format := options.emit_debug_info;
    if format != .NONE && format != .DEFAULT && format != .DWARF && format != .CODEVIEW {
        compiler_reject_input("invalid options passed to set_optimization: invalid emit_debug_info", cast(s64) format);
        return;
    }

    // Preserve explicit formats only in optimized builds. The target resolves
    // DEFAULT and checks format compatibility when the options are published.
    if debug format = .DEFAULT;
    else if !preserve_debug_info format = .NONE;
    else if format == .NONE format = .DEFAULT;

    level: u8 = 0;
    if optimization == .OPTIMIZED level = 2;
    if optimization == .VERY_OPTIMIZED level = 3;
    options.optimization_level = level;
    options.llvm_options.code_gen_optimization_level = level;
    options.llvm_options.code_gen_size_level = 0;
    options.emit_debug_info = format;
    options.enable_bytecode_inliner = !debug;
    options.enable_frame_pointers = debug || preserve_debug_info;

    // Restore declared checks, not the invocation's command-line overrides.
    if debug {
        defaults: type_of(options.Commonly_Propagated);
        options.array_bounds_check = defaults.array_bounds_check;
        options.cast_bounds_check = defaults.cast_bounds_check;
        options.arithmetic_overflow_check = defaults.arithmetic_overflow_check;
        options.math_bounds_check = defaults.math_bounds_check;
        options.null_pointer_check = defaults.null_pointer_check;
    } else {
        options.array_bounds_check = .OFF;
        options.cast_bounds_check = .OFF;
        options.arithmetic_overflow_check = .OFF;
        options.math_bounds_check = .OFF;
        options.null_pointer_check = .OFF;
    }
}

// Source file of a node or procedure header in a TYPECHECKED message.
get_filename :: (node: *Code_Node) -> string {
    if node == null return "";
    return make_location(node).fully_pathed_filename;
}

get_filename :: (header: *Code_Procedure_Header) -> string {
    if header == null return "";
    return make_location(*header.node).fully_pathed_filename;
}

// Type has the same pointer representation as its Type_Info.
#no_context get_type :: (info: *Type_Info) -> Type { return cast(Type) info; }

// Follow declared #as bases recursively, starting with the immediate bases.
#no_context is_subclass_of :: (info: *Type_Info, name: string) -> bool {
    if info == null || info.type != .STRUCT return false;
    for member: (cast(*Type_Info_Struct) info).members {
        // Promoted #as rows retain flags but do not declare a base on this struct.
        if member.flags & .IMPORTED continue;
        if !(member.flags & .AS) continue;
        base := cast(*Type_Info) member.type;
        if base.type != .STRUCT continue;
        if (cast(*Type_Info_Struct) base).name == name return true;
        if is_subclass_of(base, name) return true;
    }
    return false;
}

// These constructors allocate writable syntax nodes with context.allocator.
// A string node also owns a copy of the input bytes in that allocator.
make_string_literal :: (text: string) -> *Code_Literal {
    Basic :: #import "Basic";
    literal := Basic.New(Code_Literal);
    if literal == null return null;
    bytes := Basic.copy_string(text);
    if bytes.count != text.count {
        Basic.free(literal);
        return null;
    }
    literal.value_type = .STRING;
    // Both public views describe the same payload. There is only one byte buffer.
    literal._string = bytes;
    literal.values._string = bytes;
    return literal;
}

make_integer_literal :: (value: s64) -> *Code_Literal {
    Basic :: #import "Basic";
    literal := Basic.New(Code_Literal);
    if literal == null return null;
    literal.value_type = .NUMBER;
    literal._s64 = value;
    if value < 0 {
        literal.value_flags = .MINUS_SIGN;
        literal.values.value_flags = literal.value_flags;
    }
    return literal;
}

#scope_file
// Reject a numeric argument at the caller of this helper, without issuing a workspace report.
#no_context compiler_reject_input :: (reason: string, value: s64) #compiler;
