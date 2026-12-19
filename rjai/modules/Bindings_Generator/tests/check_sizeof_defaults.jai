#import "Basic";
#import "String";
#import "Bindings_Generator";

// Keep the C++ name collision for sizeof(Hidden) but not in generated Jai.
rename_object :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .DECLARATION && decl.name == "Hidden"
        decl.output_name = "hidden_object";
    return .RECURSE;
}

edited_member := false;
edit_flags :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .ENUM && decl.name == "F" {
        member := (cast(*Enum) decl).enumerates[1];
        assert(member.name == "B" && member.expression.kind == .LITERAL);
        (cast(*Literal) member.expression).raw_value = "cast(s32) 1";
        edited_member = true;
    }
    return rename_object(decl, parent);
}

main :: () {
    // LLP64: long occupies four bytes, but size_t arithmetic is unsigned 64-bit.
    options: Generate_Bindings_Options;
    options.os = .WINDOWS;
    options.cpu = .X64;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.strip_flags = 0;
    options.visitor = rename_object;
    array_add(*options.libraries, .{filename = "libfixture", identifier = "fixture"});
    array_add(*options.source_files, "include/sizeof_defaults.hpp");
    output, accepted := generate_bindings(options, log_results = false);
    assert(accepted);
    text := builder_to_string(*output);
    defer free(text.data);
    free_buffers(*output);
    assert(contains(text, "stride: s32 = cast(s32) 4"));
    assert(contains(text, "word: s32 = cast(s32) 4"));
    assert(contains(text, "wide: s32 = cast(s32) 1"));

    assert(contains(text, "WORD_BYTES :: cast(u64) 0x4;"));
    assert(contains(text, "HEADER_BYTES :: cast(u64) 0x8;"));
    assert(contains(text, "BUFFER_BYTES :: cast(u64) 0x10;"));
    assert(!contains(text, "OBJECT_BYTES ::") && !contains(text, "CALL_BYTES ::"));
    assert(!contains(text, "DYNAMIC_BYTES ::") && !contains(text, "OVERSIZE_BYTES ::"));
    assert(!contains(text, "INCOMPLETE_BYTES ::") && !contains(text, "HIDDEN_BYTES ::"));

    assert(contains(text, "BUILTIN_OR :: true;"));
    assert(!contains(text, "USER_OR ::"));

    assert(contains(text, "combined: s32 = cast(s32) 3"));
    assert(contains(text, "intersected: s32 = cast(s32) 0"));
    assert(!contains(text, "UNBOUND_FLAGS ::"));

    // B's new value still fits F, but no longer matches the original operand.
    options.visitor = edit_flags;
    edited, reused := generate_bindings(options, log_results = false);
    assert(edited_member && !reused && builder_string_length(*edited) == 0);
    free_buffers(*edited);
    options.visitor = rename_object;

    array_add(*options.extra_clang_arguments, "-DCHECK_OVERLOAD");
    overloaded, admitted := generate_bindings(options, log_results = false);
    assert(!admitted && builder_string_length(*overloaded) == 0);
    free_buffers(*overloaded);
    options.extra_clang_arguments.count -= 1;

    array_add(*options.extra_clang_arguments, "-DCHECK_UNSUPPORTED");
    rejected, ok := generate_bindings(options, log_results = false);
    assert(!ok && builder_string_length(*rejected) == 0);
    free_buffers(*rejected);
}
