#import "Basic";
#load "module.jai";

reject_bucket_allocation :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    owner := cast(*Allocator) data;
    if mode == .ALLOCATE || mode == .RESIZE return null;
    return owner.proc(mode, size, old_size, old_memory, owner.data);
}

main :: () {
    check_conversion_failure("Failure_Scalar", false, false);
    check_conversion_failure("Failure_Record", false, false);
    check_conversion_failure("Failure_Enum", false, false);
    check_conversion_failure("Failure_Pointer", true, false);
    check_conversion_failure("Failure_Array", true, false);
    check_conversion_failure("Failure_Function", true, false);
    check_conversion_failure("Failure_Scalar", false, true);
    print("conversion failures propagated");
}

check_conversion_failure :: (name: string, underlying: bool, fail_metadata: bool) {
    loaded, error := load_libclang();
    assert(loaded, "%", error);
    generator: Generator;
    array_add(*generator.options.source_files, "include/conversion_failure.h");
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = context.allocator;
    operation.info.allocator = operation.allocator;
    operation.parse.by_usr.allocator = operation.allocator;
    operation.parse.by_c_name.allocator = operation.allocator;
    operation.parse.placed.allocator = operation.allocator;
    operation.parse.claimed_comments.allocator = operation.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.cursor_lists.allocator = operation.allocator;
    operation.parse.macros.allocator = operation.allocator;
    defer release_generation_operation(*operation);
    init_generator_types(*operation);
    push_context context {
        context.generator = *generator;
        assert(parse_source_files(*operation));
        source := source_type_lookup(*operation, *operation.parse.source_types, name);
        assert(source.status == .FOUND && operation.success);
        cursor := source.source_owner.cursor;
        // The same source demands a fresh identity, not a cached valid owner.
        dispose_name_map(*operation.parse.by_usr);
        owner := operation.allocator;
        if fail_metadata {
            for operation.info.keys {
                if it {
                    info := cast(*Declaration_Info) operation.info.values[it_index];
                    release_type_cast_targets(info, operation.allocator);
                    free(info, operation.allocator);
                }
            }
            dispose_address_map(*operation.info);
            operation.info.allocator = .{reject_bucket_allocation, *owner};
        } else {
            operation.parse.by_usr.allocator = .{reject_bucket_allocation, *owner};
        }
        defer {
            operation.info.allocator = operation.allocator;
            operation.parse.by_usr.allocator = operation.allocator;
        }
        type := clang_getCursorType(cursor);
        if underlying type = clang_getTypedefDeclUnderlyingType(cursor);
        result := convert_type(*operation, type, .FIELD);
        assert(!operation.success);
        // Eventual failed generation alone would miss a fabricated fallback.
        assert(result == null, "failed conversion returned a successful-looking type for %", name);
        name_function_parameters(*operation, cursor, result);
        assert(!operation.success);
        assert(convert_type(*operation, .{kind = .UInt}, .FIELD) == null);
    }
}
