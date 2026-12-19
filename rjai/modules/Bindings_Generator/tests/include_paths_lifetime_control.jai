#import "Basic";
#import "POSIX";
#import "Bindings_Generator";

TEST_PERSISTENT_ALLOCATOR :: Allocator.{default_allocator_proc, null};
TEST_TEMPORARY_STORAGE_SIZE :: 1024 * 1024;

main :: () {
    mode := to_string(getenv("JAI_INCLUDE_PATHS_LIFETIME_MODE"));
    temporary_caller := mode == "temporary_default"
        || mode == "temporary_explicit"
        || mode == "temporary_implicit";
    storage_data := cast(*u8) alloc(TEST_TEMPORARY_STORAGE_SIZE, TEST_PERSISTENT_ALLOCATOR);
    if !storage_data exit(1);
    defer free(storage_data, allocator = TEST_PERSISTENT_ALLOCATOR);

    storage: Temporary_Storage_Paged_Alloc;
    storage.data = storage_data;
    storage.size = TEST_TEMPORARY_STORAGE_SIZE;
    storage.original_data = storage_data;
    storage.original_size = TEST_TEMPORARY_STORAGE_SIZE;
    storage.overflow_allocator = TEST_PERSISTENT_ALLOCATOR;

    first_context := context;
    first_context.temporary_storage = *storage.base;
    // The provider default is constant. Vary the caller allocator during discovery.
    if temporary_caller first_context.allocator = temp;
    else first_context.allocator = TEST_PERSISTENT_ALLOCATOR;

    expected: [..] string;
    expected.allocator = TEST_PERSISTENT_ALLOCATOR;
    defer {
        for expected free(it, allocator = TEST_PERSISTENT_ALLOCATOR);
        array_free(expected);
    }

    push_context first_context {
        caller_mark := get_temporary_storage_mark();
        sentinel := cast(*u8) talloc(64);
        assert(sentinel != null);
        for 0..63 sentinel[it] = cast(u8) (it + 1);
        cache_mark := get_temporary_storage_mark();

        paths := get_default_system_include_paths();
        assert(paths.count > 0);
        for paths {
            path := copy_string(it, TEST_PERSISTENT_ALLOCATOR);
            assert(path.data != null);
            array_add(*expected, path);
        }

        set_temporary_storage_mark(cache_mark);
        for cache_mark.current_page_bytes_occupied..storage.size-1 storage.data[it] = 0;

        second_context := context;
        second_context.temporary_storage = *storage.base;
        second_context.allocator = TEST_PERSISTENT_ALLOCATOR;
        push_context second_context {
            if mode == "persistent_explicit"
                || mode == "temporary_explicit"
                || mode == "persistent_implicit"
                || mode == "temporary_implicit"
            {
                options: Generate_Bindings_Options;
                array_add(*options.source_files, "include/include_path_lifetime.h");
                options.add_generator_command = false;
                options.generate_library_declarations = false;
                options.generate_compile_time_struct_checks = false;
                options.try_to_preserve_comments = false;
                options.strip_flags = 0;
                if mode == "persistent_explicit" || mode == "temporary_explicit"
                    array_add(*options.system_include_paths, GENERATOR_DEFAULT_SYSTEM_INCLUDE_PATH);
                if !generate_bindings(options, "generated.jai") exit(1);
            } else {
                paths_after_rewind: [] string;
                paths_after_rewind = get_default_system_include_paths();
                assert(paths_after_rewind.count == expected.count);
                for expected assert(paths_after_rewind[it_index] == it);
            }
        }
        for 0..63 assert(sentinel[it] == cast(u8) (it + 1));
        set_temporary_storage_mark(caller_mark);
    }
}
