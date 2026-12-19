#import "Basic";
#import "POSIX";
#import "String";
#load "libclang.jai";

TEST_RETAINED_ALLOCATOR :: Allocator.{default_allocator_proc, null};

main :: () {
    mode := to_string(getenv("JAI_LIBCLANG_REWIND_MODE"));
    sentinel := cast(*u8) talloc(64);
    assert(sentinel != null);
    for 0..63 sentinel[it] = cast(u8) (it + 1);
    mark := get_temporary_storage_mark();
    context.allocator = temp;

    if mode == "success" || mode == "success_path" {
        loaded, error := load_libclang();
        assert(loaded, error);

        expected_path := copy_string(libclang_state.path, TEST_RETAINED_ALLOCATOR);
        assert(expected_path.data != null);
        defer free(expected_path, TEST_RETAINED_ALLOCATOR);

        set_temporary_storage_mark(mark);
        storage := temporary_storage();
        for mark.occupied..storage.size-1 storage.data[it] = 0xA5;
        for 0..63 assert(sentinel[it] == cast(u8) (it + 1));

        context.allocator = TEST_RETAINED_ALLOCATOR;
        loaded_again, error_again := load_libclang();
        assert(loaded_again, error_again);
        assert(error_again == "");

        version := clang_getClangVersion();
        defer clang_disposeString(version);
        assert(clang_getCString(version) != null);
        assert(c_style_strlen(clang_getCString(version)) > 0);
        if mode == "success_path" {
            assert(libclang_state.path == expected_path, expected_path);
        }
        return;
    }

    loaded, error := load_libclang();
    assert(!loaded);
    assert(error != "");
    expected_error := copy_string(error, TEST_RETAINED_ALLOCATOR);
    assert(expected_error.data != null);
    defer free(expected_error, TEST_RETAINED_ALLOCATOR);

    set_temporary_storage_mark(mark);
    storage := temporary_storage();
    for mark.occupied..storage.size-1 storage.data[it] = 0xA5;
    for 0..63 assert(sentinel[it] == cast(u8) (it + 1));

    context.allocator = TEST_RETAINED_ALLOCATOR;
    loaded_again, error_again := load_libclang();
    assert(!loaded_again);
    assert(error_again == expected_error, expected_error);
}
