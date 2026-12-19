#import "Basic";
#import "File";
#import "POSIX";
#import "String";
#load "libclang.jai";

main :: () {
    mark := get_temporary_storage_mark();
    context.allocator = temp;
    loaded, error := load_libclang();
    assert(!loaded, error);
    retained := Allocator.{default_allocator_proc, null};
    expected_error := copy_string(error, retained);
    expected_path := copy_string(libclang_state.path, retained);
    assert(expected_error.count > 0);
    assert(expected_path.count > 0);
    defer free(expected_error, retained);
    defer free(expected_path, retained);
    set_temporary_storage_mark(mark);
    storage := temporary_storage();
    for mark.occupied..storage.size-1 storage.data[it] = 0xA5;
    context.allocator = retained;
    loaded_again, error_again := load_libclang();
    assert(!loaded_again);
    assert(error_again == expected_error, expected_error);
    assert(libclang_state.path == expected_path, expected_path);

    mode := to_string(getenv("JAI_LIBCLANG_PARTIAL_MODE"));
    if mode == "publication" {
        assert(clang_getClangVersion == null);
        return;
    }

    marker := to_string(getenv("JAI_LIBCLANG_MARKER"));
    events, success := read_entire_file(marker);
    assert(success);
    assert(events == "OC", events);
}
