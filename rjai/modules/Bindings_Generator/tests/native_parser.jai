// Run in a fresh scratch directory. The caller needs a native libclang.
#import "Basic";
#import "String";
#import "File";
#import "Bindings_Generator";

HEADER :: "café 工具.h";
OUTPUT :: "café 工具.jai";

#if OS == .WINDOWS {
    W :: #import "Windows";
    Utf :: #import "Windows_Utf8";

    // Permit write admission, deny the final move by withholding DELETE
    // sharing. Check the original after failure, then retry after release.
    reject_move :: (options: Generate_Bindings_Options) -> bool {
        name, ok := Utf.utf8_to_wide(OUTPUT,, temp);
        if !ok return false;
        handle := W.CreateFileW(name, W.GENERIC_READ, W.FILE_SHARE_READ | W.FILE_SHARE_WRITE,
            null, W.OPEN_EXISTING, 0, null);
        if handle == W.INVALID_HANDLE_VALUE return false;
        published := generate_bindings(options, OUTPUT);
        if W.CloseHandle(handle) == .FALSE || published return false;
        contents, read_ok := read_entire_file(OUTPUT);
        defer free(contents.data);
        return read_ok && contents == "prior";
    }
}

main :: () -> s32 {
    source := #string C
typedef struct NativeRecord { long value; } NativeRecord;
enum Wide : __typeof__(+(~0ULL)) { WIDE_MAX = ~0ULL };
typedef short SignedWord;
enum Negative : SignedWord { NEGATIVE_VALUE = -23 };
typedef unsigned long long UnsignedWord;
enum Positive : UnsignedWord { UNSIGNED_MAX = ~0ULL };
C
    if !write_entire_file(HEADER, source) return 1;
    if !write_entire_file(OUTPUT, "prior") return 2;
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    array_add(*options.source_files, HEADER);
    defer array_free(options.source_files);
    #if OS == .WINDOWS {
        if !reject_move(options) return 3;
    }
    if !generate_bindings(options, OUTPUT) return 4;
    contents, ok := read_entire_file(OUTPUT);
    defer free(contents.data);
    if !ok || !contains(contents, "NativeRecord") || !contains(contents, "value") return 5;
    expected := ifx OS == .WINDOWS then "s32" else "s64";
    if !contains(contents, expected) return 6;
    if !contains(contents, "WIDE_MAX :: 18446744073709551615;") return 10;
    if !contains(contents, "Negative :: enum SignedWord {")
        || !contains(contents, "NEGATIVE_VALUE :: -23;") return 11;
    if !contains(contents, "UNSIGNED_MAX :: 18446744073709551615;") return 12;
    if !write_entire_file(HEADER, "#error expected_invalid_header\n") return 7;
    if generate_bindings(options, OUTPUT) return 8;
    unchanged, read_ok := read_entire_file(OUTPUT);
    defer free(unchanged.data);
    if !read_ok || unchanged != contents return 9;
    return 0;
}
