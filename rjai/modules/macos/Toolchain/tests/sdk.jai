// With a macOS SDK, check both #run and the compiled caller.
#import "Basic";
#import "macOS/Toolchain";
F :: #import "File";
S :: #import "String";

read_header :: () -> bool {
    path, ok := get_macos_sdk_path();
    if !ok return false;
    defer free(path.data);
    header := S.path_join(path, "usr/include/stdio.h");
    if !header return false;
    defer free(header.data);
    contents, read_ok := F.read_entire_file(header);
    if !read_ok return false;
    defer free(contents.data);
    return contents.count > 0;
}
#assert #run read_header();
main :: () -> s32 {
    if !read_header() return 1;
    return 0;
}
