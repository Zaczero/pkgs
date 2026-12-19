// Run only through round_trip.py in its private directory.
#import "Basic";
#import "Windows_Resources";
#import "Windows_Utf8";
File :: #import "File";
W :: #import "Windows";

main :: () -> s32 {
    path :: "sample 試.exe";
    ico :: "input 試.ico";
    bytes, read := File.read_entire_file(ico);
    if !read return 1;
    defer free(bytes);
    options: Manifest_Options;
    if !set_icon_by_data(path, bytes) return 2;
    if !add_manifest_to_executable(path, options) return 3;
    if !add_manifest_to_executable("second.exe", options) return 4;
    if !set_icon_by_filename("second.exe", ico) return 10;
    before, saved := File.read_entire_file(path);
    if !saved return 5;
    defer free(before);
    if set_icon_by_data(path, "not an icon") return 6;

    // Permit the copy but deny rename over the existing file. Replace the
    // manifest with different bytes to catch accidental in-place publication.
    wide := utf8_to_wide(path,, temp);
    file := W.CreateFileW(wide, W.GENERIC_READ, W.FILE_SHARE_READ, null, W.OPEN_EXISTING, 0, null);
    if file == W.INVALID_HANDLE_VALUE return 7;
    options.xml = "<assembly xmlns=\"urn:schemas-microsoft-com:asm.v1\" manifestVersion=\"1.0\"/>";
    changed := add_manifest_to_executable(path, options);
    error := W.GetLastError();
    if W.CloseHandle(file) == .FALSE || changed || !error return 8;
    after, loaded := File.read_entire_file(path);
    if !loaded || before != after return 9;
    free(after);
    return 0;
}
