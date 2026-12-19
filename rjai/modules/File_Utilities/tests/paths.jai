// Exercise the installed lexical API, without a current directory or filesystem.
#import "Basic";
#import "String";
#import "File_Utilities";

temp_join :: (paths: ..string) -> string {
    push_allocator(temp);
    return path_join(..paths);
}

main :: () -> s32 {
    root := parse_path("C:/one/../two/", reduce=true);
    if root.header_string != "C:" || root.number_of_leading_slashes != 1 return 1;
    if path_to_string(root, 0,, temp) != "C:/" || path_to_string(root,, temp) != "C:/two" return 2;
    if path_to_string(root, 2,, temp) != "" return 3;
    root.number_of_leading_slashes = S64_MAX;
    if path_to_string(root,, temp) != "" return 4;
    if path_strip_extension("dir/..") != "dir/.." return 5;
    if path_to_string(parse_path("./a//b/../..", true),, temp) != "." return 6;
    path := "src.v2/my.module.jai";
    if path_basename(path) != "my.module" || path_filename(path) != "my.module.jai" return 7;
    if path_basename(path).data != path.data + 7 return 8;
    if path_basename("dir/.hidden") != ".hidden" || path_basename("dir/..") != ".." return 9;

    #if OS == .WINDOWS {
        if is_absolute_path("C:file") || is_absolute_path("\\file") return 10;
        if !is_absolute_path("C:\\file") || !is_absolute_path("//host/share") return 11;
        if path_to_string(parse_path("c:a\\..\\..\\b", true),, temp) != "c:../b" return 12;
        if path_to_string(parse_path("c:\\..\\.\\b\\", true),, temp) != "c:/b" return 13;
        if path_to_string(parse_path("\\..\\b", true),, temp) != "/b" return 14;
        dir, stem, ext, name := path_decomp("C:中.jai");
        if dir != "C:" || stem != "中" || ext != "jai" || name != "中.jai" return 15;
        if path_filename("\\\\srv\\share.ext") != "" return 16;
        if temp_join("C:base", "c:child") != "C:base/child" return 17;
        if temp_join("C:/base", "D:child") != "D:child" return 18;
        if temp_join("C:base", "\\child") != "C:/child" return 19;

        text := copy_string("\\\\srv\\share\\dir/../../é/",, temp);
        borrowed := parse_path(text);
        saved := copy_to_permanent(borrowed);
        defer free_permanent(saved);
        text[2] = #char "X";
        if saved.header_string != "\\\\srv\\share" || borrowed.header_string != "\\\\Xrv\\share" return 20;
        if path_to_string(saved, 0,, temp) != "//srv/share/" return 21;
        reduced := reduce_path(saved);
        if saved.words.count != 4 || path_to_string(reduced,, temp) != "//srv/share/é" return 22;
        if temp_join("//srv/share/old", "\\") != "//srv/share/" return 23;
        bare := parse_path("//srv/share");
        array_add(*bare.words, "child");
        if path_to_string(bare,, temp) != "//srv/share/child" return 24;
        if path_to_string(parse_path("C://", true),, temp) != "C:/" return 25;

        literal := "\\\\?\\UNC\\srv\\share\\a\\..\\.\\\\é/foo\\";
        parsed := parse_path(literal, true);
        if parsed.header_string != "\\\\?\\UNC\\srv\\share" return 30;
        owned := path_to_string(reduce_path(parsed));
        defer free(owned);
        if owned != literal || owned.data == literal.data return 31;
        if path_filename("\\\\?\\C:\\x/y") != "x/y" return 32;
        if temp_join("\\\\?\\C:\\a", "b/c") != "\\\\?\\C:\\a\\b\\c" return 33;
        if temp_join("\\\\?\\C:\\long", "a/b", "E:/") != "E:/" return 34;
        if path_to_string(parse_path("\\\\.\\pipe\\dir\\..\\name", true),, temp) != "\\\\.\\pipe\\name" return 35;
        if temp_join("\\\\?\\Volume{123}\\old", "\\new") != "\\\\?\\Volume{123}\\new" return 36;
    } else {
        if is_absolute_path("C:/foo") || is_absolute_path("\\foo") || !is_absolute_path("/foo") return 40;
        if path_to_string(parse_path("//src//./old/../main.jai/", true),, temp) != "//src/main.jai" return 41;
        if path_to_string(parse_path("C:a\\..\\b", true),, temp) != "C:a\\..\\b" return 42;
        if path_to_string(parse_path("/../../x", true),, temp) != "/x" return 43;
        if temp_join("a/b", "/x") != "/x" return 44;
        if path_filename("a\\b") != "b" return 45;
    }
    return 0;
}
