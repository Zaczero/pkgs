// Run on Unix as an ordinary user in an empty scratch directory.
#import "Basic";
F :: #import "File";
U :: #import "File_Utilities";
P :: #import "POSIX";

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        print("Unix copy check failed at line %\n", loc.line_number);
        exit(1);
    }
}

main :: () {
    require(P.mkdir("src", 0o700) == 0);
    require(P.mkdir("src/中", 0o700) == 0);
    require(F.write_entire_file("src/中/a\\b", "A\0B"));
    require(P.symlink("..", "src/中/up") == 0);
    require(!U.is_directory("src\0ignored"));
    require(P.errno() == P.EINVAL);
    require(!U.copy_directory("src/中/up/.", "out"));
    require(!U.copy_directory("src", "src/中"));
    require(P.mkdir("out", 0o300) == 0);
    copied := U.copy_directory("src/.", "out");
    require(P.chmod("out", 0o700) == 0);
    require(copied && !U.is_directory("out/中/up"));
    paths, listed := U.file_list("src", recursive = true, follow_directory_symlinks = true);
    require(listed && paths.count == 1);
    defer array_free(paths);
    defer free(paths[0]);
    // The returned path survives closedir and a second enumeration.
    outputs, found := U.file_list("out", recursive = true);
    require(found && outputs.count == 1);
    defer array_free(outputs);
    defer free(outputs[0]);
    require(paths[0] == "src/中/a\\b" && outputs[0] == "out/中/a\\b");
    bytes, read_ok := F.read_entire_file(outputs[0]);
    require(read_ok && bytes == "A\0B");
    free(bytes);
}
