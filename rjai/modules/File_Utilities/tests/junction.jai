// In an empty NTFS directory with cmd.exe:
// mkdir tree other out
// mklink /J tree\loop "%CD%\tree"
// mklink /J out\child "%CD%\other"
// jai run junction.jai
#import "Basic";
U :: #import "File_Utilities";
F :: #import "File";

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        print("Junction check failed at line %\n", loc.line_number);
        exit(1);
    }
}

link_seen :: (info: *U.File_Visit_Info, calls: *int) {
    require(info.is_symlink && info.is_directory && info.short_name == "loop");
    calls.* += 1;
}

main :: () {
    require(U.is_directory("tree/loop") && U.is_directory("out/child"));
    calls: int;
    require(U.visit_files("tree", true, *calls, link_seen, visit_symlinks = true, follow_directory_symlinks = true));
    require(calls == 1);
    require(!U.copy_directory("tree/loop/.", "other"));
    require(!U.copy_directory("tree", "out/child/"));
    require(U.copy_directory("tree", "other"));
    require(!F.file_exists("other/loop"));
    require(F.make_directory_if_it_does_not_exist("tree/child"));
    require(F.write_entire_file("tree/child/x", "hello"));
    require(!U.copy_directory("tree", "out"));
    require(!F.file_exists("other/x"));
    print("Junctions OK\n");
}
