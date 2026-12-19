// Run in a fresh directory with jai run native_library.jai. An intentional
// compile error must leave the archive usable by the subsequent dynamic link.
#import "Basic";
// On Windows put installed jai, clang-cl and lld-link on PATH and set
// INCLUDE and LIB for the x64 SDK and CRT. No Visual Studio frontend needed.
#import "BuildCpp"(USE_LLVM = true);
F :: #import "File";
P :: #import "Process";

require :: (ok: bool, loc := #caller_location) {
    if !ok {
        print("BuildCpp check failed at line %\n", loc.line_number);
        exit(1);
    }
}

run :: (args: ..string) {
    status := P.run_command(..args);
    require(status.type == .EXITED && status.exit_code == 0);
}

main :: () {
    dir := "library 中";
    require(!F.file_exists(dir));
    require(F.make_directory_if_it_does_not_exist(dir));
    c_path := "library 中/value é.c";
    require(F.write_entire_file(c_path, "#ifdef __cplusplus\n#error expected C\n#endif\nint value(void) { return VALUE; }\n"));
    archive: string;
    flags: []string;
    #if OS == .WINDOWS {
        archive = "library 中/mixed é.lib";
        flags = .["/DVALUE=41"];
    } else {
        archive = "library 中/mixed é.a";
        flags = .["-DVALUE=41", "-fPIC"];
    }
    require(build_cpp_static_lib("mixed é", files = "value é.c", extra = flags, working_directory = dir));
    original, loaded := F.read_entire_file(archive);
    require(loaded && original.count > 0);
    defer free(original);
    require(F.write_entire_file(c_path, "#error intentional failed rebuild\n"));
    require(!build_cpp_static_lib("mixed é", "value é.c", working_directory = dir));
    rebuilt, read_ok := F.read_entire_file(archive);
    require(read_ok && rebuilt == original);
    defer free(rebuilt);

    sources: [2]string = .["library 中/wrapper é.cpp", "library 中/one.c"];
    require(F.write_entire_file(sources[0], #string CPP
extern "C" int value(void);
extern "C" int one(void);
extern "C"
#ifdef _WIN32
__declspec(dllexport)
#endif
int answer(void) { return value() + one(); }
CPP
    ));
    require(F.write_entire_file(sources[1], "int one(void) { return 1; }\n"));
    require(build_cpp_dynamic_lib("library 中/mixed é", ..sources, debug = true, library_files = .[archive]));
    after, still_present := F.read_entire_file(archive);
    require(still_present && after == original);
    defer free(after);

    require(F.write_entire_file("consumer.c", #string C
#ifdef _WIN32
#include <windows.h>
int main(void) {
    HMODULE m = LoadLibraryW(L"library \u4e2d\\mixed \u00e9.dll");
    if (!m) return 1;
    int (*answer)(void) = (int (*)(void))GetProcAddress(m, "answer");
    return !answer || answer() != 42;
}
#else
extern int answer(void);
int main(void) { return answer() != 42; }
#endif
C
    ));
    #if OS == .WINDOWS {
        run("clang-cl.exe", "/nologo", "/c", "/MD", "consumer.c");
        run("lld-link.exe", "/out:consumer.exe", "consumer.obj", "kernel32.lib");
        run(".\\consumer.exe");

        // Force failure after linking, when the DLL would replace a directory.
        require(F.make_directory_if_it_does_not_exist("blocked.dll"));
        require(!build_cpp_dynamic_lib("blocked", ..sources, library_files = .[archive]));
        require(!F.file_exists("blocked.dll.lib"));
        require(F.write_entire_file("blocked.dll.lib", "previous"));
        require(!build_cpp_dynamic_lib("blocked", ..sources, library_files = .[archive]));
        restored, ok := F.read_entire_file("blocked.dll.lib");
        require(ok && restored == "previous");
        defer free(restored);
        require(F.delete_directory("blocked.dll"));

        // A separate installed compiler links a fresh user program. Use a
        // portable DLL leaf, and distinguish the two same-stem libraries by
        // calling one symbol available only from each of them.
        require(build_cpp_static_lib("peer", sources[1]));
        require(build_cpp_dynamic_lib("peer", ..sources, library_files = .[archive]));
        require(F.write_entire_file("linked.jai", #string JAI
#import "Basic";
Image :: #library "peer.dll";
probe :: () -> s32 #foreign Image "answer";
#assert #run probe() == 42;
Shared :: #library "peer.dll.lib";
Archive :: #library "peer.lib";
answer :: () -> s32 #foreign Shared;
one :: () -> s32 #foreign Archive;
main :: () {
    if one() != 1 || answer() != 42 exit(1);
    print("BuildCpp linked both libraries.\n");
}
JAI
        ));
        run("jai.exe", "build", "linked.jai", "-o", "linked.exe");
        run(".\\linked.exe");

        // The shared-only stem must not collapse into the archive. CTFE
        // opens peer.dll while the native link uses peer.dll.lib.
        require(F.write_entire_file("stems.jai", #string JAI
#import "Basic";
Shared :: #library,no_static_library "peer";
Archive :: #library,no_dll "peer";
answer :: () -> s32 #foreign Shared;
one :: () -> s32 #foreign Archive;
#assert #run answer() == 42;
main :: () { if one() != 1 || answer() != 42 exit(1); }
JAI
        ));
        run("jai.exe", "build", "stems.jai", "-o", "stems.exe");
        run(".\\stems.exe");
        require(F.write_entire_file("default.jai", #string JAI
#import "Basic";
Shared :: #library "peer";
answer :: () -> s32 #foreign Shared;
#assert #run answer() == 42;
main :: () { if answer() != 42 exit(1); }
JAI
        ));
        run("jai.exe", "build", "default.jai", "-o", "default.exe");
        run(".\\default.exe");
    } else {
        #if OS == .MACOS {
            require(F.write_entire_file("linked.jai", #string JAI
#import "Basic";
#import "Compiler";
#run set_build_options_dc(.{append_linker_arguments = string.["-rpath", "@loader_path/library 中"]});
Image :: #library,no_static_library "library 中/mixed é";
probe :: () -> s32 #foreign Image "answer";
#assert #run probe() == 42;
Shared :: #library "library 中/mixed é.dylib";
answer :: () -> s32 #foreign Shared;
main :: () { if answer() != 42 exit(1); }
JAI
            ));
            run("jai", "build", "linked.jai", "-o", "linked");
            run("./linked");
            run("cc", "consumer.c", "library 中/mixed é.dylib", "-Wl,-rpath,@loader_path/library 中", "-o", "consumer");
        } else {
            run("cc", "consumer.c", "library 中/mixed é.so", "-o", "consumer");
        }
        run("./consumer");
    }
}
