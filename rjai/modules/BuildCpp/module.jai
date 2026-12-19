/*
Build host libraries from C (.c) and C++ sources. Pass an extensionless stem,
then files individually or as ..paths. Paths are relative to the build's
working directory. Use the host developer environment (including PATH):

  Linux: cc, c++, ar                     .a / .so
  macOS: Xcode command line tools         .a / .dylib (@rpath/<filename>)
  Windows: x64 MSVC developer prompt      .lib / .dll

On Windows use cl/link/lib, or #import "BuildCpp"(USE_LLVM = true) for
clang-cl and lld-link with x64 SDK and CRT paths configured. Export DLL entry
points in source. For stem foo the dynamic build owns foo.dll and foo.dll.lib;
link the latter with #library "foo.dll.lib" and ship foo.dll beside your exe.
Use #library "foo.lib" for the independent static archive. Keep the DLL leaf
ASCII for portability across Windows loader code pages. On macOS link the
dylib and set the consumer's -rpath. For siblings, import Compiler and use:
  #run set_build_options_dc(.{append_linker_arguments = string.["-rpath", "@loader_path"]});

Publish only after a successful link or archive. Serialize access to outputs:
DLL publication rolls back the import library on failure, but the pair isn't
atomic to concurrent readers or across crashes.

Pass individual compiler arguments in extra (also passed to the Unix dynamic
link driver), and dynamic link inputs in library_files. Do not override output
paths. No target argument selects cross-compilation.
*/

#module_parameters(USE_LLVM := false);

#import "Basic";
#import "File";
#import "Process";
#import "String";

#scope_export

build_cpp_static_lib :: (
    library_name: string,
    files: .. string,
    debug := false,
    extra: [] string = .[],
    working_directory := ""
) -> bool {
    return build_cpp_library(
        false,
        library_name,
        ..files,
        debug = debug,
        extra = extra,
        working_directory = working_directory,
    );
}

build_cpp_dynamic_lib :: (
    library_name: string,
    files: .. string,
    debug := false,
    extra: [] string = .[],
    library_files: [] string = .[]
) -> bool {
    return build_cpp_library(
        true,
        library_name,
        ..files,
        debug = debug,
        extra = extra,
        library_files = library_files,
    );
}

#scope_file

#if OS == .WINDOWS {
    W :: #import "Windows";
    Utf :: #import "Windows_Utf8";
    OBJECT_SUFFIX :: ".obj";
    SEPARATOR :: "\\";
    STATIC_SUFFIX :: ".lib";
    DYNAMIC_SUFFIX :: ".dll";
} else {
    #import "System";
    #import "POSIX";
    mkdtemp :: (template: *u8) -> *u8 #foreign libc;
    OBJECT_SUFFIX :: ".o";
    SEPARATOR :: "/";
    STATIC_SUFFIX :: ".a";
    #if OS == .MACOS {
        DYNAMIC_SUFFIX :: ".dylib";
    } else {
        DYNAMIC_SUFFIX :: ".so";
    }
}

build_cpp_library :: (
    dynamic: bool,
    library_name: string,
    files: .. string,
    debug: bool,
    extra: [] string,
    library_files: [] string = .[],
    working_directory := ""
) -> bool {
    if contains_nul(library_name) || contains_nul(working_directory) {
        log_error("BuildCpp: library and working-directory paths cannot contain NUL bytes.");
        return false;
    }
    if !library_name {
        log_error("BuildCpp: library name must not be empty.");
        return false;
    }
    if files.count == 0 {
        log_error("BuildCpp: at least one source file is required for '%'.", library_name);
        return false;
    }

    output_base := build_output_base(working_directory, library_name);
    if !output_base {
        log_error("BuildCpp: could not resolve the output path for '%'.", library_name);
        return false;
    }
    defer free(output_base);
    suffix := ifx dynamic then DYNAMIC_SUFFIX else STATIC_SUFFIX;
    output_path, output_path_ok := join(output_base, suffix);
    if !output_path_ok {
        log_error("BuildCpp: could not allocate the output path for '%'.", library_name);
        return false;
    }
    defer free(output_path);
    temporary_directory := make_build_temporary_directory(output_base);
    if !temporary_directory return false;
    temporary_output := tprint("%%%", temporary_directory, SEPARATOR, path_filename(output_path));

    object_files: [..] string;
    defer array_free(object_files);
    defer cleanup_build_directory(temporary_directory, temporary_output, *object_files);

    for files {
        object_path := tprint("%%object_%%", temporary_directory, SEPARATOR, it_index, OBJECT_SUFFIX);
        array_add(*object_files, object_path);
        if !compile_build_source(
            it,
            object_path,
            dynamic,
            debug,
            extra,
            working_directory,
        ) {
            return false;
        }
    }

    link_arguments: [..] string;
    defer array_free(link_arguments);
    #if OS == .WINDOWS {
        if dynamic {
            linker := ifx USE_LLVM then "lld-link.exe" else "link.exe";
            array_add(*link_arguments, linker, "/NOLOGO", "/DLL", tprint("/OUT:%", temporary_output));
            array_add(*link_arguments, tprint("/IMPLIB:%\\exports.lib", temporary_directory));
        } else {
            #if USE_LLVM {
                array_add(*link_arguments, "lld-link.exe", "/lib");
            } else {
                array_add(*link_arguments, "lib.exe");
            }
            array_add(*link_arguments, "/NOLOGO", tprint("/OUT:%", temporary_output));
        }
    } else {
        if dynamic {
            #if OS == .MACOS {
                // Never record the staging path as the dylib's identity.
                array_add(*link_arguments, "c++", "-dynamiclib", "-install_name", tprint("@rpath/%", path_filename(output_path)));
                array_add(*link_arguments, "-o", temporary_output);
            } else {
                array_add(*link_arguments, "c++", "-shared", "-fPIC", "-o", temporary_output);
            }
        } else {
            array_add(*link_arguments, "ar", "rcs", temporary_output);
        }
    }
    append_arguments(*link_arguments, object_files);
    if dynamic {
        #if OS != .WINDOWS {
            append_arguments(*link_arguments, extra);
        }
        append_arguments(*link_arguments, library_files);
    }

    if !run_build_command(link_arguments, working_directory) return false;
    #if OS == .WINDOWS {
        if dynamic return publish_dll(temporary_directory, temporary_output, output_path);
    }
    return publish_file(temporary_output, output_path);
}

publish_file :: (temporary_output: string, output_path: string) -> bool {
    if !file_move(temporary_output, output_path) {
        #if OS == .WINDOWS {
            code := W.GetLastError();
            log_error("BuildCpp: could not publish '%' (error %).", output_path, code);
        } else {
            error_code, error_message := get_error_value_and_string();
            defer free(error_message);
            log_error("BuildCpp: could not publish '%': % (error %).", output_path, error_message, error_code);
        }
        return false;
    }
    return true;
}

#if OS == .WINDOWS {
    // Commit the DLL last: a sharing violation on a loaded image must not
    // strand the previous build with an import library for the new exports.
    publish_dll :: (directory: string, staged: string, output: string) -> bool {
        incoming := tprint("%\\exports.lib", directory);
        backup := tprint("%\\previous.lib", directory);
        destination := tprint("%.lib", output);
        wide, valid := Utf.utf8_to_wide(destination,, temp);
        if !valid {
            log_error("BuildCpp: cannot convert import library path '%'.", destination);
            return false;
        }
        attributes := W.GetFileAttributesW(wide);
        had_previous := attributes != W.INVALID_FILE_ATTRIBUTES;
        if had_previous {
            // A plain move can rename a directory too; never take ownership of one.
            if attributes & (W.FILE_ATTRIBUTE_DIRECTORY | W.FILE_ATTRIBUTE_REPARSE_POINT | W.FILE_ATTRIBUTE_READONLY) {
                log_error("BuildCpp: expected a writable regular import library at '%'.", destination);
                return false;
            }
            if !file_move(destination, backup) {
                code := W.GetLastError();
                log_error("BuildCpp: cannot back up '%' (error %).", destination, code);
                return false;
            }
        } else {
            code := W.GetLastError();
            if code != W.ERROR_FILE_NOT_FOUND {
                log_error("BuildCpp: cannot inspect '%' (error %).", destination, code);
                return false;
            }
        }

        installed := file_move(incoming, destination);
        if !installed {
            code := W.GetLastError();
            log_error("BuildCpp: cannot publish '%' (error %); check DLL exports.", destination, code);
        } else if publish_file(staged, output) {
            if had_previous && !file_delete(backup) {
                code := W.GetLastError();
                log_error("BuildCpp: published DLL but could not delete '%' (error %).", backup, code);
            }
            return true;
        }

        if had_previous {
            // Never delete this backup in unconditional staging cleanup.
            if !file_move(backup, destination) {
                code := W.GetLastError();
                log_error("BuildCpp: restore '%' from '%' manually (rollback error %).", destination, backup, code);
            }
        } else if installed && !file_delete(destination) {
            code := W.GetLastError();
            log_error("BuildCpp: cannot roll back '%' (error %).", destination, code);
        }
        return false;
    }

    build_output_base :: (working_directory: string, library_name: string) -> string {
        path := path_join(working_directory, library_name, separator = #char "\\");
        if !path return "";
        defer free(path);
        wide, valid := Utf.utf8_to_wide(path,, temp);
        if !valid return "";
        capacity := W.GetFullPathNameW(wide, 0, null, null);
        if capacity == 0 {
            code := W.GetLastError();
            log_error("BuildCpp: GetFullPathNameW failed (error %).", code);
            return "";
        }
        data := cast(*u16) talloc(2 * cast(s64) capacity);
        if !data return "";
        count := W.GetFullPathNameW(wide, capacity, data, null);
        if count == 0 {
            code := W.GetLastError();
            log_error("BuildCpp: GetFullPathNameW failed (error %).", code);
            return "";
        }
        if count >= capacity return "";
        result, ok := Utf.wide_to_utf8(data, cast(s32) count, context.allocator);
        if !ok return "";
        return result;
    }

    make_build_temporary_directory :: (output_base: string) -> string {
        parent := path_strip_filename(output_base);
        pid := W.GetCurrentProcessId();
        // Only a successful CreateDirectoryW grants ownership and cleanup.
        for 0..1023 {
            path := tprint("%.buildcpp.%.%", parent, pid, it);
            wide, valid := Utf.utf8_to_wide(path,, temp);
            if !valid return "";
            if W.CreateDirectoryW(wide, null) != .FALSE {
                result := copy_string(path);
                if !result delete_directory(path);
                return result;
            }
            code := W.GetLastError();
            if code != W.ERROR_ALREADY_EXISTS {
                log_error("BuildCpp: could not create '%' (error %).", path, code);
                return "";
            }
        }
        log_error("BuildCpp: all temporary names in '%' are occupied.", parent);
        return "";
    }
} else {
    build_output_base :: (working_directory: string, library_name: string) -> string {
        if is_absolute_path(library_name) || is_absolute_path(working_directory) {
            return path_join(working_directory, library_name);
        }
        cwd := Basic.get_working_directory();
        if !cwd return "";
        defer free(cwd);
        return path_join(cwd, working_directory, library_name);
    }

    make_build_temporary_directory :: (output_base: string) -> string {
        template := temp_c_string(tprint("%.buildcpp.XXXXXX", path_strip_filename(output_base)));
        if template == null {
            log_error("BuildCpp: could not allocate a temporary directory name.");
            return "";
        }
        directory := mkdtemp(template);
        if directory == null {
            error_code, error_message := get_error_value_and_string();
            defer free(error_message);
            log_error(
                "BuildCpp: could not create a temporary directory beside '%': % (error %).",
                output_base,
                error_message,
                error_code,
            );
            return "";
        }
        result := copy_string(to_string(directory));
        if !result {
            delete_directory(to_string(directory));
            log_error("BuildCpp: could not retain the temporary directory name.");
            return "";
        }
        return result;
    }
}

contains_nul :: (value: string) -> bool {
    for value if it == 0 return true;
    return false;
}

compile_build_source :: (
    source_file: string,
    object_file: string,
    dynamic: bool,
    debug: bool,
    extra: [] string,
    working_directory: string
) -> bool {
    extension, has_extension := path_extension(source_file);
    is_c := has_extension && extension == "c";
    arguments: [..] string;
    defer array_free(arguments);
    #if OS == .WINDOWS {
        compiler := ifx USE_LLVM then "clang-cl.exe" else "cl.exe";
        array_add(*arguments, compiler, "/nologo", "/c", "/MD");
        if !is_c array_add(*arguments, "/EHsc");
        if debug {
            // Embed symbols in each object instead of referring to a staged compiler PDB.
            array_add(*arguments, "/Od", "/Z7");
        } else {
            array_add(*arguments, "/O2");
        }
        append_arguments(*arguments, extra);
        language := ifx is_c then "/Tc" else "/Tp";
        array_add(*arguments, tprint("/Fo%", object_file), tprint("%%", language, source_file));
    } else {
        compiler := ifx is_c then "cc" else "c++";
        array_add(*arguments, compiler, "-c");
        if dynamic array_add(*arguments, "-fPIC");
        if debug {
            array_add(*arguments, "-g");
        } else {
            array_add(*arguments, "-O2");
        }
        append_arguments(*arguments, extra);
        array_add(*arguments, "-o", object_file, source_file);
    }
    return run_build_command(arguments, working_directory);
}

append_arguments :: (arguments: *[..] string, values: [] string) {
    if values.count > 0 array_add(arguments, ..values);
}

run_build_command :: (arguments: [] string, working_directory: string) -> bool {
    result, stdout, stderr, timed_out := run_command(
        ..arguments,
        working_directory = working_directory,
        capture_and_return_output = true,
    );
    defer free(stdout);
    defer free(stderr);

    if !timed_out && result.type == .EXITED && result.exit_code == 0 return true;

    if stdout write_string(stdout);
    if stderr write_string(stderr, to_standard_error = true);

    command := get_quoted_command_string(arguments);
    if timed_out {
        log_error("BuildCpp: command timed out: %", command);
    } else if result.type == .FAILED_TO_LAUNCH {
        log_error("BuildCpp: could not launch command: %", command);
    } else if result.type == .EXITED {
        log_error("BuildCpp: command failed with exit code %: %", result.exit_code, command);
    } else if result.type == .SIGNALED {
        log_error("BuildCpp: command terminated by signal %: %", result.signal, command);
    } else {
        log_error("BuildCpp: command ended in process state %: %", result.type, command);
    }
    return false;
}

cleanup_build_directory :: (
    directory: string,
    temporary_output: string,
    object_files: *[..] string
) {
    for object_files.* file_delete(it);
    file_delete(temporary_output);
    #if OS == .WINDOWS {
        file_delete(tprint("%\\exports.lib", directory));
        file_delete(tprint("%\\exports.exp", directory));
    }
    delete_directory(directory);
    free(directory);
}
