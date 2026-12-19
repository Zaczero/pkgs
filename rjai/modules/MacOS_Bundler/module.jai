// Build a new unsigned name.app in a caller-controlled macOS working directory.
// Keep cwd and inputs stable until return. A preexisting destination (including a
// symlink) is never replaced. At runtime, check the boolean result.
// In #run a failure stops the build after staging cleanup, even for statement
// calls. Use try_create_app_bundle for recoverable failures in a build script.
// The executable becomes Contents/MacOS/name. Resources go under Contents/Resources,
// retaining their enclosing directory unless only_copy_subdirectories_and_files.
// Supply an ICNS or a square image readable by sips; empty paths omit those inputs.
// Set write_plist=false to provide your own metadata before launching or signing.
create_app_bundle :: (name: string, executable_path: string, icon_path := "", resources_path := "",
                      only_copy_subdirectories_and_files := false, write_plist := true) -> bool {
    ok := try_create_app_bundle(name, executable_path, icon_path, resources_path,
                                only_copy_subdirectories_and_files, write_plist);
    if #compile_time {
        if !ok {
            C :: #import "Compiler";
            C.compiler_report(tprint("MacOS_Bundler: could not publish %.app", name));
        }
    }
    return ok;
}

// Same staging and publication contract, but failure always returns false.
try_create_app_bundle :: (name: string, executable_path: string, icon_path := "", resources_path := "",
                          only_copy_subdirectories_and_files := false, write_plist := true) -> bool #must {
    auto_release_temp();
    if !leaf(name) || !executable_path || has_zero(executable_path) || has_zero(icon_path) || has_zero(resources_path) {
        return fail("invalid bundle name or input path", name);
    }
    for name if it < 32 || it == #char "/" || it == #char ":" return fail("invalid name", name);

    destination := tprint("%.app", name);
    info: P.stat_t;
    if P.lstat(temp_c_string(destination), *info) == 0 return fail("already exists", destination);
    if P.errno() != P.ENOENT return os_failure("lstat", destination);

    // Only the fresh private scratch directory belongs to us. Move its app
    // child out atomically, never cleaning up through the destination name.
    buffer := temp_c_string(".bundle.XXXXXX");
    if !buffer return fail("cannot allocate temporary path", destination);
    if !mkdtemp(buffer) return os_failure("mkdtemp", destination);
    scratch := to_string(buffer);
    defer {
        if removefile(buffer, null, REMOVEFILE_RECURSIVE) != 0 os_failure("removefile", scratch);
    }
    app := tprint("%/app", scratch);
    contents := tprint("%/Contents", app);
    binaries := tprint("%/MacOS", contents);
    resources := tprint("%/Resources", contents);
    if !directory(app) || !directory(contents) || !directory(binaries) || !directory(resources) return false;
    program := tprint("%/%", binaries, name);
    if P.access(temp_c_string(executable_path), P.X_OK) != 0 return os_failure("execute access", executable_path);
    if !copy_regular(executable_path, program) return false;
    if P.chmod(temp_c_string(program), 0x1ed) != 0 return os_failure("chmod", program); // 0755

    if resources_path.count {
        source := resources_path;
        while source.count > 1 && source[source.count-1] == #char "/" source.count -= 1;
        target := resources;
        if !only_copy_subdirectories_and_files {
            base := source;
            for source if it == #char "/" base = to_string(source.data + it_index + 1, source.count - it_index - 1);
            if !leaf(base) return fail("expected a named resource directory", source);
            target = tprint("%/%", resources, base);
            if !directory(target) return false;
        }
        cwd: P.stat_t;
        if P.stat(".", *cwd) != 0 return os_failure("stat", ".");
        if !copy_contents(source, target, *cwd) return false;
    }
    if icon_path.count && !make_icon(icon_path, scratch, resources) return false;
    if write_plist && !make_plist(name, contents, icon_path.count != 0) return false;
    if renamex_np(temp_c_string(app), temp_c_string(destination), RENAME_EXCL) != 0 return os_failure("publish", destination);
    return true;
}

#scope_file
#import "Basic";
P :: #import "POSIX";
F :: #import "File";
Process :: #import "Process";
System :: #system_library "System";
mkdtemp :: (pattern: *u8) -> *u8 #foreign System;
renamex_np :: (src: *u8, dst: *u8, flags: u32) -> s32 #foreign System;
RENAME_EXCL :: 4;
removefile :: (path: *u8, state: *void, flags: u32) -> s32 #foreign System;
REMOVEFILE_RECURSIVE :: 1;
copyfile :: (src: *u8, dst: *u8, state: *void, flags: u32) -> s32 #foreign System;
COPYFILE_DATA :: 1 << 3;
COPYFILE_EXCL :: 1 << 17;
COPYFILE_NOFOLLOW :: (1 << 18) | (1 << 19);

fail :: (reason: string, path: string) -> bool {
    print("MacOS_Bundler: %: %\n", reason, path, to_standard_error = true);
    return false;
}

os_failure :: (operation: string, path: string) -> bool {
    code := P.__errno_location().*;
    return fail(tprint("% (errno %)", operation, code), path);
}

has_zero :: (path: string) -> bool {
    for path if !it return true;
    return false;
}

leaf :: (s: string) -> bool {
    return s.count > 0 && s != "." && s != ".." && !has_zero(s);
}

directory :: (path: string) -> bool {
    if P.mkdir(temp_c_string(path), 0x1ed) != 0 return os_failure("mkdir", path);
    return true;
}

copy_regular :: (src: string, dst: string) -> bool {
    info: P.stat_t;
    from := temp_c_string(src);
    if P.lstat(from, *info) != 0 return os_failure("lstat", src);
    if !P.S_ISREG(info.st_mode) return fail("expected a regular file", src);
    if copyfile(from, temp_c_string(dst), null, COPYFILE_DATA | COPYFILE_EXCL | COPYFILE_NOFOLLOW) != 0 {
        return os_failure("copyfile", src);
    }
    return true;
}

copy_contents :: (src: string, dst: string, cwd: *P.stat_t) -> bool {
    info: P.stat_t;
    path := temp_c_string(src);
    if P.lstat(path, *info) != 0 return os_failure("lstat", src);
    if !P.S_ISDIR(info.st_mode) return fail("expected a resource directory", src);
    if info.st_dev == cwd.st_dev && info.st_ino == cwd.st_ino return fail("resources contain the output directory", src);
    dir := P.opendir(path);
    if !dir return os_failure("opendir", src);
    defer P.closedir(dir);
    while true {
        auto_release_temp();
        P.__errno_location().* = 0;
        entry := P.readdir(dir);
        if !entry {
            if P.__errno_location().* != 0 return os_failure("readdir", src);
            break;
        }
        name := to_string(entry.d_name.data);
        if !leaf(name) continue;
        child := tprint("%/%", src, name);
        target := tprint("%/%", dst, name);
        if P.lstat(temp_c_string(child), *info) != 0 return os_failure("lstat", child);
        if P.S_ISDIR(info.st_mode) {
            if !directory(target) || !copy_contents(child, target, cwd) return false;
        } else if !copy_regular(child, target) return false;
    }
    return true;
}

tool :: (args: .. string) -> bool {
    result := Process.run_command(..args);
    if result.type == .FAILED_TO_LAUNCH || result.type == .FAILED_TO_COLLECT return os_failure("run", args[0]);
    if result.type == .EXITED && result.exit_code == 0 return true;
    return fail(tprint("% (exit %, signal %)", result.type, result.exit_code, result.signal), args[0]);
}

make_icon :: (src: string, scratch: string, resources: string) -> bool {
    output := tprint("%/icon_data.icns", scratch);
    if src.count >= 5 && to_string(src.data + src.count - 5, 5) == ".icns" {
        if !copy_regular(src, output) return false;
    } else {
        // A private input name prevents option parsing even for a leading '-'.
        input := tprint("%/source", scratch);
        icons := tprint("%/app.iconset", scratch);
        if !copy_regular(src, input) || !directory(icons) return false;
        sizes: [5] int = .[16, 32, 128, 256, 512];
        for size: sizes {
            for scale: 1..2 {
                suffix := ifx scale == 2 then "@2x" else "";
                png := tprint("%/icon_%x%%.png", icons, size, size, suffix);
                pixels := tprint("%", size * scale);
                if !tool("/usr/bin/sips", "-s", "format", "png", "-z", pixels, pixels, input, "--out", png) return false;
            }
        }
        if !tool("/usr/bin/iconutil", "-c", "icns", "-o", output, icons) return false;
    }
    // Decode the finished file before installing it; a resource of the same
    // name must fail rather than being silently overwritten.
    check := tprint("%/check.iconset", scratch);
    if !tool("/usr/bin/iconutil", "-c", "iconset", "-o", check, output) return false;
    return copy_regular(output, tprint("%/icon_data.icns", resources));
}

make_plist :: (name: string, contents: string, has_icon: bool) -> bool {
    text, identifier: String_Builder;
    defer free_buffers(*text);
    defer free_buffers(*identifier);
    HEX :: "0123456789abcdef";
    for name {
        if it == #char "&" append(*text, "&amp;");
        else if it == #char "<" append(*text, "&lt;");
        else if it == #char ">" append(*text, "&gt;");
        else append(*text, it);
        append(*identifier, HEX[it >> 4]);
        append(*identifier, HEX[it & 15]);
    }
    if text.failed || identifier.failed return fail("cannot build metadata", name);
    escaped := builder_to_string(*text, allocator = temp);
    id := builder_to_string(*identifier, allocator = temp);
    if !escaped || !id return fail("cannot allocate metadata", name);
    icon := ifx has_icon then "<key>CFBundleIconFile</key><string>icon_data.icns</string>" else "";
    PLIST :: #string XML
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
    <key>CFBundlePackageType</key><string>APPL</string>
    <key>CFBundleExecutable</key><string>%</string>
    <key>CFBundleName</key><string>%</string>
    <key>CFBundleIdentifier</key><string>local.app.%</string>
    <key>CFBundleVersion</key><string>1</string>
    %
</dict></plist>
XML
    xml := tprint(PLIST, escaped, escaped, id, icon);
    path := tprint("%/Info.plist", contents);
    if !F.write_entire_file(path, xml) return os_failure("write", path);
    return tool("/usr/bin/plutil", "-lint", path);
}
