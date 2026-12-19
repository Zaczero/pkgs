// Build-time helpers for Windows hosted Jai applications. Update resources
// before signing, with exclusive ownership of the output and build directory.
// We own neutral manifest/group 1 and neutral icon IDs 1..frame count. Other
// resources are retained. The borrowed executable path must name a regular file.
#scope_module
#import "Basic";
#import "Windows_Utf8";
W :: #import "Windows";
C :: #import "Compiler";
File :: #import "File";
Ico :: #import "Ico_File";
kernel32 :: #system_library "kernel32";

#scope_export

// Call in #run before linking. The GUI subsystem alone would make lld-link
// look for WinMain instead of the hosted Jai wide-argument CRT entry.
disable_runtime_console :: (workspace: C.Workspace = 0) {
    options := C.get_build_options(workspace);
    previous := options.additional_linker_arguments;
    args := NewArray(previous.count + 2, string, allocator = temp);
    if !args.data {
        C.compiler_report("Could not allocate Windows subsystem options");
        return;
    }
    for previous args[it_index] = it;
    args[previous.count] = "/subsystem:windows";
    args[previous.count + 1] = "/entry:wmainCRTStartup";
    options.additional_linker_arguments = args;
    C.set_build_options(options, workspace);
}

// Default to running as the invoking user. Supply an entire UTF-8 application
// manifest for other policies; the caller owns XML validity, as for an .rc file.
Manifest_Options :: struct {
    xml: string = #string XML
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0">
  <trustInfo xmlns="urn:schemas-microsoft-com:asm.v3">
    <security><requestedPrivileges>
      <requestedExecutionLevel level="asInvoker" uiAccess="false"/>
    </requestedPrivileges></security>
  </trustInfo>
</assembly>
XML
    ;
}

// On false, GetLastError reports the failure and the original file is intact.
add_manifest_to_executable :: (executable: string, options: Manifest_Options) -> bool {
    xml := options.xml;
    if !xml.data || xml.count <= 0 || xml.count > 0x7fffffff return invalid_data();
    encoded := utf8_to_wide(xml,, temp);
    if !encoded return false;
    return publish(executable, xml, "");
}

set_icon_by_filename :: (executable: string, icon: string) -> bool {
    bytes, ok := File.read_entire_file(icon, log_errors = false);
    if !ok return false;
    success := set_icon_by_data(executable, bytes);
    error := W.GetLastError();
    free(bytes.data);
    if !success W.SetLastError(error);
    return success;
}

set_icon_by_data :: (executable: string, data: []u8) -> bool {
    return set_icon_by_data(executable, to_string(data.data, data.count));
}

// Accept Ico_File's owned byte string without taking ownership. Validate all
// frames before editing; preserve the original encoded DIB or PNG data exactly.
set_icon_by_data :: (executable: string, data: string) -> bool {
    images, ok := Ico.read_ico_data(data, log_errors = false);
    if !ok return invalid_data();
    count := images.count;
    Ico.free_ico_images(*images);
    // ICONDIR's 16-byte entries become 14 bytes in RT_GROUP_ICON: replace
    // each file offset by the WORD ID of the corresponding RT_ICON.
    group := NewArray(6 + count*14, u8, allocator = temp);
    if !group.data {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return false;
    }
    memcpy(group.data, data.data, 6);
    for i: 0..count-1 {
        entry := 6 + i*14;
        memcpy(group.data + entry, data.data + 6 + i*16, 12);
        group[entry + 12] = cast(u8) ((i+1) & 255);
        group[entry + 13] = cast(u8) ((i+1) >> 8);
    }
    return publish(executable, to_string(group.data, group.count), data);
}

#scope_file

CopyFileW :: (source: *u16, destination: *u16, exclusive: W.BOOL) -> W.BOOL #foreign kernel32;
MoveFileExW :: (source: *u16, destination: *u16, flags: u32) -> W.BOOL #foreign kernel32;
BeginUpdateResourceW :: (path: *u16, clear: W.BOOL) -> W.HANDLE #foreign kernel32;
UpdateResourceW :: (update: W.HANDLE, kind: *u16, name: *u16, language: u16, data: *void, size: u32) -> W.BOOL #foreign kernel32;
EndUpdateResourceW :: (update: W.HANDLE, discard: W.BOOL) -> W.BOOL #foreign kernel32;

invalid_data :: () -> bool {
    W.SetLastError(13); // ERROR_INVALID_DATA
    return false;
}

// Directory fields are packed, including DWORDs at offsets not divisible by 4.
dword :: (p: *u8) -> u32 {
    value: u32;
    memcpy(*value, p, 4);
    return value;
}

write_resources :: (update: W.HANDLE, resource: string, ico: string) -> bool {
    RT_ICON :: 3;
    RT_GROUP_ICON :: 14;
    RT_MANIFEST :: 24;
    kind := RT_MANIFEST;
    if ico {
        kind = RT_GROUP_ICON;
        count := (resource.count - 6) / 14;
        for i: 0..count-1 {
            entry := ico.data + 6 + i*16;
            offset := cast(int) dword(entry + 12);
            size := dword(entry + 8);
            if UpdateResourceW(update, cast(*u16) RT_ICON, cast(*u16) (i+1), 0,
                               ico.data + offset, size) == .FALSE return false;
        }
    }
    return UpdateResourceW(update, cast(*u16) kind, cast(*u16) 1, 0,
                           resource.data, cast(u32) resource.count) != .FALSE;
}

// EndUpdateResourceW may fail while committing. Only let it edit an exclusive
// sibling, then replace in one same-volume rename; never delete the old image.
publish :: (executable: string, resource: string, ico: string) -> bool {
    input := utf8_to_wide(executable,, temp);
    if !input return false;
    // Resolve the current directory once. Do not accidentally edit a relative
    // path in another directory if a different thread changes the process CWD.
    capacity :: 32768;
    path := cast(*u16) alloc(capacity * 2, temp);
    if !path {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return false;
    }
    length := W.GetFullPathNameW(input, capacity, path, null);
    if !length return false;
    if length >= capacity {
        W.SetLastError(W.ERROR_INSUFFICIENT_BUFFER);
        return false;
    }
    leaf := cast(int) length;
    while leaf > 0 && path[leaf-1] != 92 && path[leaf-1] != 47 {
        if path[leaf-1] == 58 { // Not an alternate data stream.
            W.SetLastError(W.ERROR_INVALID_NAME);
            return false;
        }
        leaf -= 1;
    }
    directory := wide_to_utf8(path, cast(s32) leaf,, temp);
    if !directory return false;
    attrs := W.GetFileAttributesW(path);
    if attrs == W.INVALID_FILE_ATTRIBUTES return false;
    if (attrs & (W.FILE_ATTRIBUTE_REPARSE_POINT | W.FILE_ATTRIBUTE_DIRECTORY | W.FILE_ATTRIBUTE_READONLY)) != 0 {
        W.SetLastError(W.ERROR_ACCESS_DENIED);
        return false;
    }
    pid := W.GetCurrentProcessId();
    for index: 0..127 {
        stage, converted := utf8_to_wide(tprint("%~jai-%-%.tmp", directory, pid, index),, temp);
        if !converted return false;
        if CopyFileW(path, stage, .TRUE) == .FALSE {
            error := W.GetLastError();
            if error == W.ERROR_FILE_EXISTS || error == W.ERROR_ALREADY_EXISTS continue;
            return false;
        }
        update := BeginUpdateResourceW(stage, .FALSE);
        if update {
            if write_resources(update, resource, ico) {
                MOVEFILE_REPLACE_EXISTING :: 1;
                if EndUpdateResourceW(update, .FALSE) != .FALSE &&
                   MoveFileExW(stage, path, MOVEFILE_REPLACE_EXISTING) != .FALSE return true;
            } else {
                cause := W.GetLastError();
                EndUpdateResourceW(update, .TRUE);
                W.SetLastError(cause);
            }
        }
        cause := W.GetLastError();
        W.DeleteFileW(stage);
        W.SetLastError(cause);
        return false;
    }
    W.SetLastError(W.ERROR_FILE_EXISTS);
    return false;
}

#load "discovery.jai";
