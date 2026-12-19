// Shared by diagnostic labels and Print_Color. Borrow the current standard
// handle for one scope; never close it or change the shared console mode.
#scope_file;
kernel32 :: #system_library "kernel32";
GetStdHandle :: (id: s32) -> *void #foreign kernel32;
GetConsoleMode :: (handle: *void, mode: *u32) -> s32 #foreign kernel32;
GetConsoleScreenBufferInfo :: (handle: *void, info: *Screen_Info) -> s32 #foreign kernel32;
SetConsoleTextAttribute :: (handle: *void, attributes: u16) -> s32 #foreign kernel32;
GetEnvironmentVariableW :: (key: *u16, value: *u16, capacity: u32) -> u32 #foreign kernel32;

Screen_Info :: struct {
    size: [2]s16;
    cursor: [2]s16;
    attributes: u16;
    window: [4]s16;
    maximum: [2]s16;
}
#assert size_of(Screen_Info) == 22;

#scope_export;
Output :: struct {
    handle: *void;
    attributes: u16;
    ansi: bool;
}

output :: (stderr: bool) -> Output #no_context {
    if #compile_time return .{};
    handle := GetStdHandle(ifx stderr then -12 else -11);
    mode: u32;
    info: Screen_Info;
    // GetConsoleMode alone also accepts a console input handle.
    if !GetConsoleMode(handle, *mode) || !GetConsoleScreenBufferInfo(handle, *info) return .{};
    no_color := u16.[#char "N", #char "O", #char "_", #char "C", #char "O", #char "L", #char "O", #char "R", 0];
    term := u16.[#char "T", #char "E", #char "R", #char "M", 0];
    value: [5]u16;
    if GetEnvironmentVariableW(no_color.data, value.data, 5) != 0 return .{};
    if GetEnvironmentVariableW(term.data, value.data, 5) == 4
        && value[0] == #char "d" && value[1] == #char "u"
        && value[2] == #char "m" && value[3] == #char "b" return .{};
    // ENABLE_PROCESSED_OUTPUT | ENABLE_VIRTUAL_TERMINAL_PROCESSING
    return .{handle, info.attributes, (mode & 5) == 5};
}

set_foreground :: (dest: Output, foreground: u16) -> bool #no_context {
    return SetConsoleTextAttribute(dest.handle, (dest.attributes & 0xfff0) | foreground) != 0;
}

restore :: (dest: Output) #no_context {
    if dest.handle SetConsoleTextAttribute(dest.handle, dest.attributes);
}
