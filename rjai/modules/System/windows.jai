// Win32 error queries.
#scope_file

Win :: #import "Windows";
Utf :: #import "Windows_Utf8";
kernel32 :: #system_library "kernel32";
FormatMessageW :: (flags: u32, source: *void, message: u32, language: u32,
    buffer: **u16, size: u32, arguments: *void) -> u32 #foreign kernel32;
FORMAT_MESSAGE_ALLOCATE_BUFFER :: 0x100;
FORMAT_MESSAGE_IGNORE_INSERTS :: 0x200;
FORMAT_MESSAGE_FROM_SYSTEM :: 0x1000;

#scope_export

OS_Error_Code :: #type,isa u32;

get_error_value :: () -> OS_Error_Code {
    return cast(OS_Error_Code) Win.GetLastError();
}

get_error_string :: (error_code: Error_Number) -> string {
    message: *u16;
    flags: u32 = FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS | FORMAT_MESSAGE_ALLOCATE_BUFFER;
    count := FormatMessageW(flags, null, error_code, 0, *message, 0, null);
    if !count return "";
    result, ok := Utf.wide_to_utf8(message, xx count);
    error := Win.GetLastError();
    Win.LocalFree(message);
    if !ok Win.SetLastError(error);
    return result;
}
