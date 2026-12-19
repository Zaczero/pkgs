// Strict Windows conversions. Results belong to the selected allocator (by
// default context.allocator); release with Basic.free using that allocator.
// On failure no allocation transfers and GetLastError reports the reason.
#scope_file
#import "Basic";
W :: #import "Windows";

#scope_export

// By default convert the entire view as a Win32 name: reject interior zeros
// rather than letting a path, argument or environment variable be truncated.
// An explicit byte count selects a counted prefix and preserves embedded zeros
// (e.g. a dialog filter). The returned UTF-16 count excludes our trailing zero.
utf8_to_wide :: (value: string, length: s32 = -1, allocator: Allocator = .{}) -> *u16, bool, s32 {
    if length < -1 || value.count < 0 || length > value.count || (value.count > 0 && value.data == null) {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return null, false, 0;
    }
    bytes := length;
    if bytes == -1 {
        if value.count > 0x7fffffff {
            W.SetLastError(W.ERROR_ARITHMETIC_OVERFLOW);
            return null, false, 0;
        }
        for value {
            if it == 0 {
                W.SetLastError(W.ERROR_INVALID_NAME);
                return null, false, 0;
            }
        }
        bytes = cast(s32) value.count;
    }

    // UTF-16 never needs more code units than UTF-8 bytes. Reserve one
    // extra unit even for empty input (the SDK rejects a byte count of 0).
    data := cast(*u16) alloc((cast(int) bytes + 1) * size_of(u16), allocator);
    if !data {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return null, false, 0;
    }
    units: s32;
    if bytes > 0 {
        units = W.MultiByteToWideChar(W.CP_UTF8, W.MB_ERR_INVALID_CHARS, value.data, bytes, data, bytes);
        if units == 0 {
            error := W.GetLastError();
            free(data, allocator);
            W.SetLastError(error);
            return null, false, 0;
        }
    }
    data[units] = 0;
    return data, true, units;
}

// Pass a readable, NUL-terminated pointer or the exact number of readable
// UTF-16 units (not bytes). In counted mode every NUL is data. In terminated
// mode Win32 counts the terminator in its byte count, but Jai does not.
wide_to_utf8 :: (value: *u16, length: s32 = -1, allocator: Allocator = .{}) -> string, bool {
    result: string;
    if length == 0 return result, true;
    if !value || length < -1 {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return result, false;
    }
    bytes := W.WideCharToMultiByte(W.CP_UTF8, W.WC_ERR_INVALID_CHARS, value, length, null, 0, null, null);
    if bytes == 0 return result, false;
    data := cast(*u8) alloc(bytes, allocator);
    if !data {
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return result, false;
    }
    written := W.WideCharToMultiByte(W.CP_UTF8, W.WC_ERR_INVALID_CHARS, value, length, data, bytes, null, null);
    if written == 0 {
        error := W.GetLastError();
        free(data, allocator);
        W.SetLastError(error);
        return result, false;
    }
    result.data = data;
    result.count = written;
    if length == -1 result.count -= 1;
    return result, true;
}
