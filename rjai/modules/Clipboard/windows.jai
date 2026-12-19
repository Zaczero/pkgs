#scope_module

read_text :: (max_bytes: s64, deadline: float64) -> string {
    while OpenClipboard(null) == .FALSE {
        if get_time() >= deadline return "";
        sleep_milliseconds(1);
    }
    defer CloseClipboard();
    if get_time() >= deadline return "";
    memory := GetClipboardData(CF_UNICODETEXT);
    if !memory return "";
    wide := cast(*u16) GlobalLock(memory);
    if !wide return "";
    defer GlobalUnlock(memory);

    // GlobalSize can include padding. Never scan past the allocation, or
    // decode a prefix of an unterminated or oversized string.
    capacity := cast(s64) (GlobalSize(memory) / 2);
    units: s64;
    while units < capacity && wide[units] {
        units += 1;
        if units > max_bytes || units > 0x7fffffff return "";
    }
    if units == 0 || units == capacity return "";
    bytes := WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, wide, xx units, null, 0, null, null);
    if !bytes || bytes > max_bytes || get_time() >= deadline return "";
    result, ok := wide_to_utf8(wide, xx units);
    if !ok return "";
    return result;
}

clear_clipboard :: () {
    if OpenClipboard(null) == .FALSE return;
    defer CloseClipboard();
    EmptyClipboard();
}

set_selection :: (text: string, bitmap: bool, selection_kind: Selection) -> bool {
    if selection_kind != .CLIPBOARD return false;
    if bitmap return publish(CF_DIB, text.data + 14, text.count - 14);
    wide, ok, units := utf8_to_wide(text);
    if !ok return false;
    defer free(wide);
    return publish(CF_UNICODETEXT, wide, (cast(s64) units + 1) * 2);
}

#scope_file
#import "Basic";
#import "Windows";
#import "Windows_Utf8";

publish :: (format: u32, data: *void, bytes: s64) -> bool {
    memory := GlobalAlloc(GMEM_MOVEABLE | GMEM_ZEROINIT, xx bytes);
    if !memory return false;
    transferred := false;
    defer if !transferred GlobalFree(memory);
    dest := GlobalLock(memory);
    if !dest return false;
    memcpy(dest, data, bytes);
    GlobalUnlock(memory);

    // EmptyClipboard requires a non-null owner for subsequent SetClipboardData.
    // Use a stock message-only window; no application HWND or pump required.
    class_name := u16.[83, 84, 65, 84, 73, 67, 0]; // STATIC
    owner := CreateWindowExW(0, class_name.data, null, 0, 0, 0, 0, 0,
                             HWND_MESSAGE, null, GetModuleHandleW(null), null);
    if !owner return false;
    defer DestroyWindow(owner);
    if OpenClipboard(owner) == .FALSE return false;
    defer CloseClipboard();
    if EmptyClipboard() == .FALSE return false;
    transferred = SetClipboardData(format, memory) != null;
    return transferred;
}
