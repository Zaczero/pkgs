// Run on an interactive Windows desktop. Exercise the managed WndProc before
// the first snapshot, not an injected Input event or another process's HWND.
#import "Basic";
W :: #import "Windows";
U :: #import "Windows_Utf8";
Win :: #import "Window_Creation";
I :: #import "Input";

DROPFILES :: struct { pFiles: u32; pt: W.POINT; fNC, fWide: W.BOOL; }
#assert size_of(DROPFILES) == 20;
FIRST :: "C:\\資料 🐈.txt";
SECOND :: "C:\\two files\\b.txt";

send_drop :: (window: W.HWND, invalid := false) {
    list := "C:\\資料 🐈.txt\0C:\\two files\\b.txt\0";
    wide, ok, units := U.utf8_to_wide(list, cast(s32) list.count);
    if !ok exit(2);
    defer free(wide);
    bytes := (cast(u64) units + 1) * size_of(u16);
    handle := W.GlobalAlloc(W.GMEM_MOVEABLE | W.GMEM_ZEROINIT, size_of(DROPFILES) + bytes);
    if !handle exit(3);
    header := cast(*DROPFILES) W.GlobalLock(handle);
    if !header { W.GlobalFree(handle); exit(4); }
    header.pFiles = size_of(DROPFILES);
    header.fWide = .TRUE;
    names := cast(*u16) (header + 1);
    for i: 0..cast(int) units names[i] = wide[i];
    // Reject the whole batch, not a prefix or a replacement character.
    if invalid names[units-2] = 0xd800;
    W.GlobalUnlock(handle);
    if W.SendMessageW(window, W.WM_DROPFILES, cast(u64) handle, 0) != 0 exit(5);
    // DragFinish releases this movable HGLOBAL before dispatch returns.
    if W.GlobalSize(handle) != 0 exit(6);
}

main :: () {
    first := Win.create_window(340, 220, "First");
    second := Win.create_window(340, 220, "Second");
    if !first || !second exit(1);
    W.DragAcceptFiles(second, .TRUE);
    send_drop(second);
    I.update_window_events();
    saved: string;
    for I.events_this_frame {
        if it.type != .DRAG_AND_DROP_FILES continue;
        if saved.count || it.window != second || it.files.count != 2 exit(7);
        if it.files[0] != FIRST || it.files[1] != SECOND exit(8);
        saved = copy_string(it.files[0]);
    }
    if !saved.count exit(9);
    defer free(saved.data);
    send_drop(second, true);
    I.update_window_events();
    if saved != FIRST exit(10);
    for I.events_this_frame if it.type == .DRAG_AND_DROP_FILES exit(11);
    send_drop(second);
    if W.DestroyWindow(second) == .FALSE exit(12);
    I.update_window_events();
    for I.events_this_frame if it.type == .DRAG_AND_DROP_FILES exit(13);
    if W.DestroyWindow(first) == .FALSE exit(14);
    print("Windows drop OK\n");
}
