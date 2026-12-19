// Run on an interactive Windows desktop. No GL-capable driver required.
#import "Basic";
W :: #import "Windows";
Win :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
I :: #import "Input";

main :: () {
    hwnd := Win.create_window(340, 220, "初期 🏠");
    if !hwnd exit(1);
    if !Win.set_window_title(hwnd, "窗口 🐈") || Win.set_window_title(hwnd, "a\0b") exit(2);
    if !N.set_window_cursor(hwnd, .HAND) exit(3);
    I.update_window_events();
    if !Win.set_window_size(hwnd, 410, 250) exit(4);
    _, _, width, height, ok := Win.get_dimensions(hwnd, false);
    if !ok || width != 410 || height != 250 exit(5);
    W.SendMessageW(hwnd, W.WM_CHAR, 0xd83d, 1);
    W.SendMessageW(hwnd, W.WM_CHAR, 0xdc08, 1);
    W.SendMessageW(hwnd, W.WM_MOUSEWHEEL, 0xff880000, 0);
    if W.PostMessageW(hwnd, W.WM_KEYDOWN, 0x71, 1) == .FALSE exit(6);
    if W.PostMessageW(hwnd, W.WM_CLOSE, 0, 0) == .FALSE exit(7);
    I.update_window_events();
    if I.mouse_wheel_delta.vertical != -120 exit(8);
    text, close, resized: bool;
    for I.events_this_frame {
        if it.type == .TEXT_INPUT && it.utf32 == 0x1f408 text = true;
        if it.type == .QUIT && it.window == hwnd close = true;
    }
    for I.window_resizes_this_frame if it.window == hwnd && it.width == 410 && it.height == 250 resized = true;
    if !text || !close || !resized || !N.find_window_attachment(hwnd) exit(9);
    if !(I.input_button_states[cast(u32) I.Key_Code.F2] & .START) exit(10);
    W.SendMessageW(hwnd, W.WM_KEYUP, 0x71, 1);
    I.update_window_events();
    if !(I.input_button_states[cast(u32) I.Key_Code.F2] & .END) exit(11);
    saved: Win.Saved_Window_Info;
    entered, _, _ := Win.toggle_fullscreen(hwnd, true, *saved);
    if !entered || !Win.window_is_fullscreen(hwnd) exit(14);
    left, w, h := Win.toggle_fullscreen(hwnd, false, *saved);
    if !left || Win.window_is_fullscreen(hwnd) || w != width || h != height exit(15);
    if W.DestroyWindow(hwnd) == .FALSE || N.find_window_attachment(hwnd) exit(12);
    I.update_window_events();
    I.publish_button(hwnd, .F3, true);
    if !(I.input_button_states[cast(u32) I.Key_Code.F3] & .DOWN) exit(13);
    print("Windows events OK\n");
}
