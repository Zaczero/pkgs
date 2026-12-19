// Destructive: disposable guest desktop only, clipboard sharing OFF.
// Run native write; peer; native read; peer image. Check all four exit codes.
#import "Basic";
#import "Clipboard";

main :: () -> s32 {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 2 return 1;
    if args[1] == "write" {
        if !os_clipboard_set_text("café 🍎\r\n") return 2;
        if os_clipboard_set_text("unsupported", .PRIMARY) return 3;
        os_clipboard_empty(.PRIMARY);
        #if OS == .WINDOWS {
            bytes := u8.[97, 0, 98];
            if os_clipboard_set_text(string.{bytes.count, bytes.data}) return 4;
        }
        os_clipboard_shutdown();
        return 0;
    }
    if args[1] != "read" return 5;
    expected := "peer 日本語 🍐";
    if os_clipboard_get_text(max_bytes = expected.count - 1) != "" return 6;
    if os_clipboard_get_text(.PRIMARY) != "" return 7;
    text := os_clipboard_get_text(max_bytes = expected.count);
    defer free(text);
    os_clipboard_empty();
    if os_clipboard_get_text() != "" || text != expected return 8;
    rgb := u8.[255, 0, 0, 0, 128, 255];
    os_clipboard_set_bitmap(2, 1, rgb.data);
    os_clipboard_shutdown();
    return 0;
}
