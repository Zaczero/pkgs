#import "Basic";
#import "Clipboard";
#import "POSIX";
#import "Thread";
X :: #import "X11";

popen :: (command: *u8, mode: *u8) -> *FILE #foreign libc;
pclose :: (stream: *FILE) -> s32 #foreign libc;

require :: (condition: bool, loc := #caller_location) {
    if condition return;
    print("Clipboard check failed at line %\n", loc.line_number);
    exit(1);
}

read_external :: (bitmap := false, primary := false) -> string {
    command := ifx bitmap then "xclip -selection clipboard -out -target image/bmp"
                          else "xclip -selection clipboard -out";
    if primary command = "xclip -selection primary -out";
    stream := popen(temp_c_string(command), "r");
    require(stream != null);
    builder: String_Builder;
    defer free_buffers(*builder);
    buffer: [4096] u8;
    while true {
        count := fread(buffer.data, 1, cast(u64) buffer.count, stream);
        if count == 0 break;
        append(*builder, string.{xx count, buffer.data});
    }
    require(pclose(stream) == 0);
    return builder_to_string(*builder);
}

write_external :: (text: string) {
    display := X.XOpenDisplay(null);
    require(display != null);
    defer X.XCloseDisplay(display);
    selection := X.XInternAtom(display, "CLIPBOARD", 0);
    previous := X.XGetSelectionOwner(display, selection);
    stream := popen("xclip -selection clipboard -in -loops 1", "w");
    require(stream != null);
    require(fwrite(text.data, 1, xx text.count, stream) == cast(u64) text.count);
    require(pclose(stream) == 0);

    // xclip 0.13 forks before flushing its ownership request. Wait for the
    // server's handoff without consuming the one allowed selection request.
    deadline := seconds_since_init() + 5.0;
    while true {
        owner := X.XGetSelectionOwner(display, selection);
        if owner != X.None && owner != previous break;
        require(seconds_since_init() < deadline);
    }
}

Read_Result :: struct {
    expected: string;
    passed: bool;
}

read_in_parallel :: (thread: *Thread) -> s64 {
    result := cast(*Read_Result) thread.data;
    copied := read_external();
    result.passed = copied == result.expected;
    free(copied);
    return 0;
}

main :: () {
    os_clipboard_set_text("Jai clipboard: café 日本語\n");
    require(os_clipboard_set_text("primary", .PRIMARY));
    primary := read_external(primary = true);
    require(primary == "primary");
    free(primary);
    require(os_clipboard_get_text(max_bytes = 3) == "");
    copied := read_external();
    require(copied == "Jai clipboard: café 日本語\n");
    free(copied);

    write_external("independent X11 owner: αβγ\n");
    copied = os_clipboard_get_text();
    require(copied == "independent X11 owner: αβγ\n");
    free(copied);

    // Larger than a core X11 request, so both directions require INCR.
    text: string;
    text.count = 300000;
    text.data = cast(*u8) alloc(text.count);
    defer free(text);
    for index: 0..text.count - 1 text.data[index] = #char "q";
    text.data[0] = #char "a";
    text.data[299999] = #char "z";
    os_clipboard_set_text(text);
    copied = read_external();
    require(copied.count == 300000);
    require(copied[0] == #char "a");
    require(copied[299999] == #char "z");
    require(copied == text);
    free(copied);

    first_result := Read_Result.{expected = text};
    second_result := Read_Result.{expected = text};
    first, second: Thread;
    require(thread_init(*first, read_in_parallel));
    require(thread_init(*second, read_in_parallel));
    first.data = *first_result;
    second.data = *second_result;
    require(thread_start(*first));
    require(thread_start(*second));
    require(thread_is_done(*first, -1));
    require(thread_is_done(*second, -1));
    require(first_result.passed && second_result.passed);
    thread_deinit(*first);
    thread_deinit(*second);

    write_external(text);
    copied = os_clipboard_get_text();
    require(copied == text);
    free(copied);

    os_clipboard_set_text("");
    copied = os_clipboard_get_text();
    require(copied.count == 0);
    free(copied);
    os_clipboard_empty();
    require(os_clipboard_get_text() == "");

    pixels := u8.[255, 0, 0, 0, 128, 255];
    os_clipboard_set_bitmap(2, 1, pixels.data);
    copied = read_external(true);
    require(copied.count == 62);
    require(copied[0] == #char "B" && copied[1] == #char "M");
    require(copied[54] == 0 && copied[55] == 0 && copied[56] == 255);
    require(copied[57] == 255 && copied[58] == 128 && copied[59] == 0);
    require(copied[60] == 0 && copied[61] == 0);
    free(copied);
    os_clipboard_shutdown();
    require(os_clipboard_get_text() == "" && os_clipboard_get_text(.PRIMARY) == "");
    require(os_clipboard_set_text("second lifetime"));
    copied = read_external();
    require(copied == "second lifetime");
    free(copied);
    os_clipboard_shutdown();
    print("CLIPBOARD_OK\n");
}
