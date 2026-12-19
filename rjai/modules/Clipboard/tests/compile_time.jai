#import "Basic";
#import "Clipboard";

#run {
    os_clipboard_set_text("compile-time clipboard");
    text := os_clipboard_get_text();
    assert(text == "compile-time clipboard");
    free(text);
    os_clipboard_empty();
}

main :: () {}
