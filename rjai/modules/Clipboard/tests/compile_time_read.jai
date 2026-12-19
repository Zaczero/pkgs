#import "Basic";
#import "Clipboard";

#run {
    text := os_clipboard_get_text();
    assert(text == "CTFE foreign owner");
    free(text);
}

main :: () {}
