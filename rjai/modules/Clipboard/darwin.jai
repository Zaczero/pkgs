// AppKit clipboard operations belong on the application main thread.
#scope_file
#import "Basic";
#import "Objective_C";
appkit :: #library,system,link_always "AppKit.framework";

// Fixed Objective-C method prototypes, including on Apple Silicon.
send_object :: (receiver: id, command: Selector) -> id #foreign objc "objc_msgSend";
send_argument :: (receiver: id, command: Selector, argument: id) -> id #foreign objc "objc_msgSend";
send_integer :: (receiver: id, command: Selector) -> s64 #foreign objc "objc_msgSend";
send_void :: (receiver: id, command: Selector) #foreign objc "objc_msgSend";
from_utf8 :: (receiver: id, command: Selector, bytes: *u8) -> id #foreign objc "objc_msgSend";
byte_length :: (receiver: id, command: Selector, encoding: u64) -> u64 #foreign objc "objc_msgSend";
utf8_bytes :: (receiver: id, command: Selector) -> *u8 #foreign objc "objc_msgSend";
make_data :: (receiver: id, command: Selector, bytes: *u8, length: u64) -> id #foreign objc "objc_msgSend";
init_string :: (receiver: id, command: Selector, bytes: *u8, length: u64, encoding: u64) -> id #foreign objc "objc_msgSend";
write_objects :: (receiver: id, command: Selector, objects: id) -> BOOL #foreign objc "objc_msgSend";
UTF8_ENCODING :: 4;

// link_always loads AppKit in the executable, not the compiler. Hold a
// host reference only for the operation, through the final pool drain.
P :: #import "POSIX";
Pasteboard_Scope :: struct {
    framework: *void;
    pool: id;
}

begin_pasteboard :: () -> Pasteboard_Scope {
    scope: Pasteboard_Scope;
    if #compile_time {
        scope.framework = P.dlopen("/System/Library/Frameworks/AppKit.framework/AppKit", P.RTLD_NOW | P.RTLD_LOCAL);
        if !scope.framework return scope;
    }
    scope.pool = send_object(objc_getClass("NSAutoreleasePool"), selector("new"));
    return scope;
}

end_pasteboard :: (scope: Pasteboard_Scope) {
    if scope.pool send_void(scope.pool, selector("drain"));
    if scope.framework P.dlclose(scope.framework);
}

general_pasteboard :: () -> id {
    return send_object(objc_getClass("NSPasteboard"), selector("generalPasteboard"));
}

clear :: (board: id) {
    send_integer(board, selector("clearContents"));
}

#scope_module

clear_clipboard :: () {
    scope := begin_pasteboard();
    defer end_pasteboard(scope);
    if !scope.pool return;
    clear(general_pasteboard());
}

read_text :: (max_bytes: s64, deadline: float64) -> string {
    scope := begin_pasteboard();
    defer end_pasteboard(scope);
    if !scope.pool return "";
    kind := from_utf8(objc_getClass("NSString"), selector("stringWithUTF8String:"),
                      "public.utf8-plain-text");
    if !kind return "";
    value := send_argument(general_pasteboard(), selector("stringForType:"), kind);
    if !value || get_time() >= deadline return "";
    size := byte_length(value, selector("lengthOfBytesUsingEncoding:"), UTF8_ENCODING);
    if !size || size > cast(u64) max_bytes return "";
    bytes := utf8_bytes(value, selector("UTF8String"));
    if !bytes return "";
    return copy_string(string.{xx size, bytes});
}

set_selection :: (text: string, bitmap: bool, selection_kind: Selection) -> bool {
    if selection_kind != .CLIPBOARD return false;
    scope := begin_pasteboard();
    defer end_pasteboard(scope);
    if !scope.pool return false;
    value: id;
    if bitmap {
        data := make_data(objc_getClass("NSData"), selector("dataWithBytes:length:"),
                          text.data, xx text.count);
        if !data return false;
        image := send_object(objc_getClass("NSImage"), selector("alloc"));
        value = send_argument(image, selector("initWithData:"), data);
    } else {
        str := send_object(objc_getClass("NSString"), selector("alloc"));
        value = init_string(str, selector("initWithBytes:length:encoding:"),
                            text.data, xx text.count, UTF8_ENCODING);
    }
    if !value return false;
    defer send_void(value, selector("release"));
    items := send_argument(objc_getClass("NSArray"), selector("arrayWithObject:"), value);
    board := general_pasteboard();
    if !items || !board return false;
    clear(board);
    return write_objects(board, selector("writeObjects:"), items) != NO;
}
