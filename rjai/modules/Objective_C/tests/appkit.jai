// No window or NSApplication required.
#import "Basic";
#import "Objective_C";
#import "Objective_C/AppKit";

Void_Message :: #type (receiver: id, command: Selector) #c_call;
From_UTF8 :: #type (receiver: Class, command: Selector, text: *u8) -> *NSString #c_call;

// A runtime method with a known fractional result checks the floating-point
// return convention without injecting input or relying on a mouse device.
EventProbe :: struct {}
read_delta :: (self: id, command: Selector) -> float64 #c_call {
    return -12.75;
}

main :: () {
    send_void := cast(Void_Message) objc_msgSend;
    pool := objc_new(NSAutoreleasePool);
    assert(pool != null);
    defer send_void(pool, selector("drain"));

    name: string = "lengthSuffix";
    name.count = 6;
    registered := selector(name);
    assert(registered != null && registered == selector("length"));
    invalid: [3] u8 = .[65, 0, 66];
    bad: string = .{3, invalid.data};
    assert(selector(bad) == null);

    from_utf8 := cast(From_UTF8) objc_msgSend;
    text := from_utf8(objc_class(NSString), selector("stringWithUTF8String:"), "A😀");
    assert(text != null && NSString.length(text) == 3);
    data := NSString.dataUsingEncoding(text, NSUTF32LittleEndianStringEncoding);
    assert(data != null && NSData.length(data) == 8);
    bytes := cast(*u8) NSData.bytes(data);
    assert(bytes != null && bytes[0] == 65 && bytes[1] == 0 && bytes[2] == 0 && bytes[3] == 0);
    assert(bytes[4] == 0 && bytes[5] == 246 && bytes[6] == 1 && bytes[7] == 0);

    assert(objc_class(NSEvent) != null);
    cls := objc_create_class(EventProbe, NSObject);
    assert(cls != null);
    added := class_addMethod(cls, selector("deltaX"), cast(*void) read_delta, "d@:");
    if added == NO {
        objc_disposeClassPair(cls);
        assert(false);
        return;
    }
    objc_finalize_class(cls);
    probe := objc_new(EventProbe);
    assert(probe != null);
    defer send_void(probe, selector("release"));
    dx := NSEvent.deltaX(cast(*NSEvent) probe);
    assert(dx == -12.75);
    print("AppKit dispatch passed\n");
}
