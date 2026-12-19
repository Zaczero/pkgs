// Native macOS only. Exercise fixed message prototypes in the compiler
// without registering callbacks or persisting host addresses in the target.
#import "Basic";
#import "Objective_C";
#import "Objective_C/AppKit";
P :: #import "POSIX";

from_utf8 :: (receiver: Class, command: Selector, text: *u8) -> *NSString #foreign objc "objc_msgSend";

#run {
    framework := P.dlopen("/System/Library/Frameworks/AppKit.framework/AppKit", P.RTLD_NOW | P.RTLD_LOCAL);
    assert(framework != null);
    defer { closed := P.dlclose(framework); assert(closed == 0); }
    assert(objc_class(NSEvent) != null);
    pool := objc_new(NSAutoreleasePool);
    assert(pool != null);
    defer NSAutoreleasePool.drain(pool);
    counted := NSString.getTempString("CTFE");
    assert(counted != null && NSString.length(counted) == 4);
    text := from_utf8(objc_class(NSString), selector("stringWithUTF8String:"), "A😀");
    assert(text != null && NSString.length(text) == 3);
    data := NSString.dataUsingEncoding(text, NSUTF32LittleEndianStringEncoding);
    assert(data != null && NSData.length(data) == 8 && NSData.bytes(data) != null);
}

main :: () {}
