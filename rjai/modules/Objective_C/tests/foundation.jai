// Native macOS, no AppKit or desktop session.
#import "Basic";
#import "Objective_C";
#import "Objective_C/Foundation";

make_error :: (cls: Class, command: Selector, domain: *NSString, code: s64,
               info: id) -> *NSError #foreign objc "objc_msgSend";

main :: () {
    pool := objc_new(NSAutoreleasePool);
    assert(pool != null);
    defer NSAutoreleasePool.drain(pool);
    owned := objc_new(NSObject);
    assert(owned != null);
    defer objc_release(owned);

    raw: [5] u8 = .[65, 0, 195, 169, 255];
    source: string = .{4, raw.data};
    value := NSString.getTempString(source);
    raw[0] = 66;
    assert(value != null && NSString.length(value) == 3);
    data := NSString.dataUsingEncoding(value, NSUTF8StringEncoding);
    assert(data != null && NSData.length(data) == 4);
    bytes := cast(*u8) NSData.bytes(data);
    assert(bytes != null && bytes[0] == 65 && bytes[1] == 0 && bytes[2] == 195 && bytes[3] == 169);
    source.count = 5;
    invalid := NSString.getTempString(source);
    assert(invalid == null);
    empty: string;
    blank := NSString.getTempString(empty);
    assert(blank != null && NSString.length(blank) == 0);

    domain := NSString.getTempString("Jai.Foundation.é");
    utf8 := NSString.UTF8String(domain);
    assert(utf8 != null && to_string(utf8) == "Jai.Foundation.é");
    error := make_error(objc_class(NSError), selector("errorWithDomain:code:userInfo:"), domain, 42, null);
    assert(error != null);
    description := NSError.localizedDescription(error);
    assert(description != null && NSString.length(description) > 0);
    #assert size_of(NSRange) == 16;
    print("Foundation passed\n");
}
