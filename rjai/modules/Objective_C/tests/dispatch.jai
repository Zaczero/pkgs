// Build and execute natively on each macOS architecture, without a GUI.
#import "Basic";
#import "Objective_C";

NSAutoreleasePool :: struct {}
Point :: struct { x, y: float64; }
Rect :: struct { origin, size: Point; }
Void_Message :: #type (receiver: id, command: Selector) #c_call;
Box :: #type (receiver: id, command: Selector, value: Rect) -> id #c_call;
Unbox :: #type (receiver: id, command: Selector) -> Rect #c_call;
From_UTF8 :: #type (receiver: id, command: Selector, text: *u8) -> id #c_call;
UTF8 :: #type (receiver: id, command: Selector) -> *u8 #c_call;
format_string :: (receiver: id, command: Selector, format: id, args: ..Any) -> id #foreign objc "objc_msgSend";

objc_initWeak :: (slot: *id, object: id) -> id #foreign objc;
objc_loadWeakRetained :: (slot: *id) -> id #foreign objc;
objc_destroyWeak :: (slot: *id) #foreign objc;

DispatchProbe :: struct {
    magnitude :: (self: *DispatchProbe, command: Selector) -> NSUInteger #c_call {
        held := retain(self);
        release(held);
        return 0x8000000000000001;
    }

    matches :: (self: *DispatchProbe, command: Selector, other: id) -> BOOL #c_call {
        if cast(id) self == other return YES;
        return NO;
    }
}

mix :: (self: id, command: Selector, count: s32, value: float64) -> float64 #c_call {
    return cast(float64) count + value;
}

main :: () {
    ready := init_objective_c();
    assert(ready);
    again := init_objective_c();
    assert(again);
    send_void := cast(Void_Message) objc_msgSend;
    pool := objc_new(NSAutoreleasePool);
    assert(pool != null);
    defer send_void(pool, selector("drain"));

    box := cast(Box) objc_msgSend;
    rect: Rect = .{.{-3.5, 6.25}, .{14.0, 27.5}};
    value := box(objc_getClass("NSValue"), selector("valueWithRect:"), rect);
    assert(value != null);
    #if CPU == .X64 {
        unbox := cast(Unbox) objc_msgSend_stret;
    } else {
        unbox := cast(Unbox) objc_msgSend;
    }
    decoded := unbox(value, selector("rectValue"));
    assert(decoded.origin.x == -3.5 && decoded.origin.y == 6.25);
    assert(decoded.size.x == 14.0 && decoded.size.y == 27.5);

    // NSString takes the format as a fixed register argument, followed by
    // actual variadic arguments (promoted, and stack-passed on Apple ARM64).
    strings := objc_getClass("NSString");
    from_utf8 := cast(From_UTF8) objc_msgSend;
    utf8 := cast(UTF8) objc_msgSend;
    format := from_utf8(strings, selector("stringWithUTF8String:"), "%d/%.1f");
    assert(format != null);
    text := format_string(strings, selector("stringWithFormat:"), format, cast(s16) -7, cast(float32) 2.5);
    assert(text != null);
    bytes := utf8(text, selector("UTF8String"));
    assert(bytes != null && to_string(bytes) == "-7/2.5");

    cls := objc_create_class(DispatchProbe, NSObject);
    assert(cls != null);
    bad := objc_add_instance_method(cls, DispatchProbe.matches, "missingColon");
    added := objc_add_instance_method(cls, DispatchProbe.matches, "matches:");
    duplicate := objc_add_instance_method(cls, DispatchProbe.matches, "matches:");
    unsigned_added := objc_add_instance_method(cls, DispatchProbe.magnitude, "magnitude");
    assert(unsigned_added);
    mixed := class_addMethod(cls, selector("mix:value:"), cast(*void) mix, "d@:id");
    assert(!bad && added && !duplicate && mixed != NO);
    objc_finalize_class(cls);
    probe := objc_init(objc_alloc(DispatchProbe));
    assert(probe != null && object_getClass(probe) == cls);
    slot: id;
    observed := objc_initWeak(*slot, probe);
    assert(observed == cast(id) probe);
    defer objc_destroyWeak(*slot);
    inner := objc_new(NSAutoreleasePool);
    assert(inner != null);
    borrowed: *DispatchProbe = autorelease(probe);
    held: *DispatchProbe = retain(borrowed);
    send_void(inner, selector("drain"));
    alive := objc_loadWeakRetained(*slot);
    assert(alive == cast(id) held && alive != null);
    release(alive);
    magnitude := cast(type_of(DispatchProbe.magnitude)) objc_msgSend;
    high := magnitude(held, selector("magnitude"));
    assert(high == 0x8000000000000001);
    matches := cast(type_of(DispatchProbe.matches)) objc_msgSend;
    equal := matches(probe, selector("matches:"), probe);
    different := matches(probe, selector("matches:"), text);
    assert(equal == YES && different == NO);
    send_mix := cast(type_of(mix)) objc_msgSend;
    sum := send_mix(probe, selector("mix:value:"), 3, 2.5);
    assert(sum == 5.5);
    release(held);
    gone := objc_loadWeakRetained(*slot);
    assert(gone == null);
    print("Objective_C dispatch passed\n");
}
