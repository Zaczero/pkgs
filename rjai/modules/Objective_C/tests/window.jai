// Native macOS GUI session. Run with an external timeout. No input permissions:
// wake a sleeping run loop via a delayed post to the application's own queue.
#import "Basic";
#import "Objective_C";
#import "Objective_C/AppKit";
W :: #import "Window_Creation";
F :: #import "Objective_C/Foundation";

Point :: struct { x, y: float64; }
make_event :: (cls: Class, command: Selector, kind: u64, location: Point, flags: u64,
               timestamp: float64, number: s64, graphics: id, subtype: s16,
               first: s64, second: s64) -> *NSEvent #foreign objc "objc_msgSend";
schedule :: (receiver: id, command: Selector, action: Selector, argument: id,
             delay: float64) #foreign objc "objc_msgSend";
post :: (receiver: id, command: Selector, event: id, first: BOOL) #foreign objc "objc_msgSend";

JaiWakeProbe :: struct {}
wake :: (self: id, command: Selector, event: id) #c_call {
    post(NSApp, sel_registerName("postEvent:atStart:"), event, YES);
}

data1 :: (event: *NSEvent, command: Selector) -> s64 #foreign objc "objc_msgSend";

// AppKit can reconstruct an NSEvent when it crosses the queue.
check_wake :: (event: *NSEvent) {
    assert(event != null && NSEvent.type(event) == 15);
    assert(data1(event, selector("data1")) == 42);
}

main :: () {
    pool := objc_new(NSAutoreleasePool);
    assert(pool != null);
    defer NSAutoreleasePool.drain(pool);
    window: W.Window_Type = W.create_window(240, 160, "Wake probe");
    assert(window != null && NSApp != null);
    view: *NSView = NSWindow.contentView(window);
    scale := window.backingScaleFactor(window);
    assert(view != null && scale > 0);
    pixels := NSView.convertSizeToBacking(view, .{240, 160});
    assert(pixels.width == 240 * scale && pixels.height == 160 * scale);
    mode: *F.NSString = NSDefaultRunLoopMode;
    assert(mode != null);

    cls := objc_create_class(JaiWakeProbe, NSObject);
    assert(cls != null);
    added := objc_add_instance_method(cls, wake, "wake:");
    if !added { objc_disposeClassPair(cls); assert(false); return; }
    objc_finalize_class(cls);
    probe := objc_new(JaiWakeProbe);
    assert(probe != null);
    defer objc_release(probe);
    application_defined :: 15;
    event := make_event(objc_class(NSEvent),
        selector("otherEventWithType:location:modifierFlags:timestamp:windowNumber:context:subtype:data1:data2:"),
        application_defined, .{0, 0}, 0, 1, 0, null, 0, 42, 0);
    assert(event != null);
    schedule(probe, selector("performSelector:withObject:afterDelay:"), selector("wake:"), event, 0.05);
    deadline := NSDate.distantFuture();
    assert(deadline != null);
    peek := NSApplication.nextEventMatchingMask(NSApp, 1 << application_defined, deadline, mode, NO);
    check_wake(peek);
    again := NSApplication.nextEventMatchingMask(NSApp, NSEventMaskAny, deadline, mode, NO);
    check_wake(again);
    taken := NSApplication.nextEventMatchingMask(NSApp, NSEventMaskAny, null, mode, YES);
    check_wake(taken);
    closed := W.destroy_window(window);
    assert(closed);
    print("AppKit wake passed, scale %\n", scale);
}
