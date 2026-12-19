// AppKit can regenerate queued key text from the keyboard layout. Exercise
// the NSString-to-input conversion directly, independent of the layout.
#load "../module.jai";
#import "Objective_C";
Kit :: #import "Objective_C/AppKit";

main :: () {
    pool := objc_new(Kit.NSAutoreleasePool);
    assert(pool != null);
    defer Kit.NSAutoreleasePool.drain(pool);
    window := cast(Window_Type) 17;
    publish_characters(window, Kit.NSString.getTempString("é🌏"));
    assert(events_this_frame.count == 2);
    for events_this_frame assert(it.type == .TEXT_INPUT && it.window == window);
    assert(events_this_frame[0].utf32 == 0xe9);
    assert(events_this_frame[1].utf32 == 0x1f30f);
    array_free(events_this_frame);
    print("AppKit Unicode text passed\n");
}
