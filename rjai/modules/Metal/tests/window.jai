// Run on a macOS desktop, even without a Metal device. Exercise synchronous
// AppKit resize notifications rather than calling a resize helper directly.
#import "Basic";
#import "Objective_C";
#import "Metal";
#import "Metal/Window";
A :: #import "Objective_C/AppKit";
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";

main :: () -> s32 {
    pool := objc_new(NSAutoreleasePool);
    if !pool return 1;
    defer NSAutoreleasePool.drain(pool);
    window, layer := create_metal_window(320, 200, "Layer hosting");
    if !window || !layer return 2;
    // Keep an independent reference solely to observe detachment at retirement.
    view := retain(A.NSWindow.contentView(window));
    defer objc_release(view);
    closed := false;
    defer { if !closed W.destroy_window(window); }
    if !view || A.NSView.wantsLayer(view) != YES || A.NSView.layer(view) != cast(*A.CALayer) layer return 3;
    _, prepared := N.prepare_window_gl(window, 0);
    if prepared return 4;
    scale := A.NSWindow.backingScaleFactor(window);
    before := CAMetalLayer.drawableSize(layer);
    if scale <= 0 || before.width != 320 * scale || before.height != 200 * scale return 5;
    CAMetalLayer.setDrawableSize(layer, .{13, 17});
    if !W.set_window_size(window, 400, 240) return 6;
    after := CAMetalLayer.drawableSize(layer);
    expected := A.NSView.convertSizeToBacking(view, .{400, 240});
    if after.width != expected.width || after.height != expected.height return 7;
    closed = W.destroy_window(window);
    if !closed || A.NSView.wantsLayer(view) != NO || A.NSView.layer(view) != null return 8;
    print("Metal window hosting and resize passed\n");
    return 0;
}
