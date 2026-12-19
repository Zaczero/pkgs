// No window or GPU required. Run on the main thread.
#import "Basic";
#import "Objective_C";
#import "Metal";

main :: () -> s32 {
    pool := objc_new(NSAutoreleasePool);
    if !pool return 1;
    defer NSAutoreleasePool.drain(pool);
    if !init_metal() return 2;
    options := objc_init(objc_alloc(MTLCompileOptions));
    if !options return 3;
    defer objc_release(options);
    MTLCompileOptions.setPreserveInvariance(options, NO);
    if MTLCompileOptions.preserveInvariance(options) != NO return 4;
    MTLCompileOptions.setPreserveInvariance(options, YES);
    if MTLCompileOptions.preserveInvariance(options) != YES return 5;

    layer := CAMetalLayer.layer();
    if !layer return 6;
    CAMetalLayer.setFramebufferOnly(layer, NO);
    if CAMetalLayer.framebufferOnly(layer) != NO return 7;
    CAMetalLayer.setPixelFormat(layer, .MTLPixelFormatRGBA16Float);
    if CAMetalLayer.pixelFormat(layer) != .MTLPixelFormatRGBA16Float return 8;
    CAMetalLayer.setDrawableSize(layer, .{640, 360});
    pixels := CAMetalLayer.drawableSize(layer);
    if pixels.width != 640 || pixels.height != 360 return 9;
    print("Metal compile options and layer properties passed\n");
    return 0;
}
