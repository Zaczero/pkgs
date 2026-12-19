// Main thread only. Destroy with Window_Creation.destroy_window. The view owns
// the layer until retirement; never release or replace this borrowed result.
// A device is not required for creation. Set one before requesting drawables.
create_metal_window :: (width: int, height: int, window_name: string,
                        window_x: int = 0, window_y: int = 0, parent: *A.NSWindow = null)
    -> window: *A.NSWindow, layer: *M.CAMetalLayer {
    if !pthread_main_np() return null, null;
    pool := objc_new(A.NSAutoreleasePool);
    if !pool return null, null;
    defer A.NSAutoreleasePool.drain(pool);
    surface := objc_new(M.CAMetalLayer);
    if !surface return null, null;
    defer objc_release(surface);
    owner := N.create_window_native(width, height, window_name, window_x, window_y, parent, 0,
                                    cast(*A.CALayer) surface, resize_drawable);
    if !owner return null, null;
    return owner, surface;
}

#scope_file
#import "Objective_C";
M :: #import "Metal";
A :: #import "Objective_C/AppKit";
N :: #import "Window_Creation/Native";
libc :: #system_library "libc";
pthread_main_np :: () -> s32 #foreign libc;

resize_drawable :: (layer: *A.CALayer, pixels: A.CGSize) #no_context {
    M.CAMetalLayer.setDrawableSize(cast(*M.CAMetalLayer) layer, pixels);
}
