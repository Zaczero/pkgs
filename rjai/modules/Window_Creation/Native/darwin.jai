// AppKit and its NSOpenGLContext objects are owned on the main thread. The
// registry is shared even between different DEFAULT_MSAA module instances.
#scope_file
#import "Basic";
#import "Objective_C";
Cocoa :: #import "Objective_C/AppKit";
AppKit :: #library,system,link_always "AppKit.framework";
OpenGL :: #library,system "OpenGL.framework";
native_finish :: () #foreign OpenGL "glFinish";

Object :: #type (obj: id, cmd: Selector) -> id #c_call;
Action :: #type (obj: id, cmd: Selector) #c_call;
Set_Object :: #type (obj: id, cmd: Selector, value: id) #c_call;
Set_Bool :: #type (obj: id, cmd: Selector, value: BOOL) #c_call;
Point :: struct { x, y: float64; }
Rect :: struct { origin, size: Point; }
Get_Rect :: #type (obj: id, cmd: Selector) -> Rect #c_call;

get_rect :: (obj: id, name: *u8) -> Rect {
    #if CPU == .X64 {
        send := cast(Get_Rect) objc_msgSend_stret;
    } else {
        send := cast(Get_Rect) objc_msgSend;
    }
    return send(obj, selector(name));
}

set_object :: (obj: id, name: *u8, value: id) {
    (cast(Set_Object) objc_msgSend)(obj, selector(name), value);
}

set_bool :: (obj: id, name: *u8, value: BOOL) {
    (cast(Set_Bool) objc_msgSend)(obj, selector(name), value);
}

#scope_export
cocoa_object :: (obj: id, name: *u8) -> id {
    return (cast(Object) objc_msgSend)(obj, selector(name));
}

cocoa_action :: (obj: id, name: *u8) {
    (cast(Action) objc_msgSend)(obj, selector(name));
}

cocoa_pool :: () -> id { return cocoa_object(objc_getClass("NSAutoreleasePool"), "new"); }

Native_GL_Context_Key :: #type,distinct u64;
Native_Graphics_Domain :: struct {
    root_context: id;
    root_context_key: Native_GL_Context_Key;
    window_leases, resource_leases: s64;
    allocator: Allocator;
}

Layer_Resize :: #type (layer: *Cocoa.CALayer, pixels: Cocoa.CGSize) #no_context;
Native_Window_Attachment :: struct {
    hosted_layer: *Cocoa.CALayer; // Borrowed from the view.
    resize_layer: Layer_Resize;
    window: *Cocoa.NSWindow;
    chosen_msaa, requested_msaa: s32;
    gl_context: id;
    gl_context_key: Native_GL_Context_Key;
    graphics_domain: *Native_Graphics_Domain;
    close_requested, closed: bool;
    x, y, width, height: s32;
    wheel_x, wheel_y: float64;
    cursor: id;
    shape: Cursor_Shape;
}

// Borrowed; do not retain array elements across creation or retirement.
window_attachments: [..] Native_Window_Attachment;
cocoa_application: *Cocoa.NSApplication;

find_window_attachment :: (window: id) -> *Native_Window_Attachment {
    for * window_attachments if it.window == window && !it.closed return it;
    return null;
}

#scope_file
window_delegate: id;

// AppKit may call these inside modal tracking. No Jai context or allocation
// here. The owner processes close requests and releases objects after dispatch.
window_should_close :: (self: id, cmd: Selector, window: id) -> BOOL #c_call {
    for * window_attachments if it.window == window it.close_requested = true;
    return NO;
}

// AppKit can dispatch these synchronously, including during live resize.
// Copy the callback before messaging the view; never capture a registry slot.
resize_content_layer :: (window: *Cocoa.NSWindow, layer: *Cocoa.CALayer, resize: Layer_Resize) #no_context {
    view := Cocoa.NSWindow.contentView(window);
    if !view || Cocoa.NSView.layer(view) != layer return;
    #if CPU == .X64 {
        bounds := cast(Get_Rect) objc_msgSend_stret;
    } else {
        bounds := cast(Get_Rect) objc_msgSend;
    }
    points := bounds(view, sel_registerName("bounds")).size;
    resize(layer, Cocoa.NSView.convertSizeToBacking(view, .{points.x, points.y}));
}

window_pixels_changed :: (self: id, cmd: Selector, notification: id) #c_call {
    window := (cast(Object) objc_msgSend)(notification, sel_registerName("object"));
    for * window_attachments {
        if it.window != window || it.closed || !it.resize_layer continue;
        resize_content_layer(it.window, it.hosted_layer, it.resize_layer);
        return;
    }
}

window_will_close :: (self: id, cmd: Selector, notification: id) #c_call {
    window := (cast(Object) objc_msgSend)(notification, sel_registerName("object"));
    for * window_attachments if it.window == window it.closed = true;
}

initialize_application :: () -> bool {
    if cocoa_application return true;
    Policy :: #type (obj: id, cmd: Selector, policy: s64) -> BOOL #c_call;
    app := Cocoa.NSApplication.sharedApplication();
    if !app return false;
    if (cast(Policy) objc_msgSend)(app, selector("setActivationPolicy:"), 0) == NO return false;
    cls := objc_allocateClassPair(objc_getClass("NSObject"), "JaiWindowCreationDelegate", 0);
    if !cls return false;
    if !objc_add_instance_method(cls, window_should_close, "windowShouldClose:") ||
       !objc_add_instance_method(cls, window_pixels_changed, "windowDidResize:") ||
       !objc_add_instance_method(cls, window_pixels_changed, "windowDidChangeBackingProperties:") ||
       !objc_add_instance_method(cls, window_will_close, "windowWillClose:") {
        objc_disposeClassPair(cls);
        return false;
    }
    objc_registerClassPair(cls);
    window_delegate = cocoa_object(cls, "new");
    if !window_delegate return false;
    content_class = objc_allocateClassPair(objc_getClass("NSView"), "JaiWindowContentView", 0);
    if !content_class return false;
    if !objc_add_instance_method(content_class, reset_cursor_rects, "resetCursorRects") ||
       !objc_add_instance_method(content_class, dragging_entered, "draggingEntered:") ||
       !objc_add_instance_method(content_class, prepare_drag, "prepareForDragOperation:") ||
       !objc_add_instance_method(content_class, perform_drag, "performDragOperation:") {
        objc_disposeClassPair(content_class);
        return false;
    }
    objc_registerClassPair(content_class);
    cocoa_application = app;
    cocoa_action(app, "finishLaunching");
    return true;
}

screen_top :: () -> float64 {
    screens := cocoa_object(objc_getClass("NSScreen"), "screens");
    screen := cocoa_object(screens, "firstObject");
    if !screen return 0;
    frame := get_rect(screen, "frame");
    return frame.origin.y + frame.size.y;
}

install_title :: (window: id, title: string) -> bool {
    name := Cocoa.NSString.getTempString(title);
    if !name return false;
    set_object(window, "setTitle:", name);
    return true;
}

#scope_export
// Supply a fresh unattached layer with its resize callback or neither.
// AppKit retains the layer. The caller retains its original ownership.
create_window_native :: (width: int, height: int, window_name: string,
                         window_x: int, window_y: int, parent: *Cocoa.NSWindow, wanted_msaa: s32,
                         layer: *Cocoa.CALayer = null, resize_layer: Layer_Resize = null) -> *Cocoa.NSWindow {
    if (layer && !resize_layer) || (!layer && resize_layer) return null;
    if width <= 0 || height <= 0 || width > 65535 || height > 65535 || wanted_msaa < 0 ||
        window_x < -32768 || window_x > 32767 || window_y < -32768 || window_y > 32767 return null;
    if parent && !find_window_attachment(parent) return null;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    if !initialize_application() return null;
    Init :: #type (obj: id, cmd: Selector, rect: Rect, style: u64, backing: u64, delayed: BOOL) -> *Cocoa.NSWindow #c_call;
    origin := Point.{cast(float64) window_x, screen_top() - cast(float64) (window_y + height)};
    if parent {
        px, py, pw, ph, valid := dimensions_native(parent, false);
        if !valid return null;
        origin.x += cast(float64) px;
        origin.y -= cast(float64) py;
    }
    rect := Rect.{origin, .{cast(float64) width, cast(float64) height}};
    window := (cast(Init) objc_msgSend)(cocoa_object(objc_getClass("NSWindow"), "alloc"),
        selector("initWithContentRect:styleMask:backing:defer:"), rect, 15, 2, NO);
    if !window return null;
    set_bool(window, "setReleasedWhenClosed:", NO);
    view := cast(*Cocoa.NSView) cocoa_object(content_class, "new");
    // Set layer BEFORE wantsLayer on a detached view to select layer hosting,
    // not AppKit-managed backing. Never switch an existing GL drawable.
    if view && layer {
        set_object(view, "setLayer:", layer);
        set_bool(view, "setWantsLayer:", YES);
    }
    if view { set_object(window, "setContentView:", view); objc_release(view); }
    if !view || (layer && (Cocoa.NSView.layer(view) != layer || Cocoa.NSView.wantsLayer(view) == NO)) ||
       !install_title(window, window_name) {
        cocoa_action(window, "close");
        objc_release(window);
        return null;
    }
    if !window_attachments.allocator.proc window_attachments.allocator = context.default_allocator;
    array_add(*window_attachments, Native_Window_Attachment.{window = window, requested_msaa = wanted_msaa,
        hosted_layer = layer, resize_layer = resize_layer});
    set_object(window, "setDelegate:", window_delegate);
    set_bool(window, "setAcceptsMouseMovedEvents:", YES);
    if parent {
        Child :: #type (obj: id, cmd: Selector, child: id, order: s64) #c_call;
        (cast(Child) objc_msgSend)(parent, selector("addChildWindow:ordered:"), window, 1);
    }
    set_object(window, "makeKeyAndOrderFront:", null);
    set_bool(cocoa_application, "activateIgnoringOtherApps:", YES);
    if resize_layer resize_content_layer(window, layer, resize_layer);
    return window;
}

// AppKit points, matching NSView's default low-resolution GL backing.
dimensions_native :: (window: id, right_handed: bool) -> x: s32, y: s32, width: s32, height: s32, success: bool {
    if !find_window_attachment(window) return 0, 0, 0, 0, false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    Convert :: #type (obj: id, cmd: Selector, frame: Rect) -> Rect #c_call;
    #if CPU == .X64 {
        convert := cast(Convert) objc_msgSend_stret;
    } else {
        convert := cast(Convert) objc_msgSend;
    }
    rect := convert(window, selector("contentRectForFrameRect:"), get_rect(window, "frame"));
    top := screen_top() - rect.origin.y;
    if !right_handed top -= rect.size.y;
    return cast(s32) rect.origin.x, cast(s32) top, cast(s32) rect.size.x, cast(s32) rect.size.y, true;
}

mouse_native :: (window: id, right_handed: bool) -> x: int, y: int, success: bool {
    if !find_window_attachment(window) return 0, 0, false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    Get_Point :: #type (obj: id, cmd: Selector) -> Point #c_call;
    pt := (cast(Get_Point) objc_msgSend)(window, selector("mouseLocationOutsideOfEventStream"));
    if !right_handed pt.y = get_rect(cocoa_object(window, "contentView"), "bounds").size.y - pt.y;
    return cast(int) pt.x, cast(int) pt.y, true;
}

set_title_native :: (window: id, title: string) -> bool {
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    return find_window_attachment(window) != null && install_title(window, title);
}

set_size_native :: (window: id, width: int, height: int) -> bool {
    if width <= 0 || height <= 0 || width > 65535 || height > 65535 || !find_window_attachment(window) return false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    Resize :: #type (obj: id, cmd: Selector, size: Point) #c_call;
    (cast(Resize) objc_msgSend)(window, selector("setContentSize:"), .{cast(float64) width, cast(float64) height});
    return true;
}

fullscreen_native :: (window: id) -> bool {
    if !find_window_attachment(window) return false;
    Style :: #type (obj: id, cmd: Selector) -> u64 #c_call;
    return ((cast(Style) objc_msgSend)(window, selector("styleMask")) & 0x4000) != 0;
}

request_fullscreen_native :: (window: id, desired: bool) {
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    if find_window_attachment(window) && fullscreen_native(window) != desired set_object(window, "toggleFullScreen:", null);
}

#scope_file
// One NSOpenGL share group. Its drawable-free root remains usable for FBO
// work when the last window has closed but Simp still owns textures.
shared_domain: *Native_Graphics_Domain;
next_key: u64 = 1;

pixel_format :: (samples: s32) -> id {
    // NSOpenGLPFAOpenGLProfile (4.1 core), double buffer, color, alpha,
    // depth, stencil, multisample, sample buffers, samples, terminator.
    attributes: [17]u32 = .[99, 0x4100, 5, 8, 24, 11, 8, 12, 24, 13, 8,
                            59, 55, 1, 56, cast(u32) samples, 0];
    if !samples attributes[11] = 0;
    Init :: #type (obj: id, cmd: Selector, attrs: *u32) -> id #c_call;
    return (cast(Init) objc_msgSend)(cocoa_object(objc_getClass("NSOpenGLPixelFormat"), "alloc"),
        selector("initWithAttributes:"), attributes.data);
}

new_context :: (format: id, share: id) -> id {
    Init :: #type (obj: id, cmd: Selector, fmt: id, other: id) -> id #c_call;
    return (cast(Init) objc_msgSend)(cocoa_object(objc_getClass("NSOpenGLContext"), "alloc"),
        selector("initWithFormat:shareContext:"), format, share);
}

current_context :: () -> id {
    return cocoa_object(objc_getClass("NSOpenGLContext"), "currentContext");
}

make_current :: (gl: id) -> bool {
    if gl cocoa_action(gl, "makeCurrentContext");
    else cocoa_action(objc_getClass("NSOpenGLContext"), "clearCurrentContext");
    return current_context() == gl;
}

retire_context :: (gl: id) {
    if current_context() == gl {
        native_finish();
        make_current(null);
    }
    cocoa_action(gl, "clearDrawable");
    objc_release(gl);
}

release_if_unused :: (domain: *Native_Graphics_Domain) {
    if domain.window_leases || domain.resource_leases return;
    shared_domain = null;
    retire_context(domain.root_context);
    free(domain, domain.allocator);
}

attach_context :: (attachment: *Native_Window_Attachment, samples: s32) -> bool {
    if next_key >= U64_MAX - 1 return false;
    format := pixel_format(samples);
    if !format return false;
    defer objc_release(format);
    Get :: #type (obj: id, cmd: Selector, result: *s32, attr: u32, screen: s32) #c_call;
    get := cast(Get) objc_msgSend;
    buffers, count: s32;
    get(format, selector("getValues:forAttribute:forVirtualScreen:"), *buffers, 55, 0);
    if buffers get(format, selector("getValues:forAttribute:forVirtualScreen:"), *count, 56, 0);
    if count < samples return false;
    if !shared_domain {
        root := new_context(format, null);
        if !root return false;
        domain := New(Native_Graphics_Domain, initialized = false, allocator = context.default_allocator);
        if !domain { objc_release(root); return false; }
        domain.* = .{root_context = root, root_context_key = cast(Native_GL_Context_Key) next_key,
                     allocator = context.default_allocator};
        next_key += 1;
        shared_domain = domain;
    }
    gl := new_context(format, shared_domain.root_context);
    if !gl { release_if_unused(shared_domain); return false; }
    view := Cocoa.NSWindow.contentView(attachment.window);
    set_object(gl, "setView:", view);
    if !view || cocoa_object(gl, "view") != view {
        retire_context(gl);
        release_if_unused(shared_domain);
        return false;
    }
    attachment.chosen_msaa = count;
    attachment.gl_context = gl;
    attachment.gl_context_key = cast(Native_GL_Context_Key) next_key;
    next_key += 1;
    attachment.graphics_domain = shared_domain;
    shared_domain.window_leases += 1;
    return true;
}

#scope_export
prepare_window_gl :: (window: id, wanted_msaa: s64) -> chosen_msaa: s32, success: bool {
    attachment := find_window_attachment(window);
    if !attachment || attachment.resize_layer return 0, false;
    if wanted_msaa < 0 return attachment.chosen_msaa, false;
    if !attachment.gl_context {
        pool := cocoa_pool();
        defer cocoa_action(pool, "drain");
        if !attach_context(attachment, attachment.requested_msaa) &&
           (!attachment.requested_msaa || !attach_context(attachment, 0)) {
            log_error("Cannot create a shared NSOpenGL 4.1 core context for window %.", window);
            return 0, false;
        }
    }
    return attachment.chosen_msaa, attachment.chosen_msaa >= wanted_msaa;
}

bind_window_gl :: (window: id) -> bool {
    attachment := find_window_attachment(window);
    if !attachment || !attachment.gl_context return false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    cocoa_action(attachment.gl_context, "update");
    return make_current(attachment.gl_context);
}

set_swap_interval :: (window: id, vsync: bool) -> bool {
    attachment := find_window_attachment(window);
    if !attachment || !attachment.gl_context return false;
    Values :: #type (obj: id, cmd: Selector, values: *s32, param: s32) #c_call;
    values := cast(Values) objc_msgSend;
    interval: s32 = ifx vsync then 1 else 0;
    actual: s32 = -1;
    values(attachment.gl_context, selector("setValues:forParameter:"), *interval, 222);
    values(attachment.gl_context, selector("getValues:forParameter:"), *actual, 222);
    return interval == actual;
}

swap_window_buffers :: (window: id) -> bool {
    attachment := find_window_attachment(window);
    if !attachment || !attachment.gl_context || current_context() != attachment.gl_context return false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    cocoa_action(attachment.gl_context, "flushBuffer");
    return true;
}

window_graphics_domain :: (window: id) -> *Native_Graphics_Domain {
    attachment := find_window_attachment(window);
    if !attachment return null;
    return attachment.graphics_domain;
}

window_graphics_context_key :: (window: id) -> Native_GL_Context_Key {
    attachment := find_window_attachment(window);
    if !attachment return cast(Native_GL_Context_Key) 0;
    return attachment.gl_context_key;
}

graphics_domain_for_context_key :: (key: Native_GL_Context_Key) -> *Native_Graphics_Domain {
    if !shared_domain || key == cast(Native_GL_Context_Key) 0 return null;
    if shared_domain.root_context_key == key return shared_domain;
    for * window_attachments if !it.closed && it.gl_context_key == key return it.graphics_domain;
    return null;
}

graphics_context_key :: (gl_context: id) -> Native_GL_Context_Key {
    if shared_domain && gl_context {
        if shared_domain.root_context == gl_context return shared_domain.root_context_key;
        for * window_attachments if it.gl_context == gl_context return it.gl_context_key;
    }
    return cast(Native_GL_Context_Key) 0;
}

current_graphics_context_key :: () -> Native_GL_Context_Key { return graphics_context_key(current_context()); }

bind_graphics_context_key :: (key: Native_GL_Context_Key) -> bool {
    if !shared_domain || key == cast(Native_GL_Context_Key) 0 return false;
    if shared_domain.root_context_key == key return bind_maintenance_gl(shared_domain);
    for * window_attachments if it.gl_context_key == key return bind_window_gl(it.window);
    return false;
}

bind_maintenance_gl :: (domain: *Native_Graphics_Domain) -> bool {
    return domain != null && domain == shared_domain && make_current(domain.root_context);
}

retain_graphics_resource_domain :: (domain: *Native_Graphics_Domain) -> bool {
    if !domain || domain != shared_domain return false;
    domain.resource_leases += 1;
    return true;
}

release_graphics_resource_lease :: (domain: *Native_Graphics_Domain) {
    if !domain || domain != shared_domain || domain.resource_leases <= 0 return;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    domain.resource_leases -= 1;
    release_if_unused(domain);
}

// NSOpenGLContext owns its drawable. Store its managed generation in draw so
// restoring a retired binding cannot message freed storage. Unmanaged native
// contexts are borrowed and must remain alive through restoration.
capture_gl_binding :: () -> display: *void, gl_context: *void, draw: u64, read: u64 {
    gl := current_context();
    return null, gl, cast(u64) graphics_context_key(gl), 0;
}

restore_gl_binding :: (display: *void, gl_context: *void, draw: u64, read: u64) -> bool {
    if display || read || cast(u64) graphics_context_key(gl_context) != draw return false;
    if draw && !graphics_domain_for_context_key(cast(Native_GL_Context_Key) draw) return false;
    return make_current(gl_context);
}

retire_destroyed_windows_native :: () {
    index := window_attachments.count;
    while index > 0 {
        index -= 1;
        attachment := *window_attachments[index];
        if !attachment.closed continue;
        pool := cocoa_pool();
        defer cocoa_action(pool, "drain");
        window := attachment.window;
        set_object(window, "setDelegate:", null);
        if attachment.gl_context {
            retire_context(attachment.gl_context);
            attachment.graphics_domain.window_leases -= 1;
            release_if_unused(attachment.graphics_domain);
        }
        if attachment.resize_layer {
            view := Cocoa.NSWindow.contentView(window);
            set_bool(view, "setWantsLayer:", NO);
            set_object(view, "setLayer:", null);
        }
        discard_window_drops(window);
        objc_release(attachment.cursor);
        array_ordered_remove_by_index(*window_attachments, index);
        objc_release(window);
    }
}

destroy_window_native :: (window: id) -> bool {
    if !find_window_attachment(window) return false;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    cocoa_action(window, "close");
    retire_destroyed_windows_native();
    return find_window_attachment(window) == null;
}

#scope_file
content_class: Class;
reset_cursor_rects :: (self: id, cmd: Selector) #c_call {
    window := (cast(Object) objc_msgSend)(self, sel_registerName("window"));
    for * window_attachments {
        if it.window != window || !it.cursor || it.closed continue;
        #if CPU == .X64 {
            bounds := cast(Get_Rect) objc_msgSend_stret;
        } else {
            bounds := cast(Get_Rect) objc_msgSend;
        }
        Add :: #type (obj: id, cmd: Selector, rect: Rect, cursor: id) #c_call;
        (cast(Add) objc_msgSend)(self, sel_registerName("addCursorRect:cursor:"),
            bounds(self, sel_registerName("bounds")), it.cursor);
        return;
    }
}

// Public NSCursor diagonal resize shapes are unavailable on older AppKit.
// Draw a dark double arrow with white outline at the image's backing scale.
NSRectFill :: (rect: Rect) #foreign AppKit;
diagonal_cursor :: (descending: bool) -> id {
    Image :: #type (obj: id, cmd: Selector, size: Point) -> id #c_call;
    image := (cast(Image) objc_msgSend)(cocoa_object(objc_getClass("NSImage"), "alloc"),
        selector("initWithSize:"), .{18, 18});
    if !image return null;
    defer objc_release(image);
    cocoa_action(image, "lockFocus");
    for layer: 0..1 {
        color := objc_getClass("NSColor");
        if layer == 0 cocoa_action(cocoa_object(color, "whiteColor"), "setFill");
        else cocoa_action(cocoa_object(color, "blackColor"), "setFill");
        pad := cast(float64) (1-layer);
        size := Point.{2 + 2*pad, 2 + 2*pad};
        for row: 2..14 {
            for col: 2..14 {
                if row != col && row + col > 9 && row + col < 23 continue;
                y := ifx descending then 16-row else row;
                NSRectFill(.{.{cast(float64) col-pad, cast(float64) y-pad}, size});
            }
        }
    }
    cocoa_action(image, "unlockFocus");
    Cursor :: #type (obj: id, cmd: Selector, source: id, hotspot: Point) -> id #c_call;
    return (cast(Cursor) objc_msgSend)(cocoa_object(objc_getClass("NSCursor"), "alloc"),
        selector("initWithImage:hotSpot:"), image, .{9, 9});
}

#scope_export
set_window_cursor :: (window: id, shape: Cursor_Shape) -> bool {
    attachment := find_window_attachment(window);
    if !attachment return false;
    if attachment.cursor && attachment.shape == shape return true;
    pool := cocoa_pool();
    defer cocoa_action(pool, "drain");
    cls := objc_getClass("NSCursor");
    cursor: id;
    if shape == .NW_SE || shape == .NE_SW {
        cursor = diagonal_cursor(shape == .NW_SE);
    } else {
        if shape == {
            case .ARROW; cursor = cocoa_object(cls, "arrowCursor");
            case .HAND; cursor = cocoa_object(cls, "pointingHandCursor");
            case .FORBIDDEN; cursor = cocoa_object(cls, "operationNotAllowedCursor");
            case .HORIZONTAL; cursor = cocoa_object(cls, "resizeLeftRightCursor");
            case .VERTICAL; cursor = cocoa_object(cls, "resizeUpDownCursor");
            case .MOVE; cursor = cocoa_object(cls, "openHandCursor");
        }
        cursor = cocoa_object(cursor, "retain");
    }
    if !cursor return false;
    old := attachment.cursor;
    attachment.cursor = cursor;
    attachment.shape = shape;
    set_object(window, "invalidateCursorRectsForView:", cocoa_object(window, "contentView"));
    objc_release(old);
    return true;
}

#scope_file
// Drag methods run on AppKit's main thread, including nested tracking loops
// outside an Input pump. No caller context, allocator or pool escapes them.
drop_libc :: #system_library "libc";
drop_calloc :: (count: u64, size: u64) -> *void #foreign drop_libc "calloc";
drop_strdup :: (source: *u8) -> *u8 #foreign drop_libc "strdup";
drop_strlen :: (source: *u8) -> u64 #foreign drop_libc "strlen";
drop_free :: (ptr: *void) #foreign drop_libc "free";
pthread_main_np :: () -> s32 #foreign drop_libc;
first_drop, last_drop: *Native_File_Drop;

#scope_export
Native_File_Drop :: struct {
    window: *Cocoa.NSWindow;
    paths: []string;
    next: *Native_File_Drop;
}

// Main thread only. Transfers a whole batch; release after copying paths.
take_file_drop :: () -> *Native_File_Drop {
    batch := first_drop;
    if batch {
        first_drop = batch.next;
        if !first_drop last_drop = null;
        batch.next = null;
    }
    return batch;
}

release_file_drop :: (batch: *Native_File_Drop) #no_context {
    for batch.paths drop_free(it.data);
    drop_free(batch.paths.data);
    drop_free(batch);
}

#scope_file
discard_window_drops :: (window: *Cocoa.NSWindow) {
    batch := first_drop;
    previous: *Native_File_Drop;
    while batch {
        following := batch.next;
        if batch.window == window {
            if previous previous.next = following;
            else first_drop = following;
            release_file_drop(batch);
        } else previous = batch;
        batch = following;
    }
    last_drop = previous;
}

local_file_path :: (text: *Cocoa.NSString) -> *u8 #no_context {
    if !text return null;
    // Never let an encoded zero truncate a native path, or a quoted slash
    // turn part of a name into another path component.
    length := Cocoa.NSString.length(text);
    index: u64;
    while index < length {
        unit := Cocoa.NSString.characterAtIndex(text, index);
        if !unit return null;
        if unit == #char "%" {
            if length - index < 3 return null;
            a := Cocoa.NSString.characterAtIndex(text, index+1);
            b := Cocoa.NSString.characterAtIndex(text, index+2);
            if a == #char "0" && b == #char "0" return null;
            if a == #char "2" && (b == #char "f" || b == #char "F") return null;
        }
        index += 1;
    }
    url := Cocoa.NSURL.URLWithString(text);
    if !url || Cocoa.NSURL.isFileURL(url) == NO return null;
    host := Cocoa.NSURL.host(url);
    if host && Cocoa.NSString.length(host) {
        if Cocoa.NSString.length(host) != 9 return null;
        local_name := "localhost";
        for local_name {
            c := Cocoa.NSString.characterAtIndex(host, cast(u64) it_index);
            if c != it && c != it - 32 return null;
        }
    }
    path_url := Cocoa.NSURL.filePathURL(url);
    if !path_url return null;
    path := Cocoa.NSURL.fileSystemRepresentation(path_url);
    if !path || path[0] != #char "/" return null;
    return path;
}

// Validate every item rather than asking AppKit for a lossy filtered subset.
read_drag :: (view: *Cocoa.NSView, sender: *Cocoa.NSDraggingInfo, commit: bool) -> BOOL #no_context {
    if !pthread_main_np() || !sender return NO;
    if !(Cocoa.NSDraggingInfo.draggingSourceOperationMask(sender) & Cocoa.NSDragOperationCopy) return NO;
    board := Cocoa.NSDraggingInfo.draggingPasteboard(sender);
    items := Cocoa.NSPasteboard.pasteboardItems(board);
    count := Cocoa.NSArray(*Cocoa.NSPasteboardItem).count(items);
    if !count || count > 0x7fffffffffffffff / size_of(string) return NO;
    batch: *Native_File_Drop;
    defer { if batch release_file_drop(batch); }
    if commit {
        batch = cast(*Native_File_Drop) drop_calloc(1, size_of(Native_File_Drop));
        if !batch return NO;
        batch.paths.data = cast(*string) drop_calloc(count, size_of(string));
        if !batch.paths.data return NO;
    }
    index: u64;
    while index < count {
        item := Cocoa.NSArray(*Cocoa.NSPasteboardItem).objectAtIndex(items, index);
        path := local_file_path(Cocoa.NSPasteboardItem.stringForType(item, Cocoa.NSPasteboardTypeFileURL));
        if !path return NO;
        if commit {
            bytes := drop_strdup(path);
            if !bytes return NO;
            batch.paths.data[index] = string.{cast(int) drop_strlen(bytes), bytes};
            batch.paths.count += 1;
        }
        index += 1;
    }
    // Pasteboard providers can re-enter AppKit. Reacquire the live target
    // after the last message; no attachment pointer survives a native call.
    window := Cocoa.NSView.window(view);
    for * window_attachments {
        if it.window != window || it.closed continue;
        if commit {
            batch.window = window;
            if last_drop last_drop.next = batch;
            else first_drop = batch;
            last_drop = batch;
            batch = null;
        }
        return YES;
    }
    return NO;
}

dragging_entered :: (self: *Cocoa.NSView, cmd: Selector, sender: *Cocoa.NSDraggingInfo) -> Cocoa.NSDragOperation #c_call {
    if read_drag(self, sender, false) == NO return 0;
    return Cocoa.NSDragOperationCopy;
}
prepare_drag :: (self: *Cocoa.NSView, cmd: Selector, sender: *Cocoa.NSDraggingInfo) -> BOOL #c_call {
    return read_drag(self, sender, false);
}
perform_drag :: (self: *Cocoa.NSView, cmd: Selector, sender: *Cocoa.NSDraggingInfo) -> BOOL #c_call {
    return read_drag(self, sender, true);
}
