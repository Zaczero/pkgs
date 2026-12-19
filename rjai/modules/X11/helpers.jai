// Xlib function-like macros, global display handles and Xdnd and GLX helpers.

#import "Basic";
#import "POSIX";

#scope_file

glx    :: #library,system "libGL";
LC_CTYPE :: 0;
xlib_thread_once: pthread_once_t;
xlib_thread_safe: bool;
init_threads_once :: () #c_call { xlib_thread_safe = XInitThreads() != 0; }

setlocale :: (category: s32, locale: *u8) -> *u8 #foreign libc;
strcmp :: (a1: *u8, a2: *u8) -> s32 #foreign libc;

x11_xdnd_aware: Atom;

#scope_export

Bool   :: s32;
Status :: s32;

// Xlib macros expose Display's private fields even though Display itself is
// opaque. These accessors preserve the header's pointer and value forms.
ConnectionNumber :: inline (dpy: *Display) -> s32 {
    private_display := cast(_XPrivDisplay) dpy;
    return private_display.fd;
}

RootWindow :: inline (dpy: *Display, scr: s32) -> Window {
    return ScreenOfDisplay(dpy, scr).root;
}

DefaultScreen :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).default_screen;
}

DefaultRootWindow :: inline (display: *Display) -> Window {
    return RootWindow(display, DefaultScreen(display));
}

DefaultVisual :: inline (dpy: *Display, scr: s32) -> *Visual {
    return ScreenOfDisplay(dpy, scr).root_visual;
}

DefaultGC :: inline (display: *Display, scr: s32) -> GC {
    return ScreenOfDisplay(display, scr).default_gc;
}

BlackPixel :: inline (dpy: *Display, scr: s32) -> u64 {
    return ScreenOfDisplay(dpy, scr).black_pixel;
}

WhitePixel :: inline (dpy: *Display, scr: s32) -> u64 {
    return ScreenOfDisplay(dpy, scr).white_pixel;
}

QLength :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).qlen;
}

DisplayWidth :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).width;
}

DisplayHeight :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).height;
}

DisplayWidthMM :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).mwidth;
}

DisplayHeightMM :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).mheight;
}

DisplayPlanes :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).root_depth;
}

DisplayCells :: inline (dpy: *Display, scr: s32) -> s32 {
    return DefaultVisual(dpy, scr).map_entries;
}

ScreenCount :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).nscreens;
}

ServerVendor :: inline (dpy: *Display) -> *u8 {
    return (cast(_XPrivDisplay) dpy).vendor;
}

ProtocolVersion :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).proto_major_version;
}

ProtocolRevision :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).proto_minor_version;
}

VendorRelease :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).release;
}

DisplayString :: inline (dpy: *Display) -> *u8 {
    return (cast(_XPrivDisplay) dpy).display_name;
}

DefaultDepth :: inline (dpy: *Display, scr: s32) -> s32 {
    return ScreenOfDisplay(dpy, scr).root_depth;
}

DefaultColormap :: inline (dpy: *Display, scr: s32) -> Colormap {
    return ScreenOfDisplay(dpy, scr).cmap;
}

BitmapUnit :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).bitmap_unit;
}

BitmapBitOrder :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).bitmap_bit_order;
}

BitmapPad :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).bitmap_pad;
}

ImageByteOrder :: inline (dpy: *Display) -> s32 {
    return (cast(_XPrivDisplay) dpy).byte_order;
}

NextRequest :: inline (dpy: *Display) -> u64 {
    return (cast(_XPrivDisplay) dpy).request + 1;
}

LastKnownRequestProcessed :: inline (dpy: *Display) -> u64 {
    return (cast(_XPrivDisplay) dpy).last_request_read;
}

ScreenOfDisplay :: inline (dpy: *Display, scr: s32) -> *Screen {
    private_display := cast(_XPrivDisplay) dpy;
    return private_display.screens + scr;
}

DefaultScreenOfDisplay :: inline (dpy: *Display) -> *Screen {
    return ScreenOfDisplay(dpy, DefaultScreen(dpy));
}

DisplayOfScreen :: inline (s: *Screen) -> *Display {
    return s.display;
}

RootWindowOfScreen :: inline (s: *Screen) -> Window {
    return s.root;
}

BlackPixelOfScreen :: inline (s: *Screen) -> u64 {
    return s.black_pixel;
}

WhitePixelOfScreen :: inline (s: *Screen) -> u64 {
    return s.white_pixel;
}

DefaultColormapOfScreen :: inline (s: *Screen) -> Colormap {
    return s.cmap;
}

DefaultDepthOfScreen :: inline (s: *Screen) -> s32 {
    return s.root_depth;
}

DefaultGCOfScreen :: inline (s: *Screen) -> GC {
    return s.default_gc;
}

DefaultVisualOfScreen :: inline (s: *Screen) -> *Visual {
    return s.root_visual;
}

WidthOfScreen :: inline (s: *Screen) -> s32 {
    return s.width;
}

HeightOfScreen :: inline (s: *Screen) -> s32 {
    return s.height;
}

WidthMMOfScreen :: inline (s: *Screen) -> s32 {
    return s.mwidth;
}

HeightMMOfScreen :: inline (s: *Screen) -> s32 {
    return s.mheight;
}

PlanesOfScreen :: inline (s: *Screen) -> s32 {
    return s.root_depth;
}

CellsOfScreen :: inline (s: *Screen) -> s32 {
    return DefaultVisualOfScreen(s).map_entries;
}

MinCmapsOfScreen :: inline (s: *Screen) -> s32 {
    return s.min_maps;
}

MaxCmapsOfScreen :: inline (s: *Screen) -> s32 {
    return s.max_maps;
}

DoesSaveUnders :: inline (s: *Screen) -> s32 {
    return s.save_unders;
}

DoesBackingStore :: inline (s: *Screen) -> s32 {
    return s.backing_store;
}

EventMaskOfScreen :: inline (s: *Screen) -> s64 {
    return s.root_input_mask;
}

XAllocID :: inline (dpy: *Display) -> XID {
    return (cast(_XPrivDisplay) dpy).resource_alloc(dpy);
}

XDestroyImage :: (img: *XImage) #foreign libX11;

XkbKeycodeToKeysym :: (dpy: *Display, kc: KeyCode, group: u32, level: u32) -> KeySym #foreign libX11;

XGetPixel :: inline (ximage: *XImage, x: s32, y: s32) -> u64 {
    return ximage.f.get_pixel(ximage, x, y);
}

XPutPixel :: inline (ximage: *XImage, x: s32, y: s32, pixel: u64) -> s32 {
    return ximage.f.put_pixel(ximage, x, y, pixel);
}

XSubImage :: inline (ximage: *XImage, x: s32, y: s32, width: u32, height: u32) -> *XImage {
    return ximage.f.sub_image(ximage, x, y, width, height);
}

XAddPixel :: inline (ximage: *XImage, value: s64) -> s32 {
    return ximage.f.add_pixel(ximage, value);
}

IsKeypadKey :: inline (keysym: KeySym) -> bool {
    return keysym >= XK_KP_Space && keysym <= XK_KP_Equal;
}

IsPrivateKeypadKey :: inline (keysym: KeySym) -> bool {
    return keysym >= 0x11000000 && keysym <= 0x1100ffff;
}

IsCursorKey :: inline (keysym: KeySym) -> bool {
    return keysym >= XK_Home && keysym < XK_Select;
}

IsPFKey :: inline (keysym: KeySym) -> bool {
    return keysym >= XK_KP_F1 && keysym <= XK_KP_F4;
}

IsFunctionKey :: inline (keysym: KeySym) -> bool {
    return keysym >= XK_F1 && keysym <= XK_F35;
}

IsMiscFunctionKey :: inline (keysym: KeySym) -> bool {
    return keysym >= XK_Select && keysym <= XK_Break;
}

IsModifierKey :: inline (keysym: KeySym) -> bool {
    return (keysym >= XK_Shift_L && keysym <= XK_Hyper_R)
        || (keysym >= XK_ISO_Lock && keysym <= XK_ISO_Level5_Lock)
        || keysym == XK_Mode_switch
        || keysym == XK_Num_Lock;
}

XUniqueContext :: inline () -> XContext {
    return cast(XContext) XrmUniqueQuark();
}

XStringToContext :: inline (string: *u8) -> XContext {
    return cast(XContext) XrmStringToQuark(string);
}

// Xresource macros
XrmStringsEqual :: inline (a1: *u8, a2: *u8) -> bool {
    return strcmp(a1, a2) == 0;
}

XrmNameToString :: inline (name: XrmName) -> *u8 {
    return XrmQuarkToString(name);
}

XrmStringToName :: inline (string: *u8) -> XrmName {
    return XrmStringToQuark(string);
}

XrmStringToNameList :: inline (str: *u8, name: XrmNameList) {
    XrmStringToQuarkList(str, name);
}

XrmClassToString :: inline (c_class: XrmClass) -> *u8 {
    return XrmQuarkToString(c_class);
}

XrmStringToClass :: inline (c_class: *u8) -> XrmClass {
    return XrmStringToQuark(c_class);
}

XrmStringToClassList :: inline (str: *u8, c_class: XrmClassList) {
    XrmStringToQuarkList(str, c_class);
}

XrmStringToRepresentation :: inline (string: *u8) -> XrmRepresentation {
    return XrmStringToQuark(string);
}

// Window creation and Input share this display and its native window IDs.
// Before closing it, detach the XIC and XIM and clear display-bound handles.
x_global_display: *Display;
x_global_input_method: XIM;
x_global_input_context: XIC;
x_global_windows: [..] Window;
x_global_wm_protocols: Atom;
x_global_wm_delete_window: Atom;
x_global_non_protocol_atom: Atom;
x_global_xa_atom: Atom;
x_global_xa_utf8: Atom;
x_global_xa_targets: Atom;
x_global_xa_multiple: Atom;
x_global_image_bmp: Atom;
// Reuse existing EWMH atoms; absent window-manager support stays None.
x_global_net_wm_state: Atom;
x_global_net_wm_state_fullscreen: Atom;

_NET_WM_STATE_REMOVE :: 0;
_NET_WM_STATE_ADD :: 1;
_NET_WM_STATE_TOGGLE :: 2;

X_Clipboard_Buffer :: struct {
    text_data: string;
    rgb_data: *u8;
    width: s32;
    height: s32;
    pitch: s32;
}

x_global_clipboard_buffer: X_Clipboard_Buffer;

Xdnd_Stage :: enum {
    DROP_IDLE       :: 0;
    DROP_CONVERTING :: 1;
    DROP_ENTERED    :: 2;
}

Xdnd_Context :: struct {
    stage: Xdnd_Stage = .DROP_IDLE;
    dragging_version: s32;
    dragger_typelist: [..] Atom;
    conversion_serial: u64;
    dragger_window: Window;
    want_position: bool;
    will_accept: bool;
    rectangle: XRectangle;
    dropper_window: Window;
    dropper_toplevel: Window;
    root_window: Window;
    supported_action: Atom;
    desired_type: Atom;
    x: s32;
    y: s32;
    time: Time;
}

x_global_xdnd_context: Xdnd_Context;

XdndEnter: Atom;
XdndPosition: Atom;
XdndStatus: Atom;
XdndLeave: Atom;
XdndDrop: Atom;
XdndFinished: Atom;
XdndSelection: Atom;
XdndTypeList: Atom;
XdndActionCopy: Atom;

// Call before opening any display used by the desktop modules.
init_xlib_threads :: () -> bool {
    pthread_once(*xlib_thread_once, init_threads_once);
    return xlib_thread_safe;
}

init_global_display :: () {
    // The process-owned list must not adopt the first caller's temporary allocator.
    if !x_global_windows.allocator.proc
        x_global_windows.allocator = context.default_allocator;
    if x_global_display return;

    if !init_xlib_threads() return;
    setlocale(LC_CTYPE, "");
    XSetLocaleModifiers("");

    display := XOpenDisplay(null);
    if !display return;
    x_global_display = display;

    x_global_wm_protocols = XInternAtom(display, "WM_PROTOCOLS", False);
    x_global_wm_delete_window = XInternAtom(display, "WM_DELETE_WINDOW", False);
    x_global_non_protocol_atom = XInternAtom(display, "_JAI_X11_SELECTION", False);
    x_global_xa_atom = XA_ATOM;
    x_global_xa_utf8 = XInternAtom(display, "UTF8_STRING", False);
    x_global_xa_targets = XInternAtom(display, "TARGETS", False);
    x_global_xa_multiple = XInternAtom(display, "MULTIPLE", False);
    x_global_image_bmp = XInternAtom(display, "image/bmp", False);
    x_global_net_wm_state = XInternAtom(display, "_NET_WM_STATE", True);
    x_global_net_wm_state_fullscreen =
        XInternAtom(display, "_NET_WM_STATE_FULLSCREEN", True);

    x11_xdnd_aware = XInternAtom(display, "XdndAware", False);
    XdndEnter = XInternAtom(display, "XdndEnter", False);
    XdndPosition = XInternAtom(display, "XdndPosition", False);
    XdndStatus = XInternAtom(display, "XdndStatus", False);
    XdndLeave = XInternAtom(display, "XdndLeave", False);
    XdndDrop = XInternAtom(display, "XdndDrop", False);
    XdndFinished = XInternAtom(display, "XdndFinished", False);
    XdndSelection = XInternAtom(display, "XdndSelection", False);
    XdndTypeList = XInternAtom(display, "XdndTypeList", False);
    XdndActionCopy = XInternAtom(display, "XdndActionCopy", False);

    x_global_input_method = XOpenIM(display, null, null, null);
    if x_global_input_method {
        root := DefaultRootWindow(display);
        // C varargs have no expected *u8 type: passing XN* strings directly
        // would send their count/data descriptors instead of name pointers.
        x_global_input_context = XCreateIC(
            x_global_input_method,
            XNInputStyle.data, cast(XIMStyle) (XIMPreeditNothing | XIMStatusNothing),
            XNClientWindow.data, root,
            XNFocusWindow.data, root,
            cast(*void) null,
        );
    }
}

x_window_is_ours :: (display: *Display, window: Window) -> bool {
    if !window return false;
    // Xlibint.h identifies these private slots as resource_base and
    // resource_mask. The server assigns the connection its own resource range;
    // a drag source's id or a client-written _NET_WM_PID is not ownership.
    private_display := cast(_XPrivDisplay) display;
    return (window & ~private_display.private4) == private_display.private3;
}

xdnd_context_reset :: (dnd: *Xdnd_Context) {
    dnd.stage = .DROP_IDLE;
    dnd.dragging_version = 0;
    dnd.dragger_typelist.count = 0;
    dnd.conversion_serial = 0;
    dnd.dragger_window = 0;
    dnd.want_position = false;
    dnd.will_accept = false;
    dnd.rectangle = .{};
    dnd.dropper_window = 0;
    dnd.dropper_toplevel = 0;
    dnd.root_window = 0;
    dnd.supported_action = 0;
    dnd.desired_type = 0;
    dnd.x = 0;
    dnd.y = 0;
    dnd.time = 0;
}

// XDND 3-5, copy only. A window attachment owns one conversation. No
// selection wait here: only SelectionNotify can complete a conversion.
#scope_file
xdnd_uri_list, xdnd_payload: Atom;
xdnd_previous_handler: XErrorHandler;
xdnd_request: u64;

// A source may disappear before a property read or reply. Chain unrelated
// errors, including those on Clipboard's separate display. The UI thread
// brackets just the affected request, never a wait for another client.
xdnd_error :: (display: *Display, error: *XErrorEvent) -> s32 #c_call {
    if display == x_global_display && error.error_code == BadWindow &&
       xdnd_request != 0 && error.serial == xdnd_request return 0;
    return xdnd_previous_handler(display, error);
}

xdnd_offers_files :: (window: Window) -> bool {
    display := x_global_display;
    actual: Atom;
    format: s32;
    count, after: u64;
    data: *u8;
    xdnd_request = XNextRequest(display);
    status := XGetWindowProperty(display, window, XdndTypeList, 0, 4096, False, XA_ATOM,
                                 *actual, *format, *count, *after, *data);
    xdnd_request = 0;
    defer if data XFree(data);
    if status != Success || actual != XA_ATOM || format != 32 || after != 0 || !data return false;
    atoms := cast(*Atom) data;
    for i: 0..cast(s64) count-1 if atoms[i] == xdnd_uri_list return true;
    return false;
}

xdnd_reply :: (state: *Xdnd_Context, kind: Atom, accepted: bool) {
    display := x_global_display;
    event: XEvent = .{};
    event.xclient.type = ClientMessage;
    event.xclient.window = state.dragger_window;
    event.xclient.message_type = kind;
    event.xclient.format = 32;
    event.xclient.data.l[0] = cast(s64) state.dropper_window;
    if kind == XdndStatus {
        event.xclient.data.l[1] = ifx accepted then 3 else 2; // request further positions
        if accepted event.xclient.data.l[4] = cast(s64) XdndActionCopy;
    } else if accepted && state.dragging_version >= 5 {
        event.xclient.data.l[1] = 1;
        event.xclient.data.l[2] = cast(s64) XdndActionCopy;
    }
    xdnd_request = XNextRequest(display);
    XSendEvent(display, state.dragger_window, False, 0, *event);
    XSync(display, False);
    xdnd_request = 0;
}

#scope_export
xdnd_finish :: (state: *Xdnd_Context, accepted: bool) {
    xdnd_reply(state, XdndFinished, accepted);
    xdnd_context_reset(state);
}

xdnd_client_message :: (state: *Xdnd_Context, message: *XClientMessageEvent) {
    if !xdnd_uri_list || message.format != 32 return;
    display := x_global_display;
    kind := message.message_type;
    source := cast(u64) (message.data.l[0] & 0xffffffff);
    if !source return;
    if kind == XdndEnter {
        version := cast(s32) ((message.data.l[1] >> 24) & 255);
        if version < 3 || version > 5 || !xdnd_offers_files(message.window) return;
        if state.stage == .DROP_CONVERTING xdnd_finish(state, false);
        xdnd_context_reset(state);
        state.stage = .DROP_ENTERED;
        state.dragging_version = version;
        state.dragger_window = source;
        state.dropper_window = message.window;
        if (message.data.l[1] & 1) != 0 {
            if xdnd_offers_files(source) state.desired_type = xdnd_uri_list;
        } else {
            for i: 2..4 if message.data.l[i] == cast(s64) xdnd_uri_list state.desired_type = xdnd_uri_list;
        }
        return;
    }
    if source != state.dragger_window || message.window != state.dropper_window return;
    if kind == XdndLeave {
        if state.stage == .DROP_CONVERTING xdnd_finish(state, false);
        else xdnd_context_reset(state);
        return;
    }
    if state.stage != .DROP_ENTERED return;
    if kind == XdndPosition {
        state.will_accept = state.desired_type == xdnd_uri_list;
        xdnd_reply(state, XdndStatus, state.will_accept);
    } else if kind == XdndDrop {
        if !state.will_accept { xdnd_finish(state, false); return; }
        state.stage = .DROP_CONVERTING;
        state.time = cast(u64) (message.data.l[2] & 0xffffffff);
        xdnd_request = XNextRequest(display);
        XDeleteProperty(display, message.window, xdnd_payload);
        XSync(display, False);
        xdnd_request = 0;
        state.conversion_serial = XNextRequest(display);
        XConvertSelection(display, XdndSelection, xdnd_uri_list, xdnd_payload, message.window, state.time);
        XFlush(display);
    }
}

// On success the caller must XFree the mutable URI list and call xdnd_finish.
// Reject INCR and incomplete properties rather than publishing a prefix.
xdnd_selection :: (state: *Xdnd_Context, notification: *XSelectionEvent) -> string {
    if state.stage != .DROP_CONVERTING || notification.requestor != state.dropper_window ||
       notification.selection != XdndSelection || notification.target != xdnd_uri_list ||
       notification.serial < state.conversion_serial || notification.time != state.time return "";
    if notification.property == xdnd_payload {
        actual: Atom;
        format: s32;
        count, after: u64;
        data: *u8;
        display := x_global_display;
        MAX_BYTES :: 1024 * 1024;
        xdnd_request = XNextRequest(display);
        status := XGetWindowProperty(display, state.dropper_window, xdnd_payload, 0, MAX_BYTES / 4,
                                     True, xdnd_uri_list, *actual, *format, *count, *after, *data);
        xdnd_request = 0;
        if status == Success && actual == xdnd_uri_list && format == 8 && after == 0 && count != 0 && data != null
            return .{count = cast(s64) count, data = data};
        if data XFree(data);
        if status == Success {
            xdnd_request = XNextRequest(display);
            XDeleteProperty(display, state.dropper_window, xdnd_payload);
            XSync(display, False);
            xdnd_request = 0;
        }
    } else if notification.property != None return "";
    xdnd_finish(state, false);
    return "";
}

enable_drag_and_drop :: (window: Window, typelist: [] string) {
    if !x_global_display init_global_display();
    display := x_global_display;
    if !display return;

    if !xdnd_uri_list {
        xdnd_previous_handler = XSetErrorHandler(xdnd_error);
        xdnd_uri_list = XInternAtom(display, "text/uri-list", False);
        xdnd_payload = XInternAtom(display, "_JAI_XDND_DATA", False);
    }
    protocol_version: [1]u64 = .[5];
    XChangeProperty(
        display, window, x11_xdnd_aware, XA_ATOM, 32, PropModeReplace,
        cast(*u8) *protocol_version, 1,
    );

    // Keep the application's accepted MIME atoms on the target
    // window so the Xdnd helper can compare them with a source's offer.
    supported_types: [..] Atom;
    supported_types.allocator = temp;
    for typelist {
        atom := XInternAtom(display, temp_c_string(it), False);
        if atom array_add(*supported_types, atom);
    }
    XChangeProperty(
        display, window, XdndTypeList, XA_ATOM, 32, PropModeReplace,
        cast(*u8) supported_types.data, cast(s32) supported_types.count,
    );
    XFlush(display);
}

GLXContext :: *void;
GLXDrawable :: u64;
GLXFBConfig :: *void;
GLXWindow :: XID;

// GLX contexts and drawables
glXChooseVisual :: (dpy: *Display, screen: s32, attrib_list: *s32) -> *XVisualInfo #foreign glx;
glXCreateContext :: (dpy: *Display, visual: *XVisualInfo, share_list: GLXContext, direct: s32) -> GLXContext #foreign glx;
glXMakeCurrent :: (dpy: *Display, drawable: GLXDrawable, ctx: GLXContext) -> s32 #foreign glx;
glXMakeContextCurrent :: (
    dpy: *Display,
    draw: GLXDrawable,
    read: GLXDrawable,
    ctx: GLXContext,
) -> s32 #foreign glx;
glXGetCurrentContext :: () -> GLXContext #foreign glx;
glXQueryExtension :: (dpy: *Display, errorb: *s32, event: *s32) -> Bool #foreign glx;
glXQueryVersion :: (dpy: *Display, maj: *s32, min: *s32) -> Bool #foreign glx;
glXIsDirect :: (dpy: *Display, ctx: GLXContext) -> Bool #foreign glx;
glXGetCurrentDisplay :: () -> *Display #foreign glx;
glXGetCurrentDrawable :: () -> GLXDrawable #foreign glx;
glXGetCurrentReadDrawable :: () -> GLXDrawable #foreign glx;
glXGetClientString :: (dpy: *Display, name: s32) -> *u8 #foreign glx;
glXQueryServerString :: (dpy: *Display, screen: s32, name: s32) -> *u8 #foreign glx;
glXQueryExtensionsString :: (dpy: *Display, screen: s32) -> *u8 #foreign glx;
glXQueryContext :: (dpy: *Display, ctx: GLXContext, attribute: s32, value: *s32) -> s32 #foreign glx;
glXQueryDrawable :: (dpy: *Display, draw: GLXDrawable, attribute: s32, value: *u32) #foreign glx;
glXSwapBuffers :: (dpy: *Display, drawable: GLXDrawable) #foreign glx;
glXDestroyContext :: (dpy: *Display, ctx: GLXContext) #foreign glx;
glXGetProcAddress :: (procName: *u8) -> *void #foreign glx;
glXChooseFBConfig :: (disp: *Display, screen: s32, attrib_list: *s32, nelements: *s32) -> *GLXFBConfig #foreign glx;
glXGetFBConfigAttrib :: (disp: *Display, config: GLXFBConfig, attribute: s32, value: *s32) -> s32 #foreign glx;
glXGetConfig :: (disp: *Display, vis: *XVisualInfo, attrib: s32, value: *s32) -> s32 #foreign glx;
glXCreateWindow :: (display: *Display, config: GLXFBConfig, window: Window, attrib_list: *s32 = null) -> GLXWindow #foreign glx;
// Release the GLX wrapper resource independently of its X window.
glXDestroyWindow :: (display: *Display, window: GLXWindow) #foreign glx;
glXCreatePbuffer :: (
    display: *Display,
    config: GLXFBConfig,
    attributes: *s32,
) -> GLXDrawable #foreign glx;
glXDestroyPbuffer :: (display: *Display, pbuffer: GLXDrawable) #foreign glx;

GLX_X_RENDERABLE :: 0x8012;
GLX_DRAWABLE_TYPE :: 0x8010;
GLX_RENDER_TYPE :: 0x8011;
GLX_X_VISUAL_TYPE :: 0x22;
GLX_VISUAL_ID :: 0x800b;
GLX_RGBA :: 4;
GLX_DOUBLEBUFFER :: 5;
GLX_RED_SIZE :: 8;
GLX_GREEN_SIZE :: 9;
GLX_BLUE_SIZE :: 10;
GLX_ALPHA_SIZE :: 11;
GLX_DEPTH_SIZE :: 12;
GLX_STENCIL_SIZE :: 13;
GLX_SAMPLE_BUFFERS :: 100000;
GLX_SAMPLES :: 100001;
GLX_WINDOW_BIT :: 0x00000001;
GLX_PBUFFER_BIT :: 0x00000004;
GLX_RGBA_BIT :: 0x00000001;
GLX_TRUE_COLOR :: 0x8002;
// GLX string selectors
GLX_VENDOR :: 1;
GLX_VERSION :: 2;
GLX_EXTENSIONS :: 3;
GLX_SCREEN :: 0x800c;
GLX_FBCONFIG_ID :: 0x8013;
GLX_WIDTH :: 0x801d;
GLX_HEIGHT :: 0x801e;
GLX_CONTEXT_MAJOR_VERSION_ARB :: 0x2091;
GLX_CONTEXT_MINOR_VERSION_ARB :: 0x2092;
GLX_PBUFFER_WIDTH :: 0x8041;
GLX_PBUFFER_HEIGHT :: 0x8040;

GLX_Create_Context_Attribs_ARB :: #type (
    display: *Display,
    configuration: GLXFBConfig,
    share_context: GLXContext,
    direct: Bool,
    attributes: *s32,
) -> GLXContext #c_call;

// glXGetProcAddress returns a function pointer. Only this symbol has the
// GLX_ARB_create_context signature; never call an arbitrary lookup as one.
resolve_glx_context_creator :: () -> GLX_Create_Context_Attribs_ARB {
    return lookup_glx_context_creator("glXCreateContextAttribsARB");
}
#scope_file
lookup_glx_context_creator :: (name: *u8) -> GLX_Create_Context_Attribs_ARB #foreign glx "glXGetProcAddress";
#scope_export

// Context-creation X errors follow the caller's process-global
// Xlib handler; this helper does not replace that policy.
glx_create_context :: (
    window: Window,
    major: s32,
    minor: s32,
) -> GLXContext, GLXFBConfig, msaa: s32 {
    if !x_global_display init_global_display();
    display := x_global_display;
    if !display return null, null, 0;

    attributes: XWindowAttributes;
    if !XGetWindowAttributes(display, window, *attributes) return null, null, 0;
    visual_id := XVisualIDFromVisual(attributes.visual);

    config_attributes: [25]s32 = .[
        GLX_X_RENDERABLE, True,
        GLX_DRAWABLE_TYPE, GLX_WINDOW_BIT,
        GLX_RENDER_TYPE, GLX_RGBA_BIT,
        GLX_X_VISUAL_TYPE, GLX_TRUE_COLOR,
        GLX_VISUAL_ID, cast(s32) visual_id,
        GLX_DOUBLEBUFFER, True,
        GLX_RED_SIZE, 8,
        GLX_GREEN_SIZE, 8,
        GLX_BLUE_SIZE, 8,
        GLX_ALPHA_SIZE, 8,
        GLX_DEPTH_SIZE, 24,
        GLX_STENCIL_SIZE, 8,
        None,
    ];

    config_count: s32;
    configurations := glXChooseFBConfig(
        display, DefaultScreen(display), cast(*s32) *config_attributes, *config_count,
    );
    if !configurations || config_count == 0 {
        if configurations XFree(cast(*void) configurations);
        return null, null, 0;
    }
    defer XFree(cast(*void) configurations);

    configuration: GLXFBConfig;
    msaa: s32;
    for 0..config_count - 1 {
        candidate := configurations[it];
        sample_buffers: s32;
        samples: s32;
        if glXGetFBConfigAttrib(display, candidate, GLX_SAMPLE_BUFFERS, *sample_buffers) != 0
            continue;
        if sample_buffers && glXGetFBConfigAttrib(display, candidate, GLX_SAMPLES, *samples) != 0
            continue;
        if !configuration || samples > msaa {
            configuration = candidate;
            msaa = samples;
        }
    }
    if !configuration return null, null, 0;

    create_context := resolve_glx_context_creator();
    if !create_context return null, null, 0;

    context_attributes: [5]s32 = .[
        GLX_CONTEXT_MAJOR_VERSION_ARB, major,
        GLX_CONTEXT_MINOR_VERSION_ARB, minor,
        None,
    ];
    gl_context := create_context(
        display, configuration, null, True, cast(*s32) *context_attributes,
    );
    return gl_context, configuration, msaa;
}
