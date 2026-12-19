// Win32 and WGL are owned by one UI thread. Run all managed window, Input and
// rendering operations there. Never transfer managed contexts to other threads.
// A borrowed attachment expires at WM_DESTROY (including external destruction).
#scope_file
W :: #import "Windows";
U :: #import "Windows_Utf8";
kernel :: #system_library "kernel32";
GetProcessHeap :: () -> W.HANDLE #foreign kernel;
HeapAlloc :: (heap: W.HANDLE, flags: u32, bytes: u64) -> *void #foreign kernel;
HeapFree :: (heap: W.HANDLE, flags: u32, address: *void) -> W.BOOL #foreign kernel;

// WndProc can run inside arbitrary User32 calls without a Jai context. Use the
// process heap for zeroed records and never borrow a caller's context or arena.
allocate_record :: (bytes: u64) -> *void #no_context {
    return HeapAlloc(GetProcessHeap(), 8, bytes); // HEAP_ZERO_MEMORY
}
release_record :: (address: *void) #no_context { HeapFree(GetProcessHeap(), 0, address); }

#scope_export
Native_GL_Context_Key :: #type,distinct u64;
Native_Graphics_Domain :: struct {
    next: *Native_Graphics_Domain;
    configuration: s32;
    maintenance_window: W.HWND;
    maintenance_drawable: W.HDC;
    root_context, window_context: W.HGLRC;
    root_context_key, window_key: Native_GL_Context_Key;
    window_leases, resource_leases: s64;
}
Native_Window_Attachment :: struct {
    next: *Native_Window_Attachment;
    window: W.HWND;
    creation_serial: u64;
    wanted_msaa, chosen_msaa: s32;
    dc: W.HDC;
    gl_context: W.HGLRC;
    gl_context_key: Native_GL_Context_Key;
    graphics_domain: *Native_Graphics_Domain;
    cursor: W.HCURSOR;
    normal_style: s32;
    normal_rect: W.RECT;
}
Window_Message :: struct {
    window: W.HWND;
    serial: u64;
    message: u32;
    wp: u64;
    lp: s64;
    modifiers: u32;
    dropped_files: []*u16;
}

#scope_file
windows: *Native_Window_Attachment;
domains: *Native_Graphics_Domain;
next_serial: u64 = 1;
class_atom: u16;
Message_Node :: struct { next: *Message_Node; value: Window_Message; }
head, tail: *Message_Node;
message_count: int;
observing: bool;
overflow: bool;

serial :: () -> u64 {
    result := next_serial;
    if result == 0xffffffffffffffff next_serial = 0;
    else if result != 0 next_serial += 1;
    return result;
}

// Only the copied wide names cross the WndProc boundary. The Shell handle
// must not remain live waiting for a first Input frame that may never run.
copy_drop :: (value: *Window_Message, drop: W.HDROP) -> bool #no_context {
    count := W.DragQueryFileW(drop, 0xffffffff, null, 0);
    if count == 0 return false;
    names := cast(**u16) allocate_record(cast(u64) count * size_of(*u16));
    if !names return false;
    value.dropped_files.data = names;
    for i: 0..cast(int) count-1 {
        index := cast(u32) i;
        length := W.DragQueryFileW(drop, index, null, 0);
        if length == 0 || length >= 0x7fffffff return false;
        name := cast(*u16) allocate_record(cast(u64) (length+1) * size_of(u16));
        if !name return false;
        names[i] = name;
        value.dropped_files.count += 1;
        if W.DragQueryFileW(drop, index, name, length+1) != length return false;
    }
    return true;
}

queue_message :: (a: *Native_Window_Attachment, msg: u32, wp: u64, lp: s64) #no_context {
    // Bound retention for clients pumping their own messages without Input.
    if !observing && message_count >= 256 {
        // Keep the most recent messages until the first snapshot.
        oldest := head;
        head = oldest.next;
        if oldest.value.dropped_files.data release_dropped_files(oldest.value.dropped_files);
        release_record(oldest);
        message_count -= 1;
        overflow = true;
    }
    node := cast(*Message_Node) allocate_record(size_of(Message_Node));
    if !node { overflow = true; return; }
    node.value.window = a.window;
    node.value.serial = a.creation_serial;
    node.value.message = msg;
    if msg == W.WM_DROPFILES {
        if !copy_drop(*node.value, cast(W.HDROP) wp) {
            release_dropped_files(node.value.dropped_files);
            release_record(node);
            return;
        }
    } else node.value.wp = wp;
    node.value.lp = lp;
    if W.GetKeyState(W.VK_SHIFT) < 0 node.value.modifiers |= 1;
    if W.GetKeyState(W.VK_CONTROL) < 0 node.value.modifiers |= 2;
    if W.GetKeyState(W.VK_MENU) < 0 node.value.modifiers |= 4;
    if W.GetKeyState(W.VK_LWIN) < 0 || W.GetKeyState(W.VK_RWIN) < 0 node.value.modifiers |= 8;
    if tail tail.next = node;
    else head = node;
    tail = node;
    message_count += 1;
}

window_proc :: (hwnd: W.HWND, msg: u32, wp: u64, lp: s64) -> s64 #c_call {
    a := find_window_attachment(hwnd);
    if msg == W.WM_DROPFILES {
        if wp != 0 {
            if a queue_message(a, msg, wp, lp);
            W.DragFinish(cast(W.HDROP) wp);
        }
        return 0;
    }
    if a {
        if msg == W.WM_SETCURSOR && (lp & 0xffff) == W.HTCLIENT && a.cursor {
            W.SetCursor(a.cursor);
            return 1;
        }
        if msg == W.WM_DPICHANGED {
            r := cast(*W.RECT) lp;
            if r W.SetWindowPos(hwnd, null, r.left, r.top, r.right-r.left, r.bottom-r.top,
                                W.SWP_NOZORDER | W.SWP_NOACTIVATE);
            return 0;
        }
        if msg == W.WM_UNICHAR && wp == W.UNICODE_NOCHAR return 1;
        if msg == W.WM_DESTROY {
            queue_message(a, msg, wp, lp);
            detach(a);
        } else if msg == W.WM_CLOSE || msg == W.WM_SETFOCUS || msg == W.WM_KILLFOCUS ||
            msg == W.WM_MOVE || msg == W.WM_SIZE || msg == W.WM_KEYDOWN || msg == W.WM_KEYUP ||
            msg == W.WM_SYSKEYDOWN || msg == W.WM_SYSKEYUP || msg == W.WM_CHAR ||
            msg == W.WM_UNICHAR || msg == W.WM_CAPTURECHANGED ||
            (msg >= W.WM_MOUSEMOVE && msg <= W.WM_MOUSEHWHEEL) {
            queue_message(a, msg, wp, lp);
            if msg == W.WM_CLOSE return 0;
            if msg == W.WM_LBUTTONDOWN || msg == W.WM_MBUTTONDOWN || msg == W.WM_RBUTTONDOWN ||
               msg == W.WM_XBUTTONDOWN W.SetCapture(hwnd);
            if (msg == W.WM_LBUTTONUP || msg == W.WM_MBUTTONUP || msg == W.WM_RBUTTONUP ||
                msg == W.WM_XBUTTONUP) && (wp & 0x73) == 0 && W.GetCapture() == hwnd W.ReleaseCapture();
            if msg == W.WM_XBUTTONDOWN || msg == W.WM_XBUTTONUP return 1;
        }
    }
    return W.DefWindowProcW(hwnd, msg, wp, lp);
}

ensure_class :: () -> bool {
    if class_atom != 0 return true;
    name, ok, _ := U.utf8_to_wide("Jai.Window_Creation.WGL");
    if !ok return false;
    defer free_wide(name);
    c: W.WNDCLASSEXW;
    c.cbSize = size_of(W.WNDCLASSEXW);
    c.style = W.CS_OWNDC;
    c.hInstance = W.GetModuleHandleW(null);
    c.lpfnWndProc = window_proc;
    c.hCursor = W.LoadCursorW(null, W.IDC_ARROW);
    c.lpszClassName = name;
    class_atom = W.RegisterClassExW(*c);
    return class_atom != 0;
}

#import "Basic";
free_wide :: (text: *u16) {
    error := W.GetLastError();
    free(text);
    W.SetLastError(error);
}

#scope_export
// WndProc dispatch, not queue peeking, owns retirement. No deferred work to
// drain: external DestroyWindow and destruction by a parent take the same path.
find_window_attachment :: (window: W.HWND) -> *Native_Window_Attachment #no_context {
    a := windows;
    while a {
        if a.window == window return a;
        a = a.next;
    }
    return null;
}

release_dropped_files :: (names: []*u16) #no_context {
    for names release_record(it);
    if names.data release_record(names.data);
}

// A dequeued WM_DROPFILES transfers the copied names to the caller. Release
// with release_dropped_files even if the target has since been destroyed.
next_window_message :: (value: *Window_Message) -> bool {
    observing = true;
    if overflow { log_error("Win32 window event buffer overflow before dispatch."); overflow = false; }
    if !head return false;
    node := head;
    head = node.next;
    if !head tail = null;
    message_count -= 1;
    value.* = node.value;
    release_record(node);
    return true;
}

restore_window_dpi :: (previous: W.DPI_AWARENESS_CONTEXT) {
    error := W.GetLastError();
    W.SetThreadDpiAwarenessContext(previous);
    W.SetLastError(error);
}

resize_client :: (window: W.HWND, width, height: int) -> bool {
    if width <= 0 || height <= 0 || width > 65535 || height > 65535 return false;
    r: W.RECT;
    r.right = cast(s32) width;
    r.bottom = cast(s32) height;
    style := cast,no_check(u32) W.GetWindowLongW(window, W.GWL_STYLE);
    ex := cast,no_check(u32) W.GetWindowLongW(window, W.GWL_EXSTYLE);
    if W.AdjustWindowRectExForDpi(*r, style, .FALSE, ex, W.GetDpiForWindow(window)) == .FALSE return false;
    return W.SetWindowPos(window, null, 0, 0, r.right-r.left, r.bottom-r.top,
        W.SWP_NOMOVE | W.SWP_NOZORDER | W.SWP_NOACTIVATE) != .FALSE;
}

create_window_native :: (width, height: int, window_name: string, window_x, window_y: int,
                         parent: W.HWND, wanted_msaa: s32) -> W.HWND {
    if width <= 0 || height <= 0 || width > 65535 || height > 65535 || wanted_msaa < 0 ||
       window_x < -2147483647 || window_x > 2147483647 || window_y < -2147483647 || window_y > 2147483647 {
        W.SetLastError(W.ERROR_INVALID_PARAMETER);
        return null;
    }
    dpi := W.SetThreadDpiAwarenessContext(W.DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2);
    if !dpi return null;
    defer restore_window_dpi(dpi);
    if !ensure_class() return null;
    title, ok, _ := U.utf8_to_wide(window_name);
    if !ok return null;
    defer free_wide(title);
    style := W.WS_OVERLAPPEDWINDOW;
    if parent style = 0x40000000; // WS_CHILD
    style |= W.WS_CLIPSIBLINGS | W.WS_CLIPCHILDREN;
    window := W.CreateWindowExW(0, cast(*u16) cast(u64) class_atom, title, style,
        cast(s32) window_x, cast(s32) window_y, cast(s32) width, cast(s32) height,
        parent, null, W.GetModuleHandleW(null), null);
    if !window return null;
    published := false;
    defer if !published {
        error := W.GetLastError();
        W.DestroyWindow(window);
        W.SetLastError(error);
    }
    if !resize_client(window, width, height) return null;
    id := serial();
    if !id return null;
    a := cast(*Native_Window_Attachment) allocate_record(size_of(Native_Window_Attachment));
    if !a { W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY); return null; }
    a.creation_serial = id;
    a.wanted_msaa = wanted_msaa;
    a.window = window;
    a.next = windows;
    windows = a;
    published = true;
    W.ShowWindow(window, W.SW_SHOW);
    if !find_window_attachment(window) return null;
    return window;
}

#scope_file
Get_Read_DC :: #type () -> W.HDC #c_call;
Make_Current :: #type (draw, read: W.HDC, rc: W.HGLRC) -> W.BOOL #c_call;
Swap_Interval :: #type (interval: s32) -> W.BOOL #c_call;
Choose_Format :: #type (dc: W.HDC, attributes: *s32, floats: *float, capacity: u32,
                        formats: *s32, count: *u32) -> W.BOOL #c_call;
Format_Attributes :: #type (dc: W.HDC, format, layer: s32, count: u32,
                            attributes, results: *s32) -> W.BOOL #c_call;

extension :: (name: *u8) -> *void {
    proc := W.wglGetProcAddress(name);
    if cast(u64) proc <= 3 || cast(u64) proc == 0xffffffffffffffff return null;
    return proc;
}

#scope_export
// Borrowed snapshot, valid only while both DCs and the context live. External
// bindings have key zero but must still be restored. An empty snapshot unbinds.
capture_gl_binding :: () -> display: *void, gl_context: *void, draw: u64, read: u64 {
    rc := W.wglGetCurrentContext();
    if !rc return null, null, 0, 0;
    dc := W.wglGetCurrentDC();
    source := dc;
    get_read := cast(Get_Read_DC) extension("wglGetCurrentReadDCARB");
    if get_read source = get_read();
    return null, cast(*void) rc, cast(u64) dc, cast(u64) source;
}

restore_gl_binding :: (display: *void, gl_context: *void, draw, read: u64) -> bool {
    if display return false;
    if !gl_context return W.wglMakeCurrent(null, null) != .FALSE;
    dc := cast(W.HDC) draw;
    rc := cast(W.HGLRC) gl_context;
    // Extension addresses depend on the target pixel format. Re-establish
    // its context before looking up the split draw/read extension.
    if W.wglMakeCurrent(dc, rc) == .FALSE return false;
    if read == draw return true;
    make := cast(Make_Current) extension("wglMakeContextCurrentARB");
    return make && make(dc, cast(W.HDC) read, rc) != .FALSE;
}

#scope_file
bind_pair :: (dc: W.HDC, rc: W.HGLRC) -> bool {
    if !dc || !rc return false;
    d, saved, draw, read := capture_gl_binding();
    if W.wglMakeCurrent(dc, rc) != .FALSE return true;
    // wglMakeCurrent drops the previous binding even on failure.
    error := W.GetLastError();
    if restore_gl_binding(d, saved, draw, read) W.SetLastError(error);
    return false;
}

hidden_window :: () -> W.HWND {
    return W.CreateWindowExW(0, cast(*u16) cast(u64) class_atom, null, W.WS_POPUP,
        0, 0, 1, 1, null, null, W.GetModuleHandleW(null), null);
}

install_format :: (dc: W.HDC, format: s32) -> bool {
    p: W.PIXELFORMATDESCRIPTOR;
    if !format || !W.DescribePixelFormat(dc, format, size_of(W.PIXELFORMATDESCRIPTOR), *p) return false;
    flags: u32 = W.PFD_DRAW_TO_WINDOW | W.PFD_SUPPORT_OPENGL | W.PFD_DOUBLEBUFFER;
    if (p.dwFlags & flags) != flags || p.iPixelType != W.PFD_TYPE_RGBA return false;
    return W.SetPixelFormat(dc, format, *p) != .FALSE;
}

// Probe on a disposable CS_OWNDC window: SetPixelFormat is irreversible for
// the real window. Only claim sample counts queried from the driver.
select_format :: (dc: W.HDC, wanted: s32) -> s32, s32 {
    p: W.PIXELFORMATDESCRIPTOR;
    p.nSize = size_of(W.PIXELFORMATDESCRIPTOR);
    p.nVersion = 1;
    p.dwFlags = W.PFD_DRAW_TO_WINDOW | W.PFD_SUPPORT_OPENGL | W.PFD_DOUBLEBUFFER;
    p.cColorBits = 24; p.cAlphaBits = 8; p.cDepthBits = 24; p.cStencilBits = 8;
    basic_format := W.ChoosePixelFormat(dc, *p);
    if !basic_format || !wanted return basic_format, 0;
    probe := hidden_window();
    if !probe return basic_format, 0;
    defer W.DestroyWindow(probe);
    target := W.GetDC(probe);
    if !target || !install_format(target, basic_format) return basic_format, 0;
    rc := W.wglCreateContext(target);
    if !rc return basic_format, 0;
    defer W.wglDeleteContext(rc);
    d, saved, draw, read := capture_gl_binding();
    if !bind_pair(target, rc) return 0, 0;
    choose := cast(Choose_Format) extension("wglChoosePixelFormatARB");
    query := cast(Format_Attributes) extension("wglGetPixelFormatAttribivARB");
    format := basic_format;
    samples: s32;
    if choose && query {
        // DRAW_TO_WINDOW, SUPPORT_OPENGL, DOUBLE_BUFFER, PIXEL_TYPE=RGBA,
        // COLOR/ALPHA/DEPTH/STENCIL_BITS, SAMPLE_BUFFERS, SAMPLES.
        attrs: [21]s32 = .[0x2001,1, 0x2010,1, 0x2011,1, 0x2013,0x202b,
            0x2014,24, 0x201b,8, 0x2022,24, 0x2023,8, 0x2041,1, 0x2042,wanted, 0];
        candidate: s32;
        count: u32;
        attr: s32 = 0x2042;
        actual: s32;
        if choose(dc, attrs.data, null, 1, *candidate, *count) != .FALSE && count > 0 &&
            query(dc, candidate, 0, 1, *attr, *actual) != .FALSE && actual >= wanted {
            format = candidate;
            samples = actual;
        }
    }
    if !restore_gl_binding(d, saved, draw, read) return 0, 0;
    return format, samples;
}

Create_Context :: #type (dc: W.HDC, share: W.HGLRC, attrs: *s32) -> W.HGLRC #c_call;

// Resolve the ICD entry point while a context of the destination format is
// current. On legacy-only drivers keep WGL available; Simp independently
// checks its GL requirements before allocating renderer objects.
create_render_context :: (dc: W.HDC, share: W.HGLRC) -> W.HGLRC {
    bootstrap := W.wglCreateContext(dc);
    if !bootstrap return null;
    d, saved, draw, read := capture_gl_binding();
    if !bind_pair(dc, bootstrap) {
        error := W.GetLastError();
        W.wglDeleteContext(bootstrap);
        W.SetLastError(error);
        return null;
    }
    create := cast(Create_Context) extension("wglCreateContextAttribsARB");
    rc: W.HGLRC;
    if create {
        attrs: [7]s32 = .[0x2091, 3, 0x2092, 3, 0x9126, 1, 0]; // 3.3 core
        rc = create(dc, share, attrs.data);
    }
    error := W.GetLastError();
    if !restore_gl_binding(d, saved, draw, read) {
        error = W.GetLastError();
        if rc W.wglDeleteContext(rc);
        rc = null;
    } else if !create {
        if !share || W.wglShareLists(share, bootstrap) != .FALSE return bootstrap;
        error = W.GetLastError();
    }
    W.wglDeleteContext(bootstrap);
    if !rc W.SetLastError(error);
    return rc;
}

// Microsoft requires identical pixel formats for portable wglShareLists.
// Keep one maintenance context per format, and one shared rendering context
// for all its live windows (including their non-shareable VAO state).
create_domain :: (format: s32) -> *Native_Graphics_Domain {
    id := serial();
    if !id return null;
    hidden := hidden_window();
    if !hidden return null;
    dc := W.GetDC(hidden);
    if !dc || !install_format(dc, format) {
        error := W.GetLastError();
        W.DestroyWindow(hidden);
        W.SetLastError(error);
        return null;
    }
    rc := create_render_context(dc, null);
    if !rc {
        error := W.GetLastError();
        W.DestroyWindow(hidden);
        W.SetLastError(error);
        return null;
    }
    domain := cast(*Native_Graphics_Domain) allocate_record(size_of(Native_Graphics_Domain));
    if !domain {
        W.wglDeleteContext(rc);
        W.DestroyWindow(hidden);
        W.SetLastError(W.ERROR_NOT_ENOUGH_MEMORY);
        return null;
    }
    domain.maintenance_window = hidden;
    domain.maintenance_drawable = dc;
    domain.root_context = rc;
    domain.root_context_key = cast(Native_GL_Context_Key) id;
    domain.configuration = format;
    domain.next = domains;
    domains = domain;
    return domain;
}

retire_domain :: (domain: *Native_Graphics_Domain) #no_context {
    if domain.window_leases return;
    if domain.window_context {
        if W.wglGetCurrentContext() == domain.window_context W.wglMakeCurrent(null, null);
        if W.wglDeleteContext(domain.window_context) == .FALSE return;
        domain.window_context = null;
        domain.window_key = cast(Native_GL_Context_Key) 0;
    }
    if domain.resource_leases return;
    if W.wglGetCurrentContext() == domain.root_context W.wglMakeCurrent(null, null);
    if W.wglDeleteContext(domain.root_context) == .FALSE return;
    link := *domains;
    while link.* != domain { current := link.*; link = *current.next; }
    link.* = domain.next;
    W.DestroyWindow(domain.maintenance_window);
    release_record(domain);
}

detach :: (a: *Native_Window_Attachment) #no_context {
    link := *windows;
    while link.* != a { current := link.*; link = *current.next; }
    link.* = a.next;
    // There may be no Input consumer. Retire this window's payloads now;
    // preserve FIFO order and the serial checks for all remaining messages.
    pending := head;
    while pending {
        if pending.value.serial == a.creation_serial && pending.value.dropped_files.data {
            release_dropped_files(pending.value.dropped_files);
            pending.value.dropped_files.data = null;
            pending.value.dropped_files.count = 0;
        }
        pending = pending.next;
    }
    domain := a.graphics_domain;
    if domain {
        if W.wglGetCurrentDC() == a.dc W.wglMakeCurrent(null, null);
        domain.window_leases -= 1;
        retire_domain(domain);
    }
    // CS_OWNDC: the private DC dies with the HWND, not with ReleaseDC.
    release_record(a);
}

#scope_export
prepare_window_gl :: (window: W.HWND, wanted_msaa: s64) -> chosen_msaa: s32, success: bool {
    a := find_window_attachment(window);
    if !a || wanted_msaa < 0 return 0, false;
    if !a.gl_context {
        dc := W.GetDC(window);
        if !dc return 0, false;
        format := W.GetPixelFormat(dc);
        if !format {
            candidate, samples := select_format(dc, a.wanted_msaa);
            if !candidate || !install_format(dc, candidate) return 0, false;
            format = candidate;
            a.chosen_msaa = samples;
        }
        domain := domains;
        while domain && domain.configuration != format domain = domain.next;
        if !domain domain = create_domain(format);
        if !domain return a.chosen_msaa, false;
        if !domain.window_context {
            id := serial();
            if !id { retire_domain(domain); return a.chosen_msaa, false; }
            rc := create_render_context(dc, domain.root_context);
            if !rc {
                error := W.GetLastError();
                retire_domain(domain);
                W.SetLastError(error);
                return a.chosen_msaa, false;
            }
            domain.window_context = rc;
            domain.window_key = cast(Native_GL_Context_Key) id;
        }
        domain.window_leases += 1;
        a.dc = dc;
        a.graphics_domain = domain;
        a.gl_context = domain.window_context;
        a.gl_context_key = domain.window_key;
    }
    return a.chosen_msaa, wanted_msaa <= a.chosen_msaa;
}

bind_window_gl :: (window: W.HWND) -> bool {
    a := find_window_attachment(window);
    return a && bind_pair(a.dc, a.gl_context);
}

swap_window_buffers :: (window: W.HWND) -> bool {
    a := find_window_attachment(window);
    return a && a.dc && W.SwapBuffers(a.dc) != .FALSE;
}

set_swap_interval :: (window: W.HWND, vsync: bool) -> bool {
    a := find_window_attachment(window);
    if !a || !a.dc || a.dc != W.wglGetCurrentDC() || a.gl_context != W.wglGetCurrentContext() return false;
    set := cast(Swap_Interval) extension("wglSwapIntervalEXT");
    if !set return false;
    interval: s32 = ifx vsync then 1 else 0;
    return set(interval) != .FALSE;
}

window_graphics_domain :: (window: W.HWND) -> *Native_Graphics_Domain {
    a := find_window_attachment(window);
    if !a return null;
    return a.graphics_domain;
}
window_graphics_context_key :: (window: W.HWND) -> Native_GL_Context_Key {
    a := find_window_attachment(window);
    if !a return cast(Native_GL_Context_Key) 0;
    return a.gl_context_key;
}
graphics_context_key :: (gl_context: *void) -> Native_GL_Context_Key {
    domain := domains;
    while gl_context && domain {
        if domain.root_context == cast(W.HGLRC) gl_context return domain.root_context_key;
        if domain.window_context == cast(W.HGLRC) gl_context return domain.window_key;
        domain = domain.next;
    }
    return cast(Native_GL_Context_Key) 0;
}
current_graphics_context_key :: () -> Native_GL_Context_Key {
    return graphics_context_key(cast(*void) W.wglGetCurrentContext());
}
graphics_domain_for_context_key :: (context_key: Native_GL_Context_Key) -> *Native_Graphics_Domain {
    if context_key == cast(Native_GL_Context_Key) 0 return null;
    domain := domains;
    while domain {
        if context_key == domain.root_context_key || context_key == domain.window_key return domain;
        domain = domain.next;
    }
    return null;
}
bind_graphics_context_key :: (context_key: Native_GL_Context_Key) -> bool {
    domain := graphics_domain_for_context_key(context_key);
    if !domain return false;
    if domain.root_context_key == context_key return bind_maintenance_gl(domain);
    a := windows;
    while a {
        if a.gl_context_key == context_key return bind_window_gl(a.window);
        a = a.next;
    }
    return false;
}
bind_maintenance_gl :: (domain: *Native_Graphics_Domain) -> bool {
    return domain && bind_pair(domain.maintenance_drawable, domain.root_context);
}
retain_graphics_resource_domain :: (domain: *Native_Graphics_Domain) -> bool {
    if !domain || !domain.root_context return false;
    domain.resource_leases += 1;
    return true;
}
release_graphics_resource_lease :: (domain: *Native_Graphics_Domain) {
    if !domain || domain.resource_leases <= 0 return;
    domain.resource_leases -= 1;
    retire_domain(domain);
}

// Standard shared cursors belong to User32. Keep the requested cursor for
// subsequent WM_SETCURSOR dispatch, including after non-client movement.
set_window_cursor :: (window: W.HWND, shape: Cursor_Shape) -> bool {
    a := find_window_attachment(window);
    if !a return false;
    id: u64 = 32512;
    if shape == {
        case .HAND; id = 32649;
        case .FORBIDDEN; id = 32648;
        case .HORIZONTAL; id = 32644;
        case .VERTICAL; id = 32645;
        case .NW_SE; id = 32642;
        case .NE_SW; id = 32643;
        case .MOVE; id = 32646;
    }
    cursor := W.LoadCursorW(null, cast(*u16) id);
    if !cursor return false;
    a.cursor = cursor;
    W.SetCursor(cursor);
    return true;
}
