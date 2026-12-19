#scope_file

#import "Basic";
Window_Type_Module :: #import "Window_Type";
X11 :: #import "X11";
Native_GL :: #library,system "libGL";
native_gl_finish :: () #foreign Native_GL "glFinish";

#scope_export

Native_GL_Context_Key :: #type,distinct u64;

Native_Shared_Context :: struct {
    configuration: X11.GLXFBConfig;
    context: X11.GLXContext;
    key: Native_GL_Context_Key;
    window_leases: s64;
}

Native_Graphics_Domain :: struct {
    display: *X11.Display;
    screen: s32;
    config: X11.GLXFBConfig;
    root_context: X11.GLXContext;
    root_context_key: Native_GL_Context_Key;
    maintenance_drawable: X11.GLXDrawable;
    maintenance_window: X11.Window;
    maintenance_glx_window: X11.GLXWindow;
    maintenance_colormap: X11.Colormap;
    allocator: Allocator;
    window_leases: s64;
    resource_leases: s64;
    shared_contexts: [..]Native_Shared_Context;
}

Native_Window_Attachment :: struct {
    window: Window_Type_Module.Window_Type;
    creation_serial: u64;
    file_drop: X11.Xdnd_Context;
    colormap: X11.Colormap;
    chosen_msaa: s32;
    configuration: X11.GLXFBConfig;
    glx_window: X11.GLXWindow;
    gl_context: X11.GLXContext;
    gl_context_key: Native_GL_Context_Key;
    graphics_domain: *Native_Graphics_Domain;
}

#scope_module
// The array header retains the process default allocator across Context changes.
window_attachments: [..] Native_Window_Attachment;
graphics_domains: [..]*Native_Graphics_Domain;
next_native_gl_context_key: u64 = 1;

native_allocate_gl_context_key :: () -> key: Native_GL_Context_Key, success: bool {
    if next_native_gl_context_key == U64_MAX
        return cast(Native_GL_Context_Key) 0, false;
    key = cast(Native_GL_Context_Key) next_native_gl_context_key;
    next_native_gl_context_key += 1;
    return key, true;
}

native_managed_destroy_notify :: (
    display: *X11.Display,
    event: *X11.XEvent,
    argument: X11.XPointer,
) -> s32 #c_call {
    if display != X11.x_global_display || event.type != X11.DestroyNotify ||
        event.xdestroywindow.send_event != X11.False return X11.False;

    if argument {
        original := cast(*X11.XEvent) argument;
        return ifx original.xdestroywindow.window == event.xdestroywindow.window &&
            event.xdestroywindow.serial == original.xdestroywindow.serial
            then X11.True else X11.False;
    }
    for window_attachments {
        if it.window == event.xdestroywindow.window &&
            event.xdestroywindow.serial >= it.creation_serial return X11.True;
    }
    return X11.False;
}

native_choose_visual :: (
    display: *X11.Display,
    screen: s32,
    wanted_msaa: s32,
) -> visual: *X11.XVisualInfo, chosen_msaa: s32 {
    if wanted_msaa > 0 {
        requested: [19]s32 = .[
            X11.GLX_RGBA,
            X11.GLX_DOUBLEBUFFER,
            X11.GLX_RED_SIZE, 8,
            X11.GLX_GREEN_SIZE, 8,
            X11.GLX_BLUE_SIZE, 8,
            X11.GLX_ALPHA_SIZE, 8,
            X11.GLX_DEPTH_SIZE, 24,
            X11.GLX_STENCIL_SIZE, 8,
            X11.GLX_SAMPLE_BUFFERS, 1,
            X11.GLX_SAMPLES, wanted_msaa,
            X11.None,
        ];
        visual = X11.glXChooseVisual(display, screen, requested.data);
        if visual {
            samples, readable := native_visual_sample_count(display, visual);
            if readable && samples >= wanted_msaa return visual, samples;
            X11.XFree(cast(*void) visual);
        }
    }

    // GLX's default zero-sample preference gives the server its best ordinary
    // visual; record the actual count in case that is the only available match.
    fallback: [15]s32 = .[
        X11.GLX_RGBA,
        X11.GLX_DOUBLEBUFFER,
        X11.GLX_RED_SIZE, 8,
        X11.GLX_GREEN_SIZE, 8,
        X11.GLX_BLUE_SIZE, 8,
        X11.GLX_ALPHA_SIZE, 8,
        X11.GLX_DEPTH_SIZE, 24,
        X11.GLX_STENCIL_SIZE, 8,
        X11.None,
    ];
    visual = X11.glXChooseVisual(display, screen, fallback.data);
    if !visual return null, 0;

    samples, readable := native_visual_sample_count(display, visual);
    if !readable {
        X11.XFree(cast(*void) visual);
        return null, 0;
    }
    return visual, samples;
}

native_visual_sample_count :: (
    display: *X11.Display,
    visual: *X11.XVisualInfo,
) -> samples: s32, readable: bool {
    sample_buffers: s32;
    if X11.glXGetConfig(display, visual, X11.GLX_SAMPLE_BUFFERS, *sample_buffers) != 0
        return 0, false;
    if sample_buffers == 0 return 0, true;

    if X11.glXGetConfig(display, visual, X11.GLX_SAMPLES, *samples) != 0
        return 0, false;
    return samples, true;
}

native_find_graphics_domain :: (
    display: *X11.Display,
    screen: s32,
) -> *Native_Graphics_Domain {
    for graphics_domains {
        if it.display == display && it.screen == screen return it;
    }
    return null;
}

native_graphics_config_for_window :: (
    display: *X11.Display,
    window: Window_Type_Module.Window_Type,
    screen: s32,
    wanted_samples: s32,
) -> X11.GLXFBConfig {
    attributes: X11.XWindowAttributes;
    if X11.XGetWindowAttributes(display, window, *attributes) == 0 return null;
    visual_id := X11.XVisualIDFromVisual(attributes.visual);

    config_attributes: [19]s32 = .[
        X11.GLX_X_RENDERABLE, X11.True,
        X11.GLX_DRAWABLE_TYPE, X11.GLX_WINDOW_BIT,
        X11.GLX_RENDER_TYPE, X11.GLX_RGBA_BIT,
        X11.GLX_X_VISUAL_TYPE, X11.GLX_TRUE_COLOR,
        X11.GLX_VISUAL_ID, cast(s32) visual_id,
        X11.GLX_RED_SIZE, 8,
        X11.GLX_GREEN_SIZE, 8,
        X11.GLX_BLUE_SIZE, 8,
        X11.GLX_ALPHA_SIZE, 8,
        X11.None,
    ];
    count: s32;
    configs := X11.glXChooseFBConfig(display, screen, config_attributes.data, *count);
    if !configs || count == 0 {
        if configs X11.XFree(cast(*void) configs);
        return null;
    }
    defer X11.XFree(cast(*void) configs);

    for 0..count-1 {
        candidate_visual: s32;
        if X11.glXGetFBConfigAttrib(
            display, configs[it], X11.GLX_VISUAL_ID, *candidate_visual,
        ) != 0 || cast(u64) candidate_visual != visual_id continue;
        sample_buffers: s32;
        samples: s32;
        if X11.glXGetFBConfigAttrib(
            display, configs[it], X11.GLX_SAMPLE_BUFFERS, *sample_buffers,
        ) != 0 continue;
        if sample_buffers != 0 && X11.glXGetFBConfigAttrib(
            display, configs[it], X11.GLX_SAMPLES, *samples,
        ) != 0 continue;
        if samples == wanted_samples return configs[it];
    }
    return null;
}

native_create_graphics_domain :: (
    display: *X11.Display,
    screen: s32,
    config: X11.GLXFBConfig,
) -> *Native_Graphics_Domain {
    create_context := X11.resolve_glx_context_creator();
    if !create_context return null;

    context_attributes: [5]s32 = .[
        X11.GLX_CONTEXT_MAJOR_VERSION_ARB, 3,
        X11.GLX_CONTEXT_MINOR_VERSION_ARB, 3,
        X11.None,
    ];
    root_context := create_context(
        display, config, null, X11.True, context_attributes.data,
    );
    if !root_context return null;
    root_context_key, key_allocated := native_allocate_gl_context_key();
    if !key_allocated {
        X11.glXDestroyContext(display, root_context);
        return null;
    }

    drawable_type: s32;
    if X11.glXGetFBConfigAttrib(display, config, X11.GLX_DRAWABLE_TYPE,
        *drawable_type) != 0 {
        X11.glXDestroyContext(display, root_context);
        return null;
    }
    maintenance: X11.GLXDrawable;
    maintenance_window: X11.Window;
    maintenance_glx_window: X11.GLXWindow;
    maintenance_colormap: X11.Colormap;
    if drawable_type & X11.GLX_PBUFFER_BIT {
        pbuffer_attributes: [5]s32 = .[
            X11.GLX_PBUFFER_WIDTH, 1,
            X11.GLX_PBUFFER_HEIGHT, 1,
            X11.None,
        ];
        maintenance = X11.glXCreatePbuffer(display, config, pbuffer_attributes.data);
    }
    if !maintenance {
        visual_id: s32;
        if X11.glXGetFBConfigAttrib(display, config, X11.GLX_VISUAL_ID,
            *visual_id) != 0 {
            X11.glXDestroyContext(display, root_context);
            return null;
        }
        visual_template: X11.XVisualInfo = .{};
        visual_template.visualid = cast(u64) visual_id;
        visual_template.screen = screen;
        visual_count: s32;
        visuals := X11.XGetVisualInfo(
            display,
            X11.VisualIDMask | X11.VisualScreenMask,
            *visual_template,
            *visual_count,
        );
        if !visuals || visual_count == 0 {
            if visuals X11.XFree(cast(*void) visuals);
            X11.glXDestroyContext(display, root_context);
            return null;
        }
        defer X11.XFree(cast(*void) visuals);
        maintenance_colormap = X11.XCreateColormap(
            display, X11.RootWindow(display, screen), visuals.visual, X11.AllocNone,
        );
        if !maintenance_colormap {
            X11.glXDestroyContext(display, root_context);
            return null;
        }
        window_attributes: X11.XSetWindowAttributes = .{};
        window_attributes.colormap = maintenance_colormap;
        maintenance_window = X11.XCreateWindow(
            display,
            X11.RootWindow(display, screen),
            0, 0, 1, 1, 0,
            visuals.depth,
            X11.InputOutput,
            visuals.visual,
            X11.CWColormap,
            *window_attributes,
        );
        if !maintenance_window {
            X11.XFreeColormap(display, maintenance_colormap);
            X11.glXDestroyContext(display, root_context);
            return null;
        }
        maintenance_glx_window = X11.glXCreateWindow(display, config, maintenance_window);
        if !maintenance_glx_window {
            X11.XDestroyWindow(display, maintenance_window);
            X11.XFreeColormap(display, maintenance_colormap);
            X11.glXDestroyContext(display, root_context);
            return null;
        }
        maintenance = maintenance_glx_window;
    }

    domain := New(Native_Graphics_Domain, initialized = false, allocator = context.default_allocator);
    if !domain {
        if maintenance_glx_window {
            X11.glXDestroyWindow(display, maintenance_glx_window);
            X11.XDestroyWindow(display, maintenance_window);
            X11.XFreeColormap(display, maintenance_colormap);
        } else {
            X11.glXDestroyPbuffer(display, maintenance);
        }
        X11.glXDestroyContext(display, root_context);
        return null;
    }
    domain.* = .{
        display = display,
        screen = screen,
        config = config,
        root_context = root_context,
        root_context_key = root_context_key,
        maintenance_drawable = maintenance,
        maintenance_window = maintenance_window,
        maintenance_glx_window = maintenance_glx_window,
        maintenance_colormap = maintenance_colormap,
        allocator = context.default_allocator,
    };
    domain.shared_contexts.allocator = domain.allocator;
    if !graphics_domains.allocator.proc
        graphics_domains.allocator = context.default_allocator;
    array_add(*graphics_domains, domain);
    return domain;
}

native_same_graphics_config :: (
    display: *X11.Display,
    left: X11.GLXFBConfig,
    right: X11.GLXFBConfig,
) -> bool {
    left_id, right_id: s32;
    return X11.glXGetFBConfigAttrib(
        display, left, X11.GLX_FBCONFIG_ID, *left_id,
    ) == 0 && X11.glXGetFBConfigAttrib(
        display, right, X11.GLX_FBCONFIG_ID, *right_id,
    ) == 0 && left_id == right_id;
}

native_acquire_window_context :: (
    domain: *Native_Graphics_Domain,
    config: X11.GLXFBConfig,
) -> gl_context: X11.GLXContext, context_key: Native_GL_Context_Key,
    acquired: bool {
    if !domain || !config return null, cast(Native_GL_Context_Key) 0, false;
    if native_same_graphics_config(domain.display, domain.config, config)
        return domain.root_context, domain.root_context_key, true;

    for * domain.shared_contexts {
        if !native_same_graphics_config(domain.display, it.configuration, config)
            continue;
        it.window_leases += 1;
        return it.context, it.key, true;
    }

    create_context := X11.resolve_glx_context_creator();
    if !create_context return null, cast(Native_GL_Context_Key) 0, false;
    context_attributes: [5]s32 = .[
        X11.GLX_CONTEXT_MAJOR_VERSION_ARB, 3,
        X11.GLX_CONTEXT_MINOR_VERSION_ARB, 3,
        X11.None,
    ];
    context := create_context(
        domain.display, config, domain.root_context,
        X11.True, context_attributes.data,
    );
    if !context return null, cast(Native_GL_Context_Key) 0, false;
    key, key_allocated := native_allocate_gl_context_key();
    if !key_allocated {
        X11.glXDestroyContext(domain.display, context);
        return null, cast(Native_GL_Context_Key) 0, false;
    }

    shared: Native_Shared_Context;
    shared.configuration = config;
    shared.context = context;
    shared.key = key;
    shared.window_leases = 1;
    array_add(*domain.shared_contexts, shared);
    return context, key, true;
}

native_release_window_context :: (
    domain: *Native_Graphics_Domain,
    context_key: Native_GL_Context_Key,
) {
    if !domain || context_key == cast(Native_GL_Context_Key) 0 ||
        context_key == domain.root_context_key return;
    for index: 0..domain.shared_contexts.count-1 {
        shared := domain.shared_contexts[index];
        if shared.key != context_key continue;
        assert(shared.window_leases > 0,
            "A shared GLX context must have an attachment lease before retirement.");
        domain.shared_contexts[index].window_leases -= 1;
        if domain.shared_contexts[index].window_leases != 0 return;

        current_display, current_context, _, _ := capture_gl_binding();
        if current_display == domain.display && current_context == shared.context {
            native_gl_finish();
            X11.glXMakeContextCurrent(domain.display, 0, 0, null);
        }
        X11.glXDestroyContext(domain.display, shared.context);
        array_ordered_remove_by_index(*domain.shared_contexts, index);
        return;
    }
    log_error("Cannot find the Native owner for a retired GLX context.");
}

native_reserve_window_storage :: () {
    if !window_attachments.allocator.proc
        window_attachments.allocator = context.default_allocator;

    array_reserve(*window_attachments, window_attachments.count + 1);
    array_reserve(*X11.x_global_windows, X11.x_global_windows.count + 1);
}

#scope_export

retire_destroyed_windows_native :: () {
    display := X11.x_global_display;
    if !display || window_attachments.count == 0 return;

    // Complete earlier requests before inspecting the queue, including a
    // caller's immediately preceding XDestroyWindow without its own XSync.
    X11.XSync(display, X11.False);
    event: X11.XEvent;
    while X11.XCheckIfEvent(display, *event, native_managed_destroy_notify, null) != 0 {
        retire_window_native(*event);
    }
}

find_window_attachment :: (
    window: Window_Type_Module.Window_Type,
) -> *Native_Window_Attachment {
    for * window_attachments {
        if it.window == window return it;
    }
    return null;
}

create_window_native :: (
    width: int,
    height: int,
    window_name: string,
    window_x: int,
    window_y: int,
    parent: Window_Type_Module.Window_Type,
    wanted_msaa: s32,
) -> Window_Type_Module.Window_Type {
    // X11 core encodes window size as CARD16 and origin as INT16.
    if width <= 0 || height <= 0 || width > 65535 || height > 65535 {
        log_error("Cannot create an X11 window with size %, %.", width, height);
        return Window_Type_Module.INVALID_WINDOW;
    }
    if window_x < -32768 || window_x > 32767 || window_y < -32768 || window_y > 32767 {
        log_error("Cannot create an X11 window at position %, %.", window_x, window_y);
        return Window_Type_Module.INVALID_WINDOW;
    }
    if wanted_msaa < 0 {
        // zero disables multisampling; a negative sample count is invalid.
        log_error("Cannot create an X11 window with negative MSAA request %.", wanted_msaa);
        return Window_Type_Module.INVALID_WINDOW;
    }

    // Retire completed old lifetimes before Xlib can allocate another XID.
    retire_destroyed_windows_native();
    X11.init_global_display();
    display := X11.x_global_display;
    if !display {
        log_error("Cannot create an X11 window without an open display.");
        return Window_Type_Module.INVALID_WINDOW;
    }
    if !X11.x_global_wm_delete_window {
        log_error("Cannot create an X11 window without the WM_DELETE_WINDOW protocol atom.");
        return Window_Type_Module.INVALID_WINDOW;
    }

    parent_window := parent;
    if parent_window == Window_Type_Module.INVALID_WINDOW
        parent_window = X11.DefaultRootWindow(display);

    parent_attributes: X11.XWindowAttributes;
    if X11.XGetWindowAttributes(display, parent_window, *parent_attributes) == 0 {
        log_error("Cannot create an X11 window under parent %.", parent_window);
        return Window_Type_Module.INVALID_WINDOW;
    }
    screen := X11.XScreenNumberOfScreen(parent_attributes.screen);

    native_reserve_window_storage();

    visual_info, chosen_msaa := native_choose_visual(display, screen, wanted_msaa);
    if !visual_info {
        log_error("Cannot find a GLX visual for the requested X11 window.");
        return Window_Type_Module.INVALID_WINDOW;
    }
    defer X11.XFree(cast(*void) visual_info);

    colormap := X11.XCreateColormap(
        display, parent_window, visual_info.visual, X11.AllocNone,
    );
    if !colormap {
        log_error("Cannot create an X11 colormap for the selected visual.");
        return Window_Type_Module.INVALID_WINDOW;
    }

    attributes: X11.XSetWindowAttributes = .{};
    attributes.colormap = colormap;
    attributes.event_mask = X11.StructureNotifyMask | X11.FocusChangeMask |
        X11.KeyPressMask | X11.KeyReleaseMask | X11.ButtonPressMask |
        X11.ButtonReleaseMask | X11.PointerMotionMask;
    if X11.x_global_input_context {
        filter_mask: s64;
        if !X11.XGetICValues(X11.x_global_input_context, X11.XNFilterEvents.data,
                             *filter_mask, cast(*void) null) attributes.event_mask |= filter_mask;
    }
    attribute_mask: u64 = X11.CWColormap | X11.CWEventMask;

    // Xlib expands event serials to the full creator-connection request count.
    // A queued notification for a prior use of this numeric XID predates the
    // request that creates this attachment, including external destruction.
    creation_serial := X11.XNextRequest(display);
    window := X11.XCreateWindow(
        display,
        parent_window,
        cast(s32) window_x,
        cast(s32) window_y,
        cast(u32) width,
        cast(u32) height,
        0,
        visual_info.depth,
        X11.InputOutput,
        visual_info.visual,
        attribute_mask,
        *attributes,
    );
    if window == X11.None {
        X11.XFreeColormap(display, colormap);
        log_error("XCreateWindow did not return a native window.");
        return Window_Type_Module.INVALID_WINDOW;
    }

    size_hints: X11.XSizeHints = .{};
    size_hints.flags = X11.PPosition | X11.PSize;
    size_hints.x = cast(s32) window_x;
    size_hints.y = cast(s32) window_y;
    size_hints.width = cast(s32) width;
    size_hints.height = cast(s32) height;
    c_window_name := temp_c_string(window_name);
    X11.Xutf8SetWMProperties(
        display,
        window,
        c_window_name,
        c_window_name,
        null,
        0,
        *size_hints,
        null,
        null,
    );

    delete_protocol := X11.x_global_wm_delete_window;
    if X11.XSetWMProtocols(display, window, *delete_protocol, 1) == 0 {
        X11.XDestroyWindow(display, window);
        X11.XFreeColormap(display, colormap);
        log_error("Cannot set WM_DELETE_WINDOW for X11 window %.", window);
        return Window_Type_Module.INVALID_WINDOW;
    }
    if X11.XMapWindow(display, window) == 0 {
        X11.XDestroyWindow(display, window);
        X11.XFreeColormap(display, colormap);
        log_error("Cannot map X11 window %.", window);
        return Window_Type_Module.INVALID_WINDOW;
    }

    attachment: Native_Window_Attachment;
    attachment.window = window;
    attachment.creation_serial = creation_serial;
    attachment.colormap = colormap;
    attachment.chosen_msaa = chosen_msaa;
    array_add(*window_attachments, attachment);
    array_add(*X11.x_global_windows, window);
    return window;
}

prepare_window_gl :: (
    window: Window_Type_Module.Window_Type,
    wanted_msaa: s64,
) -> chosen_msaa: s32, success: bool {
    attachment := find_window_attachment(window);
    if !attachment {
        log_error("Cannot prepare unmanaged window % for OpenGL.", window);
        return 0, false;
    }
    if wanted_msaa < 0 {
        log_error("Cannot prepare window with MSAA request %.", wanted_msaa);
        return attachment.chosen_msaa, false;
    }
    if attachment.gl_context {
        if wanted_msaa > 0 && attachment.chosen_msaa < wanted_msaa {
            log_error("Window % has % samples; it cannot satisfy request %.",
                window, attachment.chosen_msaa, wanted_msaa);
            return attachment.chosen_msaa, false;
        }
        return attachment.chosen_msaa, true;
    }

    display := X11.x_global_display;
    attributes: X11.XWindowAttributes;
    if !display || X11.XGetWindowAttributes(display, window, *attributes) == 0
        return 0, false;
    screen := X11.XScreenNumberOfScreen(attributes.screen);
    config := native_graphics_config_for_window(
        display, window, screen, attachment.chosen_msaa,
    );
    if !config {
        log_error("Cannot find a GLX framebuffer configuration for window %.", window);
        return 0, false;
    }

    domain := native_find_graphics_domain(display, screen);
    if !domain domain = native_create_graphics_domain(display, screen, config);
    if !domain {
        log_error("Cannot create the shared GLX context domain for window %.", window);
        return 0, false;
    }

    gl_context, gl_context_key, acquired :=
        native_acquire_window_context(domain, config);
    if !acquired || !gl_context {
        native_destroy_graphics_domain_if_unused(domain);
        return 0, false;
    }

    // A window created with the GLX FBConfig's visual is itself a GLXDrawable.
    // Use that drawable directly: a second GLXWindow resource would have to
    // be retired *before* an external XDestroyWindow we cannot intercept.
    attachment.gl_context = gl_context;
    attachment.glx_window = window;
    attachment.gl_context_key = gl_context_key;
    attachment.configuration = config;
    attachment.graphics_domain = domain;
    domain.window_leases += 1;
    if wanted_msaa > cast(s64) attachment.chosen_msaa {
        log_error("Window % has % samples; it cannot satisfy request %.",
            window, attachment.chosen_msaa, wanted_msaa);
        return attachment.chosen_msaa, false;
    }
    return attachment.chosen_msaa, true;
}

bind_window_gl :: (window: Window_Type_Module.Window_Type) -> success: bool {
    attachment := find_window_attachment(window);
    if !attachment || !attachment.gl_context {
        log_error("Window % has no prepared OpenGL drawable.", window);
        return false;
    }
    return X11.glXMakeContextCurrent(
        X11.x_global_display,
        attachment.glx_window,
        attachment.glx_window,
        attachment.gl_context,
    ) != 0;
}

window_glx_drawable :: (window: Window_Type_Module.Window_Type) -> drawable: X11.GLXDrawable {
    attachment := find_window_attachment(window);
    if !attachment return 0;
    return attachment.glx_window;
}

window_graphics_domain :: (
    window: Window_Type_Module.Window_Type,
) -> domain: *Native_Graphics_Domain {
    attachment := find_window_attachment(window);
    if !attachment return null;
    return attachment.graphics_domain;
}

window_graphics_context_key :: (
    window: Window_Type_Module.Window_Type,
) -> context_key: Native_GL_Context_Key {
    attachment := find_window_attachment(window);
    if !attachment return cast(Native_GL_Context_Key) 0;
    return attachment.gl_context_key;
}

graphics_domain_for_context_key :: (
    context_key: Native_GL_Context_Key,
) -> domain: *Native_Graphics_Domain {
    if context_key == cast(Native_GL_Context_Key) 0 return null;
    for * graphics_domains {
        domain := it.*;
        if domain.root_context_key == context_key return domain;
        for * domain.shared_contexts {
            if it.key == context_key return domain;
        }
    }
    return null;
}

graphics_context_key :: (
    gl_context: X11.GLXContext,
) -> context_key: Native_GL_Context_Key {
    if !gl_context return cast(Native_GL_Context_Key) 0;
    for * graphics_domains {
        domain := it.*;
        if domain.root_context == gl_context return domain.root_context_key;
        for * domain.shared_contexts {
            if it.context == gl_context return it.key;
        }
    }
    return cast(Native_GL_Context_Key) 0;
}

current_graphics_context_key :: () -> context_key: Native_GL_Context_Key {
    return graphics_context_key(X11.glXGetCurrentContext());
}

bind_graphics_context_key :: (
    context_key: Native_GL_Context_Key,
) -> success: bool {
    if context_key == cast(Native_GL_Context_Key) 0 return false;
    for * graphics_domains {
        domain := it.*;
        if domain.root_context_key == context_key
            return bind_maintenance_gl(domain);
        for * domain.shared_contexts if it.key == context_key {
            for * window_attachments {
                if it.gl_context_key != context_key || !it.glx_window continue;
                return X11.glXMakeContextCurrent(
                    X11.x_global_display,
                    it.glx_window,
                    it.glx_window,
                    it.gl_context,
                ) != 0;
            }
            return false;
        }
    }
    return false;
}

bind_maintenance_gl :: (domain: *Native_Graphics_Domain) -> success: bool {
    if !domain || !domain.root_context || !domain.maintenance_drawable return false;
    return X11.glXMakeContextCurrent(
        domain.display,
        domain.maintenance_drawable,
        domain.maintenance_drawable,
        domain.root_context,
    ) != 0;
}

retain_graphics_resource_domain :: (
    domain: *Native_Graphics_Domain,
) -> bool {
    if !domain || !domain.root_context return false;
    domain.resource_leases += 1;
    return true;
}

release_graphics_resource_lease :: (domain: *Native_Graphics_Domain) {
    if !domain || domain.resource_leases <= 0 return;
    domain.resource_leases -= 1;
    native_destroy_graphics_domain_if_unused(domain);
}

native_destroy_graphics_domain_if_unused :: (domain: *Native_Graphics_Domain) {
    if !domain || domain.window_leases != 0 || domain.resource_leases != 0 return;
    assert(domain.shared_contexts.count == 0,
        "A GLX share domain cannot retire while child-context attachments remain.");

    current_display, current_context, _, _ := capture_gl_binding();
    if current_context == domain.root_context ||
        native_domain_has_current_window_context(domain, current_display, current_context) {
        native_gl_finish();
        X11.glXMakeContextCurrent(domain.display, 0, 0, null);
    }
    if domain.maintenance_glx_window {
        X11.glXDestroyWindow(domain.display, domain.maintenance_glx_window);
        X11.XDestroyWindow(domain.display, domain.maintenance_window);
        X11.XFreeColormap(domain.display, domain.maintenance_colormap);
    } else {
        X11.glXDestroyPbuffer(domain.display, domain.maintenance_drawable);
    }
    X11.glXDestroyContext(domain.display, domain.root_context);
    array_free(domain.shared_contexts);
    for index: 0..graphics_domains.count-1 {
        if graphics_domains[index] != domain continue;
        array_ordered_remove_by_index(*graphics_domains, index);
        break;
    }
    free(domain, domain.allocator);
}

native_domain_has_current_window_context :: (
    domain: *Native_Graphics_Domain,
    display: *X11.Display,
    current_context: X11.GLXContext,
) -> bool {
    if !domain || display != domain.display || !current_context return false;
    for window_attachments {
        if it.graphics_domain == domain && it.gl_context == current_context return true;
    }
    return false;
}

capture_gl_binding :: () -> display: *X11.Display, context: X11.GLXContext,
    draw: X11.GLXDrawable, read: X11.GLXDrawable {
    return X11.glXGetCurrentDisplay(), X11.glXGetCurrentContext(),
        X11.glXGetCurrentDrawable(), X11.glXGetCurrentReadDrawable();
}

restore_gl_binding :: (
    display: *X11.Display,
    gl_context: X11.GLXContext,
    draw: X11.GLXDrawable,
    read: X11.GLXDrawable,
) -> bool {
    if !gl_context {
        unbind_display := ifx display then display else X11.x_global_display;
        if !unbind_display return X11.glXGetCurrentContext() == null;
        return X11.glXMakeContextCurrent(unbind_display, 0, 0, null) != 0;
    }
    return display != null &&
        X11.glXMakeContextCurrent(display, draw, read, gl_context) != 0;
}

set_input_context_focus :: (window: Window_Type_Module.Window_Type) {
    display := X11.x_global_display;
    input_context := X11.x_global_input_context;
    if !display || !input_context || window == Window_Type_Module.INVALID_WINDOW return;

    error := X11.XSetICValues(
        input_context,
        X11.XNFocusWindow.data,
        window,
        cast(*void) null,
    );
    if error {
        log_error("Cannot set the X11 input-context focus window.");
        return;
    }
    X11.XSetICFocus(input_context);
}

unset_input_context_focus :: (window: Window_Type_Module.Window_Type) {
    display := X11.x_global_display;
    input_context := X11.x_global_input_context;
    if !display || !input_context return;

    focus_window: X11.Window;
    error := X11.XGetICValues(
        input_context,
        X11.XNFocusWindow.data,
        *focus_window,
        cast(*void) null,
    );
    if error {
        // if the provider cannot report the focus target, clear it
        // rather than leave a possibly retired XID attached to the XIC.
        X11.XUnsetICFocus(input_context);
        reset_error := X11.XSetICValues(
            input_context,
            X11.XNFocusWindow.data,
            X11.DefaultRootWindow(display),
            cast(*void) null,
        );
        if reset_error
            log_error("Cannot reset the X11 input-context focus window.");
        log_error("Cannot read the X11 input-context focus window.");
        return;
    }
    if focus_window != window return;

    X11.XUnsetICFocus(input_context);
    error = X11.XSetICValues(
        input_context,
        X11.XNFocusWindow.data,
        X11.DefaultRootWindow(display),
        cast(*void) null,
    );
    if error log_error("Cannot reset the X11 input-context focus window.");
}

// Keep the original notification: an XID alone can name a newer attachment
// while a failed-constructor or unrelated old notification is still queued.
retire_window_native :: (event: *X11.XEvent) {
    if !event || event.type != X11.DestroyNotify ||
        event.xdestroywindow.send_event != X11.False return;
    display := event.xdestroywindow.display;
    window := event.xdestroywindow.window;
    if !display || display != X11.x_global_display || window == Window_Type_Module.INVALID_WINDOW
        return;

    for index: 0..window_attachments.count-1 {
        if window_attachments[index].window != window continue;
        if event.xdestroywindow.serial < window_attachments[index].creation_serial return;

        // A raw dispatcher may have consumed one notification already. Drain
        // completed copies of this notification, leaving older and later
        // unrelated lifetimes with the same numeric XID untouched.
        X11.XSync(display, X11.False);
        duplicate: X11.XEvent;
        while X11.XCheckIfEvent(
            display, *duplicate, native_managed_destroy_notify, cast(*void) event,
        ) != 0 {}
        unset_input_context_focus(window);
        attachment := window_attachments[index];
        if attachment.file_drop.stage == .DROP_CONVERTING X11.xdnd_finish(*attachment.file_drop, false);
        if attachment.gl_context {
            current_display, current_context, current_draw, current_read :=
                capture_gl_binding();
            if current_display == display && current_context == attachment.gl_context &&
                (current_draw == attachment.glx_window ||
                 current_read == attachment.glx_window) {
                native_gl_finish();
                X11.glXMakeContextCurrent(display, 0, 0, null);
            }
        }
        native_release_window_context(
            attachment.graphics_domain,
            attachment.gl_context_key,
        );
        if attachment.graphics_domain
            attachment.graphics_domain.window_leases -= 1;
        X11.XFreeColormap(display, window_attachments[index].colormap);
        array_ordered_remove_by_index(*window_attachments, index);
        array_ordered_remove_by_value(*X11.x_global_windows, window);
        native_destroy_graphics_domain_if_unused(attachment.graphics_domain);
        return;
    }
}
