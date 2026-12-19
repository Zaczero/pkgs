#import "Basic";

#scope_export

// CLIPBOARD is the explicit copy/paste selection; PRIMARY is the current selection.
Selection :: enum { CLIPBOARD; PRIMARY; }

#if OS == .WINDOWS || OS == .MACOS {
    // Native stores retain an eager copy after process exit. There is no
    // PRIMARY selection, service thread or application ownership to release.
    // Empty explicitly clears the system clipboard, shutdown leaves it intact.
    // UTF-8 reads are caller-owned; max_bytes limits the decoded result.
    // timeout_ms bounds retries and rejects late results, not blocking SDK
    // calls (including deferred rendering or a pasteboard permission prompt).
    os_clipboard_get_text :: (selection_kind := Selection.CLIPBOARD, max_bytes: s64 = 64*1024*1024,
                              timeout_ms: s32 = 5000) -> string {
        if selection_kind != .CLIPBOARD || max_bytes <= 0 || timeout_ms <= 0 return "";
        deadline := get_time() + cast(float64) timeout_ms / 1000.0;
        text := read_text(max_bytes, deadline);
        if get_time() < deadline return text;
        free(text);
        return "";
    }

    os_clipboard_empty :: (selection_kind := Selection.CLIPBOARD) {
        if selection_kind == .CLIPBOARD clear_clipboard();
    }

    os_clipboard_shutdown :: () {}

    #if OS == .WINDOWS {
        #load "windows.jai";
    } else {
        #load "darwin.jai";
    }
} else {
#assert OS == .LINUX, "Clipboard requires X11, Windows or macOS.";

// Returns caller-owned UTF-8 bytes, or empty on failure. max_bytes limits the
// decoded payload across *all* INCR chunks. timeout_ms bounds the whole request.
os_clipboard_get_text :: (selection_kind := Selection.CLIPBOARD, max_bytes: s64 = 64*1024*1024,
                          timeout_ms: s32 = 5000) -> string {
    if max_bytes < 0 || timeout_ms < 0 || !init_xlib_threads() return "";
    deadline := monotonic_milliseconds() + timeout_ms;
    pthread_once(*xlib_once, initialize_xlib);
    display := XOpenDisplay(null);
    if !display return "";
    defer XCloseDisplay(display);
    selection := ifx selection_kind == .PRIMARY then XA_PRIMARY else XInternAtom(display, "CLIPBOARD", False);
    if XGetSelectionOwner(display, selection) == None return "";
    window := XCreateSimpleWindow(display, XDefaultRootWindow(display), 0, 0, 1, 1, 0, 0, 0);
    defer XDestroyWindow(display, window);
    XSelectInput(display, window, PropertyChangeMask);
    property := XInternAtom(display, "_JAI_CLIPBOARD_TEXT", False);
    utf8 := XInternAtom(display, "UTF8_STRING", False);
    incremental := XInternAtom(display, "INCR", False);
    XConvertSelection(display, selection, utf8, property, window, CurrentTime);
    XFlush(display);
    builder: String_Builder;
    defer free_buffers(*builder);
    received: s64;
    receiving_chunks := false;
    while true {
        event: XEvent;
        remaining_ms := deadline - monotonic_milliseconds();
        if remaining_ms <= 0 || !wait_event(display, *event, cast(s32) remaining_ms) return "";
        if !receiving_chunks {
            if event.type != SelectionNotify || event.xselection.requestor != window ||
               event.xselection.selection != selection || event.xselection.target != utf8 continue;
            if event.xselection.property != None && event.xselection.property != property continue;
            if event.xselection.property == None {
                if utf8 == XA_STRING return "";
                utf8 = XA_STRING;
                XConvertSelection(display, selection, utf8, property, window, CurrentTime);
                XFlush(display);
                continue;
            }
        } else {
            if event.type != PropertyNotify || event.xproperty.atom != property ||
               event.xproperty.state != PropertyNewValue continue;
        }
        offset: s64 = 0;
        while true {
            actual_type: Atom;
            format: s32;
            count, remaining: u64;
            data: *u8;
            status := XGetWindowProperty(display, window, property, offset, 16384,
                                        False, AnyPropertyType, *actual_type, *format,
                                        *count, *remaining, *data);
            if status != Success return "";
            defer if data XFree(data);
            if actual_type == incremental {
                if receiving_chunks || format != 32 || count != 1 return "";
                receiving_chunks = true;
                break;
            }
            if format != 8 || (actual_type != utf8 && actual_type != XA_STRING) return "";
            if count == 0 && receiving_chunks return builder_to_string(*builder);
            if count > cast(u64) (max_bytes - received) return "";
            received += cast(s64) count;
            if actual_type == XA_STRING {
                // ICCCM STRING is Latin-1, not UTF-8.
                for byte: string.{cast(s64) count, data} {
                    if byte < 128 append(*builder, byte);
                    else {
                        if received == max_bytes return "";
                        received += 1;
                        append(*builder, cast(u8) (0xc0 | (byte >> 6)));
                        append(*builder, cast(u8) (0x80 | (byte & 0x3f)));
                    }
                }
            } else {
                append(*builder, string.{cast(s64) count, data});
            }
            if builder.failed return "";
            if remaining == 0 {
                if !receiving_chunks return builder_to_string(*builder);
                break;
            }
            offset += cast(s64) ((count + 3) / 4);
        }
        XDeleteProperty(display, window, property);
        XFlush(display);
    }
}

}

// Windows CF_UNICODETEXT cannot represent embedded NUL. Supply CRLF for
// Windows line breaks; the module preserves the caller's exact line endings.
os_clipboard_set_text :: (text: string, selection_kind := Selection.CLIPBOARD) -> bool {
    return set_selection(text, false, selection_kind);
}

// Packed top-down RGB8. Publish a BMP on X11, its DIB on Windows and
// an NSImage on the general pasteboard on macOS.
os_clipboard_set_bitmap :: (width: s32, height: s32, rgb: *u8) {
    if width <= 0 || height <= 0 || !rgb return;
    stride := (cast(s64) width * 3 + 3) & ~3;
    if stride > (cast(s64) U32_MAX - 54) / cast(s64) height return;
    count := stride * height + 54;
    bitmap: string;
    bitmap.count = count;
    bitmap.data = cast(*u8) alloc(count);
    if !bitmap.data return;
    defer free(bitmap);
    memset(bitmap.data, 0, count);
    bitmap.data[0] = #char "B";
    bitmap.data[1] = #char "M";
    write_u32(bitmap.data + 2, xx count);
    write_u32(bitmap.data + 10, 54);
    write_u32(bitmap.data + 14, 40);
    write_u32(bitmap.data + 18, xx width);
    write_u32(bitmap.data + 22, xx height);
    bitmap.data[26] = 1;
    bitmap.data[28] = 24;
    write_u32(bitmap.data + 34, xx (count - 54));
    for y: 0..height - 1 {
        source := rgb + cast(s64) y * width * 3;
        destination := bitmap.data + 54 + (height - 1 - y) * stride;
        for x: 0..cast(s64) width - 1 {
            destination[x * 3] = source[x * 3 + 2];
            destination[x * 3 + 1] = source[x * 3 + 1];
            destination[x * 3 + 2] = source[x * 3];
        }
    }
    set_selection(bitmap, true, .CLIPBOARD);
}

#if OS == .LINUX {
// Emptying releases ownership rather than claiming an empty string.
os_clipboard_empty :: (selection_kind := Selection.CLIPBOARD) {
    pthread_mutex_lock(*owner_mutex);
    defer pthread_mutex_unlock(*owner_mutex);
    if !owner_display return;
    atom := ifx selection_kind == .PRIMARY then XA_PRIMARY else clipboard;
    if XGetSelectionOwner(owner_display, atom) == owner_window {
        XSetSelectionOwner(owner_display, atom, None, CurrentTime);
        XFlush(owner_display);
    }
    slot := *payloads[cast(int) selection_kind];
    free(slot.text, slot.allocator);
    slot.* = .{};
}

// Release both selections, stop and join the private service, and close its
// display. A subsequent set starts a fresh service.
os_clipboard_shutdown :: () {
    pthread_mutex_lock(*lifecycle_mutex);
    defer pthread_mutex_unlock(*lifecycle_mutex);
    if !owner_display return;
    pthread_mutex_lock(*owner_mutex);
    stopping = true;
    wake: XEvent;
    wake.xclient.type = ClientMessage;
    wake.xclient.window = owner_window;
    wake.xclient.format = 32;
    XSendEvent(owner_display, owner_window, False, 0, *wake);
    XFlush(owner_display);
    pthread_mutex_unlock(*owner_mutex);
    thread_deinit(*owner_thread);
    pthread_mutex_lock(*owner_mutex);
    defer pthread_mutex_unlock(*owner_mutex);
    XCloseDisplay(owner_display);
    owner_display = null;
    owner_window = None;
    for * payloads { free(it.text, it.allocator); it.* = .{}; }
    stopping = false;
}

}

#scope_file

write_u32 :: (destination: *u8, value: u32) {
    for index: 0..3 destination[index] = cast, trunc(u8) (value >> (index * 8));
}

#if OS == .LINUX {
#import "X11";
#import "POSIX";
#import "Thread";

set_selection :: (text: string, bitmap: bool, selection_kind: Selection) -> bool {
    if !init_xlib_threads() return false;
    pthread_mutex_lock(*lifecycle_mutex);
    defer pthread_mutex_unlock(*lifecycle_mutex);
    pthread_mutex_lock(*owner_mutex);
    defer pthread_mutex_unlock(*owner_mutex);
    if !owner_display {
        // A private Xlib connection and selection-service thread
        // keep standalone callers independent of an application event pump.
        pthread_once(*xlib_once, initialize_xlib);
        owner_display = XOpenDisplay(null);
        if !owner_display return false;
        owner_window = XCreateSimpleWindow(owner_display, XDefaultRootWindow(owner_display),
                                          0, 0, 1, 1, 0, 0, 0);
        clipboard = XInternAtom(owner_display, "CLIPBOARD", False);
        target_utf8 = XInternAtom(owner_display, "UTF8_STRING", False);
        target_targets = XInternAtom(owner_display, "TARGETS", False);
        target_incr = XInternAtom(owner_display, "INCR", False);
        target_bitmap = XInternAtom(owner_display, "image/bmp", False);
        {
            push_allocator(context.default_allocator);
            initialized := thread_init(*owner_thread, serve_selection);
            if initialized {
                owner_thread.starting_context.allocator = context.default_allocator;
            }
            if !initialized || !thread_start(*owner_thread) {
                XDestroyWindow(owner_display, owner_window);
                XCloseDisplay(owner_display);
                owner_display = null;
                thread_deinit(*owner_thread);
                return false;
            }
        }
    }
    slot := *payloads[cast(int) selection_kind];
    replacement := copy_string(text, context.default_allocator);
    if text.count && !replacement.data return false;
    atom := ifx selection_kind == .PRIMARY then XA_PRIMARY else clipboard;
    XSetSelectionOwner(owner_display, atom, owner_window, CurrentTime);
    if XGetSelectionOwner(owner_display, atom) != owner_window {
        free(replacement, context.default_allocator);
        return false;
    }
    free(slot.text, slot.allocator);
    slot.text = replacement;
    slot.allocator = context.default_allocator;
    slot.target = ifx bitmap then target_bitmap else target_utf8;
    return true;
}

Payload :: struct { text: string; allocator: Allocator; target: Atom; }
payloads: [2]Payload;
owner_mutex, lifecycle_mutex: pthread_mutex_t;
stopping: bool;
owner_display: *Display;
owner_window: Window;
owner_thread: Thread;
clipboard, target_utf8, target_targets, target_incr, target_bitmap: Atom;
xlib_once: pthread_once_t;
previous_error_handler: #type (display: *Display, error: *XErrorEvent) -> s32 #c_call;

initialize_xlib :: () #c_call {
    previous_error_handler = XSetErrorHandler(selection_error);
}

selection_error :: (display: *Display, error: *XErrorEvent) -> s32 #c_call {
    // A requestor can disappear between its request and our response.
    if display == owner_display && error.error_code == BadWindow return 0;
    return previous_error_handler(display, error);
}

Selection_Transfer :: struct {
    requestor: Window;
    property: Atom;
    target: Atom;
    text: string;
    offset: s64;
    deadline: s64;
}

monotonic_milliseconds :: () -> s64 {
    now: timespec;
    clock_gettime(.CLOCK_MONOTONIC, *now);
    return now.tv_sec * 1000 + now.tv_nsec / 1_000_000;
}

// An unresponsive selection owner is treated as unavailable after
// five seconds without progress. Each arriving event renews the wait.
wait_event :: (display: *Display, event: *XEvent, milliseconds: s32 = 5000) -> bool {
    while XPending(display) == 0 {
        descriptor: pollfd;
        descriptor.fd = XConnectionNumber(display);
        descriptor.events = POLLIN;
        result := poll(*descriptor, 1, milliseconds);
        if result < 0 && errno() == EINTR continue;
        if result <= 0 || descriptor.revents & (POLLERR | POLLHUP | POLLNVAL) return false;
    }
    XNextEvent(display, event);
    return true;
}

serve_selection :: (thread: *Thread) -> s64 {
    display := owner_display;
    transfers: [..] Selection_Transfer;
    defer { for transfers free(it.text); array_free(transfers); }
    maximum := (XMaxRequestSize(display) - 6) * 4;
    while true {
        event: XEvent;
        if transfers.count {
            now := monotonic_milliseconds();
            index := transfers.count - 1;
            delay: s64 = 5000;
            while index >= 0 {
                remaining := transfers[index].deadline - now;
                if remaining <= 0 {
                    free(transfers[index].text);
                    array_ordered_remove_by_index(*transfers, index);
                } else {
                    delay = min(delay, remaining);
                }
                index -= 1;
            }
            if !wait_event(display, *event, xx delay) continue;
        } else {
            XNextEvent(display, *event);
        }
        pthread_mutex_lock(*owner_mutex);
        stop := stopping;
        pthread_mutex_unlock(*owner_mutex);
        if stop break;
        if event.type == PropertyNotify && event.xproperty.state == PropertyDelete {
            for * transfer, index: transfers {
                if transfer.requestor != event.xproperty.window ||
                   transfer.property != event.xproperty.atom continue;
                count := min(maximum, transfer.text.count - transfer.offset);
                XChangeProperty(display, transfer.requestor, transfer.property, transfer.target,
                                8, PropModeReplace, transfer.text.data + transfer.offset, xx count);
                XFlush(display);
                transfer.offset += count;
                transfer.deadline = monotonic_milliseconds() + 5000;
                if count == 0 {
                    free(transfer.text);
                    array_ordered_remove_by_index(*transfers, index);
                }
                break;
            }
            continue;
        }
        if event.type == DestroyNotify {
            index := transfers.count - 1;
            while index >= 0 {
                if transfers[index].requestor == event.xdestroywindow.window {
                    free(transfers[index].text);
                    array_ordered_remove_by_index(*transfers, index);
                }
                index -= 1;
            }
            continue;
        }
        if event.type != SelectionRequest continue;
        request := event.xselectionrequest;
        property := request.property;
        if property == None property = request.target;
        reply: XEvent;
        reply.xselection.type = SelectionNotify;
        reply.xselection.display = display;
        reply.xselection.requestor = request.requestor;
        reply.xselection.selection = request.selection;
        reply.xselection.target = request.target;
        reply.xselection.time = request.time;
        reply.xselection.property = None;
        pthread_mutex_lock(*owner_mutex);
        selection_index := ifx request.selection == XA_PRIMARY then 1 else 0;
        slot := *payloads[selection_index];
        available_target := slot.target;
        text: string;
        if request.target == available_target {
            text = copy_string(slot.text);
            if slot.text.count && !text.data available_target = None;
        }
        pthread_mutex_unlock(*owner_mutex);
        defer free(text);
        if available_target != None && request.target == target_targets {
            targets := Atom.[target_targets, available_target];
            XChangeProperty(display, request.requestor, property, XA_ATOM, 32,
                            PropModeReplace, cast(*u8) targets.data, xx targets.count);
            reply.xselection.property = property;
        } else if available_target != None && request.target == available_target {
            if text.count <= maximum {
                XChangeProperty(display, request.requestor, property, request.target,
                                8, PropModeReplace, text.data, xx text.count);
                reply.xselection.property = property;
            } else {
                XSelectInput(display, request.requestor, PropertyChangeMask | StructureNotifyMask);
                length := cast(u64) text.count;
                XChangeProperty(display, request.requestor, property, target_incr,
                                32, PropModeReplace, cast(*u8) *length, 1);
                reply.xselection.property = property;
                transfer: Selection_Transfer;
                transfer.requestor = request.requestor;
                transfer.property = property;
                transfer.target = request.target;
                transfer.text = text;
                transfer.deadline = monotonic_milliseconds() + 5000;
                array_add(*transfers, transfer);
                text = "";
            }
        }
        XSendEvent(display, request.requestor, False, 0, *reply);
        XFlush(display);
    }
    return 0;
}
}
