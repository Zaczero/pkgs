// Run on an isolated Xvfb server. The source is a separate X client;
// it only answers selection requests after update_window_events returns.
#import "Basic";
I :: #import "Input";
W :: #import "Window_Creation";
X :: #import "X11";

peer: *X.Display;
source, first, second: X.Window;
uri: X.Atom;
stamp: X.Time;

send_message :: (window: X.Window, kind: X.Atom, flags: s64 = 0, value: s64 = 0) {
    raw: X.XEvent = .{};
    raw.xclient.type = X.ClientMessage;
    raw.xclient.window = window;
    raw.xclient.message_type = kind;
    raw.xclient.format = 32;
    raw.xclient.data.l[0] = cast(s64) source;
    raw.xclient.data.l[1] = flags;
    raw.xclient.data.l[2] = value;
    if kind == X.XdndPosition raw.xclient.data.l[4] = cast(s64) X.XdndActionCopy;
    sent := X.XSendEvent(peer, window, 0, 0, *raw);
    assert(sent != 0);
}

pump :: () -> int {
    X.XSync(peer, 0);
    X.XSync(X.x_global_display, 0);
    I.update_window_events();
    X.XSync(X.x_global_display, 0);
    X.XSync(peer, 0);
    drops := 0;
    for I.events_this_frame if it.type == .DRAG_AND_DROP_FILES drops += 1;
    return drops;
}

receive :: (kind: s32) -> X.XEvent {
    assert(X.XPending(peer) == 1);
    raw: X.XEvent;
    X.XNextEvent(peer, *raw);
    assert(raw.type == kind);
    return raw;
}

transfer :: (payload: string, version: s64, valid: bool) {
    if version == 5 {
        types := X.Atom.[X.XA_ATOM, X.XA_STRING, X.XA_INTEGER, uri];
        X.XChangeProperty(peer, source, X.XdndTypeList, X.XA_ATOM, 32, X.PropModeReplace,
                          cast(*u8) types.data, 4);
        send_message(second, X.XdndEnter, (version << 24) | 1);
    } else send_message(second, X.XdndEnter, version << 24, cast(s64) uri);
    send_message(second, X.XdndPosition);
    send_message(first, X.XdndLeave);
    drops := pump();
    assert(drops == 0);
    status := receive(X.ClientMessage);
    assert(status.xclient.message_type == X.XdndStatus);
    assert(status.xclient.data.l[0] == cast(s64) second && (status.xclient.data.l[1] & 1) != 0);
    assert(status.xclient.data.l[4] == cast(s64) X.XdndActionCopy);
    send_message(second, X.XdndDrop, 0, cast(s64) stamp);
    drops = pump();
    assert(drops == 0);
    request := receive(X.SelectionRequest);
    r := request.xselectionrequest;
    assert(r.time == stamp);
    assert(r.requestor == second && r.selection == X.XdndSelection && r.target == uri && r.property != 0);
    X.XChangeProperty(peer, second, r.property, uri, 8, X.PropModeReplace, payload.data, cast(s32) payload.count);
    reply: X.XEvent = .{};
    reply.xselection.type = X.SelectionNotify;
    reply.xselection.requestor = second;
    reply.xselection.selection = r.selection;
    reply.xselection.target = r.target;
    reply.xselection.time = r.time;
    reply.xselection.property = r.property;
    X.XSendEvent(peer, second, 0, 0, *reply);
    X.XSendEvent(peer, second, 0, 0, *reply); // replay must not duplicate delivery
    drops = pump();
    finished := receive(X.ClientMessage);
    assert(finished.xclient.message_type == X.XdndFinished);
    assert(finished.xclient.data.l[0] == cast(s64) second);
    if version == 5 && valid {
        assert(finished.xclient.data.l[1] == 1 && finished.xclient.data.l[2] == cast(s64) X.XdndActionCopy);
    } else assert(finished.xclient.data.l[1] == 0 && finished.xclient.data.l[2] == 0);
    if !valid { assert(drops == 0); return; }
    assert(drops == 1);
    saved: string;
    for I.events_this_frame {
        if it.type != .DRAG_AND_DROP_FILES continue;
        assert(it.window == second && it.files.count == 2);
        assert(it.files[0] == "/tmp/茶 box" && it.files[1] == "/tmp/é+%#");
        saved = copy_string(it.files[1]);
    }
    drops = pump();
    assert(drops == 0 && saved == "/tmp/é+%#");
    free(saved);
}

main :: () {
    first = W.create_window(100, 100, "first");
    second = W.create_window(100, 100, "second");
    assert(first != 0 && second != 0 && first != second);
    defer W.destroy_window(first);
    defer W.destroy_window(second);
    types := string.["text/uri-list"];
    X.enable_drag_and_drop(first, types);
    X.enable_drag_and_drop(second, types);
    X.XSync(X.x_global_display, 0);
    peer = X.XOpenDisplay(null);
    assert(peer != null);
    defer X.XCloseDisplay(peer);
    source = X.XCreateSimpleWindow(peer, X.XDefaultRootWindow(peer), 0, 0, 1, 1, 0, 0, 0);
    uri = X.XInternAtom(peer, "text/uri-list", 0);
    X.XSetSelectionOwner(peer, X.XdndSelection, source, X.CurrentTime);
    X.XSelectInput(peer, source, X.PropertyChangeMask);
    X.XChangeProperty(peer, source, X.XdndTypeList, X.XA_ATOM, 32, X.PropModeReplace, cast(*u8) *uri, 1);
    X.XSync(peer, 0);
    change := receive(X.PropertyNotify);
    stamp = change.xproperty.time;
    X.XSelectInput(peer, source, 0);
    send_message(second, X.XdndEnter, 5 << 24, cast(s64) uri);
    send_message(second, X.XdndLeave);
    send_message(second, X.XdndDrop, 0, cast(s64) stamp);
    drops := pump();
    assert(drops == 0 && X.XPending(peer) == 0);
    files := "# list\r\nfile:///tmp/%E8%8C%B6%20box\r\nfile://localhost/tmp/%c3%a9+%25%23\n";
    transfer(files, 5, true);
    transfer("file:///tmp/good\nhttps://example.org/a", 5, false);
    transfer("file://example.org/tmp/b", 5, false);
    transfer("file:/tmp/%00", 5, false);
    transfer("file:/tmp/%z1", 5, false);
    transfer(files, 3, true);
}
