// GUI session only. A private NSPasteboard supplies the sender; no general
// clipboard access, global events, or direct calls to the event producer.
#import "Basic";
#import "Objective_C";
A :: #import "Objective_C/AppKit";
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
I :: #import "Input";

board: id;
source_board :: (self: id, command: Selector) -> id #c_call { return board; }
source_mask :: (self: id, command: Selector) -> u64 #c_call { return A.NSDragOperationCopy; }
set_item :: (obj: id, cmd: Selector, text: *A.NSString, kind: A.NSPasteboardType) -> BOOL #foreign objc "objc_msgSend";
make_list :: (obj: id, cmd: Selector, objects: *id, count: u64) -> id #foreign objc "objc_msgSend";
check :: (obj: id, cmd: Selector, arg: id) -> BOOL #foreign objc "objc_msgSend";
enter :: (obj: id, cmd: Selector, sender: id) -> u64 #foreign objc "objc_msgSend";

send_pair :: (view: *A.NSView, sender: id, second: string, accepted: bool) {
    pool := N.cocoa_pool();
    defer N.cocoa_action(pool, "drain");
    board = N.cocoa_object(objc_getClass("NSPasteboard"), "pasteboardWithUniqueName");
    assert(board != null);
    defer { N.cocoa_action(board, "releaseGlobally"); board = null; }
    items: [2] id;
    for i: 0..1 {
        item := N.cocoa_object(objc_getClass("NSPasteboardItem"), "new");
        items[i] = N.cocoa_object(item, "autorelease");
        url := ifx i == 0 then "file:///tmp/a%20space" else second;
        ok := set_item(item, selector("setString:forType:"), A.NSString.getTempString(url), A.NSPasteboardTypeFileURL);
        assert(ok == YES);
    }
    objects := make_list(objc_getClass("NSArray"), selector("arrayWithObjects:count:"), items.data, 2);
    wrote := check(board, selector("writeObjects:"), objects);
    assert(wrote == YES);
    op := enter(view, selector("draggingEntered:"), sender);
    prepared := check(view, selector("prepareForDragOperation:"), sender);
    performed := check(view, selector("performDragOperation:"), sender);
    if accepted assert(op == A.NSDragOperationCopy && prepared == YES && performed == YES);
    else assert(op == 0 && prepared == NO && performed == NO);
}

main :: () {
    pool := N.cocoa_pool();
    defer N.cocoa_action(pool, "drain");
    first := W.create_window(240, 150, "First", 100, 100);
    target := W.create_window(240, 150, "File destination", 380, 100);
    assert(first != null && target != null && first != target);
    types := A.NSArray(A.NSPasteboardType).arrayWithObject(A.NSPasteboardTypeFileURL);
    A.NSView.registerForDraggedTypes(A.NSWindow.contentView(first), types);
    A.NSView.registerForDraggedTypes(target, types);
    view := A.NSWindow.contentView(target);
    registered := N.cocoa_object(view, "registeredDraggedTypes");
    contains := check(registered, selector("containsObject:"), A.NSPasteboardTypeFileURL);
    assert(contains == YES);
    cls := objc_allocateClassPair(objc_getClass("NSObject"), "FileDropTestSource", 0);
    assert(cls != null);
    added := class_addMethod(cls, selector("draggingPasteboard"), cast(*void) source_board, "@@:");
    mask_added := objc_add_instance_method(cls, source_mask, "draggingSourceOperationMask");
    assert(added == YES && mask_added);
    objc_registerClassPair(cls);
    sender := N.cocoa_object(cls, "new");
    defer objc_release(sender);
    send_pair(view, sender, "https://example.invalid/path", false);
    send_pair(view, sender, "file://remote.invalid/path", false);
    send_pair(view, sender, "file:///tmp/x%00tail", false);
    valid := "file:///tmp/%F0%9F%8C%8F";
    send_pair(view, sender, valid, true);
    I.update_window_events();
    seen := 0;
    saved: string;
    for I.events_this_frame {
        if it.type != .DRAG_AND_DROP_FILES continue;
        seen += 1;
        assert(it.window == target && it.files.count == 2);
        assert(it.files[0] == "/tmp/a space" && it.files[1] == "/tmp/🌏");
        saved = copy_string(it.files[1]);
    }
    assert(seen == 1);
    defer free(saved);
    I.update_window_events();
    assert(saved == "/tmp/🌏");
    for I.events_this_frame assert(it.type != .DRAG_AND_DROP_FILES);
    send_pair(view, sender, valid, true);
    closed := W.destroy_window(target);
    assert(closed);
    pending := N.take_file_drop();
    assert(pending == null);
    closed = W.destroy_window(first);
    assert(closed);
    print("AppKit file drops passed\n");
}
