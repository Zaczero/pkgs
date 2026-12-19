// Borrowed AppKit objects. Use on the main thread with an autorelease pool.
// Window_Creation owns the window and content view until retirement; neither
// the view nor the window is usable after destruction.
#import "Objective_C/Foundation";

NSPasteboardType :: *NSString;
NSPasteboardTypeFileURL: NSPasteboardType #elsewhere appkit;
NSDragOperation :: u64;
NSDragOperationCopy :: cast(NSDragOperation) 1;

NSDraggingInfo :: struct {
    draggingSourceOperationMask :: (self: *NSDraggingInfo) -> NSDragOperation #no_context {
        return get_unsigned(self, sel_registerName("draggingSourceOperationMask"));
    }
    draggingPasteboard :: (self: *NSDraggingInfo) -> *NSPasteboard #no_context {
        return get_board(self, sel_registerName("draggingPasteboard"));
    }
}

NSPasteboard :: struct {
    pasteboardItems :: (self: *NSPasteboard) -> *NSArray(*NSPasteboardItem) #no_context {
        return get_items(self, sel_registerName("pasteboardItems"));
    }
}

NSPasteboardItem :: struct {
    stringForType :: (self: *NSPasteboardItem, kind: NSPasteboardType) -> *NSString #no_context {
        return get_representation(self, sel_registerName("stringForType:"), kind);
    }
}

CALayer :: struct {}
NSView :: struct {
    layer :: (self: *NSView) -> *CALayer #no_context {
        return get_layer(self, sel_registerName("layer"));
    }
    wantsLayer :: (self: *NSView) -> BOOL #no_context {
        return get_bool(self, sel_registerName("wantsLayer"));
    }
    convertSizeToBacking :: (self: *NSView, points: CGSize) -> CGSize #no_context {
        return backing_size(self, sel_registerName("convertSizeToBacking:"), points);
    }
    window :: (self: *NSView) -> *NSWindow #no_context {
        return get_window(self, sel_registerName("window"));
    }
    registerForDraggedTypes :: (self: *NSView, types: *NSArray(NSPasteboardType)) {
        register_types(self, sel_registerName("registerForDraggedTypes:"), types);
    }
    // Window_Creation returns an NSWindow. Route registration to its content
    // view, the drag destination, never reinterpret a window as a view.
    registerForDraggedTypes :: (owner: *NSWindow, types: *NSArray(NSPasteboardType)) {
        NSView.registerForDraggedTypes(NSWindow.contentView(owner), types);
    }
}
NSWindow :: struct {
    contentView :: (self: *NSWindow) -> *NSView #no_context {
        return get_view(self, sel_registerName("contentView"));
    }
    backingScaleFactor :: (self: *NSWindow) -> float64 {
        return get_delta(self, sel_registerName("backingScaleFactor"));
    }
}

// Read after application initialization; this is AppKit's actual singleton.
NSApp: *NSApplication #elsewhere appkit;
NSEventMask :: u64;
NSEventMaskAny :: cast(NSEventMask) 0xffffffffffffffff;
NSApplication :: struct {
    sharedApplication :: () -> *NSApplication {
        return get_app(objc_getClass("NSApplication"), sel_registerName("sharedApplication"));
    }

    // Pass NSDate.distantFuture() and NO to wait without stealing Input's event.
    // A nil deadline polls. The result is nil if no matching event arrived.
    nextEventMatchingMask :: (self: *NSApplication, mask: NSEventMask, untilDate: *NSDate,
                              inMode: *NSString, dequeue: BOOL) -> *NSEvent {
        return next_event(self, sel_registerName("nextEventMatchingMask:untilDate:inMode:dequeue:"),
                          mask, untilDate, inMode, dequeue);
    }
}

// Only query properties valid for the event kind (e.g. keyCode on key events).
NSEvent :: struct {
    type :: (self: *NSEvent) -> u64 {
        return get_unsigned(self, sel_registerName("type"));
    }
    modifierFlags :: (self: *NSEvent) -> u64 {
        return get_unsigned(self, sel_registerName("modifierFlags"));
    }
    keyCode :: (self: *NSEvent) -> u16 {
        return get_key_code(self, sel_registerName("keyCode"));
    }
    isARepeat :: (self: *NSEvent) -> BOOL {
        return get_bool(self, sel_registerName("isARepeat"));
    }
    hasPreciseScrollingDeltas :: (self: *NSEvent) -> BOOL {
        return get_bool(self, sel_registerName("hasPreciseScrollingDeltas"));
    }
    characters :: (self: *NSEvent) -> *NSString {
        return get_characters(self, sel_registerName("characters"));
    }
    charactersIgnoringModifiers :: (self: *NSEvent) -> *NSString {
        return get_characters(self, sel_registerName("charactersIgnoringModifiers"));
    }
    buttonNumber :: (self: *NSEvent) -> s64 {
        return get_signed(self, sel_registerName("buttonNumber"));
    }
    deltaX :: (self: *NSEvent) -> float64 {
        return get_delta(self, sel_registerName("deltaX"));
    }
    deltaY :: (self: *NSEvent) -> float64 {
        return get_delta(self, sel_registerName("deltaY"));
    }
    deltaZ :: (self: *NSEvent) -> float64 {
        return get_delta(self, sel_registerName("deltaZ"));
    }
    scrollingDeltaX :: (self: *NSEvent) -> float64 {
        return get_delta(self, sel_registerName("scrollingDeltaX"));
    }
    scrollingDeltaY :: (self: *NSEvent) -> float64 {
        return get_delta(self, sel_registerName("scrollingDeltaY"));
    }
}

#scope_file;
#import "Objective_C";
appkit :: #library,system,link_always "AppKit.framework";

get_unsigned :: (receiver: id, command: Selector) -> u64 #foreign objc "objc_msgSend";
get_signed :: (receiver: id, command: Selector) -> s64 #foreign objc "objc_msgSend";
get_key_code :: (receiver: id, command: Selector) -> u16 #foreign objc "objc_msgSend";
get_bool :: (receiver: id, command: Selector) -> BOOL #foreign objc "objc_msgSend";
get_characters :: (receiver: id, command: Selector) -> *NSString #foreign objc "objc_msgSend";
get_delta :: (receiver: id, command: Selector) -> float64 #foreign objc "objc_msgSend";
get_layer :: (receiver: id, command: Selector) -> *CALayer #foreign objc "objc_msgSend";
get_view :: (receiver: id, command: Selector) -> *NSView #foreign objc "objc_msgSend";
get_app :: (receiver: id, command: Selector) -> *NSApplication #foreign objc "objc_msgSend";
next_event :: (receiver: id, command: Selector, mask: NSEventMask, deadline: *NSDate,
               mode: *NSString, dequeue: BOOL) -> *NSEvent #foreign objc "objc_msgSend";
backing_size :: (receiver: id, command: Selector, points: CGSize) -> CGSize #foreign objc "objc_msgSend";
get_window :: (receiver: id, command: Selector) -> *NSWindow #foreign objc "objc_msgSend";
get_board :: (receiver: id, command: Selector) -> *NSPasteboard #foreign objc "objc_msgSend";
get_items :: (receiver: id, command: Selector) -> *NSArray(*NSPasteboardItem) #foreign objc "objc_msgSend";
get_representation :: (receiver: id, command: Selector, kind: NSPasteboardType) -> *NSString #foreign objc "objc_msgSend";
register_types :: (receiver: id, command: Selector, types: *NSArray(NSPasteboardType)) #foreign objc "objc_msgSend";
