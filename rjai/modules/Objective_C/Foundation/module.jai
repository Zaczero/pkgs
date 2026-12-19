// Foundation objects returned here are borrowed. Keep the receiver and
// surrounding autorelease pool alive, or copy data before draining the pool.
CGSize :: struct { width, height: float64; }
NSRange :: struct { location, length: NSUInteger; }

// Create with objc_new(NSAutoreleasePool); defer NSAutoreleasePool.drain(pool).
// Drain once, innermost first, on the creating thread. Do not release as well.
NSAutoreleasePool :: struct {
    drain :: (self: *NSAutoreleasePool) {
        send_void(self, sel_registerName("drain"));
    }
}

NSDefaultRunLoopMode: *NSString #elsewhere foundation;
NSDate :: struct {
    distantFuture :: () -> *NSDate {
        return get_date(objc_getClass("NSDate"), sel_registerName("distantFuture"));
    }
}

NSError :: struct {
    localizedDescription :: (self: *NSError) -> *NSString {
        return send_string(self, sel_registerName("localizedDescription"));
    }
}

NSStringEncoding :: u64;
NSUTF8StringEncoding :: cast(NSStringEncoding) 4;
NSUTF32LittleEndianStringEncoding :: cast(NSStringEncoding) 0x9c000100;

// T is the object pointer type (Objective-C lightweight generics).
NSArray :: struct(T: Type) {
    arrayWithObject :: (object: T) -> *NSArray(T) #no_context {
        return cast(*NSArray(T)) array_of_one(objc_getClass("NSArray"), sel_registerName("arrayWithObject:"), object);
    }
    count :: (self: *NSArray(T)) -> u64 #no_context {
        return get_unsigned(self, sel_registerName("count"));
    }
    objectAtIndex :: (self: *NSArray(T), index: u64) -> T #no_context {
        return cast(T) get_item(self, sel_registerName("objectAtIndex:"), index);
    }
}

NSURL :: struct {
    URLWithString :: (text: *NSString) -> *NSURL #no_context {
        return parse_url(objc_getClass("NSURL"), sel_registerName("URLWithString:"), text);
    }
    isFileURL :: (self: *NSURL) -> BOOL #no_context {
        return is_file(self, sel_registerName("isFileURL"));
    }
    host :: (self: *NSURL) -> *NSString #no_context {
        return send_string(self, sel_registerName("host"));
    }
    filePathURL :: (self: *NSURL) -> *NSURL #no_context {
        return path_url(self, sel_registerName("filePathURL"));
    }
    // Borrowed native bytes, not the URL's percent-encoded text.
    fileSystemRepresentation :: (self: *NSURL) -> *u8 #no_context {
        return get_utf8(self, sel_registerName("fileSystemRepresentation"));
    }
}

NSString :: struct {
    characterAtIndex :: (self: *NSString, index: u64) -> u16 #no_context {
        return get_unit(self, sel_registerName("characterAtIndex:"), index);
    }

    // Copies counted UTF-8 bytes, including embedded zeros. Returns nil on
    // conversion failure, otherwise autoreleased in the calling thread's pool.
    getTempString :: (source: string) -> *NSString {
        if source.count < 0 || (source.count && !source.data) return null;
        bytes := source.data;
        if !bytes bytes = "";
        text := init_string(send_string(objc_getClass("NSString"), sel_registerName("alloc")),
                            sel_registerName("initWithBytes:length:encoding:"), bytes,
                            cast(u64) source.count, NSUTF8StringEncoding);
        return autorelease(text);
    }

    // Borrowed C string; use dataUsingEncoding for counted text containing NULs.
    UTF8String :: (self: *NSString) -> *u8 {
        return get_utf8(self, sel_registerName("UTF8String"));
    }

    // Number of UTF-16 code units, not bytes or Unicode scalars.
    length :: (self: *NSString) -> u64 #no_context {
        return get_unsigned(self, sel_registerName("length"));
    }

    // Returns nil if lossless conversion is impossible.
    dataUsingEncoding :: (self: *NSString, encoding: NSStringEncoding) -> *NSData {
        return get_data(self, sel_registerName("dataUsingEncoding:"), encoding);
    }
}

NSData :: struct {
    length :: (self: *NSData) -> u64 {
        return get_unsigned(self, sel_registerName("length"));
    }

    // Read-only; nil for empty data. Mutation invalidates this pointer.
    bytes :: (self: *NSData) -> *void {
        return get_bytes(self, sel_registerName("bytes"));
    }
}

#scope_file;
#import "Objective_C";
foundation :: #library,system "Foundation.framework";

send_void :: (receiver: id, command: Selector) #foreign objc "objc_msgSend";
get_date :: (receiver: id, command: Selector) -> *NSDate #foreign objc "objc_msgSend";
send_string :: (receiver: id, command: Selector) -> *NSString #foreign objc "objc_msgSend";
init_string :: (receiver: id, command: Selector, bytes: *u8, count: u64,
                encoding: NSStringEncoding) -> *NSString #foreign objc "objc_msgSend";
get_utf8 :: (receiver: id, command: Selector) -> *u8 #foreign objc "objc_msgSend";
get_unsigned :: (receiver: id, command: Selector) -> u64 #foreign objc "objc_msgSend";
get_bytes :: (receiver: id, command: Selector) -> *void #foreign objc "objc_msgSend";
get_data :: (receiver: id, command: Selector, encoding: NSStringEncoding) -> *NSData #foreign objc "objc_msgSend";
array_of_one :: (receiver: id, command: Selector, value: id) -> id #foreign objc "objc_msgSend";
get_item :: (receiver: id, command: Selector, index: u64) -> id #foreign objc "objc_msgSend";
get_unit :: (receiver: id, command: Selector, index: u64) -> u16 #foreign objc "objc_msgSend";
parse_url :: (receiver: id, command: Selector, text: *NSString) -> *NSURL #foreign objc "objc_msgSend";
is_file :: (receiver: id, command: Selector) -> BOOL #foreign objc "objc_msgSend";
path_url :: (receiver: id, command: Selector) -> *NSURL #foreign objc "objc_msgSend";
