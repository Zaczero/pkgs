// CoreServices/FSEvents.h and the CoreFoundation types needed for streams (LP64).
#scope_file
CF :: #system_library "CoreFoundation.framework";
FS :: #system_library "CoreServices.framework";

#scope_export
CFIndex :: s64;
CFTimeInterval :: float64;
CFAllocatorRef :: *void;
CFStringRef :: *void;
CFArrayRef :: *void;
CFRunLoopRef :: *void;
CFRunLoopMode :: CFStringRef;
CFStringEncoding :: enum u32 { UTF8 :: 0x08000100; }
kCFStringEncodingUTF8 :: CFStringEncoding.UTF8;
CFArrayCallBacks :: struct {
    version: CFIndex;
    retain: #type (allocator: CFAllocatorRef, value: *void) -> *void #c_call;
    release: #type (allocator: CFAllocatorRef, value: *void) #c_call;
    copyDescription: #type (value: *void) -> CFStringRef #c_call;
    equal: #type (a: *void, b: *void) -> u8 #c_call;
}
// Borrowed constants. Never modify or release them.
kCFTypeArrayCallBacks: CFArrayCallBacks #elsewhere CF;
kCFRunLoopDefaultMode: CFRunLoopMode #elsewhere CF;

// Release each successful Create or Retain with CFRelease. kCFTypeArrayCallBacks
// gives the array its own reference to each CF object passed in values.
CFRetain :: (object: *void) -> *void #foreign CF;
CFRelease :: (object: *void) #foreign CF;
CFStringCreateWithBytes :: (allocator: CFAllocatorRef, bytes: *u8, count: CFIndex, encoding: CFStringEncoding, isExternalRepresentation: bool) -> CFStringRef #foreign CF;
CFStringCreateWithFileSystemRepresentation :: (allocator: CFAllocatorRef, path: *u8) -> CFStringRef #foreign CF;
CFStringGetCString :: (name: CFStringRef, buffer: *u8, size: CFIndex, encoding: CFStringEncoding) -> u8 #foreign CF;
CFArrayCreate :: (allocator: CFAllocatorRef, values: **void, count: CFIndex, callbacks: *CFArrayCallBacks) -> CFArrayRef #foreign CF;
CFRunLoopGetCurrent :: () -> CFRunLoopRef #foreign CF; // Borrowed.
CFRunLoopRunInMode :: (mode: CFRunLoopMode, seconds: CFTimeInterval, returnAfterSourceHandled: bool) -> s32 #foreign CF;

FSEventStreamRef :: *void;
ConstFSEventStreamRef :: FSEventStreamRef;
FSEventStreamEventId :: u64;
FSEventStreamCreateFlags :: u32;
FSEventStreamEventFlags :: u32;
kFSEventStreamEventIdSinceNow :: cast(FSEventStreamEventId) 0xffffffffffffffff;

kFSEventStreamCreateFlagNone :: 0;
kFSEventStreamCreateFlagUseCFTypes :: 0x00000001;
kFSEventStreamCreateFlagNoDefer :: 0x00000002;
kFSEventStreamCreateFlagWatchRoot :: 0x00000004;
kFSEventStreamCreateFlagIgnoreSelf :: 0x00000008;
kFSEventStreamCreateFlagFileEvents :: 0x00000010;
kFSEventStreamCreateFlagMarkSelf :: 0x00000020;
kFSEventStreamCreateFlagUseExtendedData :: 0x00000040;

kFSEventStreamEventFlagNone :: 0;
kFSEventStreamEventFlagMustScanSubDirs :: 0x00000001;
kFSEventStreamEventFlagUserDropped :: 0x00000002;
kFSEventStreamEventFlagKernelDropped :: 0x00000004;
kFSEventStreamEventFlagEventIdsWrapped :: 0x00000008;
kFSEventStreamEventFlagHistoryDone :: 0x00000010;
kFSEventStreamEventFlagRootChanged :: 0x00000020;
kFSEventStreamEventFlagMount :: 0x00000040;
kFSEventStreamEventFlagUnmount :: 0x00000080;
kFSEventStreamEventFlagItemCreated :: 0x00000100;
kFSEventStreamEventFlagItemRemoved :: 0x00000200;
kFSEventStreamEventFlagItemInodeMetaMod :: 0x00000400;
kFSEventStreamEventFlagItemRenamed :: 0x00000800;
kFSEventStreamEventFlagItemModified :: 0x00001000;
kFSEventStreamEventFlagItemFinderInfoMod :: 0x00002000;
kFSEventStreamEventFlagItemChangeOwner :: 0x00004000;
kFSEventStreamEventFlagItemXattrMod :: 0x00008000;
kFSEventStreamEventFlagItemIsFile :: 0x00010000;
kFSEventStreamEventFlagItemIsDir :: 0x00020000;
kFSEventStreamEventFlagItemIsSymlink :: 0x00040000;
kFSEventStreamEventFlagOwnEvent :: 0x00080000;
kFSEventStreamEventFlagItemIsHardlink :: 0x00100000;
kFSEventStreamEventFlagItemIsLastHardlink :: 0x00200000;
kFSEventStreamEventFlagItemCloned :: 0x00400000;

// Compatibility spelling used by Jai clients; the SDK calls it ItemChangeOwner.
kFSEventStreamEventFlagChangeOwner :: kFSEventStreamEventFlagItemChangeOwner;

// Leave version zero. When retain/release are null keep info alive yourself.
FSEventStreamContext :: struct {
    version: CFIndex;
    info: *void;
    retain: #type (info: *void) -> *void #c_call;
    release: #type (info: *void) #c_call;
    copyDescription: #type (info: *void) -> CFStringRef #c_call;
}
// Borrowed callback arrays: paths is **u8 by default, CFArrayRef with UseCFTypes.
// A MustScanSubDirs notification requires a recursive rescan, not a single edit.
FSEventStreamCallback :: #type (stream: ConstFSEventStreamRef, info: *void, count: u64, paths: *void, masks: *FSEventStreamEventFlags, ids: *FSEventStreamEventId) #c_call;

// Schedule before Start. Prefer a dispatch queue for new streams; the deprecated
// run-loop API delivers on the thread pumping that mode. Don't combine the two.
// Stop successful starts, invalidate scheduled streams (even on Start failure),
// then balance Create with Release. Latency is in seconds.
FSEventStreamCreate :: (allocator: CFAllocatorRef, cb: FSEventStreamCallback, config: *FSEventStreamContext, paths: CFArrayRef, since: FSEventStreamEventId, latency: CFTimeInterval, options: FSEventStreamCreateFlags) -> FSEventStreamRef #foreign FS;
FSEventStreamScheduleWithRunLoop :: (stream: FSEventStreamRef, loop: CFRunLoopRef, mode: CFRunLoopMode) #foreign FS;
FSEventStreamUnscheduleFromRunLoop :: (stream: FSEventStreamRef, loop: CFRunLoopRef, mode: CFRunLoopMode) #foreign FS;
FSEventStreamSetDispatchQueue :: (stream: FSEventStreamRef, queue: *void) #foreign FS;
FSEventStreamStart :: (stream: FSEventStreamRef) -> u8 #foreign FS;
FSEventStreamStop :: (stream: FSEventStreamRef) #foreign FS;
FSEventStreamInvalidate :: (stream: FSEventStreamRef) #foreign FS;
FSEventStreamRelease :: (stream: FSEventStreamRef) #foreign FS;
