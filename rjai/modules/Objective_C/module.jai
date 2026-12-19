// Darwin Objective-C runtime. Object pointers are opaque, not Jai allocations.
// This module provides no ARC: balance +1 results with release, and drain an
// autorelease pool on each thread that uses Foundation.
#assert OS == .MACOS, "Objective_C requires the macOS runtime.";

id :: *void;
Class :: *void;
Selector :: *void;
Protocol :: struct {}
NSObject :: struct {}
NSInteger :: s64;
NSUInteger :: u64;

#if CPU == .X64 {
    BOOL :: s8;
    YES :: cast(BOOL) 1;
    NO :: cast(BOOL) 0;
} else {
    #assert CPU == .ARM64;
    BOOL :: bool;
    YES :: true;
    NO :: false;
}

objc :: #system_library "objc";
objc_retain :: (object: id) -> id #foreign objc;
objc_autorelease :: (object: id) -> id #foreign objc;
// Balance a +1 reference only; never release borrowed or autoreleased objects.
objc_release :: (object: id) #foreign objc;
objc_getClass :: (name: *u8) -> Class #foreign objc;
objc_getProtocol :: (name: *u8) -> *Protocol #foreign objc;
sel_registerName :: (name: *u8) -> Selector #foreign objc;
object_getClass :: (object: id) -> Class #foreign objc;
objc_allocateClassPair :: (parent: Class, name: *u8, extra_bytes: u64) -> Class #foreign objc;
objc_registerClassPair :: (cls: Class) #foreign objc;
objc_disposeClassPair :: (cls: Class) #foreign objc;
class_addProtocol :: (cls: Class, protocol: *Protocol) -> BOOL #foreign objc;
class_addMethod :: (cls: Class, command: Selector, implementation: *void, encoding: *u8) -> BOOL #foreign objc;

// Addresses only! At runtime cast to the exact #c_call prototype, including
// receiver and selector. On x64 use stret for MEMORY-class aggregate results
// (still declare the aggregate return, not a manual extra argument). Check
// for nil receivers first: indirect result storage need not be initialized.
// ARM64 always uses objc_msgSend. Never treat fixed arguments as C varargs;
// for an actual variadic method declare a #foreign alias with the full fixed
// prefix and trailing ..Any. See tests/dispatch.jai. In #run use typed
// #foreign aliases even for fixed messages (not a retyped procedure address)
// and load the framework before looking up its classes; see tests/compile_time.jai.
objc_msgSend :: () #foreign objc;
#if CPU == .X64 {
    objc_msgSend_stret :: () #foreign objc;
}

// Optional eager startup. Sending +class lets the runtime initialize NSObject
// on first use; never call +initialize directly. No pool or application is
// created. Returns false if Foundation's root class is unavailable.
init_objective_c :: () -> bool #no_context {
    root := objc_getClass("NSObject");
    if !root return false;
    return send_object(root, sel_registerName("class")) == root;
}

// Only pass nil or a live Objective-C object, including in #c_call callbacks.
// Retain acquires one reference. Release consumes one immediately; autorelease
// transfers one to the current thread's innermost pool and returns a borrow.
retain :: (object: *$T) -> *T #no_context {
    return cast(*T) objc_retain(object);
}

release :: (object: id) #no_context {
    objc_release(object);
}

autorelease :: (object: *$T) -> *T #no_context {
    return cast(*T) objc_autorelease(object);
}

selector :: (name: *u8) -> Selector {
    return sel_registerName(name);
}

// A counted name need not end in a NUL. Never register a truncated prefix.
// Return null for an invalid name or if the temporary copy fails.
selector :: (name: string) -> Selector {
    if name.count <= 0 || !name.data return null;
    for name if !it return null;
    text := to_c_string(name);
    if !text return null;
    defer free(text);
    return sel_registerName(text);
}

// Use non-parameterized structs whose names are the Objective-C class names.
// A struct is a type marker only: no ivars or Jai field layout are installed.
objc_class :: ($T: Type) -> Class {
    name := class_name(T);
    if !name return null;
    defer free(name);
    return objc_getClass(name);
}

// Returns null on failure (including duplicate class). Before registration,
// dispose a failed construction with objc_disposeClassPair. After registration
// keep the class and its method code alive for the lifetime of the process.
objc_create_class :: ($T: Type, $Super: Type) -> Class {
    parent := objc_class(Super);
    if !parent return null;
    name := class_name(T);
    if !name return null;
    defer free(name);
    return objc_allocateClassPair(parent, name, 0);
}

objc_finalize_class :: (cls: Class) {
    objc_registerClassPair(cls);
}

// Delegate callbacks: #c_call (self, command[, object]), returning void,
// BOOL or a 64-bit integer/enum. All object parameters must be pointers.
// For other signatures use class_addMethod with the exact native encoding.
// Returns false for unsupported signatures or runtime rejection.
objc_add_instance_method :: (cls: Class, callback: $F, name: *u8) -> bool {
    if !cls || !name || !name[0] return false;
    info := type_info(F);
    if info.type != .PROCEDURE return false;
    method := cast(*Type_Info_Procedure) info;
    if !(method.procedure_flags & .IS_C_CALL) return false;
    args := method.argument_types;
    if args.count < 2 || args.count > 3 return false;
    for args {
        if it.type != .POINTER return false;
    }
    if args[1] != type_info(Selector) return false;
    colons := 0;
    i := 0;
    while name[i] {
        if name[i] == #char ":" colons += 1;
        i += 1;
    }
    if colons != args.count - 2 return false;
    if colons && name[i - 1] != #char ":" return false;

    encoding: [5] u8;
    encoding[0] = #char "v";
    encoding[1] = #char "@";
    encoding[2] = #char ":";
    if colons encoding[3] = #char "@";
    if method.return_types.count > 1 return false;
    if method.return_types.count {
        result := method.return_types[0];
        if result == type_info(BOOL) {
            #if CPU == .X64 encoding[0] = #char "c";
            else encoding[0] = #char "B";
        } else {
            if result.type == .ENUM {
                enumeration := cast(*Type_Info_Enum) result;
                result = cast(*Type_Info) enumeration.internal_type;
            }
            if result.type != .INTEGER || result.runtime_size != 8 return false;
            integer := cast(*Type_Info_Integer) result;
            encoding[0] = ifx integer.signed then #char "q" else #char "Q";
        }
    }
    imp := cast(*void) callback;
    if !imp return false;
    return class_addMethod(cls, selector(name), imp, encoding.data) != NO;
}

// init consumes the alloc result and may replace it or return nil. Only the
// returned object is owned by the caller. new also returns a +1 reference.
objc_alloc :: ($T: Type) -> *T {
    return cast(*T) send_object(objc_class(T), sel_registerName("alloc"));
}

objc_init :: (instance: *$T) -> *T {
    return cast(*T) send_object(instance, sel_registerName("init"));
}

objc_new :: ($T: Type) -> *T {
    return cast(*T) send_object(objc_class(T), sel_registerName("new"));
}

#scope_file;
#import "Basic";
// Class lookup by name alone does not introduce a Foundation symbol reference.
foundation :: #library,system,link_always "Foundation.framework";

class_name :: ($T: Type) -> *u8 {
    info := type_info(T);
    if info.type != .STRUCT return null;
    structure := cast(*Type_Info_Struct) info;
    if structure.parameters.count || !structure.name.count return null;
    return to_c_string(structure.name);
}

send_object :: (receiver: id, command: Selector) -> id #foreign objc "objc_msgSend";
