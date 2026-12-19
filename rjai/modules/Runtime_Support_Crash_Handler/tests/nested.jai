// Build in debug mode; run without arguments for the assertion and with
// one argument for an unhandled native exception. Neither can return 0.
#import "Basic";

#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    RaiseException :: (code: u32, flags: u32, count: u32, data: *u64) #foreign kernel32;
} else {
    POSIX :: #import "POSIX";
}

leaf :: (native_fault: bool) {
    if native_fault {
        #if OS == .WINDOWS {
            RaiseException(0xe0012345, 0, 0, null);
        } else {
            POSIX.raise(POSIX.SIGABRT);
        }
    } else {
        assert(false, "nested failure % 🌏", 42);
    }
}

outer :: (native_fault: bool) { leaf(native_fault); }
main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    outer(args.count > 1);
    write_string("unreachable\n");
}
