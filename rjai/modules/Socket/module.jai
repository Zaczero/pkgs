// Native BSD sockets. Call socket_init before use, and socket_cleanup after
// closing all handles. Check against INVALID_SOCKET, not the sign of a handle.
// getaddrinfo returns a list owned by freeaddrinfo. Copy any addresses or
// names which must outlive the list before releasing its head.
#if (OS == .WINDOWS || OS == .LINUX || OS == .MACOS) && (CPU == .X64 || CPU == .ARM64) {
    #import "Basic";
    #load "address.jai";
    #load "address_formatting.jai";
    #if OS == .WINDOWS {
        #load "winsock.jai";
    } else {
        #load "posix.jai";
        #if OS == .MACOS {
            #load "darwin.jai";
        } else {
            #load "linux.jai";
        }
    }
} else {
    #load "../POSIX/requires_native.jai";
}
