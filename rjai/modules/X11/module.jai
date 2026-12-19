// Linux Xlib bindings and the X11 window-system helpers used by Jai modules.
#scope_export;

libX11 :: #library,system "libX11";

libXcursor :: #library,system "libXcursor";
libXrandr :: #library,system "libXrandr";
libXfixes :: #library,system "libXfixes";

#if OS != .LINUX || (CPU != .X64 && CPU != .ARM64) {
    #load "../POSIX/requires_linux.jai";
} else {
    #load "generated.jai";
    #load "helpers.jai";
}
