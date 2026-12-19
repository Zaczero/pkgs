#scope_export
Cursor_Shape :: enum { ARROW; HAND; FORBIDDEN; HORIZONTAL; VERTICAL; NW_SE; NE_SW; MOVE; }

#if OS == .LINUX { #load "x11.jai"; }
else #if OS == .WINDOWS { #load "windows.jai"; }
else #if OS == .MACOS { #load "darwin.jai"; }
else { #assert false, "Window_Creation requires a native desktop target."; }
