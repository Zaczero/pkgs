#module_parameters(DEFAULT_MSAA := 4);

#import "Basic";
#import "Window_Type";
#if OS == .LINUX { #load "x11.jai"; }
else #if OS == .WINDOWS { #load "windows.jai"; }
else #if OS == .MACOS { #load "darwin.jai"; }
else { #assert false, "Window_Creation requires a native desktop target."; }
