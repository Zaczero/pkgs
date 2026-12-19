// Loaded only on unsupported targets. The compiler traces this shared guard
// back to the import that brought a Linux-only module into the program.
#assert false, "this module requires Linux on x86-64 or AArch64";
