// Private to File and modules that own native descriptors while copying
// or publishing files. A successful open transfers ownership exactly once.
#scope_module
DESCRIPTOR_OS :: OS;
DESCRIPTOR_CPU :: CPU;
#if DESCRIPTOR_OS == .WINDOWS {
    #load "windows_descriptor.jai";
} else {
    #load "posix_descriptor.jai";
}
