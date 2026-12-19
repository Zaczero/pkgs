// Only instantiated on a cross-stage call. Keep native descriptors and
// their error domains private; only the completed operations cross out.
#module_parameters(DESCRIPTOR_OS := OS, DESCRIPTOR_CPU := CPU);
#if DESCRIPTOR_OS == .WINDOWS {
    #load "windows_descriptor.jai";
} else {
    #load "posix_descriptor.jai";
}
#load "whole.jai";

#scope_export
read_file :: read_whole_file;
write_bytes :: write_whole_file;
write_builder :: write_whole_builder;
file_exists :: path_exists;
file_modtime_and_size :: path_modtime_and_size;
