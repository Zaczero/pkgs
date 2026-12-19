// Discover the SDK on the machine executing the call, including #run.
#scope_file
Platform :: #import,file "../../Platform/module.jai";
Native :: #import,file "sdk.jai";

#scope_export
// On success the absolute path belongs to context.allocator. Free once with
// Basic.free. Failure returns an empty string and transfers no allocation.
get_macos_sdk_path :: () -> string, bool {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "sdk.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.discover();
        } else {
            return Native.discover();
        }
    } else {
        return Native.discover();
    }
}
