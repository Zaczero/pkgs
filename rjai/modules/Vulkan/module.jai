// Vulkan 1.1.85 core with target-specific window-system extensions.
#scope_export;

#scope_module
#if OS == .WINDOWS {
    // Vulkan SDK import library for vulkan-1.dll.
    libvulkan :: #system_library "vulkan-1";
} else #if OS == .MACOS {
    // Requires an installed Vulkan loader (e.g. LunarG SDK), not a system framework.
    libvulkan :: #system_library "vulkan";
} else {
    libvulkan :: #system_library "libvulkan.so.1";
}

#scope_export
#load "generated.jai";
#load "helpers.jai";
#load "arrays.jai";

#if OS == .LINUX {
    #load "linux_wsi.jai";
} else #if OS == .WINDOWS {
    #load "win32_wsi.jai";
} else #if OS == .MACOS {
    #load "macos_wsi.jai";
}
