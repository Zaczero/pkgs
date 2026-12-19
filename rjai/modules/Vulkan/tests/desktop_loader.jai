// Requires an installed Vulkan 1.1+ loader, but no window or GPU.
V :: #import "Vulkan";
#if OS == .WINDOWS {
    #assert size_of(V.VkWin32SurfaceCreateInfoKHR) == 40;
    #assert type_of(V.vkCreateWin32SurfaceKHR(null, null, null, null)) == V.VkResult;
    #assert type_of(V.vkGetPhysicalDeviceWin32PresentationSupportKHR(null, 0)) == V.VkBool32;
} else #if OS == .MACOS {
    #assert size_of(V.VkMetalSurfaceCreateInfoEXT) == 32;
    #assert size_of(V.VkMacOSSurfaceCreateInfoMVK) == 32;
    #assert type_of(V.vkCreateMetalSurfaceEXT(null, null, null, null)) == V.VkResult;
    #assert type_of(V.vkCreateMacOSSurfaceMVK(null, null, null, null)) == V.VkResult;
}
main :: () -> s32 {
    #if OS == .WINDOWS {
        win: V.VkWin32SurfaceCreateInfoKHR;
        if cast(u32) win.sType != 1000009000 return 1;
    } else #if OS == .MACOS {
        metal: V.VkMetalSurfaceCreateInfoEXT;
        view: V.VkMacOSSurfaceCreateInfoMVK;
        if cast(u32) metal.sType != 1000217000 return 2;
        if cast(u32) view.sType != 1000123000 return 3;
    }
    version: u32;
    if V.vkEnumerateInstanceVersion(*version) != .SUCCESS || V.VK_VERSION_MAJOR(version) != 1 return 4;
    return 0;
}
