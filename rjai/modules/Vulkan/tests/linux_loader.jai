V :: #import "Vulkan";
#assert type_of(V.vkCreateXlibSurfaceKHR(null, null, null, null)) == V.VkResult;
#assert type_of(V.vkCreateWaylandSurfaceKHR(null, null, null, null)) == V.VkResult;
#assert type_of(V.vkGetPhysicalDeviceXlibPresentationSupportKHR(null, 0, null, 0)) == V.VkBool32;
#assert type_of(V.vkGetPhysicalDeviceWaylandPresentationSupportKHR(null, 0, null)) == V.VkBool32;
#assert type_of(V.vkGetPhysicalDeviceSurfaceFormatsKHR(null, null, null, null)) == V.VkResult;
#assert type_of(V.vkGetPhysicalDeviceSurfaceCapabilitiesKHR(null, null, null)) == V.VkResult;
#assert type_of(V.vkGetPhysicalDeviceSurfaceSupportKHR(null, 0, null, null)) == V.VkResult;
#assert type_of(V.vkGetPhysicalDeviceSurfacePresentModesKHR(null, null, null, null)) == V.VkResult;
#assert type_of(V.vkDestroySurfaceKHR(null, null, null)) == void;
#assert type_of(V.vkCreateSwapchainKHR(null, null, null, null)) == V.VkResult;
main :: () -> s32 {
    ver: u32;
    if V.vkEnumerateInstanceVersion(*ver) != .SUCCESS || V.VK_VERSION_MAJOR(ver) != 1 return 1;
    n: u32;
    if V.vkEnumerateInstanceExtensionProperties(null, *n, null) != .SUCCESS || n == 0 return 2;
    // Fetch real extension records as well as the count; INCOMPLETE is legal
    // when the loader exposes more records than fit in the requested prefix.
    e: V.VkExtensionProperties;
    n = 1;
    r := V.vkEnumerateInstanceExtensionProperties(null, *n, *e);
    if (r != .SUCCESS && r != .INCOMPLETE) || n != 1 || !e.extensionName[0] return 3;
    x: V.VkXlibSurfaceCreateInfoKHR;
    w: V.VkWaylandSurfaceCreateInfoKHR;
    if x.sType != V.VK_STRUCTURE_TYPE_XLIB_SURFACE_CREATE_INFO_KHR || w.sType != V.VK_STRUCTURE_TYPE_WAYLAND_SURFACE_CREATE_INFO_KHR return 4;
    if V.VK_VERSION_PATCH(V.VK_HEADER_VERSION_COMPLETE) != 85 return 5;
    return 0;
}
