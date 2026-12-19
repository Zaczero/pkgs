// Linux native-window extensions from the same Khronos registry as generated.jai.
// Wayland client objects are borrowed; Vulkan does not own the native window.
#scope_file
X11 :: #import "X11";

#scope_export
VK_KHR_xlib_surface :: 1;
VK_KHR_XLIB_SURFACE_SPEC_VERSION :: 6;
VK_KHR_XLIB_SURFACE_EXTENSION_NAME :: "VK_KHR_xlib_surface";
VK_STRUCTURE_TYPE_XLIB_SURFACE_CREATE_INFO_KHR :: VkStructureType.XLIB_SURFACE_CREATE_INFO_KHR;
VkXlibSurfaceCreateFlagsKHR :: VkFlags;
VkXlibSurfaceCreateInfoKHR :: struct {
    sType: VkStructureType = VkStructureType.XLIB_SURFACE_CREATE_INFO_KHR;
    pNext: *void;
    flags: VkXlibSurfaceCreateFlagsKHR;
    dpy: *X11.Display;
    window: X11.Window;
}
PFN_vkCreateXlibSurfaceKHR :: #type (instance: VkInstance, pCreateInfo: *VkXlibSurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #c_call;
PFN_vkGetPhysicalDeviceXlibPresentationSupportKHR :: #type (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32, dpy: *X11.Display, visualID: X11.VisualID) -> VkBool32 #c_call;
vkCreateXlibSurfaceKHR :: (instance: VkInstance, pCreateInfo: *VkXlibSurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #foreign libvulkan;
vkGetPhysicalDeviceXlibPresentationSupportKHR :: (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32, dpy: *X11.Display, visualID: X11.VisualID) -> VkBool32 #foreign libvulkan;

VK_KHR_wayland_surface :: 1;
VK_KHR_WAYLAND_SURFACE_SPEC_VERSION :: 6;
VK_KHR_WAYLAND_SURFACE_EXTENSION_NAME :: "VK_KHR_wayland_surface";
VK_STRUCTURE_TYPE_WAYLAND_SURFACE_CREATE_INFO_KHR :: VkStructureType.WAYLAND_SURFACE_CREATE_INFO_KHR;
wl_display :: struct {}
wl_surface :: struct {}
VkWaylandSurfaceCreateFlagsKHR :: VkFlags;
VkWaylandSurfaceCreateInfoKHR :: struct {
    sType: VkStructureType = VkStructureType.WAYLAND_SURFACE_CREATE_INFO_KHR;
    pNext: *void;
    flags: VkWaylandSurfaceCreateFlagsKHR;
    display: *wl_display;
    surface: *wl_surface;
}
PFN_vkCreateWaylandSurfaceKHR :: #type (instance: VkInstance, pCreateInfo: *VkWaylandSurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #c_call;
PFN_vkGetPhysicalDeviceWaylandPresentationSupportKHR :: #type (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32, display: *wl_display) -> VkBool32 #c_call;
vkCreateWaylandSurfaceKHR :: (instance: VkInstance, pCreateInfo: *VkWaylandSurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #foreign libvulkan;
vkGetPhysicalDeviceWaylandPresentationSupportKHR :: (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32, display: *wl_display) -> VkBool32 #foreign libvulkan;
