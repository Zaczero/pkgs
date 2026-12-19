// VK_KHR_win32_surface from source/vk.xml. Native handles are borrowed.
#scope_file
Win32 :: #import "Windows";

#scope_export
VK_KHR_win32_surface :: 1;
VK_KHR_WIN32_SURFACE_SPEC_VERSION :: 6;
VK_KHR_WIN32_SURFACE_EXTENSION_NAME :: "VK_KHR_win32_surface";
VK_STRUCTURE_TYPE_WIN32_SURFACE_CREATE_INFO_KHR :: VkStructureType.WIN32_SURFACE_CREATE_INFO_KHR;
VkWin32SurfaceCreateFlagsKHR :: VkFlags;
VkWin32SurfaceCreateInfoKHR :: struct {
    sType: VkStructureType = VkStructureType.WIN32_SURFACE_CREATE_INFO_KHR;
    pNext: *void;
    flags: VkWin32SurfaceCreateFlagsKHR;
    hinstance: Win32.HINSTANCE;
    hwnd: Win32.HWND;
}
PFN_vkCreateWin32SurfaceKHR :: #type (instance: VkInstance, pCreateInfo: *VkWin32SurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #c_call;
PFN_vkGetPhysicalDeviceWin32PresentationSupportKHR :: #type (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32) -> VkBool32 #c_call;
vkCreateWin32SurfaceKHR :: (instance: VkInstance, pCreateInfo: *VkWin32SurfaceCreateInfoKHR, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #foreign libvulkan;
vkGetPhysicalDeviceWin32PresentationSupportKHR :: (physicalDevice: VkPhysicalDevice, queueFamilyIndex: u32) -> VkBool32 #foreign libvulkan;
