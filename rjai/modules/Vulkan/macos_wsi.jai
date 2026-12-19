// Native objects are borrowed. Enable VK_KHR_surface and the appropriate
// advertised platform extension before creating a surface.
#scope_export
// VK_MVK_macos_surface from source/vk.xml takes an NSView, not a layer.
VK_MVK_macos_surface :: 1;
VK_MVK_MACOS_SURFACE_SPEC_VERSION :: 2;
VK_MVK_MACOS_SURFACE_EXTENSION_NAME :: "VK_MVK_macos_surface";
VK_STRUCTURE_TYPE_MACOS_SURFACE_CREATE_INFO_MVK :: VkStructureType.MACOS_SURFACE_CREATE_INFO_MVK;
VkMacOSSurfaceCreateFlagsMVK :: VkFlags;
VkMacOSSurfaceCreateInfoMVK :: struct {
    sType: VkStructureType = VkStructureType.MACOS_SURFACE_CREATE_INFO_MVK;
    pNext: *void;
    flags: VkMacOSSurfaceCreateFlagsMVK;
    pView: *void;
}
PFN_vkCreateMacOSSurfaceMVK :: #type (instance: VkInstance, pCreateInfo: *VkMacOSSurfaceCreateInfoMVK, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #c_call;
vkCreateMacOSSurfaceMVK :: (instance: VkInstance, pCreateInfo: *VkMacOSSurfaceCreateInfoMVK, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #foreign libvulkan;

// These extensions postdate the generated 1.1.85 core. See Vulkan-Headers
// 1.4.363 vulkan_metal.h, vulkan_core.h and vulkan_beta.h.
VK_EXT_metal_surface :: 1;
VK_EXT_METAL_SURFACE_SPEC_VERSION :: 1;
VK_EXT_METAL_SURFACE_EXTENSION_NAME :: "VK_EXT_metal_surface";
VK_STRUCTURE_TYPE_METAL_SURFACE_CREATE_INFO_EXT :: cast(VkStructureType) 1000217000;
VkMetalSurfaceCreateFlagsEXT :: VkFlags;
VkMetalSurfaceCreateInfoEXT :: struct {
    sType: VkStructureType = VK_STRUCTURE_TYPE_METAL_SURFACE_CREATE_INFO_EXT;
    pNext: *void;
    flags: VkMetalSurfaceCreateFlagsEXT;
    pLayer: *void; // CAMetalLayer *
}
PFN_vkCreateMetalSurfaceEXT :: #type (instance: VkInstance, pCreateInfo: *VkMetalSurfaceCreateInfoEXT, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #c_call;
vkCreateMetalSurfaceEXT :: (instance: VkInstance, pCreateInfo: *VkMetalSurfaceCreateInfoEXT, pAllocator: *VkAllocationCallbacks, pSurface: *VkSurfaceKHR) -> VkResult #foreign libvulkan;

// Enable the instance extension and flag together to enumerate portability
// devices. Enable the subset device extension when advertised by the device.
VK_KHR_portability_enumeration :: 1;
VK_KHR_PORTABILITY_ENUMERATION_SPEC_VERSION :: 1;
VK_KHR_PORTABILITY_ENUMERATION_EXTENSION_NAME :: "VK_KHR_portability_enumeration";
VK_INSTANCE_CREATE_ENUMERATE_PORTABILITY_BIT_KHR :: 1;
VK_KHR_PORTABILITY_SUBSET_EXTENSION_NAME :: "VK_KHR_portability_subset";
