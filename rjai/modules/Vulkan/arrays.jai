#import "Basic";

#scope_file

// These overloads query capacity once and return the initialized prefix,
// followed by VkResult when the command returns one. There is no retry on
// INCOMPLETE. Free nonempty results with array_free using the same context
// allocator, even when the result is INCOMPLETE.
allocate_vulkan_array :: (count: u32, $T: Type, initialized: bool) -> []T, bool {
    result := NewArray(cast(s64) count, T, initialized = initialized);
    if result.data == null return .{}, false;
    return result, true;
}

discard_vulkan_array :: (array: *[]$T) {
    array_free(array.*);
    array.* = .{};
}

finish_vulkan_array :: (array: *[]$T, reserved: u32, written: u32) -> []T {
    array.count = cast(s64) min(written, reserved);
    if array.count == 0 {
        discard_vulkan_array(array);
        return .[];
    }
    return array.*;
}

#scope_export

vkEnumeratePhysicalDevices :: (instance: VkInstance) -> [] VkPhysicalDevice, VkResult {
    count: u32;
    result := vkEnumeratePhysicalDevices(instance, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkPhysicalDevice, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumeratePhysicalDevices(instance, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceQueueFamilyProperties :: (physicalDevice: VkPhysicalDevice) -> [] VkQueueFamilyProperties {
    count: u32;
    vkGetPhysicalDeviceQueueFamilyProperties(physicalDevice, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkQueueFamilyProperties, initialized = false);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceQueueFamilyProperties(physicalDevice, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkEnumerateInstanceExtensionProperties :: (pLayerName: *s8) -> [] VkExtensionProperties, VkResult {
    count: u32;
    result := vkEnumerateInstanceExtensionProperties(pLayerName, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkExtensionProperties, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumerateInstanceExtensionProperties(pLayerName, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkEnumerateDeviceExtensionProperties :: (physicalDevice: VkPhysicalDevice, pLayerName: *s8) -> [] VkExtensionProperties, VkResult {
    count: u32;
    result := vkEnumerateDeviceExtensionProperties(physicalDevice, pLayerName, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkExtensionProperties, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumerateDeviceExtensionProperties(physicalDevice, pLayerName, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkEnumerateInstanceLayerProperties :: () -> [] VkLayerProperties, VkResult {
    count: u32;
    result := vkEnumerateInstanceLayerProperties(*count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkLayerProperties, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumerateInstanceLayerProperties(*written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkEnumerateDeviceLayerProperties :: (physicalDevice: VkPhysicalDevice) -> [] VkLayerProperties, VkResult {
    count: u32;
    result := vkEnumerateDeviceLayerProperties(physicalDevice, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkLayerProperties, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumerateDeviceLayerProperties(physicalDevice, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetImageSparseMemoryRequirements :: (device: VkDevice, image: VkImage) -> [] VkSparseImageMemoryRequirements {
    count: u32;
    vkGetImageSparseMemoryRequirements(device, image, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageMemoryRequirements, initialized = false);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetImageSparseMemoryRequirements(device, image, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceSparseImageFormatProperties :: (physicalDevice: VkPhysicalDevice, format: VkFormat, type: VkImageType, samples: VkSampleCountFlagBits, usage: VkImageUsageFlags, tiling: VkImageTiling) -> [] VkSparseImageFormatProperties {
    count: u32;
    vkGetPhysicalDeviceSparseImageFormatProperties(physicalDevice, format, type, samples, usage, tiling, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageFormatProperties, initialized = false);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceSparseImageFormatProperties(physicalDevice, format, type, samples, usage, tiling, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkEnumeratePhysicalDeviceGroups :: (instance: VkInstance) -> [] VkPhysicalDeviceGroupProperties, VkResult {
    count: u32;
    result := vkEnumeratePhysicalDeviceGroups(instance, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkPhysicalDeviceGroupProperties, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumeratePhysicalDeviceGroups(instance, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetImageSparseMemoryRequirements2 :: (device: VkDevice, pInfo: *VkImageSparseMemoryRequirementsInfo2) -> [] VkSparseImageMemoryRequirements2 {
    count: u32;
    vkGetImageSparseMemoryRequirements2(device, pInfo, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageMemoryRequirements2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetImageSparseMemoryRequirements2(device, pInfo, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceQueueFamilyProperties2 :: (physicalDevice: VkPhysicalDevice) -> [] VkQueueFamilyProperties2 {
    count: u32;
    vkGetPhysicalDeviceQueueFamilyProperties2(physicalDevice, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkQueueFamilyProperties2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceQueueFamilyProperties2(physicalDevice, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceSparseImageFormatProperties2 :: (physicalDevice: VkPhysicalDevice, pFormatInfo: *VkPhysicalDeviceSparseImageFormatInfo2) -> [] VkSparseImageFormatProperties2 {
    count: u32;
    vkGetPhysicalDeviceSparseImageFormatProperties2(physicalDevice, pFormatInfo, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageFormatProperties2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceSparseImageFormatProperties2(physicalDevice, pFormatInfo, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceSurfaceFormatsKHR :: (physicalDevice: VkPhysicalDevice, surface: VkSurfaceKHR) -> [] VkSurfaceFormatKHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceSurfaceFormatsKHR(physicalDevice, surface, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkSurfaceFormatKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceSurfaceFormatsKHR(physicalDevice, surface, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceSurfacePresentModesKHR :: (physicalDevice: VkPhysicalDevice, surface: VkSurfaceKHR) -> [] VkPresentModeKHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceSurfacePresentModesKHR(physicalDevice, surface, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkPresentModeKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceSurfacePresentModesKHR(physicalDevice, surface, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetSwapchainImagesKHR :: (device: VkDevice, swapchain: VkSwapchainKHR) -> [] VkImage, VkResult {
    count: u32;
    result := vkGetSwapchainImagesKHR(device, swapchain, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkImage, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetSwapchainImagesKHR(device, swapchain, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDevicePresentRectanglesKHR :: (physicalDevice: VkPhysicalDevice, surface: VkSurfaceKHR) -> [] VkRect2D, VkResult {
    count: u32;
    result := vkGetPhysicalDevicePresentRectanglesKHR(physicalDevice, surface, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkRect2D, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDevicePresentRectanglesKHR(physicalDevice, surface, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceDisplayPropertiesKHR :: (physicalDevice: VkPhysicalDevice) -> [] VkDisplayPropertiesKHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceDisplayPropertiesKHR(physicalDevice, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayPropertiesKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceDisplayPropertiesKHR(physicalDevice, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceDisplayPlanePropertiesKHR :: (physicalDevice: VkPhysicalDevice) -> [] VkDisplayPlanePropertiesKHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceDisplayPlanePropertiesKHR(physicalDevice, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayPlanePropertiesKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceDisplayPlanePropertiesKHR(physicalDevice, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetDisplayPlaneSupportedDisplaysKHR :: (physicalDevice: VkPhysicalDevice, planeIndex: u32) -> [] VkDisplayKHR, VkResult {
    count: u32;
    result := vkGetDisplayPlaneSupportedDisplaysKHR(physicalDevice, planeIndex, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetDisplayPlaneSupportedDisplaysKHR(physicalDevice, planeIndex, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetDisplayModePropertiesKHR :: (physicalDevice: VkPhysicalDevice, display: VkDisplayKHR) -> [] VkDisplayModePropertiesKHR, VkResult {
    count: u32;
    result := vkGetDisplayModePropertiesKHR(physicalDevice, display, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayModePropertiesKHR, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetDisplayModePropertiesKHR(physicalDevice, display, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceQueueFamilyProperties2KHR :: (physicalDevice: VkPhysicalDevice) -> [] VkQueueFamilyProperties2 {
    count: u32;
    vkGetPhysicalDeviceQueueFamilyProperties2KHR(physicalDevice, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkQueueFamilyProperties2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceQueueFamilyProperties2KHR(physicalDevice, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceSparseImageFormatProperties2KHR :: (physicalDevice: VkPhysicalDevice, pFormatInfo: *VkPhysicalDeviceSparseImageFormatInfo2) -> [] VkSparseImageFormatProperties2 {
    count: u32;
    vkGetPhysicalDeviceSparseImageFormatProperties2KHR(physicalDevice, pFormatInfo, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageFormatProperties2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetPhysicalDeviceSparseImageFormatProperties2KHR(physicalDevice, pFormatInfo, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkEnumeratePhysicalDeviceGroupsKHR :: (instance: VkInstance) -> [] VkPhysicalDeviceGroupProperties, VkResult {
    count: u32;
    result := vkEnumeratePhysicalDeviceGroupsKHR(instance, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkPhysicalDeviceGroupProperties, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkEnumeratePhysicalDeviceGroupsKHR(instance, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceDisplayProperties2KHR :: (physicalDevice: VkPhysicalDevice) -> [] VkDisplayProperties2KHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceDisplayProperties2KHR(physicalDevice, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayProperties2KHR, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceDisplayProperties2KHR(physicalDevice, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetPhysicalDeviceDisplayPlaneProperties2KHR :: (physicalDevice: VkPhysicalDevice) -> [] VkDisplayPlaneProperties2KHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceDisplayPlaneProperties2KHR(physicalDevice, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayPlaneProperties2KHR, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceDisplayPlaneProperties2KHR(physicalDevice, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetDisplayModeProperties2KHR :: (physicalDevice: VkPhysicalDevice, display: VkDisplayKHR) -> [] VkDisplayModeProperties2KHR, VkResult {
    count: u32;
    result := vkGetDisplayModeProperties2KHR(physicalDevice, display, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkDisplayModeProperties2KHR, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetDisplayModeProperties2KHR(physicalDevice, display, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetImageSparseMemoryRequirements2KHR :: (device: VkDevice, pInfo: *VkImageSparseMemoryRequirementsInfo2) -> [] VkSparseImageMemoryRequirements2 {
    count: u32;
    vkGetImageSparseMemoryRequirements2KHR(device, pInfo, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkSparseImageMemoryRequirements2, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetImageSparseMemoryRequirements2KHR(device, pInfo, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPastPresentationTimingGOOGLE :: (device: VkDevice, swapchain: VkSwapchainKHR) -> [] VkPastPresentationTimingGOOGLE, VkResult {
    count: u32;
    result := vkGetPastPresentationTimingGOOGLE(device, swapchain, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkPastPresentationTimingGOOGLE, initialized = false);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPastPresentationTimingGOOGLE(device, swapchain, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}

vkGetQueueCheckpointDataNV :: (queue: VkQueue) -> [] VkCheckpointDataNV {
    count: u32;
    vkGetQueueCheckpointDataNV(queue, *count, null);
    if count == 0 return .[];
    data, allocated := allocate_vulkan_array(count, VkCheckpointDataNV, initialized = true);
    if !allocated return .[];
    reserved := count;
    written := reserved;
    vkGetQueueCheckpointDataNV(queue, *written, data.data);
    return finish_vulkan_array(*data, reserved, written);
}

vkGetPhysicalDeviceSurfaceFormats2KHR :: (physicalDevice: VkPhysicalDevice, pSurfaceInfo: *VkPhysicalDeviceSurfaceInfo2KHR) -> [] VkSurfaceFormat2KHR, VkResult {
    count: u32;
    result := vkGetPhysicalDeviceSurfaceFormats2KHR(physicalDevice, pSurfaceInfo, *count, null);
    if result != .SUCCESS || count == 0 return .[], result;
    data, allocated := allocate_vulkan_array(count, VkSurfaceFormat2KHR, initialized = true);
    if !allocated return .[], .ERROR_OUT_OF_HOST_MEMORY;
    reserved := count;
    written := reserved;
    result = vkGetPhysicalDeviceSurfaceFormats2KHR(physicalDevice, pSurfaceInfo, *written, data.data);
    if result != .SUCCESS && result != .INCOMPLETE {
        discard_vulkan_array(*data);
        return .[], result;
    }
    return finish_vulkan_array(*data, reserved, written), result;
}
