vulkan_check_result_array :: (command: u32, data: []$T, result: VkResult) -> bool {
    valid := data.count == 1 && result == .INCOMPLETE;
    if valid {
        valid = vulkan_fixture_validate(
            command,
            cast(*void) data.data,
            cast(u32) data.count,
            cast(u64) size_of(T)
        ) != 0;
    }
    array_free(data);
    return valid;
}

vulkan_check_void_array :: (command: u32, data: []$T) -> bool {
    valid := data.count == 1;
    if valid {
        valid = vulkan_fixture_validate(
            command,
            cast(*void) data.data,
            cast(u32) data.count,
            cast(u64) size_of(T)
        ) != 0;
    }
    array_free(data);
    return valid;
}

vulkan_verify_layout_counter_control :: () -> bool {
    if !vulkan_check_generated_layouts() return false;
    FIRST_RECORD_ALIGNMENT_INDEX :: 1;
    vulkan_fixture_corrupt_layout_value(FIRST_RECORD_ALIGNMENT_INDEX, 1);
    rejects_wrong_alignment := !vulkan_check_generated_layouts();
    vulkan_fixture_corrupt_layout_value(vulkan_fixture_layout_count(), 0);
    return rejects_wrong_alignment && vulkan_check_generated_layouts();
}

vulkan_verify_all_array_helpers :: () -> bool {
    vulkan_fixture_set_mode(0);
    valid := true;

    data_0, result_0 := vkEnumeratePhysicalDevices(null);
    valid = vulkan_check_result_array(0, data_0, result_0) && valid;
    data_1 := vkGetPhysicalDeviceQueueFamilyProperties(null);
    valid = vulkan_check_void_array(1, data_1) && valid;
    data_2, result_2 := vkEnumerateInstanceExtensionProperties(null);
    valid = vulkan_check_result_array(2, data_2, result_2) && valid;
    data_3, result_3 := vkEnumerateDeviceExtensionProperties(null, null);
    valid = vulkan_check_result_array(3, data_3, result_3) && valid;
    data_4, result_4 := vkEnumerateInstanceLayerProperties();
    valid = vulkan_check_result_array(4, data_4, result_4) && valid;
    data_5, result_5 := vkEnumerateDeviceLayerProperties(null);
    valid = vulkan_check_result_array(5, data_5, result_5) && valid;
    data_6 := vkGetImageSparseMemoryRequirements(null, null);
    valid = vulkan_check_void_array(6, data_6) && valid;
    data_7 := vkGetPhysicalDeviceSparseImageFormatProperties(null, cast(VkFormat) 37, cast(VkImageType) 0, cast(VkSampleCountFlagBits) 1, cast(VkImageUsageFlags) 1, cast(VkImageTiling) 0);
    valid = vulkan_check_void_array(7, data_7) && valid;
    data_8, result_8 := vkEnumeratePhysicalDeviceGroups(null);
    valid = vulkan_check_result_array(8, data_8, result_8) && valid;
    data_9 := vkGetImageSparseMemoryRequirements2(null, null);
    valid = vulkan_check_void_array(9, data_9) && valid;
    data_10 := vkGetPhysicalDeviceQueueFamilyProperties2(null);
    valid = vulkan_check_void_array(10, data_10) && valid;
    data_11 := vkGetPhysicalDeviceSparseImageFormatProperties2(null, null);
    valid = vulkan_check_void_array(11, data_11) && valid;
    data_12, result_12 := vkGetPhysicalDeviceSurfaceFormatsKHR(null, null);
    valid = vulkan_check_result_array(12, data_12, result_12) && valid;
    data_13, result_13 := vkGetPhysicalDeviceSurfacePresentModesKHR(null, null);
    valid = vulkan_check_result_array(13, data_13, result_13) && valid;
    data_14, result_14 := vkGetSwapchainImagesKHR(null, null);
    valid = vulkan_check_result_array(14, data_14, result_14) && valid;
    data_15, result_15 := vkGetPhysicalDevicePresentRectanglesKHR(null, null);
    valid = vulkan_check_result_array(15, data_15, result_15) && valid;
    data_16, result_16 := vkGetPhysicalDeviceDisplayPropertiesKHR(null);
    valid = vulkan_check_result_array(16, data_16, result_16) && valid;
    data_17, result_17 := vkGetPhysicalDeviceDisplayPlanePropertiesKHR(null);
    valid = vulkan_check_result_array(17, data_17, result_17) && valid;
    data_18, result_18 := vkGetDisplayPlaneSupportedDisplaysKHR(null, 7);
    valid = vulkan_check_result_array(18, data_18, result_18) && valid;
    data_19, result_19 := vkGetDisplayModePropertiesKHR(null, null);
    valid = vulkan_check_result_array(19, data_19, result_19) && valid;
    data_20 := vkGetPhysicalDeviceQueueFamilyProperties2KHR(null);
    valid = vulkan_check_void_array(20, data_20) && valid;
    data_21 := vkGetPhysicalDeviceSparseImageFormatProperties2KHR(null, null);
    valid = vulkan_check_void_array(21, data_21) && valid;
    data_22, result_22 := vkEnumeratePhysicalDeviceGroupsKHR(null);
    valid = vulkan_check_result_array(22, data_22, result_22) && valid;
    data_23, result_23 := vkGetPhysicalDeviceDisplayProperties2KHR(null);
    valid = vulkan_check_result_array(23, data_23, result_23) && valid;
    data_24, result_24 := vkGetPhysicalDeviceDisplayPlaneProperties2KHR(null);
    valid = vulkan_check_result_array(24, data_24, result_24) && valid;
    data_25, result_25 := vkGetDisplayModeProperties2KHR(null, null);
    valid = vulkan_check_result_array(25, data_25, result_25) && valid;
    data_26 := vkGetImageSparseMemoryRequirements2KHR(null, null);
    valid = vulkan_check_void_array(26, data_26) && valid;
    data_27, result_27 := vkGetPastPresentationTimingGOOGLE(null, null);
    valid = vulkan_check_result_array(27, data_27, result_27) && valid;
    data_28 := vkGetQueueCheckpointDataNV(null);
    valid = vulkan_check_void_array(28, data_28) && valid;
    data_29, result_29 := vkGetPhysicalDeviceSurfaceFormats2KHR(null, null);
    valid = vulkan_check_result_array(29, data_29, result_29) && valid;

    if !vulkan_fixture_inputs_valid() valid = false;
    for command: 0..29 {
        if vulkan_fixture_call_count(cast(u32) command) != 2 valid = false;
    }
    return valid;
}

vulkan_verify_root_helpers :: () -> bool {
    if VK_HEADER_VERSION != 85 return false;
    if VK_MAKE_VERSION(1, 2, 3) != 0x0040_2003 return false;
    if VK_VERSION_MAJOR(VK_MAKE_VERSION(1, 2, 3)) != 1 return false;
    if VK_VERSION_MINOR(VK_MAKE_VERSION(1, 2, 3)) != 2 return false;
    if VK_VERSION_PATCH(VK_MAKE_VERSION(1, 2, 3)) != 3 return false;

    api_version := VK_MAKE_API_VERSION(1, 1, 2, 3);
    if api_version != 0x2040_2003 return false;
    if VK_API_VERSION_VARIANT(api_version) != 1 return false;
    if VK_API_VERSION_MAJOR(api_version) != 1 return false;
    if VK_API_VERSION_MINOR(api_version) != 2 return false;
    if VK_API_VERSION_PATCH(api_version) != 3 return false;

    decoded := vk_unmake_version(VK_MAKE_VERSION(1, 2, 3));
    if decoded.major != 1 || decoded.minor != 2 || decoded.patch != 3 return false;
    if VK_API_VERSION_1_0 != VK_MAKE_API_VERSION(0, 1, 0, 0) return false;
    if VK_API_VERSION_1_1 != VK_MAKE_API_VERSION(0, 1, 1, 0) return false;
    if VK_API_VERSION_1_2 != VK_MAKE_API_VERSION(0, 1, 2, 0) return false;
    if VK_HEADER_VERSION_COMPLETE != VK_MAKE_API_VERSION(0, 1, 1, 85) return false;

    if VK_TRUE != cast(VkBool32) 1 || VK_FALSE != cast(VkBool32) 0 return false;
    if VK_ATTACHMENT_UNUSED != 0xffff_ffff || VK_QUEUE_FAMILY_IGNORED != 0xffff_ffff return false;
    if VK_QUEUE_FAMILY_EXTERNAL != 0xffff_fffe || VK_QUEUE_FAMILY_FOREIGN_EXT != 0xffff_fffd return false;
    if VK_REMAINING_ARRAY_LAYERS != 0xffff_ffff || VK_REMAINING_MIP_LEVELS != 0xffff_ffff return false;
    if VK_SUBPASS_EXTERNAL != 0xffff_ffff || VK_WHOLE_SIZE != 0xffff_ffff_ffff_ffff return false;
    if type_of(VK_QUEUE_FAMILY_FOREIGN_EXT) != u32 return false;
    return true;
}

Vulkan_Test_Allocator_State :: struct {
    allocations: u32;
    resizes: u32;
    frees: u32;
    fail_allocation: bool;
}

vulkan_test_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    state := cast(*Vulkan_Test_Allocator_State) allocator_data;
    if mode == .ALLOCATE {
        state.allocations += 1;
        if state.fail_allocation return null;
    } else if mode == .RESIZE {
        state.resizes += 1;
    } else if mode == .FREE {
        state.frees += 1;
    }
    return default_allocator_proc(mode, size, old_size, old_memory, null);
}

vulkan_verify_array_failure_contract :: () -> bool {
    state: Vulkan_Test_Allocator_State;
    push_context,defer_pop context;
    context.allocator = .{proc = vulkan_test_allocator, data = *state};

    vulkan_fixture_set_mode(1);
    zero_data, zero_result := vkEnumeratePhysicalDevices(null);
    if zero_data.count || zero_result != .SUCCESS || vulkan_fixture_call_count(0) != 1 return false;
    if state.allocations != 0 || state.frees != 0 || state.resizes != 0 return false;
    void_zero_data := vkGetPhysicalDeviceQueueFamilyProperties(null);
    if void_zero_data.count || vulkan_fixture_call_count(1) != 1 return false;
    if state.allocations != 0 || state.frees != 0 || state.resizes != 0 return false;

    vulkan_fixture_set_mode(2);
    query_error_data, query_error := vkEnumeratePhysicalDevices(null);
    if query_error_data.count || query_error != .ERROR_DEVICE_LOST || vulkan_fixture_call_count(0) != 1 return false;
    if state.allocations != 0 || state.frees != 0 || state.resizes != 0 return false;

    vulkan_fixture_set_mode(5);
    growth_data, growth_result := vkEnumeratePhysicalDevices(null);
    if growth_data.count != 1 || growth_result != .INCOMPLETE || vulkan_fixture_call_count(0) != 2 return false;
    growth_valid := vulkan_fixture_validate(
        0,
        cast(*void) growth_data.data,
        cast(u32) growth_data.count,
        cast(u64) size_of(VkPhysicalDevice)
    ) != 0;
    array_free(growth_data);
    if !growth_valid return false;
    if state.allocations != 1 || state.frees != 1 || state.resizes != 0 return false;

    state = .{};
    state.fail_allocation = true;
    vulkan_fixture_set_mode(0);
    oom_data, oom_result := vkEnumeratePhysicalDevices(null);
    if oom_data.count || oom_result != .ERROR_OUT_OF_HOST_MEMORY return false;
    if state.allocations != 1 || state.frees != 0 || state.resizes != 0 return false;
    if vulkan_fixture_call_count(0) != 1 return false;

    state = .{};
    state.fail_allocation = true;
    vulkan_fixture_set_mode(0);
    void_oom_data := vkGetPhysicalDeviceQueueFamilyProperties(null);
    if void_oom_data.count || vulkan_fixture_call_count(1) != 1 return false;
    if state.allocations != 1 || state.frees != 0 || state.resizes != 0 return false;

    state = .{};
    vulkan_fixture_set_mode(3);
    fill_error_data, fill_error := vkEnumeratePhysicalDevices(null);
    if fill_error_data.count || fill_error != .ERROR_DEVICE_LOST return false;
    if state.allocations != 1 || state.frees != 1 || state.resizes != 0 return false;
    if vulkan_fixture_call_count(0) != 2 return false;

    state = .{};
    vulkan_fixture_set_mode(4);
    fill_zero_data, fill_zero_result := vkEnumeratePhysicalDevices(null);
    if fill_zero_data.count || fill_zero_result != .SUCCESS return false;
    if state.allocations != 1 || state.frees != 1 || state.resizes != 0 return false;
    if vulkan_fixture_call_count(0) != 2 return false;

    return true;
}
