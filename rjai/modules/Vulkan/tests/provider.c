#include "vulkan.h"
#include "provider_fixture.h"

#include <stddef.h>
#include <string.h>

static enum Fixture_Mode fixture_mode;
static uint32_t fixture_calls[FIXTURE_COMMAND_COUNT];
static uint32_t fixture_input_errors;
static uint32_t fixture_tags[FIXTURE_COMMAND_COUNT];
static size_t fixture_next_offsets[FIXTURE_COMMAND_COUNT];
static uint64_t fixture_layout_fault_index = UINT64_MAX;
static uint64_t fixture_layout_fault_delta;

void vulkan_fixture_set_mode(int32_t mode) {
    fixture_mode = (enum Fixture_Mode)mode;
    memset(fixture_calls, 0, sizeof(fixture_calls));
    memset(fixture_tags, 0, sizeof(fixture_tags));
    memset(fixture_next_offsets, 0xff, sizeof(fixture_next_offsets));
    fixture_input_errors = 0;
    fixture_layout_fault_index = UINT64_MAX;
    fixture_layout_fault_delta = 0;
}

uint32_t vulkan_fixture_call_count(uint32_t command) {
    return command < FIXTURE_COMMAND_COUNT ? fixture_calls[command] : UINT32_MAX;
}

uint32_t vulkan_fixture_inputs_valid(void) {
    return fixture_input_errors == 0;
}

static uint32_t query_count(void) {
    if (fixture_mode == FIXTURE_QUERY_ZERO) return 0;
    if (fixture_mode == FIXTURE_GROWTH) return 1;
    return 3;
}

static void inspect_output_inputs(
    uint32_t command,
    uint32_t capacity,
    void *output,
    size_t element_size,
    uint32_t s_type,
    size_t p_next_offset
) {
    fixture_tags[command] = s_type;
    fixture_next_offsets[command] = p_next_offset;
    if (!s_type) return;

    const uint8_t *bytes = (const uint8_t *)output;
    for (uint32_t index = 0; index < capacity; index++) {
        const uint8_t *element = bytes + index * element_size;
        uint32_t actual_s_type;
        const void *actual_p_next;
        memcpy(&actual_s_type, element, sizeof(actual_s_type));
        memcpy(&actual_p_next, element + p_next_offset, sizeof(actual_p_next));
        if (actual_s_type != s_type || actual_p_next != NULL) {
            fixture_input_errors |= 1u << (command % 32);
        }
    }
}

static void write_output(
    uint32_t command,
    uint32_t written,
    void *output,
    size_t element_size,
    uint32_t s_type,
    size_t p_next_offset
) {
    uint8_t pattern = (uint8_t)(0x40u + command);
    uint8_t *bytes = (uint8_t *)output;
    for (uint32_t index = 0; index < written; index++) {
        uint8_t *element = bytes + index * element_size;
        memset(element, pattern, element_size);
        if (s_type) {
            memcpy(element, &s_type, sizeof(s_type));
            const void *null_pointer = NULL;
            memcpy(element + p_next_offset, &null_pointer, sizeof(null_pointer));
        }
    }
}

static VkResult fill_result(
    uint32_t command,
    uint32_t *count,
    void *output,
    size_t element_size,
    uint32_t s_type,
    size_t p_next_offset
) {
    fixture_calls[command]++;
    if (!output) {
        if (fixture_mode == FIXTURE_QUERY_ERROR) return VK_ERROR_DEVICE_LOST;
        *count = query_count();
        return VK_SUCCESS;
    }

    uint32_t capacity = *count;
    inspect_output_inputs(command, capacity, output, element_size, s_type, p_next_offset);
    if (fixture_mode == FIXTURE_FILL_ZERO) {
        *count = 0;
        return VK_SUCCESS;
    }

    uint32_t written = capacity ? 1 : 0;
    write_output(command, written, output, element_size, s_type, p_next_offset);
    *count = fixture_mode == FIXTURE_GROWTH ? capacity : written;
    if (fixture_mode == FIXTURE_FILL_ERROR) return VK_ERROR_DEVICE_LOST;
    return VK_INCOMPLETE;
}

static void fill_void(
    uint32_t command,
    uint32_t *count,
    void *output,
    size_t element_size,
    uint32_t s_type,
    size_t p_next_offset
) {
    fixture_calls[command]++;
    if (!output) {
        *count = query_count();
        return;
    }

    uint32_t capacity = *count;
    inspect_output_inputs(command, capacity, output, element_size, s_type, p_next_offset);
    if (fixture_mode == FIXTURE_FILL_ZERO) {
        *count = 0;
        return;
    }
    uint32_t written = capacity ? 1 : 0;
    write_output(command, written, output, element_size, s_type, p_next_offset);
    *count = fixture_mode == FIXTURE_GROWTH ? capacity : written;
}

static void record_sparse_format_inputs(
    uint32_t command,
    VkPhysicalDevice physical_device,
    VkFormat format,
    VkImageType type,
    VkSampleCountFlagBits samples,
    VkImageUsageFlags usage,
    VkImageTiling tiling
) {
    if (physical_device != NULL || format != (VkFormat)37 || type != (VkImageType)0
        || samples != (VkSampleCountFlagBits)1 || usage != (VkImageUsageFlags)1
        || tiling != (VkImageTiling)0) {
        fixture_input_errors |= 1u << (command % 32);
    }
}

static void record_plane_display_inputs(
    VkPhysicalDevice physical_device,
    uint32_t plane_index
) {
    if (physical_device != NULL || plane_index != 7) {
        fixture_input_errors |= 1u << (FIXTURE_PLANE_DISPLAYS % 32);
    }
}

#include "vulkan_fixture_oracle.inc"

uint64_t vulkan_fixture_layout_count(void) {
    return sizeof(vulkan_layout_values) / sizeof(vulkan_layout_values[0]);
}

uint64_t vulkan_fixture_expected_layout_count(void) {
    return VULKAN_LAYOUT_VALUE_MANIFEST_COUNT;
}

uint64_t vulkan_fixture_layout_value(uint64_t index) {
    if (index >= vulkan_fixture_layout_count()) return UINT64_MAX;
    if (index == fixture_layout_fault_index) {
        return vulkan_layout_values[index] + fixture_layout_fault_delta;
    }
    return vulkan_layout_values[index];
}

void vulkan_fixture_corrupt_layout_value(uint64_t index, uint64_t delta) {
    fixture_layout_fault_index = index;
    fixture_layout_fault_delta = delta;
}

uint64_t vulkan_fixture_enum_count(void) {
    return sizeof(vulkan_enum_values) / sizeof(vulkan_enum_values[0]);
}

int64_t vulkan_fixture_enum_value(uint64_t index) {
    if (index >= vulkan_fixture_enum_count()) return INT64_MIN;
    return vulkan_enum_values[index];
}

uint32_t vulkan_fixture_validate(uint32_t command, const void *output, uint32_t count, uint64_t stride) {
    if (command >= FIXTURE_COMMAND_COUNT || !output || !count) return 0;
    const uint8_t *bytes = (const uint8_t *)output;
    uint8_t pattern = (uint8_t)(0x40u + command);
    uint32_t s_type = fixture_tags[command];
    size_t p_next_offset = fixture_next_offsets[command];
    for (uint32_t index = 0; index < count; index++) {
        const uint8_t *element = bytes + index * stride;
        for (uint64_t offset = 0; offset < stride; offset++) {
            uint8_t expected = pattern;
            if (s_type && offset < sizeof(s_type)) {
                expected = ((const uint8_t *)&s_type)[offset];
            } else if (s_type && offset >= p_next_offset && offset < p_next_offset + sizeof(void *)) {
                expected = 0;
            }
            if (element[offset] != expected) return 0;
        }
    }
    return 1;
}

VkResult VKAPI_CALL vkEnumeratePhysicalDevices(
    VkInstance instance,
    uint32_t *pPhysicalDeviceCount,
    VkPhysicalDevice *pPhysicalDevices
) {
    (void)instance;
    return fill_result(FIXTURE_ENUMERATE_PHYSICAL_DEVICES, pPhysicalDeviceCount, pPhysicalDevices,
                       sizeof(*pPhysicalDevices), 0, SIZE_MAX);
}

void VKAPI_CALL vkGetPhysicalDeviceQueueFamilyProperties(
    VkPhysicalDevice physicalDevice,
    uint32_t *pQueueFamilyPropertyCount,
    VkQueueFamilyProperties *pQueueFamilyProperties
) {
    (void)physicalDevice;
    fill_void(FIXTURE_QUEUE_FAMILY_PROPERTIES, pQueueFamilyPropertyCount, pQueueFamilyProperties,
              sizeof(*pQueueFamilyProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkEnumerateInstanceExtensionProperties(
    const char *pLayerName,
    uint32_t *pPropertyCount,
    VkExtensionProperties *pProperties
) {
    (void)pLayerName;
    return fill_result(FIXTURE_INSTANCE_EXTENSIONS, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkEnumerateDeviceExtensionProperties(
    VkPhysicalDevice physicalDevice,
    const char *pLayerName,
    uint32_t *pPropertyCount,
    VkExtensionProperties *pProperties
) {
    (void)physicalDevice;
    (void)pLayerName;
    return fill_result(FIXTURE_DEVICE_EXTENSIONS, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkEnumerateInstanceLayerProperties(
    uint32_t *pPropertyCount,
    VkLayerProperties *pProperties
) {
    return fill_result(FIXTURE_INSTANCE_LAYERS, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkEnumerateDeviceLayerProperties(
    VkPhysicalDevice physicalDevice,
    uint32_t *pPropertyCount,
    VkLayerProperties *pProperties
) {
    (void)physicalDevice;
    return fill_result(FIXTURE_DEVICE_LAYERS, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

void VKAPI_CALL vkGetImageSparseMemoryRequirements(
    VkDevice device,
    VkImage image,
    uint32_t *pSparseMemoryRequirementCount,
    VkSparseImageMemoryRequirements *pSparseMemoryRequirements
) {
    (void)device;
    (void)image;
    fill_void(FIXTURE_IMAGE_SPARSE_REQUIREMENTS, pSparseMemoryRequirementCount,
              pSparseMemoryRequirements, sizeof(*pSparseMemoryRequirements), 0, SIZE_MAX);
}

void VKAPI_CALL vkGetPhysicalDeviceSparseImageFormatProperties(
    VkPhysicalDevice physicalDevice,
    VkFormat format,
    VkImageType type,
    VkSampleCountFlagBits samples,
    VkImageUsageFlags usage,
    VkImageTiling tiling,
    uint32_t *pPropertyCount,
    VkSparseImageFormatProperties *pProperties
) {
    record_sparse_format_inputs(FIXTURE_SPARSE_FORMAT_PROPERTIES, physicalDevice,
                                format, type, samples, usage, tiling);
    fill_void(FIXTURE_SPARSE_FORMAT_PROPERTIES, pPropertyCount, pProperties,
              sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkEnumeratePhysicalDeviceGroups(
    VkInstance instance,
    uint32_t *pPhysicalDeviceGroupCount,
    VkPhysicalDeviceGroupProperties *pPhysicalDeviceGroupProperties
) {
    (void)instance;
    return fill_result(FIXTURE_PHYSICAL_DEVICE_GROUPS, pPhysicalDeviceGroupCount,
                       pPhysicalDeviceGroupProperties, sizeof(*pPhysicalDeviceGroupProperties),
                       VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_GROUP_PROPERTIES,
                       offsetof(VkPhysicalDeviceGroupProperties, pNext));
}

void VKAPI_CALL vkGetImageSparseMemoryRequirements2(
    VkDevice device,
    const VkImageSparseMemoryRequirementsInfo2 *pInfo,
    uint32_t *pSparseMemoryRequirementCount,
    VkSparseImageMemoryRequirements2 *pSparseMemoryRequirements
) {
    (void)device;
    (void)pInfo;
    fill_void(FIXTURE_IMAGE_SPARSE_REQUIREMENTS2, pSparseMemoryRequirementCount,
              pSparseMemoryRequirements, sizeof(*pSparseMemoryRequirements),
              VK_STRUCTURE_TYPE_SPARSE_IMAGE_MEMORY_REQUIREMENTS_2,
              offsetof(VkSparseImageMemoryRequirements2, pNext));
}

void VKAPI_CALL vkGetPhysicalDeviceQueueFamilyProperties2(
    VkPhysicalDevice physicalDevice,
    uint32_t *pQueueFamilyPropertyCount,
    VkQueueFamilyProperties2 *pQueueFamilyProperties
) {
    (void)physicalDevice;
    fill_void(FIXTURE_QUEUE_FAMILY_PROPERTIES2, pQueueFamilyPropertyCount,
              pQueueFamilyProperties, sizeof(*pQueueFamilyProperties),
              VK_STRUCTURE_TYPE_QUEUE_FAMILY_PROPERTIES_2,
              offsetof(VkQueueFamilyProperties2, pNext));
}

void VKAPI_CALL vkGetPhysicalDeviceSparseImageFormatProperties2(
    VkPhysicalDevice physicalDevice,
    const VkPhysicalDeviceSparseImageFormatInfo2 *pFormatInfo,
    uint32_t *pPropertyCount,
    VkSparseImageFormatProperties2 *pProperties
) {
    (void)physicalDevice;
    (void)pFormatInfo;
    fill_void(FIXTURE_SPARSE_FORMAT_PROPERTIES2, pPropertyCount, pProperties,
              sizeof(*pProperties), VK_STRUCTURE_TYPE_SPARSE_IMAGE_FORMAT_PROPERTIES_2,
              offsetof(VkSparseImageFormatProperties2, pNext));
}

VkResult VKAPI_CALL vkGetPhysicalDeviceSurfaceFormatsKHR(
    VkPhysicalDevice physicalDevice,
    VkSurfaceKHR surface,
    uint32_t *pSurfaceFormatCount,
    VkSurfaceFormatKHR *pSurfaceFormats
) {
    (void)physicalDevice;
    (void)surface;
    return fill_result(FIXTURE_SURFACE_FORMATS, pSurfaceFormatCount, pSurfaceFormats,
                       sizeof(*pSurfaceFormats), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetPhysicalDeviceSurfacePresentModesKHR(
    VkPhysicalDevice physicalDevice,
    VkSurfaceKHR surface,
    uint32_t *pPresentModeCount,
    VkPresentModeKHR *pPresentModes
) {
    (void)physicalDevice;
    (void)surface;
    return fill_result(FIXTURE_PRESENT_MODES, pPresentModeCount, pPresentModes,
                       sizeof(*pPresentModes), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetSwapchainImagesKHR(
    VkDevice device,
    VkSwapchainKHR swapchain,
    uint32_t *pSwapchainImageCount,
    VkImage *pSwapchainImages
) {
    (void)device;
    (void)swapchain;
    return fill_result(FIXTURE_SWAPCHAIN_IMAGES, pSwapchainImageCount, pSwapchainImages,
                       sizeof(*pSwapchainImages), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetPhysicalDevicePresentRectanglesKHR(
    VkPhysicalDevice physicalDevice,
    VkSurfaceKHR surface,
    uint32_t *pRectCount,
    VkRect2D *pRects
) {
    (void)physicalDevice;
    (void)surface;
    return fill_result(FIXTURE_PRESENT_RECTANGLES, pRectCount, pRects,
                       sizeof(*pRects), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetPhysicalDeviceDisplayPropertiesKHR(
    VkPhysicalDevice physicalDevice,
    uint32_t *pPropertyCount,
    VkDisplayPropertiesKHR *pProperties
) {
    (void)physicalDevice;
    return fill_result(FIXTURE_DISPLAY_PROPERTIES, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetPhysicalDeviceDisplayPlanePropertiesKHR(
    VkPhysicalDevice physicalDevice,
    uint32_t *pPropertyCount,
    VkDisplayPlanePropertiesKHR *pProperties
) {
    (void)physicalDevice;
    return fill_result(FIXTURE_DISPLAY_PLANE_PROPERTIES, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetDisplayPlaneSupportedDisplaysKHR(
    VkPhysicalDevice physicalDevice,
    uint32_t planeIndex,
    uint32_t *pDisplayCount,
    VkDisplayKHR *pDisplays
) {
    record_plane_display_inputs(physicalDevice, planeIndex);
    return fill_result(FIXTURE_PLANE_DISPLAYS, pDisplayCount, pDisplays,
                       sizeof(*pDisplays), 0, SIZE_MAX);
}

VkResult VKAPI_CALL vkGetDisplayModePropertiesKHR(
    VkPhysicalDevice physicalDevice,
    VkDisplayKHR display,
    uint32_t *pPropertyCount,
    VkDisplayModePropertiesKHR *pProperties
) {
    (void)physicalDevice;
    (void)display;
    return fill_result(FIXTURE_DISPLAY_MODE_PROPERTIES, pPropertyCount, pProperties,
                       sizeof(*pProperties), 0, SIZE_MAX);
}

void VKAPI_CALL vkGetPhysicalDeviceQueueFamilyProperties2KHR(
    VkPhysicalDevice physicalDevice,
    uint32_t *pQueueFamilyPropertyCount,
    VkQueueFamilyProperties2 *pQueueFamilyProperties
) {
    (void)physicalDevice;
    fill_void(FIXTURE_QUEUE_FAMILY_PROPERTIES2_KHR, pQueueFamilyPropertyCount,
              pQueueFamilyProperties, sizeof(*pQueueFamilyProperties),
              VK_STRUCTURE_TYPE_QUEUE_FAMILY_PROPERTIES_2,
              offsetof(VkQueueFamilyProperties2, pNext));
}

void VKAPI_CALL vkGetPhysicalDeviceSparseImageFormatProperties2KHR(
    VkPhysicalDevice physicalDevice,
    const VkPhysicalDeviceSparseImageFormatInfo2 *pFormatInfo,
    uint32_t *pPropertyCount,
    VkSparseImageFormatProperties2 *pProperties
) {
    (void)physicalDevice;
    (void)pFormatInfo;
    fill_void(FIXTURE_SPARSE_FORMAT_PROPERTIES2_KHR, pPropertyCount, pProperties,
              sizeof(*pProperties), VK_STRUCTURE_TYPE_SPARSE_IMAGE_FORMAT_PROPERTIES_2,
              offsetof(VkSparseImageFormatProperties2, pNext));
}

VkResult VKAPI_CALL vkEnumeratePhysicalDeviceGroupsKHR(
    VkInstance instance,
    uint32_t *pPhysicalDeviceGroupCount,
    VkPhysicalDeviceGroupProperties *pPhysicalDeviceGroupProperties
) {
    (void)instance;
    return fill_result(FIXTURE_PHYSICAL_DEVICE_GROUPS_KHR, pPhysicalDeviceGroupCount,
                       pPhysicalDeviceGroupProperties, sizeof(*pPhysicalDeviceGroupProperties),
                       VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_GROUP_PROPERTIES,
                       offsetof(VkPhysicalDeviceGroupProperties, pNext));
}

VkResult VKAPI_CALL vkGetPhysicalDeviceDisplayProperties2KHR(
    VkPhysicalDevice physicalDevice,
    uint32_t *pPropertyCount,
    VkDisplayProperties2KHR *pProperties
) {
    (void)physicalDevice;
    return fill_result(FIXTURE_DISPLAY_PROPERTIES2_KHR, pPropertyCount, pProperties,
                       sizeof(*pProperties), VK_STRUCTURE_TYPE_DISPLAY_PROPERTIES_2_KHR,
                       offsetof(VkDisplayProperties2KHR, pNext));
}

VkResult VKAPI_CALL vkGetPhysicalDeviceDisplayPlaneProperties2KHR(
    VkPhysicalDevice physicalDevice,
    uint32_t *pPropertyCount,
    VkDisplayPlaneProperties2KHR *pProperties
) {
    (void)physicalDevice;
    return fill_result(FIXTURE_DISPLAY_PLANE_PROPERTIES2_KHR, pPropertyCount, pProperties,
                       sizeof(*pProperties), VK_STRUCTURE_TYPE_DISPLAY_PLANE_PROPERTIES_2_KHR,
                       offsetof(VkDisplayPlaneProperties2KHR, pNext));
}

VkResult VKAPI_CALL vkGetDisplayModeProperties2KHR(
    VkPhysicalDevice physicalDevice,
    VkDisplayKHR display,
    uint32_t *pPropertyCount,
    VkDisplayModeProperties2KHR *pProperties
) {
    (void)physicalDevice;
    (void)display;
    return fill_result(FIXTURE_DISPLAY_MODE_PROPERTIES2_KHR, pPropertyCount, pProperties,
                       sizeof(*pProperties), VK_STRUCTURE_TYPE_DISPLAY_MODE_PROPERTIES_2_KHR,
                       offsetof(VkDisplayModeProperties2KHR, pNext));
}

void VKAPI_CALL vkGetImageSparseMemoryRequirements2KHR(
    VkDevice device,
    const VkImageSparseMemoryRequirementsInfo2 *pInfo,
    uint32_t *pSparseMemoryRequirementCount,
    VkSparseImageMemoryRequirements2 *pSparseMemoryRequirements
) {
    (void)device;
    (void)pInfo;
    fill_void(FIXTURE_IMAGE_SPARSE_REQUIREMENTS2_KHR, pSparseMemoryRequirementCount,
              pSparseMemoryRequirements, sizeof(*pSparseMemoryRequirements),
              VK_STRUCTURE_TYPE_SPARSE_IMAGE_MEMORY_REQUIREMENTS_2,
              offsetof(VkSparseImageMemoryRequirements2, pNext));
}

VkResult VKAPI_CALL vkGetPastPresentationTimingGOOGLE(
    VkDevice device,
    VkSwapchainKHR swapchain,
    uint32_t *pPresentationTimingCount,
    VkPastPresentationTimingGOOGLE *pPresentationTimings
) {
    (void)device;
    (void)swapchain;
    return fill_result(FIXTURE_PAST_PRESENTATION_TIMING, pPresentationTimingCount,
                       pPresentationTimings, sizeof(*pPresentationTimings), 0, SIZE_MAX);
}

void VKAPI_CALL vkGetQueueCheckpointDataNV(
    VkQueue queue,
    uint32_t *pCheckpointDataCount,
    VkCheckpointDataNV *pCheckpointData
) {
    (void)queue;
    fill_void(FIXTURE_QUEUE_CHECKPOINT_DATA, pCheckpointDataCount, pCheckpointData,
              sizeof(*pCheckpointData), VK_STRUCTURE_TYPE_CHECKPOINT_DATA_NV,
              offsetof(VkCheckpointDataNV, pNext));
}

VkResult VKAPI_CALL vkGetPhysicalDeviceSurfaceFormats2KHR(
    VkPhysicalDevice physicalDevice,
    const VkPhysicalDeviceSurfaceInfo2KHR *pSurfaceInfo,
    uint32_t *pSurfaceFormatCount,
    VkSurfaceFormat2KHR *pSurfaceFormats
) {
    (void)physicalDevice;
    (void)pSurfaceInfo;
    return fill_result(FIXTURE_SURFACE_FORMATS2, pSurfaceFormatCount, pSurfaceFormats,
                       sizeof(*pSurfaceFormats), VK_STRUCTURE_TYPE_SURFACE_FORMAT_2_KHR,
                       offsetof(VkSurfaceFormat2KHR, pNext));
}
