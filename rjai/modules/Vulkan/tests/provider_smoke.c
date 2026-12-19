#include "provider_fixture.h"
#include "vulkan.h"

#include <stddef.h>

#define CHECK_RESULT(ID, TYPE, QUERY, FILL) do { \
    uint32_t count = 0; \
    TYPE values[3] = {0}; \
    if ((QUERY) != VK_SUCCESS || count != 3) return 10 + (ID); \
    count = 3; \
    VkResult result = (FILL); \
    if (result != VK_INCOMPLETE || count != 1) return 50 + (ID); \
    if (!vulkan_fixture_validate((ID), values, count, sizeof(TYPE))) return 90 + (ID); \
} while (0)

#define CHECK_VOID(ID, TYPE, QUERY, FILL) do { \
    uint32_t count = 0; \
    TYPE values[3] = {0}; \
    (QUERY); \
    if (count != 3) return 10 + (ID); \
    count = 3; \
    (FILL); \
    if (count != 1) return 50 + (ID); \
    if (!vulkan_fixture_validate((ID), values, count, sizeof(TYPE))) return 90 + (ID); \
} while (0)

#define CHECK_TAGGED_RESULT(ID, TYPE, TAG, QUERY, FILL) do { \
    uint32_t count = 0; \
    TYPE values[3] = {0}; \
    for (size_t index = 0; index < 3; index++) { \
        values[index].sType = (TAG); \
        values[index].pNext = NULL; \
    } \
    if ((QUERY) != VK_SUCCESS || count != 3) return 10 + (ID); \
    count = 3; \
    VkResult result = (FILL); \
    if (result != VK_INCOMPLETE || count != 1) return 50 + (ID); \
    if (!vulkan_fixture_validate((ID), values, count, sizeof(TYPE))) return 90 + (ID); \
} while (0)

#define CHECK_TAGGED_VOID(ID, TYPE, TAG, QUERY, FILL) do { \
    uint32_t count = 0; \
    TYPE values[3] = {0}; \
    for (size_t index = 0; index < 3; index++) { \
        values[index].sType = (TAG); \
        values[index].pNext = NULL; \
    } \
    (QUERY); \
    if (count != 3) return 10 + (ID); \
    count = 3; \
    (FILL); \
    if (count != 1) return 50 + (ID); \
    if (!vulkan_fixture_validate((ID), values, count, sizeof(TYPE))) return 90 + (ID); \
} while (0)

int main(void) {
    VkPhysicalDevice physical_device = NULL;
    VkDevice device = NULL;
    VkInstance instance = NULL;
    VkImage image = NULL;
    VkSurfaceKHR surface = NULL;
    VkSwapchainKHR swapchain = NULL;
    VkDisplayKHR display = NULL;
    VkQueue queue = NULL;
    VkImageSparseMemoryRequirementsInfo2 sparse_info = {0};
    VkPhysicalDeviceSparseImageFormatInfo2 sparse_format_info = {0};
    VkPhysicalDeviceSurfaceInfo2KHR surface_info = {0};

    if (vulkan_fixture_layout_count() != vulkan_fixture_expected_layout_count()
        || vulkan_fixture_enum_count() != 1778) return 2;
    for (uint64_t index = 0; index < vulkan_fixture_layout_count(); index++) {
        if (vulkan_fixture_layout_value(index) == UINT64_MAX) return 3;
    }

    vulkan_fixture_set_mode(FIXTURE_NORMAL);
    uint32_t negative_count = 0;
    vkGetPhysicalDeviceSparseImageFormatProperties(
        physical_device, (VkFormat)36, (VkImageType)0, (VkSampleCountFlagBits)1,
        (VkImageUsageFlags)1, (VkImageTiling)0, &negative_count, NULL);
    if (vulkan_fixture_inputs_valid()) return 4;
    vulkan_fixture_set_mode(FIXTURE_NORMAL);
    negative_count = 0;
    vkGetDisplayPlaneSupportedDisplaysKHR(physical_device, 6, &negative_count, NULL);
    if (vulkan_fixture_inputs_valid()) return 5;

    vulkan_fixture_set_mode(FIXTURE_NORMAL);
    CHECK_RESULT(FIXTURE_ENUMERATE_PHYSICAL_DEVICES, VkPhysicalDevice,
        vkEnumeratePhysicalDevices(instance, &count, NULL),
        vkEnumeratePhysicalDevices(instance, &count, values));
    CHECK_VOID(FIXTURE_QUEUE_FAMILY_PROPERTIES, VkQueueFamilyProperties,
        vkGetPhysicalDeviceQueueFamilyProperties(physical_device, &count, NULL),
        vkGetPhysicalDeviceQueueFamilyProperties(physical_device, &count, values));
    CHECK_RESULT(FIXTURE_INSTANCE_EXTENSIONS, VkExtensionProperties,
        vkEnumerateInstanceExtensionProperties(NULL, &count, NULL),
        vkEnumerateInstanceExtensionProperties(NULL, &count, values));
    CHECK_RESULT(FIXTURE_DEVICE_EXTENSIONS, VkExtensionProperties,
        vkEnumerateDeviceExtensionProperties(physical_device, NULL, &count, NULL),
        vkEnumerateDeviceExtensionProperties(physical_device, NULL, &count, values));
    CHECK_RESULT(FIXTURE_INSTANCE_LAYERS, VkLayerProperties,
        vkEnumerateInstanceLayerProperties(&count, NULL),
        vkEnumerateInstanceLayerProperties(&count, values));
    CHECK_RESULT(FIXTURE_DEVICE_LAYERS, VkLayerProperties,
        vkEnumerateDeviceLayerProperties(physical_device, &count, NULL),
        vkEnumerateDeviceLayerProperties(physical_device, &count, values));
    CHECK_VOID(FIXTURE_IMAGE_SPARSE_REQUIREMENTS, VkSparseImageMemoryRequirements,
        vkGetImageSparseMemoryRequirements(device, image, &count, NULL),
        vkGetImageSparseMemoryRequirements(device, image, &count, values));
    CHECK_VOID(FIXTURE_SPARSE_FORMAT_PROPERTIES, VkSparseImageFormatProperties,
        vkGetPhysicalDeviceSparseImageFormatProperties(physical_device, (VkFormat)37,
            (VkImageType)0, (VkSampleCountFlagBits)1, (VkImageUsageFlags)1,
            (VkImageTiling)0, &count, NULL),
        vkGetPhysicalDeviceSparseImageFormatProperties(physical_device, (VkFormat)37,
            (VkImageType)0, (VkSampleCountFlagBits)1, (VkImageUsageFlags)1,
            (VkImageTiling)0, &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_PHYSICAL_DEVICE_GROUPS, VkPhysicalDeviceGroupProperties,
        VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_GROUP_PROPERTIES,
        vkEnumeratePhysicalDeviceGroups(instance, &count, NULL),
        vkEnumeratePhysicalDeviceGroups(instance, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_IMAGE_SPARSE_REQUIREMENTS2, VkSparseImageMemoryRequirements2,
        VK_STRUCTURE_TYPE_SPARSE_IMAGE_MEMORY_REQUIREMENTS_2,
        vkGetImageSparseMemoryRequirements2(device, &sparse_info, &count, NULL),
        vkGetImageSparseMemoryRequirements2(device, &sparse_info, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_QUEUE_FAMILY_PROPERTIES2, VkQueueFamilyProperties2,
        VK_STRUCTURE_TYPE_QUEUE_FAMILY_PROPERTIES_2,
        vkGetPhysicalDeviceQueueFamilyProperties2(physical_device, &count, NULL),
        vkGetPhysicalDeviceQueueFamilyProperties2(physical_device, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_SPARSE_FORMAT_PROPERTIES2, VkSparseImageFormatProperties2,
        VK_STRUCTURE_TYPE_SPARSE_IMAGE_FORMAT_PROPERTIES_2,
        vkGetPhysicalDeviceSparseImageFormatProperties2(physical_device, &sparse_format_info,
            &count, NULL),
        vkGetPhysicalDeviceSparseImageFormatProperties2(physical_device, &sparse_format_info,
            &count, values));
    CHECK_RESULT(FIXTURE_SURFACE_FORMATS, VkSurfaceFormatKHR,
        vkGetPhysicalDeviceSurfaceFormatsKHR(physical_device, surface, &count, NULL),
        vkGetPhysicalDeviceSurfaceFormatsKHR(physical_device, surface, &count, values));
    CHECK_RESULT(FIXTURE_PRESENT_MODES, VkPresentModeKHR,
        vkGetPhysicalDeviceSurfacePresentModesKHR(physical_device, surface, &count, NULL),
        vkGetPhysicalDeviceSurfacePresentModesKHR(physical_device, surface, &count, values));
    CHECK_RESULT(FIXTURE_SWAPCHAIN_IMAGES, VkImage,
        vkGetSwapchainImagesKHR(device, swapchain, &count, NULL),
        vkGetSwapchainImagesKHR(device, swapchain, &count, values));
    CHECK_RESULT(FIXTURE_PRESENT_RECTANGLES, VkRect2D,
        vkGetPhysicalDevicePresentRectanglesKHR(physical_device, surface, &count, NULL),
        vkGetPhysicalDevicePresentRectanglesKHR(physical_device, surface, &count, values));
    CHECK_RESULT(FIXTURE_DISPLAY_PROPERTIES, VkDisplayPropertiesKHR,
        vkGetPhysicalDeviceDisplayPropertiesKHR(physical_device, &count, NULL),
        vkGetPhysicalDeviceDisplayPropertiesKHR(physical_device, &count, values));
    CHECK_RESULT(FIXTURE_DISPLAY_PLANE_PROPERTIES, VkDisplayPlanePropertiesKHR,
        vkGetPhysicalDeviceDisplayPlanePropertiesKHR(physical_device, &count, NULL),
        vkGetPhysicalDeviceDisplayPlanePropertiesKHR(physical_device, &count, values));
    CHECK_RESULT(FIXTURE_PLANE_DISPLAYS, VkDisplayKHR,
        vkGetDisplayPlaneSupportedDisplaysKHR(physical_device, 7, &count, NULL),
        vkGetDisplayPlaneSupportedDisplaysKHR(physical_device, 7, &count, values));
    CHECK_RESULT(FIXTURE_DISPLAY_MODE_PROPERTIES, VkDisplayModePropertiesKHR,
        vkGetDisplayModePropertiesKHR(physical_device, display, &count, NULL),
        vkGetDisplayModePropertiesKHR(physical_device, display, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_QUEUE_FAMILY_PROPERTIES2_KHR, VkQueueFamilyProperties2,
        VK_STRUCTURE_TYPE_QUEUE_FAMILY_PROPERTIES_2,
        vkGetPhysicalDeviceQueueFamilyProperties2KHR(physical_device, &count, NULL),
        vkGetPhysicalDeviceQueueFamilyProperties2KHR(physical_device, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_SPARSE_FORMAT_PROPERTIES2_KHR, VkSparseImageFormatProperties2,
        VK_STRUCTURE_TYPE_SPARSE_IMAGE_FORMAT_PROPERTIES_2,
        vkGetPhysicalDeviceSparseImageFormatProperties2KHR(physical_device, &sparse_format_info,
            &count, NULL),
        vkGetPhysicalDeviceSparseImageFormatProperties2KHR(physical_device, &sparse_format_info,
            &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_PHYSICAL_DEVICE_GROUPS_KHR, VkPhysicalDeviceGroupProperties,
        VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_GROUP_PROPERTIES,
        vkEnumeratePhysicalDeviceGroupsKHR(instance, &count, NULL),
        vkEnumeratePhysicalDeviceGroupsKHR(instance, &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_DISPLAY_PROPERTIES2_KHR, VkDisplayProperties2KHR,
        VK_STRUCTURE_TYPE_DISPLAY_PROPERTIES_2_KHR,
        vkGetPhysicalDeviceDisplayProperties2KHR(physical_device, &count, NULL),
        vkGetPhysicalDeviceDisplayProperties2KHR(physical_device, &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_DISPLAY_PLANE_PROPERTIES2_KHR, VkDisplayPlaneProperties2KHR,
        VK_STRUCTURE_TYPE_DISPLAY_PLANE_PROPERTIES_2_KHR,
        vkGetPhysicalDeviceDisplayPlaneProperties2KHR(physical_device, &count, NULL),
        vkGetPhysicalDeviceDisplayPlaneProperties2KHR(physical_device, &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_DISPLAY_MODE_PROPERTIES2_KHR, VkDisplayModeProperties2KHR,
        VK_STRUCTURE_TYPE_DISPLAY_MODE_PROPERTIES_2_KHR,
        vkGetDisplayModeProperties2KHR(physical_device, display, &count, NULL),
        vkGetDisplayModeProperties2KHR(physical_device, display, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_IMAGE_SPARSE_REQUIREMENTS2_KHR, VkSparseImageMemoryRequirements2,
        VK_STRUCTURE_TYPE_SPARSE_IMAGE_MEMORY_REQUIREMENTS_2,
        vkGetImageSparseMemoryRequirements2KHR(device, &sparse_info, &count, NULL),
        vkGetImageSparseMemoryRequirements2KHR(device, &sparse_info, &count, values));
    CHECK_RESULT(FIXTURE_PAST_PRESENTATION_TIMING, VkPastPresentationTimingGOOGLE,
        vkGetPastPresentationTimingGOOGLE(device, swapchain, &count, NULL),
        vkGetPastPresentationTimingGOOGLE(device, swapchain, &count, values));
    CHECK_TAGGED_VOID(FIXTURE_QUEUE_CHECKPOINT_DATA, VkCheckpointDataNV,
        VK_STRUCTURE_TYPE_CHECKPOINT_DATA_NV,
        vkGetQueueCheckpointDataNV(queue, &count, NULL),
        vkGetQueueCheckpointDataNV(queue, &count, values));
    CHECK_TAGGED_RESULT(FIXTURE_SURFACE_FORMATS2, VkSurfaceFormat2KHR,
        VK_STRUCTURE_TYPE_SURFACE_FORMAT_2_KHR,
        vkGetPhysicalDeviceSurfaceFormats2KHR(physical_device, &surface_info, &count, NULL),
        vkGetPhysicalDeviceSurfaceFormats2KHR(physical_device, &surface_info, &count, values));

    if (!vulkan_fixture_inputs_valid()) return 130;
    for (uint32_t command = 0; command < FIXTURE_COMMAND_COUNT; command++) {
        if (vulkan_fixture_call_count(command) != 2) return 140 + command;
    }
    return 0;
}
