// Record the actual SDK layouts, independent of both Jai and its generator.
#define VK_USE_PLATFORM_XLIB_KHR
#define VK_USE_PLATFORM_WAYLAND_KHR
#include <vulkan/vulkan.h>
#include <stddef.h>
#include <stdio.h>
#define TYPE(T) printf("type|%s|%zu|%zu\n", #T, sizeof(T), _Alignof(T))
#define FIELD(T, F) printf("field|%s|%s|%zu\n", #T, #F, offsetof(T, F))

int main(void) {
    TYPE(VkXlibSurfaceCreateInfoKHR);
    FIELD(VkXlibSurfaceCreateInfoKHR, sType);
    FIELD(VkXlibSurfaceCreateInfoKHR, pNext);
    FIELD(VkXlibSurfaceCreateInfoKHR, flags);
    FIELD(VkXlibSurfaceCreateInfoKHR, dpy);
    FIELD(VkXlibSurfaceCreateInfoKHR, window);
    TYPE(VkWaylandSurfaceCreateInfoKHR);
    FIELD(VkWaylandSurfaceCreateInfoKHR, sType);
    FIELD(VkWaylandSurfaceCreateInfoKHR, pNext);
    FIELD(VkWaylandSurfaceCreateInfoKHR, flags);
    FIELD(VkWaylandSurfaceCreateInfoKHR, display);
    FIELD(VkWaylandSurfaceCreateInfoKHR, surface);
    TYPE(VkSurfaceCapabilitiesKHR);
    FIELD(VkSurfaceCapabilitiesKHR, minImageCount);
    FIELD(VkSurfaceCapabilitiesKHR, maxImageCount);
    FIELD(VkSurfaceCapabilitiesKHR, currentExtent);
    FIELD(VkSurfaceCapabilitiesKHR, minImageExtent);
    FIELD(VkSurfaceCapabilitiesKHR, maxImageExtent);
    FIELD(VkSurfaceCapabilitiesKHR, maxImageArrayLayers);
    FIELD(VkSurfaceCapabilitiesKHR, supportedTransforms);
    FIELD(VkSurfaceCapabilitiesKHR, currentTransform);
    FIELD(VkSurfaceCapabilitiesKHR, supportedCompositeAlpha);
    FIELD(VkSurfaceCapabilitiesKHR, supportedUsageFlags);
    TYPE(VkSurfaceFormatKHR);
    FIELD(VkSurfaceFormatKHR, format);
    FIELD(VkSurfaceFormatKHR, colorSpace);
    TYPE(VkSwapchainCreateInfoKHR);
    FIELD(VkSwapchainCreateInfoKHR, sType);
    FIELD(VkSwapchainCreateInfoKHR, pNext);
    FIELD(VkSwapchainCreateInfoKHR, flags);
    FIELD(VkSwapchainCreateInfoKHR, surface);
    FIELD(VkSwapchainCreateInfoKHR, minImageCount);
    FIELD(VkSwapchainCreateInfoKHR, imageFormat);
    FIELD(VkSwapchainCreateInfoKHR, imageColorSpace);
    FIELD(VkSwapchainCreateInfoKHR, imageExtent);
    FIELD(VkSwapchainCreateInfoKHR, imageArrayLayers);
    FIELD(VkSwapchainCreateInfoKHR, imageUsage);
    FIELD(VkSwapchainCreateInfoKHR, imageSharingMode);
    FIELD(VkSwapchainCreateInfoKHR, queueFamilyIndexCount);
    FIELD(VkSwapchainCreateInfoKHR, pQueueFamilyIndices);
    FIELD(VkSwapchainCreateInfoKHR, preTransform);
    FIELD(VkSwapchainCreateInfoKHR, compositeAlpha);
    FIELD(VkSwapchainCreateInfoKHR, presentMode);
    FIELD(VkSwapchainCreateInfoKHR, clipped);
    FIELD(VkSwapchainCreateInfoKHR, oldSwapchain);
    TYPE(VkPresentInfoKHR);
    FIELD(VkPresentInfoKHR, sType);
    FIELD(VkPresentInfoKHR, pNext);
    FIELD(VkPresentInfoKHR, waitSemaphoreCount);
    FIELD(VkPresentInfoKHR, pWaitSemaphores);
    FIELD(VkPresentInfoKHR, swapchainCount);
    FIELD(VkPresentInfoKHR, pSwapchains);
    FIELD(VkPresentInfoKHR, pImageIndices);
    FIELD(VkPresentInfoKHR, pResults);
    TYPE(VkImageSwapchainCreateInfoKHR);
    FIELD(VkImageSwapchainCreateInfoKHR, sType);
    FIELD(VkImageSwapchainCreateInfoKHR, pNext);
    FIELD(VkImageSwapchainCreateInfoKHR, swapchain);
    TYPE(VkBindImageMemorySwapchainInfoKHR);
    FIELD(VkBindImageMemorySwapchainInfoKHR, sType);
    FIELD(VkBindImageMemorySwapchainInfoKHR, pNext);
    FIELD(VkBindImageMemorySwapchainInfoKHR, swapchain);
    FIELD(VkBindImageMemorySwapchainInfoKHR, imageIndex);
    TYPE(VkAcquireNextImageInfoKHR);
    FIELD(VkAcquireNextImageInfoKHR, sType);
    FIELD(VkAcquireNextImageInfoKHR, pNext);
    FIELD(VkAcquireNextImageInfoKHR, swapchain);
    FIELD(VkAcquireNextImageInfoKHR, timeout);
    FIELD(VkAcquireNextImageInfoKHR, semaphore);
    FIELD(VkAcquireNextImageInfoKHR, fence);
    FIELD(VkAcquireNextImageInfoKHR, deviceMask);
    TYPE(VkDeviceGroupPresentCapabilitiesKHR);
    FIELD(VkDeviceGroupPresentCapabilitiesKHR, sType);
    FIELD(VkDeviceGroupPresentCapabilitiesKHR, pNext);
    FIELD(VkDeviceGroupPresentCapabilitiesKHR, presentMask);
    FIELD(VkDeviceGroupPresentCapabilitiesKHR, modes);
    TYPE(VkDeviceGroupPresentInfoKHR);
    FIELD(VkDeviceGroupPresentInfoKHR, sType);
    FIELD(VkDeviceGroupPresentInfoKHR, pNext);
    FIELD(VkDeviceGroupPresentInfoKHR, swapchainCount);
    FIELD(VkDeviceGroupPresentInfoKHR, pDeviceMasks);
    FIELD(VkDeviceGroupPresentInfoKHR, mode);
    TYPE(VkDeviceGroupSwapchainCreateInfoKHR);
    FIELD(VkDeviceGroupSwapchainCreateInfoKHR, sType);
    FIELD(VkDeviceGroupSwapchainCreateInfoKHR, pNext);
    FIELD(VkDeviceGroupSwapchainCreateInfoKHR, modes);
    return 0;
}
