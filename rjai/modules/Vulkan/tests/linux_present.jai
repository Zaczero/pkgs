// One green frame on the private 24-bit Xvfb screen, observed through Xlib.
#import "Basic";
#import "Vulkan";
X :: #import "X11";

failed :: (result: VkResult, operation: string) -> bool {
    if result == .SUCCESS return false;
    print("% failed: %\n", operation, cast(s32) result);
    return true;
}

main :: () -> s32 {
    if !X.XInitThreads() return 1;
    display := X.XOpenDisplay(null);
    if !display { print("XOpenDisplay failed\n"); return 2; }
    defer X.XCloseDisplay(display);
    window := X.XCreateSimpleWindow(display, X.XDefaultRootWindow(display), 0, 0, 64, 64, 0, 0, 0);
    if !window return 3;
    defer X.XDestroyWindow(display, window);
    X.XMapWindow(display, window);
    X.XSync(display, 0);

    extensions: [2]*u8 = .[VK_KHR_SURFACE_EXTENSION_NAME, VK_KHR_XLIB_SURFACE_EXTENSION_NAME];
    info := VkInstanceCreateInfo.{enabledExtensionCount = 2, ppEnabledExtensionNames = xx extensions.data};
    instance: VkInstance;
    if failed(vkCreateInstance(*info, null, *instance), "vkCreateInstance") return 4;
    defer vkDestroyInstance(instance, null);
    xlib := VkXlibSurfaceCreateInfoKHR.{dpy = display, window = window};
    surface: VkSurfaceKHR;
    if failed(vkCreateXlibSurfaceKHR(instance, *xlib, null, *surface), "vkCreateXlibSurfaceKHR") return 5;
    defer vkDestroySurfaceKHR(instance, surface, null);

    devices, result := vkEnumeratePhysicalDevices(instance);
    defer array_free(devices);
    if failed(result, "vkEnumeratePhysicalDevices") return 6;
    for gpu: devices {
        properties: VkPhysicalDeviceProperties;
        vkGetPhysicalDeviceProperties(gpu, *properties);
        if properties.deviceType != .CPU continue;
        families := vkGetPhysicalDeviceQueueFamilyProperties(gpu);
        defer array_free(families);
        for family, index: families {
            if !(family.queueFlags & .GRAPHICS_BIT) continue;
            supported: VkBool32;
            if failed(vkGetPhysicalDeviceSurfaceSupportKHR(gpu, xx index, surface, *supported), "vkGetPhysicalDeviceSurfaceSupportKHR") return 7;
            if !supported continue;
            if !present(gpu, xx index, surface, display, window) return 8;

            print("VULKAN_PRESENT_OK\n");
            return 0;
        }
    }
    print("No software graphics queue supports X11 presentation\n");
    return 9;
}

present :: (gpu: VkPhysicalDevice, family: u32, surface: VkSurfaceKHR, display: *X.Display, window: X.Window) -> bool {
    priority: float = 1;
    queue_info := VkDeviceQueueCreateInfo.{queueFamilyIndex = family, queueCount = 1, pQueuePriorities = *priority};
    extension: *u8 = VK_KHR_SWAPCHAIN_EXTENSION_NAME;
    info := VkDeviceCreateInfo.{queueCreateInfoCount = 1, pQueueCreateInfos = *queue_info,
                                enabledExtensionCount = 1, ppEnabledExtensionNames = xx *extension};
    device: VkDevice;
    if failed(vkCreateDevice(gpu, *info, null, *device), "vkCreateDevice") return false;
    defer vkDestroyDevice(device, null);
    queue: VkQueue;
    vkGetDeviceQueue(device, family, 0, *queue);

    caps: VkSurfaceCapabilitiesKHR;
    if failed(vkGetPhysicalDeviceSurfaceCapabilitiesKHR(gpu, surface, *caps), "vkGetPhysicalDeviceSurfaceCapabilitiesKHR") return false;
    if !(caps.supportedUsageFlags & .TRANSFER_DST_BIT) || !(caps.supportedCompositeAlpha & .OPAQUE_BIT_KHR) {
        print("Surface does not support opaque transfer targets\n");
        return false;
    }
    formats, result := vkGetPhysicalDeviceSurfaceFormatsKHR(gpu, surface);
    defer array_free(formats);
    if failed(result, "vkGetPhysicalDeviceSurfaceFormatsKHR") || !formats.count return false;
    swap_info := VkSwapchainCreateInfoKHR.{
        surface = surface, minImageCount = caps.minImageCount,
        imageFormat = formats[0].format, imageColorSpace = formats[0].colorSpace,
        imageExtent = caps.currentExtent, imageArrayLayers = 1, imageUsage = .TRANSFER_DST_BIT,
        imageSharingMode = .EXCLUSIVE, preTransform = caps.currentTransform,
        compositeAlpha = .OPAQUE_BIT_KHR, presentMode = .FIFO_KHR
    };
    swapchain: VkSwapchainKHR;
    if failed(vkCreateSwapchainKHR(device, *swap_info, null, *swapchain), "vkCreateSwapchainKHR") return false;
    defer vkDestroySwapchainKHR(device, swapchain, null);
    images, status := vkGetSwapchainImagesKHR(device, swapchain);
    defer array_free(images);
    if failed(status, "vkGetSwapchainImagesKHR") || !images.count return false;

    pool_info := VkCommandPoolCreateInfo.{queueFamilyIndex = family};
    pool: VkCommandPool;
    if failed(vkCreateCommandPool(device, *pool_info, null, *pool), "vkCreateCommandPool") return false;
    defer vkDestroyCommandPool(device, pool, null);
    alloc := VkCommandBufferAllocateInfo.{commandPool = pool, level = .PRIMARY, commandBufferCount = 1};
    cmd: VkCommandBuffer;
    if failed(vkAllocateCommandBuffers(device, *alloc, *cmd), "vkAllocateCommandBuffers") return false;
    begin: VkCommandBufferBeginInfo;
    if failed(vkBeginCommandBuffer(cmd, *begin), "vkBeginCommandBuffer") return false;

    semaphore_info: VkSemaphoreCreateInfo;
    available: VkSemaphore;
    if failed(vkCreateSemaphore(device, *semaphore_info, null, *available), "vkCreateSemaphore") return false;
    defer vkDestroySemaphore(device, available, null);
    index: u32;
    if failed(vkAcquireNextImageKHR(device, swapchain, 5000000000, available, null, *index), "vkAcquireNextImageKHR") return false;
    range := VkImageSubresourceRange.{aspectMask = .COLOR_BIT, levelCount = 1, layerCount = 1};
    barrier := VkImageMemoryBarrier.{
        image = images[index], subresourceRange = range,
        srcQueueFamilyIndex = VK_QUEUE_FAMILY_IGNORED, dstQueueFamilyIndex = VK_QUEUE_FAMILY_IGNORED,
        oldLayout = .UNDEFINED, newLayout = .TRANSFER_DST_OPTIMAL, dstAccessMask = .TRANSFER_WRITE_BIT
    };
    vkCmdPipelineBarrier(cmd, .TOP_OF_PIPE_BIT, .TRANSFER_BIT, 0, 0, null, 0, null, 1, *barrier);
    green: VkClearColorValue;
    green._float32 = .[0, 1, 0, 1];
    vkCmdClearColorImage(cmd, images[index], .TRANSFER_DST_OPTIMAL, *green, 1, *range);
    barrier.oldLayout = .TRANSFER_DST_OPTIMAL;
    barrier.newLayout = .PRESENT_SRC_KHR;
    barrier.srcAccessMask = .TRANSFER_WRITE_BIT;
    barrier.dstAccessMask = 0;
    vkCmdPipelineBarrier(cmd, .TRANSFER_BIT, .BOTTOM_OF_PIPE_BIT, 0, 0, null, 0, null, 1, *barrier);
    if failed(vkEndCommandBuffer(cmd), "vkEndCommandBuffer") return false;

    stage: VkPipelineStageFlags = .TOP_OF_PIPE_BIT;
    submit := VkSubmitInfo.{waitSemaphoreCount = 1, pWaitSemaphores = *available, pWaitDstStageMask = *stage,
                            commandBufferCount = 1, pCommandBuffers = *cmd};
    if failed(vkQueueSubmit(queue, 1, *submit, null), "vkQueueSubmit") return false;
    if failed(vkQueueWaitIdle(queue), "vkQueueWaitIdle") return false;
    frame := VkPresentInfoKHR.{swapchainCount = 1, pSwapchains = *swapchain, pImageIndices = *index};
    result = vkQueuePresentKHR(queue, *frame);
    if failed(vkQueueWaitIdle(queue), "vkQueueWaitIdle") return false;
    if failed(result, "vkQueuePresentKHR") return false;

    // Queue idle does not guarantee that the X server has displayed the image yet.
    for 0..199 {
        image := X.XGetImage(display, window, 32, 32, 1, 1, X.AllPlanes, X.ZPixmap);
        if !image { print("XGetImage failed\n"); return false; }
        defer X.XDestroyImage(image);
        if X.XGetPixel(image, 0, 0) == 0x00ff00 {
            return true;
        }
        sleep_milliseconds(10);
    }
    print("Presented frame never reached the X window\n");
    return false;
}
