#import "Basic";

#scope_file
#scope_export

VkVersion :: u32;

VK_Version :: struct {
    major, minor, patch: VkVersion;
}

vk_unmake_version :: (vk_version: VkVersion) -> VK_Version {
    return .{
        major = VK_VERSION_MAJOR(vk_version),
        minor = VK_VERSION_MINOR(vk_version),
        patch = VK_VERSION_PATCH(vk_version),
    };
}

// For nonzero variants use VK_MAKE_API_VERSION and VK_API_VERSION_*.
VK_MAKE_VERSION :: (major: u32, minor: u32, patch: u32) -> u32 {
    return (major << 22) | (minor << 12) | patch;
}

VK_VERSION_MAJOR :: (version: u32) -> u32 {
    return (version >> 22) & 0x7f;
}

VK_VERSION_MINOR :: (version: u32) -> u32 {
    return (version >> 12) & 0x3ff;
}

VK_VERSION_PATCH :: (version: u32) -> u32 {
    return version & 0xfff;
}

VK_MAKE_API_VERSION :: (variant: u32, major: u32, minor: u32, patch: u32) -> u32 {
    return (variant << 29) | (major << 22) | (minor << 12) | patch;
}

VK_API_VERSION_VARIANT :: (version: u32) -> u32 {
    return version >> 29;
}

VK_API_VERSION_MAJOR :: (version: u32) -> u32 {
    return (version >> 22) & 0x7f;
}

VK_API_VERSION_MINOR :: (version: u32) -> u32 {
    return (version >> 12) & 0x3ff;
}

VK_API_VERSION_PATCH :: (version: u32) -> u32 {
    return version & 0xfff;
}

VK_API_VERSION_1_0 :: #run VK_MAKE_API_VERSION(0, 1, 0, 0);
VK_API_VERSION_1_1 :: #run VK_MAKE_API_VERSION(0, 1, 1, 0);
VK_API_VERSION_1_2 :: #run VK_MAKE_API_VERSION(0, 1, 2, 0);
VK_HEADER_VERSION_COMPLETE :: #run VK_MAKE_API_VERSION(0, 1, 1, cast(u32) VK_HEADER_VERSION);

VK_NULL_HANDLE :: null;

VK_TRUE: VkBool32: 1;
VK_FALSE: VkBool32: 0;

VK_WHOLE_SIZE: u64: 0xffff_ffff_ffff_ffff;
VK_ATTACHMENT_UNUSED: u32: 0xffff_ffff;
VK_QUEUE_FAMILY_IGNORED: u32: 0xffff_ffff;
VK_REMAINING_ARRAY_LAYERS: u32: 0xffff_ffff;
VK_REMAINING_MIP_LEVELS: u32: 0xffff_ffff;
VK_SUBPASS_EXTERNAL: u32: 0xffff_ffff;

VK_MAX_PHYSICAL_DEVICE_NAME_SIZE: u32: 256;
VK_UUID_SIZE: u32: 16;
VK_MAX_MEMORY_TYPES: u32: 32;
VK_MAX_MEMORY_HEAPS: u32: 16;
VK_MAX_EXTENSION_NAME_SIZE: u32: 256;
VK_MAX_DESCRIPTION_SIZE: u32: 256;
