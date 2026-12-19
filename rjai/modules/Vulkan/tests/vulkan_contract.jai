#import "Basic";
#import "Compiler";
#import "Vulkan";

#scope_export
vulkan_fixture_library :: #system_library "libvulkan.so.1";
vulkan_fixture_set_mode :: (mode: s32) #foreign vulkan_fixture_library;
vulkan_fixture_call_count :: (command: u32) -> u32 #foreign vulkan_fixture_library;
vulkan_fixture_inputs_valid :: () -> u32 #foreign vulkan_fixture_library;
vulkan_fixture_validate :: (command: u32, data: *void, count: u32, stride: u64) -> u32 #foreign vulkan_fixture_library;
vulkan_fixture_layout_count :: () -> u64 #foreign vulkan_fixture_library;
vulkan_fixture_corrupt_layout_value :: (index: u64, delta: u64) #foreign vulkan_fixture_library;
vulkan_fixture_layout_value :: (index: u64) -> u64 #foreign vulkan_fixture_library;
vulkan_fixture_enum_count :: () -> u64 #foreign vulkan_fixture_library;
vulkan_fixture_enum_value :: (index: u64) -> s64 #foreign vulkan_fixture_library;

#load "vulkan_generated_surface.jai";
#load "vulkan_arrays.jai";

#run {
    options := get_build_options();
    options.additional_linker_arguments = string.["-L__VULKAN_FIXTURE_LIBRARY_DIR__"];
    set_build_options(options);

    if !vulkan_verify_layout_counter_control() {
        compiler_report("Vulkan C and Jai record sizes, alignments, or offsets differ.");
        compiler_set_workspace_status(.FAILED);
    }
    if !vulkan_check_generated_enum_values() {
        compiler_report("Vulkan C and Jai enum values differ.");
        compiler_set_workspace_status(.FAILED);
    }
    if !vulkan_check_generated_s_type_defaults() {
        compiler_report("Vulkan sType defaults differ from pinned vk.xml.");
        compiler_set_workspace_status(.FAILED);
    }
    if !vulkan_verify_root_helpers() {
        compiler_report("Vulkan version helpers or header constants are incorrect.");
        compiler_set_workspace_status(.FAILED);
    }
    if !vulkan_verify_all_array_helpers() {
        compiler_report("Vulkan compile-time count helpers violated their C contract.");
        compiler_set_workspace_status(.FAILED);
    }
    if !vulkan_verify_array_failure_contract() {
        compiler_report("Vulkan compile-time query, allocation, and fill outcomes violated their contract.");
        compiler_set_workspace_status(.FAILED);
    }
}

main :: () -> s32 {
    if !vulkan_verify_layout_counter_control() return 1;
    if !vulkan_check_generated_enum_values() return 2;
    if !vulkan_check_generated_s_type_defaults() return 3;
    if !vulkan_verify_root_helpers() return 4;
    if !vulkan_verify_all_array_helpers() return 5;
    if !vulkan_verify_array_failure_contract() return 6;
    print("Vulkan 1.1.85: declarations, C ABI, values, defaults, and array effects verified.\n");
    return 0;
}
