// Use with `jai build target_binding.jai -meta target_aarch64.jai`.
#import "Compiler";

#run {
    target := compiler_create_workspace("ImGui AArch64 consumer");
    options := get_build_options(target);
    options.os_target = .LINUX;
    options.cpu_target = .ARM64;
    options.output_path = ".";
    options.output_executable_name = "imgui-aarch64";
    set_build_options(options, target);

    argv := get_toplevel_command_line();
    add_build_file(argv[2], target);
}
