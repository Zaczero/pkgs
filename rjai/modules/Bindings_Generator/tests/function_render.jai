#import "Basic";
#load "module.jai";

selected_argument: Declaration;
selected_arguments: [1] *Declaration;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.libraries, .{filename = "libsample", identifier = "sample_lib"});
    array_add(*options.source_files, "include/function_render.h");
    options.get_func_args_for_printing = select_arguments;

    output, accepted := generate_bindings(options, log_results = false);
    assert(accepted);
    defer free_buffers(*output);
    text := builder_to_string(*output);
    defer free(text);
    assert(contains(text, "sample :: (selected_value: s32) -> s32 #foreign sample_lib;"));
    assert(!contains(text, "sample :: (source_value:"));
    print("function arguments rendered\n");
}

select_arguments :: (
    function: *Function,
    type: *Function_Type,
    mode: Arg_Print_Mode,
) -> [] *Declaration {
    assert(function.name == "sample" && type.arguments.count == 1);
    selected_argument.kind = .DECLARATION;
    selected_argument.parent = cast(*Declaration) function;
    selected_argument.name = type.arguments[0].name;
    selected_argument.output_name = "selected_value";
    selected_argument.type = type.arguments[0].type;
    selected_arguments[0] = *selected_argument;
    return array_view(selected_arguments, 0, selected_arguments.count);
}
