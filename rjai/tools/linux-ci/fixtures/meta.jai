#import "Basic";
#import "Compiler";
#run {
    arguments, _ := compiler_get_command_line_arguments();
    if arguments.count != 1 || arguments[0] != "30.14" compiler_report("wrong compile-time argument");
    target := compiler_create_workspace("guest");
    add_build_string(tprint("#import \"Basic\"; main :: () { print(\"guest %\\n\"); }", arguments[0]), target);
}
