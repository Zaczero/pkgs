// Instantiate the entire lifecycle together. Never pass a native Process
// or a pipe to code compiled against the other platform's declarations.
#module_parameters(PROCESS_OS := OS, PROCESS_CPU := CPU);
#import,file "result.jai";
#load "native.jai";

#scope_export
run_command :: execute_command;
run_command_line :: execute_command_line;
