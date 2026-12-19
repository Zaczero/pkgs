// Child processes: one deadline across both streams and the final wait.
#import "Basic";
#import,file "result.jai";

#scope_module
PROCESS_OS :: OS;
PROCESS_CPU :: CPU;
#load "native.jai";

#scope_file
Platform :: #import,file "../Platform/module.jai";

#scope_export
// Captured strings belong to the caller (context.allocator). In #run,
// command syntax, working directory and executable refer to the host.
run_command :: (
    args: .. string,
    working_directory := "",
    capture_and_return_output := false,
    print_captured_output := false,
    timeout_ms: s64 = -1,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED
) -> process_result: Process_Result, output_string := "", error_string := "", timeout_reached := false {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.run_command(..args, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
                print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
        } else {
            return execute_command(..args, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
                print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
        }
    } else {
        return execute_command(..args, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
            print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
    }
}

run_command_line :: (
    command: string,
    working_directory := "",
    capture_and_return_output := false,
    print_captured_output := false,
    timeout_ms: s64 = -1,
    arg_quoting := Process_Argument_Quoting.QUOTE_IF_NEEDED
) -> process_result: Process_Result, output_string := "", error_string := "", timeout_reached := false {
    #if Platform.IS_CROSS {
        if #compile_time {
            Host :: #import,file "host.jai"(Platform.HOST_OS, Platform.HOST_CPU);
            return Host.run_command_line(command, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
                print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
        } else {
            return execute_command_line(command, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
                print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
        }
    } else {
        return execute_command_line(command, working_directory = working_directory, capture_and_return_output = capture_and_return_output,
            print_captured_output = print_captured_output, timeout_ms = timeout_ms, arg_quoting = arg_quoting);
    }
}
