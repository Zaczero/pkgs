// Platform-independent values shared by target and host providers.
Process_Result_Type :: enum s32 {
    UNSTARTED :: 0;
    STILL_RUNNING :: 1;
    FAILED_TO_LAUNCH :: 2;
    EXITED :: 3;
    SIGNALED :: 4;
    FAILED_TO_COLLECT :: 5;
}

Process_Result :: struct {
    type: Process_Result_Type;
    exit_code: s32 = -1;
    signal: s32;
}

// Quoting shapes a Windows command line; POSIX passes each argument intact.
Process_Argument_Quoting :: enum {
    QUOTE_IF_NEEDED;
    NEVER_QUOTE;
}

Process_Read_Status :: enum s32 {
    DATA :: 0;
    END_OF_FILE :: 1;
    TIMED_OUT :: 2;
    FAILED :: 3;
}

Process_Read_Result :: struct {
    status: Process_Read_Status;
    output_bytes: s64;
    error_bytes: s64;
}
