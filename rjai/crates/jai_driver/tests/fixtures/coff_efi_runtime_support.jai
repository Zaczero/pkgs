// Freestanding Runtime_Support for the exported-only COFF EFI link witness.
#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool, DEFINE_INITIALIZATION: bool,
                  ENABLE_BACKTRACE_ON_CRASH: bool);

#scope_export

write_nonnegative_number :: (n: u64, base := 10,
                             to_standard_error := false) #no_context #no_abc #no_aoc {}
write_number :: (n: s64, base := 10,
                 to_standard_error := false) #no_context #no_aoc {}
runtime_support_assertion_failed :: (loc: Source_Code_Location,
                                     message: string) -> bool {
    return false;
}
runtime_support_default_logger :: (message: string, data: *void,
                                   info: Log_Info) {}

__array_bounds_check_fail :: (index: s64, limit: s64, line_number: s64,
                              filename: *u8) #no_context {}
__cast_bounds_check_fail :: (pre_value: s64, pre_flags: u32, post_value: s64,
                             post_flags: u32, fatal: u8, line_number: s64,
                             filename: *u8) #no_context {}
__null_pointer_check_fail :: (index: s64, line_number: s64,
                              filename: *u8) #no_context {}
__arithmetic_overflow :: (left: s64, right: s64, type_code: u16,
                          line_number: s64, filename: *u8)
    #no_context #no_aoc {}

write_string_unsynchronized :: (s: string,
                                to_standard_error := false) #no_context {}
write_string :: (s: string, to_standard_error := false)
    #no_context #compiler {}
write_strings :: (strings: ..string, to_standard_error := false)
    #no_context #compiler {}

#scope_module;

write_loc :: (loc: Source_Code_Location,
              to_standard_error := false) #no_context {}
my_panic :: () #no_context {}
__panic_due_to_runtime_call_of_compile_time_procedure :: (line_number: s64,
                                                          filename: *u8)
    #no_context {}
__instrumentation_first :: () {}
__instrumentation_second :: () {}
