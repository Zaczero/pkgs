#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Backend {
    LLVM = 0,
    X64 = 1,
}

impl Backend { pub const fn as_str(self) -> &'static str { match self {
            Self::LLVM => "llvm",
            Self::X64 => "x64",
        } } }

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CpuTag {
    UNINITIALIZED = 0,
    KRAMPU = 1,
    CUSTOM = 2,
    X64 = 3,
    ARM64 = 4,
}

impl CpuTag { pub const fn as_str(self) -> &'static str { match self {
            Self::UNINITIALIZED => "uninitialized",
            Self::KRAMPU => "krampu",
            Self::CUSTOM => "custom",
            Self::X64 => "x64",
            Self::ARM64 => "arm64",
        } } }

#[expect(non_camel_case_types, reason = "variant names mirror the compiler API schema")]
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OperatingSystemTag {
    NONE = 0,
    KRAMPOS = 1,
    WINDOWS = 2,
    LINUX = 3,
    ANDROID = 4,
    IOS = 5,
    MACOS = 6,
    NN_SWITCH = 7,
    PS4 = 8,
    PS5 = 9,
    XBOX = 10,
    WASM = 11,
    NN_SWITCH2 = 12,
}

impl OperatingSystemTag { pub const fn as_str(self) -> &'static str { match self {
            Self::NONE => "none",
            Self::KRAMPOS => "krampos",
            Self::WINDOWS => "windows",
            Self::LINUX => "linux",
            Self::ANDROID => "android",
            Self::IOS => "ios",
            Self::MACOS => "macos",
            Self::NN_SWITCH => "nn_switch",
            Self::PS4 => "ps4",
            Self::PS5 => "ps5",
            Self::XBOX => "xbox",
            Self::WASM => "wasm",
            Self::NN_SWITCH2 => "nn_switch2",
        } } }

#[expect(non_camel_case_types, reason = "variant names mirror the compiler API schema")]
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OutputType {
    NO_OUTPUT = 0,
    EXECUTABLE = 1,
    OBJECT_FILE = 2,
    STATIC_LIBRARY = 3,
    DYNAMIC_LIBRARY = 4,
    POSITION_INDEPENDENT_EXECUTABLE = 5,
    SHARED_LIBRARY = 6,
    RELOCATABLE = 7,
    BITCODE = 8,
    LLVM_IR = 9,
}

impl OutputType { pub const fn as_str(self) -> &'static str { match self {
            Self::NO_OUTPUT => "no_output",
            Self::EXECUTABLE => "executable",
            Self::OBJECT_FILE => "object_file",
            Self::STATIC_LIBRARY => "static_library",
            Self::DYNAMIC_LIBRARY => "dynamic_library",
            Self::POSITION_INDEPENDENT_EXECUTABLE => "position_independent_executable",
            Self::SHARED_LIBRARY => "shared_library",
            Self::RELOCATABLE => "relocatable",
            Self::BITCODE => "bitcode",
            Self::LLVM_IR => "llvm_ir",
        } } }

#[expect(non_camel_case_types, reason = "variant names mirror the compiler API schema")]
#[repr(i64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RuntimeSupportDefinitions {
    ENTRY_POINT_AND_INIT = 0,
    OMIT = 1,
}

impl RuntimeSupportDefinitions { pub const fn as_str(self) -> &'static str { match self {
            Self::ENTRY_POINT_AND_INIT => "entry_point_and_init",
            Self::OMIT => "omit",
        } } }

jai_base::reflected_flags! {
    pub struct TextOutputFlags: u32 {
        const OUTPUT_LINK_LINE = 1;
        const OUTPUT_TIMING_INFO = 2;
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ArrayBoundsCheck {
    OFF = 0,
    ON = 1,
    ALWAYS = 2,
}

impl ArrayBoundsCheck { pub const fn as_str(self) -> &'static str { match self {
            Self::OFF => "off",
            Self::ON => "on",
            Self::ALWAYS => "always",
        } } }

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FatalityCheck {
    OFF = 0,
    NONFATAL = 1,
    FATAL = 2,
}

impl FatalityCheck { pub const fn as_str(self) -> &'static str { match self {
            Self::OFF => "off",
            Self::NONFATAL => "nonfatal",
            Self::FATAL => "fatal",
        } } }

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ToggleCheck {
    OFF = 0,
    ON = 1,
}

impl ToggleCheck { pub const fn as_str(self) -> &'static str { match self {
            Self::OFF => "off",
            Self::ON => "on",
        } } }

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DebugInfoType {
    NONE = 0,
    DWARF = 1,
    CODEVIEW = 2,
    DEFAULT = 3,
}

impl DebugInfoType { pub const fn as_str(self) -> &'static str { match self {
            Self::NONE => "none",
            Self::DWARF => "dwarf",
            Self::CODEVIEW => "codeview",
            Self::DEFAULT => "default",
        } } }

#[expect(non_camel_case_types, reason = "variant names mirror the compiler API schema")]
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DeadCodeElimination {
    NONE = 0,
    ALL = 1,
    MODULES_ONLY = 2,
}

impl DeadCodeElimination { pub const fn as_str(self) -> &'static str { match self {
            Self::NONE => "none",
            Self::ALL => "all",
            Self::MODULES_ONLY => "modules_only",
        } } }

jai_base::reflected_flags! {
    pub struct InfoFlags: u32 {
        const POLYMORPH_MATCH = 1;
        const POLYMORPH_DEDUPLICATE = 2;
    }
}

mod machine_options_serde {
    use serde::de::{Error as _, IgnoredAny, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};
    use std::fmt;
    pub fn serialize<S>(value: &[u8; 256], serializer: S) -> Result<S::Ok, S::Error>
    where S: Serializer {
        serializer.collect_seq(value.iter())
    }
    pub fn deserialize<'de, D>(deserializer: D) -> Result<[u8; 256], D::Error>
    where D: Deserializer<'de> {
        struct FixedByteArrayVisitor;
        impl<'de> Visitor<'de> for FixedByteArrayVisitor {
            type Value = [u8; 256];
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, "a sequence of exactly 256 bytes")
            }
            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where A: SeqAccess<'de> {
                let mut values = [0u8; 256];
                for (index, value) in values.iter_mut().enumerate() {
                    *value = sequence.next_element()?.ok_or_else(|| A::Error::invalid_length(index, &self))?;
                }
                if sequence.next_element::<IgnoredAny>()?.is_some() {
                    return Err(A::Error::invalid_length(256 + 1, &self));
                }
                Ok(values)
            }
        }
        deserializer.deserialize_tuple(256, FixedByteArrayVisitor)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OsVersion {
    pub major: u8,
    pub minor: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct X64Options {
    pub use_dlls: bool,
    pub enable_register_allocation: bool,
    pub enable_unix_runtime_frame_information: bool,
}

impl Default for X64Options { fn default() -> Self { Self {
        use_dlls: false,
        enable_register_allocation: false,
        enable_unix_runtime_frame_information: true,
    } } }

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BuildOptionsLlvm {
    pub output_bitcode: bool,
    pub output_llvm_ir: bool,
    pub output_bitcode_before_optimizations: bool,
    pub output_llvm_ir_before_optimizations: bool,
    pub enable_split_modules: bool,
    pub function_sections: bool,
    pub enable_tail_calls: bool,
    pub enable_loop_unrolling: bool,
    pub enable_slp_vectorization: bool,
    pub enable_loop_vectorization: bool,
    pub reroll_loops: bool,
    pub verify_input: bool,
    pub verify_output: bool,
    pub merge_functions: bool,
    pub disable_inlining: bool,
    pub disable_mem2reg: bool,
    pub target_system_triple: String,
    pub target_system_cpu: String,
    pub target_system_features: String,
    pub command_line: Vec<String>,
    pub code_gen_optimization_level: u8,
    pub code_gen_size_level: u8,
}

impl Default for BuildOptionsLlvm { fn default() -> Self { Self {
        output_bitcode: false,
        output_llvm_ir: false,
        output_bitcode_before_optimizations: false,
        output_llvm_ir_before_optimizations: false,
        enable_split_modules: false,
        function_sections: true,
        enable_tail_calls: true,
        enable_loop_unrolling: true,
        enable_slp_vectorization: true,
        enable_loop_vectorization: true,
        reroll_loops: false,
        verify_input: true,
        verify_output: false,
        merge_functions: false,
        disable_inlining: false,
        disable_mem2reg: false,
        target_system_triple: "".to_owned(),
        target_system_cpu: "".to_owned(),
        target_system_features: "".to_owned(),
        command_line: vec![],
        code_gen_optimization_level: 0,
        code_gen_size_level: 0,
    } } }

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CommonlyPropagated {
    pub write_added_strings: bool,
    pub runtime_storageless_type_info: bool,
    pub shorten_filenames_in_error_messages: bool,
    pub use_visual_studio_message_format: bool,
    pub use_natvis_compatible_types: bool,
    pub minimum_os_version: OsVersion,
    pub use_custom_link_command: bool,
    pub lazy_foreign_function_lookups: bool,
    pub disable_redzone: bool,
    pub enable_bytecode_inliner: bool,
    pub enable_bytecode_deduplication: bool,
    pub stack_trace: bool,
    pub enable_auto_dereference: bool,
    pub use_ansi_color: bool,
    pub interactive_bytecode_debugger: bool,
    pub debug_for_expansions: bool,
    pub enable_frame_pointers: bool,
    pub array_bounds_check: ArrayBoundsCheck,
    pub cast_bounds_check: FatalityCheck,
    pub arithmetic_overflow_check: FatalityCheck,
    pub math_bounds_check: FatalityCheck,
    pub null_pointer_check: ToggleCheck,
    pub backtrace_on_crash: ToggleCheck,
    pub optimization_level: u8,
    pub max_bytecode_instructions_for_inlined_initializer: i32,
    pub emit_debug_info: DebugInfoType,
    pub dead_code_elimination: DeadCodeElimination,
    pub info_flags: InfoFlags,
    pub text_output_flags: TextOutputFlags,
    pub os_target: OperatingSystemTag,
    pub cpu_target: CpuTag,
    pub backend: Backend,
    #[serde(with = "machine_options_serde")]
    pub machine_options: [u8; 256],
    pub runtime_support_definitions: RuntimeSupportDefinitions,
    pub maximum_polymorph_depth: i64,
    pub maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast: i64,
    pub x64_options: X64Options,
    pub llvm_options: BuildOptionsLlvm,
}

impl Default for CommonlyPropagated { fn default() -> Self { Self {
        write_added_strings: true,
        runtime_storageless_type_info: false,
        shorten_filenames_in_error_messages: false,
        use_visual_studio_message_format: false,
        use_natvis_compatible_types: false,
        minimum_os_version: Default::default(),
        use_custom_link_command: false,
        lazy_foreign_function_lookups: false,
        disable_redzone: false,
        enable_bytecode_inliner: false,
        enable_bytecode_deduplication: true,
        stack_trace: true,
        enable_auto_dereference: true,
        use_ansi_color: false,
        interactive_bytecode_debugger: false,
        debug_for_expansions: false,
        enable_frame_pointers: true,
        array_bounds_check: ArrayBoundsCheck::ON,
        cast_bounds_check: FatalityCheck::FATAL,
        arithmetic_overflow_check: FatalityCheck::NONFATAL,
        math_bounds_check: FatalityCheck::NONFATAL,
        null_pointer_check: ToggleCheck::ON,
        backtrace_on_crash: ToggleCheck::ON,
        optimization_level: 0,
        max_bytecode_instructions_for_inlined_initializer: 0,
        emit_debug_info: DebugInfoType::DEFAULT,
        dead_code_elimination: DeadCodeElimination::MODULES_ONLY,
        info_flags: Default::default(),
        text_output_flags: TextOutputFlags::OUTPUT_LINK_LINE | TextOutputFlags::OUTPUT_TIMING_INFO,
        os_target: OperatingSystemTag::LINUX,
        cpu_target: CpuTag::X64,
        backend: Backend::LLVM,
        machine_options: [0; 256],
        runtime_support_definitions: RuntimeSupportDefinitions::ENTRY_POINT_AND_INIT,
        maximum_polymorph_depth: 100,
        maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast: 5000,
        x64_options: Default::default(),
        llvm_options: Default::default(),
    } } }

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BuildOptions {
    pub output_flags: u64,
    pub output_executable_name: Vec<u8>,
    pub output_path: Vec<u8>,
    pub intermediate_path: Vec<u8>,
    pub entry_point_name: String,
    pub output_type: OutputType,
    #[serde(rename = "Commonly_Propagated")]
    pub commonly_propagated: CommonlyPropagated,
    pub import_path: Vec<Vec<u8>>,
    pub compile_time_command_line: Vec<Vec<u8>>,
    pub append_executable_filename_extension: bool,
    pub additional_linker_arguments: Vec<String>,
    pub do_output: bool,
    pub temporary_storage_size: u64,
    pub user_data_u64: u64,
    pub user_data_string: String,
    pub user_data_pointer: u64,
    pub user_data_pointer_size: u64,
}

impl Default for BuildOptions { fn default() -> Self { Self {
        output_flags: 0,
        output_executable_name: vec![],
        output_path: vec![],
        intermediate_path: vec![],
        entry_point_name: "main".to_owned(),
        output_type: OutputType::EXECUTABLE,
        commonly_propagated: Default::default(),
        import_path: vec![],
        compile_time_command_line: vec![],
        append_executable_filename_extension: true,
        additional_linker_arguments: vec![],
        do_output: false,
        temporary_storage_size: 1048576,
        user_data_u64: 0,
        user_data_string: "".to_owned(),
        user_data_pointer: 0,
        user_data_pointer_size: 0,
    } } }

/// Ordered field names from the canonical Build_Options schema.
pub const BUILD_OPTIONS_FIELDS: &[&str] = &[
    "output_flags",
    "output_executable_name",
    "output_path",
    "intermediate_path",
    "entry_point_name",
    "output_type",
    "Commonly_Propagated",
    "import_path",
    "compile_time_command_line",
    "append_executable_filename_extension",
    "additional_linker_arguments",
    "do_output",
    "temporary_storage_size",
    "user_data_u64",
    "user_data_string",
    "user_data_pointer",
    "user_data_pointer_size",
];

pub fn visit_build_options_fields(value: &BuildOptions, mut visit: impl FnMut(&str)) {
    let _ = &value.output_flags; visit("output_flags");
    let _ = &value.output_executable_name; visit("output_executable_name");
    let _ = &value.output_path; visit("output_path");
    let _ = &value.intermediate_path; visit("intermediate_path");
    let _ = &value.entry_point_name; visit("entry_point_name");
    let _ = &value.output_type; visit("output_type");
    let _ = &value.commonly_propagated; visit("Commonly_Propagated");
    let _ = &value.import_path; visit("import_path");
    let _ = &value.compile_time_command_line; visit("compile_time_command_line");
    let _ = &value.append_executable_filename_extension; visit("append_executable_filename_extension");
    let _ = &value.additional_linker_arguments; visit("additional_linker_arguments");
    let _ = &value.do_output; visit("do_output");
    let _ = &value.temporary_storage_size; visit("temporary_storage_size");
    let _ = &value.user_data_u64; visit("user_data_u64");
    let _ = &value.user_data_string; visit("user_data_string");
    let _ = &value.user_data_pointer; visit("user_data_pointer");
    let _ = &value.user_data_pointer_size; visit("user_data_pointer_size");
}
