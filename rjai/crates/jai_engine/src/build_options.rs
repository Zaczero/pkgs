//! `Build_Options`: the schema-generated struct and its validation, target freeze,
//! and partial updates.

use crate::WorkspaceError;

include!("../generated/build_options.rs");

pub use jai_base::ArgumentConversionPolicy;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PublishedBuildOptions {
    values: BuildOptions,
    target: jai_semantic_model::FrozenTarget,
}

impl PublishedBuildOptions {
    pub(crate) fn admit(values: BuildOptions) -> Result<Self, WorkspaceError> {
        let target = values.frozen_target()?;
        values.validate_for_target(&target)?;
        Ok(Self { values, target })
    }
    pub(crate) fn values(&self) -> &BuildOptions {
        &self.values
    }
    pub(crate) fn target(&self) -> &jai_semantic_model::FrozenTarget {
        &self.target
    }
    pub(crate) fn set_compile_time_command_line(&mut self, arguments: Vec<Vec<u8>>) {
        self.values.compile_time_command_line = arguments;
    }
}

impl std::ops::Deref for PublishedBuildOptions {
    type Target = BuildOptions;
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

/// Compare a literal `OS` or `CPU` tag against the same bindings that
/// Preload receives. The schema-generated enums (not the supported backend
/// targets) determine which spellings are valid. Unknown means unresolved.
pub fn target_tag_matches(
    target: jai_semantic_model::TargetSpec,
    binding: &str,
    member: &str,
) -> Option<bool> {
    use serde::Deserialize;
    use serde::de::value::{Error, StrDeserializer};
    let tag = StrDeserializer::<Error>::new(member);
    let [(os, actual_os), (cpu, actual_cpu)] = target.compile_time_enum_bindings();
    if binding == os {
        OperatingSystemTag::deserialize(tag).ok()?;
        Some(actual_os == member)
    } else if binding == cpu {
        CpuTag::deserialize(tag).ok()?;
        Some(actual_cpu == member)
    } else {
        None
    }
}

pub fn public_target_tags(
    target: &jai_semantic_model::FrozenTarget,
) -> (OperatingSystemTag, CpuTag) {
    let os = match target.language_os() {
        jai_semantic_model::TargetOs::Linux => OperatingSystemTag::LINUX,
        jai_semantic_model::TargetOs::Windows => OperatingSystemTag::WINDOWS,
        jai_semantic_model::TargetOs::Macos => OperatingSystemTag::MACOS,
        jai_semantic_model::TargetOs::Wasm => OperatingSystemTag::WASM,
    };
    let cpu = match target.physical().cpu() {
        jai_semantic_model::TargetCpu::X64 => CpuTag::X64,
        jai_semantic_model::TargetCpu::Arm64 => CpuTag::ARM64,
        jai_semantic_model::TargetCpu::Wasm64 => CpuTag::CUSTOM,
    };
    (os, cpu)
}

pub use jai_base::RuntimeCheckMode;

impl From<ArrayBoundsCheck> for RuntimeCheckMode {
    fn from(value: ArrayBoundsCheck) -> Self {
        match value {
            ArrayBoundsCheck::OFF => Self::OFF,
            ArrayBoundsCheck::ON => Self::ON,
            ArrayBoundsCheck::ALWAYS => Self::ALWAYS,
        }
    }
}

impl From<FatalityCheck> for RuntimeCheckMode {
    fn from(value: FatalityCheck) -> Self {
        match value {
            FatalityCheck::OFF => Self::OFF,
            FatalityCheck::NONFATAL => Self::NONFATAL,
            FatalityCheck::FATAL => Self::FATAL,
        }
    }
}

impl From<ToggleCheck> for RuntimeCheckMode {
    fn from(value: ToggleCheck) -> Self {
        match value {
            ToggleCheck::OFF => Self::OFF,
            ToggleCheck::ON => Self::ON,
        }
    }
}

impl BuildOptions {
    pub fn apply_frozen_target(&mut self, target: &jai_semantic_model::FrozenTarget) {
        let (os, cpu) = public_target_tags(target);
        self.commonly_propagated.os_target = os;
        self.commonly_propagated.cpu_target = cpu;
        // A derived triple is not an override: storing it would stop a build
        // script from changing only os_target or cpu_target.
        self.commonly_propagated.llvm_options.target_system_triple = if target.codegen_triple()
            == target.physical().default_triple()
            && target.language_os() == target.physical().os()
        {
            String::new()
        } else {
            target.codegen_triple().into()
        };
        match target.delivery() {
            jai_semantic_model::TargetDelivery::Hosted => {},
            jai_semantic_model::TargetDelivery::Artifact => {
                self.output_type = OutputType::OBJECT_FILE;
                self.commonly_propagated.use_custom_link_command = false;
            },
            jai_semantic_model::TargetDelivery::CustomLink => {
                self.output_type = OutputType::EXECUTABLE;
                self.commonly_propagated.use_custom_link_command = true;
            },
            jai_semantic_model::TargetDelivery::CustomObject => {
                self.output_type = OutputType::OBJECT_FILE;
                self.commonly_propagated.use_custom_link_command = true;
            },
        }
    }
    /// Names and order of the declarative Build_Options fields.
    pub fn schema_field_names() -> &'static [&'static str] {
        BUILD_OPTIONS_FIELDS
    }

    pub fn runtime_check_enabled(mode: impl Into<RuntimeCheckMode>) -> bool {
        !matches!(mode.into(), RuntimeCheckMode::OFF)
    }
    pub fn runtime_check_fatal(mode: impl Into<RuntimeCheckMode>) -> bool {
        matches!(mode.into(), RuntimeCheckMode::FATAL)
    }
    pub fn validate(&self) -> Result<(), WorkspaceError> {
        let target = self.frozen_target()?;
        self.validate_for_target(&target)
    }

    fn validate_for_target(
        &self,
        target: &jai_semantic_model::FrozenTarget,
    ) -> Result<(), WorkspaceError> {
        if self.output_type.as_str().is_empty() {
            return Err(WorkspaceError::InvalidOptions(
                "output_type cannot be empty".into(),
            ));
        }
        match self.commonly_propagated.backend {
            Backend::X64 => {
                return Err(WorkspaceError::InvalidOptions(
                    "backend X64 is unavailable in this release; set backend to LLVM".into(),
                ));
            },
            Backend::LLVM => {},
        }
        if self.commonly_propagated.optimization_level > 3 {
            return Err(WorkspaceError::InvalidOptions(
                "optimization_level must be between 0 and 3".into(),
            ));
        }
        let llvm = &self.commonly_propagated.llvm_options;
        if llvm.code_gen_optimization_level > 3 {
            return Err(WorkspaceError::InvalidOptions(format!(
                "`llvm_options.code_gen_optimization_level` must be between 0 and 3 (got {})",
                llvm.code_gen_optimization_level
            )));
        }
        if llvm.code_gen_size_level > 2 {
            return Err(WorkspaceError::InvalidOptions(format!(
                "`llvm_options.code_gen_size_level` must be between 0 and 2 (got {})",
                llvm.code_gen_size_level
            )));
        }
        if self.commonly_propagated.maximum_polymorph_depth <= 0 {
            return Err(WorkspaceError::InvalidOptions(
                "maximum_polymorph_depth must be positive".into(),
            ));
        }
        if self
            .commonly_propagated
            .maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast
            < 0
        {
            return Err(WorkspaceError::InvalidOptions(
                "maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast cannot be negative".into(),
            ));
        }
        if self
            .commonly_propagated
            .max_bytecode_instructions_for_inlined_initializer
            < 0
        {
            return Err(WorkspaceError::InvalidOptions(
                "max_bytecode_instructions_for_inlined_initializer cannot be negative".into(),
            ));
        }
        if self.temporary_storage_size == 0 || self.temporary_storage_size > i64::MAX as u64 {
            return Err(WorkspaceError::InvalidOptions(
                "temporary_storage_size must fit a positive s64 byte count".into(),
            ));
        }
        self.resolved_debug_info_for(target)?;
        if self.commonly_propagated.interactive_bytecode_debugger {
            return Err(WorkspaceError::InvalidOptions(
                "compile-time source debugging is unavailable in this release; leave interactive_bytecode_debugger false; use GDB or LLDB to debug native programs".into(),
            ));
        }
        Ok(())
    }

    pub fn resolved_debug_info(&self) -> Result<DebugInfoType, WorkspaceError> {
        self.resolved_debug_info_for(&self.frozen_target()?)
    }

    pub fn resolved_debug_info_for(
        &self,
        target: &jai_semantic_model::FrozenTarget,
    ) -> Result<DebugInfoType, WorkspaceError> {
        if self.commonly_propagated.backend != Backend::LLVM {
            return Err(WorkspaceError::InvalidOptions(
                "backend X64 is unavailable in this release; set backend to LLVM".into(),
            ));
        }
        let requested = self.commonly_propagated.emit_debug_info;
        let codeview = target.os() == jai_semantic_model::TargetOs::Windows
            && !target.standalone_coff()
            && target.triple().environment() == jai_semantic_model::TripleEnv::Msvc;
        match requested {
            DebugInfoType::DEFAULT if codeview => Ok(DebugInfoType::CODEVIEW),
            DebugInfoType::DEFAULT if target.os() == jai_semantic_model::TargetOs::Windows => {
                Ok(DebugInfoType::NONE)
            },
            DebugInfoType::DEFAULT => Ok(DebugInfoType::DWARF),
            DebugInfoType::CODEVIEW if !codeview => Err(WorkspaceError::InvalidOptions(
                "CODEVIEW debug information requires a Windows MSVC target".into(),
            )),
            format => Ok(format),
        }
    }

    pub fn frozen_target(&self) -> Result<jai_semantic_model::FrozenTarget, WorkspaceError> {
        use jai_semantic_model::Target;
        let requested = match (
            self.commonly_propagated.os_target,
            self.commonly_propagated.cpu_target,
        ) {
            (OperatingSystemTag::LINUX, CpuTag::X64) => Target::LinuxX64,
            (OperatingSystemTag::LINUX, CpuTag::ARM64) => Target::LinuxArm64,
            (OperatingSystemTag::WASM, CpuTag::CUSTOM) => Target::Wasm64,
            (OperatingSystemTag::WINDOWS, CpuTag::X64) => Target::WindowsX64,
            (OperatingSystemTag::WINDOWS, CpuTag::ARM64) => Target::WindowsArm64,
            (OperatingSystemTag::MACOS, CpuTag::X64) => Target::MacosX64,
            (OperatingSystemTag::MACOS, CpuTag::ARM64) => Target::MacosArm64,
            (os, cpu) => {
                return Err(WorkspaceError::InvalidOptions(format!(
                    "unsupported target combination {}/{}; supported combinations: LINUX/X64, LINUX/ARM64, WASM/CUSTOM, WINDOWS/X64, WINDOWS/ARM64, MACOS/X64, MACOS/ARM64",
                    os.as_str().to_uppercase(),
                    cpu.as_str().to_uppercase()
                )));
            },
        };
        let delivery = match (
            self.output_type,
            self.commonly_propagated.use_custom_link_command,
        ) {
            (OutputType::OBJECT_FILE, true) => jai_semantic_model::TargetDelivery::CustomObject,
            (_, true) => jai_semantic_model::TargetDelivery::CustomLink,
            (
                OutputType::OBJECT_FILE
                | OutputType::STATIC_LIBRARY
                | OutputType::BITCODE
                | OutputType::LLVM_IR
                | OutputType::NO_OUTPUT,
                false,
            ) => jai_semantic_model::TargetDelivery::Artifact,
            (_, false) => jai_semantic_model::TargetDelivery::Hosted,
        };
        jai_semantic_model::FrozenTarget::resolve(
            requested,
            Some(&self.commonly_propagated.llvm_options.target_system_triple),
            delivery,
        )
        .map_err(WorkspaceError::InvalidOptions)
    }

    pub fn set_optimization_level(
        &mut self,
        code_level: u8,
        size_level: u8,
    ) -> Result<(), WorkspaceError> {
        if code_level > 3 || size_level > 2 {
            return Err(WorkspaceError::InvalidOptions(
                "optimization levels are out of range".into(),
            ));
        }
        self.commonly_propagated.optimization_level = code_level;
        self.commonly_propagated
            .llvm_options
            .code_gen_optimization_level = code_level;
        self.commonly_propagated.llvm_options.code_gen_size_level = size_level;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
