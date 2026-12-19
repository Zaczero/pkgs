use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{PrimitiveType, SemanticFingerprint};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum FloatFormat {
    Binary32,
    Binary64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TargetOs {
    Linux,
    Windows,
    Macos,
    Wasm,
}

impl TargetOs {
    pub const fn public_name(self) -> &'static str {
        match self {
            Self::Linux => "LINUX",
            Self::Windows => "WINDOWS",
            Self::Macos => "MACOS",
            Self::Wasm => "WASM",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TargetCpu {
    X64,
    Arm64,
    Wasm64,
}

impl TargetCpu {
    pub const fn public_name(self) -> &'static str {
        match self {
            Self::X64 => "X64",
            Self::Arm64 => "ARM64",
            Self::Wasm64 => "CUSTOM",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ObjectFormat {
    Elf,
    Coff,
    MachO,
    Wasm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TargetAbi {
    SysV,
    Win64,
    WindowsArm64,
    Aapcs64,
    DarwinArm64,
    Wasm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Target {
    LinuxX64,
    LinuxArm64,
    Wasm64,
    WindowsX64,
    WindowsArm64,
    MacosX64,
    MacosArm64,
}

impl Target {
    pub const ALL: [Self; 7] = [
        Self::LinuxX64,
        Self::LinuxArm64,
        Self::Wasm64,
        Self::WindowsX64,
        Self::WindowsArm64,
        Self::MacosX64,
        Self::MacosArm64,
    ];

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    pub const HOST: Self = Self::LinuxX64;
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    pub const HOST: Self = Self::LinuxArm64;
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    pub const HOST: Self = Self::MacosX64;
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    pub const HOST: Self = Self::MacosArm64;
    #[cfg(all(target_os = "windows", target_env = "msvc", target_arch = "x86_64"))]
    pub const HOST: Self = Self::WindowsX64;
    #[cfg(all(target_os = "windows", target_env = "msvc", target_arch = "aarch64"))]
    pub const HOST: Self = Self::WindowsArm64;

    pub fn from_name(name: &str) -> Option<Self> {
        let canonical = match name {
            "linux-x64" => Self::LinuxX64,
            "linux-aarch64" => Self::LinuxArm64,
            "windows-x64" => Self::WindowsX64,
            "windows-aarch64" => Self::WindowsArm64,
            "macos-x64" => Self::MacosX64,
            "macos-aarch64" => Self::MacosArm64,
            _ => return Self::ALL.into_iter().find(|t| t.name() == name),
        };
        Some(canonical)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::LinuxX64 => "linux-x86_64",
            Self::LinuxArm64 => "linux-arm64",
            Self::Wasm64 => "wasm64",
            Self::WindowsX64 => "windows-x86_64",
            Self::WindowsArm64 => "windows-arm64",
            Self::MacosX64 => "macos-x86_64",
            Self::MacosArm64 => "macos-arm64",
        }
    }
    pub const fn os(self) -> TargetOs {
        match self {
            Self::LinuxX64 | Self::LinuxArm64 => TargetOs::Linux,
            Self::Wasm64 => TargetOs::Wasm,
            Self::WindowsX64 | Self::WindowsArm64 => TargetOs::Windows,
            Self::MacosX64 | Self::MacosArm64 => TargetOs::Macos,
        }
    }
    pub const fn cpu(self) -> TargetCpu {
        match self {
            Self::LinuxX64 | Self::WindowsX64 | Self::MacosX64 => TargetCpu::X64,
            Self::LinuxArm64 | Self::WindowsArm64 | Self::MacosArm64 => TargetCpu::Arm64,
            Self::Wasm64 => TargetCpu::Wasm64,
        }
    }
    pub const fn object_format(self) -> ObjectFormat {
        match self {
            Self::LinuxX64 | Self::LinuxArm64 => ObjectFormat::Elf,
            Self::Wasm64 => ObjectFormat::Wasm,
            Self::WindowsX64 | Self::WindowsArm64 => ObjectFormat::Coff,
            Self::MacosX64 | Self::MacosArm64 => ObjectFormat::MachO,
        }
    }
    pub const fn abi(self) -> TargetAbi {
        match self {
            Self::LinuxX64 | Self::MacosX64 => TargetAbi::SysV,
            Self::MacosArm64 => TargetAbi::DarwinArm64,
            Self::LinuxArm64 => TargetAbi::Aapcs64,
            Self::Wasm64 => TargetAbi::Wasm,
            Self::WindowsX64 => TargetAbi::Win64,
            Self::WindowsArm64 => TargetAbi::WindowsArm64,
        }
    }
    pub const fn default_triple(self) -> &'static str {
        match self {
            Self::LinuxX64 => "x86_64-unknown-linux-gnu",
            Self::LinuxArm64 => "aarch64-unknown-linux-gnu",
            Self::Wasm64 => "wasm64-unknown-unknown",
            Self::WindowsX64 => "x86_64-pc-windows-msvc",
            Self::WindowsArm64 => "aarch64-pc-windows-msvc",
            Self::MacosX64 => "x86_64-apple-macosx11.0.0",
            Self::MacosArm64 => "arm64-apple-macosx11.0.0",
        }
    }
    pub const fn supports_x64_asm(self) -> bool {
        matches!(self.cpu(), TargetCpu::X64)
    }
    pub const fn public_tag_names(self) -> (&'static str, &'static str) {
        (self.os().public_name(), self.cpu().public_name())
    }
}

const _: () = assert!(Target::ALL.len() == std::mem::variant_count::<Target>());

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LayoutParams {
    pointer_size: u64,
    pointer_align: u64,
    bool_size: u64,
    int_size: u64,
    i128_align: u64,
    float_format: FloatFormat,
    string_size: u64,
    array_view_size: u64,
    resizable_array_size: u64,
    semantic_handle_size: u64,
}

impl LayoutParams {
    const CANONICAL: Self = Self {
        pointer_size: 8,
        pointer_align: 8,
        bool_size: 1,
        int_size: 8,
        i128_align: 16,
        float_format: FloatFormat::Binary32,
        string_size: 16,
        array_view_size: 16,
        resizable_array_size: 40,
        semantic_handle_size: 8,
    };

    pub const fn with_pointer_layout(mut self, size: u64, align: u64) -> Self {
        self.pointer_size = size;
        self.pointer_align = align;
        self
    }
    pub const fn with_int_size(mut self, size: u64) -> Self {
        self.int_size = size;
        self
    }
    pub const fn with_i128_align(mut self, alignment: u64) -> Self {
        self.i128_align = alignment;
        self
    }
    pub const fn with_string_size(mut self, size: u64) -> Self {
        self.string_size = size;
        self
    }
    pub const fn with_float_format(mut self, format: FloatFormat) -> Self {
        self.float_format = format;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TargetSpec {
    target: Target,
    layout: LayoutParams,
    language_os: TargetOs,
    runtime_provider: bool,
}

impl TargetSpec {
    pub const fn of(target: Target) -> Self {
        Self {
            target,
            layout: LayoutParams::CANONICAL,
            language_os: target.os(),
            runtime_provider: true,
        }
    }
    pub fn with_layout(target: Target, layout: LayoutParams) -> Result<Self, String> {
        if layout.pointer_size == 0
            || !layout.pointer_align.is_power_of_two()
            || !layout.int_size.is_power_of_two()
            || !layout.i128_align.is_power_of_two()
        {
            return Err("target pointer/integer size or alignment is invalid".into());
        }
        Ok(Self {
            target,
            layout,
            language_os: target.os(),
            runtime_provider: true,
        })
    }
    pub const fn target(self) -> Target {
        self.target
    }
    pub const fn layout(self) -> LayoutParams {
        self.layout
    }
    pub const fn name(self) -> &'static str {
        self.target.name()
    }
    pub const fn os(self) -> TargetOs {
        self.target.os()
    }
    pub const fn cpu(self) -> TargetCpu {
        self.target.cpu()
    }
    pub const fn abi(self) -> TargetAbi {
        self.target.abi()
    }
    pub const fn object_format(self) -> ObjectFormat {
        self.target.object_format()
    }
    /// Check the final linker spelling of a definition, not an import.
    pub fn reserves_context_symbol(self, name: &str) -> bool {
        if self.os() == TargetOs::Wasm {
            jai_runtime_abi::is_context_interface_symbol(name)
        } else {
            jai_runtime_abi::is_native_context_symbol(name)
        }
    }
    pub const fn pointer_size(self) -> u64 {
        self.layout.pointer_size
    }
    pub const fn pointer_align(self) -> u64 {
        self.layout.pointer_align
    }
    pub const fn bool_size(self) -> u64 {
        self.layout.bool_size
    }
    pub const fn int_size(self) -> u64 {
        self.layout.int_size
    }
    pub const fn i128_align(self) -> u64 {
        self.layout.i128_align
    }
    pub const fn float_format(self) -> FloatFormat {
        self.layout.float_format
    }
    pub const fn string_size(self) -> u64 {
        self.layout.string_size
    }
    pub const fn array_view_size(self) -> u64 {
        self.layout.array_view_size
    }
    pub const fn resizable_array_size(self) -> u64 {
        self.layout.resizable_array_size
    }
    pub const fn semantic_handle_size(self) -> u64 {
        self.layout.semantic_handle_size
    }
    /// Does this physical target have an RJAI runtime provider? This is not
    /// the language OS. A Linux build program can request an unhosted COFF
    /// object, while wasm64 has a guest provider rather than a host process.
    pub const fn has_runtime_provider(self) -> bool {
        self.runtime_provider
    }

    /// Names of the source-level target tags, independent of the object ABI.
    pub fn compile_time_enum_bindings(&self) -> [(&'static str, &'static str); 2] {
        [
            ("OS", self.language_os.public_name()),
            ("CPU", self.cpu().public_name()),
        ]
    }

    pub fn same_semantics(&self, other: &Self) -> bool {
        self == other
    }
    pub fn stable_fingerprint(&self) -> SemanticFingerprint {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-semantic-target-fingerprint-v1\0");
        hasher.update(&(self.name().len() as u64).to_le_bytes());
        hasher.update(self.name().as_bytes());
        hasher.update(self.language_os.public_name().as_bytes());
        self.append_layout_identity(&mut hasher);
        SemanticFingerprint(*hasher.finalize().as_bytes())
    }

    fn append_layout_identity(&self, hasher: &mut blake3::Hasher) {
        for dimension in [
            self.pointer_size(),
            self.pointer_align(),
            self.bool_size(),
            self.int_size(),
            self.i128_align(),
            self.string_size(),
            self.array_view_size(),
            self.resizable_array_size(),
            self.semantic_handle_size(),
        ] {
            hasher.update(&dimension.to_le_bytes());
        }
        if !self.runtime_provider {
            hasher.update(b"unhosted\0");
        }
        hasher.update(match self.float_format() {
            FloatFormat::Binary32 => b"binary32",
            FloatFormat::Binary64 => b"binary64",
        });
    }
    pub const fn linux_x86_64() -> Self {
        Self::of(Target::LinuxX64)
    }
    pub const fn windows_x86_64() -> Self {
        Self::of(Target::WindowsX64)
    }
    pub const fn float_primitive(self) -> PrimitiveType {
        match self.float_format() {
            FloatFormat::Binary32 => PrimitiveType::F32,
            FloatFormat::Binary64 => PrimitiveType::F64,
        }
    }
    pub const fn little_endian(self) -> bool {
        true
    }
    pub const fn link_page_size(self) -> u64 {
        match self.target {
            Target::MacosArm64 => 16384,
            _ => 4096,
        }
    }
    pub const fn has_native_snapshot_fault_owner(self) -> bool {
        match self.target {
            Target::LinuxX64 | Target::LinuxArm64 => true,
            Target::Wasm64
            | Target::WindowsX64
            | Target::WindowsArm64
            | Target::MacosX64
            | Target::MacosArm64 => false,
        }
    }
    pub fn for_vm(&self) -> Result<VmTarget<'_>, String> {
        if self.pointer_size() != 8 || self.pointer_align() != 8 {
            return Err("VM execution requires eight-byte little-endian pointers".into());
        }
        Ok(VmTarget(self))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct VmTarget<'a>(&'a TargetSpec);

impl std::fmt::Display for TargetSpec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.target.name())
    }
}

impl<'a> VmTarget<'a> {
    pub const fn spec(self) -> &'a TargetSpec {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TripleEnv {
    Gnu,
    Musl,
    Elf,
    Msvc,
    MinGw,
    Darwin,
    Bare,
    Unspecified,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Triple {
    text: Arc<str>,
    environment: TripleEnv,
    freestanding: bool,
}

impl Triple {
    fn parse(text: &str, requested: Target) -> Result<(Target, Self), String> {
        let text = text.trim().to_ascii_lowercase();
        let parts: Vec<_> = text.split('-').collect();
        if parts.len() < 3 || parts.iter().any(|part| part.is_empty()) {
            return Err(format!("malformed target triple `{text}`"));
        }
        let cpu = match parts[0] {
            "x86_64" | "amd64" => TargetCpu::X64,
            "aarch64" | "arm64" => TargetCpu::Arm64,
            "wasm64" => TargetCpu::Wasm64,
            "wasm32" => {
                return Err(
                    "Jai's WebAssembly target supports 64-bit pointers only (memory64); \
                     wasm32 is not supported. Set llvm_options.target_system_triple to \
                     \"wasm64-unknown-unknown\", os_target to .WASM and cpu_target to .CUSTOM"
                        .into(),
                );
            },
            other => {
                return Err(format!(
                    "unsupported 64-bit target architecture `{other}` in `{text}`"
                ));
            },
        };
        if cpu != requested.cpu() {
            return Err(format!(
                "target `{}` contradicts triple `{text}`",
                requested.name()
            ));
        }
        let (physical, environment, freestanding) = match parts.as_slice() {
            [_, _, "linux", "gnu"] => (linux_target(cpu)?, TripleEnv::Gnu, false),
            [_, "linux", "musl"] | [_, _, "linux", "musl"] => {
                (linux_target(cpu)?, TripleEnv::Musl, false)
            },
            [_, _, "linux", "elf"] => (linux_target(cpu)?, TripleEnv::Elf, false),
            [_, _, "none"] => (linux_target(cpu)?, TripleEnv::Bare, true),
            [_, _, "windows" | "win32", "msvc"] if cpu == TargetCpu::Arm64 => {
                (Target::WindowsArm64, TripleEnv::Msvc, false)
            },
            [_, _, "windows" | "win32" | "mingw32"] if cpu == TargetCpu::X64 => {
                (Target::WindowsX64, TripleEnv::Unspecified, false)
            },
            [_, _, "windows" | "win32" | "mingw32", environment] if cpu == TargetCpu::X64 => {
                let environment = match *environment {
                    "gnu" => TripleEnv::MinGw,
                    "msvc" => TripleEnv::Msvc,
                    "elf" => TripleEnv::Elf,
                    _ => return Err(format!("unsupported target environment in triple `{text}`")),
                };
                (Target::WindowsX64, environment, false)
            },
            [_, "apple", version] if version.starts_with("macosx") => {
                let physical = match cpu {
                    TargetCpu::X64 => Target::MacosX64,
                    TargetCpu::Arm64 => Target::MacosArm64,
                    TargetCpu::Wasm64 => {
                        return Err("a wasm64 architecture requires the WASM target".into());
                    },
                };
                let version = &version["macosx".len()..];
                // Mach-O packs the deployment target as 16.8.8. Keep the
                // minimum explicit: LLVM and LLD must not infer it from the host.
                let mut fields = version.split('.');
                let decimal =
                    |field: &str| !field.is_empty() && field.bytes().all(|b| b.is_ascii_digit());
                let major = fields
                    .next()
                    .filter(|s| decimal(s))
                    .and_then(|s| s.parse::<u16>().ok());
                if major.is_none_or(|v| v < 11)
                    || fields.clone().count() > 2
                    || !fields.all(|s| decimal(s) && s.parse::<u8>().is_ok())
                {
                    return Err(format!(
                        "expected a macOS deployment target of at least 11.0 in triple `{text}`"
                    ));
                }
                (physical, TripleEnv::Darwin, false)
            },
            ["wasm64", "unknown", "unknown"] => (Target::Wasm64, TripleEnv::Unspecified, false),
            ["wasm64", ..] => {
                return Err(format!(
                    "unsupported WebAssembly environment in triple `{text}`; WASI and \
                     emscripten are not part of the Jai target contract. Set \
                     llvm_options.target_system_triple to \"wasm64-unknown-unknown\" \
                     and provide the program's env host imports"
                ));
            },
            _ => {
                return Err(format!("unsupported target environment in triple `{text}`"));
            },
        };
        Ok((physical, Self {
            text: text.into(),
            environment,
            freestanding,
        }))
    }
    pub fn as_str(&self) -> &str {
        &self.text
    }
    pub const fn environment(&self) -> TripleEnv {
        self.environment
    }
    pub const fn freestanding(&self) -> bool {
        self.freestanding
    }
}

fn linux_target(cpu: TargetCpu) -> Result<Target, String> {
    match cpu {
        TargetCpu::X64 => Ok(Target::LinuxX64),
        TargetCpu::Arm64 => Ok(Target::LinuxArm64),
        TargetCpu::Wasm64 => Err("a wasm64 architecture requires the WASM target".into()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetDelivery {
    Hosted,
    /// Object, static library, bitcode, LLVM IR or no-output delivery without custom linking.
    Artifact,
    /// Custom linking whose output is not OBJECT_FILE.
    CustomLink,
    /// OBJECT_FILE with a custom link command, the sole cross-OS admission class.
    CustomObject,
}

impl TargetDelivery {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Hosted => "hosted",
            Self::Artifact => "artifact",
            Self::CustomLink => "custom-link",
            Self::CustomObject => "custom-object",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrozenTarget {
    spec: TargetSpec,
    triple: Triple,
    delivery: TargetDelivery,
}

impl Default for FrozenTarget {
    fn default() -> Self {
        Self::of(Target::HOST)
    }
}

impl std::ops::Deref for FrozenTarget {
    type Target = TargetSpec;
    fn deref(&self) -> &Self::Target {
        &self.spec
    }
}

impl FrozenTarget {
    pub fn of(target: Target) -> Self {
        Self::resolve(target, None, TargetDelivery::Hosted)
            .expect("catalogue target has a valid default delivery")
    }
    pub fn with_layout(spec: TargetSpec) -> Self {
        let mut frozen = Self::of(spec.target());
        frozen.spec.layout = spec.layout;
        frozen
    }
    pub fn with_semantic_spec(mut self, spec: TargetSpec) -> Result<Self, String> {
        if spec.target() != self.physical() {
            return Err(format!(
                "semantic target spec `{}` does not match frozen physical target `{}`",
                spec.target().name(),
                self.physical().name()
            ));
        }
        self.spec.layout = spec.layout;
        Ok(self)
    }
    pub fn resolve(
        requested: Target,
        triple: Option<&str>,
        delivery: TargetDelivery,
    ) -> Result<Self, String> {
        let text = triple
            .filter(|text| !text.trim().is_empty())
            .unwrap_or(requested.default_triple());
        let (physical, triple) = Triple::parse(text, requested)?;
        if physical != requested
            && !(delivery == TargetDelivery::CustomObject
                && requested == Target::LinuxX64
                && physical == Target::WindowsX64)
        {
            return Err(format!(
                "requested language OS {} for {} contradicts physical target {} in triple `{}`; an OS override is allowed only for OBJECT_FILE with a custom link",
                requested.os().public_name(),
                requested.name(),
                physical.name(),
                triple.as_str()
            ));
        }
        let windows = physical.os() == TargetOs::Windows;
        let msvc = triple.environment() == TripleEnv::Msvc;
        if delivery == TargetDelivery::Hosted && windows && !msvc {
            return Err(format!(
                "hosted WINDOWS/{} requires the MSVC ABI; use `{}` rather than `{}`",
                physical.cpu().public_name(),
                physical.default_triple(),
                triple.as_str()
            ));
        }
        // A standalone COFF handoff is not a Windows process even when
        // assembled with the same triple. Other COFF ABIs are object-only.
        Ok(Self {
            spec: TargetSpec {
                language_os: requested.os(),
                runtime_provider: !windows || (msvc && requested == physical),
                ..TargetSpec::of(physical)
            },
            triple,
            delivery,
        })
    }
    pub fn semantic(&self) -> &TargetSpec {
        &self.spec
    }
    pub const fn physical(&self) -> Target {
        self.spec.target()
    }
    pub const fn language_os(&self) -> TargetOs {
        self.spec.language_os
    }
    pub const fn delivery(&self) -> TargetDelivery {
        self.delivery
    }
    pub fn triple(&self) -> &Triple {
        &self.triple
    }
    /// LLVM and ld64 use the same target deployment floor, not the SDK version.
    pub fn macos_deployment_target(&self) -> Option<&str> {
        self.codegen_triple()
            .split_once("-apple-macosx")
            .map(|(_, version)| version)
    }
    pub fn codegen_triple(&self) -> &str {
        self.triple.as_str()
    }
    /// The Linux-language custom COFF handoff targets a standalone image
    /// with a preallocated stack, not a Windows process with a probing CRT.
    pub fn standalone_coff(&self) -> bool {
        self.delivery == TargetDelivery::CustomObject
            && self.language_os() == TargetOs::Linux
            && self.physical() == Target::WindowsX64
    }
    pub fn freestanding(&self) -> bool {
        self.triple.freestanding()
    }
    pub fn canonical_name(&self) -> String {
        format!(
            "{}{}",
            self.physical().name(),
            if self.freestanding() {
                "-freestanding"
            } else {
                ""
            }
        )
    }
    pub fn compile_time_enum_bindings(&self) -> [(&'static str, &'static str); 2] {
        self.spec.compile_time_enum_bindings()
    }
    pub fn fingerprint(&self) -> SemanticFingerprint {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-frozen-target-fingerprint-v1\0");
        for text in [
            self.physical().name(),
            self.language_os().public_name(),
            self.codegen_triple(),
        ] {
            hasher.update(&(text.len() as u64).to_le_bytes());
            hasher.update(text.as_bytes());
        }
        hasher.update(&[self.freestanding() as u8]);
        self.spec.append_layout_identity(&mut hasher);
        SemanticFingerprint(*hasher.finalize().as_bytes())
    }
    pub fn cache_key(&self) -> String {
        self.fingerprint().to_hex().to_string()
    }
    pub fn same_semantics(&self, other: &Self) -> bool {
        self.spec == other.spec && self.triple == other.triple
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosted_windows_requires_msvc_and_retains_foreign_object_choices() {
        let hosted = FrozenTarget::of(Target::WindowsX64);
        assert_eq!(hosted.delivery(), TargetDelivery::Hosted);
        assert!(hosted.has_runtime_provider());
        for triple in [
            "x86_64-unknown-windows",
            "x86_64-pc-windows-gnu",
            "x86_64-pc-windows-elf",
        ] {
            assert!(
                FrozenTarget::resolve(Target::WindowsX64, Some(triple), TargetDelivery::Hosted)
                    .unwrap_err()
                    .contains("MSVC")
            );
            let object =
                FrozenTarget::resolve(Target::WindowsX64, Some(triple), TargetDelivery::Artifact)
                    .unwrap();
            assert!(!object.has_runtime_provider());
        }
    }

    #[test]
    fn windows_arm64_uses_msvc_without_extending_the_standalone_x64_handoff() {
        let target = FrozenTarget::of(Target::WindowsArm64);
        assert_eq!(target.physical().public_tag_names(), ("WINDOWS", "ARM64"));
        assert_eq!(target.abi(), TargetAbi::WindowsArm64);
        assert_eq!(target.object_format(), ObjectFormat::Coff);
        assert_eq!(target.codegen_triple(), "aarch64-pc-windows-msvc");
        assert!(target.has_runtime_provider());
        assert!(!target.physical().supports_x64_asm());
        for (requested, triple) in [
            (Target::WindowsArm64, "aarch64-pc-windows-gnu"),
            (Target::WindowsArm64, "x86_64-pc-windows-msvc"),
            (Target::LinuxArm64, "aarch64-pc-windows-msvc"),
        ] {
            assert!(
                FrozenTarget::resolve(requested, Some(triple), TargetDelivery::CustomObject)
                    .is_err()
            );
        }
    }

    #[test]
    fn mach_o_freezes_cpu_and_deployment_target_together() {
        for (physical, abi, page) in [
            (Target::MacosX64, TargetAbi::SysV, 4096),
            (Target::MacosArm64, TargetAbi::DarwinArm64, 16384),
        ] {
            let target = FrozenTarget::of(physical);
            assert_eq!(target.object_format(), ObjectFormat::MachO);
            assert_eq!(target.abi(), abi);
            assert_eq!(target.link_page_size(), page);
            assert_eq!(target.macos_deployment_target(), Some("11.0.0"));
            let newer = target.codegen_triple().replace("11.0.0", "14.1");
            let next =
                FrozenTarget::resolve(physical, Some(&newer), TargetDelivery::Hosted).unwrap();
            assert_eq!(next.macos_deployment_target(), Some("14.1"));
            assert_ne!(target.fingerprint(), next.fingerprint());
            for version in ["", "-1", "10.15", "11.2.3.4", "11.256.4", "12.0.0-beta"] {
                let bad = newer.replace("14.1", version);
                assert!(
                    FrozenTarget::resolve(physical, Some(&bad), TargetDelivery::Artifact).is_err(),
                    "{bad}"
                );
            }
        }
    }

    // The object exception is bounded to LinuxX64 -> WindowsX64 CustomObject.
    #[test]
    fn custom_cross_os_delivery_requires_linux_to_windows_custom_object() {
        for delivery in [
            TargetDelivery::Hosted,
            TargetDelivery::Artifact,
            TargetDelivery::CustomLink,
        ] {
            let error =
                FrozenTarget::resolve(Target::LinuxX64, Some("x86_64-unknown-windows"), delivery)
                    .unwrap_err();
            assert!(
                error.contains("an OS override is allowed only for OBJECT_FILE with a custom link")
            );
        }
        let error = FrozenTarget::resolve(
            Target::WindowsX64,
            Some("x86_64-unknown-linux-gnu"),
            TargetDelivery::CustomObject,
        )
        .unwrap_err();
        assert!(error.contains("WINDOWS") && error.contains("linux"));
    }

    // Delivery is an admission witness, not semantic cache identity.
    #[test]
    fn admitted_deliveries_are_distinct_witnesses_but_share_semantic_identity() {
        let deliveries = [
            TargetDelivery::Hosted,
            TargetDelivery::Artifact,
            TargetDelivery::CustomLink,
            TargetDelivery::CustomObject,
        ];
        let targets = deliveries
            .map(|delivery| FrozenTarget::resolve(Target::LinuxX64, None, delivery).unwrap());
        for (index, target) in targets.iter().enumerate() {
            assert_eq!(target.delivery(), deliveries[index]);
            for other in &targets[index + 1..] {
                assert_ne!(target, other);
                assert!(target.same_semantics(other));
                assert_eq!(target.fingerprint(), other.fingerprint());
                assert_eq!(target.cache_key(), other.cache_key());
            }
        }
    }

    // Triple intent remains part of target semantics even when layout matches.
    #[test]
    fn target_configuration_identity_excludes_only_delivery() {
        let linux = FrozenTarget::of(Target::LinuxX64);
        let bare = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-none"),
            TargetDelivery::Hosted,
        )
        .unwrap();
        assert!(!linux.same_semantics(&bare));
        assert_ne!(linux.fingerprint(), bare.fingerprint());
    }

    // Accepted aliases preserve triple spelling and environment.
    #[test]
    fn accepted_triple_aliases_preserve_exact_spelling_and_environment() {
        let cases = [
            (
                Target::LinuxX64,
                "x86_64-unknown-linux-gnu",
                TripleEnv::Gnu,
                false,
            ),
            (
                Target::LinuxX64,
                "amd64-unknown-linux-gnu",
                TripleEnv::Gnu,
                false,
            ),
            (
                Target::LinuxArm64,
                "aarch64-unknown-linux-gnu",
                TripleEnv::Gnu,
                false,
            ),
            (
                Target::LinuxArm64,
                "arm64-unknown-linux-gnu",
                TripleEnv::Gnu,
                false,
            ),
            (
                Target::LinuxX64,
                "x86_64-linux-musl",
                TripleEnv::Musl,
                false,
            ),
            (
                Target::LinuxX64,
                "x86_64-unknown-linux-musl",
                TripleEnv::Musl,
                false,
            ),
            (
                Target::LinuxX64,
                "x86_64-unknown-linux-elf",
                TripleEnv::Elf,
                false,
            ),
            (
                Target::LinuxX64,
                "x86_64-unknown-none",
                TripleEnv::Bare,
                true,
            ),
            (
                Target::LinuxArm64,
                "aarch64-linux-musl",
                TripleEnv::Musl,
                false,
            ),
            (
                Target::LinuxArm64,
                "aarch64-unknown-linux-musl",
                TripleEnv::Musl,
                false,
            ),
            (
                Target::LinuxArm64,
                "aarch64-unknown-linux-elf",
                TripleEnv::Elf,
                false,
            ),
            (
                Target::LinuxArm64,
                "aarch64-unknown-none",
                TripleEnv::Bare,
                true,
            ),
            (
                Target::WindowsX64,
                "x86_64-unknown-windows",
                TripleEnv::Unspecified,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-unknown-win32",
                TripleEnv::Unspecified,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-unknown-mingw32",
                TripleEnv::Unspecified,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-windows-msvc",
                TripleEnv::Msvc,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-win32-msvc",
                TripleEnv::Msvc,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-mingw32-msvc",
                TripleEnv::Msvc,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-windows-gnu",
                TripleEnv::MinGw,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-win32-gnu",
                TripleEnv::MinGw,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-mingw32-gnu",
                TripleEnv::MinGw,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-windows-elf",
                TripleEnv::Elf,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-win32-elf",
                TripleEnv::Elf,
                false,
            ),
            (
                Target::WindowsX64,
                "x86_64-pc-mingw32-elf",
                TripleEnv::Elf,
                false,
            ),
            (
                Target::Wasm64,
                "wasm64-unknown-unknown",
                TripleEnv::Unspecified,
                false,
            ),
        ];
        for (requested, text, environment, bare) in cases {
            let target =
                FrozenTarget::resolve(requested, Some(text), TargetDelivery::Artifact).unwrap();
            assert_eq!(target.physical(), requested, "{text}");
            assert_eq!(target.codegen_triple(), text);
            assert_eq!(target.triple().environment(), environment, "{text}");
            assert_eq!(target.freestanding(), bare, "{text}");
        }
    }

    // Custom COFF keeps the requested language OS and physical Windows layout.
    #[test]
    fn custom_coff_retains_linux_source_bindings_and_win64_physical_layout() {
        let target = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-windows"),
            TargetDelivery::CustomObject,
        )
        .unwrap();
        assert_eq!(target.compile_time_enum_bindings(), [
            ("OS", "LINUX"),
            ("CPU", "X64")
        ]);
        assert!(target.standalone_coff());
        assert!(!target.has_runtime_provider());
        assert!(!FrozenTarget::of(Target::WindowsX64).standalone_coff());
        assert!(!FrozenTarget::of(Target::LinuxX64).standalone_coff());
        assert_eq!(target.physical(), Target::WindowsX64);
        assert_eq!(target.semantic().object_format(), ObjectFormat::Coff);
        assert_eq!(target.semantic().abi(), TargetAbi::Win64);
    }

    #[test]
    fn semantic_layout_updates_preserve_frozen_admission_and_physical_target() {
        let target = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-none"),
            TargetDelivery::Hosted,
        )
        .unwrap();
        let spec = TargetSpec::with_layout(
            Target::LinuxX64,
            target.semantic().layout().with_int_size(4),
        )
        .unwrap();
        let target = target.with_semantic_spec(spec).unwrap();
        assert_eq!(target.physical(), Target::LinuxX64);
        assert_eq!(target.codegen_triple(), "x86_64-unknown-none");
        assert_eq!(target.delivery(), TargetDelivery::Hosted);
        assert!(target.freestanding());
        assert_eq!(target.semantic().int_size(), 4);

        assert!(
            target
                .with_semantic_spec(TargetSpec::of(Target::WindowsX64))
                .is_err()
        );
    }

    // Hosted Windows triples contradict the requested language OS.
    #[test]
    fn hosted_target_rejects_a_windows_triple_with_both_os_names() {
        let error = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-windows"),
            TargetDelivery::Hosted,
        )
        .unwrap_err();
        assert!(error.contains("LINUX") && error.contains("windows"));
    }

    // Wasm64 uses memory64/CUSTOM; wasm32 and WASI triples are rejected.
    #[test]
    fn wasm_target_is_memory64_and_uses_the_custom_public_cpu() {
        let target = FrozenTarget::of(Target::Wasm64);
        assert_eq!(target.semantic().pointer_size(), 8);
        assert_eq!(target.codegen_triple(), "wasm64-unknown-unknown");
        assert_eq!(target.compile_time_enum_bindings(), [
            ("OS", "WASM"),
            ("CPU", "CUSTOM")
        ]);
        assert!(
            FrozenTarget::resolve(
                Target::Wasm64,
                Some("wasm32-unknown-unknown"),
                TargetDelivery::Hosted
            )
            .is_err()
        );
        assert!(
            FrozenTarget::resolve(
                Target::Wasm64,
                Some("wasm64-unknown-wasi"),
                TargetDelivery::Hosted
            )
            .is_err()
        );
    }

    // Invalid synthetic layouts fail at construction, not at a later read.
    #[test]
    fn layout_construction_rejects_invalid_dimensions() {
        let layout = TargetSpec::of(Target::LinuxX64)
            .layout()
            .with_pointer_layout(0, 3);
        assert!(TargetSpec::with_layout(Target::LinuxX64, layout).is_err());
        let spec = TargetSpec::with_layout(
            Target::LinuxX64,
            TargetSpec::of(Target::LinuxX64)
                .layout()
                .with_pointer_layout(4, 4),
        )
        .unwrap();
        assert!(spec.for_vm().is_err());
    }

    // The catalogue pins each public physical-target facet and pointer width.
    #[test]
    fn catalogue_facets_are_total_and_layouts_are_64_bit() {
        for target in Target::ALL {
            let frozen = FrozenTarget::of(target);
            assert_eq!(Target::from_name(target.name()), Some(target));
            assert_eq!(frozen.physical(), target);
            assert_eq!(frozen.semantic().pointer_size(), 8);
            assert!(frozen.semantic().for_vm().is_ok());
            assert_eq!(target.public_tag_names().0, target.os().public_name());
        }
    }

    // Retained target identity includes synthetic layout dimensions.
    #[test]
    fn synthetic_layouts_have_distinct_frozen_identities() {
        let canonical = FrozenTarget::of(Target::LinuxX64);
        let modified = FrozenTarget::with_layout(
            TargetSpec::with_layout(
                Target::LinuxX64,
                canonical.layout().with_float_format(FloatFormat::Binary64),
            )
            .unwrap(),
        );
        assert_ne!(canonical.fingerprint(), modified.fingerprint());
    }

    // Three-component COFF leaves CRT unspecified; bare Linux intent stays freestanding.
    #[test]
    fn parsed_environment_preserves_unspecified_coff_and_freestanding_elf() {
        let coff = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-windows"),
            TargetDelivery::CustomObject,
        )
        .unwrap();
        assert_eq!(coff.triple().environment(), TripleEnv::Unspecified);
        assert!(!coff.freestanding());
        let bare = FrozenTarget::resolve(
            Target::LinuxX64,
            Some("x86_64-unknown-none"),
            TargetDelivery::Hosted,
        )
        .unwrap();
        assert_eq!(bare.triple().environment(), TripleEnv::Bare);
        assert!(bare.freestanding());
        assert_eq!(bare.physical(), Target::LinuxX64);
    }
}
