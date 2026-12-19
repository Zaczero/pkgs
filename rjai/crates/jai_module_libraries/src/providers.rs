use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};

use serde::{Deserialize, Serialize};

use crate::ModuleLibraryIdentity;

#[cfg(unix)]
#[path = "provider_files.rs"]
mod provider_files;

#[cfg(windows)]
#[path = "provider_files/windows.rs"]
mod provider_files;

#[cfg(not(any(unix, windows)))]
#[path = "provider_files_unsupported.rs"]
mod provider_files;

use provider_files::{OwnedProviderFiles, SourceDirectory};
#[path = "provider_capture.rs"]
mod provider_capture;
use provider_capture::{
    capture_build_receipt, capture_installed_manifest, document_image_path,
    validate_installed_manifest_metadata,
};
#[path = "providers/installation.rs"]
mod installation;
pub use installation::{
    CompletedProviderBindings, GenerationError, GenerationRunnerError, InstallationFile,
    ProviderInstallationPlan,
};

#[path = "providers/sysroot.rs"]
mod sysroot;
pub use sysroot::freetype_sysroot_identity;

pub const PROVIDER_SCHEMA_VERSION: u32 = 1;
pub const PROVIDER_RECEIPT_ENV: &str = "JAI_NATIVE_PROVIDER_RECEIPTS";
pub const INSTALLED_PROVIDER_MANIFEST_PATH: &str = "lib/jai/native-providers.json";

/// The fixed STB provider recipe, shared by the build script that runs it, the
/// receipt it records and the validator that admits that receipt. `-z lazy`
/// keeps `DF_BIND_NOW`, which a hardened compiler wrapper adds by default, out
/// of the provider's `DT_FLAGS`; the loader contract admits only static TLS.
pub const STB_COMPILE_ARGUMENTS: [&str; 9] = [
    "-c",
    "-O2",
    "-fPIC",
    "-fno-ident",
    "-I",
    "<vendor-stb>",
    "-o",
    "<provider-object>",
    "<wrapper-source>",
];

/// Select memory-only STB compilation for targets without a hosted file service.
pub fn stb_compile_arguments(provider: ModuleLibraryIdentity, abi: ProviderAbi) -> Vec<String> {
    let mut arguments = STB_COMPILE_ARGUMENTS.map(str::to_owned).to_vec();
    if abi.is_msvc() {
        arguments.retain(|argument| argument != "-fPIC");
        arguments.push("-fms-runtime-lib=dll".into());
    }
    if abi == ProviderAbi::Wasm64 {
        arguments.extend(
            [
                "--target=wasm64-unknown-unknown",
                "-ffreestanding",
                "-mbulk-memory",
                "-ffunction-sections",
                "-fdata-sections",
                "-I",
                "<guest-include>",
            ]
            .map(str::to_owned),
        );
    }
    if !abi.supports_shared_objects() {
        match provider {
            ModuleLibraryIdentity::StbImage => arguments.push("-DSTBI_NO_STDIO".into()),
            ModuleLibraryIdentity::StbImageWrite => arguments.push("-DSTBI_WRITE_NO_STDIO".into()),
            ModuleLibraryIdentity::StbVorbis => arguments.push("-DSTB_VORBIS_NO_STDIO".into()),
            _ => {},
        }
    }
    arguments
}
/// The fixed FreeType CMake configure arguments after the source, build and
/// tool selections. `{ON|OFF}` stands for the static or shared build; the
/// shared linker flag keeps `DF_BIND_NOW` out of the shared object for the
/// reason given at `STB_COMPILE_ARGUMENTS`.
pub const FREETYPE_CONFIGURE_ARGUMENTS: [&str; 13] = [
    "-G",
    "Unix Makefiles",
    "-DCMAKE_BUILD_TYPE=Release",
    "-DCMAKE_POSITION_INDEPENDENT_CODE=ON",
    "-DBUILD_SHARED_LIBS={ON|OFF}",
    "-DCMAKE_SHARED_LINKER_FLAGS=-Wl,-z,lazy",
    "-DFT_DISABLE_ZLIB=ON",
    "-DFT_DISABLE_BZIP2=ON",
    "-DFT_DISABLE_PNG=ON",
    "-DFT_DISABLE_HARFBUZZ=ON",
    "-DFT_DISABLE_BROTLI=ON",
    "-DFT_DYNAMIC_HARFBUZZ=OFF",
    "-DFT_ENABLE_ERROR_STRINGS=OFF",
];

/// The generator runs on the producer host, which may differ from both
/// the artifact target and the machine validating the receipt.
pub fn freetype_configure_arguments(abi: ProviderAbi, cargo_host: &str) -> Vec<String> {
    let mut arguments = FREETYPE_CONFIGURE_ARGUMENTS.map(str::to_owned).to_vec();
    if matches!(
        abi,
        ProviderAbi::WindowsX86_64Msvc
            | ProviderAbi::WindowsAarch64Msvc
            | ProviderAbi::MacosX86_64
            | ProviderAbi::MacosAarch64
    ) {
        arguments.retain(|argument| !argument.starts_with("-DCMAKE_SHARED_LINKER_FLAGS="));
    }
    if abi.is_msvc()
        || (abi == ProviderAbi::Wasm64
            && ProviderAbi::from_target_triple(cargo_host).is_ok_and(ProviderAbi::is_msvc))
    {
        arguments[1] = "Ninja".into();
    }
    if abi.is_msvc() {
        // Ninja try_compile projects otherwise request the debug MSVC CRT,
        // even though the provider itself is built in Release.
        arguments.push("-DCMAKE_TRY_COMPILE_CONFIGURATION=Release".into());
    }
    if abi == ProviderAbi::WindowsAarch64Msvc {
        arguments.extend([
            "-DCMAKE_SYSTEM_NAME=Windows".into(),
            "-DCMAKE_SYSTEM_PROCESSOR=ARM64".into(),
            "-DCMAKE_C_COMPILER_TARGET=aarch64-pc-windows-msvc".into(),
        ]);
    }
    if matches!(abi, ProviderAbi::MacosX86_64 | ProviderAbi::MacosAarch64) {
        arguments.extend([
            "-DCMAKE_PLATFORM_NO_VERSIONED_SONAME=ON".into(),
            "-DCMAKE_BUILD_WITH_INSTALL_NAME_DIR=ON".into(),
            "-DCMAKE_INSTALL_NAME_DIR=@rpath".into(),
        ]);
    }
    if abi == ProviderAbi::Wasm64 {
        arguments.extend(["-DCMAKE_C_COMPILER_TARGET=wasm64-unknown-unknown", "-DCMAKE_SYSROOT=<guest-sysroot>", "-DCMAKE_C_FLAGS=-ffreestanding -mbulk-memory -ffunction-sections -fdata-sections -fwasm-exceptions -mllvm -wasm-enable-sjlj -mllvm -wasm-use-legacy-eh=false"].map(str::to_owned));
    }
    if !abi.supports_shared_objects() {
        arguments.extend([
            "-DCMAKE_SYSTEM_NAME=Generic".into(),
            "-DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY".into(),
        ]);
    }
    arguments
}
pub const STB_ARCHIVE_ARGUMENTS: [&str; 3] = ["rcsD", "<provider-archive>", "<provider-object>"];
pub const STB_SHARED_ARGUMENTS: [&str; 7] = [
    "-shared",
    "-Wl,-z,lazy",
    "-Wl,--build-id=none",
    "-o",
    "<provider-shared-object>",
    "<provider-object>",
    "-lm",
];
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[serde(rename_all = "snake_case")]
pub enum ProviderDocumentKind {
    BuildReceipt,
    InstalledManifest,
}

/// One exact native ABI represented by the finite provider inventory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProviderAbi {
    LinuxX86_64Gnu,
    LinuxAarch64Gnu,
    Aarch64Freestanding,
    Wasm64,
    WindowsX86_64Msvc,
    WindowsAarch64Msvc,
    MacosX86_64,
    MacosAarch64,
}

// Clang may append the deployment or toolset version to its reported target.
// A suffix is not another ABI, but an arbitrary environment is not a version.
fn versioned_target(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|version| {
        version.is_empty()
            || version
                .split('.')
                .all(|field| !field.is_empty() && field.bytes().all(|byte| byte.is_ascii_digit()))
    })
}

impl ProviderAbi {
    pub fn from_compiler_target(triple: &str) -> Result<Self, ProviderError> {
        match triple {
            "x86_64-linux-gnu" => Ok(Self::LinuxX86_64Gnu),
            "aarch64-linux-gnu" => Ok(Self::LinuxAarch64Gnu),
            "aarch64-none-elf" => Ok(Self::Aarch64Freestanding),
            _ => Self::from_target_triple(triple).map_err(|_| {
                ProviderError::new(format!(
                    "native compiler target `{triple}` has no bundled-provider ABI"
                ))
            }),
        }
    }

    pub fn from_target_triple(triple: &str) -> Result<Self, ProviderError> {
        let parts = triple.split('-').collect::<Vec<_>>();
        match parts.as_slice() {
            ["x86_64" | "amd64", vendor, "linux", "gnu"] if !vendor.is_empty() => {
                Ok(Self::LinuxX86_64Gnu)
            },
            ["aarch64" | "arm64", vendor, "linux", "gnu"] if !vendor.is_empty() => {
                Ok(Self::LinuxAarch64Gnu)
            },
            ["aarch64" | "arm64", vendor, "none"] if !vendor.is_empty() => {
                Ok(Self::Aarch64Freestanding)
            },
            ["x86_64" | "amd64", "pc" | "unknown", "windows", env]
                if versioned_target(env, "msvc") =>
            {
                Ok(Self::WindowsX86_64Msvc)
            },
            ["aarch64" | "arm64", "pc" | "unknown", "windows", env]
                if versioned_target(env, "msvc") =>
            {
                Ok(Self::WindowsAarch64Msvc)
            },
            [arch, "apple", os]
                if versioned_target(os, "darwin")
                    || versioned_target(os, "macosx")
                    || versioned_target(os, "macos") =>
            {
                match *arch {
                    "x86_64" => Ok(Self::MacosX86_64),
                    "aarch64" | "arm64" => Ok(Self::MacosAarch64),
                    _ => Err(ProviderError::new(format!(
                        "unsupported macOS provider architecture `{arch}`"
                    ))),
                }
            },
            ["wasm64", "unknown", "unknown"] => Ok(Self::Wasm64),
            _ => Err(ProviderError::new(format!(
                "no bundled native-provider ABI is defined for target `{triple}`"
            ))),
        }
    }

    pub fn current_process() -> Result<Self, ProviderError> {
        if cfg!(all(
            target_os = "linux",
            target_arch = "x86_64",
            target_env = "gnu"
        )) {
            Ok(Self::LinuxX86_64Gnu)
        } else if cfg!(all(
            target_os = "linux",
            target_arch = "aarch64",
            target_env = "gnu"
        )) {
            Ok(Self::LinuxAarch64Gnu)
        } else if cfg!(all(
            target_os = "windows",
            target_arch = "x86_64",
            target_env = "msvc"
        )) {
            Ok(Self::WindowsX86_64Msvc)
        } else if cfg!(all(
            target_os = "windows",
            target_arch = "aarch64",
            target_env = "msvc"
        )) {
            Ok(Self::WindowsAarch64Msvc)
        } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
            Ok(Self::MacosX86_64)
        } else if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            Ok(Self::MacosAarch64)
        } else {
            Err(ProviderError::new(format!(
                "bundled host providers are unsupported in this process ABI ({}-{})",
                std::env::consts::ARCH,
                std::env::consts::OS
            )))
        }
    }

    pub const fn canonical_name(self) -> &'static str {
        match self {
            Self::LinuxX86_64Gnu => "linux-x86_64-gnu",
            Self::LinuxAarch64Gnu => "linux-aarch64-gnu",
            Self::Aarch64Freestanding => "aarch64-freestanding",
            Self::Wasm64 => "wasm64",
            Self::WindowsX86_64Msvc => "windows-x86_64-msvc",
            Self::WindowsAarch64Msvc => "windows-aarch64-msvc",
            Self::MacosX86_64 => "macos-x86_64",
            Self::MacosAarch64 => "macos-aarch64",
        }
    }

    pub const fn is_msvc(self) -> bool {
        matches!(self, Self::WindowsX86_64Msvc | Self::WindowsAarch64Msvc)
    }

    /// Whether this target has a platform shared-object loader.
    pub const fn supports_shared_objects(self) -> bool {
        self.shared_extension().is_some()
    }

    /// Clang driver arguments. Expand `<provider-exports>` to `/DEF:path`;
    /// the generated import library would collide with the static archive.
    /// Expand `<provider-install-name>` to `@rpath/` plus the dylib filename.
    pub const fn stb_shared_arguments(self) -> &'static [&'static str] {
        match self {
            Self::LinuxX86_64Gnu | Self::LinuxAarch64Gnu => &STB_SHARED_ARGUMENTS,
            Self::MacosX86_64 | Self::MacosAarch64 => &[
                "-dynamiclib",
                "-install_name",
                "<provider-install-name>",
                "-o",
                "<provider-shared-object>",
                "<provider-object>",
            ],
            Self::WindowsX86_64Msvc | Self::WindowsAarch64Msvc => &[
                "-shared",
                "-fuse-ld=lld",
                // Clang's GNU driver injects libcmt on the link line even
                // when the object was compiled with -fms-runtime-lib=dll.
                "-Xlinker",
                "/NODEFAULTLIB:libcmt",
                "-Xlinker",
                "/DEFAULTLIB:msvcrt",
                "-o",
                "<provider-shared-object>",
                "<provider-object>",
                "-Xlinker",
                "<provider-exports>",
                "-Xlinker",
                "/NOIMPLIB",
            ],
            Self::Aarch64Freestanding | Self::Wasm64 => &[],
        }
    }

    pub const fn shared_extension(self) -> Option<&'static str> {
        match self {
            Self::LinuxX86_64Gnu | Self::LinuxAarch64Gnu => Some("so"),
            Self::MacosX86_64 | Self::MacosAarch64 => Some("dylib"),
            Self::WindowsX86_64Msvc | Self::WindowsAarch64Msvc => Some("dll"),
            Self::Aarch64Freestanding | Self::Wasm64 => None,
        }
    }
}

/// The only artifact kinds accepted for bundled providers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ArtifactKind {
    StaticArchive,
    SharedObject,
}

impl ModuleLibraryIdentity {
    /// Filename in a producer's `native` directory, independent of the Jai
    /// library declaration and the installed archive projection.
    pub fn development_artifact_filename(
        self,
        kind: ArtifactKind,
        abi: ProviderAbi,
    ) -> Option<String> {
        let declaration = self.relative_library_path();
        let basename = declaration
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .expect("provider declarations have UTF-8 basenames");
        let extension = match kind {
            ArtifactKind::StaticArchive if abi.is_msvc() => "lib",
            ArtifactKind::StaticArchive => "a",
            ArtifactKind::SharedObject => abi.shared_extension()?,
        };
        let prefix = if abi.is_msvc() { "" } else { "lib" };
        Some(format!("{prefix}{basename}.{extension}"))
    }
}

/// The boundary at which a provider is consumed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderUse {
    HostLoad,
    TargetLink(ProviderAbi),
}

/// A content identity whose path is relative to its receipt or installation root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    /// Relative to the receipt directory for development, and the installation
    /// root for installed manifests.
    #[serde(serialize_with = "inventory::serialize_relative")]
    pub relative_path: PathBuf,
    pub blake3: [u8; 32],
}

/// The complete configured public include tree for one provider build.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderTree {
    /// Relative to the same base as `FileIdentity::relative_path`.
    #[serde(serialize_with = "inventory::serialize_relative")]
    pub include_root: PathBuf,
    pub files: Vec<FileIdentity>,
}

/// One native artifact and the exact kind it can satisfy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeArtifact {
    pub kind: ArtifactKind,
    pub file: FileIdentity,
}

/// Immutable build identity and payload inventory for one provider ABI.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBuild {
    pub provider: ModuleLibraryIdentity,
    pub abi: ProviderAbi,
    pub source_id: [u8; 32],
    pub configuration: FileIdentity,
    pub headers: HeaderTree,
    pub artifacts: Vec<NativeArtifact>,
    /// Receipt field retained for producers; admitted providers leave it empty.
    pub link_dependencies: Vec<FileIdentity>,
    /// Receipt field retained for producers; admitted providers leave it empty.
    pub runtime_dependencies: Vec<FileIdentity>,
    pub notices: Vec<FileIdentity>,
}

/// One exact executable selected by a provider recipe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolIdentity {
    pub filename: String,
    pub blake3: [u8; 32],
}

/// The content identity of an explicitly selected CMake toolchain file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolchainFileIdentity {
    pub filename: String,
    pub blake3: [u8; 32],
    pub path_id: [u8; 32],
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildEnvironment {
    pub cflags: String,
    pub ldflags: String,
    pub toolchain_file: Option<ToolchainFileIdentity>,
    pub relevant_variables: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StbRecipeConfiguration {
    pub cc: ToolIdentity,
    pub ar: ToolIdentity,
    pub compile_arguments: Vec<String>,
    pub archive_arguments: Vec<String>,
    pub shared_arguments: Vec<String>,
    pub sysroot_id: Option<[u8; 32]>,
    pub target: String,
    pub environment: BuildEnvironment,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FreeTypeRecipeConfiguration {
    pub cc: ToolIdentity,
    pub cc_target: String,
    pub ar: ToolIdentity,
    pub cmake: ToolIdentity,
    pub configure_arguments: Vec<String>,
    pub build_arguments: Vec<String>,
    pub static_configuration: BTreeMap<String, String>,
    pub shared_configuration: Option<BTreeMap<String, String>>,
    pub static_configured_headers_id: [u8; 32],
    pub shared_configured_headers_id: Option<[u8; 32]>,
    pub environment: BuildEnvironment,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "recipe", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderRecipeConfiguration {
    Stb(StbRecipeConfiguration),
    FreeType(FreeTypeRecipeConfiguration),
}

/// Readable recipe inputs paired with the actual shared-object loader profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfiguration {
    pub provider: ModuleLibraryIdentity,
    pub abi: ProviderAbi,
    pub cargo_host: String,
    pub cargo_target: String,
    #[serde(serialize_with = "inventory::serialize_relative")]
    pub relative_library: PathBuf,
    pub recipe: ProviderRecipeConfiguration,
    pub loader: Option<LoaderProfile>,
}

/// The existing schema stores ELF fields directly. Other formats have distinct
/// named envelopes, so no profile can be decoded as another format.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum LoaderProfile {
    Pe {
        imports: Vec<String>,
    },
    #[serde(rename = "mach_o")]
    MachO {
        install_name: String,
        needed: Vec<String>,
        /// Deployment version packed as major:16, minor:8, patch:8.
        minimum_macos: u32,
    },
    #[serde(untagged)]
    Elf(ElfLoaderProfile),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ElfLoaderProfile {
    pub needed: Vec<String>,
    pub soname: Option<String>,
    pub rpath: Vec<String>,
    pub runpath: Vec<String>,
    pub dynamic_flags: Vec<(i64, u64)>,
}

/// Cargo build-script output, with payload paths relative to its OUT_DIR.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildReceipt {
    pub document_kind: ProviderDocumentKind,
    pub schema_version: u32,
    pub cargo_host: String,
    pub cargo_target: String,
    pub providers: Vec<ProviderBuild>,
}

/// Installed provider data, with every path relative to the distribution root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledProvider {
    pub build: ProviderBuild,
    pub module_files: Vec<FileIdentity>,
    pub bindings: Option<GeneratedBindingsIdentity>,
}

/// The provider/header/recipe pairing for generated Jai declarations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeneratedBindingsIdentity {
    pub abi: ProviderAbi,
    pub provider_source_id: [u8; 32],
    pub provider_configuration_id: [u8; 32],
    pub header_tree_id: [u8; 32],
    pub recipe_files: Vec<FileIdentity>,
    pub parsed_sources: Vec<FileIdentity>,
    pub output: FileIdentity,
}

/// Installed provider inventory stored at `lib/jai/native-providers.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledManifest {
    pub document_kind: ProviderDocumentKind,
    pub schema_version: u32,
    pub providers: Vec<InstalledProvider>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderErrorContext {
    pub provider: Option<ModuleLibraryIdentity>,
    pub abi: Option<ProviderAbi>,
    pub usage: Option<ProviderUse>,
    pub origin: Option<PathBuf>,
    pub messages: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderFailure {
    #[error("cannot read provider input {}: {source}", path.display())]
    InputIo {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("cannot decode provider document {}: {source}", path.display())]
    Document {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("provider content identity mismatch at {} (expected {}, found {})", path.display(), digest_hex(expected), digest_hex(actual))]
    ContentMismatch {
        path: PathBuf,
        expected: [u8; 32],
        actual: [u8; 32],
    },
    #[error("unsupported loader contract {tag}={value}")]
    UnsupportedLoaderContract { tag: String, value: String },
    #[error("invalid provider object {}: {reason}", path.display())]
    ObjectShape { path: PathBuf, reason: String },
    #[error("{reason}")]
    Configuration { reason: String },
    #[error("cannot materialize provider input {}: {source}", path.display())]
    MaterializationIo {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("cannot {operation} provider path {}: {message}", path.display())]
    DescriptorIo {
        path: PathBuf,
        operation: &'static str,
        raw_code: i32,
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderCleanupFailure {
    pub path: PathBuf,
    pub raw_code: i32,
    pub message: String,
}

/// A receipt, manifest, or provider selection that cannot satisfy its contract.
#[derive(Debug, thiserror::Error)]
#[error("{}{cause}{}", provider_context(context), cleanup_failures(cleanup))]
pub struct ProviderError {
    pub context: ProviderErrorContext,
    #[source]
    pub cause: Box<ProviderFailure>,
    pub cleanup: Vec<ProviderCleanupFailure>,
}

impl ProviderError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            context: ProviderErrorContext::default(),
            cause: Box::new(ProviderFailure::Configuration {
                reason: message.into(),
            }),
            cleanup: Vec::new(),
        }
    }

    pub fn input_io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        let path = path.into();
        Self {
            context: ProviderErrorContext {
                origin: Some(path.clone()),
                ..ProviderErrorContext::default()
            },
            cause: Box::new(ProviderFailure::InputIo { path, source }),
            cleanup: Vec::new(),
        }
    }

    pub fn materialization_io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        let path = path.into();
        Self {
            context: ProviderErrorContext {
                origin: Some(path.clone()),
                ..ProviderErrorContext::default()
            },
            cause: Box::new(ProviderFailure::MaterializationIo { path, source }),
            cleanup: Vec::new(),
        }
    }

    pub fn content_mismatch(
        path: impl Into<PathBuf>,
        expected: [u8; 32],
        actual: [u8; 32],
    ) -> Self {
        let path = path.into();
        Self {
            context: ProviderErrorContext {
                origin: Some(path.clone()),
                ..ProviderErrorContext::default()
            },
            cause: Box::new(ProviderFailure::ContentMismatch {
                path,
                expected,
                actual,
            }),
            cleanup: Vec::new(),
        }
    }

    pub fn document(path: impl Into<PathBuf>, source: serde_json::Error) -> Self {
        let path = path.into();
        Self {
            context: ProviderErrorContext {
                origin: Some(path.clone()),
                ..ProviderErrorContext::default()
            },
            cause: Box::new(ProviderFailure::Document { path, source }),
            cleanup: Vec::new(),
        }
    }

    fn context(mut self, context: impl fmt::Display) -> Self {
        self.context.messages.push(context.to_string());
        self
    }

    fn for_request(
        mut self,
        provider: ModuleLibraryIdentity,
        abi: ProviderAbi,
        usage: ProviderUse,
        origin: Option<PathBuf>,
    ) -> Self {
        self.context.provider = Some(provider);
        self.context.abi = Some(abi);
        self.context.usage = Some(usage);
        if self.context.origin.is_none() {
            self.context.origin = origin;
        }
        self
    }

    fn for_provider(
        mut self,
        provider: ModuleLibraryIdentity,
        abi: ProviderAbi,
        origin: Option<PathBuf>,
    ) -> Self {
        self.context.provider = Some(provider);
        self.context.abi = Some(abi);
        if self.context.origin.is_none() {
            self.context.origin = origin;
        }
        self
    }

    fn with_cleanup(mut self, cleanup: Vec<ProviderCleanupFailure>) -> Self {
        self.cleanup.extend(cleanup);
        self
    }
}

fn provider_context(context: &ProviderErrorContext) -> impl fmt::Display {
    fmt::from_fn(move |f| {
        for message in &context.messages {
            write!(f, "{message}: ")?;
        }
        Ok(())
    })
}

fn cleanup_failures(cleanup: &[ProviderCleanupFailure]) -> impl fmt::Display {
    fmt::from_fn(move |f| {
        for failure in cleanup {
            write!(
                f,
                "; cleanup failed at {}: {}",
                failure.path.display(),
                failure.message
            )?;
        }
        Ok(())
    })
}

mod artifacts;
mod configuration;
mod inventory;
pub(crate) use inventory::portable_path_bytes;
mod receipt;
#[cfg(test)]
#[path = "provider_tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
use artifacts::kind_name;
pub use artifacts::validate_native_artifact;
use configuration::validate_configuration;
pub use configuration::validate_provider_configuration;
pub use inventory::{
    configured_freetype_headers_id, file_identity, hash_source_files, header_tree_id,
    payload_identity, validate_provider_headers,
};
use inventory::{
    digest_hex, expected_module_files, generated_bindings_output, hash_field, notice_suffix,
    parse_hex_digest, payload_path_bytes, payload_root_for_file, validate_header_inventory,
    validate_module_inputs, validate_notice_inventory, validate_relative,
};
use receipt::{
    installed_archive_path, installed_configuration_path, installed_header_root,
    validate_provider_record,
};
mod catalog;
use catalog::{AdmittedProvider, ParsedReceipt, merge_entry};
pub use catalog::{ProviderCatalog, ProviderEnvironment, ProviderInputs, SelectedProviderArtifact};
