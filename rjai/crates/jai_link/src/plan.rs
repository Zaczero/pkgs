//! What to link: the output kind, startup objects, inputs in link order,
//! and the plan's own validation and LLD argument rendering.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use jai_runtime_abi::snapshot::Requirement;
use jai_semantic_model::{FrozenTarget, ObjectFormat, TargetDelivery, TargetSpec};

use crate::{LinkError, LinkPlanError};
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveInput {
    External(PathBuf),
    Bundled(jai_module_libraries::SelectedProviderArtifact),
}

impl ArchiveInput {
    pub fn path(&self) -> &Path {
        match self {
            Self::External(path) => path,
            Self::Bundled(selected) => selected.path(),
        }
    }
}

impl From<PathBuf> for ArchiveInput {
    fn from(path: PathBuf) -> Self {
        Self::External(path)
    }
}

impl From<&str> for ArchiveInput {
    fn from(path: &str) -> Self {
        Self::External(PathBuf::from(path))
    }
}

impl From<String> for ArchiveInput {
    fn from(path: String) -> Self {
        Self::External(PathBuf::from(path))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputKind {
    Executable,
    PositionIndependentExecutable,
    SharedLibrary,
    StaticArchive,
    Relocatable,
    LlvmBitcode,
    LlvmIr,
    NoLink,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupPlan {
    pub objects: Vec<PathBuf>,
    /// The image's entry symbol. `None` starts through the target C runtime,
    /// e.g. through `mainCRTStartup` or `wmainCRTStartup` on Windows.
    pub entry_symbol: Option<String>,
    /// The interpreter a dynamically linked image names. `None` names the
    /// target C library's loader.
    pub dynamic_linker: Option<PathBuf>,
}

impl StartupPlan {
    pub fn new(entry_symbol: impl Into<String>) -> Self {
        Self {
            objects: Vec::new(),
            entry_symbol: Some(entry_symbol.into()),
            dynamic_linker: None,
        }
    }

    pub fn c_runtime() -> Self {
        Self {
            objects: Vec::new(),
            entry_symbol: None,
            dynamic_linker: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkPlan {
    pub output_kind: OutputKind,
    pub output_path: PathBuf,
    pub target: FrozenTarget,
    pub objects: Vec<PathBuf>,
    /// Jai procedure symbols the consumer must be able to call from outside
    /// the final module.
    pub exported_symbols: Vec<String>,
    /// PE data exports need DATA import records, not procedure thunks.
    /// On other formats include global exports in `exported_symbols` instead.
    pub exported_data: Vec<String>,
    /// Optional PE import library output. As with `output_path`, the caller
    /// owns staging, publication and cleanup of a fresh, distinct file.
    pub import_library: Option<PathBuf>,
    /// Staged PDB output for a Windows debug link. Keep its final basename;
    /// the image references that basename, not the staging directory.
    pub debug_database: Option<PathBuf>,
    /// Ordered workspace directories. On custom links these are handoff
    /// metadata, not archiver arguments.
    pub search_paths: Vec<PathBuf>,
    /// Archive files passed as positional linker inputs, in this order.
    pub archive_inputs: Vec<ArchiveInput>,
    pub libraries: Vec<String>,
    pub startup: Option<StartupPlan>,
    pub compiler_sections: crate::CompilerSections,
    pub(crate) snapshot_target: Option<TargetSpec>,
    pub(crate) snapshot_requirements: Vec<Requirement>,
    /// Keep the debug sections the inputs carry. A program that asked for no
    /// debug information of its own has no use for the runtime's, and it is
    /// the larger part of what a small program links.
    pub keep_debug_info: bool,
    pub raw_args: Vec<OsString>,
}

impl LinkPlan {
    pub fn preserve_provider_inputs(&self) {
        for input in &self.archive_inputs {
            if let ArchiveInput::Bundled(selected) = input {
                selected.preserve_image();
            }
        }
    }
    pub fn new(
        output_kind: OutputKind,
        output_path: impl Into<PathBuf>,
        target: FrozenTarget,
    ) -> Self {
        Self {
            output_kind,
            output_path: output_path.into(),
            target,
            objects: Vec::new(),
            exported_symbols: Vec::new(),
            exported_data: Vec::new(),
            import_library: None,
            debug_database: None,
            search_paths: Vec::new(),
            archive_inputs: Vec::new(),
            libraries: Vec::new(),
            startup: None,
            compiler_sections: Default::default(),
            snapshot_target: None,
            snapshot_requirements: Vec::new(),
            keep_debug_info: false,
            raw_args: Vec::new(),
        }
    }

    pub fn with_exports(mut self, symbols: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.exported_symbols = symbols.into_iter().map(Into::into).collect();
        self
    }

    /// Attach the producer's exact snapshot expectations to the artifact
    /// publication boundary.
    pub fn with_snapshot_publication(
        mut self,
        target: TargetSpec,
        requirements: Vec<Requirement>,
    ) -> Self {
        self.snapshot_target = Some(target);
        self.snapshot_requirements = requirements;
        self
    }

    pub fn validate(&self) -> Result<(), LinkError> {
        if (self.import_library.is_some()
            || self.debug_database.is_some()
            || !self.exported_data.is_empty())
            && (self.target.semantic().object_format() != ObjectFormat::Coff
                || !matches!(
                    self.output_kind,
                    OutputKind::Executable
                        | OutputKind::PositionIndependentExecutable
                        | OutputKind::SharedLibrary
                ))
        {
            return Err(LinkError::Target(
                "import libraries, PDBs and separate data exports require PE image output".into(),
            ));
        }
        if self.output_path.as_os_str().is_empty() {
            return Err(LinkError::InvalidPlan(LinkPlanError::EmptyOutputPath));
        }
        if self.objects.is_empty()
            && self.archive_inputs.is_empty()
            && self
                .startup
                .as_ref()
                .is_none_or(|startup| startup.objects.is_empty())
        {
            return Err(LinkError::InvalidPlan(LinkPlanError::NoObjectInputs));
        }
        if let Some(startup) = &self.startup {
            if startup.entry_symbol.as_deref() == Some("") {
                return Err(LinkError::InvalidPlan(LinkPlanError::EmptyStartupEntry));
            }
            if !matches!(
                self.output_kind,
                OutputKind::Executable | OutputKind::PositionIndependentExecutable
            ) {
                return Err(LinkError::InvalidPlan(
                    LinkPlanError::StartupForNonExecutable,
                ));
            }
        }
        if matches!(
            self.output_kind,
            OutputKind::LlvmBitcode | OutputKind::LlvmIr | OutputKind::NoLink
        ) {
            return Err(LinkError::InvalidPlan(LinkPlanError::NonLinkOutput));
        }
        if matches!(self.output_kind, OutputKind::StaticArchive)
            && (!self.libraries.is_empty()
                || (!self.search_paths.is_empty()
                    && self.target.delivery() != TargetDelivery::CustomLink)
                || !self.archive_inputs.is_empty()
                || !self.raw_args.is_empty())
        {
            return Err(LinkError::InvalidPlan(LinkPlanError::StaticArchiveInputs));
        }
        Ok(())
    }

    /// The LLD arguments for this plan, with the compiler's own
    /// `runtime_archives` after the plan's archive inputs and before its
    /// libraries.
    pub(crate) fn arguments(
        &self,
        runtime_archives: &[PathBuf],
    ) -> Result<Vec<OsString>, LinkError> {
        self.validate()?;
        let format = self.target.semantic().object_format();
        let mut arguments = match format {
            ObjectFormat::Elf => vec![OsString::from("--build-id=none")],
            ObjectFormat::Wasm => {
                vec![OsString::from("-m"), OsString::from("wasm64")]
            },
            ObjectFormat::MachO => unreachable!("Darwin arguments require SDK discovery"),
            ObjectFormat::Coff => return crate::coff::arguments(self, runtime_archives),
        };
        if self.output_kind != OutputKind::Relocatable {
            // Final images can discard unreachable code. A relocatable output
            // remains a link input, so its future references are not known yet.
            arguments.push(OsString::from("--gc-sections"));
        }
        if self.keep_debug_info {
            if format == ObjectFormat::Elf {
                // Zero leaves discarded subprograms with overlapping, nonempty ranges.
                // DWARF 5 can index the address through .debug_addr instead of
                // placing it directly in .debug_info. Keep lld's section-specific
                // defaults for line and range tables.
                arguments.extend([
                    OsString::from("-z"),
                    OsString::from("dead-reloc-in-nonalloc=.debug_info=0xffffffffffffffff"),
                    OsString::from("-z"),
                    OsString::from("dead-reloc-in-nonalloc=.debug_addr=0xffffffffffffffff"),
                ]);
            }
        } else {
            arguments.push(OsString::from("--strip-debug"));
            if format == ObjectFormat::Wasm && self.output_kind != OutputKind::Relocatable {
                arguments.push(OsString::from("--compress-relocations"));
            }
        }
        match (format, self.output_kind) {
            (ObjectFormat::Elf, OutputKind::Executable) => {
                arguments.push(OsString::from("--eh-frame-hdr"));
            },
            (ObjectFormat::Elf, OutputKind::PositionIndependentExecutable) => {
                arguments.extend([OsString::from("-pie"), OsString::from("--eh-frame-hdr")]);
            },
            (ObjectFormat::Elf, OutputKind::SharedLibrary) => {
                arguments.extend([OsString::from("-shared"), OsString::from("--eh-frame-hdr")]);
            },
            (ObjectFormat::Wasm, OutputKind::Executable | OutputKind::SharedLibrary) => {
                // The host calls an exported Jai procedure. Any module
                // initialization follows wasm-ld's standard rules.
                arguments.extend([
                    OsString::from("--no-entry"),
                    OsString::from("--export-memory"),
                    OsString::from("--export-table"),
                ]);
                for symbol in &self.exported_symbols {
                    arguments.push(OsString::from("--export"));
                    arguments.push(OsString::from(symbol));
                }
                if self
                    .raw_args
                    .iter()
                    .any(|argument| argument == "--shared-memory")
                {
                    // Workers install their own TLS and stack. Only code using
                    // scoped dynamic storage defines the per-instance floor.
                    arguments.extend([
                        OsString::from("--export-if-defined=__wasm_init_tls"),
                        OsString::from("--export-if-defined=__tls_size"),
                        OsString::from("--export-if-defined=__tls_align"),
                        OsString::from("--export-if-defined=__stack_pointer"),
                        OsString::from("--export-if-defined=__jai_wasm_stack_floor"),
                    ]);
                }
            },
            (ObjectFormat::Elf | ObjectFormat::Wasm, OutputKind::Relocatable) => {
                arguments.push(OsString::from("-r"));
            },
            (ObjectFormat::Wasm, OutputKind::PositionIndependentExecutable) => {
                return Err(LinkError::Target(format!(
                    "WebAssembly target `{}` does not support position-independent executable output",
                    self.target.physical().name()
                )));
            },
            (_, OutputKind::StaticArchive) => {
                return Err(LinkError::InvalidPlan(
                    LinkPlanError::StaticArchiveArguments,
                ));
            },
            (_, OutputKind::LlvmBitcode | OutputKind::LlvmIr | OutputKind::NoLink) => {
                unreachable!("non-link output was rejected by validate")
            },
            (ObjectFormat::MachO, _) => unreachable!("Darwin arguments require SDK discovery"),
            (ObjectFormat::Coff, _) => unreachable!("PE images use the MSVC driver"),
        }
        if format == ObjectFormat::Elf
            && let Some(entry) = self
                .startup
                .as_ref()
                .and_then(|startup| startup.entry_symbol.as_ref())
        {
            arguments.push(OsString::from("--entry"));
            arguments.push(OsString::from(entry));
        }
        // Caller-supplied flags are inserted before the compiler-owned output
        // and input operands, so an additional argument cannot silently
        // redirect the artifact or reorder the typed object plan.
        arguments.extend(self.raw_args.iter().cloned());
        arguments.push(OsString::from("-o"));
        arguments.push(self.output_path.clone().into_os_string());
        for path in &self.search_paths {
            arguments.push(OsString::from("-L"));
            arguments.push(path.clone().into_os_string());
        }
        if let Some(startup) = &self.startup {
            arguments.extend(startup.objects.iter().cloned().map(PathBuf::into_os_string));
        }
        arguments.extend(self.objects.iter().cloned().map(PathBuf::into_os_string));
        arguments.extend(
            self.archive_inputs
                .iter()
                .map(|input| input.path().as_os_str().to_owned()),
        );
        arguments.extend(
            runtime_archives
                .iter()
                .map(|path| path.as_os_str().to_owned()),
        );
        for library in &self.libraries {
            arguments.push(OsString::from("-l"));
            arguments.push(OsString::from(library));
        }
        Ok(arguments)
    }
}
