use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jai_base::{FileId, SourceAnchor, SourceOriginSnapshot, TextRange};

use crate::{
    ExecutableCallingConvention, ExecutableProviderDeclaration, ExecutableSignature,
    SemanticUniverseId, TypeId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LibraryKind {
    Library,
    SystemLibrary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LibraryModifier {
    LinkAlways,
    NoDll,
    NoStaticLibrary,
    System,
    Other(String),
}

/// One source-declared library input, before target-specific path resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LibrarySpec {
    pub kind: LibraryKind,
    pub name: String,
    pub modifiers: Vec<LibraryModifier>,
    /// Source range of the library directive or declaration carrying it.
    pub span: TextRange,
}

impl LibrarySpec {
    pub fn is_system(&self) -> bool {
        // The modifier and directive select the same system search,
        // including explicit sonames as well as platform-neutral bare names.
        self.kind == LibraryKind::SystemLibrary || self.modifiers.contains(&LibraryModifier::System)
    }

    /// The authored leaf, only for a project library stem. A numeric tail
    /// can be part of a name (`SDL2-2.0`), but not after a soname suffix.
    /// A named file, including an archive, never implies a sibling image.
    pub fn project_stem(&self) -> Option<&str> {
        jai_module_libraries::project_library_stem(Path::new(&self.name))?.to_str()
    }

    pub fn link_always(&self) -> bool {
        self.modifiers.contains(&LibraryModifier::LinkAlways)
    }
}

/// A library operand for either CTFE loading or native linking. The two
/// uses of a source declaration need not select the same path.
///
/// Logical names retain platform search semantics, system filenames retain
/// their exact soname, and paths retain their exact selected file. These are
/// compiler-library inputs, not application-authored dynamic-loader expressions;
/// application calls such as dlopen pass their strings to that foreign owner.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LinkerLibraryIdentity {
    LogicalName(String),
    /// An exact filename searched in the platform's library directories.
    SystemFilename(String),
    Path(PathBuf),
    /// A project stem with `no_dll`. Only native link inference changes;
    /// the host still needs a loadable image for compile-time calls.
    PreferArchive(PathBuf),
    /// A Windows project stem with `no_static_library`. Keep distinct from
    /// an explicit .lib even if that file ultimately supplies the imports.
    ImportLibrary(PathBuf),
}

/// A library identity admitted at its source owner.
///
/// Bundled requests retain their finite provider key; only external requests
/// keep a pathname for the ordinary system/linker route.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ResolvedLibraryRequest {
    Bundled(jai_module_libraries::ModuleLibraryIdentity),
    External(LinkerLibraryIdentity),
}

impl ResolvedLibraryRequest {
    /// CTFE opens a host image, not the target's link input. Keep the
    /// source-selected directory and use the original stem, never a guess
    /// obtained by stripping an extension from the linker's filename.
    pub fn host_request(&self, specification: Option<&LibrarySpec>) -> Self {
        if let Self::External(LinkerLibraryIdentity::Path(path) | LinkerLibraryIdentity::PreferArchive(path) | LinkerLibraryIdentity::ImportLibrary(path)) = self
            && let Some(spec) = specification
            && let Some(stem) = spec.project_stem()
            // dyld also accepts extensionless binaries (e.g. frameworks).
            // Leave that choice to the host loader unless shared-only was
            // explicitly requested or the stem has a numeric extension.
            && (!cfg!(target_os = "macos")
                || spec.modifiers.contains(&LibraryModifier::NoStaticLibrary)
                || Path::new(stem).extension().is_some())
        {
            let image = path.with_file_name(format!("{stem}{}", std::env::consts::DLL_SUFFIX));
            return Self::External(LinkerLibraryIdentity::Path(image));
        }
        self.clone()
    }
}

impl std::fmt::Display for ResolvedLibraryRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bundled(provider) => formatter.write_str(provider.module_name()),
            Self::External(LinkerLibraryIdentity::LogicalName(name))
            | Self::External(LinkerLibraryIdentity::SystemFilename(name)) => {
                formatter.write_str(name)
            },
            Self::External(
                LinkerLibraryIdentity::Path(path)
                | LinkerLibraryIdentity::PreferArchive(path)
                | LinkerLibraryIdentity::ImportLibrary(path),
            ) => {
                write!(formatter, "{}", path.display())
            },
        }
    }
}

impl std::fmt::Display for LinkerLibraryIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LogicalName(name) | Self::SystemFilename(name) => formatter.write_str(name),
            Self::Path(path) | Self::PreferArchive(path) | Self::ImportLibrary(path) => {
                std::fmt::Display::fmt(&path.display(), formatter)
            },
        }
    }
}

/// One ordered linker input and the symbols it supplies. Input order and
/// repetitions can matter to an archive linker; symbols within a row are unique.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LibraryRequirement {
    pub identity: ResolvedLibraryRequest,
    pub spec: Option<LibrarySpec>,
    pub file: FileId,
    pub span: TextRange,
    /// A declaration selects a handle. File directives without a declaration
    /// can also satisfy unqualified references.
    pub declaration: Option<u32>,
    /// ABI name to the first used declaration in source order. A symbol with
    /// no source site falls back to the library's location in diagnostics.
    pub symbols: BTreeMap<Box<str>, Option<SourceAnchor>>,
}

impl LibraryRequirement {
    pub fn link_always(&self) -> bool {
        self.spec.as_ref().is_some_and(LibrarySpec::link_always)
    }

    pub fn require_symbol(&mut self, symbol: &str, site: Option<SourceAnchor>) {
        match self.symbols.get_mut(symbol) {
            Some(first) => {
                if let Some(site) = site
                    && first.is_none_or(|old| (site.file, site.span) < (old.file, old.span))
                {
                    *first = Some(site);
                }
            },
            None => {
                self.symbols.insert(symbol.into(), site);
            },
        }
    }
}

/// One canonical source library selection retained for native activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedForeignLibrary {
    universe: SemanticUniverseId,
    declaration: ExecutableProviderDeclaration,
    source: Arc<SourceOriginSnapshot>,
    /// Absent when the foreign procedure's `#foreign library_name` is itself
    /// the source request and no `#library` handle declaration owns it.
    specification: Option<LibrarySpec>,
    identity: ResolvedLibraryRequest,
}

impl SelectedForeignLibrary {
    /// Record a library only after semantic lookup selected its declaration.
    pub fn select(
        universe: SemanticUniverseId,
        declaration: ExecutableProviderDeclaration,
        source: Arc<SourceOriginSnapshot>,
        specification: Option<LibrarySpec>,
        identity: ResolvedLibraryRequest,
    ) -> Result<Arc<Self>, NativeSelectionError> {
        if source.owner
            != declaration
                .source
                .owner
                .map_instance(|owner| owner.instance)
        {
            return Err(NativeSelectionError::InvalidHeader {
                declaration: Some(declaration),
                issue: NativeHeaderIssue::SourceOwnerMismatch,
            });
        }
        if specification
            .as_ref()
            .is_some_and(|specification| specification.name.trim().is_empty())
        {
            return Err(NativeSelectionError::InvalidHeader {
                declaration: Some(declaration),
                issue: NativeHeaderIssue::EmptyLibrarySpecification,
            });
        }
        Ok(Arc::new(Self {
            universe,
            declaration,
            source,
            specification,
            identity,
        }))
    }

    pub fn universe(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn declaration(&self) -> ExecutableProviderDeclaration {
        self.declaration
    }

    pub fn source(&self) -> &Arc<SourceOriginSnapshot> {
        &self.source
    }

    pub fn specification(&self) -> Option<&LibrarySpec> {
        self.specification.as_ref()
    }

    pub fn host_request(&self) -> ResolvedLibraryRequest {
        self.identity.host_request(self.specification())
    }

    /// Target link input, also retained when a CTFE procedure value escapes.
    pub fn identity(&self) -> &ResolvedLibraryRequest {
        &self.identity
    }
}

/// One canonical foreign procedure declaration and its selected library.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedForeignProvider {
    universe: SemanticUniverseId,
    declaration: ExecutableProviderDeclaration,
    definition: crate::LogicalDeclarationId,
    source: Arc<SourceOriginSnapshot>,
    signature: ExecutableSignature,
    library: Arc<SelectedForeignLibrary>,
    symbol: Arc<str>,
}

impl SelectedForeignProvider {
    /// Record a procedure only after semantic overload and provider selection.
    pub fn select(
        universe: SemanticUniverseId,
        declaration: ExecutableProviderDeclaration,
        definition: crate::LogicalDeclarationId,
        source: Arc<SourceOriginSnapshot>,
        signature: ExecutableSignature,
        library: Arc<SelectedForeignLibrary>,
        symbol: impl Into<Arc<str>>,
    ) -> Result<Arc<Self>, NativeSelectionError> {
        if source.owner
            != declaration
                .source
                .owner
                .map_instance(|owner| owner.instance)
        {
            return Err(NativeSelectionError::InvalidHeader {
                declaration: Some(declaration),
                issue: NativeHeaderIssue::SourceOwnerMismatch,
            });
        }
        if library.universe != universe {
            return Err(NativeSelectionError::ForeignUniverse {
                expected: universe,
                actual: library.universe,
            });
        }
        Ok(Arc::new(Self {
            universe,
            declaration,
            definition,
            source,
            signature,
            library,
            symbol: symbol.into(),
        }))
    }

    pub fn universe(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn declaration(&self) -> ExecutableProviderDeclaration {
        self.declaration
    }

    /// The issued definition number; the provider address retains source custody.
    pub fn definition(&self) -> crate::LogicalDeclarationId {
        self.definition
    }

    pub fn source(&self) -> &Arc<SourceOriginSnapshot> {
        &self.source
    }

    pub fn signature(&self) -> &ExecutableSignature {
        &self.signature
    }

    pub fn callable_identity(&self) -> crate::ExecutableCallableIdentity {
        crate::ExecutableCallableIdentity {
            origin: crate::ExecutableCallableOrigin::Declaration {
                provider: self.declaration,
                body_slot: self.definition.ordinal(),
                body_fingerprint: self.declaration.declaration_fingerprint,
            },
            specialization: None,
        }
    }

    pub fn library(&self) -> &Arc<SelectedForeignLibrary> {
        &self.library
    }

    pub fn symbol(&self) -> &Arc<str> {
        &self.symbol
    }

    /// The VM can retain an external Jai address for native output, but
    /// its host call transport only implements the C family of conventions.
    pub fn check_host_call(&self) -> Result<(), NativeSelectionError> {
        if self.signature.calling_convention == ExecutableCallingConvention::Jai
            || self.signature.has_context()
        {
            return Err(NativeSelectionError::UnsupportedHostCall {
                symbol: Arc::clone(&self.symbol),
            });
        }
        Ok(())
    }

    pub fn bind_call(
        self: &Arc<Self>,
        shape: ForeignCallShape,
    ) -> Result<ForeignBindingRequest, NativeSelectionError> {
        self.check_host_call()?;
        let signature = &self.signature;
        let c_variadic = signature.variadic;
        let expected_fixed_count = c_variadic.then_some(signature.parameters.len());
        let valid_argument_count = if c_variadic {
            shape.argument_types.len() >= signature.parameters.len()
        } else {
            shape.argument_types.len() == signature.parameters.len()
        };
        let fixed_types_match = signature
            .parameters
            .iter()
            .zip(shape.argument_types.iter())
            .all(|(parameter, argument)| parameter == argument);
        if shape.fixed_argument_count != expected_fixed_count
            || !valid_argument_count
            || !fixed_types_match
            || signature.returns.len() > 1
            || shape.result_type != signature.returns.first().copied()
            || shape.forced_sret
                != (signature.calling_convention == ExecutableCallingConvention::CxxNonPod)
        {
            return Err(NativeSelectionError::InvalidHeader {
                declaration: Some(self.declaration),
                issue: NativeHeaderIssue::InvalidCallShape,
            });
        }
        Ok(ForeignBindingRequest {
            provider: Arc::clone(self),
            shape: ForeignUseShape::Call(shape),
        })
    }

    pub fn bind_reference(self: &Arc<Self>) -> ForeignBindingRequest {
        ForeignBindingRequest {
            provider: Arc::clone(self),
            shape: ForeignUseShape::Reference,
        }
    }
}

/// Actual argument/result ABI facts for one selected call occurrence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForeignCallShape {
    argument_types: Arc<[TypeId]>,
    result_type: Option<TypeId>,
    fixed_argument_count: Option<usize>,
    forced_sret: bool,
}

impl ForeignCallShape {
    pub fn new(
        argument_types: impl Into<Arc<[TypeId]>>,
        result_type: Option<TypeId>,
        fixed_argument_count: Option<usize>,
        forced_sret: bool,
    ) -> Self {
        Self {
            argument_types: argument_types.into(),
            result_type,
            fixed_argument_count,
            forced_sret,
        }
    }

    pub fn argument_types(&self) -> &[TypeId] {
        &self.argument_types
    }

    pub fn result_type(&self) -> Option<TypeId> {
        self.result_type
    }

    pub fn fixed_argument_count(&self) -> Option<usize> {
        self.fixed_argument_count
    }

    pub fn forced_sret(&self) -> bool {
        self.forced_sret
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForeignUseShape {
    Call(ForeignCallShape),
    Reference,
}

/// Immutable provider authority and per-occurrence call/reference shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForeignBindingRequest {
    provider: Arc<SelectedForeignProvider>,
    shape: ForeignUseShape,
}

impl ForeignBindingRequest {
    pub fn provider(&self) -> &Arc<SelectedForeignProvider> {
        &self.provider
    }

    pub fn shape(&self) -> &ForeignUseShape {
        &self.shape
    }

    pub fn library(&self) -> &Arc<SelectedForeignLibrary> {
        &self.provider.library
    }

    pub fn symbol(&self) -> &Arc<str> {
        &self.provider.symbol
    }

    pub fn for_each_type_id(&self, mut visit: impl FnMut(TypeId)) {
        match self.try_for_each_type_id(|type_id| {
            visit(type_id);
            Ok::<(), std::convert::Infallible>(())
        }) {
            Ok(()) => {},
            Err(never) => match never {},
        }
    }

    pub fn try_for_each_type_id<E>(
        &self,
        mut visit: impl FnMut(TypeId) -> Result<(), E>,
    ) -> Result<(), E> {
        visit_signature_types(&self.provider.signature, &mut visit)?;
        if let ForeignUseShape::Call(shape) = &self.shape {
            for type_id in shape
                .argument_types
                .iter()
                .copied()
                .chain(shape.result_type)
            {
                visit(type_id)?;
            }
        }
        Ok(())
    }

    /// Re-home TypeIds when the owning JIR function is transactionally remapped.
    pub fn remap_type_ids<E>(
        &self,
        universe: SemanticUniverseId,
        mut remap: impl FnMut(TypeId) -> Result<TypeId, E>,
    ) -> Result<Self, E> {
        let library = Arc::new(SelectedForeignLibrary {
            universe,
            declaration: self.provider.library.declaration,
            source: Arc::clone(&self.provider.library.source),
            specification: self.provider.library.specification.clone(),
            identity: self.provider.library.identity.clone(),
        });
        let provider = Arc::new(SelectedForeignProvider {
            universe,
            declaration: self.provider.declaration,
            definition: self.provider.definition,
            source: Arc::clone(&self.provider.source),
            signature: remap_executable_signature(&self.provider.signature, &mut remap)?,
            library,
            symbol: Arc::clone(&self.provider.symbol),
        });
        let shape = match &self.shape {
            ForeignUseShape::Call(shape) => ForeignUseShape::Call(ForeignCallShape {
                argument_types: shape
                    .argument_types
                    .iter()
                    .copied()
                    .map(&mut remap)
                    .collect::<Result<Vec<_>, _>>()?
                    .into(),
                result_type: shape.result_type.map(remap).transpose()?,
                fixed_argument_count: shape.fixed_argument_count,
                forced_sret: shape.forced_sret,
            }),
            ForeignUseShape::Reference => ForeignUseShape::Reference,
        };
        Ok(Self { provider, shape })
    }
}

fn remap_executable_signature<E>(
    signature: &ExecutableSignature,
    remap: &mut impl FnMut(TypeId) -> Result<TypeId, E>,
) -> Result<ExecutableSignature, E> {
    Ok(ExecutableSignature {
        parameters: signature
            .parameters
            .iter()
            .copied()
            .map(&mut *remap)
            .collect::<Result<_, _>>()?,
        returns: signature
            .returns
            .iter()
            .copied()
            .map(&mut *remap)
            .collect::<Result<_, _>>()?,
        calling_convention: signature.calling_convention,
        context_type: signature.context_type.map(remap).transpose()?,
        variadic: signature.variadic,
        compile_time_only: signature.compile_time_only,
    })
}

fn visit_signature_types<E>(
    signature: &ExecutableSignature,
    visit: &mut impl FnMut(TypeId) -> Result<(), E>,
) -> Result<(), E> {
    for type_id in signature
        .parameters
        .iter()
        .copied()
        .chain(signature.returns.iter().copied())
        .chain(signature.context_type)
    {
        visit(type_id)?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeSelectionCandidate {
    declaration: ExecutableProviderDeclaration,
    source: Arc<SourceOriginSnapshot>,
}

impl NativeSelectionCandidate {
    pub fn new(
        declaration: ExecutableProviderDeclaration,
        source: Arc<SourceOriginSnapshot>,
    ) -> Self {
        Self {
            declaration,
            source,
        }
    }

    pub fn declaration(&self) -> ExecutableProviderDeclaration {
        self.declaration
    }

    pub fn source(&self) -> &Arc<SourceOriginSnapshot> {
        &self.source
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeHeaderIssue {
    MissingDeclaration,
    SourceOwnerMismatch,
    EmptyLibrarySpecification,
    InvalidLibraryRequest,
    ConflictingLibraryProjection,
    InvalidCallShape,
    MissingLibrarySource,
    EmptySymbol,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeSelectionError {
    UnsupportedHostCall {
        symbol: Arc<str>,
    },
    Unselected {
        declaration: Box<ExecutableProviderDeclaration>,
        source: Arc<SourceOriginSnapshot>,
        library_name: String,
    },
    Ambiguous {
        candidates: Arc<[NativeSelectionCandidate]>,
    },
    ForeignUniverse {
        expected: SemanticUniverseId,
        actual: SemanticUniverseId,
    },
    InvalidHeader {
        declaration: Option<ExecutableProviderDeclaration>,
        issue: NativeHeaderIssue,
    },
}

impl std::fmt::Display for NativeSelectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedHostCall { symbol } => write!(
                formatter,
                "#run cannot call external Jai procedure `{symbol}`; call it at runtime or export a #c_call wrapper"
            ),
            Self::Unselected { library_name, .. } => write!(
                formatter,
                "foreign library `{library_name}` has no selected library declaration"
            ),
            Self::Ambiguous { candidates } => write!(
                formatter,
                "foreign library selection matches {} declarations",
                candidates.len()
            ),
            Self::ForeignUniverse { .. } => formatter
                .write_str("foreign provider selection belongs to another semantic universe"),
            Self::InvalidHeader { issue, .. } => {
                write!(
                    formatter,
                    "foreign provider selection has an invalid header: {issue:?}"
                )
            },
        }
    }
}

impl std::error::Error for NativeSelectionError {}
