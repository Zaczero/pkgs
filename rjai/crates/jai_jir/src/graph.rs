use super::*;

/// The identity of one instruction in one exact executable body.
///
/// Instruction numbers are only unique inside their owning body. Keeping the
/// owner in the key prevents an instruction from one body being attached to a
/// different body's call or procedure-value edge.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableInstructionSite {
    pub caller: ExecutableBodyKey,
    pub instruction: InstId,
}

impl ExecutableInstructionSite {
    pub fn new(caller: ExecutableBodyKey, instruction: InstId) -> Self {
        Self {
            caller,
            instruction,
        }
    }
}

/// A symbol's selected linker input and its originating procedure or data
/// declaration. Neither the ABI name nor the library alone identifies the latter.
#[derive(Clone, Copy, Debug)]
pub struct NativeSymbolBinding<'a> {
    pub library: &'a jai_semantic_model::ResolvedLibraryRequest,
    pub declaration: &'a jai_semantic_model::ExecutableProviderDeclaration,
}

/// Native linker input selected at the foreign declaration, without any loader authority.
/// Symbol/signature are carried by the instruction; source identities distinguish shadowed handles.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ForeignLinkTarget {
    procedure: jai_semantic_model::ExecutableProviderDeclaration,
    handle: jai_semantic_model::ExecutableProviderDeclaration,
    symbol: std::sync::Arc<str>,
    library: jai_semantic_model::ResolvedLibraryRequest,
}

impl ForeignLinkTarget {
    /// Strip execution authority while preserving the two original declarations and link request.
    pub fn from_provider(
        provider: &jai_semantic_model::SelectedForeignProvider,
    ) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            procedure: provider.declaration(),
            handle: provider.library().declaration(),
            symbol: std::sync::Arc::clone(provider.symbol()),
            library: provider.library().identity().clone(),
        })
    }

    pub(crate) fn binding(&self) -> NativeSymbolBinding<'_> {
        NativeSymbolBinding {
            library: &self.library,
            declaration: &self.procedure,
        }
    }

    pub fn library(&self) -> &jai_semantic_model::ResolvedLibraryRequest {
        &self.library
    }
    pub fn symbol(&self) -> &str {
        &self.symbol
    }
    pub(crate) fn append_output_identity(&self, out: &mut Vec<u8>) -> Option<()> {
        for source in [self.procedure, self.handle] {
            let identity = source.persistent_identity_bytes()?;
            out.extend_from_slice(&(identity.len() as u64).to_le_bytes());
            out.extend_from_slice(&identity);
        }
        self.library.append_identity_bytes(out);
        out.extend_from_slice(&(self.symbol.len() as u64).to_le_bytes());
        out.extend_from_slice(self.symbol.as_bytes());
        Some(())
    }
}

/// A direct call or procedure reference that crosses the native linker boundary.
/// The instruction supplies its ABI; the graph supplies any selected library.
pub struct ExternalInstruction<'a> {
    pub caller: &'a ExecutableBodyKey,
    pub instruction: InstId,
    pub symbol: &'a str,
    pub signature: Option<&'a ExecutableSignature>,
    pub linkage: Option<&'a ForeignLinkTarget>,
}

pub(crate) struct ProcedureUse<'a> {
    pub caller: &'a ExecutableBodyKey,
    pub instruction: InstId,
    pub symbol: &'a str,
    pub signature: Option<&'a ExecutableSignature>,
    pub target: &'a DirectCallTarget,
    pub takes_address: bool,
}

/// The result of resolving a direct executable edge.
///
/// A body target is an exact semantic identity. `External` is an explicit
/// provider/linker boundary and is never inferred from a missing body.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DirectCallTarget {
    Body(ExecutableBodyKey),
    /// Source-selected foreign call with an exact native library requirement.
    Foreign(std::sync::Arc<ForeignLinkTarget>),
    External,
}

impl DirectCallTarget {
    /// Retain the linkage selected by semantic checking without transferring live compiler state.
    pub fn foreign(provider: &jai_semantic_model::SelectedForeignProvider) -> Self {
        Self::Foreign(ForeignLinkTarget::from_provider(provider))
    }
}

/// Procedure values use the same explicit target classification as direct
/// calls. The alias keeps the two edge maps readable without introducing a
/// second target authority.
pub type FunctionRefTarget = DirectCallTarget;

/// A callable carried by data retains the program that originally certified it.
#[derive(Clone, Debug)]
pub struct CertifiedDataReference {
    program: std::sync::Arc<CertifiedJirProgram>,
    body: ExecutableBodyKey,
    issuer: Option<CallableBodyIssuer>,
}

/// Detached identity of a source body's original publication. The source
/// owner must retain the same token alongside its original publication.
#[derive(Clone, Debug)]
pub struct CallableBodyIssuer(std::sync::Arc<CallableBodyIssuerId>);

/// Routes a certificate to its publication; cannot issue a certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CallableBodyIssuerId(std::num::NonZeroU64);

impl Default for CallableBodyIssuer {
    fn default() -> Self {
        static NEXT: jai_base::TicketSource = jai_base::TicketSource::new();
        let id = NEXT
            .try_issue()
            .expect("callable body issuer identity exhausted");
        Self(std::sync::Arc::new(CallableBodyIssuerId(id)))
    }
}

/// Evidence that one source publication qualified one exact Program body.
/// It does not grant authority at another Program with an equal body key.
#[derive(Clone, Debug)]
pub struct CertifiedCallableIssuance {
    reference: CertifiedDataReference,
    issuer: CallableBodyIssuer,
}

impl CallableBodyIssuer {
    pub fn id(&self) -> CallableBodyIssuerId {
        *self.0
    }

    pub fn certify(&self, reference: CertifiedDataReference) -> CertifiedCallableIssuance {
        CertifiedCallableIssuance {
            reference,
            issuer: self.clone(),
        }
    }
}

impl CertifiedCallableIssuance {
    /// Routing identity of the original publication, independent of the Program.
    pub fn source_issuer_id(&self) -> CallableBodyIssuerId {
        self.issuer.id()
    }

    /// Preserve issuer evidence through the existing relocation certificate channel.
    pub fn relocation_certificate(&self) -> CertifiedDataReference {
        let mut reference = self.reference.clone();
        reference.issuer = Some(self.issuer.clone());
        reference
    }

    /// Authenticate the exact Program, body and issuer of an emitted occurrence.
    pub fn matches_relocation_certificate(&self, certificate: &CertifiedDataReference) -> bool {
        self.reference == *certificate && certificate.issued_by(&self.issuer)
    }

    pub fn reference(&self) -> &CertifiedDataReference {
        &self.reference
    }

    pub fn authenticates(
        &self,
        reference: &CertifiedDataReference,
        issuer: &CallableBodyIssuer,
    ) -> bool {
        self.reference == *reference && std::sync::Arc::ptr_eq(&self.issuer.0, &issuer.0)
    }
}

/// One actual SSA value in the exact Program and body that admitted it.
///
/// This retains source correspondence for data interpretation. It does not
/// identify a value by its type, bytes, symbol, or another body's local number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CertifiedValueReference {
    body: CertifiedDataReference,
    value: ValueId,
}

impl CertifiedValueReference {
    pub fn body(&self) -> &CertifiedDataReference {
        &self.body
    }

    pub fn value(&self) -> ValueId {
        self.value
    }
}

impl PartialEq for CertifiedDataReference {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.program, &other.program) && self.body == other.body
    }
}

impl Eq for CertifiedDataReference {}

impl CertifiedDataReference {
    pub fn new(
        program: std::sync::Arc<CertifiedJirProgram>,
        body: ExecutableBodyKey,
    ) -> Result<Self, ExecutableGraphError> {
        if program.graph().function(&body).is_none() {
            return Err(ExecutableGraphError::InvalidExecutionBody { body });
        }
        Ok(Self {
            program,
            body,
            issuer: None,
        })
    }

    /// Compare relocation provenance, including any detached source issuer.
    pub fn same_relocation_certificate(&self, other: &Self) -> bool {
        self == other
            && match (&self.issuer, &other.issuer) {
                (None, None) => true,
                (Some(left), Some(right)) => std::sync::Arc::ptr_eq(&left.0, &right.0),
                _ => false,
            }
    }

    /// Lookup identity only; authenticating the original issuer still requires its capability.
    pub fn source_issuer_id(&self) -> Option<CallableBodyIssuerId> {
        self.issuer.as_ref().map(|issuer| *issuer.0)
    }

    pub fn has_source_issuer(&self) -> bool {
        self.issuer.is_some()
    }

    pub fn issued_by(&self, issuer: &CallableBodyIssuer) -> bool {
        self.issuer
            .as_ref()
            .is_some_and(|selected| std::sync::Arc::ptr_eq(&selected.0, &issuer.0))
    }

    pub fn program(&self) -> &std::sync::Arc<CertifiedJirProgram> {
        &self.program
    }

    pub fn body(&self) -> &ExecutableBodyKey {
        &self.body
    }

    /// Select an existing value from this same certified body.
    pub fn value_reference(&self, value: ValueId) -> Option<CertifiedValueReference> {
        self.program
            .raw_function(&self.body)?
            .values
            .get(value.0 as usize)
            .filter(|record| record.id == value)?;
        Some(CertifiedValueReference {
            body: self.clone(),
            value,
        })
    }
}

pub(crate) type GraphFunctions = BTreeMap<ExecutableBodyKey, Function>;

// Keep the full site only as the borrowed public view and for diagnostics.
// Lookups compare local instruction IDs, never full executable identities.
type EdgeRow = BTreeMap<InstId, (ExecutableInstructionSite, DirectCallTarget)>;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct BodyEdges {
    direct: EdgeRow,
    references: EdgeRow,
}

/// An executable JIR graph after semantic edge selection.
///
/// `Function` remains a raw, unowned body. Ownership is supplied only by this
/// graph's exact key map; no signature or symbol lookup participates in graph
/// admission.
#[derive(Clone, Debug)]
pub struct ExecutableGraph {
    // Every raw import and every edit that could change edge validity clears this proof.
    checked: bool,
    functions: std::sync::Arc<GraphFunctions>,
    ordinals: rustc_hash::FxHashMap<ExecutableBodyKey, u32>,
    edges: Vec<BodyEdges>,
    data_references: BTreeMap<ExecutableBodyKey, BTreeSet<ExecutableBodyKey>>,
    certified_data_references: BTreeMap<ExecutableBodyKey, Vec<CertifiedDataReference>>,
    roots: BTreeSet<ExecutableBodyKey>,
}

impl PartialEq for ExecutableGraph {
    fn eq(&self, other: &Self) -> bool {
        self.functions == other.functions
            && self.edges == other.edges
            && self.roots == other.roots
            && self.data_references == other.data_references
            && self.certified_data_references == other.certified_data_references
    }
}
impl Eq for ExecutableGraph {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinationRequirement {
    Synchronous,
    Coordinator,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeServiceRequirement {
    None,
    Required,
}

/// Entry execution requirements, independent of semantic target and job policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionRequirements {
    pub coordination: CoordinationRequirement,
    pub native_service: NativeServiceRequirement,
}

#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum ExecutableGraphError {
    #[error("selected native body has no prepared emission name")]
    MissingEmissionName { body: ExecutableBodyKey },
    #[error("duplicate executable body key {key:?}")]
    DuplicateFunction { key: ExecutableBodyKey },
    #[error("duplicate {kind} edge at {site:?}")]
    DuplicateEdge {
        kind: &'static str,
        site: ExecutableInstructionSite,
    },
    #[error("conflicting {kind} edges at {site:?}: {existing:?} versus {requested:?}")]
    ConflictingEdge {
        kind: &'static str,
        site: ExecutableInstructionSite,
        existing: DirectCallTarget,
        requested: DirectCallTarget,
    },
    #[error("foreign target at {site:?} differs from its instruction symbol")]
    ForeignSymbolMismatch { site: ExecutableInstructionSite },
    #[error("the call to `{procedure}` has no body to run")]
    MissingDirectCall {
        site: ExecutableInstructionSite,
        caller: Option<String>,
        procedure: String,
    },
    #[error("direct-call edge at {site:?} has no direct call instruction")]
    OrphanDirectCall { site: ExecutableInstructionSite },
    #[error("the reference to `{procedure}` has no body to run")]
    MissingFunctionRef {
        site: ExecutableInstructionSite,
        caller: Option<String>,
        procedure: String,
    },
    #[error("function-reference edge at {site:?} has no function-reference instruction")]
    OrphanFunctionRef { site: ExecutableInstructionSite },
    #[error("executable edge at {site:?} targets missing body {target:?}")]
    MissingBodyTarget {
        site: ExecutableInstructionSite,
        target: ExecutableBodyKey,
    },
    #[error("executable graph root {root:?} is not a body")]
    MissingRoot { root: ExecutableBodyKey },
    #[error("executable data reference from {caller:?} has no matching admitted body {target:?}")]
    InvalidDataReference {
        caller: ExecutableBodyKey,
        target: ExecutableBodyKey,
    },
    #[error("executable body {body:?} has invalid control flow")]
    InvalidExecutionBody { body: ExecutableBodyKey },
    #[error("execution boundary at {site:?} has no classified provider")]
    UnclassifiedExternalExecution { site: ExecutableInstructionSite },
    #[error("executable graph contains bodies from different semantic universes{}", .site.as_ref().map(|s| format!(" at instruction {}", s.instruction.0)).unwrap_or_default())]
    UniverseMismatch {
        site: Option<ExecutableInstructionSite>,
        expected: jai_semantic_model::SemanticUniverseId,
        actual: jai_semantic_model::SemanticUniverseId,
    },
    #[error("executable edge at {site:?} crosses {caller:?} to {callee:?} stage")]
    StageMismatch {
        site: ExecutableInstructionSite,
        caller: ExecutableStage,
        callee: ExecutableStage,
    },
    #[error("body {key:?} has {stage:?} key stage but runtime flag is {runtime}")]
    FunctionStageMismatch {
        key: ExecutableBodyKey,
        stage: ExecutableStage,
        runtime: bool,
    },
}

/// The name a body symbol was written as: symbols are `name$provider…`, and
/// a Jai identifier cannot contain `$`.
pub fn symbol_source_name(symbol: &str) -> &str {
    symbol.split_once('$').map_or(symbol, |(name, _)| name)
}

#[derive(Clone, Debug, Default)]
pub struct ExecutableGraphBuilder {
    functions: BTreeMap<ExecutableBodyKey, Function>,
    edges: rustc_hash::FxHashMap<ExecutableBodyKey, BodyEdges>,
    roots: BTreeSet<ExecutableBodyKey>,
    errors: Vec<ExecutableGraphError>,
}

impl ExecutableGraphBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// The exact function already admitted under this graph key.
    pub fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.functions.get(key)
    }

    pub fn insert_function(
        &mut self,
        key: ExecutableBodyKey,
        function: Function,
    ) -> Result<(), ExecutableGraphError> {
        if self.functions.insert(key.clone(), function).is_some() {
            let error = ExecutableGraphError::DuplicateFunction { key };
            self.errors.push(error.clone());
            Err(error)
        } else {
            Ok(())
        }
    }

    /// Forget instruction sites of an uncommitted draft before re-emitting it.
    pub fn discard_draft_edges(&mut self, key: &ExecutableBodyKey) {
        assert!(!self.functions.contains_key(key));
        self.edges.remove(key);
    }

    pub fn add_direct_call(
        &mut self,
        site: ExecutableInstructionSite,
        target: DirectCallTarget,
    ) -> Result<(), ExecutableGraphError> {
        insert_edge(
            "direct-call",
            &mut self.edges.entry(site.caller.clone()).or_default().direct,
            &mut self.errors,
            site,
            target,
        )
    }

    pub fn add_function_ref(
        &mut self,
        site: ExecutableInstructionSite,
        target: FunctionRefTarget,
    ) -> Result<(), ExecutableGraphError> {
        insert_edge(
            "function-reference",
            &mut self
                .edges
                .entry(site.caller.clone())
                .or_default()
                .references,
            &mut self.errors,
            site,
            target,
        )
    }

    pub fn add_root(&mut self, root: ExecutableBodyKey) {
        self.roots.insert(root);
    }

    pub fn build(self) -> Result<ExecutableGraph, Vec<ExecutableGraphError>> {
        if !self.errors.is_empty() {
            return Err(self.errors);
        }
        let mut graph = self.into_graph();
        graph.admit()?;
        Ok(graph)
    }

    fn into_graph(mut self) -> ExecutableGraph {
        let mut edges = Vec::with_capacity(self.functions.len());
        let mut ordinals = rustc_hash::FxHashMap::default();
        // Number actual functions in their public iteration order. Preserve
        // unknown callers beyond the body table for orphan-site diagnostics.
        let mut push = |key, row| {
            let ordinal =
                u32::try_from(edges.len()).expect("executable graph body ID space exhausted");
            ordinals.insert(key, ordinal);
            edges.push(row);
        };
        for key in self.functions.keys() {
            push(key.clone(), self.edges.remove(key).unwrap_or_default());
        }
        for (key, row) in self.edges.into_iter().collect::<BTreeMap<_, _>>() {
            push(key, row);
        }
        ExecutableGraph {
            checked: false,
            functions: self.functions.into(),
            edges,
            ordinals,
            certified_data_references: BTreeMap::new(),
            data_references: BTreeMap::new(),
            roots: self.roots,
        }
    }
}

fn insert_edge(
    kind: &'static str,
    edges: &mut EdgeRow,
    errors: &mut Vec<ExecutableGraphError>,
    site: ExecutableInstructionSite,
    target: DirectCallTarget,
) -> Result<(), ExecutableGraphError> {
    if let Some((_, existing)) = edges.get(&site.instruction) {
        let error = if existing == &target {
            ExecutableGraphError::DuplicateEdge { kind, site }
        } else {
            ExecutableGraphError::ConflictingEdge {
                kind,
                site,
                existing: existing.clone(),
                requested: target,
            }
        };
        errors.push(error.clone());
        Err(error)
    } else {
        edges.insert(site.instruction, (site, target));
        Ok(())
    }
}

impl ExecutableGraph {
    /// Bind selected edges to final linkage without resolving by old labels.
    pub fn assign_emission_names(
        &mut self,
        names: &BTreeMap<ExecutableBodyKey, String>,
    ) -> Result<(), ExecutableGraphError> {
        for (site, target) in self
            .edges
            .iter()
            .flat_map(|row| row.direct.values().chain(row.references.values()))
        {
            let DirectCallTarget::Body(body) = target else {
                continue;
            };
            let name = names
                .get(body)
                .ok_or_else(|| ExecutableGraphError::MissingEmissionName { body: body.clone() })?;
            self.checked = false;
            let instruction = std::sync::Arc::make_mut(&mut self.functions)
                .get_mut(&site.caller)
                .and_then(|function| function.instructions.get_mut(site.instruction.0 as usize))
                .ok_or_else(|| ExecutableGraphError::OrphanDirectCall { site: site.clone() })?;
            match &mut instruction.kind {
                InstructionKind::Call {
                    callee: Callee::Direct { symbol, .. },
                    ..
                }
                | InstructionKind::FunctionRef { symbol, .. } => *symbol = name.clone(),
                _ => return Err(ExecutableGraphError::OrphanDirectCall { site: site.clone() }),
            }
        }
        Ok(())
    }

    pub fn new(
        functions: BTreeMap<ExecutableBodyKey, Function>,
        direct_calls: BTreeMap<ExecutableInstructionSite, DirectCallTarget>,
        function_refs: BTreeMap<ExecutableInstructionSite, FunctionRefTarget>,
        roots: BTreeSet<ExecutableBodyKey>,
    ) -> Result<Self, Vec<ExecutableGraphError>> {
        let builder = Self::import_parts(functions, direct_calls, function_refs, roots);
        builder.build()
    }

    fn import_parts(
        functions: BTreeMap<ExecutableBodyKey, Function>,
        direct_calls: BTreeMap<ExecutableInstructionSite, DirectCallTarget>,
        function_refs: BTreeMap<ExecutableInstructionSite, DirectCallTarget>,
        roots: BTreeSet<ExecutableBodyKey>,
    ) -> ExecutableGraphBuilder {
        let mut builder = ExecutableGraphBuilder {
            functions,
            roots,
            ..Default::default()
        };
        for (site, target) in direct_calls {
            builder
                .edges
                .entry(site.caller.clone())
                .or_default()
                .direct
                .insert(site.instruction, (site, target));
        }
        for (site, target) in function_refs {
            builder
                .edges
                .entry(site.caller.clone())
                .or_default()
                .references
                .insert(site.instruction, (site, target));
        }
        builder
    }

    pub fn builder() -> ExecutableGraphBuilder {
        ExecutableGraphBuilder::new()
    }

    pub fn with_data_references(
        mut self,
        references: BTreeMap<ExecutableBodyKey, BTreeSet<ExecutableBodyKey>>,
    ) -> Result<Self, Vec<ExecutableGraphError>> {
        self.checked = false;
        self.data_references = references;
        self.admit().map(|()| self)
    }

    pub fn with_certified_data_references(
        mut self,
        references: BTreeMap<ExecutableBodyKey, Vec<CertifiedDataReference>>,
    ) -> Result<Self, Vec<ExecutableGraphError>> {
        self.checked = false;
        self.certified_data_references = references;
        self.admit().map(|()| self)
    }

    pub fn certified_data_references(
        &self,
    ) -> impl Iterator<Item = (&ExecutableBodyKey, &CertifiedDataReference)> {
        self.certified_data_references
            .iter()
            .flat_map(|(caller, references)| {
                references.iter().map(move |reference| (caller, reference))
            })
    }

    pub fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.functions.get(key)
    }

    pub(crate) fn function_entry(
        &self,
        key: &ExecutableBodyKey,
    ) -> Option<(&ExecutableBodyKey, &Function)> {
        self.functions.get_key_value(key)
    }

    pub fn functions(&self) -> impl Iterator<Item = (&ExecutableBodyKey, &Function)> {
        self.functions.iter()
    }

    pub fn external_instructions(&self) -> impl Iterator<Item = ExternalInstruction<'_>> {
        self.procedure_uses().filter_map(|edge| {
            let linkage = match edge.target {
                DirectCallTarget::Body(_) => return None,
                DirectCallTarget::Foreign(link) => Some(link.as_ref()),
                DirectCallTarget::External => None,
            };
            Some(ExternalInstruction {
                caller: edge.caller,
                instruction: edge.instruction,
                symbol: edge.symbol,
                signature: edge.signature,
                linkage,
            })
        })
    }

    /// Join instruction operands to their selected edges without assuming dense instruction IDs.
    pub(crate) fn procedure_uses(&self) -> impl Iterator<Item = ProcedureUse<'_>> {
        self.functions()
            .enumerate()
            .flat_map(move |(ordinal, (caller, body))| {
                let row = &self.edges[ordinal];
                body.instructions.iter().filter_map(move |instruction| {
                    let (edges, symbol, signature, takes_address) = match &instruction.kind {
                        InstructionKind::Call {
                            callee: Callee::Direct { symbol, signature },
                            ..
                        } => (&row.direct, symbol, signature, false),
                        InstructionKind::FunctionRef {
                            symbol, signature, ..
                        } => (&row.references, symbol, signature, true),
                        _ => return None,
                    };
                    Some(ProcedureUse {
                        caller,
                        instruction: instruction.id,
                        symbol,
                        signature: body.signatures.get(signature),
                        target: &edges.get(&instruction.id)?.1,
                        takes_address,
                    })
                })
            })
    }

    pub(crate) fn data_targets(&self) -> impl Iterator<Item = &ExecutableBodyKey> {
        self.data_references.values().flatten()
    }

    /// External storage references, including unqualified symbols.
    pub fn external_data(&self) -> impl Iterator<Item = (&str, Option<NativeSymbolBinding<'_>>)> {
        self.functions().flat_map(|(_, function)| {
            function.places.iter().filter_map(|place| {
                if let PlaceRoot::External { symbol, library } = &place.root {
                    Some((
                        symbol.as_str(),
                        library.as_ref().map(|input| NativeSymbolBinding {
                            library: &input.identity,
                            declaration: &input.provider,
                        }),
                    ))
                } else {
                    None
                }
            })
        })
    }

    pub fn direct_calls(
        &self,
    ) -> impl Iterator<Item = (&ExecutableInstructionSite, &DirectCallTarget)> {
        self.edges
            .iter()
            .flat_map(|row| row.direct.values().map(|(site, target)| (site, target)))
    }

    pub fn function_refs(
        &self,
    ) -> impl Iterator<Item = (&ExecutableInstructionSite, &FunctionRefTarget)> {
        self.edges
            .iter()
            .flat_map(|row| row.references.values().map(|(site, target)| (site, target)))
    }

    /// The bodies a program can arrive at, from its roots through the direct
    /// calls and procedure values this graph already records. A body outside
    /// this set is unreachable: generating code for it is work whose only
    /// consumer is the linker's garbage collector.
    pub fn reachable(&self) -> BTreeSet<ExecutableBodyKey> {
        let mut seen = BTreeSet::new();
        let mut pending = self.roots.iter().cloned().collect::<Vec<_>>();
        while let Some(key) = pending.pop() {
            if !seen.insert(key.clone()) {
                continue;
            }
            self.push_body_targets(&key, &seen, &mut pending);
        }
        seen
    }

    /// The exact body closure reachable from one certified entry.
    pub fn reachable_from(&self, root: &ExecutableBodyKey) -> BTreeSet<ExecutableBodyKey> {
        let mut seen = BTreeSet::new();
        let mut pending = vec![root.clone()];
        while let Some(key) = pending.pop() {
            if !seen.insert(key.clone()) {
                continue;
            }
            self.push_body_targets(&key, &seen, &mut pending);
        }
        seen
    }

    fn push_body_targets(
        &self,
        caller: &ExecutableBodyKey,
        seen: &BTreeSet<ExecutableBodyKey>,
        pending: &mut Vec<ExecutableBodyKey>,
    ) {
        pending.extend(
            self.body_targets(caller)
                .filter(|target| !seen.contains(*target))
                .cloned(),
        );
    }

    /// Local direct, address-taken and data edges of this one admitted body.
    pub fn body_targets<'a>(
        &'a self,
        caller: &ExecutableBodyKey,
    ) -> impl Iterator<Item = &'a ExecutableBodyKey> {
        self.data_references
            .get(caller)
            .into_iter()
            .flatten()
            .chain(
                self.row(caller)
                    .into_iter()
                    .flat_map(|row| row.direct.values().chain(row.references.values()))
                    .filter_map(|(_, target)| match target {
                        DirectCallTarget::Body(body) => Some(body),
                        _ => None,
                    }),
            )
    }

    pub(crate) fn ordinal(&self, key: &ExecutableBodyKey) -> Option<u32> {
        self.ordinals
            .get(key)
            .copied()
            .filter(|&n| (n as usize) < self.functions.len())
    }

    fn row(&self, key: &ExecutableBodyKey) -> Option<&BodyEdges> {
        Some(&self.edges[*self.ordinals.get(key)? as usize])
    }

    /// Foreign Program data references selected by exactly this issuing body.
    pub fn certified_references_from(
        &self,
        caller: &ExecutableBodyKey,
    ) -> &[CertifiedDataReference] {
        self.certified_data_references
            .get(caller)
            .map_or(&[], Vec::as_slice)
    }

    /// Whether this closed graph consists of one root with no executable edges.
    pub fn is_leaf_root(&self, root: &ExecutableBodyKey) -> bool {
        self.roots.len() == 1
            && self.roots.contains(root)
            && self.functions.len() == 1
            && self.functions.contains_key(root)
            && self
                .edges
                .iter()
                .all(|row| row.direct.is_empty() && row.references.is_empty())
            && self.data_references.is_empty()
            && self.certified_data_references.is_empty()
    }

    pub fn is_root(&self, key: &ExecutableBodyKey) -> bool {
        self.roots.contains(key)
    }

    pub fn roots(&self) -> impl Iterator<Item = &ExecutableBodyKey> {
        self.roots.iter()
    }

    pub fn direct_call_target(
        &self,
        site: &ExecutableInstructionSite,
    ) -> Option<&DirectCallTarget> {
        Some(&self.row(&site.caller)?.direct.get(&site.instruction)?.1)
    }

    pub fn function_ref_target(
        &self,
        site: &ExecutableInstructionSite,
    ) -> Option<&FunctionRefTarget> {
        Some(&self.row(&site.caller)?.references.get(&site.instruction)?.1)
    }

    /// Project one admitted root through executable control flow and selected
    /// direct calls. Indirect and native boundaries retain their capabilities.
    pub fn execution_requirements(
        &self,
        entry: &ExecutableBodyKey,
    ) -> Result<ExecutionRequirements, ExecutableGraphError> {
        if !self.roots.contains(entry) || !self.functions.contains_key(entry) {
            return Err(ExecutableGraphError::MissingRoot {
                root: entry.clone(),
            });
        }
        self.body_execution_requirements(entry)
    }

    fn body_execution_requirements(
        &self,
        entry: &ExecutableBodyKey,
    ) -> Result<ExecutionRequirements, ExecutableGraphError> {
        let mut requirements = ExecutionRequirements {
            coordination: CoordinationRequirement::Synchronous,
            native_service: NativeServiceRequirement::None,
        };
        let mut pending = vec![entry.clone()];
        let mut visited = BTreeSet::new();
        let mut widened = false;
        while let Some(body) = pending.pop() {
            if !visited.insert(body.clone()) {
                continue;
            }
            let invalid = || ExecutableGraphError::InvalidExecutionBody { body: body.clone() };
            let function = self.functions.get(&body).ok_or_else(invalid)?;
            if let Some(targets) = self.data_references.get(&body) {
                pending.extend(targets.iter().cloned());
            }
            if let Some(references) = self.certified_data_references.get(&body) {
                for reference in references {
                    let required = reference
                        .program
                        .graph()
                        .body_execution_requirements(&reference.body)?;
                    if required.coordination == CoordinationRequirement::Coordinator {
                        requirements.coordination = CoordinationRequirement::Coordinator;
                    }
                    if required.native_service == NativeServiceRequirement::Required {
                        requirements.native_service = NativeServiceRequirement::Required;
                    }
                }
            }
            let mut blocks = vec![BlockId(0)];
            let mut visited_blocks = crate::dense_ids::IdMarks::default();
            visited_blocks.reset(function.blocks.len());
            let mut dynamic_boundary = false;
            while let Some(block_id) = blocks.pop() {
                if !visited_blocks.insert(block_id.0 as usize) {
                    continue;
                }
                let block = function
                    .blocks
                    .get(block_id.0 as usize)
                    .filter(|block| block.id == block_id)
                    .ok_or_else(invalid)?;
                for instruction_id in &block.instructions {
                    let instruction = function
                        .instructions
                        .get(instruction_id.0 as usize)
                        .filter(|instruction| instruction.id == *instruction_id)
                        .ok_or_else(invalid)?;
                    let site = ExecutableInstructionSite::new(body.clone(), *instruction_id);
                    match &instruction.kind {
                        InstructionKind::Call {
                            callee: Callee::Direct { symbol, .. },
                            ..
                        } => {
                            let target = self.direct_call_target(&site).ok_or_else(|| {
                                ExecutableGraphError::MissingDirectCall {
                                    site: site.clone(),
                                    caller: function.debug_name.clone(),
                                    procedure: symbol.clone(),
                                }
                            })?;
                            match target {
                                DirectCallTarget::Body(target) => {
                                    if !self.functions.contains_key(target) {
                                        return Err(ExecutableGraphError::MissingBodyTarget {
                                            site,
                                            target: target.clone(),
                                        });
                                    }
                                    pending.push(target.clone());
                                },
                                DirectCallTarget::Foreign(_) | DirectCallTarget::External => {
                                    return Err(
                                        ExecutableGraphError::UnclassifiedExternalExecution {
                                            site,
                                        },
                                    );
                                },
                            }
                        },
                        InstructionKind::Call {
                            callee: Callee::Indirect { signature, .. },
                            ..
                        } => {
                            requirements.coordination = CoordinationRequirement::Coordinator;
                            dynamic_boundary = true;
                            let signature =
                                function.signatures.get(signature).ok_or_else(invalid)?;
                            if !signature.has_context()
                                && signature.calling_convention != ExecutableCallingConvention::Jai
                            {
                                requirements.native_service = NativeServiceRequirement::Required;
                            }
                        },
                        InstructionKind::FunctionRef {
                            foreign_library: Some(_),
                            ..
                        } => {
                            requirements.native_service = NativeServiceRequirement::Required;
                            requirements.coordination = CoordinationRequirement::Coordinator;
                            dynamic_boundary = true;
                        },
                        InstructionKind::FunctionRef { symbol, .. } => {
                            let target = self.function_ref_target(&site).ok_or_else(|| {
                                ExecutableGraphError::MissingFunctionRef {
                                    site: site.clone(),
                                    caller: function.debug_name.clone(),
                                    procedure: symbol.clone(),
                                }
                            })?;
                            match target {
                                DirectCallTarget::Body(target) => {
                                    if !self.functions.contains_key(target) {
                                        return Err(ExecutableGraphError::MissingBodyTarget {
                                            site,
                                            target: target.clone(),
                                        });
                                    }
                                },
                                DirectCallTarget::Foreign(_) | DirectCallTarget::External => {
                                    return Err(
                                        ExecutableGraphError::UnclassifiedExternalExecution {
                                            site,
                                        },
                                    );
                                },
                            }
                        },
                        InstructionKind::CompileTime(
                            CompileTimeOp::CompilerCustomLinkComplete { .. }
                            | CompileTimeOp::CompilerModifyProcedure { .. }
                            | CompileTimeOp::CompilerWaitForMessage,
                        ) => {
                            requirements.coordination = CoordinationRequirement::Coordinator;
                        },
                        _ => {},
                    }
                }
                let terminator = block.terminator.as_ref().ok_or_else(invalid)?;
                match terminator {
                    Terminator::Suspend { .. } => {
                        requirements.coordination = CoordinationRequirement::Coordinator;
                    },
                    Terminator::HostEffect(crate::HostEffect {
                        request: HostEffectRequest::CallForeignByName { .. },
                        ..
                    }) => {
                        requirements.native_service = NativeServiceRequirement::Required;
                        requirements.coordination = CoordinationRequirement::Coordinator;
                        dynamic_boundary = true;
                    },
                    _ => {},
                }
                blocks.extend(terminator_successors(terminator));
            }
            if dynamic_boundary && !widened {
                widened = true;
                pending.extend(self.reachable());
            }
        }
        Ok(requirements)
    }

    #[cfg(test)]
    pub(crate) fn from_parts_for_test(
        functions: BTreeMap<ExecutableBodyKey, Function>,
        direct_calls: BTreeMap<ExecutableInstructionSite, DirectCallTarget>,
        function_refs: BTreeMap<ExecutableInstructionSite, FunctionRefTarget>,
        roots: BTreeSet<ExecutableBodyKey>,
    ) -> Self {
        Self::import_parts(functions, direct_calls, function_refs, roots).into_graph()
    }

    /// Check the exact graph edges and their admitted bodies.
    pub fn validate(&self) -> Result<(), Vec<ExecutableGraphError>> {
        if self.checked {
            Ok(())
        } else {
            self.check_edges()
        }
    }

    pub(crate) fn admit(&mut self) -> Result<(), Vec<ExecutableGraphError>> {
        self.validate()?;
        self.checked = true;
        Ok(())
    }

    // A weak reference neither retains the bodies nor prevents edits. Arc::make_mut
    // dissociates it before any rewrite, including when there are no other owners.
    pub(crate) fn body_backing(&self) -> &std::sync::Arc<GraphFunctions> {
        &self.functions
    }

    fn check_edges(&self) -> Result<(), Vec<ExecutableGraphError>> {
        let mut errors = Vec::new();
        let universe = self.functions.keys().next().map(|key| key.universe);

        for (ordinal, (key, function)) in self.functions.iter().enumerate() {
            if let Some(expected) = universe
                && key.universe != expected
            {
                errors.push(ExecutableGraphError::UniverseMismatch {
                    site: None,
                    expected,
                    actual: key.universe,
                });
            }
            let expected_runtime = matches!(key.stage, ExecutableStage::Runtime);
            if function.flags.runtime != expected_runtime {
                errors.push(ExecutableGraphError::FunctionStageMismatch {
                    key: key.clone(),
                    stage: key.stage,
                    runtime: function.flags.runtime,
                });
            }
            validate_instruction_edges(&self.edges[ordinal], key, function, &mut errors, universe);
        }

        for root in &self.roots {
            if !self.functions.contains_key(root) {
                errors.push(ExecutableGraphError::MissingRoot { root: root.clone() });
            }
            if let Some(expected) = universe
                && root.universe != expected
            {
                errors.push(ExecutableGraphError::UniverseMismatch {
                    site: None,
                    expected,
                    actual: root.universe,
                });
            }
        }

        for row in &self.edges {
            for (direct, edges) in [(true, &row.direct), (false, &row.references)] {
                validate_orphan_sites(
                    &self.functions,
                    edges.values().map(|(site, _)| site),
                    direct,
                    &mut errors,
                );
                validate_targets(edges, self, universe, &mut errors);
            }
        }
        for (caller, targets) in &self.data_references {
            for target in targets {
                if !self.functions.contains_key(caller)
                    || !self.functions.contains_key(target)
                    || caller.universe != target.universe
                    || caller.stage != target.stage
                {
                    errors.push(ExecutableGraphError::InvalidDataReference {
                        caller: caller.clone(),
                        target: target.clone(),
                    });
                }
            }
        }
        for (caller, reference) in self.certified_data_references() {
            let target = reference.body();
            if !self.functions.contains_key(caller)
                || reference.program().graph().function(target).is_none()
                || caller.universe != target.universe
                || caller.stage != target.stage
            {
                errors.push(ExecutableGraphError::InvalidDataReference {
                    caller: caller.clone(),
                    target: target.clone(),
                });
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

fn validate_instruction_edges(
    row: &BodyEdges,
    caller: &ExecutableBodyKey,
    function: &Function,
    errors: &mut Vec<ExecutableGraphError>,
    universe: Option<jai_semantic_model::SemanticUniverseId>,
) {
    for instruction in &function.instructions {
        let selected = match &instruction.kind {
            InstructionKind::Call {
                callee: Callee::Direct { symbol, .. },
                ..
            } => Some((&row.direct, symbol, true)),
            InstructionKind::FunctionRef { symbol, .. } => Some((&row.references, symbol, false)),
            _ => None,
        };
        if let Some((edges, symbol, direct)) = selected {
            let site = || ExecutableInstructionSite::new(caller.clone(), instruction.id);
            match edges.get(&instruction.id).map(|(_, target)| target) {
                None => {
                    let procedure =
                        jai_semantic_model::presentation_name(symbol_source_name(symbol))
                            .into_owned();
                    errors.push(if direct {
                        ExecutableGraphError::MissingDirectCall {
                            site: site(),
                            caller: function.debug_name.clone(),
                            procedure,
                        }
                    } else {
                        ExecutableGraphError::MissingFunctionRef {
                            site: site(),
                            caller: function.debug_name.clone(),
                            procedure,
                        }
                    });
                },
                Some(DirectCallTarget::Foreign(target)) if target.symbol() != symbol => {
                    errors.push(ExecutableGraphError::ForeignSymbolMismatch { site: site() });
                },
                Some(_) => {},
            }
        }
        if let Some(expected) = universe
            && caller.universe != expected
        {
            errors.push(ExecutableGraphError::UniverseMismatch {
                site: Some(ExecutableInstructionSite::new(
                    caller.clone(),
                    instruction.id,
                )),
                expected,
                actual: caller.universe,
            });
        }
    }
}

// Sites are ordered by caller and instruction. Check each caller's numbering
// once, then index directly. Graph validation intentionally accepts sparse and
// out-of-order instruction IDs, for which the first matching instruction wins.
fn validate_orphan_sites<'graph>(
    functions: &'graph BTreeMap<ExecutableBodyKey, Function>,
    sites: impl Iterator<Item = &'graph ExecutableInstructionSite>,
    direct: bool,
    errors: &mut Vec<ExecutableGraphError>,
) {
    let mut sites = sites.peekable();
    let Some(first) = sites.peek() else { return };
    let instructions = functions
        .get(&first.caller)
        .map_or(&[][..], |body| body.instructions.as_slice());
    let mut first_indices = BTreeMap::new();
    if instructions
        .iter()
        .enumerate()
        .any(|(index, instruction)| instruction.id.0 as usize != index)
    {
        for (index, instruction) in instructions.iter().enumerate() {
            first_indices.entry(instruction.id).or_insert(index);
        }
    }
    for site in sites {
        let index = if first_indices.is_empty() {
            Some(site.instruction.0 as usize)
        } else {
            first_indices.get(&site.instruction).copied()
        };
        let expected = index
            .and_then(|index| instructions.get(index))
            .is_some_and(|instruction| {
                if direct {
                    matches!(instruction.kind, InstructionKind::Call {
                        callee: Callee::Direct { .. },
                        ..
                    })
                } else {
                    matches!(instruction.kind, InstructionKind::FunctionRef { .. })
                }
            });
        if !expected {
            errors.push(if direct {
                ExecutableGraphError::OrphanDirectCall { site: site.clone() }
            } else {
                ExecutableGraphError::OrphanFunctionRef { site: site.clone() }
            });
        }
    }
}

fn validate_targets(
    edges: &EdgeRow,
    graph: &ExecutableGraph,
    universe: Option<jai_semantic_model::SemanticUniverseId>,
    errors: &mut Vec<ExecutableGraphError>,
) {
    for (site, target) in edges.values() {
        let DirectCallTarget::Body(target) = target else {
            continue;
        };
        if graph.ordinal(target).is_none() {
            errors.push(ExecutableGraphError::MissingBodyTarget {
                site: site.clone(),
                target: target.clone(),
            });
            continue;
        }
        if let Some(expected) = universe
            && target.universe != expected
        {
            errors.push(ExecutableGraphError::UniverseMismatch {
                site: Some(site.clone()),
                expected,
                actual: target.universe,
            });
        }
        if target.stage != site.caller.stage {
            errors.push(ExecutableGraphError::StageMismatch {
                site: site.clone(),
                caller: site.caller.stage,
                callee: target.stage,
            });
        }
    }
}

impl EffectSummary {
    /// Derive transitive effects from an exact executable graph.
    ///
    /// The graph owns all direct and procedure-value edge decisions. This
    /// method never inspects a signature or symbol to choose an executable
    /// target.
    pub fn for_executable_graph(graph: &ExecutableGraph) -> BTreeMap<ExecutableBodyKey, Self> {
        // Keys remain public graph identity. Once an edge names a member,
        // store and traverse only its dense ordinal until publishing results.
        let keys: Vec<_> = graph.functions.keys().collect();
        let ordinal = |key: &ExecutableBodyKey| graph.ordinal(key).map(|n| n as usize);
        let mut local: Vec<_> = graph.functions.values().map(Self::for_function).collect();
        let mut adjacency = vec![Vec::new(); keys.len()];

        for (caller, row) in graph.edges.iter().take(keys.len()).enumerate() {
            for (_, target) in row.direct.values().chain(row.references.values()) {
                if let DirectCallTarget::Body(target) = target
                    && let Some(target) = ordinal(target)
                {
                    adjacency[caller].push(target);
                } else {
                    local[caller].effects.insert(Effect::UnresolvedCall);
                }
            }
        }
        for (caller, targets) in &graph.data_references {
            let caller = ordinal(caller).expect("data reference caller belongs to graph");
            adjacency[caller].extend(
                targets
                    .iter()
                    .map(|target| ordinal(target).expect("data reference target belongs to graph")),
            );
        }
        for (caller, reference) in graph.certified_data_references() {
            if let Some(caller) = ordinal(caller) {
                local[caller].effects.union_with(
                    reference
                        .program()
                        .effects(reference.body())
                        .expect("a certified dependency retains its original body effects")
                        .effects,
                );
            }
        }

        keys.into_iter()
            .cloned()
            .zip(close_over_calls(&local, &adjacency))
            .collect()
    }
}

#[cfg(test)]
mod tests;
