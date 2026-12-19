//! Immutable executable products retain the exact producer identity for
//! coordinator services. Body projections preserve that identity; sharing an
//! image alone does not authorize another producer to use its decoded bodies,
//! constants, or live service provider.

use std::sync::Arc;

use jai_jir::{ExecutableBodyKey, Function, JirProgramIncarnation};
use jai_semantic_model::{DataImage, ExecutableCallableIdentity, TargetSpec, TypeId, TypeInfoId};

use super::{Image, Program};

pub trait ExecutableImage: Send + Sync {
    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function>;

    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget>;

    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget>;

    fn callable(&self, identity: &ExecutableCallableIdentity) -> Option<&ExecutableBodyKey>;

    fn image(&self) -> Image<'_>;

    fn incarnation(&self) -> Option<JirProgramIncarnation>;

    fn certified_program(self: Arc<Self>) -> Option<Arc<jai_jir::CertifiedJirProgram>> {
        None
    }
}

impl ExecutableImage for jai_jir::CertifiedJirProgram {
    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.raw_function(key)
    }

    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        Program::call_target(self, caller, instruction)
    }

    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        Program::function_ref_target(self, caller, instruction)
    }

    fn callable(&self, identity: &ExecutableCallableIdentity) -> Option<&ExecutableBodyKey> {
        self.callable_target(identity)
    }

    fn image(&self) -> Image<'_> {
        Image::of(self)
    }

    fn incarnation(&self) -> Option<JirProgramIncarnation> {
        Some(self.incarnation())
    }

    fn certified_program(self: Arc<Self>) -> Option<Arc<jai_jir::CertifiedJirProgram>> {
        Some(self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ExecutableInputIdentity {
    Certified {
        incarnation: JirProgramIncarnation,
        source_owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    },
    Captured(usize),
}

/// A versioned body publication can qualify that body on image recertification.
/// A checked ordinary-address use instead grants only its original Program.
#[derive(Clone, Debug)]
pub enum GraphCallableGrant {
    Versioned(jai_jir::CallableBodyIssuer),
    Exact(Arc<jai_jir::CertifiedCallableIssuance>),
}

/// A sealed Program's address-taken bodies, certified by their source publishers.
pub struct GraphCallableIssuances {
    program: Arc<jai_jir::CertifiedJirProgram>,
    bodies: std::collections::BTreeMap<ExecutableBodyKey, Arc<jai_jir::CertifiedCallableIssuance>>,
}

impl GraphCallableIssuances {
    pub fn bind(
        program: Arc<jai_jir::CertifiedJirProgram>,
        grants: &std::collections::BTreeMap<ExecutableBodyKey, GraphCallableGrant>,
    ) -> Result<Self, super::Fault> {
        let bodies = grants
            .iter()
            .map(|(key, grant)| {
                let certificate = match grant {
                    GraphCallableGrant::Versioned(issuer) => {
                        let reference =
                            jai_jir::CertifiedDataReference::new(Arc::clone(&program), key.clone())
                                .map_err(|why| super::Fault::new(why.to_string()))?;
                        Arc::new(issuer.certify(reference))
                    },
                    GraphCallableGrant::Exact(cert)
                        if cert.reference().body() == key
                            && Arc::ptr_eq(cert.reference().program(), &program) =>
                    {
                        Arc::clone(cert)
                    },
                    GraphCallableGrant::Exact(_) => {
                        return Err(super::Fault::new(
                            "callable certificate belongs to another Program or body",
                        ));
                    },
                };
                Ok((key.clone(), certificate))
            })
            .collect::<Result<_, super::Fault>>()?;
        Ok(Self { program, bodies })
    }
}

#[derive(Clone)]
pub struct ExecutableInputProduct {
    image: Arc<dyn ExecutableImage>,
    identity: ExecutableInputIdentity,
    source: Option<Arc<jai_base::SourceOriginSnapshot>>,
    target: TargetSpec,
    body: ExecutableBodyKey,
    /// Original execution source, independently of the selected body's provider.
    source_owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    compiler_service_owner: Option<Arc<super::ExecutionServiceOwner>>,
    yielding_workspace: Option<super::WorkspaceIdentity>,
    hosted_arguments: Option<Arc<[Vec<u8>]>>,
    callable_issuance: Option<Arc<jai_jir::CertifiedCallableIssuance>>,
    graph_issuances: Option<Arc<GraphCallableIssuances>>,
    execution_type_info_data: Option<Arc<DataImage>>,
    published_type_info: Arc<
        std::collections::BTreeMap<
            jai_semantic_model::TypeInfoId,
            Result<super::TypeInfoImage, super::Fault>,
        >,
    >,
}

impl ExecutableInputProduct {
    fn descriptor_image(
        &self,
        ty: TypeId,
        id: TypeInfoId,
        store: &dyn jai_semantic_model::TypeInfoRead,
    ) -> Result<super::TypeInfoImage, super::Fault> {
        // A paired image is hydrated only by the CTFE initializer. Ordinary
        // reads must hit that ready placement, never install a private copy.
        if Arc::clone(&self.image)
            .certified_program()
            .is_some_and(|program| {
                program
                    .ctfe_globals()
                    .is_some_and(|g| g.descriptors.is_some())
            })
        {
            return Err(super::Fault::new(
                "descriptor data requires CTFE initialization",
            ));
        }
        let data = self.execution_type_info_data.as_deref().ok_or_else(|| {
            super::Fault::new(format!(
                "this program makes no Type_Info records (type {})",
                ty.0
            ))
        })?;
        let image = self.image();
        let index = data.storage_index().map_err(super::Fault::new)?;
        index
            .checked_relocations(image.target.pointer_size(), |_| false)
            .map_err(super::Fault::new)?;
        let described = self.issued_type_info_records(&index, store, Some((ty, id)))?;
        Ok(super::TypeInfoImage {
            image: data.clone(),
            described,
        })
    }

    pub(super) fn issued_type_info_records(
        &self,
        index: &super::DataImageIndex<'_>,
        store: &dyn jai_semantic_model::TypeInfoRead,
        selected_root: Option<(TypeId, TypeInfoId)>,
    ) -> Result<Vec<(String, super::ReflectionRecord)>, super::Fault> {
        let image = self.image();
        let frozen = image
            .semantic
            .ok_or_else(|| super::Fault::new("missing descriptor issuer"))?;
        if let Some((ty, id)) = selected_root
            && index.root(&id.image_symbol()).is_none()
        {
            return Err(super::Fault::new(format!(
                "this program makes no Type_Info records (type {})",
                ty.0
            )));
        }

        let mut selected = Vec::new();
        for info in store.iter() {
            let symbol = info.id.image_symbol();
            let Some(root) = index.root(&symbol) else {
                continue;
            };
            let name = info.kind.record_name();
            let layout = frozen
                .demand_manifest()
                .descriptor_layout(name)
                .or_else(|| {
                    info.kind.declared_record_type(
                        |kind, name| image.aggregates.find_canonical(kind, name),
                        |ty| image.types.find(ty),
                    )
                });
            if layout != Some(root.ty)
                || frozen
                    .get_type_info(frozen.execution_owner(), info.id)
                    .is_none()
                || info.source.target != *image.target
                || store.semantic_receipt(info.id, image.target).is_none()
            {
                return Err(super::Fault::new(format!(
                    "the execution Type_Info encoding for {symbol} does not match its certified record"
                )));
            }
            selected.push((symbol, info));
        }
        let graph = Arc::new(store.select_records(&mut selected.iter().map(|(_, info)| info.id)));
        let described = selected
            .into_iter()
            .map(|(symbol, info)| {
                (symbol, super::ReflectionRecord {
                    is_canonical: info.is_canonical,
                    source: info.source,
                    handle: crate::TypeInfoHandle::Local {
                        graph: Arc::clone(&graph),
                        id: info.id,
                    },
                })
            })
            .collect();
        Ok(described)
    }

    pub fn new(
        image: Arc<dyn ExecutableImage>,
        source: Option<Arc<jai_base::SourceOriginSnapshot>>,
        target: TargetSpec,
        source_owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
        body: ExecutableBodyKey,
        compiler_service_owner: Option<Arc<super::ExecutionServiceOwner>>,
    ) -> Self {
        let executable_image = image.image();
        debug_assert!(target.same_semantics(executable_image.target));
        debug_assert!(image.function(&body).is_some());
        let identity = match image.incarnation() {
            Some(incarnation) => ExecutableInputIdentity::Certified {
                incarnation,
                source_owner,
            },
            None => ExecutableInputIdentity::Captured(Arc::as_ptr(&image) as *const () as usize),
        };
        Self {
            image,
            identity,
            source,
            target,
            body,
            source_owner,
            compiler_service_owner,
            yielding_workspace: None,
            hosted_arguments: None,
            callable_issuance: None,
            graph_issuances: None,
            execution_type_info_data: None,
            published_type_info: Default::default(),
        }
    }

    pub fn body(&self) -> &ExecutableBodyKey {
        &self.body
    }

    /// Bind operations issued by a detached coordinator run to its workspace.
    pub fn with_yielding_workspace(mut self, owner: super::WorkspaceIdentity) -> Self {
        self.yielding_workspace = Some(owner);
        self
    }

    /// Supply the compiler process's argv to hosted runtime calls made by #run.
    pub fn with_hosted_arguments(mut self, arguments: Arc<[Vec<u8>]>) -> Self {
        self.hosted_arguments = Some(arguments);
        self
    }

    /// The original producer owning coordinator services, not the activation
    /// currently executing this product or entering one of its callbacks.
    pub fn compiler_service_owner(&self) -> Option<super::ActivationIdentity> {
        self.compiler_service_owner
            .as_ref()
            .map(|owner| owner.identity())
    }

    pub(super) fn service_owner(&self) -> Option<&super::ExecutionServiceOwner> {
        self.compiler_service_owner.as_deref()
    }

    /// Attach source issuance only to the exact Program and body it certifies.
    pub fn with_callable_issuance(
        mut self,
        issuance: Arc<jai_jir::CertifiedCallableIssuance>,
    ) -> Result<Self, super::Fault> {
        if &self.certified_reference()? != issuance.reference() {
            return Err(super::Fault::new(
                "callable issuance belongs to another executable input",
            ));
        }
        self.callable_issuance = Some(issuance);
        Ok(self)
    }

    pub(super) fn callable_issuance(&self) -> Option<&Arc<jai_jir::CertifiedCallableIssuance>> {
        self.callable_issuance
            .as_ref()
            .or_else(|| self.graph_issuances.as_ref()?.bodies.get(&self.body))
    }

    /// Carry address-taken source publications through body projection in this Program only.
    pub fn with_graph_callable_issuances(
        mut self,
        graph: Arc<GraphCallableIssuances>,
    ) -> Result<Self, super::Fault> {
        if !Arc::clone(&self.image)
            .certified_program()
            .is_some_and(|program| Arc::ptr_eq(&program, &graph.program))
        {
            return Err(super::Fault::new(
                "callable publications belong to another certified Program",
            ));
        }
        self.graph_issuances = Some(graph);
        Ok(self)
    }

    pub(super) fn for_body(&self, body: &ExecutableBodyKey) -> Self {
        Self {
            body: body.clone(),
            callable_issuance: (body == &self.body)
                .then(|| self.callable_issuance.clone())
                .flatten(),
            ..self.clone()
        }
    }

    pub fn identity(&self) -> &ExecutableInputIdentity {
        &self.identity
    }

    pub fn image(&self) -> Image<'_> {
        self.image.image()
    }

    /// Retain the descriptor encoding lowered from this exact certified
    /// execution image and target. Symbols alone do not describe a Type: the
    /// VM binds the bytes only to records selected by the frozen issuer.
    pub fn with_type_info_data(mut self, data: Arc<DataImage>) -> Self {
        self.execution_type_info_data = Some(data);
        self
    }

    pub(super) fn check_descriptor_owner(&self, owner: &DataImage) -> Result<(), super::Fault> {
        if !self
            .execution_type_info_data
            .as_deref()
            .is_some_and(|data| std::ptr::eq(data, owner))
        {
            return Err(super::Fault::new(
                "descriptor initializers belong to another certified image",
            ));
        }
        Ok(())
    }

    /// Transfer the native encoding of the published graphs selected by this
    /// executable. No live compiler service is needed to read the result.
    pub fn with_published_type_info(
        mut self,
        images: Arc<
            std::collections::BTreeMap<
                jai_semantic_model::TypeInfoId,
                Result<super::TypeInfoImage, super::Fault>,
            >,
        >,
    ) -> Self {
        self.published_type_info = images;
        self
    }

    pub(super) fn shared_image(&self) -> Arc<dyn ExecutableImage> {
        Arc::clone(&self.image)
    }

    pub fn incarnation(&self) -> Option<JirProgramIncarnation> {
        self.image.incarnation()
    }

    pub fn certified_reference(&self) -> Result<jai_jir::CertifiedDataReference, super::Fault> {
        self.optional_certified_reference()?
            .ok_or_else(|| super::Fault::new("a data callable has no original certified program"))
    }

    /// Preserve source issuance when emitting this actual reference as a relocation.
    pub(super) fn relocation_certificate(
        &self,
    ) -> Result<Option<jai_jir::CertifiedDataReference>, super::Fault> {
        match self.callable_issuance() {
            Some(issuance) => Ok(Some(issuance.relocation_certificate())),
            None => self.optional_certified_reference(),
        }
    }

    /// Retain the exact certified program when this executable provider has one.
    ///
    /// Providers without a certificate remain valid executable images. A
    /// certificate that does not contain the selected body is an error.
    pub(crate) fn optional_certified_reference(
        &self,
    ) -> Result<Option<jai_jir::CertifiedDataReference>, super::Fault> {
        let Some(program) = Arc::clone(&self.image).certified_program() else {
            return Ok(None);
        };
        jai_jir::CertifiedDataReference::new(program, self.body.clone())
            .map(Some)
            .map_err(|error| super::Fault::new(error.to_string()))
    }

    pub fn source(&self) -> Option<&jai_base::SourceOriginSnapshot> {
        self.source.as_deref()
    }

    pub fn target(&self) -> &TargetSpec {
        &self.target
    }

    pub fn function(&self) -> Option<&Function> {
        self.image.function(&self.body)
    }

    pub(crate) fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        let function = self.function()?;
        function
            .instructions
            .iter()
            .find_map(|instruction| function.instruction_metadata(instruction.id).source)
            .or_else(|| {
                function
                    .blocks
                    .iter()
                    .find_map(|block| block.terminator_metadata().source)
            })
    }

    pub fn function_for(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.image.function(key)
    }

    pub fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.image.call_target(caller, instruction)
    }

    pub fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.image.function_ref_target(caller, instruction)
    }

    pub fn callable(&self, identity: &ExecutableCallableIdentity) -> Option<&ExecutableBodyKey> {
        self.image.callable(identity)
    }

    pub fn certifies_type(&self, ty: TypeId) -> bool {
        self.image().certifies_type(ty)
    }
}

impl Program for ExecutableInputProduct {
    fn publish_code(
        &self,
        tree: jai_codetree::CodeTree,
    ) -> Result<crate::PinnedCodeValue, super::Fault> {
        // Pointer capture re-roots all reachable nodes and non-owning links in
        // one graph. The issued pin owns this revision; a certified product
        // needs no shared mutable compiler store to keep it alive.
        let cells = crate::CodeCells {
            destination: Some(Default::default()),
            stores: Default::default(),
        };
        cells.publish_syntax(tree).map_err(|error| {
            super::Fault::new(format!("cannot publish captured Code syntax: {error:?}"))
        })
    }

    fn record_type(&self, name: &str) -> Option<TypeId> {
        use jai_semantic_model::{AggregateKind, NominalDefinitionIdentity, Type};

        let frozen = self.image().semantic?;
        let kind = AggregateKind::Struct;
        let definition = frozen.aggregates().find_canonical(kind, name)?;
        let record = frozen.get_aggregate(definition)?;
        // The zero-fingerprint key locates a candidate; it is not itself an
        // ABI grant. The frozen product must retain the declaration's layout.
        if !matches!(
            record.source?.identity,
            NominalDefinitionIdentity::CompilerAbi { kind: AggregateKind::Struct, name: issued }
                if issued.as_str() == name
        ) || !frozen
            .demand_manifest()
            .concrete_aggregates()
            .contains(&definition)
        {
            return None;
        }
        let ty = frozen.types().find(&Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })?;
        frozen.get_type(ty).map(|_| ty)
    }

    fn type_info(&self, ty: TypeId) -> Result<super::TypeInfoImage, super::Fault> {
        let (store, id) = self
            .type_info_issuance(ty, self.image().target)
            .ok_or_else(|| {
                super::Fault::new(format!(
                    "this program makes no Type_Info records (type {})",
                    ty.0
                ))
            })?;
        self.descriptor_image(ty, id, &*store)
    }

    fn selected_type_info_image(
        &self,
        handle: &crate::TypeInfoHandle,
    ) -> Result<super::TypeInfoImage, super::Fault> {
        let invalid = || super::Fault::new("program cannot encode the selected Type_Info issuance");
        let frozen = self.image().semantic.ok_or_else(invalid)?;
        if handle.owner_id() != Some(frozen.execution_owner())
            || !handle.authenticates_frozen_record(frozen)
        {
            return Err(invalid());
        }
        let store = frozen.execution_type_infos().ok_or_else(invalid)?;
        let ty = handle
            .local_record()
            .ok_or_else(invalid)?
            .source
            .ty
            .type_id();
        self.descriptor_image(ty, handle.id(), store)
    }

    fn type_info_issuance(
        &self,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Option<(jai_semantic_model::TypeInfoStoreGuard<'_>, TypeInfoId)> {
        let image = self.image();
        let frozen = image.semantic?;
        if target != image.target {
            return None;
        }
        let id = frozen.type_info_id_for_type(frozen.execution_owner(), ty)?;
        Some((
            jai_semantic_model::TypeInfoStoreGuard::Borrowed(frozen.execution_type_infos()?),
            id,
        ))
    }
    fn published_type_info_image(
        &self,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        let graph = self
            .image()
            .semantic
            .and_then(|image| image.published_type_info_graph(id));
        graph
            .and_then(|graph| self.published_type_info.get(&graph.root))
            .cloned()
            .unwrap_or_else(|| {
                Err(super::Fault::new(format!(
                    "the executable did not retain a published Type_Info encoding for {id}"
                )))
            })
    }

    fn compiler_service_owner(&self) -> Option<super::ActivationIdentity> {
        ExecutableInputProduct::compiler_service_owner(self)
    }

    fn service_product(&self) -> Option<Arc<ExecutableInputProduct>> {
        Some(Arc::new(self.clone()))
    }

    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.function_for(key)
    }

    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.image.call_target(caller, instruction)
    }

    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.image.function_ref_target(caller, instruction)
    }

    fn global(&self, _key: jai_jir::GlobalKey) -> Option<super::Global> {
        None
    }

    fn callable(&self, identity: &ExecutableCallableIdentity) -> Option<&ExecutableBodyKey> {
        self.image.callable(identity)
    }

    fn incarnation(&self) -> Option<JirProgramIncarnation> {
        self.image.incarnation()
    }

    fn execution_input_identity(&self) -> Option<ExecutableInputIdentity> {
        Some(self.identity.clone())
    }

    fn source_owner(&self) -> Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>> {
        self.source_owner
    }

    fn workspace_identity(&self) -> Option<super::WorkspaceIdentity> {
        self.compiler_service_owner
            .as_deref()
            .and_then(super::ExecutionServiceOwner::workspace_identity)
            .or(self.yielding_workspace)
    }

    fn workspace_store_identity(&self) -> Option<u64> {
        self.compiler_service_owner
            .as_deref()
            .and_then(super::ExecutionServiceOwner::workspace_store_identity)
            .or_else(|| self.yielding_workspace.map(|w| w.store))
    }

    fn report_source(&self) -> Option<&jai_base::SourceOriginSnapshot> {
        self.source()
    }

    fn serve_workspace(
        &self,
        request: super::WorkspaceRequest,
    ) -> Result<super::WorkspaceReply, super::Fault> {
        if let Some(arguments) = &self.hosted_arguments {
            match request.operation {
                super::WorkspaceOperation::HostedArgc => {
                    return Ok(super::WorkspaceReply::Count(arguments.len() as u64));
                },
                super::WorkspaceOperation::HostedArguments => {
                    return Ok(super::WorkspaceReply::ByteLists(arguments.to_vec()));
                },
                _ => {},
            }
        }
        super::ExecutionServiceOwner::serve_workspace(self, request)
    }
}

impl super::ExecutionInputs for ExecutableInputProduct {
    fn image(&self) -> Image<'_> {
        self.image()
    }

    fn executable_image(&self) -> Arc<dyn ExecutableImage> {
        self.shared_image()
    }

    fn executable_product(&self, body: &ExecutableBodyKey) -> Arc<ExecutableInputProduct> {
        Arc::new(self.for_body(body))
    }
}

impl std::fmt::Debug for ExecutableInputProduct {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutableInputProduct")
            .field("identity", &self.identity)
            .field("body", &self.body)
            .field("compiler_service_owner", &self.compiler_service_owner)
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}
