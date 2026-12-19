use std::rc::Rc;
use std::sync::{Arc, OnceLock, Weak, mpsc};

use super::{
    ActivationIdentity, Code, ExecutableInputProduct, ExecutionInputKey, Fault, Machine,
    MachineWorld, Registers,
};
use crate::service_progress::preserving_native_errno;

pub struct ExecutionServiceOwner {
    identity: ActivationIdentity,
    dispatcher: OnceLock<Dispatcher>,
    nested_gate_owner: OnceLock<ActivationIdentity>,
    native_resources: Arc<super::native_resources::NativeResourceScope>,
}

struct Dispatcher {
    world: Weak<MachineWorld>,
    publisher: crate::CompilerServicePublisher,
    workspace_store: Option<u64>,
    workspace: Option<super::WorkspaceIdentity>,
}

pub(super) struct ExecutionClient {
    product: Arc<ExecutableInputProduct>,
    world: Arc<MachineWorld>,
    publisher: crate::CompilerServicePublisher,
    entered: Option<super::native_activation::EnteredExecution>,
}

impl ExecutionServiceOwner {
    pub fn new(identity: ActivationIdentity) -> Self {
        Self {
            identity,
            dispatcher: OnceLock::new(),
            nested_gate_owner: OnceLock::new(),
            native_resources: Arc::default(),
        }
    }

    pub fn identity(&self) -> ActivationIdentity {
        self.identity
    }

    pub(super) fn native_resource_lease(
        &self,
    ) -> Option<super::native_resources::NativeResourceLease> {
        self.native_resources.lease()
    }

    pub(super) fn callback_resource_custody(
        &self,
    ) -> Option<super::native_resources::NativeResourceLease> {
        self.native_resources.callback_custody()
    }

    pub(super) fn owns_native_resource_lease(
        &self,
        lease: &super::native_resources::NativeResourceLease,
    ) -> bool {
        self.native_resources.owns(lease)
    }

    #[cfg(test)]
    pub(super) fn lock_native_resources_for_test(&self) -> impl Drop + '_ {
        self.native_resources.lock_for_test()
    }

    #[cfg(test)]
    pub(super) fn register_owned_native_resource(
        &self,
        resource: super::native_resources::NativeResource,
    ) -> Result<super::native_resources::NativeResourceId, super::native_resources::NativeResource>
    {
        self.native_resources.register(resource)
    }

    pub(super) fn nested_gate_owner(&self) -> ActivationIdentity {
        *self
            .nested_gate_owner
            .get_or_init(ActivationIdentity::fresh)
    }

    #[cfg(test)]
    pub(super) fn release_owned_native_resource(
        &self,
        id: super::native_resources::NativeResourceId,
    ) -> bool {
        self.native_resources.release(id)
    }

    #[cfg(test)]
    pub(super) fn native_resource_count(&self) -> usize {
        self.native_resources.resource_count()
    }

    pub(super) fn workspace_identity(&self) -> Option<super::WorkspaceIdentity> {
        self.dispatcher
            .get()
            .and_then(|dispatcher| dispatcher.workspace)
    }

    pub(super) fn workspace_store_identity(&self) -> Option<u64> {
        self.dispatcher
            .get()
            .and_then(|dispatcher| dispatcher.workspace_store)
    }

    pub(super) fn serve_workspace(
        product: &ExecutableInputProduct,
        request: super::WorkspaceRequest,
    ) -> Result<super::WorkspaceReply, Fault> {
        let fault = |message: &str| Fault::new(message).at_source(request.identity.source_span);
        let dispatcher = product
            .service_owner()
            .and_then(|owner| owner.dispatcher.get())
            .ok_or_else(|| {
                fault(
                    "the Compiler workspace operation requires coordinator-local compiler services",
                )
            })?;
        if request.identity.executable != product.incarnation()
            || request.identity.source_owner != super::Program::source_owner(product)
            || request.identity.workspace_store != dispatcher.workspace_store
            || request.identity.workspace != dispatcher.workspace
        {
            return Err(fault(
                "Compiler workspace request does not match its bound producer",
            ));
        }
        let wait = dispatcher
            .publisher
            .publish(crate::CompilerServiceInput {
                product: Arc::new(product.clone()),
                request,
                message_observation: None,
            })
            .map_err(|refused| *refused.reason)?;
        wait.wait()
    }
}

impl std::fmt::Debug for ExecutionServiceOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionServiceOwner")
            .field("identity", &self.identity)
            .field("has_dispatcher", &self.dispatcher.get().is_some())
            .field(
                "native_resources_retired",
                &self.native_resources.is_retired(),
            )
            .finish()
    }
}

impl Drop for ExecutionServiceOwner {
    fn drop(&mut self) {
        self.native_resources.retire();
    }
}

pub struct ExecutionQueryInput {
    product: Arc<ExecutableInputProduct>,
    world: Arc<MachineWorld>,
    query: ExecutionQuery,
    pub(crate) entered: Option<super::native_activation::EnteredExecution>,
}

impl ExecutionQueryInput {
    pub(crate) fn source_world(&self) -> &Arc<MachineWorld> {
        &self.world
    }

    pub(crate) fn callback_source(&self) -> Option<Arc<super::CompilationServiceActivation>> {
        self.entered
            .as_ref()
            .and_then(super::native_activation::EnteredExecution::service_ancestor)
            .map(Arc::clone)
    }
}

pub(super) enum ExecutionQuery {
    Decode(u32),
    ProcedureValue {
        function: u32,
        registration: Option<Box<super::ExecutionSite>>,
    },
    RegisterCodeValue {
        value: crate::CodeValue,
    },
    PublishCode {
        tree: Box<jai_codetree::CodeTree>,
        results: Vec<jai_semantic_model::TypeId>,
    },
    GlobalPlacement {
        key: jai_jir::GlobalKey,
        data_image_symbol: Option<String>,
    },
    /// The callback is parked on this exact already-issued global initializer.
    GlobalInput(super::GlobalInputWaitDescriptor),
    ContextLocalDefaults {
        site: Box<super::ExecutionSite>,
        writes: Box<
            [(
                jai_semantic_model::AggregateMemberId,
                jai_semantic_model::TypeId,
            )],
        >,
    },
    TypeReflection {
        value: crate::RetainedTypeValue,
    },
    TypeInfoRecordPlacement {
        owner: jai_semantic_model::MetadataOwnerId,
        id: jai_semantic_model::TypeInfoId,
    },
    ImagePlacement(
        Arc<(
            jai_semantic_model::DataImage,
            super::image_placement::ImagePlacementRequest,
        )>,
    ),
}

impl ExecutionQueryInput {
    /// The real native command under this operation, independent of its source
    /// provider. A compilation-service callback has its own separate admission.
    pub fn entered_execution(&self) -> Option<crate::ExecutionProgressOwner> {
        self.entered.as_ref().map(|execution| execution.owner())
    }

    /// Route to the retained entered command independently of the provider that
    /// owns the requested source. The route conveys custody, not resume permission.
    pub fn progress_owner(&self) -> Result<crate::ExecutionProgressOwner, Fault> {
        self.entered_execution().map_or_else(
            || {
                self.owner()
                    .map(|activation| crate::ExecutionProgressOwner {
                        workspace: super::Program::workspace_identity(self.product.as_ref()),
                        activation,
                    })
            },
            Ok,
        )
    }

    /// The actual issued Type that needs complete reflection, if this query
    /// joins that stronger producer. Nominal transport does not issue a query.
    pub fn type_reflection(&self) -> Option<&crate::RetainedTypeValue> {
        match &self.query {
            ExecutionQuery::TypeReflection { value } => Some(value),
            _ => None,
        }
    }

    /// The exact reached construction and ordered destination types captured by the VM.
    pub fn context_local_defaults(
        &self,
    ) -> Option<(
        &super::ExecutionSite,
        &[(
            jai_semantic_model::AggregateMemberId,
            jai_semantic_model::TypeId,
        )],
    )> {
        match &self.query {
            ExecutionQuery::ContextLocalDefaults { site, writes } => Some((site, writes)),
            _ => None,
        }
    }

    /// Check that the reached VM site still names this exact JIR write recipe.
    pub fn authenticates_context_local_defaults(&self) -> bool {
        let Some((site, writes)) = self.context_local_defaults() else {
            return false;
        };
        let Some(super::FaultSite::Instruction(id)) = site.site() else {
            return false;
        };
        let Some(function) = site.function() else {
            return false;
        };
        let Some(jai_jir::InstructionKind::ContextLocalDefaults { writes: original }) = function
            .instructions
            .get(id.0 as usize)
            .map(|instruction| &instruction.kind)
        else {
            return false;
        };
        std::sync::Arc::ptr_eq(&self.product, site.executable_product())
            && original.len() == writes.len()
            && original
                .iter()
                .zip(writes)
                .all(|((member, place), (requested, ty))| {
                    member == requested
                        && function
                            .places
                            .get(place.0 as usize)
                            .is_some_and(|place| place.ty == *ty)
                })
    }

    /// Return ordered values to this parked construction through its private reply channel.
    pub fn reply_context_local_defaults(
        &self,
        values: Vec<Option<super::ExecutionArgument>>,
    ) -> Result<ExecutionQueryReply, Fault> {
        let (_, writes) = self.context_local_defaults().ok_or_else(|| {
            self.fault("Context construction reply belongs to another query kind")
        })?;
        if writes.len() != values.len() {
            return Err(self.fault("Context construction reply differs from its write recipe"));
        }
        Ok(ExecutionQueryReply {
            value: ExecutionQueryValue::ContextLocalDefaults(values),
        })
    }

    /// The original initializer prerequisite of a parked callback read.
    pub fn global_input(&self) -> Option<&super::GlobalInputWaitDescriptor> {
        match &self.query {
            ExecutionQuery::GlobalInput(wait) => Some(wait),
            _ => None,
        }
    }
    pub fn product(&self) -> &Arc<ExecutableInputProduct> {
        &self.product
    }

    pub fn owner(&self) -> Result<ActivationIdentity, Fault> {
        self.product.compiler_service_owner().ok_or_else(|| {
            self.fault("the executable query has no original Compiler service owner")
        })
    }

    pub fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        if let ExecutionQuery::ContextLocalDefaults { site, .. } = &self.query {
            return site.source_span().or_else(|| self.product.source_span());
        }
        if let ExecutionQuery::GlobalInput(wait) = &self.query {
            return wait.source().or_else(|| self.product.source_span());
        }
        if let ExecutionQuery::ProcedureValue {
            registration: Some(site),
            ..
        } = &self.query
        {
            return site.source_span().or_else(|| self.product.source_span());
        }
        self.product.source_span()
    }

    pub(crate) fn fault(&self, message: &str) -> Fault {
        Fault::new(message).at_source(self.source_span())
    }
}

pub struct ExecutionQueryReply {
    pub(super) value: ExecutionQueryValue,
}

pub(super) enum ExecutionQueryValue {
    Body(Arc<Code>),
    Address(u64),
    Placement(super::PlacedImageValue),
    Placements(jai_base::HashMap<String, super::PlacedImageValue>),
    Representation(jai_memory::Representation<super::ReferenceInterpretation>),
    Representations(Vec<jai_memory::Representation<super::ReferenceInterpretation>>),
    GlobalInput(super::GlobalInputReply),
    ContextLocalDefaults(Vec<Option<super::ExecutionArgument>>),
}

pub struct ExecutionQueryDemand {
    pub(crate) input: ExecutionQueryInput,
    pub(crate) completed: mpsc::Sender<Result<ExecutionQueryReply, Fault>>,
    pub(crate) guest: Option<Arc<super::native_activation::GuestWaitTicket>>,
    publisher: crate::CompilerServicePublisher,
}

impl ExecutionQueryDemand {
    pub(crate) fn publisher(&self) -> &crate::CompilerServicePublisher {
        &self.publisher
    }

    pub fn input(&self) -> &ExecutionQueryInput {
        &self.input
    }

    pub fn serve(
        self,
        serve: impl FnOnce(&ExecutionQueryInput) -> Result<ExecutionQueryReply, Fault>,
    ) -> Result<(), Box<UndeliveredExecutionQuery>> {
        let reply = serve(&self.input);
        self.complete(reply)
    }

    pub fn complete(
        self,
        reply: Result<ExecutionQueryReply, Fault>,
    ) -> Result<(), Box<UndeliveredExecutionQuery>> {
        if self.guest.is_some() {
            let publisher = self.publisher.clone();
            return match publisher.publish_progress(crate::ExecutionProgress::Reply(
                crate::service_progress::ReadyExecutionReply::query(self, reply),
            )) {
                Ok(()) => Ok(()),
                Err(crate::ExecutionProgress::Reply(ready)) => {
                    let crate::PendingCompilerService::QueryReply(undelivered) = ready.close()
                    else {
                        unreachable!()
                    };
                    Err(undelivered)
                },
                Err(_) => unreachable!("reply publication preserves its payload"),
            };
        }
        self.complete_direct(reply)
    }

    pub(crate) fn complete_direct(
        self,
        reply: Result<ExecutionQueryReply, Fault>,
    ) -> Result<(), Box<UndeliveredExecutionQuery>> {
        self.completed
            .send(reply)
            .map_err(|mpsc::SendError(reply)| {
                Box::new(UndeliveredExecutionQuery {
                    input: self.input,
                    reply,
                })
            })
    }

    pub(crate) fn close(self) -> ExecutionQueryInput {
        let Self {
            input, completed, ..
        } = self;
        drop(completed);
        input
    }
}

pub struct UndeliveredExecutionQuery {
    pub input: ExecutionQueryInput,
    pub reply: Result<ExecutionQueryReply, Fault>,
}

impl Machine {
    /// Existing registered callback values can enter again after all current
    /// invocations return. Their original source must remain serviceable until
    /// registration retirement and native quiescence.
    pub fn retains_callback_source(&self) -> bool {
        self.creator_services
            .as_ref()
            .is_some_and(|services| services.execution.retains_callback_source(&self.world))
    }

    /// Match a callback's retained source world without borrowing its native
    /// thread's activation registry or entering guest execution.
    pub fn owns_compilation_service(&self, entry: &super::CompilationServiceActivation) -> bool {
        entry.authenticates_machine(self)
    }

    /// Resolve the retained source provider of this exact live callback entry.
    /// Its admitted native entry and world establish execution identity
    /// independently of the provider's creating job.
    pub fn compilation_service_provider<T: std::any::Any>(
        &self,
        entry: &super::CompilationServiceActivation,
    ) -> Result<Rc<T>, Fault> {
        if !entry.authenticates_machine(self) {
            return Err(Fault::new(
                "the compilation service belongs to another execution world",
            ));
        }
        self.execution_provider(entry.product())
    }

    /// Retain the original registered provider itself, without copying its
    /// mutable service state or recovering a unit from source IDs.
    pub fn execution_provider<T: std::any::Any>(
        &self,
        product: &Arc<ExecutableInputProduct>,
    ) -> Result<Rc<T>, Fault> {
        self.execution_services(product)?
            .local_service_context()
            .and_then(|provider| provider.downcast::<T>().ok())
            .ok_or_else(|| {
                Fault::new("the registered executable has no matching creator-local provider")
            })
    }

    /// Project creator-local data from the query's actual original provider.
    /// This neither reopens a unit nor installs another provider registry.
    pub fn execution_query_source<T: std::any::Any + Clone>(
        &self,
        input: &ExecutionQueryInput,
    ) -> Result<T, Fault> {
        if !Arc::ptr_eq(&self.world, &input.world) {
            return Err(input.fault("the executable query belongs to another execution world"));
        }
        let provider = self.execution_services(&input.product)?;
        provider
            .execution_query_source()
            .and_then(|source| source.downcast_ref::<T>())
            .cloned()
            .ok_or_else(|| {
                input.fault("the original query provider has no matching preparation context")
            })
    }

    /// Borrow the original preparation input for a cold descriptor reached by
    /// this actual return. The return/world/reservation authenticate the source;
    /// this grants no guest entry and does not revive the completed execution.
    pub fn returned_reflection_input<T: std::any::Any + Clone>(
        &self,
        returned: &super::RawReturn,
        source: jai_semantic_model::TypeInfoSource,
    ) -> Result<Option<(crate::RetainedTypeValue, T)>, Fault> {
        let product = returned.reflection_product(self, source)?;
        let image = product.image();
        let (root, value) = match self.metadata().type_infos.get(&(
            source.ty.owner(),
            source.ty.type_id(),
            source.target,
        )) {
            Some(super::TypePlacement::Reserved { root, value }) => {
                (root.storage.clone(), value.as_ref().clone())
            },
            Some(super::TypePlacement::Ready(_)) => return Ok(None),
            _ => {
                return Err(Fault::new(
                    "returned read lost its pending Type reservation",
                ));
            },
        };
        if let Some(fault) = root
            .type_value_authority(self.memory.domain())
            .as_ref()
            .and_then(super::memory::TypeValueAuthority::failure)
        {
            return Err(fault.clone());
        }
        if value.reference().owner() != image.owner
            || Some(value.universe_id()) != product.image().universe_id()
            || !value.target().same_semantics(image.target)
        {
            return Err(Fault::new(
                "returned reflection belongs to another semantic input",
            ));
        }
        let provider = self.execution_services(product)?;
        let preparation = provider
            .execution_query_source()
            .and_then(|context| context.downcast_ref::<T>())
            .cloned()
            .ok_or_else(|| Fault::new("returned reflection has no original preparation context"))?;
        Ok(Some((value, preparation)))
    }

    /// Complete the same retained return's descriptor reservation after its
    /// source prerequisites settle. Only the original provider emits its graph.
    pub fn complete_returned_reflection(
        &mut self,
        returned: &super::RawReturn,
        source: jai_semantic_model::TypeInfoSource,
    ) -> Result<(), Fault> {
        let product = returned.reflection_product(self, source)?;
        let image = product.image();
        self.type_info_placement(&image, product.as_ref(), source.ty.type_id())?;
        Ok(())
    }

    /// Install only when the original producer is registered with a runnable dispatcher.
    pub fn bind_execution_services(
        &self,
        owner: &ExecutionServiceOwner,
        program: &dyn super::Program,
    ) -> Result<(), Fault> {
        let services = self.creator_services()?;
        let dispatcher = Dispatcher {
            world: Arc::downgrade(&self.world),
            publisher: services.execution.services().publisher(),
            workspace_store: program.workspace_store_identity(),
            workspace: program.workspace_identity(),
        };
        match owner.dispatcher.set(dispatcher) {
            Ok(()) => Ok(()),
            Err(dispatcher) => {
                let original = owner
                    .dispatcher
                    .get()
                    .expect("refused binding retains its original dispatcher");
                if original.world.ptr_eq(&dispatcher.world)
                    && original.publisher.same_owner(&dispatcher.publisher)
                    && original.workspace_store == dispatcher.workspace_store
                    && original.workspace == dispatcher.workspace
                {
                    Ok(())
                } else {
                    Err(Fault::new(
                        "the executable's Compiler services are bound to another execution world",
                    ))
                }
            },
        }
    }

    pub fn serve_execution_query(
        &mut self,
        input: &ExecutionQueryInput,
    ) -> Result<ExecutionQueryReply, Fault> {
        if !Arc::ptr_eq(&self.world, &input.world) {
            return Err(input.fault("the executable query belongs to another execution world"));
        }
        let function = match &input.query {
            ExecutionQuery::Decode(function) | ExecutionQuery::ProcedureValue { function, .. } => {
                Some(*function)
            },
            _ => None,
        };
        if let Some(function) = function {
            let registered = {
                let procedures = self.procedures();
                procedures
                    .functions
                    .get(function as usize)
                    .and_then(super::Procedure::body_source)
                    .map(|(product, _)| Arc::clone(product))
            };
            let matches = registered.as_ref().is_some_and(|product| {
                ExecutionInputKey::of(product.as_ref())
                    == ExecutionInputKey::of(input.product.as_ref())
                    && product.body() == input.product.body()
            });
            if !matches {
                return Err(input.fault("the executable query belongs to another registered body"));
            }
        }
        let services = self.execution_services(&input.product)?;
        let image = input.product.image();
        let value = match &input.query {
            ExecutionQuery::Decode(function) => {
                ExecutionQueryValue::Body(self.load(&mut Registers::default(), *function)?)
            },
            ExecutionQuery::ProcedureValue {
                function,
                registration,
            } => ExecutionQueryValue::Address(
                self.procedure_value(*function, registration.as_deref().cloned())?,
            ),
            ExecutionQuery::RegisterCodeValue { value } => ExecutionQueryValue::Representation(
                self.register_code_value(services.as_ref(), *value)?,
            ),
            ExecutionQuery::PublishCode { tree, results } => ExecutionQueryValue::Representations(
                self.publish_code_syntax(&image, services.as_ref(), (**tree).clone(), results)?,
            ),
            ExecutionQuery::GlobalPlacement {
                key,
                data_image_symbol,
            } => ExecutionQueryValue::Placement(self.global_placement(
                &mut Registers::default(),
                &image,
                &services,
                key.clone(),
                data_image_symbol.as_deref(),
            )?),
            ExecutionQuery::ContextLocalDefaults { .. } => {
                return Err(input.fault("Context local defaults need original source preparation"));
            },
            ExecutionQuery::GlobalInput(wait) => {
                if wait.ticket().outcome().is_none() {
                    return Err(input.fault("the original global initializer is still pending"));
                }
                // The resident callback authenticates the same ticket/allocation
                // and applies its actual success or terminal cause on resume.
                ExecutionQueryValue::GlobalInput(super::GlobalInputReply::new(wait))
            },
            ExecutionQuery::TypeReflection { value } => {
                if value.reference().owner() != image.owner
                    || value.universe_id()
                        != input.product.image().universe_id().ok_or_else(|| {
                            input.fault("reflection request has no original semantic universe")
                        })?
                    || !value.target().same_semantics(image.target)
                {
                    return Err(input.fault("reflection request belongs to another semantic input"));
                }
                ExecutionQueryValue::Placement(self.type_info_placement(
                    &image,
                    services.as_ref(),
                    value.described_type(),
                )?)
            },
            ExecutionQuery::TypeInfoRecordPlacement { owner, id } => {
                ExecutionQueryValue::Placement(self.record_placement(
                    &image,
                    services.as_ref(),
                    *owner,
                    *id,
                )?)
            },
            ExecutionQuery::ImagePlacement(request) => {
                let (image, request) = request.as_ref();
                ExecutionQueryValue::Placements(self.place_image_request(image, request)?)
            },
        };
        Ok(ExecutionQueryReply { value })
    }

    pub(super) fn query_decoded_body(
        &self,
        product: &Arc<ExecutableInputProduct>,
        function: u32,
    ) -> Result<Option<Arc<Code>>, Fault> {
        self.execution_client(product)?
            .map(
                |client| match client.query(ExecutionQuery::Decode(function))?.value {
                    ExecutionQueryValue::Body(code) => Ok(code),
                    _ => Err(
                        Fault::new("the executable query returned an unexpected reply")
                            .at_source(product.source_span()),
                    ),
                },
            )
            .transpose()
    }

    pub(super) fn query_procedure_value(
        &self,
        product: &Arc<ExecutableInputProduct>,
        function: u32,
        registration: Option<super::ExecutionSite>,
    ) -> Result<Option<u64>, Fault> {
        self.execution_client(product)?
            .map(|client| {
                match client
                    .query(ExecutionQuery::ProcedureValue {
                        function,
                        registration: registration.map(Box::new),
                    })?
                    .value
                {
                    ExecutionQueryValue::Address(address) => Ok(address),
                    _ => Err(
                        Fault::new("the procedure-value query returned an unexpected reply")
                            .at_source(product.source_span()),
                    ),
                }
            })
            .transpose()
    }

    pub(super) fn query_context_local_defaults(
        &self,
        site: super::ExecutionSite,
        writes: Box<
            [(
                jai_semantic_model::AggregateMemberId,
                jai_semantic_model::TypeId,
            )],
        >,
    ) -> Result<Vec<Option<super::ExecutionArgument>>, Fault> {
        let client = self
            .execution_client(site.executable_product())?
            .ok_or_else(|| Fault::new("Context construction has no executing source owner"))?;
        match client
            .query(ExecutionQuery::ContextLocalDefaults {
                site: Box::new(site),
                writes,
            })?
            .value
        {
            ExecutionQueryValue::ContextLocalDefaults(values) => Ok(values),
            _ => Err(Fault::new(
                "Context construction received a different reply",
            )),
        }
    }

    pub(super) fn query_global_input(
        &self,
        product: &Arc<ExecutableInputProduct>,
        wait: &super::GlobalInputWaitDescriptor,
    ) -> Result<Option<super::GlobalInputReply>, Fault> {
        self.execution_client(product)?
            .map(|client| {
                match client
                    .query(ExecutionQuery::GlobalInput(wait.clone()))?
                    .value
                {
                    ExecutionQueryValue::GlobalInput(reply) => Ok(reply),
                    _ => Err(
                        Fault::new("the global-input query returned an unexpected reply")
                            .at_source(wait.source()),
                    ),
                }
            })
            .transpose()
    }

    pub(super) fn query_global_placement(
        &self,
        product: &Arc<ExecutableInputProduct>,
        key: jai_jir::GlobalKey,
        data_image_symbol: Option<&str>,
    ) -> Result<Option<super::PlacedImageValue>, Fault> {
        self.execution_client(product)?
            .map(|client| {
                match client
                    .query(ExecutionQuery::GlobalPlacement {
                        key,
                        data_image_symbol: data_image_symbol.map(str::to_owned),
                    })?
                    .value
                {
                    ExecutionQueryValue::Placement(placement) => Ok(placement),
                    _ => Err(
                        Fault::new("the global-placement query returned an unexpected reply")
                            .at_source(product.source_span()),
                    ),
                }
            })
            .transpose()
    }

    pub(super) fn query_type_info_record_placement(
        &self,
        product: &Arc<ExecutableInputProduct>,
        owner: jai_semantic_model::MetadataOwnerId,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<Option<super::PlacedImageValue>, Fault> {
        self.execution_client(product)?
            .map(|client| {
                match client
                    .query(ExecutionQuery::TypeInfoRecordPlacement { owner, id })?
                    .value
                {
                    ExecutionQueryValue::Placement(placement) => Ok(placement),
                    _ => Err(
                        Fault::new("the Type_Info record query returned an unexpected reply")
                            .at_source(product.source_span()),
                    ),
                }
            })
            .transpose()
    }

    pub(super) fn query_encoded_code(
        &self,
        product: &Arc<ExecutableInputProduct>,
        value: crate::CodeValue,
    ) -> Result<Option<jai_memory::Representation<super::ReferenceInterpretation>>, Fault> {
        self.execution_client(product)?
            .map(|client| {
                match client
                    .query(ExecutionQuery::RegisterCodeValue { value })?
                    .value
                {
                    ExecutionQueryValue::Representation(encoded) => Ok(encoded),
                    _ => Err(
                        Fault::new("the Code value query returned an unexpected reply")
                            .at_source(product.source_span()),
                    ),
                }
            })
            .transpose()
    }

    pub(super) fn execution_client(
        &self,
        product: &Arc<ExecutableInputProduct>,
    ) -> Result<Option<ExecutionClient>, Fault> {
        if self.creator_services.is_some() {
            return Ok(None);
        }
        let Some(dispatcher) = product
            .service_owner()
            .and_then(|owner| owner.dispatcher.get())
        else {
            return Ok(None);
        };
        if !dispatcher.world.ptr_eq(&Arc::downgrade(&self.world)) {
            return Err(Fault::new(
                "the executable's Compiler services belong to another execution world",
            )
            .at_source(product.source_span()));
        }
        Ok(Some(ExecutionClient {
            product: Arc::clone(product),
            world: Arc::clone(&self.world),
            publisher: dispatcher.publisher.clone(),
            entered: self.entered_execution(),
        }))
    }
}

impl ExecutionClient {
    pub(super) fn query(&self, query: ExecutionQuery) -> Result<ExecutionQueryReply, Fault> {
        let (completed, incoming) = mpsc::channel();
        let demand = ExecutionQueryDemand {
            input: ExecutionQueryInput {
                product: Arc::clone(&self.product),
                world: Arc::clone(&self.world),
                query,
                entered: self.entered.clone(),
            },
            completed,
            guest: None,
            publisher: self.publisher.clone(),
        };
        let _guest_wait = self
            .publisher
            .publish_waiting(crate::ExecutionProgress::Query(Box::new(demand)))
            .map_err(|refused| *refused.reason)?;
        let reply = preserving_native_errno(|| incoming.recv()).map_err(|_| {
            Fault::new("the Compiler service owner stopped before returning the executable query")
                .at_source(self.product.source_span())
        })??;
        Ok(reply)
    }
}

const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    fn transferable<T: Send>() {}
    shared::<ExecutionServiceOwner>();
    transferable::<ExecutionQueryInput>();
    transferable::<ExecutionQueryReply>();
    transferable::<ExecutionQueryDemand>();
};
