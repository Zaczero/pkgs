//! Canonical Type address reservation, separate from readable reflection.

use super::*;

#[derive(Clone)]
pub(super) enum TypePlacement {
    Reserved {
        root: PlacedImageValue,
        value: Box<crate::RetainedTypeValue>,
    },
    Ready(PlacedImageValue),
}

impl TypePlacement {
    pub(super) fn root(&self) -> &PlacedImageValue {
        match self {
            Self::Reserved { root, .. } | Self::Ready(root) => root,
        }
    }

    pub(super) fn ready(&self) -> Option<&PlacedImageValue> {
        match self {
            Self::Ready(root) => Some(root),
            Self::Reserved { .. } => None,
        }
    }
}

/// Attach invocation provenance to a fresh emitted Type, never to the shared
/// descriptor or decoded constant arena. Copies retain their existing origin.
pub(super) fn retain_executed_type_origin(
    value: &mut jai_memory::Representation<ReferenceInterpretation>,
    code: &super::decode::Code,
    pc: u32,
    frames: &[super::exec::Frame],
    run: &Arc<()>,
) -> Result<(), Fault> {
    if !code.type_results[pc as usize] {
        return Ok(());
    }
    let Some(reference) = code.product.optional_certified_reference()? else {
        return Ok(());
    };
    let source =
        jai_jir::CertifiedDataReference::new(Arc::clone(reference.program()), code.key.clone())
            .map_err(|cause| Fault::new(cause.to_string()))?;
    let instruction = code
        .sources
        .get(pc as usize)
        .and_then(|site| site.instruction())
        .and_then(|instruction| {
            source
                .program()
                .raw_function(source.body())?
                .instructions
                .get(instruction.0 as usize)
        });
    let Some(instruction) = instruction else {
        return Ok(());
    };
    let [result] = instruction.results.as_slice() else {
        return Ok(());
    };
    let Some(source) = source.value_reference(*result) else {
        return Err(Fault::new("executed Type lost its certified value"));
    };
    let Some(nominal) = super::reference::retained_type_value(value)? else {
        return Ok(());
    };
    if nominal.execution_origin().is_some() {
        return Ok(());
    }
    let mut callers = Vec::with_capacity(frames.len().saturating_sub(1));
    for [caller, callee] in frames.array_windows() {
        let Some(caller_reference) = caller.code.product.optional_certified_reference()? else {
            return Ok(());
        };
        let Some(callee_reference) = callee.code.product.optional_certified_reference()? else {
            return Ok(());
        };
        let caller_reference = jai_jir::CertifiedDataReference::new(
            Arc::clone(caller_reference.program()),
            caller.code.key.clone(),
        )
        .map_err(|cause| Fault::new(cause.to_string()))?;
        let callee_reference = jai_jir::CertifiedDataReference::new(
            Arc::clone(callee_reference.program()),
            callee.code.key.clone(),
        )
        .map_err(|cause| Fault::new(cause.to_string()))?;
        let Some(instruction) = caller
            .pc
            .checked_sub(1)
            .and_then(|pc| caller.code.sources.get(pc as usize))
            .and_then(|site| site.instruction())
        else {
            return Ok(());
        };
        let Some(call) =
            crate::ExecutedTypeCall::from_executed(caller_reference, instruction, callee_reference)
        else {
            return Ok(());
        };
        callers.push(call);
    }
    let Some(origin) = crate::ExecutedTypeValueOrigin::from_emission(
        source,
        nominal.described_type(),
        callers,
        Arc::clone(run),
    ) else {
        return Ok(());
    };
    let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Type(reference)) =
        super::memory::interpreted_reference(value, 0..8)
            .map_err(|cause| Fault::new(cause.to_string()))?
    else {
        unreachable!("a retained Type has a complete Type interpretation");
    };
    // Rebind this result slot, not other slots sharing the original selector.
    let mut reference = reference.clone();
    std::sync::Arc::make_mut(&mut reference)
        .value
        .retain_execution_origin(origin);
    let address = reference.storage.address().to_le_bytes();
    drop(
        value
            .write_reference(0..8, &address, ReferenceInterpretation::Type(reference))
            .map_err(|refused| Fault::new(refused.error.to_string()))?,
    );
    Ok(())
}

impl Machine {
    pub(super) fn require_type_reflection(
        &mut self,
        product: &Arc<ExecutableInputProduct>,
        source: jai_semantic_model::TypeInfoSource,
    ) -> Result<(), Fault> {
        let (root, value) = {
            let metadata = self.metadata();
            match metadata
                .type_infos
                .get(&(source.ty.owner(), source.ty.type_id(), source.target))
            {
                Some(TypePlacement::Ready(_)) => return Ok(()),
                Some(TypePlacement::Reserved { root, value }) => {
                    (root.storage.clone(), value.as_ref().clone())
                },
                None => {
                    return Err(Fault::new(
                        "reflection request lost its original Type reservation",
                    ));
                },
            }
        };
        if let Some(fault) = root
            .type_value_authority(self.memory.domain())
            .as_ref()
            .and_then(memory::TypeValueAuthority::failure)
        {
            return Err(fault.clone());
        }
        if let Some(client) = self.execution_client(product)? {
            let reply = client.query(execution_services::ExecutionQuery::TypeReflection { value });
            let reply = match reply {
                Ok(reply) => reply,
                Err(fault) => {
                    if matches!(
                        fault.kind,
                        FaultKind::ReflectionFailure(_)
                            | FaultKind::Terminated(
                                ExecutionTermination::CallbackFailed
                                    | ExecutionTermination::WorkerShutdown
                                    | ExecutionTermination::Cancelled
                                    | ExecutionTermination::OutcomeUnknown
                            )
                    ) {
                        self.memory
                            .fail_type_reservation(&root, source, fault.clone())?;
                    }
                    return Err(fault);
                },
            };
            match reply.value {
                execution_services::ExecutionQueryValue::Placement(_) => Ok(()),
                _ => Err(Fault::new(
                    "Type reflection returned a different reply kind",
                )),
            }
        } else {
            self.type_info_placement(&product.image(), product.as_ref(), source.ty.type_id())?;
            Ok(())
        }
    }

    /// Type value bytes name their one real descriptor root before
    /// its contents become readable. No reflection graph is created here.
    pub(super) fn reserve_type_value(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        checked: Option<(jai_semantic_model::TypeInfoSource, crate::CheckedTypeLeaf)>,
    ) -> Result<jai_memory::Representation<ReferenceInterpretation>, Fault> {
        let semantic = image.semantic.ok_or_else(|| {
            Fault::new("Type reservation requires its original immutable semantic inputs")
        })?;
        if !image.certifies_type(ty) {
            return Err(Fault::new(
                "Type reservation is outside its admitted inputs",
            ));
        }
        let value = crate::RetainedTypeValue::select(semantic.source_stores(), ty, image.target)
            .map_err(|error| Fault::new(format!("cannot retain Type meaning: {error:?}")))?;
        if let Some((source, leaf)) = &checked
            && (source.ty != value.reference()
                || &source.target != image.target
                || leaf.store_owner != source.ty.owner())
        {
            return Err(Fault::new(
                "checked Type leaf has another owner, denotation or target",
            ));
        }
        let key = (value.reference().owner(), ty, *image.target);
        let world = Arc::clone(&self.world);
        let storage = {
            let mut metadata = world.metadata();
            if let Some(placement) = metadata.type_infos.get(&key) {
                placement.root().storage.clone()
            } else {
                let record = image
                    .types
                    .get(ty)
                    .ok_or_else(|| Fault::new("Type reservation lost its type record"))?;
                let kind = jai_semantic_model::TypeInfoKind::for_type_record(record, |id| {
                    semantic
                        .source_stores()
                        .records()
                        .aggregate_identity(id)
                        .map(|(key, _)| key.kind)
                })
                .ok_or_else(|| Fault::new("Type has no selected descriptor family"))?;
                let descriptor = semantic
                    .demand_manifest()
                    .descriptor_layout(kind.record_name())
                    .or_else(|| {
                        kind.declared_record_type(
                            |kind, name| image.aggregates.find_canonical(kind, name),
                            |ty| image.types.find(ty),
                        )
                    })
                    .ok_or_else(|| {
                        Fault::new(format!(
                            "Type reservation requires Preload's canonical {} layout",
                            kind.record_name()
                        ))
                    })?;
                let (size, alignment) = self.layout_extent(image, descriptor)?;
                let (base, mut prepared) =
                    self.memory
                        .domain()
                        .prepare_image_allocations(size, alignment, &[(0, size)])?;
                let storage = prepared.reference(0).clone();
                prepared.describe(
                    &storage,
                    alignment,
                    jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                    None,
                )?;
                prepared.bind_type_value(
                    &storage,
                    memory::TypeValueAuthority::Nominal(value.clone()),
                )?;
                let bytes = jai_memory::Representation::uninitialized(size as usize)
                    .map_err(|error| Fault::new(error.to_string()))?;
                prepared.commit(base, &bytes)?;
                metadata.type_infos.insert(key, TypePlacement::Reserved {
                    root: PlacedImageValue {
                        storage: storage.clone(),
                        reflection: None,
                        image_allocation: true,
                    },
                    value: Box::new(value.clone()),
                });
                storage
            }
        };
        self.memory.retain_type_meaning(&storage, &value)?;
        // The descriptor retains nominal meaning only. Bind provenance solely to
        // the newly placed reference, after the shared reservation is complete.
        let mut value = value;
        value.checked_leaf = checked.map(|(_, leaf)| Arc::new(leaf));
        let custody = self.memory.retain_type_root(&storage)?;
        let pointer_size = usize::try_from(image.target.pointer_size())
            .map_err(|_| Fault::new("Type pointer width is not addressable"))?;
        let address = storage.address().to_le_bytes();
        let address = address
            .get(..pointer_size)
            .ok_or_else(|| Fault::new("Type pointer width exceeds the execution address width"))?;
        let mut result = jai_memory::Representation::uninitialized(pointer_size)
            .map_err(|error| Fault::new(error.to_string()))?;
        drop(
            result
                .write_reference(
                    0..pointer_size,
                    address,
                    ReferenceInterpretation::Type(std::sync::Arc::new(OwnedTypeReference {
                        storage,
                        value,
                        _custody: custody,
                    })),
                )
                .map_err(|refused| Fault::new(refused.error.to_string()))?,
        );
        Ok(result)
    }
}

impl Fault {
    pub(super) fn reflection_required(value: &crate::RetainedTypeValue) -> Self {
        let mut fault = Self::new("the selected Type requires its original reflection product");
        fault.kind =
            super::exec::FaultKind::ReflectionRequired(jai_semantic_model::TypeInfoSource {
                ty: value.reference(),
                target: *value.target(),
            });
        fault
    }
}
