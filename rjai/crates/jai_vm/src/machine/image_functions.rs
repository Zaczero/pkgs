use std::collections::BTreeSet;

use jai_semantic_model::{DataImage, DataImageRelocationTarget, ExecutableCallingConvention};

use super::callback::{PreparedNativeCallback, ProcedureValue};
use super::*;

#[derive(Clone)]
pub(super) enum ResolvedImageFunction {
    Foreign(ForeignProcedureReference),
    Procedure {
        product: Arc<ExecutableInputProduct>,
        symbol: String,
        signature: Option<TypeId>,
    },
    Unavailable(String),
}

impl ResolvedImageFunction {
    pub(super) fn native_product(&self) -> Option<&Arc<ExecutableInputProduct>> {
        let Self::Procedure { product, .. } = self else {
            return None;
        };
        let body = product.function()?;
        let signature = body.signatures.get(&body.signature)?;
        (signature.calling_convention == ExecutableCallingConvention::C && !signature.has_context())
            .then_some(product)
    }
}

pub(super) struct PreparedImageFunctions {
    functions: BTreeMap<u64, PreparedImageFunction>,
}

enum PreparedImageFunction {
    Foreign(ForeignProcedureReference),
    Procedure {
        product: Arc<ExecutableInputProduct>,
        symbol: String,
        signature: Option<TypeId>,
        native: Option<Rc<PreparedNativeCallback>>,
    },
    Unavailable(String),
}

pub(super) struct ImageFunctionPublication {
    native: Vec<Rc<PreparedNativeCallback>>,
    issued: Vec<(u64, ReferenceInterpretation)>,
}

impl ImageFunctionPublication {
    pub(super) fn publish(self, machine: &Machine) {
        for native in self.native {
            native.publish();
        }
        for (address, interpretation) in self.issued {
            machine
                .memory
                .register_issued_reference(address, interpretation);
        }
    }
}

pub(super) struct StagedImageFunctions<'registry> {
    registry: &'registry mut registry::Procedures,
    functions: Vec<Procedure>,
    inputs: HashMap<RegisteredProcedureKey, u32>,
    values: HashMap<u32, ProcedureValue>,
    canonical: HashMap<ProcedureRegistrationKey, u32>,
    names: HashMap<u32, String>,
    bindings: BTreeMap<u64, (u64, ReferenceInterpretation)>,
    publication: ImageFunctionPublication,
}

impl PreparedImageFunctions {
    pub(super) fn stage<'registry>(
        &self,
        registry: &'registry mut registry::Procedures,
        sites: &BTreeSet<u64>,
        code_base: u64,
    ) -> Result<StagedImageFunctions<'registry>, Fault> {
        let mut staged = StagedImageFunctions {
            registry,
            functions: Vec::new(),
            inputs: HashMap::default(),
            values: HashMap::default(),
            canonical: HashMap::default(),
            names: HashMap::default(),
            bindings: BTreeMap::new(),
            publication: ImageFunctionPublication {
                native: Vec::new(),
                issued: Vec::new(),
            },
        };
        for site in sites {
            let function = self.functions.get(site).ok_or_else(|| {
                Fault::new("an admitted function site has no original capability")
            })?;
            let binding = match function {
                PreparedImageFunction::Foreign(reference) => {
                    let address = reference.symbol.address().as_u64();
                    let interpretation =
                        ReferenceInterpretation::ForeignProcedure(reference.clone());
                    staged
                        .publication
                        .issued
                        .push((address, interpretation.clone()));
                    (address, interpretation)
                },
                PreparedImageFunction::Unavailable(message) => {
                    let id = (staged.registry.functions.len() + staged.functions.len()) as u32;
                    staged
                        .functions
                        .push(Procedure::Unavailable(message.clone()));
                    (
                        code_base + 16 * u64::from(id),
                        ReferenceInterpretation::UnavailableProcedure(message.clone()),
                    )
                },
                PreparedImageFunction::Procedure {
                    product,
                    symbol,
                    signature,
                    native,
                } => {
                    let key = RegisteredProcedureKey::of(product);
                    let id = staged
                        .registry
                        .input_ids
                        .get(&key)
                        .or_else(|| staged.inputs.get(&key))
                        .copied()
                        .unwrap_or_else(|| {
                            let id =
                                (staged.registry.functions.len() + staged.functions.len()) as u32;
                            staged.functions.push(Procedure::Undecoded {
                                key: product.body().clone(),
                                product: Arc::clone(product),
                            });
                            staged.inputs.insert(key, id);
                            id
                        });
                    let existing_value = staged
                        .registry
                        .callbacks
                        .value(id)
                        .or_else(|| staged.values.get(&id).copied());
                    let value = existing_value.unwrap_or_else(|| {
                        let value = match native {
                            Some(native) => {
                                native.bind_function(id);
                                staged.publication.native.push(Rc::clone(native));
                                native.value()
                            },
                            None => {
                                let canonical = product
                                    .body()
                                    .callable_identity()
                                    .map(|callable| {
                                        let key = ProcedureRegistrationKey::Value {
                                            domain: jai_semantic_model::ValueKeyDomain {
                                                universe: product.body().universe,
                                                target: *product.image().target,
                                            },
                                            callable,
                                        };
                                        staged
                                            .registry
                                            .value_ids
                                            .get(&key)
                                            .or_else(|| staged.canonical.get(&key))
                                            .copied()
                                            .unwrap_or_else(|| {
                                                staged.canonical.insert(key, id);
                                                id
                                            })
                                    })
                                    .unwrap_or(id);
                                ProcedureValue::CodeCell(code_base + 16 * u64::from(canonical))
                            },
                        };
                        staged.values.insert(id, value);
                        value
                    });
                    let native_identity = match value {
                        ProcedureValue::Native { identity, .. } => Some(identity),
                        ProcedureValue::CodeCell(_) => None,
                    };
                    let reference =
                        ExactProcedureRef::new(Arc::clone(product), native_identity, *signature)?;
                    if existing_value.is_none() {
                        staged.publication.issued.push((
                            value.address(),
                            ReferenceInterpretation::Procedure(
                                reference.clone().with_source_signature(None),
                            ),
                        ));
                    }
                    let interpretation = ReferenceInterpretation::Procedure(reference);
                    staged.names.entry(id).or_insert_with(|| symbol.clone());
                    (value.address(), interpretation)
                },
            };
            staged.bindings.insert(*site, binding);
        }
        staged
            .registry
            .functions
            .try_reserve(staged.functions.len())
            .map_err(|error| Fault::new(format!("cannot prepare image procedures: {error}")))?;
        staged
            .registry
            .input_ids
            .try_reserve(staged.inputs.len())
            .and_then(|()| {
                staged
                    .registry
                    .value_ids
                    .try_reserve(staged.canonical.len())
            })
            .and_then(|()| staged.registry.names.try_reserve(staged.names.len()))
            .map_err(|error| {
                Fault::new(format!(
                    "cannot prepare image procedure identities: {error}"
                ))
            })?;
        staged
            .registry
            .callbacks
            .prepare_values(staged.values.len())?;
        Ok(staged)
    }
}

impl StagedImageFunctions<'_> {
    pub(super) fn binding(&self, offset: u64) -> Option<&(u64, ReferenceInterpretation)> {
        self.bindings.get(&offset)
    }

    pub(super) fn commit(self) -> ImageFunctionPublication {
        self.registry.functions.extend(self.functions);
        self.registry.input_ids.extend(self.inputs);
        self.registry.value_ids.extend(self.canonical);
        for (id, name) in self.names {
            self.registry.names.entry(id).or_insert(name);
        }
        for (id, value) in self.values {
            self.registry.callbacks.publish_value(id, value);
        }
        self.publication
    }
}

pub(super) fn new_function_sites(
    index: &jai_semantic_model::DataImageIndex<'_>,
    existing: impl Fn(&str) -> bool,
) -> Result<BTreeSet<u64>, Fault> {
    let mut sites = BTreeSet::new();
    for relocation in &index.image().relocations {
        if !matches!(relocation.target, DataImageRelocationTarget::Function(_)) {
            continue;
        }
        let allocation = index
            .allocation_containing(relocation.offset, 8)
            .ok_or_else(|| Fault::new("a function relocation has no owning image allocation"))?;
        if !existing(&allocation.symbol) {
            sites.insert(relocation.offset);
        }
    }
    Ok(sites)
}

impl Machine {
    pub(super) fn resolve_image_foreign(
        &mut self,
        sites: &BTreeSet<u64>,
        image: &Image<'_>,
        providers: &[jai_jir::SelectedForeignUse],
        budget: Option<&crate::VmExecutionBudget>,
        output: Option<LoaderOutput>,
        functions: &mut BTreeMap<u64, ResolvedImageFunction>,
    ) -> Result<Option<Outcome>, Fault> {
        let mut selected = Vec::new();
        for binding in providers {
            let offset = match *binding.site() {
                jai_jir::ForeignUseSite::Global { offset }
                | jai_jir::ForeignUseSite::Descriptor { offset } => offset,
                _ => return Err(Fault::new("foreign initializer has no data site")),
            };
            if sites.contains(&offset) {
                let provider = binding.request().provider();
                let signature = Arc::new(reference::ForeignSignature::new(
                    image,
                    provider.signature(),
                )?);
                selected.push((offset, provider, signature));
            }
        }
        // A pure workspace query may reuse an initialized callback, but
        // must never load a library or execute a constructor to install one.
        let Some((_, provider, _)) = selected.first() else {
            return Ok(None);
        };
        let output = output.ok_or_else(|| {
            Fault::new(format!(
                "cannot initialize foreign procedure `{}` during a read-only query; initialize the containing data in #run before querying it",
                provider.symbol()
            ))
        })?;
        // No activation or image transaction exists yet. Do not retain a
        // metadata lock while a constructor or resolver can reenter Jai.
        let fp = jai_ffi::NativeEnvironment::ordinary();
        let fallback;
        let budget = match budget {
            Some(budget) => budget,
            None => {
                fallback = self.execution_policy().budget();
                &fallback
            },
        };
        for (offset, provider, signature) in selected {
            let target = decode::ForeignTarget {
                library: provider.library().host_request(),
                library_declaration: None,
                symbol: provider.symbol().to_string(),
            };
            let symbol = loop {
                budget.poll().map_err(Fault::execution_budget)?;
                let operation = match self.prepare_foreign_symbol(&target, &[])? {
                    foreign::ForeignSymbolPreparation::Ready(symbol) => break symbol,
                    foreign::ForeignSymbolPreparation::Native(operation) => operation,
                };
                let mut callback_instructions = 0;
                let completion = self.invoke_native_operation(
                    operation,
                    &mut callback_instructions,
                    Some(budget),
                    jai_engine::RuntimeCheckMode::NONFATAL,
                    Some(&fp),
                );
                self.record_instructions(self.instructions().saturating_add(callback_instructions));
                let completion = completion?;
                let result = self.complete_native_value(completion.value);
                let status = match completion.trap {
                    Some(callback::Trap::Fault(fault)) => Err(fault),
                    Some(callback::Trap::Exit(code)) => Ok(Some(code)),
                    Some(callback::Trap::Panic(payload)) => std::panic::resume_unwind(payload),
                    None => result.map(|_| None),
                };
                for deferred in completion.deferred {
                    let jai_comptime_protocol::HostEffectRequest::Output { bytes, error } =
                        deferred.request
                    else {
                        return Err(Fault::new("unexpected non-output loader callback effect"));
                    };
                    output(&bytes, error)?;
                }
                if let Some(code) = status? {
                    return Ok(Some(Outcome::Exited {
                        code,
                        activation: ActivationIdentity::fresh(),
                        operation: 1,
                    }));
                }
            };
            let Some(slot @ ResolvedImageFunction::Unavailable(_)) = functions.get_mut(&offset)
            else {
                return Err(Fault::new("conflicting image function bindings"));
            };
            *slot = ResolvedImageFunction::Foreign(ForeignProcedureReference {
                signature,
                provider: Arc::clone(provider),
                symbol,
            });
        }
        Ok(None)
    }

    pub(super) fn resolve_image_functions(
        image: &DataImage,
        mut resolve: impl FnMut(
            &jai_semantic_model::ExecutableCallableIdentity,
        ) -> Option<Arc<ExecutableInputProduct>>,
    ) -> Result<BTreeMap<u64, ResolvedImageFunction>, Fault> {
        let mut functions = BTreeMap::new();
        for relocation in &image.relocations {
            let DataImageRelocationTarget::Function(symbol) = &relocation.target else {
                continue;
            };
            if relocation.addend != 0 {
                return Err(Fault::new(
                    "a function relocation cannot have a byte displacement",
                ));
            }
            if relocation
                .offset
                .checked_add(8)
                .is_none_or(|end| end > image.bytes.len() as u64)
                || functions.contains_key(&relocation.offset)
            {
                return Err(Fault::new(
                    "a function relocation has an invalid image site",
                ));
            }
            let function = match relocation.callable.as_ref().and_then(&mut resolve) {
                Some(product) => {
                    if product.body().callable_identity().as_ref() != relocation.callable.as_ref() {
                        return Err(Fault::new(
                            "a function relocation does not retain its selected callable",
                        ));
                    }
                    product.certified_reference()?;
                    ResolvedImageFunction::Procedure {
                        product,
                        symbol: symbol.clone(),
                        signature: relocation.callable_signature,
                    }
                },
                None => ResolvedImageFunction::Unavailable(format!(
                    "the original executable has no admitted body for data procedure `{symbol}`"
                )),
            };
            functions.insert(relocation.offset, function);
        }
        Ok(functions)
    }

    pub(super) fn prepare_image_functions(
        &self,
        functions: &BTreeMap<u64, ResolvedImageFunction>,
        sites: &BTreeSet<u64>,
    ) -> Result<PreparedImageFunctions, Fault> {
        let mut native_entries = HashMap::default();
        let mut prepared = BTreeMap::new();
        for site in sites {
            let function = match &functions[site] {
                ResolvedImageFunction::Foreign(reference) => {
                    PreparedImageFunction::Foreign(reference.clone())
                },
                ResolvedImageFunction::Unavailable(message) => {
                    PreparedImageFunction::Unavailable(message.clone())
                },
                ResolvedImageFunction::Procedure {
                    product,
                    symbol,
                    signature,
                } => {
                    let body = product
                        .function()
                        .ok_or_else(|| Fault::new("an image callable has no original body"))?;
                    let abi = body
                        .signatures
                        .get(&body.signature)
                        .ok_or_else(|| Fault::new("an image callable has no original signature"))?;
                    let native = if abi.calling_convention == ExecutableCallingConvention::C
                        && !abi.has_context()
                        && !self.has_procedure_value(product)
                    {
                        let key = (
                            ExecutionInputKey::of(product.as_ref()),
                            product.body().clone(),
                        );
                        if let Some(entry) = native_entries.get(&key) {
                            Some(Rc::clone(entry))
                        } else {
                            let entry = Rc::new(self.prepare_native_callback(
                                Arc::clone(product),
                                symbol.clone(),
                                None,
                            )?);
                            native_entries.insert(key, Rc::clone(&entry));
                            Some(entry)
                        }
                    } else {
                        None
                    };
                    PreparedImageFunction::Procedure {
                        product: Arc::clone(product),
                        symbol: symbol.clone(),
                        signature: *signature,
                        native,
                    }
                },
            };
            prepared.insert(*site, function);
        }
        Ok(PreparedImageFunctions {
            functions: prepared,
        })
    }

    pub(super) fn has_procedure_value(&self, product: &ExecutableInputProduct) -> bool {
        let procedures = self.procedures();
        procedures
            .input_ids
            .get(&RegisteredProcedureKey::of(product))
            .and_then(|function| procedures.callbacks.value(*function))
            .is_some()
    }
}
