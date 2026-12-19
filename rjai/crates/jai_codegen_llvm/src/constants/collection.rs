use jai_abi::AbiPlan;

use super::*;

/// Walk a constant tree and collect every `ConstantValue::String` payload that
/// will be referenced as `@__jai_string_<id>` when materialising aggregates.
pub(crate) fn collect_string_constants(
    constants: &ConstantInterner,
    id: jai_semantic_model::ConstId,
    out: &mut BTreeMap<jai_semantic_model::ConstId, Vec<u8>>,
) {
    match constants.get(id) {
        Some(ConstantValue::String(value)) => {
            out.entry(id).or_insert_with(|| value.clone());
        },
        Some(value) => {
            for child in value.child_constants() {
                collect_string_constants(constants, child, out);
            }
        },
        None => {},
    }
}

/// Find every erased constant and its static payload. Payloads are emitted as
/// private globals because an Any stores an address to the value, not the value
/// inline in its two-pointer descriptor.
pub(crate) fn collect_any_constants(
    constants: &ConstantInterner,
    id: jai_semantic_model::ConstId,
    out: &mut BTreeMap<jai_semantic_model::ConstId, (TypeId, jai_semantic_model::ConstId)>,
) {
    if let Some(value) = constants.get(id) {
        if let ConstantValue::Any { witness, payload } = value {
            out.entry(id).or_insert((*witness, *payload));
        }
        for child in value.child_constants() {
            collect_any_constants(constants, child, out);
        }
    }
}

/// Find aggregate payloads that must back native `ArrayDescriptor` constants.
/// Walking the whole constant tree covers descriptors nested in aggregates as
/// well as the direct values produced by a compile-time array return.
pub(crate) fn collect_array_descriptor_data(
    constants: &ConstantInterner,
    id: jai_semantic_model::ConstId,
    out: &mut BTreeMap<jai_semantic_model::ConstId, (String, String)>,
) {
    let Some(value) = constants.get(id) else {
        return;
    };
    if let ConstantValue::ArrayDescriptor {
        data,
        count,
        capacity,
        ..
    } = value
    {
        if !matches!(
            constants.get(*data),
            Some(ConstantValue::Aggregate { .. } | ConstantValue::ArrayStorage { .. })
        ) {
            for child in value.child_constants() {
                collect_array_descriptor_data(constants, child, out);
            }
            return;
        }
        let requested_count = count.to_string();
        let requested_capacity = capacity.as_ref().unwrap_or(count).to_string();
        out.entry(*data)
            .and_modify(|(existing_count, existing_capacity)| {
                if requested_length_is_larger(&requested_count, existing_count) {
                    *existing_count = requested_count.clone();
                }
                if requested_length_is_larger(&requested_capacity, existing_capacity) {
                    *existing_capacity = requested_capacity.clone();
                }
            })
            .or_insert((requested_count, requested_capacity));
    }
    for child in value.child_constants() {
        collect_array_descriptor_data(constants, child, out);
    }
}

pub(super) fn requested_length_is_larger(requested: &str, existing: &str) -> bool {
    match (existing.parse::<usize>(), requested.parse::<usize>()) {
        (Ok(existing), Ok(requested)) => requested > existing,
        (Err(_), Ok(_)) => false,
        (Ok(_), Err(_)) => true,
        (Err(_), Err(_)) => false,
    }
}

/// Each backend consumes the same set of callable symbols from physical
/// constant payloads. An address-only declaration has no admitted ABI type.
pub(crate) type ConstantCallableDeclarations<'a> =
    BTreeMap<&'a str, Option<(jai_semantic_model::ExecutableSignature, AbiPlan)>>;

impl LlvmModuleEmitter<'_> {
    pub(crate) fn constant_callable_declarations<'s>(
        &'s self,
        bodies: impl IntoIterator<Item = &'s Function>,
        program: Option<&jai_jir::CertifiedJirProgram>,
    ) -> Result<ConstantCallableDeclarations<'s>, CodegenError> {
        let mut declarations = ConstantCallableDeclarations::new();
        for (discovery, callable, signature_type) in
            jai_jir::native_callable_constants(bodies, self.constants)
        {
            let symbol = self.callable_constant_symbol(callable, discovery)?;
            let entry = declarations.entry(symbol).or_insert(None);
            if entry.is_some() {
                continue;
            }
            if let Some(program) = program {
                let key = jai_jir::ExecutableBodyKey::from_callable_identity(
                    callable,
                    program.image().universe_id(),
                    jai_jir::ExecutableStage::Runtime,
                );
                if let Some(body) = program.graph().function(&key) {
                    let signature = &body.signatures[&body.signature];
                    let plan = program.abi_plan(&key).ok_or_else(|| {
                        CodegenError::InvalidFunction(format!(
                            "callable constant `{symbol}` has no sealed ABI plan"
                        ))
                    })?;
                    *entry = Some((signature.clone(), plan.clone()));
                    continue;
                }
                if let Some(address) = program
                    .native_inputs()
                    .and_then(|inputs| inputs.external_callable(callable))
                {
                    let plan = self.abi_plan(&address.signature, &[])?;
                    *entry = Some((address.signature.clone(), plan));
                    continue;
                }
            }
            if let Some(ty) = signature_type
                && let Some(
                    procedure @ Type::Procedure {
                        returns,
                        calling_convention,
                        context: false,
                        ..
                    },
                ) = self.types.get(self.types.strip_distinct(ty))
            {
                use jai_semantic_model::{
                    CallingConvention, ExecutableCallingConvention, ExecutableSignature,
                };
                let calling_convention = match calling_convention {
                    CallingConvention::Jai => ExecutableCallingConvention::Jai,
                    CallingConvention::C => ExecutableCallingConvention::C,
                };
                let (variadic, parameters) = procedure
                    .runtime_parameters(|ty| self.types.find(ty))
                    .ok_or_else(|| {
                        CodegenError::InvalidFunction(format!(
                            "invalid callable constant `{symbol}`"
                        ))
                    })?;
                let signature = ExecutableSignature {
                    parameters: parameters
                        .map(|slot| slot.resolve(|ty| self.types.find(ty)))
                        .collect::<Option<_>>()
                        .ok_or_else(|| {
                            CodegenError::InvalidFunction(format!(
                                "missing pack descriptor for `{symbol}`"
                            ))
                        })?,
                    returns: returns.clone(),
                    calling_convention,
                    context_type: None,
                    variadic,
                    compile_time_only: false,
                };
                if self.aggregates.is_some() {
                    let plan = self.abi_plan(&signature, &[])?;
                    *entry = Some((signature, plan));
                }
            }
        }
        Ok(declarations)
    }
}
