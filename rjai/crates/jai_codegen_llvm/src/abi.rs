//! The shared ABI plan determines the physical operand order and carriers.

use jai_abi::{
    AbiOperandRole as Role, IndirectPurpose, ParameterTransport, ReturnTransport, ValueKind,
    VariadicTransport,
};
use jai_llvm::{
    Attribute, AttributeIndex, DllStorageClass, FunctionType, Type as LlType, Visibility,
};
use jai_semantic_model::ExecutableSignature;

use super::*;
use crate::abi_plan::{
    AbiCarrierGrouping, AbiParameterCarrier, LoweredAbiParameter, MemoryParameterPassing,
};

/// Only ordinary JIR definitions implement our parameter ownership protocol.
/// Raw bytes have the same physical ABI, but an opaque implementation.
#[derive(Clone, Copy)]
pub(super) enum Definition {
    Jir(jai_base::Inlining),
    Naked,
}

pub(super) enum Site {
    Definition(Definition),
    Declaration,
    Call,
}

fn extension_attribute<'ctx>(extension: jai_abi::Extension) -> Option<Attribute<'ctx>> {
    match extension {
        jai_abi::Extension::Sign => Some(Attribute::SignExt),
        jai_abi::Extension::Zero => Some(Attribute::ZeroExt),
        jai_abi::Extension::None => None,
    }
}

fn scalar_pair_type<'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    plan: &jai_abi::CanonicalAbiPlan,
) -> Result<LlType<'ctx>, CodegenError> {
    let mut payloads = plan.result_payloads();
    let (Some((_, a)), Some((_, b))) = (payloads.next(), payloads.next()) else {
        return Err(invalid("expected two scalar results"));
    };
    Ok(types
        .context
        .struct_type(&[types.ty(a.ty())?, types.ty(b.ty())?], false)?)
}

pub(super) struct LoweredSignature<'ctx> {
    pub(super) ty: FunctionType<'ctx>,
    pub(super) parameters: Vec<LlType<'ctx>>,
    attributes: Vec<(AttributeIndex, Attribute<'ctx>)>,
}

impl<'ctx> LoweredSignature<'ctx> {
    pub(super) fn lower(
        types: &TypeCache<'_, '_, 'ctx>,
        signature: &ExecutableSignature,
        plan: &AbiPlan,
        site: Site,
    ) -> Result<Self, CodegenError> {
        let canonical = plan.canonical();
        let mut attributes = Vec::new();
        let result = match canonical.return_transport() {
            ReturnTransport::Void
            | ReturnTransport::Indirect(_)
            | ReturnTransport::JaiOutputSlots(_) => types.context.void_type()?,
            ReturnTransport::JaiScalarPair(_) => scalar_pair_type(types, canonical)?,
            ReturnTransport::Direct(direct) => {
                let Some((_, value)) = canonical.result_payloads().next() else {
                    return Err(invalid("direct ABI return needs one value"));
                };
                if direct.is_win64_i128_result() {
                    // LLVM's scalar i128 return convention is not Clang's
                    // Win64 C extension. A vector selects XMM0 in both directions.
                    types.context.vector_type(types.int(64)?, 2)?
                } else if matches!(value.kind(), ValueKind::Scalar(_)) {
                    if let [piece] = direct.pieces()
                        && let Some(attr) = extension_attribute(piece.extension())
                    {
                        attributes.push((AttributeIndex::Return, attr));
                    }
                    types.ty(value.ty())?
                } else {
                    let carriers = types.emitter.lower_direct_abi_carriers(direct)?;
                    let carriers = carriers
                        .iter()
                        .map(|carrier| carrier_type(types, carrier))
                        .collect::<Result<Vec<_>, _>>()?;
                    if let [one] = carriers.as_slice() {
                        *one
                    } else {
                        types.context.struct_type(&carriers, false)?
                    }
                }
            },
        };
        let pointer = types.ptr()?;
        let mut operands = Vec::<(LlType<'ctx>, Vec<Attribute<'ctx>>, bool)>::new();
        let definition = matches!(site, Site::Definition(Definition::Jir(_)));
        for role in canonical.operands() {
            match role {
                Role::HiddenSret => {
                    let ReturnTransport::Indirect(transport) = canonical.return_transport() else {
                        return Err(invalid("missing ABI sret transport"));
                    };
                    let ty = transport.result();
                    let mut attrs = vec![
                        Attribute::SRet(types.ty(ty)?),
                        Attribute::Align(align(transport.attribute_alignment().get())?),
                    ];
                    let size = types.emitter.layout_size(ty)?;
                    if size > 0 && (definition || matches!(site, Site::Call)) {
                        attrs.extend([Attribute::NoUndef, Attribute::Dereferenceable(size)]);
                        if definition {
                            attrs.extend([Attribute::WriteOnly, Attribute::CapturesNone]);
                        }
                    }
                    operands.push((pointer, attrs, true));
                },
                Role::Context => {
                    let ty = signature
                        .context_type
                        .ok_or_else(|| invalid("missing ABI Context type"))?;
                    let mut attrs = Vec::new();
                    if definition
                        && let Some(Type::Pointer { pointee, .. }) = types.emitter.types.get(ty)
                    {
                        let (size, alignment) = types.emitter.size_and_alignment(*pointee)?;
                        if size > 0 {
                            attrs.extend([
                                Attribute::NoUndef,
                                Attribute::Align(align(alignment)?),
                                Attribute::Dereferenceable(size),
                            ]);
                        }
                    }
                    operands.push((types.ty(ty)?, attrs, true));
                },
                Role::Parameter(index) => {
                    if index >= signature.parameters.len() && !matches!(site, Site::Call) {
                        continue;
                    }
                    let param = canonical
                        .parameters()
                        .get(index)
                        .ok_or_else(|| invalid("missing ABI parameter"))?;
                    match types.emitter.lower_abi_parameter(param)? {
                        LoweredAbiParameter::Ignore => {},
                        LoweredAbiParameter::BoolByte => operands.push((
                            types.int(8)?,
                            Vec::new(),
                            index < signature.parameters.len(),
                        )),
                        LoweredAbiParameter::Direct(carriers) => {
                            for carrier in &carriers {
                                let attrs = match carrier {
                                    AbiParameterCarrier::Scalar(piece) => {
                                        extension_attribute(piece.extension()).into_iter().collect()
                                    },
                                    AbiParameterCarrier::Grouped {
                                        grouping:
                                            AbiCarrierGrouping::Array {
                                                alignstack: Some(alignment),
                                                ..
                                            },
                                        ..
                                    } => vec![Attribute::AlignStack(align(alignment.get())?)],
                                    _ => Vec::new(),
                                };
                                operands.push((
                                    carrier_type(types, carrier)?,
                                    attrs,
                                    index < signature.parameters.len(),
                                ));
                            }
                        },
                        LoweredAbiParameter::Memory {
                            passing,
                            copy_alignment,
                            ..
                        } => {
                            let align = Attribute::Align(align(copy_alignment)?);
                            let mut attrs = Vec::new();
                            if passing == MemoryParameterPassing::ByVal {
                                attrs.extend([
                                    Attribute::ByVal(types.ty(param.value().ty())?),
                                    align,
                                ]);
                            } else if definition
                                && param.value().layout().size() > 0
                                && matches!(param.transport(), ParameterTransport::Indirect(p) if p.purpose() == IndirectPurpose::Snapshot)
                            {
                                attrs.extend([
                                    Attribute::NoAlias,
                                    Attribute::NoUndef,
                                    align,
                                    Attribute::Dereferenceable(param.value().layout().size()),
                                ]);
                            }
                            operands.push((pointer, attrs, index < signature.parameters.len()));
                        },
                    }
                },
                Role::Result(index) => {
                    let mut attrs = Vec::new();
                    if definition {
                        let ty = signature.returns[index];
                        let (size, alignment) = types.emitter.size_and_alignment(ty)?;
                        if size > 0 {
                            attrs.extend([
                                Attribute::NoAlias,
                                Attribute::NoUndef,
                                Attribute::WriteOnly,
                                Attribute::CapturesNone,
                                Attribute::Align(align(alignment)?),
                                Attribute::Dereferenceable(size),
                            ]);
                        }
                    }
                    operands.push((pointer, attrs, true));
                },
                Role::VariadicBuffer => operands.push((pointer, Vec::new(), true)),
            }
        }
        let mut parameters = Vec::new();
        for (index, (ty, attrs, fixed)) in operands.into_iter().enumerate() {
            if fixed {
                parameters.push(ty);
            }
            attributes.extend(
                attrs
                    .into_iter()
                    .map(|attr| (AttributeIndex::Parameter(index as u32), attr)),
            );
        }
        let variadic = matches!(canonical.variadic(), VariadicTransport::NativeTail(_));
        let ty = types.context.function_type(result, &parameters, variadic)?;
        Ok(Self {
            ty,
            parameters,
            attributes,
        })
    }

    /// Hook admission guarantees direct scalar arguments and no return or
    /// hidden operands. Only the C extension contract varies by target.
    pub(super) fn check_hook(
        types: &TypeCache<'_, '_, 'ctx>,
        hook: CheckHook,
        convention: jai_semantic_model::CallingConvention,
        parameters: Vec<LlType<'ctx>>,
    ) -> Result<Self, CodegenError> {
        let mut attributes = Vec::new();
        if convention == jai_semantic_model::CallingConvention::C {
            let abi = types.emitter.target.semantic().abi();
            for (index, &primitive) in hook.integer_parameters().iter().enumerate() {
                if let Some((_, extension)) =
                    jai_abi::extended_c_integer(abi, &Type::Primitive(primitive))
                    && let Some(attr) = extension_attribute(extension)
                {
                    attributes.push((AttributeIndex::Parameter(index as u32), attr));
                }
            }
        }
        let ty = types
            .context
            .function_type(types.context.void_type()?, &parameters, false)?;
        Ok(Self {
            ty,
            parameters,
            attributes,
        })
    }

    pub(super) fn has_integer_extension(&self) -> bool {
        self.attributes
            .iter()
            .any(|(_, attr)| matches!(attr, Attribute::SignExt | Attribute::ZeroExt))
    }

    pub(super) fn adapt_wasm_output_flag(&mut self, ty: LlType<'ctx>) {
        self.attributes
            .retain(|(index, _)| !matches!(index, AttributeIndex::Parameter(2)));
        if ty.integer_width() == Some(1) {
            self.attributes
                .push((AttributeIndex::Parameter(2), Attribute::ZeroExt));
        }
    }

    pub(super) fn declare<'m>(
        &self,
        module: &'m Module<'ctx>,
        name: &str,
    ) -> Result<jai_llvm::Function<'m, 'ctx>, CodegenError> {
        if name.starts_with("llvm.") {
            return Ok(module.get_or_add_function(name, &self.ty)?);
        }
        let function = module.add_function(name, &self.ty)?;
        for &(index, attr) in &self.attributes {
            function.add_attribute(index, attr)?;
        }
        Ok(function)
    }

    pub(super) fn apply_to_call(&self, call: &Value<'_, 'ctx>) -> Result<(), jai_llvm::LlvmError> {
        // An authored call is not a libc operation, even if an indirect
        // callee later resolves to e.g. `strlen`. Keep this on the *edge*:
        // LLVM treats even internal `nobuiltin` definitions as non-exact,
        // blocking inference of memory effects, termination and unused args.
        // Intrinsics and compiler-selected libc operations bypass the Jai ABI.
        call.add_call_site_attribute(AttributeIndex::Function, Attribute::NoBuiltin)?;
        for &(index, attr) in &self.attributes {
            call.add_call_site_attribute(index, attr)?;
        }
        Ok(())
    }
}

pub(super) fn carrier_type<'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    carrier: &AbiParameterCarrier<'_>,
) -> Result<LlType<'ctx>, CodegenError> {
    match carrier {
        AbiParameterCarrier::Scalar(piece) => types.scalar(piece.carrier()),
        AbiParameterCarrier::Integer128 | AbiParameterCarrier::PaddedInteger128 { .. } => {
            types.int(128)
        },
        AbiParameterCarrier::Grouped { grouping, .. } => match *grouping {
            AbiCarrierGrouping::Vector => {
                Ok(types.context.vector_type(types.context.float_type()?, 2)?)
            },
            AbiCarrierGrouping::Array { element, count, .. } => Ok(types
                .context
                .array_type2(types.scalar(element)?, u64::from(count.get()))?),
        },
    }
}

impl Definition {
    pub(super) fn apply(
        self,
        emitter: &LlvmModuleEmitter<'_>,
        function: &jai_llvm::Function<'_, '_>,
    ) -> Result<(), CodegenError> {
        use jai_base::Inlining;
        let attributes: &[_] = match self {
            Self::Naked => &[Attribute::Naked, Attribute::NoInline],
            Self::Jir(Inlining::Never) => &[Attribute::NoInline],
            Self::Jir(Inlining::Always) => &[Attribute::AlwaysInline],
            Self::Jir(Inlining::Automatic) => &[],
        };
        for &attr in attributes {
            function.add_attribute(AttributeIndex::Function, attr)?;
        }
        // Let LLVM infer effects (including nounwind) from the completed
        // definition. JIR alone misses calls introduced by e.g. shift guards.
        target_definition_attributes(emitter, function)
    }
}

const STACK_PROBE_SIZE: &str = "4096";
pub(super) const STACK_PROBE_BYTES: usize = match usize::from_str_radix(STACK_PROBE_SIZE, 10) {
    Ok(bytes) => bytes,
    Err(_) => panic!("invalid LLVM stack probe size"),
};

/// The same stack and runtime constraints apply to emitted helpers and
/// authored bodies, regardless of their individual inlining or ABI policy.
pub(super) fn target_definition_attributes(
    emitter: &LlvmModuleEmitter<'_>,
    function: &jai_llvm::Function<'_, '_>,
) -> Result<(), CodegenError> {
    if matches!(
        emitter.target.physical(),
        jai_semantic_model::Target::LinuxX64
            | jai_semantic_model::Target::LinuxArm64
            | jai_semantic_model::Target::MacosX64
            | jai_semantic_model::Target::MacosArm64
    ) {
        function.add_string_attribute("probe-stack", "inline-asm")?;
        function.add_string_attribute("stack-probe-size", STACK_PROBE_SIZE)?;
    }
    if emitter.target.os() == jai_semantic_model::TargetOs::Windows
        && !emitter.target.standalone_coff()
    {
        // Windows stack walks need unwind records even when optimization
        // proves this function cannot throw a language-level exception.
        function.add_attribute(AttributeIndex::Function, Attribute::UWTableAsync)?;
    }
    if emitter.disable_redzone {
        function.add_attribute(AttributeIndex::Function, Attribute::NoRedZone)?;
    }
    if emitter.target.standalone_coff() {
        // LLVM would call the Windows CRT before the function has a frame
        // or a Jai Context. An ordinary Jai export cannot satisfy that ABI.
        function.add_string_attribute("no-stack-arg-probe", "")?;
    }
    if !emitter.bulk_memory || emitter.is_wasm64() {
        // `nobuiltin` alone doesn't stop LLVM from replacing authored or
        // compiler-generated loops with libc calls. Wasm bulk instructions
        // can implement memory intrinsics but don't supply e.g. strlen.
        function.add_string_attribute("no-builtins", "")?;
    }
    Ok(())
}

pub(super) fn declaration_attributes(
    emitter: &LlvmModuleEmitter<'_>,
    function: &jai_llvm::Function<'_, '_>,
    symbol: &str,
    partition: Option<Partition<'_>>,
) -> Result<(), CodegenError> {
    if symbol.starts_with("llvm.") {
        return Ok(());
    }
    function.add_attribute(AttributeIndex::Function, Attribute::NoBuiltin)?;
    if let Some(partition) = partition.filter(|part| part.plan.owner(symbol).is_some()) {
        if partition.hidden(symbol) {
            function.as_value()?.set_visibility(Visibility::Hidden)?;
        }
    } else if emitter.is_wasm64() {
        function.add_string_attribute("wasm-import-module", "env")?;
        function.add_string_attribute("wasm-import-name", symbol)?;
    }
    Ok(())
}

pub(super) fn dllexport(
    emitter: &LlvmModuleEmitter<'_>,
    value: &Value<'_, '_>,
    exported: bool,
) -> Result<(), CodegenError> {
    if exported && emitter.target.semantic().os() == TargetOs::Windows {
        value.set_dll_storage_class(DllStorageClass::Export)?;
    }
    Ok(())
}
