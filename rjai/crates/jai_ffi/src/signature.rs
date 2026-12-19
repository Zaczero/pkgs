//! Prepared C signatures retain the source layout and the shared ABI plan.

use jai_abi::{AbiClassifier, AbiPlan, AbiSignature, CResultPolicy};
use jai_semantic_model::{
    AggregateKind, AggregateStore, ExecutableCallingConvention, LayoutId, LayoutStore,
    PrimitiveType, Target, TargetSpec, Type, TypeId, TypeInterner,
};

use crate::padding::{PaddingRanges, Payload};
use crate::{FfiError, ForeignValueClass, ForeignValueLayout, ForeignValuePosition, Scalar};

/// The callable policy within one immutable semantic image, including the
/// complete variadic tail.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NativeSignatureKey {
    pub calling_convention: ExecutableCallingConvention,
    pub has_context: bool,
    pub arguments: Vec<TypeId>,
    pub result: Option<TypeId>,
    pub fixed_arguments: Option<usize>,
    pub forced_sret: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeValueKind {
    Scalar(Scalar),
    Aggregate,
}

/// Requirements for lending a typed source-owned pointee to host code.
#[derive(Clone, Debug)]
pub struct NativePointeeLayout {
    /// Minimum alignment required by the host representation, in bytes.
    pub host_alignment: u64,
    /// A byte-layout difference that address alignment cannot repair.
    pub representation_difference: Option<String>,
}

/// Source representation and ABI locations prepared once for a call shape.
///
/// On x86-64 SysV, a 128-bit integer that cannot fit in the remaining
/// registers goes entirely on the stack. Both ends must follow that rule;
/// code that splits it between R9 and memory (e.g. Apple Clang 16) is
/// incompatible for that signature, in either call direction.
///
/// The owning executable image keeps this value; its TypeIds never become a
/// process-wide cache key. Cross-layout storage admission uses that image to
/// follow typed pointers before native execution.
#[derive(Clone, Debug)]
pub struct NativeSignature {
    plan: AbiPlan,
    argument_types: Vec<TypeId>,
    arguments: Vec<NativeValueKind>,
    result_type: Option<TypeId>,
    result: Option<NativeValueKind>,
    argument_padding: Vec<Payload>,
    result_padding: Payload,
}

impl NativeSignature {
    pub fn prepare(
        types: &TypeInterner,
        aggregates: &AggregateStore,
        source_target: &TargetSpec,
        call_name: &str,
        key: &NativeSignatureKey,
    ) -> Result<Self, FfiError> {
        let Some(mut policy) =
            CResultPolicy::for_convention(key.calling_convention).filter(|_| !key.has_context)
        else {
            return Err(FfiError::Call(
                "native foreign signature requires a C convention without hidden Context".into(),
            ));
        };
        let target = TargetSpec::of(Target::HOST);
        if key
            .fixed_arguments
            .is_some_and(|fixed| fixed > key.arguments.len())
        {
            return Err(FfiError::Call(
                "variadic fixed-argument count exceeds the supplied arguments".into(),
            ));
        }
        let result = key
            .result
            .filter(|ty| !matches!(types.get(*ty), Some(Type::Primitive(PrimitiveType::Void))));
        let result_kind = result
            .map(|ty| value_kind(types, aggregates, ty))
            .transpose()?;
        let returns = result.as_slice();
        let mut classifier = AbiClassifier::new(types, aggregates, target);
        if key.forced_sret {
            policy = CResultPolicy::ForceSret;
        }
        let signature = if let Some(fixed) = key.fixed_arguments {
            let (fixed, tail) = key.arguments.split_at(fixed);
            AbiSignature::c_variadic(fixed, tail, returns, policy)
        } else {
            AbiSignature::c(&key.arguments, returns, policy)
        }
        .map_err(FfiError::from_abi)?;
        let plan = classifier.plan(&signature).map_err(FfiError::from_abi)?;
        let arguments: Vec<_> = plan
            .canonical()
            .parameters()
            .iter()
            .map(|p| p.value().ty())
            .collect();
        let argument_kinds = arguments
            .iter()
            .map(|ty| value_kind(types, aggregates, *ty))
            .collect::<Result<Vec<_>, _>>()?;
        let mut source_layouts = (*source_target != target).then(LayoutStore::new);
        let mut host_layouts = classifier.into_layouts();
        for (index, (&ty, &kind)) in arguments.iter().zip(&argument_kinds).enumerate() {
            let host_value = plan.canonical().parameters().get(index).ok_or_else(|| {
                FfiError::Call(format!(
                    "host ABI plan for `{call_name}` omitted argument {index}"
                ))
            })?;
            verify_source_host_layout(
                types,
                aggregates,
                source_layouts.as_mut(),
                source_target,
                &mut host_layouts,
                call_name,
                ForeignValuePosition::Argument(index),
                ty,
                kind,
                host_value.value(),
            )?;
        }
        if let Some(ty) = result {
            let host_value = plan.canonical().returns().first().copied().ok_or_else(|| {
                FfiError::Call(format!(
                    "host ABI plan for `{call_name}` omitted its result"
                ))
            })?;
            verify_source_host_layout(
                types,
                aggregates,
                source_layouts.as_mut(),
                source_target,
                &mut host_layouts,
                call_name,
                ForeignValuePosition::Result,
                ty,
                result_kind.expect("a present result has a value kind"),
                host_value,
            )?;
        }
        let mut layouts = host_layouts;
        let argument_padding = arguments
            .iter()
            .map(|ty| Payload::prepare(&mut layouts, types, aggregates, &target, *ty))
            .collect::<Result<Vec<_>, _>>()?;
        let result_padding = result
            .map(|ty| Payload::prepare(&mut layouts, types, aggregates, &target, ty))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            plan,
            argument_types: arguments,
            arguments: argument_kinds,
            result_type: result,
            result: result_kind,
            argument_padding,
            result_padding,
        })
    }

    pub fn plan(&self) -> &AbiPlan {
        &self.plan
    }

    pub fn arguments(&self) -> &[NativeValueKind] {
        &self.arguments
    }

    /// The scalar actual before and after the C promotion selected by the ABI planner.
    pub fn scalar_argument(&self, index: usize) -> Option<crate::PreparedScalarArg> {
        let NativeValueKind::Scalar(target) = *self.arguments.get(index)? else {
            return None;
        };
        let conversion = match self.plan.canonical().variadic() {
            jai_abi::VariadicTransport::NativeTail(tail) => index
                .checked_sub(tail.fixed_parameter_count().get() as usize)
                .map(|i| tail.promotions()[i].conversion()),
            _ => None,
        }
        .unwrap_or(jai_abi::CDefaultConversion::None);
        Some(crate::PreparedScalarArg { target, conversion })
    }

    /// Source argument types after C default promotions.
    pub fn argument_types(&self) -> &[TypeId] {
        &self.argument_types
    }

    pub fn result(&self) -> Option<NativeValueKind> {
        self.result
    }

    /// Source type of a non-void result in the signature's semantic image.
    pub fn result_type(&self) -> Option<TypeId> {
        self.result_type
    }

    /// Sorted, disjoint padding ranges relative to this argument's value storage.
    pub fn argument_padding(&self, index: usize) -> PaddingRanges<'_> {
        self.argument_padding[index].padding()
    }

    /// Sorted, disjoint padding ranges relative to the result's value storage.
    pub fn result_padding(&self) -> PaddingRanges<'_> {
        self.result_padding.padding()
    }
}

fn source_value_class(kind: NativeValueKind) -> ForeignValueClass {
    match kind {
        NativeValueKind::Aggregate => ForeignValueClass::Aggregate,
        NativeValueKind::Scalar(Scalar::Pointer) => ForeignValueClass::Pointer,
        NativeValueKind::Scalar(Scalar::F32 | Scalar::F64) => ForeignValueClass::Floating,
        NativeValueKind::Scalar(_) => ForeignValueClass::Integer,
    }
}

fn host_value_class(
    kind: NativeValueKind,
    value: jai_abi::TypedValue,
) -> Result<ForeignValueClass, FfiError> {
    use jai_abi::{AbiScalar, ValueKind};
    Ok(match value.kind() {
        ValueKind::Marker => {
            return Err(FfiError::Call(
                "host C ABI cannot carry a Jai marker".into(),
            ));
        },
        ValueKind::Aggregate => ForeignValueClass::Aggregate,
        ValueKind::Scalar(AbiScalar::Float32 | AbiScalar::Float64) => ForeignValueClass::Floating,
        // Type, Code and CodeNode are exposed as address-sized integer handles.
        ValueKind::Scalar(AbiScalar::Pointer) if kind != NativeValueKind::Scalar(Scalar::U64) => {
            ForeignValueClass::Pointer
        },
        ValueKind::Scalar(_) => ForeignValueClass::Integer,
    })
}

fn verify_source_host_layout(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    mut source_layouts: Option<&mut LayoutStore>,
    source_target: &TargetSpec,
    host_layouts: &mut LayoutStore,
    call: &str,
    position: ForeignValuePosition,
    ty: TypeId,
    source_kind: NativeValueKind,
    host_value: jai_abi::TypedValue,
) -> Result<(), FfiError> {
    let source_store = source_layouts.as_deref_mut().unwrap_or(host_layouts);
    let id = source_store
        .layout_of(types, aggregates, ty, source_target)
        .map_err(|error| FfiError::Layout(error.into_failure()))?;
    let source_storage = source_store.get(id).expect("published source layout");
    let source = ForeignValueLayout {
        size: source_storage.size,
        alignment: source_storage.align,
        class: source_value_class(source_kind),
    };
    let host = ForeignValueLayout {
        size: host_value.layout().size(),
        alignment: host_value.layout().alignment().get(),
        class: host_value_class(source_kind, host_value)?,
    };
    if source != host || host_value.ty() != ty {
        return Err(FfiError::ForeignLayoutMismatch {
            call: call.into(),
            position,
            source_layout: source,
            host,
            detail: "value representation differs".into(),
        });
    }
    let Some(source_layouts) = source_layouts else {
        return Ok(());
    };
    let host_id = host_layouts
        .layout_of(types, aggregates, ty, &TargetSpec::of(Target::HOST))
        .map_err(|error| FfiError::Layout(error.into_failure()))?;
    if let Some(detail) =
        layout_difference(types, aggregates, source_layouts, id, host_layouts, host_id)?
    {
        return Err(FfiError::ForeignLayoutMismatch {
            call: call.into(),
            position,
            source_layout: source,
            host,
            detail,
        });
    }
    Ok(())
}

/// Compare the source byte layout with the host layout used by native code.
pub fn host_storage_layout(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    source_target: &TargetSpec,
    ty: TypeId,
) -> Result<NativePointeeLayout, FfiError> {
    let mut source = LayoutStore::new();
    host_storage_layout_with_store(&mut source, types, aggregates, source_target, ty)
}

/// Compare the source byte layout with the host layout using a caller-owned
/// source layout cache.
pub fn host_storage_layout_with_store(
    source: &mut LayoutStore,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    source_target: &TargetSpec,
    ty: TypeId,
) -> Result<NativePointeeLayout, FfiError> {
    let target = TargetSpec::of(Target::HOST);
    let source_id = match source.layout_of(types, aggregates, ty, source_target) {
        Ok(id) => id,
        Err(error) => return Err(FfiError::Layout(error.into_failure())),
    };
    if *source_target == target {
        let host_alignment = source
            .get(source_id)
            .expect("published source layout")
            .align;
        return Ok(NativePointeeLayout {
            host_alignment,
            representation_difference: None,
        });
    }
    let mut host = LayoutStore::new();
    let host_id = match host.layout_of(types, aggregates, ty, &target) {
        Ok(id) => id,
        Err(error) => {
            return Ok(NativePointeeLayout {
                host_alignment: 1,
                representation_difference: Some(FfiError::Layout(error.into_failure()).to_string()),
            });
        },
    };
    let host_alignment = host.get(host_id).expect("published host layout").align;
    let representation_difference = layout_difference_inner(
        types, aggregates, source, source_id, &mut host, host_id, false,
    )?;
    Ok(NativePointeeLayout {
        host_alignment,
        representation_difference,
    })
}

fn layout_difference(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    source: &mut LayoutStore,
    source_id: LayoutId,
    host: &mut LayoutStore,
    host_id: LayoutId,
) -> Result<Option<String>, FfiError> {
    layout_difference_inner(types, aggregates, source, source_id, host, host_id, true)
}

fn layout_difference_inner(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    source: &mut LayoutStore,
    source_id: LayoutId,
    host: &mut LayoutStore,
    host_id: LayoutId,
    require_alignment: bool,
) -> Result<Option<String>, FfiError> {
    let source_layout = source
        .get(source_id)
        .expect("published source layout")
        .clone();
    let host_layout = host.get(host_id).expect("published host layout").clone();
    if source_layout.size != host_layout.size
        || (require_alignment && source_layout.align != host_layout.align)
        || source_layout.identity != host_layout.identity
    {
        return Ok(Some(format!(
            "nested storage differs (source size {}, alignment {}; host size {}, alignment {})",
            source_layout.size, source_layout.align, host_layout.size, host_layout.align
        )));
    }
    let ty = source.type_of(source_id).map(|ty| types.strip_distinct(ty));
    if let Some(Type::FixedArray { element, .. }) = ty.and_then(|ty| types.get(ty)) {
        let left = source
            .layout_of(types, aggregates, *element, &source_layout.target)
            .map_err(|error| FfiError::Layout(error.into_failure()))?;
        let right = host
            .layout_of(types, aggregates, *element, &host_layout.target)
            .map_err(|error| FfiError::Layout(error.into_failure()))?;
        return layout_difference_inner(
            types,
            aggregates,
            source,
            left,
            host,
            right,
            require_alignment,
        );
    }
    if source_layout.fields.len() != host_layout.fields.len() {
        return Ok(Some("aggregate field count differs".into()));
    }
    for (left, right) in source_layout.fields.iter().zip(&host_layout.fields) {
        if left.offset != right.offset {
            return Ok(Some(format!(
                "field `{}` has source offset {} but host offset {}",
                left.name, left.offset, right.offset
            )));
        }
        if let Some(detail) = layout_difference_inner(
            types,
            aggregates,
            source,
            left.layout,
            host,
            right.layout,
            require_alignment,
        )? {
            return Ok(Some(format!("field `{}`: {detail}", left.name)));
        }
    }
    Ok(None)
}

fn value_kind(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    ty: TypeId,
) -> Result<NativeValueKind, FfiError> {
    Ok(match types.get(ty) {
        Some(Type::Distinct { underlying, .. }) => {
            return value_kind(types, aggregates, *underlying);
        },
        Some(Type::Aggregate { definition, .. }) => {
            let definition = aggregates.get_finalized(*definition).ok_or_else(|| {
                FfiError::Call(format!(
                    "foreign aggregate {} is not finalized",
                    definition.0
                ))
            })?;
            if matches!(
                definition.key.kind,
                AggregateKind::Enum | AggregateKind::EnumFlags
            ) {
                return value_kind(
                    types,
                    aggregates,
                    definition.underlying.ok_or_else(|| {
                        FfiError::Call("foreign enum has no underlying type".into())
                    })?,
                );
            }
            NativeValueKind::Aggregate
        },
        Some(Type::Pointer { .. } | Type::Procedure { .. }) => {
            NativeValueKind::Scalar(Scalar::Pointer)
        },
        Some(Type::Primitive(
            PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
        )) => NativeValueKind::Scalar(Scalar::U64),
        Some(Type::Primitive(PrimitiveType::Void)) => {
            return Err(FfiError::Call("a C parameter cannot have type void".into()));
        },
        Some(Type::Primitive(primitive)) => Scalar::of_primitive(*primitive)
            .map_or(NativeValueKind::Aggregate, NativeValueKind::Scalar),
        Some(Type::FixedArray { .. } | Type::ArrayView { .. } | Type::ResizableArray { .. }) => {
            NativeValueKind::Aggregate
        },
        other => {
            return Err(FfiError::Call(format!(
                "foreign type {} is unresolved or unsupported: {other:?}",
                ty.0,
            )));
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i128_key(types: &mut TypeInterner, result: bool) -> NativeSignatureKey {
        let ty = types.intern(Type::Primitive(PrimitiveType::S128));
        NativeSignatureKey {
            calling_convention: ExecutableCallingConvention::C,
            has_context: false,
            arguments: if result { Vec::new() } else { vec![ty] },
            result: result.then_some(ty),
            fixed_arguments: None,
            forced_sret: false,
        }
    }

    #[test]
    fn identical_host_layouts_are_admitted_for_foreign_arguments_and_results() {
        let mut types = TypeInterner::new();
        let i128 = types.intern(Type::Primitive(PrimitiveType::S128));
        let aggregates = AggregateStore::new();
        let key = NativeSignatureKey {
            calling_convention: ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![i128],
            result: Some(i128),
            fixed_arguments: None,
            forced_sret: false,
        };
        let target = TargetSpec::of(Target::HOST);
        NativeSignature::prepare(&types, &aggregates, &target, "same_layout", &key)
            .expect("identical source and host layouts are safe to marshal");
    }

    // Source and host i128 alignment must agree before preparing the C signature.
    #[test]
    fn foreign_argument_layout_mismatch_names_call_index_and_both_layouts() {
        let mut types = TypeInterner::new();
        let key = i128_key(&mut types, false);
        let aggregates = AggregateStore::new();
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_i128_align(8),
        )
        .unwrap();
        let error = NativeSignature::prepare(&types, &aggregates, &target, "consume_i128", &key)
            .unwrap_err();
        assert!(matches!(
            &error,
            FfiError::ForeignLayoutMismatch {
                call,
                position: ForeignValuePosition::Argument(0),
                source_layout: ForeignValueLayout {
                    size: 16,
                    alignment: 8,
                    class: ForeignValueClass::Integer,
                },
                host: ForeignValueLayout {
                    size: 16,
                    alignment: 16,
                    class: ForeignValueClass::Integer,
                },
                ..
            } if call == "consume_i128"
        ));
        let message = error.to_string();
        assert!(message.contains("argument 0"), "{message}");
        assert!(message.contains("size 16, alignment 8"), "{message}");
        assert!(message.contains("size 16, alignment 16"), "{message}");
    }

    // Result representation is checked before the host signature is published.
    #[test]
    fn foreign_result_layout_mismatch_is_refused_before_host_publication() {
        let mut types = TypeInterner::new();
        let key = i128_key(&mut types, true);
        let aggregates = AggregateStore::new();
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_i128_align(8),
        )
        .unwrap();
        let error = NativeSignature::prepare(&types, &aggregates, &target, "produce_i128", &key)
            .unwrap_err();
        assert!(matches!(
            error,
            FfiError::ForeignLayoutMismatch {
                call,
                position: ForeignValuePosition::Result,
                source_layout: ForeignValueLayout { alignment: 8, .. },
                host: ForeignValueLayout { alignment: 16, .. },
                ..
            } if call == "produce_i128"
        ));
    }

    #[test]
    fn source_storage_comparison_keeps_host_alignment_distinct_from_bytes() {
        let mut types = TypeInterner::new();
        let i128 = types.intern(Type::Primitive(PrimitiveType::S128));
        let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_i128_align(8),
        )
        .unwrap();
        let aggregates = AggregateStore::new();
        let aligned = host_storage_layout(&types, &aggregates, &target, i128).unwrap();
        assert_eq!(aligned.host_alignment, 16);
        assert!(aligned.representation_difference.is_none());
        assert_eq!(
            host_storage_layout(&types, &aggregates, &target, u8_type)
                .unwrap()
                .host_alignment,
            1
        );
    }

    #[test]
    fn source_storage_comparison_detects_different_aggregate_field_placement() {
        let mut fixture = crate::test_support::Types::new();
        let byte = fixture.primitive(PrimitiveType::U8);
        let wide = fixture.primitive(PrimitiveType::S128);
        let record = fixture.record(
            "ForeignRecord",
            AggregateKind::Struct,
            &[byte, wide],
            false,
            None,
        );
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_i128_align(8),
        )
        .unwrap();
        let layout =
            host_storage_layout(&fixture.types, &fixture.aggregates, &target, record).unwrap();
        assert!(layout.representation_difference.is_some());
    }

    #[test]
    fn unknown_pointee_does_not_prevent_an_opaque_host_handle() {
        let mut types = TypeInterner::new();
        let unknown = types.intern(Type::Unknown {
            name: "ForeignHandle".into(),
        });
        let pointer = types.intern(Type::Pointer {
            pointee: unknown,
            typed: true,
        });
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_i128_align(8),
        )
        .unwrap();
        NativeSignature::prepare(
            &types,
            &AggregateStore::new(),
            &target,
            "opaque_handle",
            &NativeSignatureKey {
                calling_convention: ExecutableCallingConvention::C,
                has_context: false,
                arguments: vec![pointer],
                result: None,
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap();
    }
}
