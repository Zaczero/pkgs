//! Calling-convention lowering: ABI plans, parameter pieces, sret and C variadics.

use jai_llvm::{Type as LlType, TypeKind};

use super::*;
use crate::body::LlvmEmissionFunction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryParameterPassing {
    /// Jai resizable-array parameters retain the caller's descriptor storage.
    Alias,
    /// LLVM's `byval` attribute gives the callee its private parameter copy.
    ByVal,
    /// Jai snapshots and Win64 C copies use a plain pointer to caller storage.
    ExplicitCopy,
}

pub(crate) enum AbiParameterCarrier<'a> {
    Scalar(&'a jai_abi::AbiPiece),
    /// Both word pieces have been checked against the native i128 layout.
    Integer128,
    /// A single i128 at the LLVM boundary, but only the mapped bytes of
    /// each word are value bytes in storage. Either word may be padding.
    PaddedInteger128 {
        low: &'a jai_abi::AbiPiece,
        high: &'a jai_abi::AbiPiece,
    },
    Grouped {
        grouping: AbiCarrierGrouping,
        /// Every lane appears exactly once, in ascending order.
        lanes: Vec<(u32, &'a jai_abi::AbiPiece)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AbiCarrierGrouping {
    Vector,
    Array {
        element: jai_abi::AbiScalar,
        count: jai_abi::Count,
        alignstack: Option<jai_abi::Alignment>,
    },
}

pub(crate) enum LoweredAbiParameter<'a> {
    /// A Jai bool is i1 in SSA, but occupies a full byte at the call boundary.
    BoolByte,
    Ignore,
    Direct(Vec<AbiParameterCarrier<'a>>),
    Memory {
        passing: MemoryParameterPassing,
        copy_alignment: u64,
    },
}

fn grouped_carrier_piece<'p>(
    direct: &jai_abi::DirectTransport,
    path: &'p [u32],
) -> Option<(&'p [u32], u32, AbiCarrierGrouping)> {
    let (&lane, prefix) = path.split_last()?;
    let mut shape = direct.shape();
    for &index in prefix {
        let jai_abi::CoercionShape::Struct(fields) = shape else {
            return None;
        };
        shape = fields.get(usize::try_from(index).ok()?)?.shape();
    }
    let grouping = match shape {
        jai_abi::CoercionShape::Vector2Float32 if lane < 2 => AbiCarrierGrouping::Vector,
        jai_abi::CoercionShape::Array { element, count } if lane < count.get() => {
            AbiCarrierGrouping::Array {
                element: *element,
                count: *count,
                alignstack: direct.aapcs64_hfa_alignment(),
            }
        },
        _ => return None,
    };
    Some((prefix, lane, grouping))
}

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn lower_abi_parameter<'p>(
        &self,
        parameter: &'p jai_abi::TypedParameter,
    ) -> Result<LoweredAbiParameter<'p>, CodegenError> {
        match parameter.transport() {
            jai_abi::ParameterTransport::Ignore => Ok(LoweredAbiParameter::Ignore),
            jai_abi::ParameterTransport::Direct(direct) => {
                if self.target.semantic().abi() == jai_semantic_model::TargetAbi::SysV
                    && matches!(parameter.value().kind(), jai_abi::ValueKind::Aggregate)
                    && let Some(jai_abi::TypedAbiLocation::Stack(slot)) =
                        direct.pieces().first().map(jai_abi::AbiPiece::location)
                    && direct
                        .pieces()
                        .iter()
                        .all(|piece| piece.location() == jai_abi::TypedAbiLocation::Stack(slot))
                {
                    let layout = parameter.value().layout();
                    if slot.size().get() < layout.size()
                        || slot.alignment().get() < layout.alignment().get()
                    {
                        return Err(CodegenError::InvalidFunction(
                            "stack-assigned aggregate does not satisfy its value layout".into(),
                        ));
                    }
                    return Ok(LoweredAbiParameter::Memory {
                        passing: MemoryParameterPassing::ByVal,
                        copy_alignment: slot.alignment().get(),
                    });
                }
                let carriers = self.lower_direct_abi_carriers(direct)?;
                if let [AbiParameterCarrier::Scalar(piece)] = carriers.as_slice()
                    && self.is_primitive_type(parameter.value().ty(), PrimitiveType::Bool)
                    && piece.carrier() == jai_abi::AbiScalar::Integer(jai_abi::IntegerWidth::W8)
                {
                    return Ok(LoweredAbiParameter::BoolByte);
                }
                Ok(LoweredAbiParameter::Direct(carriers))
            },
            jai_abi::ParameterTransport::ByValStack(byval) => Ok(LoweredAbiParameter::Memory {
                passing: MemoryParameterPassing::ByVal,
                copy_alignment: byval.copy_alignment().get(),
            }),
            jai_abi::ParameterTransport::Indirect(indirect) => {
                let passing = match indirect.purpose() {
                    jai_abi::IndirectPurpose::Snapshot | jai_abi::IndirectPurpose::CCallerCopy => {
                        MemoryParameterPassing::ExplicitCopy
                    },
                    jai_abi::IndirectPurpose::CCallerCopyByVal => MemoryParameterPassing::ByVal,
                    jai_abi::IndirectPurpose::DescriptorAlias => MemoryParameterPassing::Alias,
                    jai_abi::IndirectPurpose::JaiOutput => {
                        return Err(CodegenError::InvalidFunction(
                            "Jai output transport cannot be a parameter".into(),
                        ));
                    },
                };
                let copy_alignment = indirect
                    .temporary_alignment()
                    .map_or(parameter.value().layout().alignment().get(), |alignment| {
                        alignment.get()
                    });
                Ok(LoweredAbiParameter::Memory {
                    passing,
                    copy_alignment,
                })
            },
        }
    }

    pub(crate) fn lower_direct_abi_carriers<'p>(
        &self,
        direct: &'p jai_abi::DirectTransport,
    ) -> Result<Vec<AbiParameterCarrier<'p>>, CodegenError> {
        if matches!(
            direct.shape(),
            jai_abi::CoercionShape::Scalar(jai_abi::AbiScalar::Integer(
                jai_abi::IntegerWidth::W128
            ))
        ) {
            let [low, high] = direct.pieces() else {
                return Err(CodegenError::InvalidFunction(
                    "i128 ABI carrier must contain low and high word pieces".into(),
                ));
            };
            // DirectTransport validates fragment bounds within each word.
            // Require byte-preserving placement across the combined integer.
            let is_word_piece = |piece: &jai_abi::AbiPiece, part, offset: u64| {
                piece.part() == part
                    && piece.extension() == jai_abi::Extension::None
                    && piece.carrier() == jai_abi::AbiScalar::Integer(jai_abi::IntegerWidth::W64)
                    && piece.source_fragments().iter().all(|fragment| {
                        fragment.source().offset().get() == offset + fragment.carrier_offset().get()
                    })
            };
            if !is_word_piece(low, jai_abi::CoercionPart::Low, 0)
                || !is_word_piece(high, jai_abi::CoercionPart::High, 8)
            {
                return Err(CodegenError::InvalidFunction(
                    "i128 ABI carrier has invalid low/high word pieces".into(),
                ));
            }
            let full = |piece: &jai_abi::AbiPiece| matches!(piece.source_fragments(), [fragment] if fragment.source().size().get() == 8);
            return Ok(vec![if full(low) && full(high) {
                AbiParameterCarrier::Integer128
            } else {
                AbiParameterCarrier::PaddedInteger128 { low, high }
            }]);
        }

        let mut consumed = Vec::new();
        let mut carriers = Vec::new();
        for (index, piece) in direct.pieces().iter().enumerate() {
            if consumed.get(index) == Some(&true) {
                continue;
            }
            let Some((group, _, grouping)) = grouped_carrier_piece(direct, piece.path().indices())
            else {
                carriers.push(AbiParameterCarrier::Scalar(piece));
                continue;
            };
            // Only grouped carriers consume other pieces in the same transport.
            consumed.resize(direct.pieces().len(), false);
            let mut lanes = Vec::new();
            for (candidate, used) in direct.pieces().iter().zip(&mut consumed) {
                if let Some((candidate_group, lane, candidate_grouping)) =
                    grouped_carrier_piece(direct, candidate.path().indices())
                    && candidate_group == group
                    && candidate_grouping == grouping
                    && (grouping != AbiCarrierGrouping::Vector
                        || candidate.location() == piece.location())
                {
                    if *used {
                        return Err(CodegenError::InvalidFunction(
                            "vector ABI carrier maps one lane more than once".into(),
                        ));
                    }
                    *used = true;
                    lanes.push((lane, candidate));
                }
            }
            lanes.sort_unstable_by_key(|(lane, _)| *lane);
            let (count, element) = match grouping {
                AbiCarrierGrouping::Vector => (2, jai_abi::AbiScalar::Float32),
                AbiCarrierGrouping::Array { element, count, .. } => (count.get(), element),
            };
            if lanes.len() != count as usize
                || lanes.iter().enumerate().any(|(index, (lane, candidate))| {
                    *lane != index as u32 || candidate.carrier() != element
                })
            {
                return Err(CodegenError::InvalidFunction(
                    "grouped ABI carrier does not contain every scalar lane".into(),
                ));
            }
            carriers.push(AbiParameterCarrier::Grouped { grouping, lanes });
        }
        Ok(carriers)
    }

    pub(crate) fn abi_scalar_bits(&self, scalar: jai_abi::AbiScalar) -> Result<u16, CodegenError> {
        u16::try_from(scalar.byte_size(self.target.semantic().pointer_size()) * 8).map_err(|_| {
            CodegenError::InvalidFunction("ABI scalar width exceeds LLVM's integer range".into())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_variadic_plan_requires_its_aggregate_owner() {
        let mut types = TypeInterner::new();
        let aggregate = types.intern(Type::Aggregate {
            definition: jai_semantic_model::AggregateId(9664),
            arguments: Vec::new(),
        });
        let s32 = types.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
        let constants = ConstantInterner::new();
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let signature = jai_semantic_model::ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![s32],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            context_type: None,
            variadic: true,
            compile_time_only: false,
        };
        let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
        let error = emitter.abi_plan(&signature, &[aggregate]).unwrap_err();
        assert_eq!(
            error,
            CodegenError::InvalidFunction(
                "native ABI planning requires the owning aggregate store or a certified program"
                    .into()
            )
        );
    }
}
mod coercion;
mod signatures;

impl TypeCache<'_, '_, '_> {
    pub(crate) fn identity_scalar_parameter(
        &self,
        parameter: &jai_abi::TypedParameter,
        carrier: &AbiParameterCarrier<'_>,
    ) -> Result<bool, CodegenError> {
        let value = parameter.value();
        let piece = match carrier {
            AbiParameterCarrier::Integer128 => {
                return Ok(value.kind()
                    == jai_abi::ValueKind::Scalar(jai_abi::AbiScalar::Integer(
                        jai_abi::IntegerWidth::W128,
                    ))
                    && value.layout().size() == 16
                    && abi::carrier_type(self, carrier)? == self.ty(value.ty())?);
            },
            AbiParameterCarrier::Grouped { .. } | AbiParameterCarrier::PaddedInteger128 { .. } => {
                return Ok(false);
            },
            AbiParameterCarrier::Scalar(piece) => piece,
        };
        let [fragment] = piece.source_fragments() else {
            return Ok(false);
        };
        Ok(matches!(value.kind(), jai_abi::ValueKind::Scalar(_))
            && piece.part() == jai_abi::CoercionPart::Whole
            // Register extension is an attribute, not a conversion when
            // the whole SSA value already has the carrier type. In particular,
            // i1 needs no round trip through its byte-sized memory layout.
            && (piece.extension() == jai_abi::Extension::None
                || value.kind() == jai_abi::ValueKind::Scalar(piece.carrier()))
            && fragment.source().offset().get() == 0
            && fragment.source().size().get() == value.layout().size()
            && fragment.carrier_offset().get() == 0
            && abi::carrier_type(self, carrier)? == self.ty(value.ty())?)
    }
}

/// A private snapshot whose lanes can each be reached with a single LLVM
/// aggregate index. A two-float vector is one such field (not a struct).
/// Chained single-index inserts/extracts defeat LLVM's early simplification
/// against SROA's multi-index operations, blocking constant propagation to
/// callees. Keep nested aggregates in memory for SROA to split consistently.
pub(super) enum Snapshot<'ctx> {
    One(LlType<'ctx>),
    Pair(LlType<'ctx>),
    Vector {
        storage: LlType<'ctx>,
        vector: LlType<'ctx>,
    },
}

impl<'ctx> TypeCache<'_, '_, 'ctx> {
    /// CanonicalAbiPlan::new_jai validates the private snapshot: whole,
    /// unextended scalar pieces covering the layout in order. Check that
    /// LLVM's storage fields match too; never reinterpret bytes as a pointer
    /// or use the i1 representation of an observed bool for a raw i8.
    pub(super) fn ssa_snapshot(
        &self,
        plan: &jai_abi::CanonicalAbiPlan,
        value: jai_abi::TypedValue,
        storage: LlType<'ctx>,
        carriers: &[AbiParameterCarrier<'_>],
    ) -> Result<Option<Snapshot<'ctx>>, CodegenError> {
        if value.kind() != jai_abi::ValueKind::Aggregate
            || plan.convention() != jai_semantic_model::CallingConvention::Jai
            || self.emitter.uses_aggregate_storage(value.ty())?
            || self.ty(value.ty())? != storage
        {
            return Ok(None);
        }
        let Some(first) = storage.aggregate_field(0) else {
            return Ok(None);
        };
        let second = storage.aggregate_field(1);
        use AbiParameterCarrier::Scalar;
        Ok(match carriers {
            [Scalar(one)] if second.is_none() && first == self.scalar(one.carrier())? => {
                Some(Snapshot::One(storage))
            },
            [Scalar(a), Scalar(b)] => {
                let a = self.scalar(a.carrier())?;
                let b = self.scalar(b.carrier())?;
                if first == a && second == Some(b) && storage.aggregate_field(2).is_none() {
                    Some(Snapshot::Pair(storage))
                } else if second.is_none()
                    && first.kind() == TypeKind::Vector
                    && a == b
                    && first == self.context.vector_type(a, 2)?
                {
                    Some(Snapshot::Vector {
                        storage,
                        vector: first,
                    })
                } else {
                    None
                }
            },
            _ => None,
        })
    }
}
