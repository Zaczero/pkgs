//! C's default argument promotions, shared by lowering and native preparation.

use std::sync::Arc;

use jai_semantic_model::{
    AggregateDef, AggregateId, AggregateStore, PrimitiveType, SemanticRecords, Type, TypeId,
    TypeInterner,
};

use crate::AbiError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// The machine conversion selected by C's default argument promotions.
pub enum CDefaultConversion {
    None,
    F32ToF64,
    IntegerToS32 { source_bits: u16, signed: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// The source and promoted forms of one C variadic actual.
pub struct CDefaultPromotion {
    source_type: TypeId,
    promoted_type: TypeId,
    conversion: CDefaultConversion,
}

impl CDefaultPromotion {
    const fn unchanged(ty: TypeId) -> Self {
        Self {
            source_type: ty,
            promoted_type: ty,
            conversion: CDefaultConversion::None,
        }
    }

    fn to(source_type: TypeId, promoted_type: TypeId, conversion: CDefaultConversion) -> Self {
        Self {
            source_type,
            promoted_type,
            conversion,
        }
    }

    /// The type of the actual before C's default argument promotions.
    pub const fn source_type(self) -> TypeId {
        self.source_type
    }

    /// The type assigned to the actual in the C call ABI.
    pub const fn promoted_type(self) -> TypeId {
        self.promoted_type
    }

    /// The conversion from the source representation to the ABI representation.
    pub const fn conversion(self) -> CDefaultConversion {
        self.conversion
    }
}

/// The C ABI type for one variadic actual, without its conversion record.
pub fn c_default_argument_type(
    types: &TypeInterner,
    aggregates: Option<&AggregateStore>,
    ty: TypeId,
) -> Result<TypeId, AbiError> {
    c_default_promotion(types, aggregates, ty).map(CDefaultPromotion::promoted_type)
}

/// Resolve one C variadic actual's ABI type and conversion.
pub fn c_default_promotion(
    types: &TypeInterner,
    aggregates: Option<&AggregateStore>,
    ty: TypeId,
) -> Result<CDefaultPromotion, AbiError> {
    let type_record = |id: TypeId| types.get_shared(id);
    let aggregate_record =
        |id: AggregateId| aggregates.and_then(|store| store.get_finalized(id).cloned());
    let find_type = |record: &Type| types.find(record);
    c_default_promotion_with(ty, &type_record, &aggregate_record, &find_type)
}

/// Resolve one C variadic actual against the caller's semantic records.
pub fn c_default_promotion_from_records(
    records: &SemanticRecords<'_>,
    ty: TypeId,
) -> Result<CDefaultPromotion, AbiError> {
    let type_record = |id: TypeId| records.type_record(id);
    let aggregate_record = |id: AggregateId| records.finalized_aggregate_record(id);
    let find_type = |record: &Type| records.find_type(record);
    c_default_promotion_with(ty, &type_record, &aggregate_record, &find_type)
}

pub(super) fn c_default_promotion_with(
    ty: TypeId,
    type_record: &dyn Fn(TypeId) -> Option<Arc<Type>>,
    aggregate_record: &dyn Fn(AggregateId) -> Option<Arc<AggregateDef>>,
    find_type: &dyn Fn(&Type) -> Option<TypeId>,
) -> Result<CDefaultPromotion, AbiError> {
    let terminal = crate::classify::peel_representation::<true>(
        ty,
        type_record,
        aggregate_record,
        "C variadic enum has no underlying type",
        false,
    )?;
    match terminal.record.as_ref() {
        // An untyped integer reaching native codegen is materialized as s64.
        Type::UntypedInteger => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 64,
                signed: true,
            },
            find_type,
        ),
        // An untyped float reaching native codegen is materialized as float32.
        Type::UntypedFloat | Type::Primitive(PrimitiveType::F32) => promote_primitive(
            ty,
            PrimitiveType::F64,
            CDefaultConversion::F32ToF64,
            find_type,
        ),
        Type::Primitive(PrimitiveType::Bool) => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 1,
                signed: false,
            },
            find_type,
        ),
        Type::Primitive(PrimitiveType::U8) => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 8,
                signed: false,
            },
            find_type,
        ),
        Type::Primitive(PrimitiveType::S8) => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 8,
                signed: true,
            },
            find_type,
        ),
        Type::Primitive(PrimitiveType::U16) => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 16,
                signed: false,
            },
            find_type,
        ),
        Type::Primitive(PrimitiveType::S16) => promote_primitive(
            ty,
            PrimitiveType::S32,
            CDefaultConversion::IntegerToS32 {
                source_bits: 16,
                signed: true,
            },
            find_type,
        ),
        _ => Ok(CDefaultPromotion::unchanged(ty)),
    }
}

fn promote_primitive(
    source_type: TypeId,
    primitive: PrimitiveType,
    conversion: CDefaultConversion,
    find_type: &dyn Fn(&Type) -> Option<TypeId>,
) -> Result<CDefaultPromotion, AbiError> {
    let promoted_type =
        find_type(&Type::Primitive(primitive)).ok_or_else(|| AbiError::UnsupportedType {
            ty: source_type,
            message: format!("C promoted {primitive:?} type is absent from the semantic image"),
        })?;
    Ok(CDefaultPromotion::to(
        source_type,
        promoted_type,
        conversion,
    ))
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{AggregateId, AggregateKey, AggregateKind};

    use super::*;

    #[test]
    fn variadic_distinct_cycle_names_the_repeated_type() {
        let repeated = TypeId(2);
        let distinct = Arc::new(Type::Distinct {
            name: "Loop".into(),
            nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
            underlying: repeated,
            variant_flags: Type::DISTINCT_VARIANT,
        });
        let err = c_default_promotion_with(
            TypeId(1),
            &|_| Some(distinct.clone()),
            &|_| unreachable!(),
            &|_| unreachable!(),
        )
        .unwrap_err();
        assert!(
            matches!(err,AbiError::UnsupportedType {ty,message} if ty == repeated && message.contains("cyclic"))
        );
    }

    #[test]
    fn default_promotions_need_no_aggregate_capability_for_scalars() {
        let mut types = TypeInterner::new();
        for (source, expected, conversion) in [
            (
                Type::Primitive(PrimitiveType::Bool),
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 1,
                    signed: false,
                },
            ),
            (
                Type::Primitive(PrimitiveType::U8),
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 8,
                    signed: false,
                },
            ),
            (
                Type::Primitive(PrimitiveType::S8),
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 8,
                    signed: true,
                },
            ),
            (
                Type::Primitive(PrimitiveType::U16),
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 16,
                    signed: false,
                },
            ),
            (
                Type::Primitive(PrimitiveType::S16),
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 16,
                    signed: true,
                },
            ),
            (
                Type::Primitive(PrimitiveType::F32),
                PrimitiveType::F64,
                CDefaultConversion::F32ToF64,
            ),
            (
                Type::Primitive(PrimitiveType::F64),
                PrimitiveType::F64,
                CDefaultConversion::None,
            ),
            (
                Type::UntypedInteger,
                PrimitiveType::S32,
                CDefaultConversion::IntegerToS32 {
                    source_bits: 64,
                    signed: true,
                },
            ),
            (
                Type::UntypedFloat,
                PrimitiveType::F64,
                CDefaultConversion::F32ToF64,
            ),
        ] {
            let source = types.intern(source);
            let expected = types.find(&Type::Primitive(expected)).unwrap();
            let promotion = c_default_promotion(&types, None, source).unwrap();
            assert_eq!(promotion.source_type(), source);
            assert_eq!(promotion.promoted_type(), expected);
            assert_eq!(promotion.conversion(), conversion);
            assert_eq!(c_default_argument_type(&types, None, source), Ok(expected));
        }
    }

    #[test]
    fn default_promotions_preserve_unchanged_nominal_identities() {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let s8 = types.find(&Type::Primitive(PrimitiveType::S8)).unwrap();
        let s32 = types.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
        for (kind, underlying, promoted) in [
            (AggregateKind::Struct, None, false),
            (AggregateKind::Enum, Some(s32), false),
            (AggregateKind::EnumFlags, Some(s32), false),
            (AggregateKind::Enum, Some(s8), true),
            (AggregateKind::EnumFlags, Some(s8), true),
        ] {
            let definition = aggregates.allocate(AggregateKey {
                kind,
                qualified_name: format!("Nominal{}", aggregates.len()),
                source_fingerprint: 9664,
            });
            aggregates.get_mut(definition).unwrap().underlying = underlying;
            let source = types.intern(Type::Aggregate {
                definition,
                arguments: Vec::new(),
            });
            let distinct = types.intern(Type::Distinct {
                name: format!("Distinct{}", definition.0),
                nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
                underlying: source,
                variant_flags: Type::DISTINCT_VARIANT,
            });
            for ty in [source, distinct] {
                let promotion = c_default_promotion(&types, Some(&aggregates), ty).unwrap();
                assert_eq!(promotion.promoted_type(), if promoted { s32 } else { ty });
                assert_eq!(
                    promotion.conversion(),
                    if promoted {
                        CDefaultConversion::IntegerToS32 {
                            source_bits: 8,
                            signed: true,
                        }
                    } else {
                        CDefaultConversion::None
                    }
                );
            }
        }
    }

    #[test]
    fn default_promotions_report_missing_aggregate_and_enum_underlying() {
        let mut types = TypeInterner::new();
        let missing = types.intern(Type::Aggregate {
            definition: AggregateId(9664),
            arguments: Vec::new(),
        });
        assert_eq!(
            c_default_argument_type(&types, None, missing),
            Err(AbiError::MissingAggregate("definition 9664".into()))
        );
        assert_eq!(
            c_default_argument_type(&types, Some(&AggregateStore::new()), missing),
            Err(AbiError::MissingAggregate("definition 9664".into()))
        );
        let mut aggregates = AggregateStore::new();
        let definition = aggregates.allocate(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "MissingUnderlying".into(),
            source_fingerprint: 9664,
        });
        let ty = types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        assert_eq!(
            c_default_argument_type(&types, Some(&aggregates), ty),
            Err(AbiError::UnsupportedType {
                ty,
                message: "C variadic enum has no underlying type".into()
            })
        );
    }

    #[test]
    fn default_promotions_report_missing_source_and_destination_types() {
        let mut types = TypeInterner::default();
        assert_eq!(
            c_default_argument_type(&types, None, TypeId(0)),
            Err(AbiError::MissingType(TypeId(0)))
        );
        for (source, missing) in [(PrimitiveType::Bool, "S32"), (PrimitiveType::F32, "F64")] {
            let ty = types.intern(Type::Primitive(source));
            assert_eq!(
                c_default_argument_type(&types, None, ty),
                Err(AbiError::UnsupportedType {
                    ty,
                    message: format!("C promoted {missing} type is absent from the semantic image")
                })
            );
        }
    }
}
