use std::collections::BTreeMap;

use jai_parse::NumberKind;
use num_bigint::BigInt;

use super::*;
use crate::{IntegerRepresentation, PrimitiveType, TargetSpec, TypeId, TypeInterner};

#[test]
fn qualified_member_replacement_preserves_nested_member_chains() {
    let direct = constant_expression(ConstantExpressionKind::Member {
        base: Box::new(constant_expression(ConstantExpressionKind::Name(
            "A".into(),
        ))),
        member: "B".into(),
    });
    let nested = constant_expression(ConstantExpressionKind::Member {
        base: Box::new(direct.clone()),
        member: "VALUE".into(),
    });
    let replacement = constant_expression(ConstantExpressionKind::Literal("37".into()));
    let mut replace = |whole: &ConstantExpression,
                       base: &ConstantExpression|
     -> Result<Option<ConstantExpression>, std::convert::Infallible> {
        let ConstantExpressionKind::Name(name) = base.kind() else {
            return Ok(None);
        };
        let ConstantExpressionKind::Member { member, .. } = whole.kind() else {
            return Ok(None);
        };
        Ok((name == "A" && member == "B").then(|| replacement.clone()))
    };
    assert_eq!(
        nested
            .clone()
            .try_replace_name_members(&mut replace)
            .unwrap(),
        nested,
    );
    assert_eq!(
        direct.try_replace_name_members(&mut replace).unwrap(),
        replacement,
    );
}

#[test]
fn callable_aggregates_fold_without_original_storage_but_addresses_do_not() {
    let mut constants = ConstantInterner::new();
    let callable = crate::ExecutableCallableIdentity {
        origin: crate::ExecutableCallableOrigin::Declaration {
            provider: crate::ExecutableProviderDeclaration {
                source: crate::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(2),
                        instance: jai_base::UnitInstanceFingerprint([2; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: 2,
                declaration_fingerprint: [2; 32],
            },
            body_slot: 2,
            body_fingerprint: [2; 32],
        },
        specialization: None,
    };
    let procedure = constants.intern(ConstantValue::Procedure {
        symbol: "increment".into(),
        ty: TypeId(2),
        callable: callable.clone(),
    });
    let address = constants.intern(ConstantValue::ProcedureAddress {
        symbol: "increment".into(),
        ty: TypeId(3),
        callable,
        callable_signature: None,
    });
    let handler = constants.intern(ConstantValue::Aggregate {
        ty: TypeId(4),
        fields: vec![(Some("run".into()), procedure)],
    });
    let lookup = |id| constants.get(id);
    assert_eq!(
        constant_requires_original_storage(handler, lookup),
        Some(false)
    );
    assert_eq!(
        constant_requires_original_storage(address, lookup),
        Some(true)
    );
}

mod fingerprints;
mod locations;
mod numeric_fit;

mod literals;
mod storage;
use helpers::constant_expression;
mod helpers;
