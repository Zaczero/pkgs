use super::{ProcedureSignatureComparison, procedure_signature_compatible};
use crate::{CallingConvention, PrimitiveType, ProcedureParameter, Type, TypeId, TypeInterner};

fn signature(
    parameter_type: TypeId,
    return_type: TypeId,
    calling_convention: CallingConvention,
    context: bool,
    has_default: bool,
    variadic_parameter: Option<usize>,
) -> Type {
    Type::Procedure {
        parameters: vec![ProcedureParameter {
            name: Some("value".into()),
            ty: parameter_type,
            default_source: has_default.then_some(crate::ProcedureDefaultSource {
                header: crate::ExecutableProviderDeclaration {
                    source: crate::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: jai_base::UnitId(1),
                                instance: jai_base::UnitInstanceFingerprint::standalone(
                                    "/fixture/callback.jai",
                                    "test",
                                    "test",
                                    "user",
                                ),
                            },
                        ),
                        revision: jai_base::SourceRevision(1),
                    },
                    declaration_slot: 0,
                    declaration_fingerprint: [0x39; 32],
                },
                slot: 0,
            }),
            using: false,
            policy: crate::ProcedureParameterPolicy::Runtime,
        }],
        returns: vec![return_type],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention,
        context,
        variadic_parameter,
        specialization_key: Vec::new(),
    }
}

#[test]
fn original_defaults_distinguish_type_values_without_changing_assignment_shape() {
    let mut types = TypeInterner::new();
    let integer = types
        .find(&Type::Primitive(PrimitiveType::S32))
        .expect("s32 is pre-interned");
    let first = signature(integer, integer, CallingConvention::Jai, true, true, None);
    let first_id = types.intern(first.clone());
    for different_header in [false, true] {
        let mut second = first.clone();
        let Type::Procedure { parameters, .. } = &mut second else {
            unreachable!()
        };
        let source = parameters[0].default_source.as_mut().unwrap();
        if different_header {
            source.header.declaration_slot += 1;
        } else {
            source.slot += 1;
        }
        let second_id = types.intern(second.clone());
        assert_ne!(first_id, second_id);
        assert_eq!(types.intern(second), second_id);
        for (actual, expected) in [(first_id, second_id), (second_id, first_id)] {
            assert!(procedure_signature_compatible(
                actual,
                expected,
                ProcedureSignatureComparison::PROCEDURE_VALUE,
                |ty| types.get(ty).cloned(),
            ));
        }
    }
}

#[test]
fn persistent_default_identity_uses_original_provider_and_flattened_slot() {
    let mut types = TypeInterner::new();
    let integer = types.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
    let first = signature(integer, integer, CallingConvention::Jai, true, true, None);
    let first_id = types.intern(first.clone());
    let mut constants = crate::ConstantInterner::new();
    let first_value = constants.intern(crate::ConstantValue::Type(first_id));
    let first_identity = constants.stable_fingerprint(first_value, &types).unwrap();
    for changed in ["provider", "declaration", "formal"] {
        let mut second = first.clone();
        let Type::Procedure { parameters, .. } = &mut second else {
            unreachable!()
        };
        let source = parameters[0].default_source.as_mut().unwrap();
        match changed {
            "provider" => {
                source.header.source.owner =
                    source.header.source.owner.map_instance(|mut owner| {
                        owner.instance.0[0] ^= 1;
                        owner
                    });
            },
            "declaration" => source.header.declaration_fingerprint[0] ^= 1,
            "formal" => source.slot += 1,
            _ => unreachable!(),
        }
        let second_id = types.intern(second);
        let second_value = constants.intern(crate::ConstantValue::Type(second_id));
        assert_ne!(
            first_identity,
            constants.stable_fingerprint(second_value, &types).unwrap(),
            "{changed}",
        );
        assert!(procedure_signature_compatible(
            first_id,
            second_id,
            ProcedureSignatureComparison::PROCEDURE_VALUE,
            |ty| types.get(ty).cloned(),
        ));
    }
}

#[test]
fn persistent_default_identity_ignores_local_header_ids_and_graph_interning_order() {
    let build =
        |perturb: bool| {
            let mut types = TypeInterner::new();
            if perturb {
                let byte = types.find(&Type::Primitive(PrimitiveType::U8)).unwrap();
                types.intern(Type::ArrayView { element: byte });
            }
            let integer = types.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
            let mut ty = signature(integer, integer, CallingConvention::C, false, true, None);
            if perturb {
                let Type::Procedure { parameters, .. } = &mut ty else {
                    unreachable!()
                };
                let source = parameters[0].default_source.as_mut().unwrap();
                source.header.source.owner = source.header.source.owner.map_instance(|owner| {
                    jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(901),
                        ..owner
                    }
                });
                source.header.source.revision = jai_base::SourceRevision(702);
                source.header.declaration_slot = 503;
            }
            let id = types.intern(ty);
            let mut constants = crate::ConstantInterner::new();
            let value = constants.intern(crate::ConstantValue::Type(id));
            constants.stable_fingerprint(value, &types).unwrap()
        };
    assert_eq!(build(false), build(true));
}

#[test]
fn procedure_conversion_preserves_callable_contract() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("s32 is pre-interned");
        let s64 = types
            .find(&Type::Primitive(PrimitiveType::S64))
            .expect("s64 is pre-interned");
        let expected = types.intern(signature(
            s32,
            s32,
            CallingConvention::C,
            false,
            false,
            None,
        ));
        let with_default =
            types.intern(signature(s32, s32, CallingConvention::C, false, true, None));
        // Omitted arguments belong to the static type-use header,
        // independently of the implementation's default declarations.
        for (actual, expected) in [(with_default, expected), (expected, with_default)] {
            assert!(procedure_signature_compatible(
                actual,
                expected,
                ProcedureSignatureComparison::PROCEDURE_VALUE,
                |type_id| types.get(type_id).cloned(),
            ));
        }

        let rejected = [
            ("procedure directive", {
                let mut ty = signature(s32, s32, CallingConvention::C, false, false, None);
                let Type::Procedure { directives, .. } = &mut ty else {
                    unreachable!();
                };
                *directives = jai_base::ProcFlags::MUST.directives();
                ty
            }),
            (
                "calling convention",
                signature(s32, s32, CallingConvention::Jai, false, false, None),
            ),
            (
                "implicit Context",
                signature(s32, s32, CallingConvention::C, true, false, None),
            ),
            (
                "parameter type",
                signature(s64, s32, CallingConvention::C, false, false, None),
            ),
            ("required-bake parameter", {
                let mut ty = signature(s32, s32, CallingConvention::C, false, false, None);
                let Type::Procedure { parameters, .. } = &mut ty else {
                    unreachable!();
                };
                parameters[0].policy = crate::ProcedureParameterPolicy::RequiredBake;
                ty
            }),
            ("auto-bake parameter", {
                let mut ty = signature(s32, s32, CallingConvention::C, false, false, None);
                let Type::Procedure { parameters, .. } = &mut ty else {
                    unreachable!();
                };
                parameters[0].policy = crate::ProcedureParameterPolicy::AutoBake;
                ty
            }),
            (
                "return type",
                signature(s32, s64, CallingConvention::C, false, false, None),
            ),
            (
                "variadic position",
                signature(s32, s32, CallingConvention::C, false, false, Some(0)),
            ),
        ]
        .map(|(facet, ty)| (facet, types.intern(ty)));

        for (facet, actual) in rejected {
            assert!(
                !procedure_signature_compatible(
                    actual,
                    expected,
                    ProcedureSignatureComparison::PROCEDURE_VALUE,
                    |type_id| types.get(type_id).cloned(),
                ),
                "conversion changed the {facet} contract"
            );
        }
    });
}
