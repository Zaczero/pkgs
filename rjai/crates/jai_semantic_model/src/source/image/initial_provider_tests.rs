//! Initial admission owns selected records, not every record currently interned in the workspace.

use super::*;

#[test]
fn initial_provider_retains_both_callback_metadata_closures() {
    let owner = SemanticStoreOwner::new();
    let template = jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([83; 32]));
    let code_owner = jai_codetree::CodeSemanticOwner {
        source: jai_base::SourceOwnerIdentity::Template(template),
        file: jai_base::FileId(83),
        revision: jai_base::SourceRevision(1),
    };
    let target = crate::TargetSpec::of(crate::Target::Wasm64);
    let mut source = crate::test_fixtures::source_projection(&owner, Some(code_owner), target);
    let void = owner.intern_type(Type::Primitive(crate::PrimitiveType::Void));
    let address = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let byte = owner.intern_type(Type::Primitive(crate::PrimitiveType::U8));
    let callbacks = [3u8, 7].map(|n| {
        // This type occurs only inside the callable's selected signature.
        let bound = owner.intern_type(Type::FixedArray {
            element: byte,
            length: u64::from(n),
        });
        let signature = owner.intern_type(Type::Procedure {
            parameters: vec![],
            returns: vec![byte],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: vec![],
            calling_convention: crate::CallingConvention::C,
            context: false,
            variadic_parameter: None,
            specialization_key: vec![crate::ProcedureSpecialization {
                slot: crate::ProcedureSpecializationSlot::Generic(0),
                value: crate::ProcedureSpecializationValue::Type(bound),
            }],
        });
        let value = owner.intern_constant(crate::ConstantValue::ProcedureAddress {
            ty: address,
            symbol: format!("callback_{n}"),
            callable_signature: Some(signature),
            callable: crate::ExecutableCallableIdentity {
                specialization: None,
                origin: crate::ExecutableCallableOrigin::CallerSensitive {
                    source_identity: crate::SemanticFingerprint([83; 32]),
                    caller_fingerprint: [n; 32],
                    instruction: 0,
                    base_fingerprint: [0; 32],
                },
            },
        });
        (value, signature, bound)
    });
    let root = owner.intern_constant(crate::ConstantValue::Aggregate {
        ty: owner.intern_type(Type::FixedArray {
            element: address,
            length: 2,
        }),
        fields: callbacks.iter().map(|(value, ..)| (None, *value)).collect(),
    });
    let other = owner.intern_type(Type::FixedArray {
        element: byte,
        length: 99,
    });
    source.edit().constant_environment.insert("callbacks", root);
    let capture = source.capture_initial_provider().unwrap();
    assert_eq!(capture.owner_id(), owner.owner_id());
    assert_eq!(capture.universe_id(), owner.universe_id());
    assert_eq!(capture.code_owner(), Some(code_owner));
    assert_eq!(capture.target(), &target);
    assert_eq!(
        capture.access_origin(),
        Some(crate::MemberAccessOrigin::Template(template))
    );
    let records = capture.image_records();
    assert!(records.constant_record(root).is_some());
    for (value, signature, bound) in callbacks {
        assert!(Arc::ptr_eq(
            &records.constant_record(value).unwrap(),
            &owner.constants().get_shared(value).unwrap()
        ));
        for ty in [signature, bound] {
            assert!(Arc::ptr_eq(
                &records.type_record(ty).unwrap(),
                &owner.types().get_shared(ty).unwrap()
            ));
        }
    }
    assert!(records.type_record(other).is_none());
}
