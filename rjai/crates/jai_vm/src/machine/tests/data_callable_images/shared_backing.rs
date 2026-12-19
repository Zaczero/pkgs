//! A registered pointer and an original Program argument share one private callback slot.
use super::*;
use crate::machine::{
    ExactProcedureRef, NativeCallableSite, PreparedRetainedStorageFreeze, ProgramValueRead,
};

#[test]
fn registered_and_original_pointer_agree_on_one_private_callback_slot() {
    let provider = jai_semantic_model::ExecutableProviderDeclaration {
        source: jai_semantic_model::ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(91),
                instance: jai_base::UnitInstanceFingerprint([13; 32]),
            }),
            revision: jai_base::SourceRevision(1),
        },
        declaration_slot: 0,
        declaration_fingerprint: [17; 32],
    };
    let ([a, b], data, _) = callable_images_for(CallingConvention::Jai, Some(provider));
    let callback = data.roots[0].ty;
    let body = a
        .callable(data.relocations[0].callable.as_ref().unwrap())
        .unwrap();
    let source = a.image();
    let pointer = source
        .types
        .find(&Type::Pointer {
            pointee: callback,
            typed: true,
        })
        .unwrap();
    let mut machine = Machine::new().unwrap();
    let index = machine.register_executable(Arc::new(a.for_body(body)));
    let address = machine.procedure_value(index, None).unwrap();
    let issuer = jai_jir::CallableBodyIssuer::default();
    let crossed = jai_jir::CallableBodyIssuer::default();
    let issued = |program: &ExecutableInputProduct, issuer: &jai_jir::CallableBodyIssuer| {
        let selected = program.for_body(body);
        let issued = Arc::new(issuer.certify(selected.certified_reference().unwrap()));
        ReferenceInterpretation::Procedure(
            ExactProcedureRef::new(
                Arc::new(selected.with_callable_issuance(issued).unwrap()),
                None,
                Some(callback),
            )
            .unwrap(),
        )
    };
    let original = Representation::from_reference(address.to_le_bytes(), issued(&a, &issuer));
    let node = machine.memory.allocate(16, 8).unwrap();
    let base = machine.memory.storage_reference(node.address()).unwrap();
    let slot = base.offset_bytes(8).unwrap();
    machine
        .memory
        .domain()
        .write_reference(&slot, &original)
        .unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("shared callback").unwrap();
    super::super::compiler_data::publish_value(
        &mut machine,
        &mut store,
        workspace,
        &base.pointer_representation(),
    );
    let compiler = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    let key = GlobalKey::new(jai_base::UnitId(91), GlobalDeclarationId(3));
    let global = machine
        .memory
        .place_global(key.clone(), &memory::GlobalPlacement {
            image: a.shared_image(),
            ty: pointer,
            size: 8,
            alignment: 8,
            initial: memory::GlobalInitialValue::Zeroed,
        })
        .unwrap();
    let global = machine.memory.storage_reference(global).unwrap();
    machine
        .memory
        .domain()
        .write_reference(&global, &slot.pointer_representation())
        .unwrap();
    let projection = machine.global_projection(key).unwrap().unwrap();
    let placed = crate::machine::MachineValue::from_file_initializer(projection.clone()).unwrap();
    let allocation = base.value_key().allocation;
    let expected = placed.file_backing_callable(allocation, 8).unwrap();
    assert!(expected.issued_by(&issuer));
    assert!(placed.file_backing_callable(allocation, 0).is_none());
    assert!(
        placed
            .file_backing_callable(global.value_key().allocation, 8)
            .is_none()
    );
    let argument = ProgramValueRead::from_projection(projection);
    for (program, authority, agrees) in [
        (&a, &issuer, true),
        (&b, &issuer, false),
        (&a, &crossed, false),
    ] {
        // Preserve the address, byte lanes, offset, and fragment correlation;
        // only the selected Program or issuer can distinguish a crossed use.
        let second = original
            .try_map_references(|_| Ok::<_, std::convert::Infallible>(issued(program, authority)))
            .unwrap();
        machine
            .memory
            .domain()
            .write_reference(&slot, &second)
            .unwrap();
        let mut discovery =
            crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
        discovery
            .add_root("file", pointer, crate::Value::Machine {
                ty: pointer,
                value: placed.clone(),
            })
            .unwrap();
        let edges = discovery.discover_native_dependencies().unwrap();
        let [edge] = edges.as_slice() else {
            panic!("expected one backing callback")
        };
        assert_eq!(edge.relocation.offset, 8);
        assert!(
            edge.prepared_occurrences
                .contains(&(NativeCallableSite::RetainedAllocation(allocation), 8))
        );
        let [observed] = edge.certificates.as_slice() else {
            panic!("expected one backing certificate")
        };
        assert_eq!(expected.same_relocation_certificate(observed), agrees);
        let mut prepared = PreparedRetainedStorageFreeze::for_native_output();
        prepared
            .include_program_value(argument.clone(), body.universe, pointer, source.target)
            .unwrap();
        let found = prepared.take_native_callable_occurrences().unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].0, NativeCallableSite::Backing(0));
        assert_eq!(found[0].1.range, 8..16);
        let mut builder =
            crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
        builder.bind_compiler_data(&compiler);
        let result = builder
            .with_prepared_argument_roots(prepared, vec![("original".into(), pointer, 8)])
            .unwrap()
            .build_native();
        if !agrees {
            assert!(
                matches!(result, Err(crate::DataImageError::InvalidValue { ref message, .. }) if message.contains("disagree on shared native backing")),
                "{result:?}"
            );
            continue;
        }
        let native = result.unwrap();
        let certs = native.certified_callables().collect::<Vec<_>>();
        let [(site, certificate)] = certs.as_slice() else {
            panic!("expected one callable relocation")
        };
        assert!(certificate.same_relocation_certificate(found[0].1.certificate.as_ref().unwrap()));
        assert!(certificate.issued_by(&issuer));
        let occurrences = native.prepared_occurrences(site);
        assert_eq!(occurrences.len(), 3);
        assert!(occurrences.contains(&(NativeCallableSite::RetainedAllocation(allocation), 8)));
        assert!(occurrences.contains(&(NativeCallableSite::Backing(0), 8)));
        assert!(
            occurrences.contains(&(NativeCallableSite::Compiler(base.value_key().allocation), 8))
        );
        let (image, globals, _) = native.into_parts();
        let image = image.unwrap();
        assert_eq!(
            image.allocations.len(),
            2,
            "detached argument plus one shared backing"
        );
        let registered = &globals.values().next().unwrap().relocations[0];
        let edge = image
            .relocations
            .iter()
            .find(|r| r.offset == image.roots[0].offset)
            .unwrap();
        assert_eq!(registered.target, edge.target);
        assert_eq!((registered.addend, edge.addend), (0, 8));
        let DataImageRelocationTarget::Allocation(symbol) = &edge.target else {
            panic!("expected backing")
        };
        let shared = image
            .allocations
            .iter()
            .find(|a| &a.symbol == symbol)
            .unwrap();
        let callback_slot = image
            .relocations
            .iter()
            .find(|r| r.offset == shared.offset + 8)
            .unwrap();
        assert_eq!(callback_slot.callable, body.callable_identity());
        assert_eq!(callback_slot.callable_signature, Some(callback));
    }
}
