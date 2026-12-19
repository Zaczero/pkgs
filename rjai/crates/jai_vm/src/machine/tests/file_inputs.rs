//! The runtime's file projection cannot anticipate a pending initializer or
//! substitute the receiver's own equal-looking body for a reached callable.
use super::*;
use crate::machine::{
    FileInputBinding, FileInputClosureError, GlobalInitialization, GlobalInitializerGroup,
    GlobalInitializerValue, MachineValue, Registers,
};

fn file(slot: u32) -> GlobalKey {
    GlobalKey::new(jai_base::UnitId(9), GlobalDeclarationId(slot))
}

/// The verified caller loads exactly one declared File and names no other slot.
pub(super) fn reader(
    fixture: Fixture,
    slot: GlobalKey,
    ty: TypeId,
) -> Arc<jai_jir::CertifiedJirProgram> {
    let body = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
        universe: fixture.stores.universe_id(),
        ..key(9).identity().clone()
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![ty]));
    builder.set_runtime(false);
    let block = builder.create_block();
    let place = builder.add_global_place(ty, 8, slot, "read_file");
    let value = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let image = jai_jir::FrozenSemanticImage::from_function(
        fixture.stores.finish(),
        fixture.target,
        jai_semantic_model::MetadataOwnerId(1),
        [],
        [],
        &function,
    )
    .unwrap();
    let graph = jai_jir::ExecutableGraph::new(
        BTreeMap::from([(body.clone(), function)]),
        Default::default(),
        Default::default(),
        [body.clone()].into(),
    )
    .unwrap();
    Arc::new(
        jai_jir::CertifiedJirProgram::seal(
            graph,
            image,
            jai_jir::JirRootKind::Program {
                entry: body.clone(),
            },
            jai_jir::JirCertificationIdentity {
                universe: body.universe,
                target: fixture.target,
                execution_owner: jai_semantic_model::MetadataOwnerId(1),
            },
            jai_jir::JirCapabilitySet::compile_time_vm(),
            None,
        )
        .unwrap(),
    )
}

#[test]
fn pending_file_input_reveals_its_original_pointer_target_only_on_publication() {
    let mut f = Fixture::new();
    let word = f.primitive(PrimitiveType::S64);
    let ptr = f.types.intern(Type::Pointer {
        pointee: word,
        typed: true,
    });
    let mut receiver = Fixture::new();
    let recv_word = receiver.primitive(PrimitiveType::S64);
    let recv_ptr = receiver.types.intern(Type::Pointer {
        pointee: recv_word,
        typed: true,
    });
    let program = reader(receiver, file(1), recv_ptr);
    let mut binding = FileInputBinding::new(&program);
    let group = GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let lookup = |key: &GlobalKey, ready: bool| {
        if *key == file(1) {
            Ok(Global {
                ty: ptr,
                symbol: Some("read_file".into()),
                initialization: GlobalInitialization::Pending(ticket.clone()),
            })
        } else if ready && *key == file(2) {
            Ok(Global {
                ty: word,
                symbol: None,
                initialization: GlobalInitialization::Ready(None),
            })
        } else {
            Err(key.clone())
        }
    };
    assert!(
        matches!(binding.advance(|key|lookup(key,false)),Err(FileInputClosureError::Pending(k,t)) if k==file(1) && t.same_issuer(&ticket))
    );
    // Real allocation and pointer provenance; not a symbol installed in the reader.
    let bodies = Bodies::default();
    for (key, ty) in [(file(7), ptr), (file(2), word)] {
        bodies.globals.borrow_mut().insert(key, Global {
            ty,
            symbol: None,
            initialization: GlobalInitialization::Ready(None),
        });
    }
    let mut machine = Machine::new().unwrap();
    let image = f.image();
    let inputs = bodies.execution_inputs(&image);
    let mut regs = Registers::default();
    let pointer = machine
        .global_address(&mut regs, &image, &inputs, file(7), None)
        .unwrap();
    machine
        .global_address(&mut regs, &image, &inputs, file(2), None)
        .unwrap();
    let target = machine.memory.global_storage(file(2)).unwrap();
    // SAFETY: this test owns both allocated globals and no native access overlaps.
    unsafe {
        machine
            .memory
            .write_pointer_representation(pointer, &target.allocation.into_representation())
    }
    .unwrap();
    let original =
        MachineValue::from_projection(machine.global_projection(file(7)).unwrap().unwrap());
    assert!(
        group.publish(vec![Some(GlobalInitializerValue::Retained(original))].into_boxed_slice())
    );
    assert!(
        matches!(binding.advance(|key|lookup(key,false)),Err(FileInputClosureError::Lookup(key)) if key==file(2))
    );
    binding
        .advance(|key| {
            assert_eq!(key, &file(2), "retry only the newly reached target");
            lookup(key, true)
        })
        .unwrap();
    let bound = binding.finish().unwrap();
    assert_eq!(
        bound.files(),
        &std::collections::BTreeSet::from([file(1), file(2)])
    );
    assert!(
        !bound.files().contains(&file(7)),
        "the producer's scratch slot is not a dependency"
    );
}
