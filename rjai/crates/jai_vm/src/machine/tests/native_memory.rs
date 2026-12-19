use std::sync::Arc;

use jai_ffi::{FfiValue, NativeSignature, NativeSignatureKey};
use jai_jir::HostEffectRequest;
use jai_memory::Representation;
use jai_semantic_model::{ExecutableCallingConvention, Type};

use super::*;
use crate::machine::decode::{Kind, NativeCall, Width};
use crate::machine::exec::SlotWindow;
use crate::machine::{ExecutionInputs, ReferenceInterpretation, Registers};

const PROVIDER: &str = r#"
#include <stdint.h>

typedef int64_t (*Callback)(int64_t **);

EXPORT int64_t replace_before_callback(int64_t **shared, int64_t *before,
                                int64_t *after, Callback callback) {
    *shared = before;
    return callback(shared);
}

EXPORT int64_t overwrite_after_callback(int64_t **shared, int64_t *before,
                                 int64_t *after, Callback callback) {
    *shared = before;
    int64_t result = callback(shared);
    *shared = after;
    return result;
}

EXPORT int64_t unrelated_value(int64_t value) {
    return value + 1;
}

EXPORT int64_t *choose_view_pointer(int64_t second, int64_t *first, int64_t *other) {
    return second ? other : first;
}

EXPORT int64_t inspect_pointer(const void *pointer) {
    return pointer ? 42 : 0;
}

struct IntView { int64_t count; const int64_t *data; };
EXPORT const struct IntView *int_view(void) {
    static const int64_t values[] = {17, 42};
    static const struct IntView view = {2, values};
    return &view;
}

typedef struct { const __int128 *values[2]; } PointerPair;
EXPORT int64_t inspect_pointer_pair(PointerPair pair) {
    return pair.values[0] && pair.values[1] ? 42 : 0;
}
typedef struct { int64_t count; const __int128 **data; } PointerView;
EXPORT int64_t inspect_pointer_view(PointerView view) {
    return view.count;
}
EXPORT int64_t inspect_callback_publication(void **cell, void *opaque,
                                     int64_t (*publish)(void **, void *)) {
    publish(cell, opaque);
    return *cell == 0 ? 17 : *(const uint8_t *)*cell;
}
EXPORT int64_t mutate_callback_publication(int64_t ***cell, int64_t *after,
                                    int64_t (*publish)(int64_t ***)) {
    publish(cell);
    if (*cell == 0) return -1;
    int64_t before = ***cell;
    **cell = after;
    ***cell += 9;
    return before;
}
"#;

pub(super) fn compile_provider(root: &jai_test_support::TestRoot) -> std::path::PathBuf {
    super::cold_load::compile_shared(root, "native_memory", PROVIDER, false)
}

fn callback_body(fixture: &mut Fixture, signature_id: u32, write_replacement: bool) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer_s64 = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pointer_pointer_s64 = fixture.types.intern(Type::Pointer {
        pointee: pointer_s64,
        typed: true,
    });
    let mut callback_signature = signature(vec![pointer_pointer_s64], vec![s64]);
    callback_signature.calling_convention = ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(signature_id), callback_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let shared = builder
        .add_block_parameter(entry, pointer_pointer_s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let pointer_place = builder
        .append_project_dereference(entry, shared, pointer_s64, 8, None)
        .unwrap();
    if write_replacement {
        let local = builder.add_stack_place(s64, 8);
        builder.append_alloc_stack(entry, local, None).unwrap();
        let local_value = fixture.integer(202);
        let local_value = builder
            .append_constant(entry, s64, local_value, None)
            .unwrap();
        builder
            .append_store(entry, local, local_value, None)
            .unwrap();
        let local_pointer = builder
            .append_address_of(entry, pointer_s64, local, None)
            .unwrap();
        builder
            .append_store(entry, pointer_place, local_pointer, None)
            .unwrap();
    }
    let pointer = builder.append_load(entry, pointer_place, None).unwrap();
    let value_place = builder
        .append_project_dereference(entry, pointer, s64, 8, None)
        .unwrap();
    let value = builder.append_load(entry, value_place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn native_call(fixture: &mut Fixture) -> NativeCall {
    let s64 = fixture
        .types
        .find(&Type::Primitive(PrimitiveType::S64))
        .unwrap();
    let pointer_s64 = fixture.types.find(&Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pointer_pointer_s64 = fixture.types.find(&Type::Pointer {
        pointee: pointer_s64.unwrap(),
        typed: true,
    });
    let void = fixture.primitive(PrimitiveType::Void);
    let pointer_void = fixture.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let signature = Arc::new(
        NativeSignature::prepare(
            &fixture.types,
            &fixture.aggregates,
            &fixture.target,
            "native pointer handoff",
            &NativeSignatureKey {
                calling_convention: ExecutableCallingConvention::C,
                has_context: false,
                arguments: vec![
                    pointer_pointer_s64.unwrap(),
                    pointer_s64.unwrap(),
                    pointer_s64.unwrap(),
                    pointer_void,
                ],
                result: Some(s64),
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .expect("prepare native pointer handoff signature"),
    );
    NativeCall {
        arguments: vec![
            (0, Kind::Pointer),
            (8, Kind::Pointer),
            (16, Kind::Pointer),
            (24, Kind::Pointer),
        ],
        result: Some((
            32,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature,
    }
}

fn allocate_i64(memory: &Memory, value: i64) -> crate::machine::memory::StorageReference {
    let allocation = memory.allocate(8, 8).unwrap();
    memory
        .write(allocation.address(), &value.to_le_bytes())
        .unwrap();
    allocation.reference
}

#[test]
fn native_pointer_admission_distinguishes_source_layout_from_host_handles() {
    let mut fixture = Fixture::new();
    let i128_type = fixture.primitive(PrimitiveType::S128);
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: i128_type,
        typed: true,
    });
    let byte_pointer = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: true,
    });
    let result_type = fixture.primitive(PrimitiveType::S64);
    let target = jai_semantic_model::TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    fixture.target = target;
    let call = |argument| NativeCall {
        arguments: vec![(0, Kind::Pointer)],
        result: Some((
            8,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &target,
                "inspect_pointer",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![argument],
                    result: Some(result_type),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let root = jai_test_support::TestRoot::new("native-pointer-layout");
    let library_path = compile_provider(&root);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "inspect_pointer").unwrap();
    let mut machine = Machine::new().unwrap();
    let source = machine.memory.allocate(32, 8).unwrap();
    let offset = if source.reference.address().is_multiple_of(16) {
        8
    } else {
        0
    };
    let source_reference = source.reference.offset_bytes(offset).unwrap();
    let mut slot_storage = Representation::uninitialized(16).unwrap();
    let mut slots = SlotWindow::new(&mut slot_storage, 0..16).unwrap();
    slots.write_reference(0, source_reference.clone()).unwrap();
    let error = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &call(pointer),
            &mut slots,
            Default::default(),
        )
        .err()
        .expect("incompatible source-owned pointee must be refused");
    assert!(
        error.to_string().contains("requires host alignment 16"),
        "{error}"
    );
    assert!(
        machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &call(byte_pointer),
                &mut slots,
                Default::default()
            )
            .is_ok(),
        "the same source bytes may be borrowed as a byte buffer"
    );
    let aligned_offset = if offset == 0 { 8 } else { 0 };
    slots
        .write_reference(0, source.reference.offset_bytes(aligned_offset).unwrap())
        .unwrap();
    assert!(
        machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &call(pointer),
                &mut slots,
                Default::default()
            )
            .is_ok(),
        "a source allocation with actual host alignment remains usable"
    );
    let host = 123_u128;
    slots
        .write_interpretation(
            0,
            (&raw const host).addr() as u64,
            ReferenceInterpretation::NativePointer,
        )
        .unwrap();
    assert!(
        machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &call(pointer),
                &mut slots,
                Default::default()
            )
            .is_ok(),
        "a host-owned opaque handle does not lend target storage"
    );
    slots
        .write_interpretation(
            0,
            source.reference.address(),
            ReferenceInterpretation::OpaqueAddress,
        )
        .unwrap();
    let error = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &call(byte_pointer),
            &mut slots,
            Default::default(),
        )
        .err()
        .expect("address coincidence must not grant a managed allocation lease");
    assert!(error.to_string().contains("opaque address"), "{error}");
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn native_aggregate_checks_each_embedded_source_pointer_before_entry() {
    let mut fixture = Fixture::new();
    let wide = fixture.primitive(PrimitiveType::S128);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: wide,
        typed: true,
    });
    let pair = fixture.types.intern(Type::FixedArray {
        element: pointer,
        length: 2,
    });
    let result = fixture.primitive(PrimitiveType::S64);
    let target = TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    fixture.target = target;
    let native = NativeCall {
        arguments: vec![(0, Kind::Bytes(16))],
        result: Some((
            16,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &target,
                "inspect_pointer_pair",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![pair],
                    result: Some(result),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let root = jai_test_support::TestRoot::new("native-aggregate-pointer-layout");
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(compile_provider(&root)),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "inspect_pointer_pair").unwrap();
    let mut machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(32, 8).unwrap();
    let misalignment = if allocation.reference.address().is_multiple_of(16) {
        8
    } else {
        0
    };
    let host = 9_u128;
    let mut storage = Representation::uninitialized(24).unwrap();
    let mut slots = SlotWindow::new(&mut storage, 0..24).unwrap();
    slots
        .write_interpretation(
            0,
            (&raw const host).addr() as u64,
            ReferenceInterpretation::NativePointer,
        )
        .unwrap();
    slots
        .write_reference(8, allocation.reference.offset_bytes(misalignment).unwrap())
        .unwrap();
    let error = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &native,
            &mut slots,
            Default::default(),
        )
        .err()
        .expect("second embedded source pointer must not reach the host provider");
    assert!(
        error.to_string().contains("requires host alignment 16"),
        "{error}"
    );
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn native_pointer_admission_checks_transitive_source_storage() {
    let mut fixture = Fixture::new();
    let wide = fixture.primitive(PrimitiveType::S128);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: wide,
        typed: true,
    });
    let pointer_to_pointer = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let result = fixture.primitive(PrimitiveType::S64);
    fixture.target = TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    let native = NativeCall {
        arguments: vec![(0, Kind::Pointer)],
        result: Some((
            8,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &fixture.target,
                "inspect_pointer",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![pointer_to_pointer],
                    result: Some(result),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let root = jai_test_support::TestRoot::new("native-transitive-pointer-layout");
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(compile_provider(&root)),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "inspect_pointer").unwrap();
    let mut machine = Machine::new().unwrap();
    let target = machine.memory.allocate(32, 8).unwrap();
    let misalignment = if target.reference.address().is_multiple_of(16) {
        8
    } else {
        0
    };
    let leaf = target.reference.offset_bytes(misalignment).unwrap();
    let outer = machine.memory.allocate(8, 8).unwrap();
    machine
        .memory
        .write_reference(&outer.reference, &leaf.pointer_representation())
        .unwrap();
    let mut storage = Representation::uninitialized(16).unwrap();
    let mut slots = SlotWindow::new(&mut storage, 0..16).unwrap();
    slots.write_reference(0, outer.reference).unwrap();
    let error = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &native,
            &mut slots,
            Default::default(),
        )
        .err()
        .expect("a nested incompatible pointer must be refused before native entry");
    assert!(
        error.to_string().contains("requires host alignment 16"),
        "{error}"
    );
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn native_array_descriptor_supports_bounded_indexing_and_slicing() {
    let root = jai_test_support::TestRoot::new("native-array-descriptor");
    let library = compile_provider(&root);
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let view = fixture.types.intern(Type::ArrayView { element });
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: view,
        typed: true,
    });
    let zero = fixture.integer(0);
    let one = fixture.integer(1);
    let mut bodies = Bodies::default();
    for (id, slice) in [(1032, false), (1033, true)] {
        let binding = super::cold_load::foreign_binding(&library, "int_view", pointer, id);
        let mut builder = FunctionBuilder::new(SignatureId(id), signature(vec![], vec![element]));
        builder.set_runtime(false);
        let entry = builder.create_block();
        let resume = builder.create_block();
        let descriptor = builder
            .add_block_parameter(resume, pointer, jai_jir::ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: HostEffectRequest::CallForeignByName { binding },
                    arguments: Vec::new(),
                    result: Some(descriptor),
                    additional_results: Vec::new(),
                    resume,
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
        let place = builder
            .append_project_dereference(resume, descriptor, view, 8, None)
            .unwrap();
        let one = builder.append_constant(resume, element, one, None).unwrap();
        let (place, index) = if slice {
            let subview = builder
                .append_array_view_from_array(resume, view, place, one, one, None)
                .unwrap();
            let local = builder.add_stack_place(view, 8);
            builder.append_alloc_stack(resume, local, None).unwrap();
            builder.append_store(resume, local, subview, None).unwrap();
            let zero = builder
                .append_constant(resume, element, zero, None)
                .unwrap();
            (local, zero)
        } else {
            (place, one)
        };
        let item = builder
            .append_project_index_at(resume, place, index, element, 8, true, None)
            .unwrap();
        let result = builder.append_load(resume, item, None).unwrap();
        builder
            .set_terminator(
                resume,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let entry = key(id);
        bodies
            .functions
            .insert(entry.clone(), builder.finish().unwrap());
        let mut machine = Machine::new().unwrap();
        let super::super::Outcome::Returned(values) = machine
            .run(
                bodies.execution_inputs(&fixture.image()),
                &entry,
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("native view did not return, slice={slice}")
        };
        assert_eq!(
            values.bytes(0).unwrap(),
            42_i64.to_le_bytes(),
            "slice={slice}"
        );
        drop(values);
        close_test_machine(machine);
    }
}

#[test]
fn native_descriptor_checks_every_pointed_to_element() {
    let mut fixture = Fixture::new();
    let wide = fixture.primitive(PrimitiveType::S128);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: wide,
        typed: true,
    });
    let view = fixture.types.intern(Type::ArrayView { element: pointer });
    let result = fixture.primitive(PrimitiveType::S64);
    fixture.target = TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    let native = NativeCall {
        arguments: vec![(0, Kind::Bytes(16))],
        result: Some((
            16,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &fixture.target,
                "inspect_pointer_view",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![view],
                    result: Some(result),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let root = jai_test_support::TestRoot::new("native-pointer-view-layout");
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(compile_provider(&root)),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "inspect_pointer_view").unwrap();
    let mut machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(32, 8).unwrap();
    let misaligned = if allocation.reference.address().is_multiple_of(16) {
        8
    } else {
        0
    };
    let aligned = if misaligned == 0 { 8 } else { 0 };
    let elements = machine.memory.allocate(16, 8).unwrap();
    for (offset, source_offset) in [(0, aligned), (8, misaligned)] {
        machine
            .memory
            .write_reference(
                &elements.reference.offset_bytes(offset).unwrap(),
                &allocation
                    .reference
                    .offset_bytes(source_offset)
                    .unwrap()
                    .pointer_representation(),
            )
            .unwrap();
    }
    let mut storage = Representation::uninitialized(24).unwrap();
    let mut slots = SlotWindow::new(&mut storage, 0..24).unwrap();
    slots.write(0, &2_i64.to_le_bytes()).unwrap();
    slots.write_reference(8, elements.reference).unwrap();
    let error = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &native,
            &mut slots,
            Default::default(),
        )
        .err()
        .expect("second view element must be checked before native entry");
    assert!(
        error.to_string().contains("requires host alignment 16"),
        "{error}"
    );
    slots.write(0, &0_i64.to_le_bytes()).unwrap();
    assert!(
        machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &native,
                &mut slots,
                Default::default(),
            )
            .is_ok(),
        "an empty view does not lend its elements"
    );
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn typed_native_admission_preserves_execution_termination() {
    let mut fixture = Fixture::new();
    let ty = fixture.primitive(PrimitiveType::S64);
    let machine = Machine::new().unwrap();
    let cell = allocate_i64(&machine.memory, 173);
    let cancelled = crate::VmExecutionBudget::unlimited();
    cancelled.cancel();
    let expired = crate::VmExecutionBudget::with_limits(None, Some(std::time::Instant::now()));
    for budget in [cancelled, expired] {
        let root = crate::machine::foreign::TypedNativeRoot {
            reference: cell.clone(),
            target: crate::machine::foreign::NativeStorageTarget::Typed(ty),
            argument: 0,
            count: None,
        };
        let fault = machine
            .memory
            .prepare_typed_native_visibility(
                Vec::new(),
                vec![root],
                &[],
                &fixture.image(),
                Some(&budget),
            )
            .err()
            .expect("interrupted before native custody");
        assert_eq!(
            fault.kind,
            crate::machine::Fault::execution_budget(budget.poll().unwrap_err()).kind
        );
    }
}

#[test]
fn native_overlapping_suffix_views_visit_distinct_typed_storage_linearly() {
    fn visits(count: u64) -> usize {
        let mut fixture = Fixture::new();
        let integer = fixture.primitive(PrimitiveType::S64);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: integer,
            typed: true,
        });
        let machine = Machine::new().unwrap();
        let leaf = allocate_i64(&machine.memory, 173);
        let cells = machine.memory.allocate(count * 8, 8).unwrap();
        for index in 0..count {
            machine
                .memory
                .write_reference(
                    &cells.reference.offset_bytes(i128::from(index * 8)).unwrap(),
                    &leaf.pointer_representation(),
                )
                .unwrap();
        }
        let roots = (0..count)
            .map(|index| crate::machine::foreign::TypedNativeRoot {
                reference: cells.reference.offset_bytes(i128::from(index * 8)).unwrap(),
                target: crate::machine::foreign::NativeStorageTarget::Typed(pointer),
                argument: index as usize,
                count: Some(count - index),
            })
            .collect();
        crate::machine::memory::take_typed_native_visits();
        let prepared = machine
            .memory
            .prepare_typed_native_visibility(Vec::new(), roots, &[], &fixture.image(), None)
            .unwrap();
        assert!(matches!(
            prepared,
            crate::machine::memory::NativeVisibilityPreparation::Ready(_)
        ));
        let visits = crate::machine::memory::take_typed_native_visits();
        assert!(
            visits >= count as usize,
            "the production work queue was observed"
        );
        assert!(
            visits <= count as usize * 8,
            "{count} suffixes performed {visits} visits"
        );
        visits
    }
    let small = visits(64);
    let large = visits(128);
    assert!(
        large <= 3 * small,
        "suffix validation grew from {small} to {large} visits"
    );
}

#[test]
fn callback_store_rejects_incompatible_layout_before_c_observes_the_new_edge() {
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let wide = fixture.primitive(PrimitiveType::S128);
    let integer = fixture.primitive(PrimitiveType::S64);
    let void = fixture.primitive(PrimitiveType::Void);
    let definition = fixture
        .aggregates
        .allocate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Callback_Publication_Layout".into(),
            source_fingerprint: 0x5124,
        });
    let record = fixture.aggregates.get_mut(definition).unwrap();
    record.publish_test_fields(vec![
        (
            "lead".into(),
            jai_semantic_model::test_fixtures::default_field(byte),
            Vec::new(),
        ),
        (
            "wide".into(),
            jai_semantic_model::test_fixtures::default_field(wide),
            Vec::new(),
        ),
    ]);
    record.source_complete = true;
    let record_type = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: record_type,
        typed: true,
    });
    let cell_type = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let opaque = fixture.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    fixture.target = TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    let callback_key = key(5124);
    let mut callback_signature = signature(vec![cell_type, pointer], vec![integer]);
    callback_signature.calling_convention = ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(5124), callback_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let cell = builder
        .add_block_parameter(entry, cell_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let target = builder
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = builder
        .append_project_dereference(entry, cell, pointer, 8, None)
        .unwrap();
    builder.append_store(entry, place, target, None).unwrap();
    let one = fixture.integer(1);
    let one = builder.append_constant(entry, integer, one, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![one] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(callback_key.clone(), builder.finish().unwrap());
    let inputs: Rc<dyn ExecutionInputs> = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let callback = machine
        .procedure_address(&inputs, &callback_key, "publish_layout")
        .unwrap();
    let function = machine.function_id(&inputs, &callback_key).unwrap();
    let callback_reference = machine.procedure_reference(function).unwrap().unwrap();
    let cell = machine.memory.allocate(8, 8).unwrap();
    machine.memory.write(cell.address(), &[0; 8]).unwrap();
    let target = machine.memory.allocate(24, 8).unwrap();
    let mut initial = [0; 24];
    initial[0] = 9;
    machine.memory.write(target.address(), &initial).unwrap();
    let root = jai_test_support::TestRoot::new("callback-store-host-layout");
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(compile_provider(&root)),
        ))
        .unwrap();
    let symbol = libraries
        .symbol(library, "inspect_callback_publication")
        .unwrap();
    let native = NativeCall {
        arguments: vec![(0, Kind::Pointer), (8, Kind::Pointer), (16, Kind::Pointer)],
        result: Some((
            24,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &fixture.target,
                "inspect_callback_publication",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![cell_type, opaque, opaque],
                    result: Some(integer),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let mut bytes = Representation::uninitialized(32).unwrap();
    let mut slots = SlotWindow::new(&mut bytes, 0..32).unwrap();
    slots.write_reference(0, cell.reference.clone()).unwrap();
    // C receives this only as an opaque address. It learns the typed edge
    // exclusively through the callback's attempted publication into cell.
    slots.write_reference(8, target.reference.clone()).unwrap();
    slots
        .write_interpretation(
            16,
            callback,
            ReferenceInterpretation::Procedure(callback_reference),
        )
        .unwrap();
    let super::super::foreign::NativePreparation::Call {
        invocation,
        custody,
    } = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &native,
            &mut slots,
            Default::default(),
        )
        .unwrap()
    else {
        panic!("the initial opaque argument is admissible")
    };
    let completed = machine
        .invoke_native(
            invocation,
            &mut 0,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
        .unwrap();
    let super::super::foreign::NativeCompletion {
        value:
            super::super::foreign::NativeValue::Call(Ok(Some(super::super::foreign::NativeReturn {
                value: FfiValue::Scalar(observed),
                ..
            }))),
        trap: Some(super::super::callback::Trap::Fault(fault)),
        ..
    } = completed
    else {
        panic!("the actual callback publication must fail before C dereferences it")
    };
    assert!(
        fault.message.contains("different host layout"),
        "{}",
        fault.message
    );
    assert_eq!(
        observed.integer(),
        Some(17),
        "C observed the unchanged null cell"
    );
    let mut bytes = [0xFF; 8];
    // SAFETY: the cell was initialized to null and remains live; the native
    // invocation has returned, ending access to this argument.
    unsafe { machine.memory.read_pointer(cell.address(), &mut bytes) }.unwrap();
    assert_eq!(bytes, [0; 8]);
    drop(custody);
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn callback_store_admits_the_new_heap_edge_before_c_mutates_its_nested_pointer() {
    let mut fixture = Fixture::new();
    let integer = fixture.primitive(PrimitiveType::S64);
    let void = fixture.primitive(PrimitiveType::Void);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: integer,
        typed: true,
    });
    let nested_pointer = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let cell_type = fixture.types.intern(Type::Pointer {
        pointee: nested_pointer,
        typed: true,
    });
    let opaque = fixture.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let callback_key = key(5125);
    let mut callback_signature = signature(vec![cell_type], vec![integer]);
    callback_signature.calling_convention = ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(5125), callback_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let cell = builder
        .add_block_parameter(entry, cell_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let captured_key = GlobalKey::new(jai_base::UnitId(5125), GlobalDeclarationId(1));
    let captured = builder.add_global_place(
        nested_pointer,
        8,
        captured_key.clone(),
        "private_callback_pointer",
    );
    let target = builder.append_load(entry, captured, None).unwrap();
    let place = builder
        .append_project_dereference(entry, cell, nested_pointer, 8, None)
        .unwrap();
    builder.append_store(entry, place, target, None).unwrap();
    let one = fixture.integer(1);
    let one = builder.append_constant(entry, integer, one, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![one] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies
        .globals
        .borrow_mut()
        .insert(captured_key.clone(), Global {
            ty: nested_pointer,
            symbol: None,
            initialization: super::super::GlobalInitialization::Ready(None),
        });
    bodies
        .functions
        .insert(callback_key.clone(), builder.finish().unwrap());
    let inputs: Rc<dyn ExecutionInputs> = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let callback = machine
        .procedure_address(&inputs, &callback_key, "publish_nested_pointer")
        .unwrap();
    let function = machine.function_id(&inputs, &callback_key).unwrap();
    let callback_reference = machine.procedure_reference(function).unwrap().unwrap();
    let cell = machine.memory.allocate(8, 8).unwrap();
    machine.memory.write(cell.address(), &[0; 8]).unwrap();
    let before = allocate_i64(&machine.memory, 101);
    let after = allocate_i64(&machine.memory, 302);
    let target = machine.memory.allocate(8, 8).unwrap();
    machine
        .memory
        .write_reference(&target.reference, &before.pointer_representation())
        .unwrap();
    let captured = machine
        .global_placement(
            &mut Registers::default(),
            &inputs.image(),
            &inputs,
            captured_key,
            None,
        )
        .unwrap();
    machine
        .memory
        .write_reference(
            &captured.storage,
            &target.reference.pointer_representation(),
        )
        .unwrap();
    let root = jai_test_support::TestRoot::new("callback-store-nested-native-write");
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(compile_provider(&root)),
        ))
        .unwrap();
    let symbol = libraries
        .symbol(library, "mutate_callback_publication")
        .unwrap();
    let native = NativeCall {
        arguments: vec![(0, Kind::Pointer), (8, Kind::Pointer), (16, Kind::Pointer)],
        result: Some((
            24,
            Kind::Int(Width {
                bits: 64,
                signed: true,
            }),
        )),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &fixture.target,
                "mutate_callback_publication",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![cell_type, pointer, opaque],
                    result: Some(integer),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    let mut bytes = Representation::uninitialized(32).unwrap();
    let mut slots = SlotWindow::new(&mut bytes, 0..32).unwrap();
    slots.write_reference(0, cell.reference.clone()).unwrap();
    // B is private to the callback's original global. C first learns its address
    // from the callback store, after the initial call's visibility preparation.
    slots.write_reference(8, after.clone()).unwrap();
    slots
        .write_interpretation(
            16,
            callback,
            ReferenceInterpretation::Procedure(callback_reference),
        )
        .unwrap();
    let super::super::foreign::NativePreparation::Call {
        invocation,
        custody,
    } = machine
        .prepare_native(
            &fixture.image(),
            symbol.address().as_u64(),
            Some(symbol.lease()),
            &native,
            &mut slots,
            Default::default(),
        )
        .unwrap()
    else {
        panic!("the initial null cell and replacement pointee are admissible");
    };
    let private = machine.memory.read_reference(&target.reference, 8).unwrap();
    assert!(
        matches!(
            private.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference))
                if reference.same_allocation(&before)
        ),
        "the initial native call must not already expose B's private pointer",
    );
    let completed = machine
        .invoke_native(
            invocation,
            &mut 0,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
        .unwrap();
    let super::super::foreign::NativeCompletion {
        value:
            super::super::foreign::NativeValue::Call(Ok(Some(super::super::foreign::NativeReturn {
                value: FfiValue::Scalar(observed),
                ..
            }))),
        trap: None,
        ..
    } = completed
    else {
        panic!("the callback must publish B before C reads and mutates it");
    };
    assert_eq!(observed.integer(), Some(101));
    let mut bytes = [0; 8];
    // SAFETY: both scalar places are live and initialized by allocate_i64;
    // the synchronous native invocation has returned.
    unsafe { machine.memory.read_pointer(before.address(), &mut bytes) }.unwrap();
    assert_eq!(bytes, 101_i64.to_le_bytes());
    // SAFETY: the same lifetime and synchronization hold for the second scalar.
    unsafe { machine.memory.read_pointer(after.address(), &mut bytes) }.unwrap();
    assert_eq!(bytes, 311_i64.to_le_bytes());
    let mut nested = machine
        .memory
        .read_capture_value(&target.reference, 8)
        .unwrap();
    // SAFETY: the completed native call left the live pointer field initialized.
    unsafe { nested.mark_foreign_initialized(0..8) }.unwrap();
    assert_eq!(
        nested.initialized_bytes(0..8).unwrap(),
        after.address().to_le_bytes()
    );
    assert!(
        matches!(
            nested.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::NativePointer)
        ),
        "C's nested overwrite must not retain the former Storage interpretation",
    );
    drop(custody);
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn callback_result_admission_checks_the_pointed_to_source_storage() {
    let mut fixture = Fixture::new();
    let wide = fixture.primitive(PrimitiveType::S128);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: wide,
        typed: true,
    });
    fixture.target = TargetSpec::with_layout(
        jai_semantic_model::Target::HOST,
        TargetSpec::of(jai_semantic_model::Target::HOST)
            .layout()
            .with_i128_align(8),
    )
    .unwrap();
    let machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(32, 8).unwrap();
    let offset = if allocation.reference.address().is_multiple_of(16) {
        8
    } else {
        0
    };
    let reference = allocation.reference.offset_bytes(offset).unwrap();
    let error = machine
        .prepare_native_value_visibility(
            &fixture.image(),
            Some(pointer),
            &reference.pointer_representation(),
            vec![reference],
            &[],
            None,
        )
        .err()
        .expect("an incompatible callback result must not be returned to native code");
    assert!(
        error.to_string().contains("requires host alignment 16"),
        "{error}"
    );
}

fn invoke(
    machine: &mut Machine,
    image: &Image<'_>,
    native: &NativeCall,
    symbol: &jai_ffi::LoadedSymbol,
    shared: &crate::machine::memory::StorageReference,
    before: &crate::machine::memory::StorageReference,
    after: &crate::machine::memory::StorageReference,
    callback: u64,
    callback_reference: crate::machine::ExactProcedureRef,
) -> i64 {
    let mut storage = Representation::uninitialized(40).unwrap();
    let prepared = {
        let mut slots = SlotWindow::new(&mut storage, 0..40).unwrap();
        slots.write_reference(0, shared.clone()).unwrap();
        slots.write_reference(8, before.clone()).unwrap();
        slots.write_reference(16, after.clone()).unwrap();
        slots
            .write_interpretation(
                24,
                callback,
                ReferenceInterpretation::Procedure(callback_reference),
            )
            .unwrap();
        machine
            .prepare_native(
                image,
                symbol.address().as_u64(),
                Some(symbol.lease()),
                native,
                &mut slots,
                Default::default(),
            )
            .expect("native callback call")
    };
    let super::super::foreign::NativePreparation::Call {
        invocation,
        custody,
    } = prepared
    else {
        panic!("native callback invocation is ready");
    };
    let result = machine
        .invoke_native(
            invocation,
            &mut 0,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
        .expect("native callback call");
    drop(custody);
    let super::super::foreign::NativeCompletion {
        value:
            super::super::foreign::NativeValue::Call(Ok(Some(super::super::foreign::NativeReturn {
                slot: 32,
                value: FfiValue::Scalar(value),
                ..
            }))),
        trap: None,
        ..
    } = result
    else {
        panic!("native callback returned a scalar result");
    };
    value.integer().expect("signed integer callback result") as i64
}

#[test]
fn opaque_native_pointer_selection_keeps_access_without_claiming_view_origin() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let view = fixture.types.intern(Type::ArrayView { element });
    let global = GlobalKey::new(jai_base::UnitId(904), GlobalDeclarationId(1));
    let native_pointer = GlobalKey::new(jai_base::UnitId(904), GlobalDeclarationId(2));
    let mut bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: view,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    bodies
        .globals
        .borrow_mut()
        .insert(native_pointer.clone(), Global {
            ty: pointer,
            symbol: None,
            initialization: super::super::GlobalInitialization::Ready(None),
        });
    let mut builder =
        FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![view, pointer]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let place = builder.add_global_place(view, 8, global.clone(), "opaque_view");
    let pointer_place =
        builder.add_global_place(pointer, 8, native_pointer.clone(), "native_pointer");
    builder.append_load(entry, pointer_place, None).unwrap();
    let value = builder.append_load(entry, place, None).unwrap();
    let data = builder
        .append_array_data(entry, pointer, place, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value, data],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut reader = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![element]));
    reader.set_runtime(false);
    let entry = reader.create_block();
    let place = reader.add_global_place(view, 8, global.clone(), "opaque_view");
    let data = reader
        .append_array_data(entry, pointer, place, None)
        .unwrap();
    let place = reader
        .append_project_dereference(entry, data, element, 8, None)
        .unwrap();
    let value = reader.append_load(entry, place, None).unwrap();
    reader
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(2), reader.finish().unwrap());
    let array = fixture
        .types
        .intern(Type::FixedArray { element, length: 3 });
    let pointer_array = fixture.types.intern(Type::Pointer {
        pointee: array,
        typed: true,
    });
    let mut cast_view = FunctionBuilder::new(SignatureId(3), signature(vec![pointer], vec![view]));
    cast_view.set_runtime(false);
    let entry = cast_view.create_block();
    let argument = cast_view
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let argument = cast_view
        .append_cast(
            entry,
            pointer_array,
            argument,
            jai_jir::CastKind::Pointer,
            None,
        )
        .unwrap();
    let place = cast_view
        .append_project_dereference(entry, argument, array, 8, None)
        .unwrap();
    let value = cast_view
        .append_array_view_from_place(entry, view, place, None)
        .unwrap();
    cast_view
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(3), cast_view.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    assert!(matches!(
        machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap(),
        super::super::Outcome::Returned(_)
    ));
    let allocation = machine.memory.allocate(24, 8).unwrap();
    let bytes = [17_i64, 29, 53]
        .into_iter()
        .flat_map(i64::to_le_bytes)
        .collect::<Vec<_>>();
    machine.memory.write(allocation.address(), &bytes).unwrap();
    let small = allocation.reference.array_data(1, 8);
    let large = allocation.reference.array_data(3, 8);
    assert_ne!(small.value_key(), large.value_key());
    let pointer_projection = machine
        .global_projection(native_pointer.clone())
        .unwrap()
        .unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(
            &pointer_projection.storage().unwrap(),
            &allocation.clone().into_representation(),
        )
        .unwrap();
    let pointer_projection = machine
        .global_projection(native_pointer.clone())
        .unwrap()
        .unwrap();
    let argument = super::super::ExecutionArgument::returned(
        super::super::MachineValue::from_projection(pointer_projection),
    );
    let super::super::Outcome::Returned(owned) = machine
        .run(
            Rc::clone(&inputs),
            &key(3),
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("owned allocation cast returns");
    };
    let owned = Arc::new(owned)
        .projection(0)
        .unwrap()
        .array_view()
        .unwrap()
        .expect("the allocation owner issued the actual extent");
    assert_eq!(owned.len(), 3);
    assert_eq!(
        owned.element(2).unwrap().unwrap().bytes().unwrap(),
        53_i64.to_le_bytes()
    );
    let root = jai_test_support::TestRoot::new("native-view-origin");
    let library_path = compile_provider(&root);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "choose_view_pointer").unwrap();
    let native = NativeCall {
        arguments: vec![
            (
                0,
                Kind::Int(Width {
                    bits: 64,
                    signed: true,
                }),
            ),
            (8, Kind::Pointer),
            (16, Kind::Pointer),
        ],
        result: Some((24, Kind::Pointer)),
        signature: Arc::new(
            NativeSignature::prepare(
                &fixture.types,
                &fixture.aggregates,
                &fixture.target,
                "opaque pointer choice",
                &NativeSignatureKey {
                    calling_convention: ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: vec![element, pointer, pointer],
                    result: Some(pointer),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .unwrap(),
        ),
    };
    for second in [0_i64, 1] {
        let mut storage = Representation::uninitialized(32).unwrap();
        let mut slots = SlotWindow::new(&mut storage, 0..32).unwrap();
        slots.write(0, &second.to_le_bytes()).unwrap();
        slots.write_reference(8, small.clone()).unwrap();
        slots.write_reference(16, large.clone()).unwrap();
        let super::super::foreign::NativePreparation::Call {
            invocation,
            custody,
        } = machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &native,
                &mut slots,
                Default::default(),
            )
            .unwrap()
        else {
            panic!("opaque call is ready");
        };
        let completion = machine
            .invoke_native(
                invocation,
                &mut 0,
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
                &jai_ffi::NativeEnvironment::ordinary(),
            )
            .unwrap();
        drop(custody);
        let super::super::foreign::NativeCompletion {
            value:
                super::super::foreign::NativeValue::Call(Ok(Some(
                    super::super::foreign::NativeReturn {
                        slot: 24,
                        value: FfiValue::Scalar(value),
                        ..
                    },
                ))),
            trap: None,
            ..
        } = completion
        else {
            panic!("opaque call returns its pointer");
        };
        assert_eq!(value.address(), Some(allocation.address()));
        super::super::exec::put_foreign_slot(&mut slots, 24, Kind::Pointer, value.native())
            .unwrap();
        assert!(matches!(
            slots.interpretation(24).unwrap(),
            Some(ReferenceInterpretation::NativePointer)
        ));
        slots.write(0, &2_i64.to_le_bytes()).unwrap();
        slots.copy(24, 8, 8).unwrap();
        let descriptor = slots.representation(0, 16).unwrap();
        let pointer_value = slots.representation(24, 8).unwrap();
        let pointer_projection = machine
            .global_projection(native_pointer.clone())
            .unwrap()
            .unwrap();
        machine
            .memory
            .retained_domain()
            .write_reference(&pointer_projection.storage().unwrap(), &pointer_value)
            .unwrap();
        let projection = machine.global_projection(global.clone()).unwrap().unwrap();
        machine
            .memory
            .retained_domain()
            .write_reference(&projection.storage().unwrap(), &descriptor)
            .unwrap();
        assert!(
            machine
                .global_projection(global.clone())
                .unwrap()
                .unwrap()
                .array_view()
                .unwrap()
                .is_none()
        );
        let super::super::Outcome::Returned(returned) = machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("ordinary native-pointer view returns");
        };
        let returned = Arc::new(returned);
        assert_eq!(
            returned.projection(0).unwrap().array_view_count().unwrap(),
            2
        );
        assert_eq!(
            returned.bytes(1).unwrap(),
            allocation.address().to_le_bytes()
        );
        assert!(
            returned
                .projection(0)
                .unwrap()
                .array_view()
                .unwrap()
                .is_none()
        );
        let super::super::Outcome::Returned(observed) = machine
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("ordinary typed pointer read returns");
        };
        assert_eq!(
            i64::from_le_bytes(observed.bytes(0).unwrap().try_into().unwrap()),
            17,
            "ordinary pointer access remains available"
        );
        let captured_pointer = machine
            .global_projection(native_pointer.clone())
            .unwrap()
            .unwrap();
        let captured = captured_pointer.capture_storage().unwrap();
        let [reference] = captured.snapshot().references() else {
            panic!("one retained native pointer");
        };
        match &reference.interpretation {
            ReferenceInterpretation::Storage(reference) => {
                assert!(reference.value_key().view_origin.is_none());
            },
            ReferenceInterpretation::NativePointer => {},
            _ => panic!("expected an origin-unknown pointer"),
        }
        let argument = super::super::ExecutionArgument::returned(
            super::super::MachineValue::from_projection(captured_pointer.clone()),
        );
        let super::super::Outcome::Returned(cast) = machine
            .run(
                Rc::clone(&inputs),
                &key(3),
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("ordinary pointer cast returns");
        };
        let cast = Arc::new(cast).projection(0).unwrap();
        assert_eq!(cast.array_view_count().unwrap(), 3);
        assert!(
            cast.array_view().unwrap().is_none(),
            "a pointee-type assertion cannot manufacture the native boundary's missing view witness"
        );
        let mut recovered = machine
            .memory
            .retained_domain()
            .read_reference(&captured_pointer.storage().unwrap(), 8)
            .unwrap();
        machine
            .memory
            .retained_domain()
            .resolve_foreign_pointer_edges(&mut recovered)
            .unwrap();
        let snapshot = recovered.snapshot().unwrap();
        let [reference] = snapshot.references() else {
            panic!("one recovered pointer");
        };
        let ReferenceInterpretation::Storage(reference) = &reference.interpretation else {
            panic!("native-to-owned bridge recovers the live allocation");
        };
        assert!(reference.value_key().view_origin.is_none());
        machine
            .memory
            .retained_domain()
            .write_reference(&captured_pointer.storage().unwrap(), &recovered)
            .unwrap();
        let recovered = machine
            .global_projection(native_pointer.clone())
            .unwrap()
            .unwrap();
        let argument = super::super::ExecutionArgument::returned(
            super::super::MachineValue::from_projection(recovered),
        );
        let super::super::Outcome::Returned(cast) = machine
            .run(
                Rc::clone(&inputs),
                &key(3),
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("recovered allocation pointer cast returns");
        };
        let cast = Arc::new(cast).projection(0).unwrap();
        assert_eq!(cast.array_view_count().unwrap(), 3);
        assert!(
            cast.array_view().unwrap().is_none(),
            "allocation recovery cannot authenticate a native pointer's selected view"
        );
    }
    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn native_pointer_update_is_visible_inside_the_callback() {
    let mut fixture = Fixture::new();
    let callback_key = key(1022);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        callback_body(&mut fixture, 1022, false),
    );
    let image = fixture.image();
    let inputs: Rc<dyn ExecutionInputs> = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let callback = machine
        .procedure_address(&inputs, &callback_key, "read_shared_pointer")
        .unwrap();
    let function = machine.function_id(&inputs, &callback_key).unwrap();
    let callback_reference = machine.procedure_reference(function).unwrap().unwrap();
    let shared = machine.memory.allocate(8, 8).unwrap();
    let original = allocate_i64(&machine.memory, 101);
    let next = allocate_i64(&machine.memory, 202);
    let after = allocate_i64(&machine.memory, 101);
    machine
        .memory
        .retained_domain()
        .write_reference(&shared.reference, &original.pointer_representation())
        .unwrap();

    let root = jai_test_support::TestRoot::new("native-pointer-handoff");
    let library_path = compile_provider(&root);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .unwrap();
    let symbol = libraries
        .symbol(library, "replace_before_callback")
        .unwrap();
    let native = native_call(&mut fixture);
    assert_eq!(
        invoke(
            &mut machine,
            &fixture.image(),
            &native,
            &symbol,
            &shared.reference,
            &next,
            &after,
            callback,
            callback_reference,
        ),
        202,
        "the callback must dereference the pointer C wrote before entering it"
    );

    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}

#[test]
fn native_overwrite_after_callback_is_not_hidden_by_its_storage_fragment() {
    let mut fixture = Fixture::new();
    let callback_key = key(1023);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        callback_body(&mut fixture, 1023, true),
    );
    let image = fixture.image();
    let inputs: Rc<dyn ExecutionInputs> = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let callback = machine
        .procedure_address(&inputs, &callback_key, "install_shared_pointer")
        .unwrap();
    let function = machine.function_id(&inputs, &callback_key).unwrap();
    let callback_reference = machine.procedure_reference(function).unwrap().unwrap();
    let mut stack = machine.memory.take_stack().unwrap();
    machine.memory.push_frame(&mut stack, 16, 8).unwrap();
    let stack_field = stack.frame_reference().offset_bytes(8).unwrap();
    let heap_field = machine.memory.allocate(8, 8).unwrap().reference;
    let original = allocate_i64(&machine.memory, 101);
    let before = allocate_i64(&machine.memory, 303);
    let after = allocate_i64(&machine.memory, 404);
    let root = jai_test_support::TestRoot::new("native-pointer-overwrite");
    let library_path = compile_provider(&root);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .unwrap();
    let symbol = libraries
        .symbol(library, "overwrite_after_callback")
        .unwrap();
    let native = native_call(&mut fixture);
    // Exercise both an allocator block and an ordinary frame interior. C
    // receives the field, then overwrites the local published by the callback.
    for shared in [heap_field, stack_field] {
        machine
            .memory
            .retained_domain()
            .write_reference(&shared, &original.pointer_representation())
            .unwrap();

        assert_eq!(
            invoke(
                &mut machine,
                &fixture.image(),
                &native,
                &symbol,
                &shared,
                &before,
                &after,
                callback,
                callback_reference.clone(),
            ),
            202,
            "the callback installed and read its pointer before C overwrote it"
        );

        // SAFETY: C initialized the pointer in this live field and returned.
        let raw = unsafe {
            machine
                .memory
                .read_pointer_representation(shared.address(), 8)
        }
        .unwrap();
        let managed = machine.memory.read_reference(&shared, 8).unwrap();
        for mut current in [raw, managed] {
            assert!(matches!(
                current.reference(0..8).unwrap(),
                jai_memory::ReferenceObservation::Absent
            ));
            assert!(current.initialized_bytes(0..8).is_err());
            // SAFETY: the completed native call wrote exactly this live pointer field.
            unsafe { current.mark_foreign_initialized(0..8) }.unwrap();
            assert_eq!(
                u64::from_le_bytes(current.initialized_bytes(0..8).unwrap().try_into().unwrap()),
                after.address(),
                "the final pointer bits must be the value C stored after the callback"
            );
        }
        machine
            .memory
            .prepare_native_visibility(vec![shared])
            .expect("the next call must not follow the callback's expired local");
    }
    machine.memory.return_stack(stack);
    let mut after_value = [0; 8];
    // SAFETY: allocate_i64 initialized this exact scalar, which the completed
    // native invocation left live and synchronized.
    unsafe {
        machine
            .memory
            .read_pointer(after.address(), &mut after_value)
            .unwrap()
    };
    assert_eq!(i64::from_le_bytes(after_value), 404);

    drop(machine);
    drop(symbol);
    libraries.unload(library).unwrap();
}
