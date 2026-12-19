use super::*;

#[test]
fn emits_core_primitive_and_array_metadata_from_target_layout() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let array = types.intern(Type::FixedArray {
            element: s32,
            length: 3,
        });
        let aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let array_info = infos.type_info(&mut construction, array, &target).unwrap();
        let TypeInfo {
            kind: TypeInfoKind::Array,
            size,
            align,
            data:
                TypeInfoData::Array {
                    count: Some(3),
                    array_kind: TypeInfoArrayKind::Fixed,
                    element_type,
                    ..
                },
            ..
        } = infos.get(array_info).unwrap()
        else {
            panic!("unexpected array metadata")
        };
        assert_eq!((*size, *align), (12, 4));
        let TypeInfoData::Integer { width, signed } = &infos.get(*element_type).unwrap().data
        else {
            panic!("unexpected element metadata")
        };
        assert_eq!((*width, *signed), (32, true));
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn deduplicates_same_semantic_type_for_one_target() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let value = types.intern(Type::Primitive(PrimitiveType::S64));
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        assert_eq!(
            infos.type_info(&mut construction, value, &target).unwrap(),
            infos.type_info(&mut construction, value, &target).unwrap()
        );
        assert_eq!(infos.len(), 1);
    });
}

#[test]
fn int_and_uint_type_info_are_fixed_width_aliases() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let mut stores_image = owner.snapshot().builder();
        let s64 = stores_image
            .types
            .intern(Type::Primitive(PrimitiveType::S64));
        let u64 = stores_image
            .types
            .intern(Type::Primitive(PrimitiveType::U64));
        let int = stores_image.types.intern(Type::Primitive(
            crate::BuiltinType::from_name("int")
                .unwrap()
                .primitive(&TargetSpec::linux_x86_64()),
        ));
        let target32 = TargetSpec::with_layout(
            crate::Target::LinuxX64,
            TargetSpec::linux_x86_64().layout().with_int_size(4),
        )
        .unwrap();
        let mut infos = TypeInfoStore::new();
        let mut construction = stores_image.construction();

        let int32 = infos.type_info(&mut construction, int, &target32).unwrap();
        let uint32 = infos.type_info(&mut construction, u64, &target32).unwrap();
        assert_eq!(int, s64);

        assert_eq!(
            int32,
            infos.type_info(&mut construction, s64, &target32,).unwrap()
        );
        assert_eq!(
            uint32,
            infos.type_info(&mut construction, u64, &target32,).unwrap()
        );
        assert!(matches!(
            infos.get(int32).map(|info| &info.data),
            Some(TypeInfoData::Integer {
                width: 64,
                signed: true
            })
        ));
        assert!(matches!(
            infos.get(uint32).map(|info| &info.data),
            Some(TypeInfoData::Integer {
                width: 64,
                signed: false
            })
        ));
    });
}

#[test]
fn reverse_lookup_tracks_selected_targets_across_graph_merge() {
    let owner = crate::SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let ty = construction.intern_type(Type::Primitive(PrimitiveType::S32));
    let target = TargetSpec::linux_x86_64();
    let other =
        TargetSpec::with_layout(crate::Target::LinuxX64, target.layout().with_int_size(4)).unwrap();
    let mut infos = TypeInfoStore::new();
    let first = infos.type_info(&mut construction, ty, &target).unwrap();
    let second = infos.type_info(&mut construction, ty, &other).unwrap();
    let mut selected = infos.select_records(&mut [second].into_iter());
    assert!(selected.source_index.get().is_none());
    assert_eq!(selected.find_source_type(ty), Some(second));
    assert!(selected.source_index.get().is_some());
    assert_eq!(selected.record_of(ty, &target), None);
    let before = selected.clone();
    selected
        .merge(infos.select_records(&mut [first].into_iter()))
        .unwrap();
    assert_eq!(selected.find_source_type(ty), Some(first));
    assert_eq!(selected.record_of(ty, &target), Some(first));
    assert_eq!(selected.record_of(ty, &other), Some(second));
    assert_eq!(before.record_of(ty, &target), None);
}
