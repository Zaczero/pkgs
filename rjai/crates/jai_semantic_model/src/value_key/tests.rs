use super::*;

fn fragment(group: usize, source: usize, length: usize) -> StorageKeyRun {
    StorageKeyRun::Reference {
        group,
        source,
        length,
        initialized: true,
    }
}

#[test]
fn normalized_key_mapping_retains_storage_and_independent_reference_groups() {
    let storage = StorageValueKey::new(
        [
            StorageKeyRun::Bytes(vec![0x29, 0x79]),
            fragment(0, 0, 4),
            fragment(1, 4, 4),
            StorageKeyRun::Uninitialized(3),
        ],
        &[
            StorageKeyReference {
                interpretation: 37,
                width: 8,
            },
            StorageKeyReference {
                interpretation: 79,
                width: 8,
            },
        ],
    )
    .unwrap();
    let original = NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: crate::SemanticUniverseId::fresh(),
            target: crate::TargetSpec::of(crate::Target::LinuxX64),
        },
        ty: 11,
        storage: storage.clone(),
    };
    let refused = original.try_map(
        |ty| Ok(ty + 100),
        |reference| {
            if *reference == 79 {
                Err("second issuer unavailable")
            } else {
                Ok(91)
            }
        },
    );
    assert_eq!(refused, Err("second issuer unavailable"));
    let mapped = original
        .try_map(|ty| Ok::<_, ()>(ty + 100), |_| Ok(91))
        .unwrap();
    assert_eq!(mapped.domain, original.domain);
    assert_eq!(mapped.ty, 111);
    let mapped_storage = &mapped.storage;
    assert_eq!(mapped_storage.runs(), storage.runs());
    assert_eq!(mapped_storage.references().len(), 2);
    assert_eq!(mapped_storage.references()[0].width, 8);
    assert_eq!(mapped_storage.references()[1].width, 8);
    assert_eq!(mapped_storage.references()[0].interpretation, 91);
    assert_eq!(mapped_storage.references()[1].interpretation, 91);
    assert_eq!(original.storage, storage);
}

#[test]
fn normalized_storage_is_qualified_by_semantic_type_universe_and_demand_target() {
    let key = NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: crate::SemanticUniverseId::fresh(),
            target: crate::TargetSpec::of(crate::Target::LinuxX64),
        },
        ty: 17u32,
        storage: StorageValueKey::<()>::new([StorageKeyRun::Bytes(vec![79])], &[]).unwrap(),
    };
    let mut changed = key.clone();
    changed.ty = 19;
    assert_ne!(key, changed);
    let mut changed = key.clone();
    changed.domain.universe = crate::SemanticUniverseId::fresh();
    assert_ne!(key, changed);
    let mut changed = key.clone();
    changed.domain.target = crate::TargetSpec::of(crate::Target::Wasm64);
    assert_ne!(key, changed);
}

#[test]
fn key_ignores_copy_segmentation_but_preserves_reference_correlation() {
    let references = [
        StorageKeyReference {
            interpretation: "same",
            width: 8,
        },
        StorageKeyReference {
            interpretation: "same",
            width: 8,
        },
    ];
    let whole = StorageValueKey::new([fragment(0, 0, 8)], &references).unwrap();
    let split = StorageValueKey::new([fragment(1, 0, 4), fragment(1, 4, 4)], &references).unwrap();
    let mixed = StorageValueKey::new([fragment(0, 0, 4), fragment(1, 4, 4)], &references).unwrap();
    assert_eq!(whole, split);
    assert_ne!(whole, mixed);
    assert_eq!(mixed.references().len(), 2);
}

#[test]
fn key_distinguishes_preserved_bytes_and_unknown_storage_from_zero() {
    let key = |runs| StorageValueKey::<()>::new(runs, &[]).unwrap();
    let preserved = key(vec![StorageKeyRun::Bytes(vec![0x29, 0x79, 0x51])]);
    let changed_padding = key(vec![StorageKeyRun::Bytes(vec![0x29, 0xAB, 0x51])]);
    let unknown = key(vec![
        StorageKeyRun::Bytes(vec![0x29]),
        StorageKeyRun::Uninitialized(1),
        StorageKeyRun::Bytes(vec![0x51]),
    ]);
    let zero = key(vec![StorageKeyRun::Bytes(vec![0x29, 0, 0x51])]);
    assert_ne!(preserved, changed_padding);
    assert_ne!(unknown, zero);
    assert_ne!(unknown, preserved);
}

#[test]
fn key_rejects_fragments_outside_the_original_reference_width() {
    let references = [StorageKeyReference {
        interpretation: (),
        width: 8,
    }];
    assert_eq!(
        StorageValueKey::new([fragment(0, 7, 2)], &references),
        Err(StorageValueKeyError::InvalidReference)
    );
    assert_eq!(
        StorageValueKey::new([fragment(1, 0, 1)], &references),
        Err(StorageValueKeyError::InvalidReference)
    );
}

#[test]
fn whole_storage_keeps_correlations_crossing_member_and_padding_boundaries() {
    let references = [
        StorageKeyReference {
            interpretation: 23u8,
            width: 8,
        },
        StorageKeyReference {
            interpretation: 23u8,
            width: 8,
        },
    ];
    let key = |second_group| {
        StorageValueKey::new(
            [fragment(0, 0, 4), fragment(second_group, 4, 4)],
            &references,
        )
        .unwrap()
    };
    let joined = key(0);
    let independent = key(1);
    for range in [0..3, 3..4, 4..7, 7..8] {
        assert_eq!(
            joined.project(range.clone()).unwrap(),
            independent.project(range).unwrap(),
        );
    }
    assert_ne!(joined, independent);
    assert_eq!(joined.references().len(), 1);
    assert_eq!(independent.references().len(), 2);
}

#[test]
fn storage_mapping_preserves_uninitialized_reference_fragments() {
    let original = StorageValueKey::new(
        [
            StorageKeyRun::Bytes(vec![7]),
            fragment(0, 2, 2),
            StorageKeyRun::Bytes(vec![9]),
            StorageKeyRun::Reference {
                group: 1,
                source: 4,
                length: 2,
                initialized: false,
            },
        ],
        &[
            StorageKeyReference {
                interpretation: 31u8,
                width: 8,
            },
            StorageKeyReference {
                interpretation: 47u8,
                width: 8,
            },
        ],
    )
    .unwrap();
    let mut visited = Vec::new();
    let mapped = original
        .try_map_references(|reference| {
            visited.push(*reference);
            Ok::<_, ()>(0u8)
        })
        .unwrap();
    assert_eq!(visited, [31, 47]);
    assert_eq!(mapped.runs(), original.runs());
    assert_eq!(mapped.references().len(), 2);
    assert_eq!(mapped.references()[0].interpretation, 0);
    assert_eq!(mapped.references()[1].interpretation, 0);
    assert_eq!(
        mapped.runs().last(),
        Some(&StorageKeyRun::Reference {
            group: 1,
            source: 4,
            length: 2,
            initialized: false,
        }),
    );
}

#[test]
fn storage_projection_accepts_empty_extent_and_refuses_invalid_ranges() {
    let storage = StorageValueKey::<()>::new([StorageKeyRun::Bytes(vec![1; 8])], &[]).unwrap();
    assert_eq!(storage.project(8..8).unwrap().extent(), 0);
    for range in [7..9, std::ops::Range { start: 5, end: 4 }] {
        assert_eq!(storage.project(range), Err(StorageValueKeyError::Range));
    }
}
