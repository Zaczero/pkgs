use crate::geometry::types::SurfaceSide;
fn check_output_ids(
    outputs: &[u32],
    work: &mut impl crate::work::Work,
) -> crate::error::Result<()> {
    super::literals::validate_dense_output_ids(outputs.iter().copied(), outputs.len(), work)
}

#[test]
fn dense_output_ids_skip_scratch_for_ordered_range_and_keep_permutations() {
    let ordered_layout = [0, 1, 2, 3];
    let (ordered_result, ordered_allocations) = crate::test_support::allocation_count(|| {
        let mut work = Unmetered;
        check_output_ids(&ordered_layout, &mut work)
    });
    ordered_result.expect("ordered dense IDs are valid");
    assert_eq!(ordered_allocations, 0);

    let mut work = crate::test_support::RecordingWork::with_remaining("dense output IDs", 64)
        .expect("construct output-ID work recorder");
    check_output_ids(&ordered_layout, &mut work).expect("ordered dense IDs are valid");
    assert_eq!(work.attempted, [4_u64]);

    let shuffled_layout = [2, 0, 3, 1];
    let (shuffled_result, shuffled_allocations) = crate::test_support::allocation_count(|| {
        let mut work = Unmetered;
        check_output_ids(&shuffled_layout, &mut work)
    });
    shuffled_result.expect("shuffled dense IDs remain valid");
    assert!(shuffled_allocations > 0);

    for ids in [&[0, 0, 2][..], &[0, 2, 2][..], &[0, 1, 3][..]] {
        let mut work = Unmetered;
        check_output_ids(ids, &mut work)
            .expect_err("duplicate, missing, or out-of-range IDs are invalid");
    }

    let (empty_result, empty_allocations) = crate::test_support::allocation_count(|| {
        let mut work = Unmetered;
        check_output_ids(&[], &mut work)
    });
    empty_result.expect("an empty ID range is valid");
    assert_eq!(empty_allocations, 0);
}

#[test]
fn scalar_final_m_corruption_is_rejected_by_storage_binding() {
    let expected = xyzm_point(10.0, 20.0, 110.0, 1010.0);
    let corrupted = xyzm_point(10.0, 20.0, 110.0, 1011.0);
    let mut work = Unmetered;
    let mut valid_receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0)]).exact),
        expected: vec![(
            LiteralAddress {
                operation: 0,
                logical_row: 0,
                group_row: None,
                value_row: None,
                output: 0,
            },
            expected,
        )],
    };
    let valid = FrozenLiteralBuffers::shapes(Shape::Point(expected), ShapeLiteralLayout {
        structure: Some(ShapeStructure::capture(&Shape::Point(expected))),
        points: vec![LiteralPoint {
            output: 0,
            axes: CoordinateAxes::XYZM,
            image: 0,
        }],
        lines: Vec::new(),
        polygons: Vec::new(),
    });
    assert!(matches!(
        bind_final_literals(valid, &mut valid_receiver, &mut work).expect("bind valid scalar"),
        LiteralCheck::Pass(_)
    ));
    let mut receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0)]).exact),
        expected: vec![(
            LiteralAddress {
                operation: 0,
                logical_row: 0,
                group_row: None,
                value_row: None,
                output: 0,
            },
            expected,
        )],
    };
    let buffers = FrozenLiteralBuffers::shapes(Shape::Point(corrupted), ShapeLiteralLayout {
        structure: Some(ShapeStructure::capture(&Shape::Point(expected))),
        points: vec![LiteralPoint {
            output: 0,
            axes: CoordinateAxes::XYZM,
            image: 0,
        }],
        lines: Vec::new(),
        polygons: Vec::new(),
    });
    let LiteralCheck::Reject(rejected) =
        bind_final_literals(buffers, &mut receiver, &mut work).expect("bind scalar storage")
    else {
        panic!("a changed final M ordinate must be rejected");
    };
    assert_eq!(rejected, vec![0]);
}

#[test]
fn packed_rows_bind_after_present_only_admission() {
    let first = xyzm_point(10.0, 20.0, 110.0, 1010.0);
    let last = xyzm_point(30.0, 40.0, 330.0, 3030.0);
    let corrupted_last = xyzm_point(30.0, 40.0, 330.0, 3031.0);
    let mut work = Unmetered;
    let valid = FrozenLiteralBuffers::rows(
        point_rows(&[first, last]),
        ValidityMask::from_vec(3, vec![false, true, false]),
        StorageLayout::PresentOnly,
        vec![
            Some(point_literal_row(0, 7, 0, None, None)),
            None,
            Some(point_literal_row(1, 7, 2, None, None)),
        ],
        &mut work,
    )
    .expect("admit valid compact point storage and its writer map");
    let mut valid_receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0), (30.0, 40.0)]).exact),
        expected: vec![
            (
                LiteralAddress {
                    operation: 7,
                    logical_row: 0,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                first,
            ),
            (
                LiteralAddress {
                    operation: 7,
                    logical_row: 2,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                last,
            ),
        ],
    };
    assert!(matches!(
        bind_final_literals(valid, &mut valid_receiver, &mut work).expect("bind valid packed rows"),
        LiteralCheck::Pass(_)
    ));
    let missing = ValidityMask::from_vec(3, vec![false, true, false])
        .expect("the middle logical row is missing");
    let buffers = FrozenLiteralBuffers::rows(
        point_rows(&[first, corrupted_last]),
        Some(missing),
        StorageLayout::PresentOnly,
        vec![
            Some(point_literal_row(0, 7, 0, None, None)),
            None,
            Some(point_literal_row(1, 7, 2, None, None)),
        ],
        &mut work,
    )
    .expect("admit compact point storage and its writer map");
    let mut receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0), (30.0, 40.0)]).exact),
        expected: vec![
            (
                LiteralAddress {
                    operation: 7,
                    logical_row: 0,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                first,
            ),
            (
                LiteralAddress {
                    operation: 7,
                    logical_row: 2,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                last,
            ),
        ],
    };
    let LiteralCheck::Reject(rejected) =
        bind_final_literals(buffers, &mut receiver, &mut work).expect("bind packed row storage")
    else {
        panic!("the compacted row's changed final M ordinate must be rejected");
    };
    assert_eq!(rejected, vec![1]);
}

#[test]
fn gathered_rows_keep_duplicate_physical_rows_on_distinct_logical_receipts() {
    let first = xyzm_point(10.0, 20.0, 110.0, 1010.0);
    let second = xyzm_point(30.0, 40.0, 330.0, 3030.0);
    let storage = Arc::new(GeometryArrayStorage::Packed(PackedStorage::Points {
        coords: Arc::new(
            CoordSeq::try_from_points(&[first, second]).expect("pack gathered points"),
        ),
        row_map: RowSelection::gather_checked_native(vec![1, 0, 1], 2)
            .expect("admit duplicate gathered rows"),
    }));
    let mut work = Unmetered;
    let buffers = FrozenLiteralBuffers::rows(
        storage,
        None,
        StorageLayout::LogicalRows,
        vec![
            Some(point_literal_row(0, 23, 0, None, None)),
            Some(point_literal_row(1, 23, 1, None, None)),
            Some(point_literal_row(2, 23, 2, None, None)),
        ],
        &mut work,
    )
    .expect("admit gathered storage and logical writer maps");
    let mut receiver = FullRecordReceiver {
        images: ImageRows(points(&[(30.0, 40.0), (10.0, 20.0), (30.0, 40.0)]).exact),
        expected: vec![
            (
                LiteralAddress {
                    operation: 23,
                    logical_row: 0,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                second,
            ),
            (
                LiteralAddress {
                    operation: 23,
                    logical_row: 1,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                first,
            ),
            (
                LiteralAddress {
                    operation: 23,
                    logical_row: 2,
                    group_row: None,
                    value_row: None,
                    output: 0,
                },
                second,
            ),
        ],
    };
    assert!(matches!(
        bind_final_literals(buffers, &mut receiver, &mut work)
            .expect("bind gathered final storage"),
        LiteralCheck::Pass(_)
    ));
}

#[test]
fn all_missing_packed_rows_have_no_literal_reads() {
    let storage = Arc::new(GeometryArrayStorage::Packed(PackedStorage::Points {
        coords: Arc::new(CoordSeq::try_from_points(&[]).expect("empty point column")),
        row_map: RowSelection::Identity,
    }));
    let mut work = Unmetered;
    let buffers = FrozenLiteralBuffers::rows(
        storage,
        ValidityMask::from_vec(3, vec![true, true, true]),
        StorageLayout::PresentOnly,
        vec![None, None, None],
        &mut work,
    )
    .expect("admit all-missing rows");
    let mut receiver = FullRecordReceiver {
        images: ImageRows(Vec::new()),
        expected: Vec::new(),
    };
    assert!(matches!(
        bind_final_literals(buffers, &mut receiver, &mut work).expect("bind all-missing rows"),
        LiteralCheck::Pass(_)
    ));
}

#[test]
fn empty_present_group_has_no_values_and_is_not_missing() {
    let storage = Arc::new(GeometryArrayStorage::Packed(PackedStorage::Points {
        coords: Arc::new(CoordSeq::try_from_points(&[]).expect("empty value column")),
        row_map: RowSelection::Identity,
    }));
    let mut work = Unmetered;
    let buffers = FrozenLiteralBuffers::groups(
        storage,
        None,
        StorageLayout::LogicalRows,
        Vec::new(),
        vec![0, 0],
        None,
        &mut work,
    )
    .expect("admit one empty-present group");
    let mut receiver = FullRecordReceiver {
        images: ImageRows(Vec::new()),
        expected: Vec::new(),
    };
    assert!(matches!(
        bind_final_literals(buffers, &mut receiver, &mut work).expect("bind empty-present group"),
        LiteralCheck::Pass(_)
    ));
}

#[test]
fn scalar_empty_readback_checks_kind_and_axes_without_literals() {
    use crate::geometry::GeometryKind;
    use crate::geometry::embedding_completion::literals::ShapeStructure;
    use crate::geometry::embedding_completion::storage::FrozenStorage;

    for actual in [
        Shape::Empty(GeometryKind::LineString, CoordinateAxes::XYZM),
        Shape::Empty(GeometryKind::LineString, CoordinateAxes::XY),
        Shape::Empty(GeometryKind::Point, CoordinateAxes::XYZM),
    ] {
        let correct = matches!(
            actual,
            Shape::Empty(GeometryKind::LineString, CoordinateAxes::XYZM)
        );
        let mut buffers = FrozenLiteralBuffers::shapes(
            Shape::Empty(GeometryKind::LineString, CoordinateAxes::XYZM),
            ShapeLiteralLayout::<u32> {
                structure: Some(ShapeStructure::primitive(
                    GeometryKind::LineString,
                    CoordinateAxes::XYZM,
                    true,
                )),
                points: Vec::new(),
                lines: Vec::new(),
                polygons: Vec::new(),
            },
        );
        let FrozenStorage::FlatScalar { shape, .. } = &mut buffers.storage else {
            panic!("the scalar sink retains its storage owner");
        };
        *shape = actual;
        let mut receiver = FullRecordReceiver {
            images: ImageRows(Vec::new()),
            expected: Vec::new(),
        };
        let result = bind_final_literals(buffers, &mut receiver, &mut Unmetered);
        if correct {
            assert!(matches!(result.unwrap(), LiteralCheck::Pass(_)));
        } else {
            let Err(error) = result else {
                panic!("typed empty metadata changed after capture");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(_))
            ));
        }
    }
}

#[test]
fn scalar_full_readback_has_a_polygon_row_without_ring_images() {
    use crate::geometry::{GeometryKind, Polygon};

    let full = Shape::Polygon(Polygon::full());
    let finite = crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 0))").unwrap();
    for (actual, has_shell) in [
        (full.clone(), false),
        (
            Shape::Empty(GeometryKind::Polygon, CoordinateAxes::XY),
            false,
        ),
        (finite, false),
        (full.clone(), true),
    ] {
        let correct = actual == full && !has_shell;
        let layout = ShapeLiteralLayout::<u32> {
            structure: Some(ShapeStructure::capture(&full)),
            points: Vec::new(),
            lines: Vec::new(),
            polygons: vec![LiteralPolygon {
                output: 0,
                axes: CoordinateAxes::XY,
                shell: has_shell.then(|| LiteralSequence {
                    output: 0,
                    axes: CoordinateAxes::XY,
                    images: Vec::new(),
                }),
                holes: Vec::new(),
            }],
        };
        let buffers = FrozenLiteralBuffers::shapes(actual, layout);
        let mut receiver = FullRecordReceiver {
            images: ImageRows(Vec::new()),
            expected: Vec::new(),
        };
        let result = bind_final_literals(buffers, &mut receiver, &mut Unmetered);
        if correct {
            assert!(matches!(result.unwrap(), LiteralCheck::Pass(_)));
        } else {
            let Err(error) = result else {
                panic!("Full readback accepted changed polygon or ring state");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(_))
            ));
        }
    }
}

#[test]
fn selected_polygon_readback_checks_both_sides_and_planar_coercion() {
    use crate::array::StreamingShapes;
    use crate::geometry::embedding_completion::literals::FlatLiteralLayout;
    use crate::geometry::storage::GeometryArrayStorage;
    use crate::geometry::types::SurfaceSide;

    #[derive(Clone, Copy, Debug)]
    enum Destination {
        Flattened,
        Captured,
        Packed,
    }

    let source_polygon = selected_polygon_fixture(SurfaceSide::Left, SurfaceSide::Left);
    let records = source_polygon
        .rings()
        .flat_map(|ring| ring.coords().points())
        .collect::<Vec<_>>();
    let xy = records
        .iter()
        .map(|point| (point.x, point.y))
        .collect::<Vec<_>>();
    let planar = crate::geometry::Polygon::new(
        source_polygon.shell().unwrap().clone(),
        source_polygon.holes().cloned().collect(),
    );
    for destination in [
        Destination::Flattened,
        Destination::Captured,
        Destination::Packed,
    ] {
        for (correct, expected_polygon, actual) in [
            (true, source_polygon.clone(), source_polygon.clone()),
            (
                false,
                source_polygon.clone(),
                selected_polygon_fixture(SurfaceSide::Right, SurfaceSide::Left),
            ),
            (
                false,
                source_polygon.clone(),
                selected_polygon_fixture(SurfaceSide::Left, SurfaceSide::Right),
            ),
            (false, source_polygon.clone(), planar.clone()),
            (false, planar.clone(), source_polygon.clone()),
        ] {
            let source = Shape::Polygon(expected_polygon);
            let actual = Shape::Polygon(actual);
            let address = LiteralAddress {
                operation: 0,
                logical_row: 0,
                group_row: None,
                value_row: None,
                output: 0,
            };
            let mut next_image = 0_u32;
            let layout = ShapeLiteralLayout {
                structure: Some(ShapeStructure::capture(&source)),
                points: Vec::new(),
                lines: Vec::new(),
                polygons: vec![polygon_record_map(&source_polygon, 0, &mut next_image)],
            };
            let buffers = match destination {
                Destination::Flattened | Destination::Captured | Destination::Packed => {
                    let mut flat = FlatLiteralLayout::with_capacity(1);
                    if matches!(destination, Destination::Flattened) {
                        flat.push_layout(LiteralRowLayout {
                            operation: 0,
                            logical_row: 0,
                            group_row: None,
                            value_row: None,
                            layout,
                        })
                        .unwrap();
                    } else {
                        let mut image = 0_u32;
                        flat.capture_shape(&source, address, &mut |_, _| {
                            let current = image;
                            image = image.checked_add(1).unwrap();
                            Ok(current)
                        })
                        .unwrap();
                    }
                    if matches!(destination, Destination::Packed) {
                        let mut writer = StreamingShapes::with_capacity(0, 1);
                        writer.try_push(actual).unwrap();
                        let (storage, missing, storage_layout) = writer.finish_parts().unwrap();
                        assert!(matches!(storage, GeometryArrayStorage::Packed(_)));
                        FrozenLiteralBuffers::flat_rows(
                            Arc::new(storage),
                            missing,
                            storage_layout,
                            flat,
                            &mut Unmetered,
                        )
                        .unwrap()
                    } else {
                        FrozenLiteralBuffers::flat_shape(actual, flat)
                    }
                },
            };
            let mut receiver = FullRecordReceiver {
                images: ImageRows(points(&xy).exact),
                expected: records.iter().map(|&record| (address, record)).collect(),
            };
            let result = bind_final_literals(buffers, &mut receiver, &mut Unmetered);
            if correct {
                assert!(
                    matches!(result.unwrap(), LiteralCheck::Pass(_)),
                    "{destination:?}"
                );
            } else {
                let Err(error) = result else {
                    panic!("{destination:?} accepted changed polygon selection");
                };
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(
                        _
                    ))
                ));
            }
        }
    }
}

#[test]
fn single_ring_capture_preserves_producer_selected_surface_side() {
    use crate::array::StreamingShapes;
    use crate::geometry::embedding_completion::literals::FlatLiteralLayout;
    use crate::geometry::storage::GeometryArrayStorage;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let Shape::Polygon(planar) = crate::io::parse_wkt("POLYGON ((0 0, 6 0, 0 6, 0 0))").unwrap()
    else {
        panic!("polygon fixture");
    };
    let ring = planar.shell().unwrap();
    let records = ring.coords().points().collect::<Vec<_>>();
    let xy = records
        .iter()
        .map(|point| (point.x, point.y))
        .collect::<Vec<_>>();
    let address = LiteralAddress {
        operation: 0,
        logical_row: 0,
        group_row: None,
        value_row: None,
        output: 0,
    };
    for (captured, published, correct) in [
        (Some(SurfaceSide::Left), Some(SurfaceSide::Left), true),
        (Some(SurfaceSide::Right), Some(SurfaceSide::Right), true),
        (Some(SurfaceSide::Left), Some(SurfaceSide::Right), false),
        (Some(SurfaceSide::Right), None, false),
        (None, None, true),
        (None, Some(SurfaceSide::Left), false),
    ] {
        for packed in [false, true] {
            let actual = Shape::Polygon(published.map_or_else(
                || planar.clone(),
                |side| {
                    crate::geometry::Polygon::surface(SurfaceRing::new(ring.clone(), side), vec![])
                },
            ));
            let mut flat = FlatLiteralLayout::with_capacity(1);
            let mut image = 0_u32;
            flat.capture_polygon_ring(
                ring.coords(),
                ring.coords().axes(),
                captured,
                address,
                &mut |_, _| {
                    let current = image;
                    image = image.checked_add(1).unwrap();
                    Ok(current)
                },
            )
            .unwrap();
            let buffers = if packed {
                let mut writer = StreamingShapes::with_capacity(0, 1);
                writer.try_push(actual).unwrap();
                let (storage, missing, storage_layout) = writer.finish_parts().unwrap();
                assert!(matches!(storage, GeometryArrayStorage::Packed(_)));
                FrozenLiteralBuffers::flat_rows(
                    Arc::new(storage),
                    missing,
                    storage_layout,
                    flat,
                    &mut Unmetered,
                )
                .unwrap()
            } else {
                FrozenLiteralBuffers::flat_shape(actual, flat)
            };
            let mut receiver = FullRecordReceiver {
                images: ImageRows(points(&xy).exact),
                expected: records.iter().map(|&record| (address, record)).collect(),
            };
            let result = bind_final_literals(buffers, &mut receiver, &mut Unmetered);
            if correct {
                assert!(matches!(result.unwrap(), LiteralCheck::Pass(_)));
            } else {
                assert!(result.is_err(), "changed selected region must be rejected");
            }
        }
    }
}

#[test]
fn compound_readback_keeps_surface_members_and_empty_positions() {
    use crate::geometry::embedding_completion::literals::FlatLiteralLayout;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{MultiMember, MultiPolygon, Polygon};

    let polygon = selected_polygon_fixture(SurfaceSide::Left, SurfaceSide::Left);
    let changed = selected_polygon_fixture(SurfaceSide::Left, SurfaceSide::Right);
    for collection in [false, true] {
        let compound = |polygon| {
            let polygons = Shape::MultiPolygon(
                MultiPolygon::try_new(CoordinateAxes::XY, vec![
                    MultiMember::Empty,
                    MultiMember::Value(polygon),
                    MultiMember::Empty,
                    MultiMember::Value(Polygon::full()),
                ])
                .unwrap(),
            );
            if collection {
                Shape::geometry_collection(vec![
                    Shape::Point(Point::new_raw_xy(20.0, 30.0)),
                    polygons,
                ])
                .unwrap()
            } else {
                polygons
            }
        };
        let source = compound(polygon.clone());
        for captured in [false, true] {
            for (correct, actual) in [(true, polygon.clone()), (false, changed.clone())] {
                let address = LiteralAddress {
                    operation: 0,
                    logical_row: 0,
                    group_row: None,
                    value_row: None,
                    output: 0,
                };
                let mut expected = Vec::new();
                let mut flat = FlatLiteralLayout::with_capacity(1);
                if captured {
                    flat.capture_shape(&source, address, &mut |address, record| {
                        let image = u32::try_from(expected.len()).unwrap();
                        expected.push((address, record));
                        Ok(image)
                    })
                    .unwrap();
                } else {
                    let mut next = 0;
                    let points = if collection {
                        let record = Point::new_raw_xy(20.0, 30.0);
                        expected.push((address, record));
                        next = 1;
                        vec![LiteralPoint {
                            output: 0,
                            axes: CoordinateAxes::XY,
                            image: 0,
                        }]
                    } else {
                        Vec::new()
                    };
                    let polygons = vec![
                        polygon_record_map(&polygon, 0, &mut next),
                        polygon_record_map(&Polygon::full(), 1, &mut next),
                    ];
                    expected.extend(
                        polygon
                            .rings()
                            .flat_map(|ring| ring.coords().points())
                            .map(|record| (address, record)),
                    );
                    flat.push_layout(LiteralRowLayout {
                        operation: 0,
                        logical_row: 0,
                        group_row: None,
                        value_row: None,
                        layout: ShapeLiteralLayout {
                            structure: Some(ShapeStructure::capture(&source)),
                            points,
                            lines: Vec::new(),
                            polygons,
                        },
                    })
                    .unwrap();
                }
                let xy = expected
                    .iter()
                    .map(|(_, point)| (point.x, point.y))
                    .collect::<Vec<_>>();
                let mut receiver = FullRecordReceiver {
                    images: ImageRows(points(&xy).exact),
                    expected,
                };
                let result = bind_final_literals(
                    FrozenLiteralBuffers::flat_shape(compound(actual), flat),
                    &mut receiver,
                    &mut Unmetered,
                );
                if correct {
                    assert!(matches!(result.unwrap(), LiteralCheck::Pass(_)));
                } else {
                    let Err(error) = result else {
                        panic!("compound publication accepted a changed hole selection");
                    };
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::Invalid(_)
                        )
                    ));
                }
            }
        }
    }
}

fn polygon_record_map(
    polygon: &crate::geometry::Polygon,
    output: u32,
    next_image: &mut u32,
) -> LiteralPolygon<u32> {
    let mut ring_layout = |ring: &crate::geometry::Ring| {
        let end = next_image
            .checked_add(u32::try_from(ring.len()).unwrap())
            .unwrap();
        let images = (*next_image..end).collect();
        *next_image = end;
        LiteralSequence {
            output,
            axes: polygon.axes(),
            images,
        }
    };
    let shell = polygon.shell().map(&mut ring_layout);
    let holes = polygon.holes().map(ring_layout).collect();
    LiteralPolygon {
        output,
        axes: polygon.axes(),
        shell,
        holes,
    }
}

fn selected_polygon_fixture(
    shell_side: SurfaceSide,
    hole_side: SurfaceSide,
) -> crate::geometry::Polygon {
    use crate::geometry::types::SurfaceRing;

    let Shape::Polygon(planar) =
        crate::io::parse_wkt("POLYGON ((0 0, 6 0, 6 6, 0 6, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))")
            .unwrap()
    else {
        panic!("polygon fixture");
    };
    crate::geometry::Polygon::surface(
        SurfaceRing::new(planar.shell().unwrap().clone(), shell_side),
        vec![SurfaceRing::new(
            planar.holes().next().unwrap().clone(),
            hole_side,
        )],
    )
}

#[test]
fn empty_group_readback_checks_captured_presence_and_length() {
    use crate::geometry::embedding_completion::storage::FrozenStorage;

    for (offsets, missing) in [
        (vec![0, 0], ValidityMask::from_vec(1, vec![true])),
        (vec![0], None),
    ] {
        let mut buffers = FrozenLiteralBuffers::<u32>::groups(
            Arc::new(GeometryArrayStorage::Mixed(Vec::new())),
            None,
            StorageLayout::LogicalRows,
            Vec::new(),
            vec![0, 0],
            None,
            &mut Unmetered,
        )
        .unwrap();
        let FrozenStorage::Groups { groups, .. } = &mut buffers.storage else {
            panic!("the group sink retains its storage owner");
        };
        groups.offsets = offsets;
        groups.missing = missing;
        let mut receiver = FullRecordReceiver {
            images: ImageRows(Vec::new()),
            expected: Vec::new(),
        };
        let Err(error) = bind_final_literals(buffers, &mut receiver, &mut Unmetered) else {
            panic!("an empty group changed after capture");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(_))
        ));
    }
}

#[test]
fn group_readback_rejects_a_shortened_missing_mask_before_access() {
    use crate::geometry::embedding_completion::storage::FrozenStorage;

    let mut buffers = FrozenLiteralBuffers::<u32>::groups(
        Arc::new(GeometryArrayStorage::Mixed(Vec::new())),
        None,
        StorageLayout::LogicalRows,
        Vec::new(),
        vec![0, 0, 0],
        ValidityMask::from_vec(2, vec![true, false]),
        &mut Unmetered,
    )
    .unwrap();
    let FrozenStorage::Groups { groups, .. } = &mut buffers.storage else {
        panic!("the group sink retains its storage owner");
    };
    groups.missing = ValidityMask::from_vec(1, vec![true]);
    let mut receiver = FullRecordReceiver {
        images: ImageRows(Vec::new()),
        expected: Vec::new(),
    };
    let Err(error) = bind_final_literals(buffers, &mut receiver, &mut Unmetered) else {
        panic!("the final group missing mask changed length");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(_)),
    ));
}

#[test]
fn packed_line_and_polygon_coordinates_bind_from_final_csr_windows() {
    let records = [
        xyzm_point(10.0, 20.0, 110.0, 1010.0),
        xyzm_point(12.0, 24.0, 120.0, 1020.0),
        xyzm_point(14.0, 28.0, 140.0, 1040.0),
    ];
    let exact = points(&[(10.0, 20.0), (12.0, 24.0), (14.0, 28.0)]).exact;
    let mut work = Unmetered;
    let line_buffers = FrozenLiteralBuffers::rows(
        line_rows(&records),
        None,
        StorageLayout::LogicalRows,
        vec![Some(LiteralRowLayout {
            operation: 13,
            logical_row: 0,
            group_row: None,
            value_row: None,
            layout: ShapeLiteralLayout {
                structure: Some(ShapeStructure::primitive(
                    crate::geometry::GeometryKind::LineString,
                    CoordinateAxes::XYZM,
                    false,
                )),
                points: Vec::new(),
                lines: vec![LiteralSequence {
                    output: 0,
                    axes: CoordinateAxes::XYZM,
                    images: vec![0, 1, 2],
                }],
                polygons: Vec::new(),
            },
        })],
        &mut work,
    )
    .expect("admit final packed line columns");
    let mut line_receiver = FullRecordReceiver {
        images: ImageRows(exact.clone()),
        expected: records
            .iter()
            .copied()
            .map(|record| {
                (
                    LiteralAddress {
                        operation: 13,
                        logical_row: 0,
                        group_row: None,
                        value_row: None,
                        output: 0,
                    },
                    record,
                )
            })
            .collect(),
    };
    assert!(matches!(
        bind_final_literals(line_buffers, &mut line_receiver, &mut work)
            .expect("bind final line columns"),
        LiteralCheck::Pass(_)
    ));

    let ring = [records[0], records[1], records[2], records[0]];
    let polygon_buffers = FrozenLiteralBuffers::rows(
        polygon_rows(&ring),
        None,
        StorageLayout::LogicalRows,
        vec![Some(LiteralRowLayout {
            operation: 17,
            logical_row: 0,
            group_row: None,
            value_row: None,
            layout: ShapeLiteralLayout {
                structure: Some(ShapeStructure::primitive(
                    crate::geometry::GeometryKind::Polygon,
                    CoordinateAxes::XYZM,
                    false,
                )),
                points: Vec::new(),
                lines: Vec::new(),
                polygons: vec![LiteralPolygon {
                    output: 0,
                    axes: CoordinateAxes::XYZM,
                    shell: Some(LiteralSequence {
                        output: 0,
                        axes: CoordinateAxes::XYZM,
                        images: vec![0, 1, 2, 0],
                    }),
                    holes: Vec::new(),
                }],
            },
        })],
        &mut work,
    )
    .expect("admit final packed polygon columns");
    let mut polygon_receiver = FullRecordReceiver {
        images: ImageRows(exact),
        expected: records
            .iter()
            .copied()
            .map(|record| {
                (
                    LiteralAddress {
                        operation: 17,
                        logical_row: 0,
                        group_row: None,
                        value_row: None,
                        output: 0,
                    },
                    record,
                )
            })
            .collect(),
    };
    assert!(matches!(
        bind_final_literals(polygon_buffers, &mut polygon_receiver, &mut work)
            .expect("bind final polygon columns"),
        LiteralCheck::Pass(_)
    ));
}

#[test]
fn groups_bind_values_after_csr_and_validity_admission() {
    let first = xyzm_point(10.0, 20.0, 110.0, 1010.0);
    let second = xyzm_point(20.0, 30.0, 220.0, 2020.0);
    let third = xyzm_point(30.0, 40.0, 330.0, 3030.0);
    let corrupted_third = xyzm_point(30.0, 40.0, 330.0, 3031.0);
    let mut work = Unmetered;
    let valid = FrozenLiteralBuffers::groups(
        point_rows(&[first, second, third]),
        None,
        StorageLayout::LogicalRows,
        vec![
            Some(point_literal_row(0, 11, 0, Some(0), Some(0))),
            Some(point_literal_row(1, 11, 0, Some(0), Some(1))),
            Some(point_literal_row(2, 11, 91, Some(3), Some(2))),
        ],
        vec![0, 2, 2, 2, 3],
        ValidityMask::from_vec(4, vec![false, false, true, false]),
        &mut work,
    )
    .expect("admit valid group CSR and values");
    let mut valid_receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0), (20.0, 30.0), (30.0, 40.0)]).exact),
        expected: vec![
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 0,
                    group_row: Some(0),
                    value_row: Some(0),
                    output: 0,
                },
                first,
            ),
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 0,
                    group_row: Some(0),
                    value_row: Some(1),
                    output: 0,
                },
                second,
            ),
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 91,
                    group_row: Some(3),
                    value_row: Some(2),
                    output: 0,
                },
                third,
            ),
        ],
    };
    assert!(matches!(
        bind_final_literals(valid, &mut valid_receiver, &mut work)
            .expect("bind valid group storage"),
        LiteralCheck::Pass(_)
    ));
    let buffers = FrozenLiteralBuffers::groups(
        point_rows(&[first, second, corrupted_third]),
        None,
        StorageLayout::LogicalRows,
        vec![
            Some(point_literal_row(0, 11, 0, Some(0), Some(0))),
            Some(point_literal_row(1, 11, 0, Some(0), Some(1))),
            Some(point_literal_row(2, 11, 91, Some(3), Some(2))),
        ],
        vec![0, 2, 2, 2, 3],
        ValidityMask::from_vec(4, vec![false, false, true, false]),
        &mut work,
    )
    .expect("admit group CSR, validity, and value maps");
    let mut receiver = FullRecordReceiver {
        images: ImageRows(points(&[(10.0, 20.0), (20.0, 30.0), (30.0, 40.0)]).exact),
        expected: vec![
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 0,
                    group_row: Some(0),
                    value_row: Some(0),
                    output: 0,
                },
                first,
            ),
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 0,
                    group_row: Some(0),
                    value_row: Some(1),
                    output: 0,
                },
                second,
            ),
            (
                LiteralAddress {
                    operation: 11,
                    logical_row: 91,
                    group_row: Some(3),
                    value_row: Some(2),
                    output: 0,
                },
                third,
            ),
        ],
    };
    let LiteralCheck::Reject(rejected) =
        bind_final_literals(buffers, &mut receiver, &mut work).expect("bind final Groups storage")
    else {
        panic!("the grouped value's changed final M ordinate must be rejected");
    };
    assert_eq!(rejected, vec![2]);
}
