use super::super::receipt::ProducerDrawingReceipt;
use super::*;
use crate::crs::frame::crs_arc_static;
use crate::geometry::embedding_completion::literals::{
    LiteralPoint, LiteralRowLayout, ShapeLiteralLayout, ShapeStructure,
};
use crate::geometry::{CoordinateAxes, MOrdinate, ZOrdinate};

fn small_voronoi_writer() -> PublicationRows {
    use crate::geometry::ExpansionBudget;
    let source = Shape::MultiPoint(
        vec![
            Point::new_raw_xy(-1.0, -1.0),
            Point::new_raw_xy(1.0, -1.0),
            Point::new_raw_xy(1.0, 1.0),
            Point::new_raw_xy(-1.0, 1.0),
        ]
        .into(),
    );
    let mut budget = ExpansionBudget::new("voronoi_cells", "mesh receipt omission");
    let outputs = source.planar_voronoi_cells(None, &mut budget).unwrap();
    let mut writer = PublicationRows::with_producer_drawing_capacity(0);
    for shape in outputs {
        writer
            .try_push_drawing(shape, writer.next_value_row(), "voronoi_cells")
            .unwrap();
    }
    writer
}

#[test]
fn voronoi_receipt_omission_is_rejected_by_final_readback() {
    let (control_values, _) = small_voronoi_writer()
        .finish_geometry(Space::default())
        .unwrap()
        .into_array()
        .unwrap();
    assert_eq!(control_values.len(), 4);
    let mut writer = small_voronoi_writer();
    writer.records.pop().expect("Voronoi output has literals");
    match writer.finish_geometry(Space::default()) {
        Err(error) => assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        )),
        Ok(_) => panic!("the shared readback rejects a missing Voronoi literal"),
    }
}
fn xyzm(x: f64, y: f64, z: f64, m: f64) -> Point {
    Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)))
}

fn captured(
    pending: &mut PendingPublicationRow,
) -> (&mut LiteralAddress, &mut Vec<ProducerLiteral>) {
    let PendingAdmission::Checked {
        address, records, ..
    } = &mut pending.admission
    else {
        panic!("the fixture owns an independently captured drawing");
    };
    (address, records)
}

fn drawing_pending(shape: Shape, row: usize) -> PendingPublicationRow {
    let mut image = 0;
    let mut outputs = (0, 0, 0);
    let (layout, literals) =
        ProducerDrawingReceipt::drawing_layout(&shape, row, None, None, &mut image, &mut outputs)
            .unwrap();
    PendingPublicationRow::producer_drawing(shape, layout, literals, row, "domain test").unwrap()
}

#[test]
fn checked_scalar_receipts_survive_batch_transfer_and_detect_record_changes() {
    fn build(corrupt: bool) -> Result<crate::PyGeometryArray> {
        let frame = Space::default();
        let shapes = [
            crate::io::parse_wkt("LINESTRING ZM (0 0 1 2, 3 4 5 6)")?,
            crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 0))")?,
        ];
        let mut rows = PublicationRows::with_producer_drawing_capacity(shapes.len());
        for (logical_row, shape) in shapes.into_iter().enumerate() {
            let finished = super::super::finish::finish_producer_drawing(
                ProducerDrawingReceipt::drawing(shape)?,
                frame.clone(),
                StorageTarget::Scalar,
            )?;
            let mut pending = finished.into_pending_row(
                logical_row,
                EvaluationBudget::new("checked scalar transfer", 4)?,
                &frame,
            )?;
            if corrupt && logical_row == 0 {
                let PendingAdmission::Checked { records, .. } = &mut pending.admission else {
                    panic!("the transferred scalar must retain checked records");
                };
                records[0].record =
                    Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(1.0)), MOrdinate(Some(9.0)));
            }
            rows.try_push(GeometryOutput::Pending(pending))?;
        }
        rows.finish(frame)
    }

    assert_eq!(build(false).unwrap().len(), 2);
    assert!(
        build(true).is_err(),
        "the final batch must compare retained M ordinates"
    );
}

#[test]
fn checked_scalar_transfer_ignores_unvisited_snapshot_entries() {
    fn pending(remaining: Option<u128>) -> PendingPublicationRow {
        let point = xyzm(2.0, 3.0, 4.0, 5.0);
        let mut receipt = ProducerDrawingReceipt::drawing(Shape::Point(point)).unwrap();
        let original = &receipt.literals[0];
        let address = original.address;
        let image = original.image;
        receipt
            .literals
            .push(ProducerLiteral::from_point(address, image, point));
        receipt.literals.push(ProducerLiteral::from_point(
            LiteralAddress {
                logical_row: 1,
                ..address
            },
            image,
            xyzm(8.0, 9.0, 10.0, 11.0),
        ));
        receipt.literals.push(ProducerLiteral::from_point(
            address,
            ProducerImageId::new(42),
            point,
        ));
        let frame = Space::default();
        let finished = super::super::finish::finish_producer_drawing(
            receipt,
            frame.clone(),
            StorageTarget::Scalar,
        )
        .unwrap();
        let work = remaining.map_or_else(
            || EvaluationBudget::new("scalar receipt transfer", 1).unwrap(),
            |ticks| {
                EvaluationBudget::with_remaining_ticks_for_test("scalar receipt transfer", 1, ticks)
                    .unwrap()
            },
        );
        finished.into_pending_row(0, work, &frame).unwrap()
    }

    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending(None)))
        .unwrap();
    assert_eq!(rows.finish(Space::default()).unwrap().len(), 1);

    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending(Some(2))))
        .expect("one checked literal and one row consume two ticks");
}

#[test]
fn unused_scalar_snapshot_entry_does_not_block_empty_normalization() {
    let frame = Space::default();
    let mut receipt = ProducerDrawingReceipt::drawing(Shape::empty_point()).unwrap();
    receipt.literals.push(ProducerLiteral::from_point(
        LiteralAddress {
            operation: 0,
            logical_row: 0,
            group_row: None,
            value_row: None,
            output: 0,
        },
        ProducerImageId::new(0),
        xyzm(1.0, 2.0, 3.0, 4.0),
    ));
    let finished = super::super::finish::finish_producer_drawing(
        receipt,
        frame.clone(),
        StorageTarget::Scalar,
    )
    .unwrap();
    let mut pending = finished
        .into_pending_row(
            0,
            EvaluationBudget::new("empty scalar transfer", 0).unwrap(),
            &frame,
        )
        .unwrap();
    pending
        .replace_empty_shape(Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XY,
        ))
        .unwrap();
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    assert_eq!(rows.finish(frame).unwrap().len(), 1);
}

#[test]
fn transferred_scalar_keeps_producer_selected_surface_side() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let Shape::Polygon(planar) = crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 0))").unwrap()
    else {
        panic!("the fixture is a polygon");
    };
    let ring = planar.shell().unwrap().clone();
    let surface = |side| {
        Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(ring.clone(), side),
            vec![],
        ))
    };
    let frame = Space::default();
    for change_side in [false, true] {
        let mut rows = PublicationRows::with_producer_drawing_capacity(2);
        for (logical_row, shape) in [
            Shape::geometry_collection(vec![Shape::Point(Point::new_raw_xy(1.0, 1.0))]).unwrap(),
            surface(SurfaceSide::Right),
        ]
        .into_iter()
        .enumerate()
        {
            let finished = super::super::finish::finish_producer_drawing(
                ProducerDrawingReceipt::drawing(shape).unwrap(),
                frame.clone(),
                StorageTarget::Scalar,
            )
            .unwrap();
            let mut pending = finished
                .into_pending_row(
                    logical_row,
                    EvaluationBudget::new("surface side transfer", 4).unwrap(),
                    &frame,
                )
                .unwrap();
            if change_side && logical_row == 1 {
                pending.shape = surface(SurfaceSide::Left);
            }
            rows.try_push(GeometryOutput::Pending(pending)).unwrap();
        }
        assert_eq!(rows.finish(frame.clone()).is_err(), change_side);
    }
}

#[test]
fn final_writer_rejects_present_to_missing() {
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(drawing_pending(
        Shape::Point(xyzm(2., 3., 4., 5.)),
        0,
    )))
    .unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer.try_push_missing().unwrap();
    rows.writer = writer;
    let Err(error) = rows.finish(Space::default()) else {
        panic!("the final writer dropped an accepted present row");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[rstest::rstest]
#[case::vec(vec![], vec![])]
#[case::vec_false(vec![false], vec![false])]
#[case::vec_true(vec![true], vec![true])]
#[case::vec_false_443698ae(vec![false], vec![true])]
#[case::vec_true_90108a1c(vec![true], vec![false])]
#[case::vec_true_false(vec![true, false], vec![false, true])]
#[case::vec_true_false_caebdbad(vec![true, false], vec![true])]
fn array_batch_preserves_missing_and_other_producer_row_domains(
    #[case] expected: Vec<bool>,
    #[case] actual: Vec<bool>,
) {
    let correct = expected == actual;
    let mut domain = FlatLiteralLayout::with_capacity(expected.len());
    domain.rows.extend(
        expected
            .into_iter()
            .map(|present| present.then_some(FlatRowBinding::OtherProducer)),
    );
    let mut writer = StreamingShapes::with_capacity(0, actual.len());
    for present in actual {
        if present {
            writer.try_push(Shape::Point(xyzm(2., 3., 4., 5.))).unwrap();
        } else {
            writer.try_push_missing().unwrap();
        }
    }
    let (storage, missing, layout) = writer.finish_parts().unwrap();
    let batch = ArrayPublicationBatch {
        storage: Arc::new(storage),
        missing,
        layout,
        expected: domain,
        records: Vec::new(),
        accounts: Vec::new(),
        drawing_only: false,
    };
    let result = finish_array_batch(batch, Space::default(), &mut Unmetered);
    if correct {
        assert!(matches!(result.unwrap(), PublicationOutcome::Pass(_)));
    } else {
        let Err(error) = result else {
            panic!("a writer changed a missing or other-producer row domain");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ));
    }
}

#[test]
fn final_writer_rejects_typed_empty_substitution() {
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(drawing_pending(
        Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XYZM,
        ),
        0,
    )))
    .unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer
        .try_push(Shape::Empty(
            crate::geometry::GeometryKind::Point,
            CoordinateAxes::XY,
        ))
        .unwrap();
    rows.writer = writer;
    let Err(error) = rows.finish(Space::default()) else {
        panic!("the final writer substituted typed-empty metadata");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[rstest::rstest]
#[case::missing_becomes_present("missing becomes present", vec![None], {
    let point = Shape::Point(xyzm(2., 3., 4., 5.));
    vec![Some(point,)]
})]
#[case::same_count_validity_swap(
    "same-count validity swap",
    {
        let point = Shape::Point(xyzm(2., 3., 4., 5.));
        vec![Some(point), None]
    },
    {
        let point = Shape::Point(xyzm(2., 3., 4., 5.));
        vec![None, Some(point)]
    }
)]
#[case::trailing_missing_row_deletion(
    "trailing missing row deletion",
    {
        let point = Shape::Point(xyzm(2., 3., 4., 5.));
        vec![Some(point), None]
    },
    {
        let point = Shape::Point(xyzm(2., 3., 4., 5.));
        vec![Some(point)]
    }
)]
#[case::all_missing_truncation("all-missing truncation", vec![None, None], vec![None])]
#[case::zero_row_insertion("zero-row insertion", vec![], vec![None])]
#[case::present_empty_becomes_missing("present empty becomes missing", {
let empty = Shape::Empty(
        crate::geometry::GeometryKind::LineString,
        CoordinateAxes::XYZM,
    );
vec![Some(empty)]
}, vec![
            None,
        ])]
fn final_writer_rejects_changed_logical_domains(
    #[case] name: &str,
    #[case] expected: Vec<Option<Shape>>,
    #[case] actual: Vec<Option<Shape>>,
) {
    let mut rows = PublicationRows::with_producer_drawing_capacity(expected.len());
    for (logical, shape) in expected.into_iter().enumerate() {
        if let Some(shape) = shape {
            rows.try_push(GeometryOutput::Pending(drawing_pending(shape, logical)))
                .unwrap();
        } else {
            rows.try_push_missing().unwrap();
        }
    }
    let mut writer = StreamingShapes::with_capacity(0, actual.len());
    for shape in actual {
        if let Some(shape) = shape {
            writer.try_push(shape).unwrap();
        } else {
            writer.try_push_missing().unwrap();
        }
    }
    rows.writer = writer;
    let Err(error) = rows.finish(Space::default()) else {
        panic!("{name}: changed final domain was published");
    };
    assert!(
        matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ),
        "{name}: {error:?}"
    );
}

#[rstest::rstest]
#[case::vec(vec![])]
#[case::vec_none_none(vec![None, None])]
#[case::vec_some_shape_empty_crate_geometry_geometrykind_16a39548(vec![Some(Shape::Empty(
    crate::geometry::GeometryKind::LineString,
    CoordinateAxes::XYZM,
))])]
#[case::vec_none_some_shape_point_xyzm_2_3_4_5_none(vec![None, Some(Shape::Point(xyzm(2., 3., 4., 5.))), None])]
fn final_writer_preserves_empty_and_missing_domains(#[case] expected: Vec<Option<Shape>>) {
    let mut rows = PublicationRows::with_producer_drawing_capacity(expected.len());
    for (logical, shape) in expected.iter().cloned().enumerate() {
        if let Some(shape) = shape {
            rows.try_push(GeometryOutput::Pending(drawing_pending(shape, logical)))
                .unwrap();
        } else {
            rows.try_push_missing().unwrap();
        }
    }
    let result = rows.finish(Space::default()).unwrap();
    assert_eq!(result.len(), expected.len());
}

#[rstest::rstest]
#[case::point_2_3("POINT (2 3)", "MULTIPOINT ((2 3))")]
#[case::geometrycollection_geometrycollection_point_2_3(
    "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT (2 3)))",
    "GEOMETRYCOLLECTION (POINT (2 3))"
)]
#[case::multipoint_empty_2_3("MULTIPOINT (EMPTY, (2 3))", "MULTIPOINT ((2 3), EMPTY)")]
#[case::linestring_zm_empty("LINESTRING ZM EMPTY", "LINESTRING EMPTY")]
#[case::linestring_zm_empty_9f0aae9c("LINESTRING ZM EMPTY", "POINT ZM EMPTY")]
fn final_writer_rejects_changed_container_structure(
    #[case] expected: &'static str,
    #[case] actual: &'static str,
) {
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(drawing_pending(
        crate::io::parse_wkt(expected).unwrap(),
        0,
    )))
    .unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer
        .try_push(crate::io::parse_wkt(actual).unwrap())
        .unwrap();
    rows.writer = writer;
    let Err(error) = rows.finish(Space::default()) else {
        panic!("{expected} was replaced with {actual}");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[test]
fn final_writer_accepts_authorized_typed_empty_normalization() {
    let mut pending = drawing_pending(
        Shape::Empty(crate::geometry::GeometryKind::Point, CoordinateAxes::XY),
        0,
    );
    pending
        .replace_empty_shape(Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XYZM,
        ))
        .unwrap();
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    assert_eq!(rows.finish(Space::default()).unwrap().len(), 1);
}

#[test]
fn replaced_empty_collection_keeps_only_its_new_structure() {
    let original = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION (POINT EMPTY, GEOMETRYCOLLECTION (LINESTRING EMPTY))",
    )
    .unwrap();
    let replacement =
        crate::io::parse_wkt("GEOMETRYCOLLECTION (POLYGON EMPTY, POINT EMPTY)").unwrap();

    for substitute_original in [false, true] {
        let mut pending = drawing_pending(original.clone(), 0);
        pending.replace_empty_shape(replacement.clone()).unwrap();
        if substitute_original {
            pending.shape = original.clone();
        }
        let mut rows = PublicationRows::with_producer_drawing_capacity(1);
        rows.try_push(GeometryOutput::Pending(pending)).unwrap();
        let result = rows.finish(Space::default());
        if substitute_original {
            let Err(error) = result else {
                panic!("the original collection replaced the accepted structure");
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
            ));
        } else {
            assert_eq!(result.unwrap().len(), 1);
        }
    }
}

#[test]
fn pending_append_preserves_captured_empty_structure() {
    let mut pending = drawing_pending(
        Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XYZM,
        ),
        0,
    );
    pending.shape = Shape::Empty(crate::geometry::GeometryKind::Point, CoordinateAxes::XY);
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    let Err(error) = rows.finish(Space::default()) else {
        panic!("append recovered its expectation from substituted output geometry");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[rstest::rstest]
#[case::point_new_raw_axes_0_0_3_0_zordinate_none_mordinate_some_0_0(Point::new_raw_axes(0.0, 3.0, ZOrdinate(None), MOrdinate(Some(-0.0))))]
#[case::point_new_raw_axes_0_0_3_0_zordinate_none_mordinate_some_0_0_52a585fd(Point::new_raw_axes(-0.0, 3.0, ZOrdinate(None), MOrdinate(Some(0.0))))]
#[case::point_new_raw_axes_0_0_3_0_zordinate_none_mordinate_some_7_0(Point::new_raw_axes(-0.0, 3.0, ZOrdinate(None), MOrdinate(Some(7.0))))]
#[case::point_new_raw_xy_0_0_3_0(Point::new_raw_xy(-0.0, 3.0))]
fn final_writer_rejects_xym_record_corruption_without_domain_changes(#[case] actual: Point) {
    let expected = Point::new_raw_axes(-0.0, 3.0, ZOrdinate(None), MOrdinate(Some(-0.0)));

    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(drawing_pending(
        Shape::Point(expected),
        0,
    )))
    .unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer.try_push(Shape::Point(actual)).unwrap();
    rows.writer = writer;
    let Err(error) = rows.finish(Space::default()) else {
        panic!("the final writer changed active XYM bits or axes");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[test]
fn final_groups_reject_changed_empty_group_domains() {
    for (expected, actual) in [(false, true), (true, false)] {
        let mut rows = PublicationRows::with_groups_capacity(1);
        rows.end_group(expected).unwrap();
        let missing = ValidityMask::from_vec(1, vec![actual]);
        let Err(error) = rows.finish_groups(Space::default(), missing) else {
            panic!("an empty group's presence changed");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ));
    }
    let mut rows = PublicationRows::with_groups_capacity(2);
    rows.end_group(false).unwrap();
    rows.end_group(false).unwrap();
    let Destination::DrawingGroups { offsets, .. } = &mut rows.destination else {
        panic!("the group builder owns its offsets");
    };
    offsets.pop();
    let Err(error) = rows.finish_groups(Space::default(), None) else {
        panic!("a trailing empty group was deleted");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[test]
fn final_groups_preserve_empty_missing_and_typed_empty_values() {
    let mut rows = PublicationRows::with_groups_capacity(5);
    rows.end_group(false).unwrap();
    rows.end_group(true).unwrap();
    let mut pending = drawing_pending(
        Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XYZM,
        ),
        2,
    );
    let (layout, _) = captured(&mut pending);
    layout.group_row = Some(2);
    layout.value_row = Some(0);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    rows.end_group(false).unwrap();
    rows.end_group(false).unwrap();
    rows.end_group(false).unwrap();
    let groups = rows
        .finish_groups(
            Space::default(),
            ValidityMask::from_vec(5, vec![false, true, false, false, false]),
        )
        .unwrap();
    assert_eq!(groups.geometry_values_view().unwrap().unwrap().len(), 1);
}

#[test]
fn final_groups_reject_a_typed_empty_value_substitution() {
    let mut rows = PublicationRows::with_groups_capacity(1);
    let mut pending = drawing_pending(
        Shape::Empty(
            crate::geometry::GeometryKind::LineString,
            CoordinateAxes::XYZM,
        ),
        0,
    );
    let (layout, _) = captured(&mut pending);
    layout.group_row = Some(0);
    layout.value_row = Some(0);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    rows.end_group(false).unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer
        .try_push(Shape::Empty(
            crate::geometry::GeometryKind::Point,
            CoordinateAxes::XY,
        ))
        .unwrap();
    rows.writer = writer;
    let Err(error) = rows.finish_groups(Space::default(), None) else {
        panic!("the final Groups writer replaced an accepted typed-empty value");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

#[test]
fn final_groups_reject_shifted_value_boundaries() {
    let mut rows = PublicationRows::with_groups_capacity(2);
    rows.end_group(false).unwrap();
    let mut pending = drawing_pending(Shape::Point(xyzm(2., 3., 4., 5.)), 1);
    let (layout, records) = captured(&mut pending);
    layout.group_row = Some(1);
    layout.value_row = Some(0);
    for literal in records {
        literal.address.logical_row = 1;
        literal.address.group_row = Some(1);
        literal.address.value_row = Some(0);
    }
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    rows.end_group(false).unwrap();
    let Destination::DrawingGroups { offsets, .. } = &mut rows.destination else {
        panic!("the group builder owns its offsets");
    };
    offsets[1] = 1;
    let Err(error) = rows.finish_groups(Space::default(), None) else {
        panic!("a value moved into another group");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}

fn array_batch(stored: Point, expected: Point) -> (ArrayPublicationBatch, Space) {
    let frame = Space::default();
    let image = ProducerImageId::new(0);
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer.try_push(Shape::Point(stored)).unwrap();
    let (storage, missing, layout) = writer.finish_parts().unwrap();
    let mut domain = FlatLiteralLayout::with_capacity(1);
    domain
        .push_layout(LiteralRowLayout {
            operation: 0,
            logical_row: 0,
            group_row: None,
            value_row: None,
            layout: ShapeLiteralLayout {
                structure: Some(ShapeStructure::capture(&Shape::Point(expected))),
                points: vec![LiteralPoint {
                    output: 0,
                    axes: CoordinateAxes::XYZM,
                    image,
                }],
                lines: Vec::new(),
                polygons: Vec::new(),
            },
        })
        .unwrap();
    let records = vec![ProducerLiteral {
        address: LiteralAddress {
            operation: 0,
            logical_row: 0,
            group_row: None,
            value_row: None,
            output: 0,
        },
        image,
        record: expected,
    }];
    (
        ArrayPublicationBatch {
            storage: Arc::new(storage),
            missing,
            layout,
            expected: domain,
            records,
            accounts: vec![(
                0,
                EvaluationBudget::new("array publication test", 0).unwrap(),
            )],
            drawing_only: false,
        },
        frame,
    )
}

fn geographic_drawing_pending() -> (PendingPublicationRow, Space) {
    let frame = Space::new_planar(Some(crs_arc_static("OGC:CRS84")), None).unwrap();
    let shape = crate::io::parse_wkt(
        "MULTIPOINT ZM ((0 0 0 0), (3 0 10 100), (2 2 20 200), (0 2 30 300), (1 1 40 400))",
    )
    .unwrap();
    let pending = PendingPublicationRow::drawing(shape, 0, "drawing test").unwrap();
    (pending, frame)
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_array_drawing_final_writer_rejects_m_only_corruption() {
    let (pending, frame) = geographic_drawing_pending();
    let expected = pending.shape.points_vec().unwrap();
    let changed = std::cell::Cell::new(false);
    let corrupted = pending
        .shape
        .map_points(&|point| {
            let m = point.m().expect("the drawing retains its M ordinate");
            let m = if changed.replace(true) {
                m
            } else {
                f64::from_bits(m.to_bits() ^ 1)
            };
            Ok(Point::new_raw_axes(
                point.x,
                point.y,
                ZOrdinate(point.z()),
                MOrdinate(Some(m)),
            ))
        })
        .unwrap();
    assert!(
        changed.get(),
        "the drawing has at least one captured literal"
    );
    let corrupted_points = corrupted.points_vec().unwrap();
    assert_eq!(expected.len(), corrupted_points.len());
    assert!(
        expected
            .iter()
            .zip(&corrupted_points)
            .all(|(before, after)| {
                before.x.to_bits() == after.x.to_bits()
                    && before.y.to_bits() == after.y.to_bits()
                    && before.z().map(f64::to_bits) == after.z().map(f64::to_bits)
            })
    );
    assert!(
        expected
            .iter()
            .zip(&corrupted_points)
            .any(|(before, after)| before.m() != after.m())
    );

    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    let mut writer = StreamingShapes::with_capacity(0, 1);
    writer.try_push(corrupted).unwrap();
    rows.writer = writer;

    assert!(
        rows.finish(frame).is_err(),
        "final ArrayRows readback must reject the writer's changed M"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_array_drawing_final_writer_rejects_an_omitted_literal() {
    let (pending, frame) = geographic_drawing_pending();
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    assert!(rows.records.pop().is_some());

    assert!(
        rows.finish(frame).is_err(),
        "final ArrayRows readback must reject a missing captured literal"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_array_drawing_final_writer_rejects_a_wrong_logical_identity() {
    let (pending, frame) = geographic_drawing_pending();
    let mut rows = PublicationRows::with_producer_drawing_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending)).unwrap();
    rows.records
        .first_mut()
        .expect("the drawing contains a literal")
        .address
        .logical_row = 1;
    assert!(
        rows.finish(frame).is_err(),
        "final ArrayRows readback must match the captured logical row"
    );
}

fn finish_group_with_receipt_identity_error(
    corrupt_group_identity: bool,
) -> crate::error::Result<Groups> {
    let shape = Shape::Point(xyzm(1.0, 2.0, 3.0, 4.0));
    let mut next_image = 0;
    let mut outputs = (0, 0, 0);
    let (layout, literals) = ProducerDrawingReceipt::drawing_layout(
        &shape,
        0,
        None,
        None,
        &mut next_image,
        &mut outputs,
    )?;
    let mut pending =
        PendingPublicationRow::producer_drawing(shape, layout, literals, 0, "Groups test")?;
    let (layout, records) = captured(&mut pending);
    layout.group_row = Some(0);
    layout.value_row = Some(0);
    for literal in records.iter_mut() {
        literal.address.group_row = Some(0);
        literal.address.value_row = Some(0);
    }
    if corrupt_group_identity {
        records
            .first_mut()
            .expect("the point output has a literal")
            .address
            .group_row = Some(1);
    }

    let mut rows = PublicationRows::with_groups_capacity(1);
    rows.try_push(GeometryOutput::Pending(pending))?;
    rows.end_group(false)?;
    rows.finish_groups(Space::default(), None)
}

#[test]
fn geographic_groups_final_writer_rejects_a_wrong_group_identity() {
    finish_group_with_receipt_identity_error(false)
        .expect("valid publication identity is accepted");
    finish_group_with_receipt_identity_error(true)
        .err()
        .expect("a wrong group identity is rejected");
}

#[test]
fn final_array_storage_m_corruption_is_rejected() {
    let expected = xyzm(1.0, 2.0, 3.0, 4.0);
    let (batch, frame) = array_batch(expected, expected);
    let mut work = Unmetered;
    assert!(matches!(
        finish_array_batch(batch, frame, &mut work).unwrap(),
        PublicationOutcome::Pass(_)
    ));

    let corrupted = xyzm(1.0, 2.0, 3.0, 40.0);
    let (batch, frame) = array_batch(corrupted, expected);
    let mut work = Unmetered;
    match finish_array_batch(batch, frame, &mut work).unwrap() {
        PublicationOutcome::Reject(PublicationRejection::Batch(images)) => {
            assert_eq!(images, [ProducerImageId::new(0)]);
        },
        PublicationOutcome::Pass(finished) => {
            let (rows, _) = finished.into_array().expect("array output is admitted");
            let actual = match rows.logical_row(0) {
                Some(crate::geometry::storage::LogicalRow::Present { row, .. }) => {
                    row.point().expect("one point literal is present")
                },
                _ => panic!("the final writer retains its present point row"),
            };
            assert_eq!(
                actual, expected,
                "an omitted final-storage binder must not publish corrupted M"
            );
        },
        PublicationOutcome::Reject(PublicationRejection::ProducerDrawing(_)) => {
            panic!("array storage cannot return a Q candidate rejection")
        },
    }
}
