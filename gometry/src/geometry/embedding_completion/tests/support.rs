use std::sync::Arc;

use super::binding::bind_final_literals;
use super::contacts::{first_unrepresented_edge_contact, point_edge_contacts};
use super::literals::{
    LiteralAddress, LiteralPoint, LiteralPolygon, LiteralRowLayout, LiteralSequence,
    ShapeLiteralLayout, ShapeStructure,
};
use super::points::ExactPoints;
use super::storage::{FrozenLiteralBuffers, LiteralCheck, LiteralReceiver};
use crate::error::{ErrorKind, Result};
use crate::geometry::embedding_search::account::{EvaluationBudget, EvaluationOnly};
use crate::geometry::segment_index::sweep::{
    CrossPairProbeProgress, cross_pair_probe_progress, reset_cross_pair_probe_progress,
};
use crate::geometry::storage::areal::PolygonRegions;
use crate::geometry::storage::{
    GeometryArrayStorage, PackedStorage, RowSelection, StorageLayout, ValidityMask,
};
use crate::geometry::tessellation::exact::{ExactDyadic, ExactRational};
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{
    CoordSeq, CoordinateAxes, GeometryErrorKind, MOrdinate, Point, Shape, XY, ZOrdinate,
};
use crate::work::{Unmetered, Work};

#[derive(Clone, Copy)]
struct SweepCharge {
    spent_before: u128,
    ticks: u128,
    progress: CrossPairProbeProgress,
    contact_progress: super::contacts::ContactCheckProgress,
}

struct SweepRecordingWork<'a> {
    budget: &'a mut EvaluationBudget,
    spent: u128,
    charges: Vec<SweepCharge>,
    refused: Option<SweepCharge>,
}

impl<'a> SweepRecordingWork<'a> {
    fn new(budget: &'a mut EvaluationBudget) -> Self {
        Self {
            budget,
            spent: 0,
            charges: Vec::new(),
            refused: None,
        }
    }

    fn record(&mut self, ticks: u128, result: &Result<()>) {
        let event = SweepCharge {
            spent_before: self.spent,
            ticks,
            progress: cross_pair_probe_progress(),
            contact_progress: super::contacts::contact_check_progress(),
        };
        if result.is_ok() {
            self.charges.push(event);
            self.spent = self.spent.wrapping_add(ticks);
        } else {
            self.refused = Some(event);
        }
    }
}

impl Work for SweepRecordingWork<'_> {
    type Error = crate::error::Error;

    fn charge(&mut self, ticks: u64) -> Result<()> {
        let result = <EvaluationBudget as Work>::charge(self.budget, ticks);
        self.record(u128::from(ticks), &result);
        result
    }

    fn charge_product(&mut self, count: usize, ticks_per_item: usize) -> Result<()> {
        let ticks = (count as u128).wrapping_mul(ticks_per_item as u128);
        let result = <EvaluationBudget as Work>::charge_product(self.budget, count, ticks_per_item);
        self.record(ticks, &result);
        result
    }
}

fn budget_refusing_before(operation: &'static str, event: &SweepCharge) -> EvaluationBudget {
    let remaining = event
        .spent_before
        .checked_add(event.ticks)
        .and_then(|ticks| ticks.checked_sub(1))
        .expect("the target sweep charge is positive and fits the budget");
    EvaluationBudget::with_remaining_ticks_for_test(operation, 1, remaining)
        .expect("calibrated sweep budget is representable")
}

fn assert_sweep_limit(error: &crate::error::Error, operation: &'static str) {
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::ExactEmbeddingSearchLimit {
            operation: actual,
            ..
        }) if *actual == operation
    ));
}

fn isolated_contact_result<W: Work>(work: &mut W) -> Result<bool> {
    let points = points(&[
        (0.0, 0.0),
        (10.0, 10.0),
        (100.0, 100.0),
        (101.0, 100.0),
        (200.0, 200.0),
        (201.0, 200.0),
    ]);
    Ok(point_edge_contacts(&points.exact, &[0, 1], &[[2, 3], [4, 5]], work)?.is_empty())
}

fn edge_contact_result<W: Work>(
    coordinates: &[(f64, f64)],
    edges: &[[u32; 2]],
    work: &mut W,
) -> Result<bool> {
    Ok(first_unrepresented_edge_contact(&points(coordinates).exact, edges, work)?.is_none())
}

fn points(values: &[(f64, f64)]) -> ExactPoints {
    let mut work = Unmetered;
    ExactPoints::from_exact(
        values
            .iter()
            .map(|&(x, y)| {
                ExactChartPoint::from_rationals(
                    ExactRational::from_f64(x),
                    ExactRational::from_f64(y),
                )
            })
            .collect(),
        &mut work,
    )
    .unwrap()
}

fn exact_points(values: &[(ExactRational, ExactRational)]) -> ExactPoints {
    let mut work = Unmetered;
    ExactPoints::from_exact(
        values
            .iter()
            .map(|(x, y)| ExactChartPoint::from_rationals(x.clone(), y.clone()))
            .collect(),
        &mut work,
    )
    .unwrap()
}

fn near_one_exact_chart_point() -> ExactChartPoint {
    use crate::geometry::numerics::product::exact_power_of_two;
    let x = ExactDyadic::from_f64(1.0)
        .try_add_with_work(
            ExactDyadic::from_f64(exact_power_of_two(-256)),
            &mut Unmetered,
        )
        .expect("the test rational is representable");
    ExactChartPoint::from_rationals(ExactRational::from_dyadic(x), ExactRational::from_f64(0.0))
}

struct ImageRows(Vec<ExactChartPoint>);

impl ImageRows {
    fn matches_point(&self, image: u32, record: Point) -> Result<bool> {
        let expected = self.0.get(image as usize).ok_or_else(|| {
            crate::geometry::GeometryErrorKind::Invalid(
                "test literal image is outside its receipt".into(),
            )
        })?;
        Ok(*expected
            == ExactChartPoint::from_rationals(
                ExactRational::from_f64(record.x),
                ExactRational::from_f64(record.y),
            ))
    }
}

struct FullRecordReceiver {
    images: ImageRows,
    expected: Vec<(LiteralAddress, Point)>,
}

impl LiteralReceiver<u32> for FullRecordReceiver {
    fn accepts_point<W: crate::work::Work>(
        &mut self,
        address: LiteralAddress,
        image: u32,
        record: Point,
        expected_axes: CoordinateAxes,
        stored_axes: CoordinateAxes,
        _work: &mut W,
    ) -> Result<bool> {
        let Some((expected_address, expected_record)) = self.expected.get(image as usize) else {
            return Ok(false);
        };
        if address != *expected_address
            || record != *expected_record
            || expected_axes != stored_axes
        {
            return Ok(false);
        }
        self.images.matches_point(image, record)
    }
}

fn xyzm_point(x: f64, y: f64, z: f64, m: f64) -> Point {
    Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)))
}

fn point_literal_row(
    image: u32,
    operation: u32,
    logical_row: usize,
    group_row: Option<usize>,
    value_row: Option<usize>,
) -> LiteralRowLayout<u32> {
    LiteralRowLayout {
        operation,
        logical_row,
        group_row,
        value_row,
        layout: ShapeLiteralLayout {
            structure: Some(ShapeStructure::primitive(
                crate::geometry::GeometryKind::Point,
                CoordinateAxes::XYZM,
                false,
            )),
            points: vec![LiteralPoint {
                output: 0,
                axes: CoordinateAxes::XYZM,
                image,
            }],
            lines: Vec::new(),
            polygons: Vec::new(),
        },
    }
}

fn point_rows(points: &[Point]) -> Arc<GeometryArrayStorage> {
    Arc::new(GeometryArrayStorage::Packed(PackedStorage::Points {
        coords: Arc::new(CoordSeq::try_from_points(points).expect("pack XYZM points")),
        row_map: RowSelection::Identity,
    }))
}

fn line_rows(points: &[Point]) -> Arc<GeometryArrayStorage> {
    Arc::new(GeometryArrayStorage::Packed(PackedStorage::Lines {
        coords: Arc::new(CoordSeq::try_from_points(points).expect("pack XYZM line")),
        offsets: crate::geometry::CsrOffsetColumn::try_new(vec![0, points.len()], points.len())
            .expect("valid line offsets"),
        row_map: RowSelection::Identity,
    }))
}

fn polygon_rows(points: &[Point]) -> Arc<GeometryArrayStorage> {
    Arc::new(GeometryArrayStorage::Packed(PackedStorage::Polygons {
        coords: Arc::new(CoordSeq::try_from_points(points).expect("pack XYZM ring")),
        ring_offsets: crate::geometry::CsrOffsetColumn::<crate::geometry::RingLevel>::try_new(
            vec![0, points.len()],
            points.len(),
        )
        .expect("valid ring offsets"),
        polygon_offsets:
            crate::geometry::CsrOffsetColumn::<crate::geometry::PolygonLevel>::try_new(
                vec![0, 1],
                1,
            )
            .expect("valid polygon offsets"),
        regions: PolygonRegions::Planar,
        row_map: RowSelection::Identity,
    }))
}
