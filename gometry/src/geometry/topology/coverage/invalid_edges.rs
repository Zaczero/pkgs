//! Original-edge diagnostics published along their actual native paths.
//!
//! Flags identify original occurrences. Their encoded contributor spans retain
//! canonical curve identities; row-local sparse walks never replay source XY.

use std::sync::Arc;

use super::super::exact::SourceEdgeId;
use super::super::q::QRecipient;
use super::GeographicCoverageAnalysis;
use crate::array::StreamingShapes;
use crate::error::Result;
use crate::geometry::embedding_completion::literals::{FlatLiteralLayout, LiteralAddress};
use crate::geometry::embedding_completion::storage::FrozenLiteralBuffers;
use crate::geometry::graph::{
    ArealLayout, CellTopology as _, SelectedLayout, forward_dart, selected_lines,
};
use crate::geometry::publication::ProducerDrawingReceipt;
use crate::geometry::storage::{StorageLayout, ValidityMask};
use crate::geometry::{CoordinateAxes, GeometryErrorKind, GeometryKind, Shape};
use crate::work::Work;

impl GeographicCoverageAnalysis {
    /// Recipient of a flagged edge in this analysis's active Chart inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "coverage flags have one slot per active source edge in this same inventory"
    )]
    fn invalid_edge_recipient(&self, edge: SourceEdgeId) -> Option<usize> {
        self.invalid_source_edge_flags[edge.0 as usize]
            .then(|| self.topology.sources.active_edge(edge).row.0 as usize)
    }
}

pub(super) fn project_shapes(
    analysis: &GeographicCoverageAnalysis,
    work: &mut impl Work,
) -> Result<Vec<Shape>> {
    let drawing = analysis.diagnostic_drawing(work)?;
    let mut rows = vec![Vec::new(); analysis.topology.sources.row_count];
    let mut recipients = Vec::new();
    for span in 0..drawing.span_count() {
        recipients.clear();
        let dart = forward_dart(span);
        for binding in drawing.span_bindings(&analysis.topology, dart) {
            work.charge_into_error(1)?;
            if let Some(row) = analysis.invalid_edge_recipient(binding.owner().source_edge) {
                recipients.push(row);
            }
        }
        recipients.sort_unstable();
        recipients.dedup();
        for &row in &recipients {
            #[expect(
                clippy::indexing_slicing,
                reason = "source edge recipients are rows from this same inventory's row count"
            )]
            rows[row].push(span);
        }
    }
    let recipients = rows
        .iter()
        .enumerate()
        .map(|(row, spans)| QRecipient {
            layout: SelectedLayout {
                areal: ArealLayout::Empty,
                lines: selected_lines(drawing, spans),
                points: Vec::new(),
            },
            axes: CoordinateAxes::XY,
            strict: false,
            source_row: Some(row),
        })
        .collect();
    let mut shapes = drawing.emit_recipients::<crate::crs::GeodesicMetric>(
        &analysis.topology,
        recipients,
        None,
        work,
    )?;
    for shape in &mut shapes {
        if shape.is_empty() {
            *shape = Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY);
        }
    }
    Ok(shapes)
}

pub(super) fn producer_drawing_receipt(
    analysis: &GeographicCoverageAnalysis,
    missing: Option<ValidityMask>,
    work: &mut impl Work,
) -> Result<ProducerDrawingReceipt> {
    let shapes = project_shapes(analysis, work)?;
    if missing
        .as_ref()
        .is_some_and(|mask| mask.present_count() != shapes.len())
    {
        return Err(GeometryErrorKind::Invalid(
            "coverage invalid-edge validity does not match present source rows".into(),
        )
        .into());
    }
    let logical_count = missing.as_ref().map_or(shapes.len(), ValidityMask::len);
    let mut row_map = FlatLiteralLayout::with_capacity(logical_count);
    let mut literals = Vec::new();
    let mut writer = StreamingShapes::with_capacity(0, shapes.len());
    let mut shapes = shapes.into_iter();
    for logical_row in 0..logical_count {
        work.charge_into_error(1)?;
        if missing
            .as_ref()
            .is_some_and(|mask| mask.is_missing(logical_row))
        {
            row_map.rows.push(None);
            continue;
        }
        let shape = shapes.next().expect("admitted present source rows");
        ProducerDrawingReceipt::capture_shape(
            &mut row_map,
            &mut literals,
            &shape,
            LiteralAddress {
                operation: 0,
                logical_row,
                group_row: None,
                value_row: None,
                output: 0,
            },
        )?;
        writer.try_push(shape)?;
    }
    let (storage, ..) = writer.finish_parts()?;
    let buffers = FrozenLiteralBuffers::flat_rows(
        Arc::new(storage),
        missing,
        StorageLayout::PresentOnly,
        row_map,
        work,
    )?;
    Ok(ProducerDrawingReceipt::new(buffers, literals))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::super::GeographicCoverageAnalysis;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordSeq, Polygon, Ring, Shape};
    use crate::work::Unmetered;

    fn analyze(rows: &[Shape], gap_width: f64) -> GeographicCoverageAnalysis {
        let metric = (gap_width > 0.0).then(|| {
            crate::crs::ResolvedMetric::from_model(
                &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
            )
            .unwrap()
        });
        let measurement = || {
            Ok(metric
                .as_ref()
                .expect("positive proximity selected a metric"))
        };
        let width = metric.as_ref().map(|metric| {
            let crate::crs::ResolvedMetric::Geodesic(metric) = metric else {
                unreachable!()
            };
            gap_width.to_radians() * metric.geodesic.a
        });
        crate::geometry::coverage_invalid_edges_geographic_analysis(
            rows,
            GeographicFrame::crs84(),
            width.map(|width| {
                (
                    width,
                    &measurement as &crate::geometry::CoverageMetricAccess<'_>,
                )
            }),
            "coverage_invalid_edges",
        )
        .expect("coverage analysis")
        .0
    }

    fn selected_source_edges(analysis: &GeographicCoverageAnalysis) -> BTreeSet<(usize, [u64; 4])> {
        analysis
            .topology
            .sources
            .edges
            .iter()
            .zip(&analysis.invalid_source_edge_flags)
            .filter(|&(_, invalid)| *invalid)
            .map(|(edge, _)| {
                let [a, b] = analysis.topology.sources.source_edge_points(edge.id);
                (edge.row.0 as usize, [
                    a.x.to_bits(),
                    a.y.to_bits(),
                    b.x.to_bits(),
                    b.y.to_bits(),
                ])
            })
            .collect()
    }

    fn edge(row: usize, a: [f64; 2], b: [f64; 2]) -> (usize, [u64; 4]) {
        (row, [
            a[0].to_bits(),
            a[1].to_bits(),
            b[0].to_bits(),
            b[1].to_bits(),
        ])
    }

    #[test]
    fn seam_t_join_retains_original_edge_recipients() {
        let rows = [
            crate::io::parse_wkt("POLYGON ((180 0, -170 0, -170 10, 180 10, 180 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((170 0, 180 0, 180 5, 170 5, 170 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((170 5, 180 5, 180 10, 170 10, 170 5))").unwrap(),
        ];
        assert_eq!(
            selected_source_edges(&analyze(&rows, 0.0)),
            BTreeSet::from([
                edge(0, [180.0, 10.0], [180.0, 0.0]),
                edge(1, [180.0, 0.0], [180.0, 5.0]),
                edge(1, [180.0, 5.0], [170.0, 5.0]),
                edge(2, [170.0, 5.0], [180.0, 5.0]),
                edge(2, [180.0, 5.0], [180.0, 10.0]),
            ])
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS metric construction")]
    fn seam_gap_marks_both_original_boundary_edges() {
        let rows = [
            crate::io::parse_wkt("POLYGON ((170 0, 179.995 0, 179.995 1, 170 1, 170 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((-180 0, -170 0, -170 1, -180 1, -180 0))").unwrap(),
        ];
        let selected = selected_source_edges(&analyze(&rows, 0.01));
        assert!(selected.contains(&edge(0, [179.995, 0.0], [179.995, 1.0])));
        assert!(selected.contains(&edge(1, [-180.0, 1.0], [-180.0, 0.0])));
        assert!(!selected.contains(&edge(0, [170.0, 0.0], [170.0, 1.0])));
        assert!(!selected.contains(&edge(1, [-170.0, 0.0], [-170.0, 1.0])));
    }

    #[test]
    fn seam_aliases_keep_original_row_occurrences() {
        let rows = [
            crate::io::parse_wkt("POLYGON ((170 0, 180 0, 180 10, 170 10, 170 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((170 0, -180 0, -180 10, 170 10, 170 0))").unwrap(),
        ];
        let analysis = analyze(&rows, 0.0);
        assert!(
            analysis
                .invalid_source_edge_flags
                .iter()
                .all(|&invalid| invalid)
        );
        let shapes = analysis.invalid_source_shapes(&mut Unmetered).unwrap();
        assert_eq!(shapes.len(), 2);
        assert!(shapes.iter().all(|shape| !shape.is_empty()));
    }

    #[test]
    fn invalid_edge_rows_preserve_present_source_ordinals() {
        let rows = [
            crate::io::parse_wkt("POLYGON ((10 0, 11 0, 11 1, 10 1, 10 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((1 0.5, 3 0.5, 3 1.5, 1 1.5, 1 0.5))").unwrap(),
        ];
        let shapes = analyze(&rows, 0.0)
            .invalid_source_shapes(&mut Unmetered)
            .unwrap();
        assert!(shapes[0].is_empty());
        assert!(!shapes[1].is_empty());
        assert!(!shapes[2].is_empty());
    }

    #[test]
    fn invalid_edges_follow_native_routed_sites_instead_of_original_chords() {
        let m = 4_503_599_627_370_496.0;
        let unit = crate::geographic::AngularFactor::try_new(
            "large native angular unit",
            std::f64::consts::PI / (180.0 * m),
        )
        .unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let polygon = |xy: &[(f64, f64)]| {
            Shape::Polygon(Polygon::new(
                Ring::try_from_closed(
                    CoordSeq::try_from_points(
                        &xy.iter()
                            .map(|&(x, y)| crate::geometry::Point::new_raw_xy(x, y))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                )
                .unwrap(),
                Vec::new(),
            ))
        };
        let rows = [
            polygon(&[(m, 0.0), (m + 1.0, 3.0), (m + 1.0, 4.0), (m, 0.0)]),
            polygon(&[
                (m - 1.0, 0.0),
                (m + 1.0, 0.0),
                (m + 1.0, 1.0),
                (m - 1.0, 1.0),
                (m - 1.0, 0.0),
            ]),
        ];
        let analysis =
            super::super::analyze_geographic_coverage(&rows, frame, "coverage_invalid_edges")
                .unwrap();
        let shapes = analysis.invalid_source_shapes(&mut Unmetered).unwrap();
        assert!(
            shapes[0]
                .points_vec()
                .unwrap()
                .iter()
                .any(|&point| crate::geometry::same_point(point, crate::geometry::XY::new(m, 1.0)))
        );
    }
}
