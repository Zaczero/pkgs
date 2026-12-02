//! Original-Z execution at final tile recipients before field-free publication.
//!
//! Locations belong to actual source samples in this held pass. Independent
//! field inverses retain their original uncertainty and do not reconstruct banks.

pub(super) use super::super::output::FieldSample;
use crate::crs::{GeodesicMetric, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::ordinates::{RequestRowInput, RootCatalog};
use crate::geometry::segments::ordering::{try_dedup_by, try_sort_by};
use crate::geometry::{CoordinateAxes, HasM, HasZ, SourceArcContext};

/// Consecutive occurrence or member/site scopes supplied by the final router.
///
/// The shared original resolver owns endpoint priority, record identity,
/// interpolation and weights. These samples supply only actual execution XY.
#[derive(Default)]
pub(super) struct TileFieldRecipients {
    rows: Vec<Vec<FieldSample>>,
}

impl TileFieldRecipients {
    /// Start one surviving final recipient, including a source-free guard site.
    pub(super) fn push(&mut self, samples: Vec<FieldSample>) {
        self.rows.push(samples);
    }

    /// Execute every eligible original Z on each of its actual source uses.
    ///
    /// Tile geometry publishes XY only. Resolver values are discarded, so all
    /// matching bank executions run before repeated original identities are
    /// reduced; no bank's returned Z is installed as an output field.
    pub(super) fn execute(
        mut self,
        sources: &impl RootCatalog,
        coordinates: &SpaceCoordinateRequest<'_>,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        for samples in &mut self.rows {
            try_sort_by(samples, compare_samples)?;
            try_dedup_by(samples, |later, earlier| {
                Ok(compare_samples(later, earlier)?.is_eq())
            })?;
        }
        let rows = self
            .rows
            .iter()
            .map(|samples| RequestRowInput {
                axes: CoordinateAxes::new(HasZ(true), HasM(false)),
                requests: samples
                    .iter()
                    .map(|sample| sample.request.clone())
                    .collect(),
            })
            .collect::<Vec<_>>();
        super::super::super::resolve_records(sources, &rows, &self.rows, coordinates, context)?;
        Ok(())
    }
}

/// Full request identity followed by the actual input of this held execution.
fn compare_samples(left: &FieldSample, right: &FieldSample) -> Result<std::cmp::Ordering> {
    let root = left.request.root().cmp(&right.request.root());
    if !root.is_eq() {
        return Ok(root);
    }
    let parameter = left
        .request
        .parameter()
        .try_cmp(right.request.parameter())?;
    let request =
        parameter.then_with(|| left.request.provenance().cmp(&right.request.provenance()));
    if !request.is_eq() {
        return Ok(request);
    }
    Ok(left
        .location
        .x
        .total_cmp(&right.location.x)
        .then_with(|| left.location.y.total_cmp(&right.location.y)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geographic::GeographicFrame;
    use crate::geometry::ordinates::{RootId, RootRequest, SourceParameterUncertainty};
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::regions::{RegionSource as _, SourceSiteSampler as _};
    use crate::geometry::{ExactRational, ExpansionBudget, OriginalSource, Point, TopologyDomain};
    use crate::work::Unmetered;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn point_fields_keep_original_inputs_when_pole_aliases_share_geometry() {
        let shape = crate::io::parse_wkt("MULTIPOINT Z((0 90 11),(90 90 23))").unwrap();
        let mut work = ExpansionBudget::for_input("to_space", "original construction");
        let source = OriginalSource::build_rows(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            &[shape],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Spherical(complex) = &source else {
            unreachable!("the declared source is spherical");
        };
        let layout = complex.selected_layout();
        assert_eq!(layout.points.len(), 1);
        let requests = complex
            .request_nodes(&layout.points, CoordinateAxes::XYZ)
            .unwrap();
        assert_eq!(requests[0].requests.len(), 2);
        let geometry = complex
            .site_sampler(layout.points[0])
            .sample_exact_xy()
            .unwrap()
            .map(|coordinate| coordinate.round().unwrap());
        let samples = [
            FieldSample::original_point(source.catalog(), 0).unwrap(),
            FieldSample::original_point(source.catalog(), 1).unwrap(),
        ];
        for (sample, expected) in samples.iter().zip([[0.0, 90.0], [90.0, 90.0]]) {
            assert_eq!(
                [sample.location.x.to_bits(), sample.location.y.to_bits()],
                expected.map(f64::to_bits),
            );
            assert!(requests[0].requests.contains(&sample.request));
        }
        assert!(
            samples.iter().any(|sample| {
                [sample.location.x.to_bits(), sample.location.y.to_bits()]
                    != geometry.map(f64::to_bits)
            }),
            "one common geometry spelling cannot supply both original inputs",
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS height conversion")]
    fn discarded_tile_fields_still_execute_each_eligible_original_height() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=longlat +datum=WGS84 +vunits=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=merc +datum=WGS84 +units=m +vunits=mm +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        for (wkt, overflow) in [
            ("LINESTRING Z(0 0 1,1 0 1)", false),
            ("LINESTRING Z(0 0 1e308,1 0 1e308)", true),
        ] {
            let shape = crate::io::parse_wkt(wkt).unwrap();
            let catalog = SourceCatalog::collect(
                TopologyDomain::Cartesian,
                std::iter::once(&shape),
                shape.axes(),
            )
            .unwrap();
            let result = operation.with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    // Finite physical input metres overflow only in target
                    // millimetres. This exercises execution before discard,
                    // rather than an unrepresentable source-height conversion.
                    assert_eq!(
                        coordinates.map_sample_z(Point::new_raw_xy(0.5, 0.0), 1.0)?,
                        1000.0
                    );
                    let mut recipients = TileFieldRecipients::default();
                    recipients.push(vec![FieldSample {
                        request: RootRequest::projected_with_work(
                            RootId::try_from(0_usize).unwrap(),
                            ExactRational::from_f64(0.5),
                            SourceParameterUncertainty::Unqualified,
                            &mut Unmetered,
                        )?,
                        location: Point::new_raw_xy(0.5, 0.0),
                    }]);
                    recipients.execute(&catalog, coordinates, &context)
                })
            });
            if overflow {
                let error =
                    result.expect_err("eligible original height must execute before discard");
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { .. })
                ));
            } else {
                result.unwrap();
            }
        }
    }
}
