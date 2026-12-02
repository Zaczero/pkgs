//! Source geometry continuation on the existing request-borrowed tile image.
//!
//! Chosen original geometry is reprojected through the current source view before
//! insertion; mixed-incidence feedback names current sampler intervals. The same
//! mapper rebuilds walks and publication. An unresolved image remains a source
//! or construction obligation rather than acquiring joint grid authority.

use super::TileSourceImage;
use crate::error::Result;
use crate::geometry::OriginalSource;
use crate::geometry::embedding_completion::mapped::ChordFraction;
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, OriginalGeometryProjection, SourceCutAdmission,
};
use crate::geometry::space_conversion::regions::{
    RefinementGoal, RefinementInterval, RefinementProgress, RegionAccounts, RegionSource,
    RequiredAdmission,
};
use crate::geometry::topology::MappedSampleRequest;

impl<C: RegionSource, Accounts: RegionAccounts> TileSourceImage<'_, '_, '_, '_, '_, C, Accounts> {
    /// Check this stage's part of one complete joint coordinate nomination.
    ///
    /// The nominated table retains its downward tile frame; the construction
    /// owner converts it for admission and binds the returned rooting. Original
    /// observations and field locations stay unchanged; source feedback retires
    /// the enclosing joint candidate and refreshes this stage's current walks.
    pub(in crate::geometry::space_conversion::regions) fn check_construction(
        &mut self,
        coordinates: std::collections::BTreeMap<usize, [crate::geometry::ExactRational; 2]>,
    ) -> Result<super::super::construction::ConstructionCheck> {
        let check = super::super::construction::check_tile(
            &mut self.mapped,
            self.reference,
            self.admission,
            coordinates,
        )?;
        let changed = matches!(
            &check,
            super::super::construction::ConstructionCheck::SourceFeedback(progress)
                if progress.geometry_changed()
        );
        if changed
            || matches!(
                &check,
                super::super::construction::ConstructionCheck::NeedsSource
            )
        {
            let walks = self
                .mapped
                .output_walks(self.layout, self.reference.reverse_native())?;
            self.mapped.materialize_guards(self.reference);
            self.state = if self.mapped.has_pending_original_geometry() {
                RequiredAdmission::NeedsSource(super::super::RegionProposal { walks })
            } else {
                RequiredAdmission::NeedsConstruction(super::super::RegionProposal { walks })
            };
        }
        Ok(check)
    }

    /// Refine named current intervals without replacing this source preparation.
    ///
    /// Every interval belongs to this image's current proof chords. Its hint is
    /// a target-chord fraction; the mapper chooses the actual sampler station.
    /// This admits only this source image, not the enclosing mixed drawing.
    pub(in crate::geometry::space_conversion::regions) fn refine_source_intervals(
        &mut self,
        feedback: Vec<(RefinementInterval, ChordFraction)>,
    ) -> Result<SourceCutAdmission> {
        let before = self.mapped.image.points().len();
        let progress = if feedback.is_empty() {
            RefinementProgress::default()
        } else {
            let mut intervals = Vec::with_capacity(feedback.len());
            let mut requests = Vec::with_capacity(feedback.len());
            for (edge, (interval, near)) in feedback.into_iter().enumerate() {
                intervals.push(interval);
                requests.push(MappedSampleRequest::Curve { edge, near });
            }
            self.mapped
                .refine(requests, &intervals, RefinementGoal::Topology)?
        };
        self.readmit_source_change(before, progress)
    }

    /// Insert the actual station issued by this image's current grid-input law.
    ///
    /// The carrier scopes the nomination, not the observations: all genuine
    /// per-use geometry and fields remain required by this same mapper.
    pub(in crate::geometry::space_conversion::regions) fn insert_source_station(
        &mut self,
        span: usize,
        sampling: super::super::SpanSampling,
        carrier: Option<super::super::sampling::GeometryCarrierKey>,
        parameter: &super::super::source_location::SourceSampleParameter,
    ) -> Result<SourceCutAdmission> {
        let before = self.mapped.image.points().len();
        let progress = self
            .mapped
            .insert_source_station(span, sampling, carrier, parameter)?;
        self.readmit_source_change(before, progress)
    }

    /// Preserve unchanged admission, or resolve a real image/intent transition.
    fn readmit_source_change(
        &mut self,
        ports_before: usize,
        progress: RefinementProgress,
    ) -> Result<SourceCutAdmission> {
        let pending = self.mapped.has_pending_original_geometry();
        if !progress.geometry_changed()
            && (pending || !matches!(self.state, RequiredAdmission::NeedsSource(_)))
        {
            if pending && !matches!(self.state, RequiredAdmission::NeedsSource(_)) {
                // Intent can become pending without changing any coordinate.
                // Retire the base credit, retaining the exact existing walks.
                let walks = match &mut self.state {
                    RequiredAdmission::Admitted(base) => &mut base.walks,
                    RequiredAdmission::NeedsConstruction(proposal) => &mut proposal.walks,
                    RequiredAdmission::NeedsSource(_) => unreachable!("matched above"),
                };
                let walks = super::super::RegionWalks {
                    rings: std::mem::take(&mut walks.rings),
                    lines: std::mem::take(&mut walks.lines),
                    points: std::mem::take(&mut walks.points),
                };
                self.state = RequiredAdmission::NeedsSource(super::super::RegionProposal { walks });
            }
            return Ok(self.source_cut_admission(progress));
        }
        let walks = self
            .mapped
            .output_walks(self.layout, self.reference.reverse_native())?;
        self.mapped.materialize_guards(self.reference);
        let base = self.mapped.readmit(
            self.layout,
            self.reference,
            self.admission,
            RefinementGoal::Topology,
            walks,
        )?;
        let result = match base {
            RequiredAdmission::Admitted(base) if progress.geometry_changed() => self
                .mapped
                .refine_position(self.layout, self.reference, self.admission, base)?,
            pending @ (RequiredAdmission::Admitted(_)
            | RequiredAdmission::NeedsSource(_)
            | RequiredAdmission::NeedsConstruction(_)) => pending,
        };
        self.state = super::staging::image_state(result);
        Ok(self
            .source_cut_admission(progress)
            .with_geometry_ports(self.mapped.image.points().len().wrapping_sub(ports_before)))
    }

    /// Report this unchanged image's actual source/construction phase.
    const fn source_cut_admission(&self, progress: RefinementProgress) -> SourceCutAdmission {
        match &self.state {
            RequiredAdmission::Admitted(_) => SourceCutAdmission::Admitted(progress),
            RequiredAdmission::NeedsSource(_) => SourceCutAdmission::NeedsProjection(progress),
            RequiredAdmission::NeedsConstruction(_) => {
                SourceCutAdmission::NeedsConstruction(progress)
            },
        }
    }
}

impl<C: OriginalGeometryProjection, Accounts: RegionAccounts>
    TileSourceImage<'_, '_, '_, '_, '_, C, Accounts>
{
    /// Insert chosen originals and rebuild this SAME image before common routing.
    ///
    /// Source-location intent is geometric and creates no field certificate.
    /// A failed image admission preserves the current proposal for the enclosing
    /// joint controller; it is neither unsupported input nor a grid-ready base.
    pub(in crate::geometry::space_conversion::regions) fn insert_original_geometry(
        &mut self,
        original: &OriginalSource,
        addresses: &[OriginalGeometryLocation],
    ) -> Result<SourceCutAdmission> {
        let before = self.mapped.image.points().len();
        let progress = self.mapped.insert_original_geometry(original, addresses)?;
        self.readmit_source_change(before, progress)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{GeodesicMetric, SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::regions::field_interest::FieldDemand;
    use crate::geometry::space_conversion::regions::sampling::try_for_each_geometry_use;
    use crate::geometry::space_conversion::{ConversionPrecision, RequestedImage};
    use crate::geometry::{Bounds, ExactRational, ExpansionBudget, SourceArcContext, TileGrid};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn bounded_multistage_tile_preparation_retires_the_invalid_original_site() {
        let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let shape = crate::io::parse_wkt("MULTIPOINT((3.141592653589793 0),(0 0))").unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::for_input("to_space", "original source"),
        )
        .unwrap();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-0.5, -0.5, 0.5, 0.5], 128).unwrap(),
        ));
        let requested =
            RequestedImage::Bounded(vec![Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)].into_boxed_slice());
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let mut budget = ExpansionBudget::new("MVT", "generated records");
        budget.add(7).unwrap();
        operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let outside = coordinates.observe_source_execution(
                        crate::geometry::Point::new_raw_xy(std::f64::consts::PI, 0.0),
                    )?;
                    outside.outcome().unwrap_err();
                    assert!(
                        outside
                            .phases(crate::crs::NativePhaseKind::KernelOutput)
                            .iter()
                            .any(|phase| phase.mapping.method() == Some("merc")
                                && phase.mapping.direction() < 0),
                        "the held operation retains its actual successful inverse-Mercator phase"
                    );
                    let selected = super::super::super::select_region_source(
                        shape.axes(),
                        original.clone(),
                        coordinates,
                        FieldDemand::NodeAttributes,
                        &context,
                        &precision,
                        &requested,
                        &mut budget,
                    )?;
                    let stage =
                        selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
                    assert!(
                        matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                        "the restricted native tile source must admit"
                    );
                    let super::super::super::PreparedTileRegion::Planar(plan) = &stage else {
                        panic!("the literal Cartesian source retains its native owner");
                    };
                    assert!(matches!(
                        &plan.assignment.complex,
                        super::super::super::SourceView::Banked(_)
                    ));
                    assert!(std::ptr::eq(
                        plan.assignment.complex.source_catalog(),
                        original.catalog()
                    ));
                    assert_eq!(plan.assignment.layout.points.len(), 1);
                    assert!(!stage.coordinate_positions().is_empty());
                    assert!(budget.used() >= 7);
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS preparation")]
    fn a_tile_candidate_rechecks_the_original_face_signature_without_changing_observations() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let mut construction = ExpansionBudget::for_input("source signature", "original");
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[crate::io::parse_wkt("POLYGON((0 0,2 0,0 1,0 0))").unwrap()],
            &mut construction,
        )
        .unwrap();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, 0.0, 2.0, 2.0], 128).unwrap(),
        ));
        let requested = RequestedImage::Whole;
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let mut budget = ExpansionBudget::new("source signature", "records");
        operation.with_request(|coordinates| coordinates.with_stable_selection(|| {
            let selected = super::super::super::select_region_source(
                crate::geometry::CoordinateAxes::XY,
                original.clone(), coordinates, FieldDemand::GridEligibility,
                &context, &precision, &requested, &mut budget,
            )?;
            let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
            assert!(matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                "the original Cartesian source must admit");
            let observed = stage.coordinate_positions().to_vec();
            let reflected = observed.iter().enumerate().map(|(port, point)| {
                let [x, y] = point.tile_coordinates().clone();
                Ok((port, [ExactRational::zero().try_subtract(&x)?, y]))
            }).collect::<Result<std::collections::BTreeMap<_, _>>>()?;
            let (stage, check) = stage.check_construction(&context, &mut budget, reflected)?;
            assert!(matches!(check, super::super::super::construction::ConstructionCheck::SourceFeedback(_)),
                "a reversed degree-two face cannot be admitted from collision/fan checks alone");
            for (actual, before) in stage.coordinate_positions().iter().zip(&observed) {
                assert_eq!(actual.tile_coordinates(), before.tile_coordinates(),
                    "candidate coordinates never overwrite coordinate execution observations");
            }
            Ok(())
        })).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS preparation")]
    fn named_tile_interval_feedback_retains_observations_and_cumulative_accounts() {
        let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let shape = crate::io::parse_wkt("LINESTRING ZM(-1 10 11 101,1 50 31 301)").unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::for_input("to_space", "original source"),
        )
        .unwrap();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-120_000.0, 1_000_000.0, 120_000.0, 7_000_000.0], 128).unwrap(),
        ));
        let requested = RequestedImage::Whole;
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let mut budget = ExpansionBudget::new("MVT", "generated records");
        budget.add(7).unwrap();
        operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_region_source(
                        shape.axes(),
                        original.clone(),
                        coordinates,
                        FieldDemand::GridEligibility,
                        &context,
                        &precision,
                        &requested,
                        &mut budget,
                    )?;
                    let stage =
                        selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
                    assert!(
                        matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                        "the ordinary Mercator line must admit"
                    );
                    let observed = stage
                        .coordinate_positions()
                        .iter()
                        .map(|position| position.tile_coordinates().clone())
                        .collect::<Vec<_>>();
                    let before = budget.used();
                    let (stage, empty_feedback) =
                        stage.refine_source_intervals(&context, &mut budget, Vec::new())?;
                    assert!(matches!(empty_feedback, SourceCutAdmission::Admitted(progress)
                        if !progress.advanced()));
                    let (stage, empty_originals) =
                        stage.insert_original_geometry(&context, &mut budget, &original, &[])?;
                    assert!(matches!(empty_originals, SourceCutAdmission::Admitted(progress)
                        if !progress.advanced()));
                    assert_eq!(stage.coordinate_positions().len(), observed.len());
                    assert_eq!(budget.used(), before,
                        "a true no-op preserves the admitted nonlinear image without replaying optional positioning");
                    let interval = stage
                        .coordinate_intervals()
                        .into_iter()
                        .next()
                        .expect("the curved target image has a current source interval");
                    let (stage, admission) = stage.refine_source_intervals(
                        &context,
                        &mut budget,
                        vec![(interval, ChordFraction {
                            parameter: ExactRational::from_f64(0.25),
                        })],
                    )?;
                    assert!(
                        matches!(admission, SourceCutAdmission::Admitted(progress)
                            if progress.advanced() && progress.geometry_changed()),
                        "named topology feedback must retain actual new source samples"
                    );
                    assert!(stage.coordinate_positions().len() > observed.len());
                    for (actual, previous) in stage.coordinate_positions().iter().zip(&observed) {
                        assert_eq!(
                            actual.tile_coordinates(),
                            previous,
                            "refinement retains the actual old coordinate observations"
                        );
                    }
                    assert!(
                        budget.used() > before && before >= 7,
                        "new source samples spend the same cumulative original-row allowance"
                    );
                    assert!(
                        !stage.original_samples(&original)?.locations.is_empty(),
                        "the refined image retains its immutable original correspondence"
                    );
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native held affine preparation")]
    fn issued_current_stations_readmit_the_same_tile_image_and_independent_fields() {
        use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
        use crate::geometry::space_conversion::regions::source_location::SourceSampleParameter;
        use crate::geometry::space_conversion::regions::{PreparedTileRegion, source_placement};

        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=1 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=1 +to_meter=2 +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let shape = crate::io::parse_wkt(
            "MULTILINESTRING ZM((0 0 11 101,3 1 23 205),(0 0 41 401,3 1 53 505))",
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::for_input("current station", "original"),
        )
        .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, 0.0, 2.0, 1.0], 128).unwrap(),
        ));
        let requested = RequestedImage::Whole;
        let mut budget = ExpansionBudget::new("current station", "publication");
        budget.add(7).unwrap();
        operation.with_request(|coordinates| coordinates.with_stable_selection(|| {
            assert!(!coordinates.is_coordinate_identity());
            let selected = super::super::super::select_region_source(
                shape.axes(), original.clone(), coordinates, FieldDemand::GridEligibility,
                &context, &precision, &requested, &mut budget,
            )?;
            let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
            assert!(matches!(stage.image_admission(), RequiredAdmission::Admitted(_)));
            let before = budget.used();
            let observed = stage.coordinate_positions().iter()
                .map(|point| point.tile_coordinates().clone()).collect::<Vec<_>>();
            let interval = stage.coordinate_intervals().into_iter().next().unwrap();
            let (sampling, carrier, station, input) = {
                let PreparedTileRegion::Planar(plan) = &stage else { unreachable!() };
                let source = &plan.assignment.complex;
                let sampling = plan.assignment.image.span(interval.span).unwrap().sampling;
                let source_placement::SourceInterior::Station(station) = source_placement::station(
                    source, (interval.span as u32).wrapping_mul(2), sampling,
                    interval.samples.each_ref().map(|sample| &sample.parameter),
                    &ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?,
                )? else { panic!("the actual exact source can issue a third station") };
                assert!(matches!(station, SourceSampleParameter::Parameter(_)));
                let (carrier, input) = {
                    let sampler = source.parameter_sampler(interval.span, sampling, &station);
                    let mut carriers = Vec::new();
                    try_for_each_geometry_use(&sampler, |input| {
                        carriers.push(input.geometry_use_identity().carrier_key());
                        Ok(())
                    })?;
                    assert_eq!(carriers.len(), 1, "the native input is one genuine geometry owner");
                    (carriers[0], sampler.sample_exact_xy()?)
                };
                (sampling, carrier, station, input)
            };
            let (stage, admission) = stage.insert_source_station(
                &context, &mut budget, interval.span, sampling, carrier, &station,
            )?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if progress.geometry_changed()));
            assert!(budget.used() > before, "real output spends the same recipient accounts");
            for (actual, before) in stage.coordinate_positions().iter().zip(&observed) {
                assert_eq!(actual.tile_coordinates(), before);
            }
            let PreparedTileRegion::Planar(plan) = &stage else { unreachable!() };
            let image = plan.assignment.image.span(interval.span).unwrap();
            let port = image.samples.iter().find(|sample| sample.parameter == station).unwrap().port;
            let expected = [
                input[0].try_product(&ExactRational::from_f64(32.0))?,
                ExactRational::from_f64(128.0).try_subtract(
                    &input[1].try_product(&ExactRational::from_f64(64.0))?,
                )?,
            ];
            assert_eq!(stage.coordinate_positions()[port].tile_coordinates(), &expected,
                "the issued source station executes the held unit conversion and downward tile map");
            let row = plan.assignment.image.port_request_row(port);
            assert_eq!(row.axes, shape.axes());
            for root in [RootId::try_from(0_usize)?, RootId::try_from(1_usize)?] {
                assert!(row.requests.iter().any(|request| request.root() == root),
                    "coincident geometry keeps each original line's independent Z/M request");
            }
            assert!(plan.assignment.image.original_intents.port_addresses(port).next().is_none());
            let used = budget.used();
            let count = stage.coordinate_positions().len();
            let (stage, admission) = stage.insert_source_station(
                &context, &mut budget, interval.span, sampling, carrier, &station,
            )?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if !progress.advanced()));
            assert_eq!(stage.coordinate_positions().len(), count);
            assert_eq!(budget.used(), used, "an unchanged repeat has no new publication cost");
            Ok(())
        })).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native held affine preparation")]
    fn chosen_root_cuts_retain_exact_fraction_and_geometry_after_source_restriction() {
        let source_space = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=1 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=1 +to_meter=2 +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source_space, target, TransformOptions::default())
                .unwrap();
        let shape =
            crate::io::parse_wkt("POLYGON ZM((0 0 11 7,3 1 17 9,3 3 19 13,0 3 23 17,0 0 11 7))")
                .unwrap();
        let mut construction = ExpansionBudget::for_input("to_space", "original source");
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            std::slice::from_ref(&shape),
            &mut construction,
        )
        .unwrap();
        let root = RootId::try_from(0_usize).unwrap();
        let Some(RootSourceData::PlanarEdge(points)) = original.catalog().source_root(root) else {
            panic!("the first actual source edge supplies the chosen geometric parameters");
        };
        assert_eq!(points.map(|point| [point.x, point.y]), [[0.0, 0.0], [
            3.0, 1.0
        ]]);
        let sixth = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(6.0))
            .unwrap();
        let next = sixth
            .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
            .unwrap();
        assert_eq!(sixth.round().unwrap(), next.round().unwrap());
        let wanted = [sixth, next];
        let addresses = wanted
            .each_ref()
            .map(|parameter| OriginalGeometryLocation::Root {
                root,
                parameter: parameter.clone(),
            });
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, -0.5, 1.0, 2.0], 128).unwrap(),
        ));
        let requested = RequestedImage::Whole;
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let mut budget = ExpansionBudget::new("MVT", "generated records");
        operation.with_request(|coordinates| coordinates.with_stable_selection(|| {
            assert!(!coordinates.is_coordinate_identity());
            assert_eq!(
                coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(1.0, 0.0))?.x,
                0.5,
            );
            let selected = super::super::super::select_window_sources(
                original.clone(),
                &[Bounds::new_raw(0.0, -1.0, 1.0, 4.0)],
                shape.axes(),
                coordinates,
                &context,
                &precision,
                FieldDemand::GridEligibility,
                &mut construction,
            )?;
            let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
            assert!(matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                "the restricted affine source must admit");
            let before = budget.used();
            let (stage, admission) = stage.insert_original_geometry(
                &context, &mut budget, &original, &addresses,
            )?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if progress.advanced()));
            assert_eq!(budget.used(), before.wrapping_add(2));
            let (stage, admission) = stage.insert_original_geometry(
                &context, &mut budget, &original, &addresses,
            )?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if !progress.advanced()));
            assert_eq!(budget.used(), before.wrapping_add(2));
            let samples = stage.original_samples(&original)?;
            for wanted in &wanted {
                assert!(samples.locations.iter().any(|sample| {
                    matches!(sample, OriginalGeometryLocation::Root { root: found, parameter }
                        if *found == root && parameter == wanted)
                }));
            }
            let (stage, input) = stage.collect_polygons(&context, &mut budget)?;
            let input = input.expect("the actual source restriction retains one bounded member");
            for parameter in &wanted {
                // Source X=3t, complete unit conversion is /2, tile width
                // is two metres at128 pixels. Its exact tile X is therefore192t.
                let x = ExactRational::from_f64(192.0).try_product(parameter)?;
                assert!(input.polygons.iter().flat_map(|polygon| &polygon.rings)
                    .flatten().any(|point| point[0] == x));
            }
            drop(stage);
            Ok(())
        })).unwrap();
    }
}
