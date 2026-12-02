//! Lending rational images for held source sampling, grid routing and fields.
//!
//! The shared mapper keeps its native source, bank pieces and original requests.
//! This consumer changes the coordinate representation and delays publication
//! until target clipping and eligible original-field execution are complete.

use std::cell::Cell;

mod fields;
use fields::{FieldSample, TileFieldRecipients};
mod areas;
pub(super) use areas::{PolygonGridBindings, PolygonGridInput};
mod staging;
pub(super) use staging::{TileStage, prepare_tile_region};
mod insertion;

#[cfg(test)]
use super::RequiredAdmission;
use super::sampling::SourceSiteSampler;
use super::{
    MappedRegionState, Recipients, RefinementGoal, RefinementInterval, RegionAccounts,
    RegionMapping, RegionReference, RegionSource, RegionSourceSeed, SourceView, SpanSampling,
    TargetAdmission,
};
use crate::crs::GeodesicMetric;
use crate::error::Result;
#[cfg(test)]
use crate::geometry::Shape;
use crate::geometry::graph::{SelectedLayout, try_forward_dart};
use crate::geometry::ordinates::RootId;
use crate::geometry::space_conversion::ConversionPrecision;
use crate::geometry::space_conversion::cartesian::CartesianSamplingQuality;
use crate::geometry::space_conversion::sampling::PreparedCoordinateSampling;
use crate::geometry::space_conversion::tile::{TilePosition, TileSampling};
use crate::geometry::{
    CoordinateAxes, ExactRational, ExpansionBudget, Point, SourceArcContext, TopologyDomain,
};

/// One borrowed actual operation and its fresh observation accumulator.
#[derive(Clone, Copy)]
struct TileRegionMapping<'map, 'request> {
    sampling: TileSampling<'map, 'request>,
    quality: &'map Cell<CartesianSamplingQuality>,
    tolerance: f64,
}

impl TileRegionMapping<'_, '_> {
    fn observe(self, source: &[ExactRational; 2]) -> Result<TilePosition> {
        let point = self.sampling.sample_geometry_position(source)?;
        let mut quality = self.quality.get();
        quality.observe(&point, self.tolerance)?;
        self.quality.set(quality);
        Ok(point)
    }
}

impl RegionMapping for TileRegionMapping<'_, '_> {
    type Error = crate::error::Error;
    type Position = TilePosition;

    fn has_no_grid_stages(self) -> Result<bool> {
        let proof = self.sampling.coordinate_request().no_grid_stages()?;
        if let Some(proof) = proof {
            proof.check()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn target_domain(self) -> TopologyDomain {
        TopologyDomain::Cartesian
    }

    fn map_sample_xy(self, point: Point) -> Result<TilePosition> {
        self.observe(&[
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])
    }

    fn map_exact_xy(self, point: &[ExactRational; 2]) -> Result<TilePosition> {
        self.observe(point)
    }

    fn preserves_exact_source(self) -> bool {
        true
    }

    fn exact_source_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        self.sampling.exact_box_image(lower, upper)
    }

    fn positioning_error_squared(
        self,
        point: &TilePosition,
        _sampler: &impl SourceSiteSampler,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
        _precision: &ConversionPrecision,
    ) -> Result<Option<ExactRational>> {
        self.sampling
            .positioning_error_squared(point.tile_coordinates(), lower, upper)
    }

    fn grid_subdivision(self, source: [Point; 2]) -> Result<crate::crs::GridSubdivision> {
        self.sampling.coordinate_request().grid_subdivision(source)
    }

    fn is_raw_web_mercator_forward(self) -> bool {
        self.sampling
            .coordinate_request()
            .is_raw_web_mercator_forward()
    }

    fn publishes_records(self) -> bool {
        true
    }
}

/// A current held rational image with original incidence and field namespaces.
///
/// Keep this image and its target samples inside the current source pass.
/// Operation/quality loans end with that pass; the finishing owner returns only
/// completed owned pixels after its outer coordinate reader guard succeeds.
pub(super) struct TileSourceImage<
    'source,
    'map,
    'access,
    'metric,
    'request,
    C,
    Accounts = ExpansionBudget,
> {
    mapped: MappedRegionState<
        'source,
        'map,
        'access,
        'metric,
        C,
        TileRegionMapping<'map, 'request>,
        Accounts,
    >,
    /// Readiness belongs to this same current source and its owned image.
    state: staging::TileImageState,
    reference: &'source RegionReference,
    recipients: &'source Recipients,
    /// Native selected union whose walks own this image's current base.
    layout: &'source SelectedLayout,
    /// Source/operation admission retained by this SAME preparation.
    admission: &'source TargetAdmission,
}

impl<C: RegionSource, Accounts: RegionAccounts> TileSourceImage<'_, '_, '_, '_, '_, C, Accounts> {
    /// Execute fields from the same declared source station as a clipped chord.
    fn interval_field_samples(
        &self,
        interval: &RefinementInterval,
        fraction: &ExactRational,
        accepts: impl Fn(RootId) -> bool,
        output: &mut Vec<FieldSample>,
    ) -> Result<()> {
        let image = self
            .mapped
            .image
            .span(interval.span)
            .expect("a retained chord has its canonical image");
        if matches!(image.sampling, SpanSampling::Guard) {
            return Ok(());
        }
        let [first, last] = interval.samples.each_ref().map(|sample| &sample.parameter);
        let parameter = if fraction.is_zero() {
            first.clone()
        } else if fraction.is_one() {
            last.clone()
        } else {
            super::source_location::SourceSampleParameter::numerical(
                first.parameter().try_add(
                    &last
                        .parameter()
                        .try_subtract(first.parameter())?
                        .try_product(fraction)?,
                )?,
            )
        };
        let location = self
            .mapped
            .complex
            .parameter_sampler(interval.span, image.sampling, &parameter)
            .sample_exact_xy()?;
        let dart = try_forward_dart(interval.span)?;
        let requests =
            self.mapped
                .complex
                .request_span_point(dart, &location, CoordinateAxes::XYZ)?;
        self.mapped.complex.visit_span_field_sources(
            interval.span,
            image.sampling,
            &parameter,
            &requests.requests,
            |request, location| {
                if accepts(request.root()) {
                    output.push(FieldSample {
                        request: request.clone(),
                        location,
                    });
                }
                Ok(())
            },
        )
    }

    /// Retain source-issued field requests at their actual image-port location.
    fn port_field_samples(
        &self,
        sources: &super::output::FieldSources<'_, C, TilePosition>,
        port: usize,
        accepts: impl Fn(RootId) -> bool,
        output: &mut Vec<FieldSample>,
    ) -> Result<()> {
        let requests = &self.mapped.image.port_request_row(port).requests;
        if !requests.iter().any(|request| accepts(request.root())) {
            return Ok(());
        }
        output.extend(
            sources
                .samples(port, requests)?
                .into_iter()
                .filter(|sample| accepts(sample.request.root())),
        );
        Ok(())
    }
}

/// Prepare one source selection in rational tile coordinates inside its loan.
///
/// Sampling preparation and all image/field scratch are fresh per invocation.
/// Native admission/cut obligations remain with the source controller. The
/// shared mapper qualifies its image in the actual rational representation;
/// successful chord admission does not settle an unresolved map obligation.
#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
fn with_selected_tile_image<
    'pass,
    'access,
    'metric,
    'request,
    C: RegionSource,
    Accounts: RegionAccounts,
    T,
>(
    seed: RegionSourceSeed<'pass, 'request, C>,
    context: &SourceArcContext<'access, 'metric, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    budget: &mut Accounts,
    finish: impl for<'source, 'map> FnOnce(
        &mut TileSourceImage<'source, 'map, 'access, 'metric, 'request, SourceView<C>, Accounts>,
    ) -> Result<T>,
) -> Result<T> {
    let plan = prepare_tile_region(seed, context, precision, budget)?;
    assert!(
        matches!(plan.image_admission(), RequiredAdmission::Admitted(_)),
        "the selected tile fixture must admit before its image is inspected",
    );
    let (_, result) = plan.with_tile_image(context, budget, finish)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::overlay::{ExactSourceInventory, FrozenPlanarComplex};
    use crate::geometry::space::Space;
    use crate::geometry::{Bounds, TileGrid, ordinates};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn geocentric_identity_tile_geometry_does_not_invent_original_height() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let grid = TileGrid::custom([0.0, 0.0, 1.0, 1.0], 256).unwrap();
        let source = [ExactRational::from_f64(0.25), ExactRational::from_f64(0.75)];
        operation.with_request(|held| {
            held.with_stable_selection(|| {
                let sampling = TileSampling::new(held, &grid);
                let position = sampling.sample_geometry_position(&source)?;
                let [x, y] = position.tile_coordinates();
                assert_eq!([x.round()?, y.round()?], [64.0, 64.0]);
                assert!(matches!(
                    sampling.sample_position(&source, crate::geometry::ZOrdinate(None)),
                    Err(error) if matches!(error.kind(),
                        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Projection(_)))
                ));
                let original = sampling.sample_position(
                    &source, crate::geometry::ZOrdinate(Some(13.0)),
                )?;
                assert_eq!(position.tile_coordinates(), original.tile_coordinates());
                Ok(())
            })
        }).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn rational_mapping_executes_each_source_bank_recipe_instead_of_the_logical_cut() {
        use super::super::PositioningQuality;
        use super::super::sampling::{
            BankSiteSampler, SourceBankSample, SourcePositionBounds, SourcePositioning,
            SourcePositioningEnclosure,
        };
        use crate::geometry::graph::CellTopology;

        struct MissingEnclosure<'source, S>(&'source S);
        impl<S: SourceSiteSampler> SourcePositioningEnclosure for MissingEnclosure<'_, S> {
            fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
                Ok(None)
            }
        }
        impl<S: SourceSiteSampler> SourceSiteSampler for MissingEnclosure<'_, S> {
            fn geometry_use_identity(&self) -> super::super::sampling::GeometryUseIdentity {
                self.0.geometry_use_identity()
            }

            fn sample_xy(&self) -> Result<Point> {
                self.0.sample_xy()
            }

            fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
                self.0.sample_exact_xy()
            }

            fn positioning(&self) -> SourcePositioning<'_> {
                SourcePositioning::OneSided(self)
            }
        }

        let shape = crate::io::parse_wkt("LINESTRING(-1 0,1 0)").unwrap();
        let mut budget = ExpansionBudget::new("to_space", "generated records");
        let source = FrozenPlanarComplex::build(
            ExactSourceInventory::from_shapes(&[&shape]).unwrap(),
            "to_space",
            &mut budget,
        )
        .unwrap();
        let ends = CellTopology::span_nodes(&source, 0);
        let dart = u32::from(source.source_site(ends[0]).unwrap().x > 0.0);
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-1.0, -1.0, 1.0, 1.0], 256).unwrap(),
        ));
        let ConversionPrecision::Tile(grid) = &precision else {
            unreachable!();
        };
        operation
            .with_request(|held| {
                held.with_stable_selection(|| {
                    let prepared = PreparedCoordinateSampling::new(held, None)?;
                    let quality = Cell::new(CartesianSamplingQuality::default());
                    let mapping = TileRegionMapping {
                        sampling: prepared.tile(grid),
                        quality: &quality,
                        tolerance: 0.1,
                    };
                    for (parameter, expected) in [(0.25, 64.0), (0.75, 192.0)] {
                        let sample = SourceBankSample {
                            dart,
                            cut: ExactRational::from_f64(0.5),
                            parameter: ExactRational::from_f64(parameter),
                            bracket: [
                                ExactRational::from_f64(parameter),
                                ExactRational::from_f64(0.5),
                            ],
                        };
                        let sampler = BankSiteSampler {
                            source: &source,
                            sample: &sample,
                        };
                        let positioning = Cell::new(PositioningQuality::default());
                        let position = super::super::map_site_with_geometry(
                            &sampler,
                            mapping,
                            &precision,
                            &positioning,
                        )?;
                        assert_eq!(position.tile_coordinates()[0].round()?, expected);
                        let assessment = positioning.take();
                        assert!(matches!(assessment, PositioningQuality::Enclosed(_)));
                        assert!(assessment.position_limited(0.1)?);

                        let positioning = Cell::new(PositioningQuality::default());
                        let unknown = super::super::map_site_with_geometry(
                            &MissingEnclosure(&sampler),
                            mapping,
                            &precision,
                            &positioning,
                        )?;
                        assert_eq!(unknown.tile_coordinates(), position.tile_coordinates());
                        assert!(matches!(positioning.take(), PositioningQuality::Unknown));
                    }
                    let positioning = Cell::new(PositioningQuality::default());
                    super::super::map_site_with_geometry(
                        &source.site_sampler(ends[0]),
                        mapping,
                        &precision,
                        &positioning,
                    )?;
                    assert!(matches!(positioning.take(), PositioningQuality::Native));
                    assert_eq!(source.sample_native(dart, 0.5)?.x, 0.0);
                    assert!(!quality.get().narrowed_source);
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn polygon_stages_collect_once_and_finish_fields_after_one_common_grid() {
        use crate::geometry::tile_grid::GridFeatureBudgets;

        let shapes = [
            crate::io::parse_wkt("POLYGON Z((0 0 5,2 0 5,2 2 5,0 2 5,0 0 5))").unwrap(),
            crate::io::parse_wkt("POLYGON Z((2 0 9,4 0 9,4 2 9,2 2 9,2 0 9))").unwrap(),
        ];
        let mut construction = [
            ExpansionBudget::new("to_space", "generated records"),
            ExpansionBudget::new("to_space", "generated records"),
        ];
        let originals = shapes
            .iter()
            .zip(&mut construction)
            .map(|(shape, work)| {
                Arc::new(
                    FrozenPlanarComplex::build(
                        ExactSourceInventory::from_shapes(&[shape]).unwrap(),
                        "to_space",
                        work,
                    )
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let mut accounts = construction
            .iter()
            .map(|work| Some(work.continue_for("to_space", "generated records")))
            .collect::<Vec<_>>();
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, -1.0, 4.0, 3.0], 4).unwrap(),
        ));
        let rows = SpaceCoordinateTransform::with_requests(&[&operation, &operation], |requests| {
            let mut stages = Vec::new();
            let mut bindings = Vec::new();
            let mut paths = Vec::new();
            let mut field_paths = Vec::new();
            let mut directory = Vec::new();
            let mut field_directory = Vec::new();
            for (group, (original, request)) in originals.iter().zip(requests).enumerate() {
                let work = accounts[group].as_mut().unwrap();
                let selected = super::super::select_window_sources(
                    super::super::CanonicalRegion::Planar(Arc::clone(original)),
                    &[Bounds::new_raw(-1.0, -1.0, 5.0, 3.0)],
                    CoordinateAxes::XYZ,
                    request,
                    &context,
                    &precision,
                    super::super::FieldDemand::GridEligibility,
                    work,
                )?;
                let stage = selected.prepare_tile(
                    &context,
                    &precision,
                    &super::super::super::RequestedImage::Whole,
                    work,
                )?;
                assert!(
                    matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                    "the restricted original member must admit",
                );
                let (stage, input) = stage.collect_polygons(&context, work)?;
                let PolygonGridInput {
                    mut polygons,
                    mut eligibility,
                    bindings: fields,
                } = input.expect("both original members are bounded");
                let ring_paths = polygons
                    .iter()
                    .map(|polygon| polygon.rings.len())
                    .sum::<usize>();
                for polygon in &mut polygons {
                    assert_eq!(polygon.row, 0);
                    polygon.row = group;
                }
                for field in &mut eligibility {
                    assert_eq!(field.row, 0);
                    field.row = group;
                }
                directory.extend((0..ring_paths).map(|path| (group, path)));
                field_directory.extend((ring_paths..fields.path_count()).map(|path| (group, path)));
                paths.extend(polygons);
                field_paths.extend(eligibility);
                bindings.push(fields);
                stages.push(stage);
            }
            directory.extend(field_directory);
            let ConversionPrecision::Tile(grid) = &precision else {
                unreachable!()
            };
            let routed = grid.prepare_coverage_paths(
                paths,
                field_paths,
                2,
                &ExactRational::zero(),
                true,
                true,
                GridFeatureBudgets::Rows(&mut accounts),
            )?;
            let mut visits = vec![Vec::new(), Vec::new()];
            for visit in &routed.visits {
                let (group, path) = directory[visit.path];
                visits[group].push((path, visit, routed.visit_origin(visit)));
            }
            ordinates::reset_root_work_counters();
            for (group, stage) in stages.into_iter().enumerate() {
                let before = ordinates::root_work_counters().root_catalog_resolutions;
                drop(stage.finish_polygon_fields(
                    &context,
                    accounts[group].as_mut().unwrap(),
                    &bindings[group],
                    visits[group].iter().copied(),
                )?);
                assert!(
                    ordinates::root_work_counters().root_catalog_resolutions > before,
                    "each stage resolves its own eligible original Z before the joint guard",
                );
            }
            Ok(routed.rows)
        })
        .unwrap();
        assert_eq!(rows.len(), 2);
        for ((shape, collapsed), expected) in rows
            .into_iter()
            .zip([[0.0, 1.0, 2.0, 3.0], [2.0, 1.0, 4.0, 3.0]])
        {
            assert!(!collapsed);
            let Some(Shape::Polygon(polygon)) = shape else {
                panic!("the original logical feature keeps its own polygon");
            };
            assert!(
                polygon
                    .rings()
                    .all(|ring| ring.iter().all(|point| point.axes == CoordinateAxes::XY))
            );
            let bounds = Shape::Polygon(polygon).bounds().unwrap();
            assert_eq!(
                [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
                expected
            );
        }
    }
}
