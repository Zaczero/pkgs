//! Bounded source admission for an undivided spherical Full face.
//!
//! The selected source face, rather than a boundary hull, owns the initial
//! geographic sheet. The held operation must cover every finite-success
//! preimage before either source replacement or target mapping.

use super::{
    ArealLayout, Bounds, RegionReference, RegionSource, RequestedAdmission, RequestedImage, Result,
    SourceAdmission, SourceObligations, SourceView, SpaceCoordinateRequest, TargetAdmission,
    TopologyDomain,
};
use crate::geometry::Coordinates as _;

impl SourceObligations {
    /// Restrict a coordinate-free Full face to complete held target preimages.
    ///
    /// Each resulting source window and its future guards are qualified on the
    /// held family before replacement. Unknown covers or regularity leave the
    /// original demand pending. Independent records are not retired by this
    /// geometry-only action.
    pub(super) fn try_bounded_spherical_full<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::super::SelectedLayout,
        reference: &RegionReference,
        coordinates: &SpaceCoordinateRequest<'_>,
        requested_image: &RequestedImage,
        fields: Option<&super::super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<SourceAdmission>> {
        let RequestedImage::Bounded(targets) = requested_image else {
            return Ok(None);
        };
        let SourceView::Native(_) = source else {
            return Ok(None);
        };
        let TopologyDomain::Spherical(frame) = coordinates.source_domain() else {
            return Ok(None);
        };
        let identity = coordinates.is_coordinate_identity()
            && matches!(coordinates.target_domain(), TopologyDomain::Cartesian);
        if !matches!(self, Self::Inspect { .. })
            || source.source_catalog().domain != coordinates.source_domain()
            || (coordinates.is_raw_web_mercator_forward()
                && frame != crate::geographic::GeographicFrame::crs84())
            || !matches!(&layout.areal, ArealLayout::Full)
            || !reference
                .occupied_faces()
                .is_some_and(|faces| faces.iter().all(|&face| face))
            || !source.source_catalog().points.is_empty()
            || source
                .source_catalog()
                .paths
                .iter()
                .any(|path| path.coordinates.coord_count() != 0)
            || fields.is_some()
        {
            return Ok(None);
        }

        // Native cube cuts are the Full face's computational scaffold, not
        // original coordinate records. Only the catalog can establish that
        // opening the selected face leaves no independent input behind.
        // The Full face covers the complete canonical source sheet. Both seam
        // spellings and both poles belong in the query domain; only a held
        // finite-success cover may exclude any of them.
        let half = frame.longitude().half_period();
        let pole = frame.pole();
        let sheet = Bounds::new_raw(-half, -pole, half, pole);
        if !identity && !coordinates.is_raw_web_mercator_forward() {
            if let Some(windows) = held_source_windows(coordinates, &[sheet], targets)?
                && windows
                    .iter()
                    .all(|window| window.minx() < window.maxx() && window.miny() < window.maxy())
                && let Some(admission) =
                    self.finish_bounded_windows(source, coordinates, &windows, fields)?
            {
                return Ok(Some(admission));
            }
            // A complete inverse may occupy both physical sides of the
            // longitude seam. Query the two actual half-sheets separately so
            // their source identities are not lost in one bounding hull.
            let sheets = [
                Bounds::new_raw(-half, -pole, 0.0, pole),
                Bounds::new_raw(0.0, -pole, half, pole),
            ];
            let Some(windows) = held_source_windows(coordinates, &sheets, targets)? else {
                return Ok(None);
            };
            if windows.iter().copied().any(Bounds::has_collapsed_axis) {
                return Ok(None);
            }
            return self.finish_bounded_windows(source, coordinates, &windows, fields);
        }
        let mut windows = if identity {
            let mut windows = Vec::with_capacity(targets.len());
            for &target in targets {
                if ![target.minx(), target.miny(), target.maxx(), target.maxy()]
                    .into_iter()
                    .all(f64::is_finite)
                {
                    return Ok(None);
                }
                if let Some(window) = intersect_sheet(target, sheet) {
                    windows.push(window);
                }
            }
            windows
        } else {
            let Some(windows) = held_source_windows(coordinates, &[sheet], targets)? else {
                return Ok(None);
            };
            windows
        };
        if windows.is_empty() {
            return self.finish_bounded_windows(source, coordinates, &windows, fields);
        }

        // Coalesce source rectangles before opening the sphere. Distinct
        // rectangles with overlapping longitude cannot be treated as disjoint
        // source drawings; both fixed families are regular on the enlarged
        // sheet and target clipping remains the tile consumer's operation.
        windows.sort_unstable_by(|a, b| a.minx().total_cmp(&b.minx()));
        let mut joined: Vec<Bounds> = Vec::with_capacity(windows.len());
        for window in windows {
            if let Some(previous) = joined.last_mut()
                && previous.maxx() >= window.minx()
            {
                *previous = Bounds::new_raw(
                    previous.minx(),
                    previous.miny().min(window.miny()),
                    previous.maxx().max(window.maxx()),
                    previous.maxy().max(window.maxy()),
                );
            } else {
                joined.push(window);
            }
        }

        // The source window owner opens both physical seam banks. Partition
        // each literal sheet into sub-half-turn rectangles so the identity or
        // held raw-family law includes every source-free closure guard. Adjacent
        // windows are joined by the source drawing, not by target-coordinate matching.
        let mut windows = Vec::new();
        for window in joined {
            if window.has_collapsed_axis() {
                // A boundary-only preimage still carries selected support. It
                // cannot be discarded by this areal-window construction.
                return Ok(None);
            }
            let mut west = window.minx();
            for east in [-half * 0.5, 0.0, half * 0.5, window.maxx()] {
                if east <= west || east > window.maxx() {
                    continue;
                }
                let piece = Bounds::new_raw(west, window.miny(), east, window.maxy());
                if identity {
                    if piece.miny() <= -pole || piece.maxy() >= pole {
                        return Ok(None);
                    }
                } else {
                    let Some(regular) = coordinates.coordinate_box_regularity(piece)? else {
                        return Ok(None);
                    };
                    if regular.reversed()? {
                        return Ok(None);
                    }
                }
                windows.push(piece);
                west = east;
            }
        }
        Ok(Some(SourceAdmission::Replace {
            replacement: super::super::source_view::SourceReplacement::Windows {
                windows,
                closure: super::super::source_view::WindowClosure::SeparateBanks,
            },
            admission: RequestedAdmission::Complete(TargetAdmission::RegionalPlane {
                reverse_native: {
                    let orientation = frame.orientation();
                    orientation.longitude_east() != orientation.latitude_north()
                },
            }),
        }))
    }
}

/// Retain every complete target preimage in its originating source sheet.
fn held_source_windows(
    coordinates: &SpaceCoordinateRequest<'_>,
    sheets: &[Bounds],
    targets: &[Bounds],
) -> Result<Option<Vec<Bounds>>> {
    let mut windows = Vec::new();
    for &target in targets {
        for &sheet in sheets {
            let Some(cover) = coordinates.coordinate_source_cover(sheet, target)? else {
                return Ok(None);
            };
            if let Some(bounds) = cover.source_bounds()?
                && let Some(window) = intersect_sheet(bounds, sheet)
            {
                windows.push(window);
            }
        }
    }
    Ok(Some(windows))
}

/// Restrict a complete input cover to the represented canonical source sheet.
fn intersect_sheet(bounds: Bounds, sheet: Bounds) -> Option<Bounds> {
    let [west, south, east, north] = [
        bounds.minx().max(sheet.minx()),
        bounds.miny().max(sheet.miny()),
        bounds.maxx().min(sheet.maxx()),
        bounds.maxy().min(sheet.maxy()),
    ];
    (west <= east && south <= north).then(|| Bounds::new_raw(west, south, east, north))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::super::RequiredAdmission;
    use super::super::{ConversionPrecision, FieldDemand, SelectedRegionSource, SourceArcContext};
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{GeodesicMetric, TransformOptions};
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::space_conversion::regions::source_preparation::{
        NativePreparation, prepare_source,
    };
    use crate::geometry::{
        CoordinateAxes, ExpansionBudget, OriginalSource, Polygon, Shape, tile_grid,
    };

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn bounded_identity_opens_a_full_face_on_the_requested_sheet() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let crs = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source_space = Space::new(crs.clone(), GeometryModel::Spherical).unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            Space::planar(crs),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[Shape::Polygon(Polygon::full())],
            &mut ExpansionBudget::new("to_space", "full identity source"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        // Full has one semantic face and no boundary. Chart ports used to
        // open that face belong to the computational atlas, not the source.
        assert_eq!(source.node_count(), 0);
        assert_eq!(source.span_count(), 0);
        assert!(original.catalog().paths.is_empty());
        assert!(original.catalog().points.is_empty());
        let requested = RequestedImage::Bounded(
            vec![Bounds::new_raw(170.0, -5.0, 185.0, 5.0)].into_boxed_slice(),
        );
        transform
            .coordinates
            .with_request(|held| {
                assert!(held.is_coordinate_identity());
                let SelectedRegionSource::Spherical(mut seed) =
                    super::super::select_spherical_source(
                        Arc::clone(source),
                        CoordinateAxes::XY,
                        held,
                        FieldDemand::NodeAttributes,
                    )?
                else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "bounded identity output"),
                )?
                .proposal;
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::RegionalPlane {
                        reverse_native: false
                    }
                ));
                assert!(!matches!(&plan.assignment.layout.areal, ArealLayout::Empty));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));

                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn full_face_opening_preserves_independent_original_records() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let crs = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source_space = Space::new(crs.clone(), GeometryModel::Spherical).unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            Space::planar(crs),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let requested =
            RequestedImage::Bounded(vec![Bounds::new_raw(-5.0, -5.0, 5.0, 5.0)].into_boxed_slice());
        for input in ["POINT ZM(20 0 7 9)", "LINESTRING ZM(20 0 7 9,20 0 11 13)"] {
            let original = OriginalSource::build_rows(
                TopologyDomain::Spherical(frame),
                &[
                    Shape::Polygon(Polygon::full()),
                    crate::io::parse_wkt(input).unwrap(),
                ],
                &mut ExpansionBudget::new("to_space", "full with independent records"),
            )
            .unwrap();
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let SelectedRegionSource::Spherical(seed) =
                        super::super::select_spherical_source(
                            Arc::clone(source),
                            CoordinateAxes::XYZM,
                            held,
                            FieldDemand::NodeAttributes,
                        )?
                    else {
                        unreachable!()
                    };
                    let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                        panic!("a spherical Full requires source admission")
                    };
                    assert!(
                        obligations
                            .try_bounded_spherical_full(
                                &seed.complex,
                                &seed.layout,
                                &seed.reference,
                                held,
                                &requested,
                                None,
                            )?
                            .is_none(),
                        "{input}"
                    );
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn bounded_full_uses_the_held_native_gnomonic_preimage() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source_space = Space::new(
            Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[Shape::Polygon(Polygon::full())],
            &mut ExpansionBudget::new("to_space", "gnomonic full source"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let target = Bounds::new_raw(-0.1, -0.1, 0.1, 0.1);
        let requested = RequestedImage::Bounded(vec![target].into_boxed_slice());
        transform
            .coordinates
            .with_request(|held| {
                assert!(!held.is_coordinate_identity());
                assert!(!held.is_raw_web_mercator_forward());
                assert!(
                    held.map_sample_xy(crate::geometry::Point::new_raw_xy(120.0, 0.0))
                        .is_err(),
                    "the original Full face includes the rejected far hemisphere"
                );
                let cover = held
                    .coordinate_source_cover(Bounds::new_raw(-180.0, -90.0, 180.0, 90.0), target)?
                    .expect("the fixed native family covers the full input sheet")
                    .source_bounds()?
                    .expect("the requested target contains the gnomonic origin");
                assert!(cover.minx() < 0.0 && cover.maxx() > 0.0);
                assert!(cover.miny() < 0.0 && cover.maxy() > 0.0);
                let wrapped = held
                    .coordinate_source_cover(Bounds::new_raw(-181.0, -90.0, 181.0, 90.0), target)?
                    .expect("native initial adjlon retains finite-success alias preimages")
                    .source_bounds()?
                    .expect("the original central contribution survives wrapping");
                assert!(wrapped.minx() < 0.0 && wrapped.maxx() > 0.0);
                assert!(
                    held.coordinate_source_cover(
                        Bounds::new_raw(-600.0, -90.0, 600.0, 90.0),
                        target,
                    )?
                    .is_none(),
                    "a finite-success cover does not bypass native's raw ten-radian guard"
                );
                let SelectedRegionSource::Spherical(mut seed) =
                    super::super::select_spherical_source(
                        Arc::clone(source),
                        CoordinateAxes::XY,
                        held,
                        FieldDemand::NodeAttributes,
                    )?
                else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "bounded gnomonic output"),
                )?
                .proposal;
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::RegionalPlane { .. }
                ));
                assert!(!matches!(&plan.assignment.layout.areal, ArealLayout::Empty));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                let precision = ConversionPrecision::Tile(Box::new(
                    tile_grid::TileGrid::custom([-0.1, -0.1, 0.1, 0.1], 256).unwrap(),
                ));
                let mut budget = ExpansionBudget::new("tile", "bounded gnomonic output");
                let selected = super::super::super::select_region_source(
                    CoordinateAxes::XY,
                    super::super::super::CanonicalRegion::Spherical(Arc::clone(source)),
                    held,
                    FieldDemand::GridEligibility,
                    &context,
                    &precision,
                    &requested,
                    &mut budget,
                )?;
                let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
                assert!(
                    matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                    "the bounded Full source must admit before grid preparation"
                );
                let (stage, input) = stage.collect_polygons(&context, &mut budget)?;
                let input = input.expect("the bounded Full member supplies a tile polygon");
                let ConversionPrecision::Tile(grid) = &precision else {
                    unreachable!()
                };
                let routed = grid.prepare_coverage_paths(
                    input.polygons,
                    input.eligibility,
                    1,
                    &crate::geometry::ExactRational::zero(),
                    true,
                    true,
                    tile_grid::GridFeatureBudgets::Feature(&mut budget),
                )?;
                let _stage = stage.finish_polygon_fields(
                    &context,
                    &mut budget,
                    &input.bindings,
                    routed
                        .visits
                        .iter()
                        .map(|visit| (visit.path, visit, routed.visit_origin(visit))),
                )?;
                let [(Some(Shape::Polygon(polygon)), collapsed)] = routed.rows.as_slice() else {
                    panic!("the requested gnomonic tile is covered by the selected Full face");
                };
                assert!(!*collapsed);
                let bounds = Shape::Polygon(polygon.clone())
                    .bounds()
                    .expect("the clipped tile polygon is nonempty");
                assert_eq!(
                    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
                    [0.0, 0.0, 256.0, 256.0]
                );
                Ok(())
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::shifted(60.0)]
    #[case::source_seam(179.0)]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn bounded_full_restricts_a_shifted_native_projection_before_execution(#[case] longitude: f64) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source_space = Space::new(
            Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(
            format!("+proj=gnom +R=1 +lat_0=0 +lon_0={longitude} +type=crs").into(),
        ));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[Shape::Polygon(Polygon::full())],
            &mut ExpansionBudget::new("to_space", "shifted gnomonic full source"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let target = Bounds::new_raw(-0.1, -0.1, 0.1, 0.1);
        let requested = RequestedImage::Bounded(vec![target].into_boxed_slice());
        transform
            .coordinates
            .with_request(|held| {
                let center =
                    held.map_sample_xy(crate::geometry::Point::new_raw_xy(longitude, 0.0))?;
                assert!(target.minx() <= center.x && center.x <= target.maxx());
                assert!(target.miny() <= center.y && center.y <= target.maxy());
                assert!(
                    held.map_sample_xy(crate::geometry::Point::new_raw_xy(longitude - 180.0, 0.0))
                        .is_err(),
                    "the Full source includes the rejected opposite hemisphere"
                );
                let cover = held
                    .coordinate_source_cover(Bounds::new_raw(-180.0, -90.0, 180.0, 90.0), target)?
                    .expect("the held longitude-normalizing path supplies a source cover")
                    .source_bounds()?
                    .expect("the selected center maps into the target");
                assert!(cover.minx() <= longitude && longitude <= cover.maxx());
                assert!(cover.miny() <= 0.0 && 0.0 <= cover.maxy());
                if crate::geometry::same_topological_coordinate(longitude, 60.0) {
                    assert!(
                        cover.minx() > 0.0 && cover.maxx() < 120.0,
                        "the complete inverse excludes unrelated source longitudes"
                    );
                } else {
                    let other_bank =
                        held.map_sample_xy(crate::geometry::Point::new_raw_xy(-179.0, 0.0))?;
                    assert!(target.minx() <= other_bank.x && other_bank.x <= target.maxx());
                    assert!(
                        cover.minx() <= -179.0 && 179.0 <= cover.maxx(),
                        "the unsplit cover retains both source seam banks"
                    );
                }
                let SelectedRegionSource::Spherical(mut seed) =
                    super::super::select_spherical_source(
                        Arc::clone(source),
                        CoordinateAxes::XY,
                        held,
                        FieldDemand::NodeAttributes,
                    )?
                else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "shifted gnomonic output"),
                )?
                .proposal;
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::RegionalPlane { .. }
                ));
                assert!(!matches!(&plan.assignment.layout.areal, ArealLayout::Empty));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                let precision = ConversionPrecision::Tile(Box::new(
                    tile_grid::TileGrid::custom([-0.1, -0.1, 0.1, 0.1], 256).unwrap(),
                ));
                let mut budget = ExpansionBudget::new("tile", "shifted gnomonic output");
                let selected = super::super::super::select_region_source(
                    CoordinateAxes::XY,
                    super::super::super::CanonicalRegion::Spherical(Arc::clone(source)),
                    held,
                    FieldDemand::GridEligibility,
                    &context,
                    &precision,
                    &requested,
                    &mut budget,
                )?;
                let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
                assert!(
                    matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                    "the shifted bounded Full source must admit"
                );
                let (stage, input) = stage.collect_polygons(&context, &mut budget)?;
                let input = input.expect("the restricted Full member supplies a tile polygon");
                let ConversionPrecision::Tile(grid) = &precision else {
                    unreachable!()
                };
                let routed = grid.prepare_coverage_paths(
                    input.polygons,
                    input.eligibility,
                    1,
                    &crate::geometry::ExactRational::zero(),
                    true,
                    true,
                    tile_grid::GridFeatureBudgets::Feature(&mut budget),
                )?;
                let _stage = stage.finish_polygon_fields(
                    &context,
                    &mut budget,
                    &input.bindings,
                    routed
                        .visits
                        .iter()
                        .map(|visit| (visit.path, visit, routed.visit_origin(visit))),
                )?;
                let [(Some(Shape::Polygon(polygon)), collapsed)] = routed.rows.as_slice() else {
                    panic!("the shifted gnomonic tile is covered by the selected Full face");
                };
                assert!(!*collapsed);
                let bounds = Shape::Polygon(polygon.clone())
                    .bounds()
                    .expect("the clipped tile polygon is nonempty");
                assert_eq!(
                    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
                    [0.0, 0.0, 256.0, 256.0]
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn bounded_full_prepares_without_executing_the_poles() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let source_space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[Shape::Polygon(Polygon::full())],
            &mut ExpansionBudget::new("to_space", "full source"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let requested = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                -1_000_000.0,
                -1_000_000.0,
                1_000_000.0,
                1_000_000.0,
            )]
            .into_boxed_slice(),
        );
        let outside = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                30_000_000.0,
                -1_000.0,
                31_000_000.0,
                1_000.0,
            )]
            .into_boxed_slice(),
        );
        let east_seam = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                20_000_000.0,
                -100_000.0,
                20_100_000.0,
                100_000.0,
            )]
            .into_boxed_slice(),
        );
        let west_seam = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                -20_100_000.0,
                -100_000.0,
                -20_000_000.0,
                100_000.0,
            )]
            .into_boxed_slice(),
        );
        let world = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                -20_100_000.0,
                -20_100_000.0,
                20_100_000.0,
                20_100_000.0,
            )]
            .into_boxed_slice(),
        );
        transform
            .coordinates
            .with_request(|held| {
                assert!(held.is_raw_web_mercator_forward());
                held.map_sample_xy(crate::geometry::Point::new_raw_xy(0.0, 90.0))
                    .unwrap_err();
                let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
                for (target, expected_empty) in [
                    (&requested, false),
                    (&east_seam, false),
                    (&west_seam, false),
                    (&world, false),
                    (&outside, true),
                ] {
                    let SelectedRegionSource::Spherical(mut seed) =
                        super::super::select_spherical_source(
                            Arc::clone(source),
                            CoordinateAxes::XY,
                            held,
                            FieldDemand::NodeAttributes,
                        )?
                    else {
                        unreachable!()
                    };
                    seed.requested_image = target;
                    let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                        seed,
                        &context,
                        transform.precision()?,
                        &mut ExpansionBudget::new("to_space", "bounded full output"),
                    )?
                    .proposal;
                    assert!(matches!(
                        plan.assignment.admission,
                        TargetAdmission::RegionalPlane { .. }
                    ));
                    assert_eq!(
                        matches!(&plan.assignment.layout.areal, ArealLayout::Empty),
                        expected_empty
                    );
                    assert!(std::ptr::eq(
                        plan.assignment.complex.source_catalog(),
                        original.catalog()
                    ));
                }
                let SelectedRegionSource::Spherical(mut seed) =
                    super::super::select_spherical_source(
                        Arc::clone(source),
                        CoordinateAxes::XY,
                        held,
                        FieldDemand::NodeAttributes,
                    )?
                else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let mut budget = ExpansionBudget::new("to_space", "bounded full output");
                budget.add(budget.remaining())?;
                let charged = budget.used();
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut budget,
                )?
                .proposal;
                assert_eq!(
                    budget.used(),
                    charged,
                    "source-only Full guards do not consume final publication records"
                );
                assert!(matches!(&plan.assignment.layout.areal,
                    ArealLayout::Boundaries(walks) if !walks.is_empty()));
                Ok(())
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::mercator(
        "EPSG:3857",
        [
            [-1_000_000.0, -1_000_000.0, 1_000_000.0, 1_000_000.0],
            [-20_000_000.0, -20_000_000.0, 20_000_000.0, 20_000_000.0],
        ],
        false
    )]
    #[case::north_polar(
        "EPSG:3413",
        [
            [-100_000.0, -100_000.0, 100_000.0, 100_000.0],
            [-1_000_000.0, -1_000_000.0, 1_000_000.0, 1_000_000.0],
        ],
        true
    )]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or CRS data")]
    fn bounded_full_supplies_a_tile_polygon_from_the_same_original(
        #[case] target_definition: &'static str,
        #[case] windows: [[f64; 4]; 2],
        #[case] includes_physical_pole: bool,
    ) {
        use crate::crs::SpaceCoordinateTransform;
        use crate::geometry::space_conversion::regions::{CanonicalRegion, select_region_source};
        use crate::geometry::tile_grid::TileGrid;

        let frame = crate::geographic::GeographicFrame::crs84();
        let source_space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static(target_definition)));
        let transform =
            SpaceCoordinateTransform::new(&source_space, target, TransformOptions::default())
                .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[Shape::Polygon(Polygon::full())],
            &mut ExpansionBudget::new("tile", "full source"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        for bounds in windows {
            let requested = RequestedImage::Bounded(
                vec![Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3])]
                    .into_boxed_slice(),
            );
            let precision =
                ConversionPrecision::Tile(Box::new(TileGrid::custom(bounds, 256).unwrap()));
            transform
                .with_request(|held| {
                    assert_eq!(
                        held.coordinate_spherical_seam_is_continuous()?,
                        includes_physical_pole,
                        "the physical polar seam closes; raw Mercator keeps distinct longitude banks",
                    );
                    if includes_physical_pole {
                        let normal = source.selected_support_enclosure()?.unwrap();
                        assert!(held.normal_sphere_source_box(normal).is_none());
                        let ingress = super::SourceObligations::envelope_bounds(
                            &crate::geometry::SourceEnvelope::NormalSphere(normal),
                            &SourceView::Native(Arc::clone(source)),
                            held,
                            &mut None,
                        )?.expect("the actual polar family lends a complete physical Full ingress");
                        assert!(
                            held.coordinate_source_cover(
                                ingress,
                                Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3]),
                            )?.is_some(),
                            "bounded Full restriction needs a preimage, not an admitted image of Full",
                        );
                    }
                    let context =
                        SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
                    let mut budget = ExpansionBudget::new("tile", "bounded full output");
                    let selected = select_region_source(
                        CoordinateAxes::XY,
                        CanonicalRegion::Spherical(Arc::clone(source)),
                        held,
                        FieldDemand::GridEligibility,
                        &context,
                        &precision,
                        &requested,
                        &mut budget,
                    )?;
                    let stage = selected.prepare_tile(&context, &precision, &requested, &mut budget)?;
                    assert!(matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                        "the selected Full image must admit");
                    let samples = stage.original_samples(&original)?;
                    assert!(original.catalog().paths.is_empty() && original.catalog().points.is_empty());
                    for location in &samples.locations {
                        let super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                            span, ..
                        } = location else {
                            panic!("source-free Full guards cannot manufacture original record receipts")
                        };
                        assert!(*span < source.span_count(),
                            "native correspondence names the immutable original construction");
                        assert!(source.source_ranges((*span as u32).wrapping_mul(2))?.is_empty());
                    }
                    assert!(samples.unresolved_roots.is_empty() && samples.unresolved_locations.is_empty());
                    let (stage, input) = stage.collect_polygons(&context, &mut budget)?;
                    let input =
                        input.expect("the finite source restriction bounds the Full member");
                    assert_eq!(input.polygons.len(), 1);
                    assert!(
                        input.polygons[0].rings.iter().any(|ring| !ring.is_empty()),
                        "the selected Full face supplies a tile-covering boundary"
                    );
                    let ConversionPrecision::Tile(grid) = &precision else {
                        unreachable!()
                    };
                    let routed = grid.prepare_coverage_paths(
                        input.polygons,
                        input.eligibility,
                        1,
                        &crate::geometry::ExactRational::zero(),
                        true,
                        true,
                        tile_grid::GridFeatureBudgets::Feature(&mut budget),
                    )?;
                    let first_window = !includes_physical_pole
                        && bounds.iter().zip(&windows[0]).all(|(&actual, &first)| {
                            crate::geometry::same_topological_coordinate(actual, first)
                        });
                    let stage = if first_window {
                        let mut exhausted = ExpansionBudget::new("tile", "final Full publication");
                        exhausted.add(exhausted.remaining())?;
                        let charged = exhausted.used();
                        let (stage, input) = stage.collect_polygons(&context, &mut exhausted)?;
                        assert_eq!(exhausted.used(), charged,
                            "collecting source guards is not final record publication");
                        let input = input.expect("the same source still supplies the Full member");
                        let published = grid.prepare_coverage_paths(
                            input.polygons, input.eligibility, 1,
                            &crate::geometry::ExactRational::zero(), true, true,
                            tile_grid::GridFeatureBudgets::Feature(&mut exhausted),
                        )?;
                        assert!(matches!(published.rows.as_slice(),
                            [(Some(Shape::Polygon(_)), false)]));
                        assert_eq!(exhausted.used(), charged,
                            "a nonperiodic zero-buffer route adds no buffer-driven image copies");
                        stage
                    } else {
                        stage
                    };
                    let _stage = stage.finish_polygon_fields(
                        &context,
                        &mut budget,
                        &input.bindings,
                        routed.visits.iter().map(|visit| {
                            (visit.path, visit, routed.visit_origin(visit))
                        }),
                    )?;
                    let [(Some(Shape::Polygon(polygon)), collapsed)] = routed.rows.as_slice()
                    else {
                        panic!("the finite tile is covered by one selected polygon");
                    };
                    assert!(!*collapsed);
                    let bounds = Shape::Polygon(polygon.clone())
                        .bounds()
                        .expect("the clipped tile polygon is nonempty");
                    assert_eq!(
                        [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
                        [0.0, 0.0, 256.0, 256.0]
                    );
                    Ok(())
                })
                .unwrap();
        }
    }
}
