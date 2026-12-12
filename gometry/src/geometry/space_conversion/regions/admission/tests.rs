//! Regional admission regressions for support, topology, and mapped output.

use super::*;
use crate::crs::TransformOptions;
use crate::crs::frame::{Frame, crs_arc_static};
use crate::geometry::space::{DirectedRegionAdmission, GeometryModel, Space};
use crate::geometry::space_conversion::SpaceShapeTransform;
use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
use crate::geometry::space_conversion::regions::source_preparation::{
    NativePreparation, PreparedSourceImage, prepare_source,
};
use crate::geometry::{ExpansionBudget, same_topological_coordinate as same_coordinate};

/// Request the declared NTF convention rather than historical EPSG rotation alternatives.
fn ntf_convention_options() -> crate::crs::TransformOptions {
    crate::crs::TransformOptions {
        authority: Some("PROJ".into()),
        allow_ballpark: Some(true),
        ..Default::default()
    }
}

#[rstest::rstest]
#[case::ordinary("east", "degree", "0.017453292519943295")]
#[case::reflected("west", "degree", "0.017453292519943295")]
#[case::scaled("east", "radian", "1")]
#[cfg_attr(miri, ignore = "Miri cannot resolve native Chart affine factories")]
fn chart_affine_source_admission_keeps_area_and_independent_fields(
    #[case] direction: &str,
    #[case] unit: &str,
    #[case] factor: &str,
) {
    use crate::geometry::ordinates::RequestProvenance;
    use crate::geometry::sources::OriginalScope;
    use crate::geometry::space_conversion::resolve_records;

    let source_space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
    let target = Space::new(
            Frame::Crs(format!(
                r#"GEOGCRS["Chart target",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],CS[ellipsoidal,2],AXIS["longitude",{direction},ORDER[1],ANGLEUNIT["{unit}",{factor}]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["{unit}",{factor}]]]"#
            ).into()),
            GeometryModel::Chart,
        ).unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION ZM(\
             POLYGON((0 0 11 101,2 0 13 103,0 2 17 107,0 0 11 101)),\
             LINESTRING(0 0 23 109,1 1 29 113))",
    )
    .unwrap();
    let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
    let original = OriginalSource::build_rows(
        transform.coordinates.source_domain(),
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::for_input("Chart affine admission", "original"),
    )
    .unwrap();
    let OriginalSource::Chart(source) = &original else {
        unreachable!()
    };
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(transform.coordinates.source_domain(), Some(&metric as &_));
    transform
            .coordinates
            .with_request(|held| {
                let SelectedRegionSource::ChartCut(seed) = select_chart_source(
                    Arc::clone(source),
                    shape.axes(),
                    held,
                    FieldDemand::GridEligibility,
                )?
                else {
                    unreachable!()
                };
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("Chart affine admission", "mapped records"),
                )?.proposal;
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::Chart { .. }
                ));
                assert!(matches!(&plan.assignment.layout.areal,
                ArealLayout::Boundaries(walks) if !walks.is_empty()));
                let source = &plan.assignment.complex;
                let mut rows = Vec::new();
                let mut inputs = Vec::new();
                let mut expected = Vec::new();
                for node in 0..source.node_count() {
                    let node = node as u32;
                    let mut row = source.request_nodes(&[node], shape.axes())?.pop().unwrap();
                    row.requests.retain(|request| {
                        OriginalScope::Polygon(0)
                            .includes_root(source.source_catalog(), request.root())
                            && request.provenance()
                                == RequestProvenance::Retained
                    });
                    if row.requests.is_empty() {
                        continue;
                    }
                    let mut samples = Vec::new();
                    source.visit_node_field_sources(node, &row.requests, |request, location| {
                        samples.push(super::super::output::FieldSample {
                            request: request.clone(),
                            location,
                        });
                        Ok(())
                    })?;
                    let point = samples
                        .first()
                        .expect("a retained original has its own input")
                        .location;
                    let expectation = match [point.x, point.y] {
                        [0.0, 0.0] => (Some(0), 11.0, 101.0),
                        [2.0, 0.0] => (Some(1), 13.0, 103.0),
                        [0.0, 2.0] => (Some(2), 17.0, 107.0),
                        _ => {
                            // Native noding retains original-edge bindings too,
                            // notably the line endpoint on the polygon diagonal.
                            // Retained provenance alone does not mean a vertex.
                            // Independent WGS84 first-fundamental-form quadratures
                            // supply each original edge's half-station field values.
                            // Latitude-varying Chart arclength is not affine in XY.
                            let (z, m) = match [point.x, point.y] {
                                [1.0, 0.0] => (12.0, 102.0),
                                [1.0, 1.0] => (15.000_149_253_967_285, 105.000_149_253_967_28),
                                [0.0, 1.0] => (13.999_990_826_250_84, 103.999_990_826_250_84),
                                _ => panic!("unlisted source-arclength station: ({}, {})", point.x, point.y),
                            };
                            for sample in &samples {
                                let request = &sample.request;
                                if request.parameter().is_zero() || request.parameter().is_one() {
                                    assert!(source.retained_endpoint_source(
                                        node, request.root(), request.parameter().is_one(),
                                    )?.is_none(),
                                    "a nonvertex input cannot spend another original's endpoint credit");
                                }
                            }
                            (None, z, m)
                        },
                    };
                    rows.push(row);
                    inputs.push(samples);
                    expected.push(expectation);
                }
                let values = resolve_records(
                    source.source_catalog(),
                    &rows,
                    &inputs,
                    held,
                    &context,
                )?;
                let mut seen = [false; 3];
                let mut interior = 0_usize;
                for (value, (vertex, expected_z, expected_m)) in values.into_iter().zip(expected) {
                    if let Some(vertex) = vertex {
                        assert_eq!(value.z_value(), Some(expected_z));
                        assert_eq!(value.m_value(), Some(expected_m));
                        seen[vertex] = true;
                    } else {
                        let z = value.z_value().expect("retained areal interior keeps Z duty");
                        let m = value.m_value().expect("retained areal interior keeps M duty");
                        approx::assert_abs_diff_eq!(z, expected_z, epsilon = 1e-10);
                        approx::assert_abs_diff_eq!(m, expected_m, epsilon = 1e-10);
                        approx::assert_abs_diff_eq!(m - z, 90.0, epsilon = 1e-12);
                        interior = interior.wrapping_add(1);
                    }
                }
                assert!(interior > 0, "the noded original-edge field binding remains eligible");
                assert_eq!(
                    seen, [true; 3],
                    "areal field duty survives independently of the extra-field directory"
                );
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                Ok(())
            })
            .unwrap();
}

#[rstest::rstest]
#[case::forward("LINESTRING(0 0,100 0)")]
#[case::reverse("LINESTRING(100 0,0 0)")]
#[cfg_attr(miri, ignore = "Miri cannot execute native Chart construction or PROJ")]
fn bounded_chart_horizon_retains_the_original_row_before_grid_staging(#[case] wkt: &str) {
    let source_space = Space::new(Frame::Crs("EPSG:4326".into()), GeometryModel::Chart).unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        Space::planar(Frame::Crs(
            "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs".into(),
        )),
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt(wkt).unwrap();
    let domain = transform.coordinates.source_domain();
    let original = OriginalSource::build_rows(
        domain,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Chart(source) = &original else {
        unreachable!()
    };
    let requested = RequestedImage::Bounded(
        vec![Bounds::new_raw(
            -100_000.0, -100_000.0, 100_000.0, 100_000.0,
        )]
        .into_boxed_slice(),
    );
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(domain, Some(&metric as &_));
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::ChartCut(mut seed) = select_chart_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            seed.requested_image = &requested;
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "generated output"),
            )?
            .proposal;
            assert_eq!(
                plan.assignment.layout.lines.len(),
                1,
                "the visible source interval remains selected"
            );
            assert_eq!(plan.assignment.recipients.rows.len(), 1);
            assert_eq!(
                plan.assignment.recipients.rows[0].layout.lines.len(),
                1,
                "original recipient support survives the same native restriction"
            );
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            let mut source_x = plan.assignment.layout.lines[0]
                .nodes(&plan.assignment.complex)
                .map(|node| {
                    plan.assignment
                        .complex
                        .site_sampler(node)
                        .sample_xy()
                        .map(|point| point.x)
                })
                .collect::<Result<Vec<_>>>()?;
            source_x.sort_unstable_by(f64::total_cmp);
            assert_eq!(source_x[0], 0.0);
            assert!(
                source_x.last().is_some_and(|&x| x > 0.0 && x < 2.0),
                "the native horizon endpoint is removed before target staging"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native source or CRS geometry")]
fn conditional_angular_envelope_is_an_ingress_cover_not_domain_admission() {
    let source_space = Space::new(
        Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        Space::planar(Frame::Crs("+proj=laea +R=6371000 +type=crs".into())),
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        transform.coordinates.source_domain(),
        &[crate::geometry::Shape::Polygon(
            crate::geometry::Polygon::full(),
        )],
        &mut ExpansionBudget::new("to_space", "conditional angular source"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = &original else {
        unreachable!()
    };
    let source = SourceView::Native(Arc::clone(source));
    let normal = [
        -std::f64::consts::PI,
        -std::f64::consts::FRAC_PI_2,
        std::f64::consts::PI,
        std::f64::consts::FRAC_PI_2,
    ];
    transform
        .coordinates
        .with_request(|held| {
            assert!(held.normal_sphere_source_box(normal).is_none());
            let bounds = SourceObligations::envelope_bounds(
                &SourceEnvelope::NormalSphere(normal),
                &source,
                held,
                &mut None,
            )?
            .expect("the actual conditional family supplies a complete input sheet");
            assert_eq!(
                held.angular_normal_source_box(normal),
                Some(bounds),
                "the current sampler's checked ingress is the native loan's sheet"
            );
            let domain = held
                .selected_map_domain([(bounds, None)], crate::crs::CoordinateMapUse::Geometry)?
                .expect("the same held family owns this conditional source domain");
            assert!(!domain.requirements()?.is_empty());
            assert!(
                held.coordinate_box_regularity(bounds)?.is_none(),
                "an outer Full cover cannot erase the excluded source primitive"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::bounded("POLYGON((0 0,1 1,0 2,0 0))", true)]
#[case::complement("POLYGON((0 0,0 2,1 1,0 0))", false)]
#[case::seam("POLYGON((179 0,-179 0,-179 1,179 1,179 0))", false)]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical geometry")]
fn selected_spherical_bank_requires_exterior_and_literal_support(
    #[case] wkt: &str,
    #[case] ordinary: bool,
) {
    use crate::Shape;
    use crate::geometry::types::SurfaceSide;

    let frame = crate::geographic::GeographicFrame::crs84();
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        unreachable!();
    };
    let polygon = Shape::Polygon(polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap());
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(frame),
        &[polygon],
        &mut ExpansionBudget::new("selected bank", "original"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = original else {
        unreachable!();
    };
    let selection = source.row_support().scope(None).selection();
    let bank = spherical_selected_bank(source.as_ref(), &source, &selection).unwrap();
    assert_eq!(bank.is_some(), ordinary);
    if let Some(bank) = bank {
        assert!(bank.minx() <= 0.0 && bank.maxx() >= 1.0);
        assert!(bank.miny() <= 0.0 && bank.maxy() >= 2.0);
        assert!(bank.maxx() - bank.minx() < 8.0);
    }
}

#[rstest::rstest]
#[case::mollweide("+proj=moll +R=6371000 +type=crs")]
#[case::laea("+proj=laea +R=6371000 +type=crs")]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn ordinary_native_projection_rectangles_require_completed_source_admission(#[case] target: &str) {
    let source_space = Space::planar(Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()));
    let shape = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        Space::planar(Frame::Crs(target.into())),
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "generated output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Plane { .. } | TargetAdmission::RegionalPlane { .. }
            ));
            assert!(matches!(
                plan.assignment.layout.areal,
                ArealLayout::Boundaries(_)
            ));
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            Ok(())
        })
        .unwrap_or_else(|error| panic!("ordinary {target} rectangle must prepare: {error}"));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native Mollweide or execute PROJ")]
fn forward_source_partition_bounds_native_work_before_target_staging() {
    let source_space = Space::planar(Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()));
    let target = Space::planar(Frame::Crs("+proj=moll +R=6371000 +type=crs".into()));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt("POLYGON((-30 -30,30 -30,30 30,-30 30,-30 -30))").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!();
    };
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!();
            };
            let obligations = SourceObligations::new(&original, source.conversion_selection())?;
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let mut accounts = ExpansionBudget::new("to_space", "generated output");
            let before = accounts.used();
            let mut probes = observed::AdmissionProbes::new(held);
            let targets = [Bounds::new_raw(-10_000.0, -10_000.0, 10_000.0, 10_000.0)];
            let Some(SourceAdmission::Reinspect { replacement }) = obligations
                .try_forward_native_windows(
                    RegionAdmissionInput {
                        source: &seed.complex,
                        layout: &seed.layout,
                        reference: &seed.reference,
                        fields: None,
                    },
                    held,
                    &targets,
                    &mut |native, windows| {
                        native.prepare_source_windows(
                            windows,
                            CoordinateAxes::XY,
                            &context,
                            transform.precision()?,
                            &mut accounts,
                        )
                    },
                    &mut probes,
                )?
            else {
                panic!("a regular forward family must choose a bounded actual source region");
            };
            assert_eq!(
                accounts.used(),
                before,
                "rejected source cells and cover queries are not fictitious generated output"
            );
            let restricted = replacement.build(
                seed.complex,
                shape.axes(),
                &context,
                transform.precision()?,
                &mut accounts,
            )?;
            assert!(std::ptr::eq(
                restricted.source_catalog(),
                original.catalog()
            ));
            assert!(
                !matches!(restricted.selected_layout().areal, ArealLayout::Empty),
                "the selected native region survives rather than becoming an empty answer"
            );
            let mut bounds = [
                f64::INFINITY,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NEG_INFINITY,
            ];
            for node in 0..restricted.node_count() {
                let point = restricted.site_sampler(node as u32).sample_xy()?;
                bounds[0] = bounds[0].min(point.x);
                bounds[1] = bounds[1].min(point.y);
                bounds[2] = bounds[2].max(point.x);
                bounds[3] = bounds[3].max(point.y);
                assert!(
                    point.x.abs() < 1.0 && point.y.abs() < 1.0,
                    "remote source support must be removed before target tessellation"
                );
            }
            assert!(
                bounds[0] < 0.0 && bounds[1] < 0.0 && bounds[2] > 0.0 && bounds[3] > 0.0,
                "the retained source collar includes every side of the requested native region"
            );
            assert_eq!(accounts.used(), before);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn identical_spherical_full_uses_the_actual_undivided_source_face() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        source_space.clone(),
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(frame),
        &[crate::geometry::Shape::Polygon(
            crate::geometry::Polygon::full(),
        )],
        &mut ExpansionBudget::new("to_space", "full source"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            assert!(held.is_coordinate_identity());
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            assert!(matches!(&seed.layout.areal, ArealLayout::Full));
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "full output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Spherical {
                    anchor: MappedGeographicReference::Undivided {
                        map_reversed: false
                    },
                    ..
                }
            ));
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Full));
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn nonidentity_full_surface_uses_the_physical_surface_proof() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4807")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4275")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target_space,
        ntf_convention_options(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            assert!(!held.is_coordinate_identity());
            let proof = held
                .coordinate_surface_regularity()?
                .expect("the complete longitude and unit walk is a surface bijection");
            assert!(!proof.reversed()?);
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[crate::geometry::Shape::Polygon(
                    crate::geometry::Polygon::full(),
                )],
                &mut ExpansionBudget::new("to_space", "nonidentity full source"),
            )?;
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let requested = RequestedImage::Whole;
            let SelectedRegionSource::Spherical(seed) = super::super::select_region_source(
                CoordinateAxes::XY,
                original,
                held,
                FieldDemand::NodeAttributes,
                &context,
                transform.precision()?,
                &requested,
                &mut ExpansionBudget::new("to_space", "nonidentity full selection"),
            )?
            else {
                unreachable!()
            };
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "nonidentity full output"),
            )?
            .proposal;
            assert!(matches!(
                &plan.assignment.admission,
                TargetAdmission::Spherical {
                    anchor: MappedGeographicReference::Undivided {
                        map_reversed: false
                    },
                    ..
                }
            ));
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Full));
            assert!(matches!(
                plan.assignment.admission.admit_native(
                    &[],
                    &[],
                    &[],
                    &plan.assignment.reference
                )?,
                super::super::MappedAttempt::Admitted(_)
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
fn source_interval_qualification_keeps_both_unqualified_children() {
    use super::super::source_location::SourceSampleParameter;
    use crate::geometry::ExactRational;

    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[crate::io::parse_wkt("LINESTRING(10 20,11 21)").unwrap()],
        &mut ExpansionBudget::new("source intervals", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = original else {
        unreachable!()
    };
    let limits = [
        SourceSampleParameter::endpoint(false, ExactRational::zero()),
        SourceSampleParameter::endpoint(true, ExactRational::one()),
    ];
    // This local owner can qualify complete boxes up to one quarter of
    // the original extent. Neither first-half box is yet sufficient.
    let mut covers = refine_source_interval_covers(
        &source,
        0,
        super::super::SpanSampling::Native,
        limits.clone(),
        |bounds| Ok((bounds.maxx() - bounds.minx()).max(bounds.maxy() - bounds.miny()) < 0.26),
    )
    .unwrap()
    .expect("both source siblings can make further complete progress");
    assert!(
        covers.len() > 2,
        "the first split must not terminate the source work"
    );
    covers.sort_unstable_by(|a, b| a.minx().total_cmp(&b.minx()));
    assert!(covers[0].minx() <= 10.0);
    let mut end = 10.0_f64;
    for cover in covers {
        assert!(
            cover.minx() <= end,
            "no unqualified source interval disappears"
        );
        assert!(cover.minx() > 9.99 && cover.maxx() < 11.01);
        assert!(cover.miny() > 19.99 && cover.maxy() < 21.01);
        end = end.max(cover.maxx());
    }
    assert!(end >= 11.0, "the complete original interval survives");
    assert!(
        refine_source_interval_covers(
            &source,
            0,
            super::super::SpanSampling::Native,
            limits,
            |_| Ok(false),
        )
        .unwrap()
        .is_none(),
        "refinement does not manufacture an unavailable local law"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn spherical_line_uses_source_recipe_intervals_for_a_planar_bank() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let shape = crate::io::parse_wkt("LINESTRING(-80 10,0 -30)").unwrap();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("to_space", "spherical source intervals"),
            )?;
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let requested = RequestedImage::Whole;
            let SelectedRegionSource::Spherical(seed) = super::super::select_region_source(
                CoordinateAxes::XY,
                original,
                held,
                FieldDemand::NodeAttributes,
                &context,
                transform.precision()?,
                &requested,
                &mut ExpansionBudget::new("to_space", "spherical interval selection"),
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the nonidentity source requires admission");
            };
            assert!(
                obligations
                    .try_regular(&seed.complex, &seed.layout, held)?
                    .is_none(),
                "the source-coordinate hull crosses the Gnomonic horizon"
            );
            assert!(matches!(
                obligations.try_regular_source_intervals(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                )?,
                Some(TargetAdmission::RegionalPlane { .. })
            ));
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "spherical source output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::RegionalPlane { .. }
            ));
            assert_eq!(plan.assignment.layout.lines.len(), 1);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn spherical_line_demands_refine_to_actual_source_uses() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let shape =
                crate::io::parse_wkt("MULTILINESTRING((-50 30,-49 31),(30 10,31 11))").unwrap();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("to_space", "spherical demand source"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the selected source still needs admission");
            };
            let directory = obligations
                .angular_geometry_uses(&seed.complex, held)?
                .expect("actual selected source recipes have finite covers");
            let AngularBasis::Aggregate {
                bounds: aggregate, ..
            } = directory.basis
            else {
                panic!("this source has one aggregate");
            };
            let uses = &directory.uses;
            for (x, y) in [(-50.0, 30.0), (-49.0, 31.0), (30.0, 10.0), (31.0, 11.0)] {
                assert!(uses.iter().any(|source_use| {
                    let bounds = source_use.bounds;
                    bounds.minx() <= x
                        && x <= bounds.maxx()
                        && bounds.miny() <= y
                        && y <= bounds.maxy()
                }));
            }
            let children = uses
                .iter()
                .filter_map(|source_use| intersect_bounds(source_use.bounds, aggregate))
                .collect::<Vec<_>>();
            assert!(!children.is_empty());
            assert!(!children.contains(&aggregate));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn angular_interval_advances_only_with_actual_target_evidence() {
    for (source_crs, target_crs, geographic_target, expected_progress) in [
        ("OGC:CRS84", "OGC:CRS84", false, true),
        ("OGC:CRS84", "OGC:CRS84", true, true),
        // A real unresolved time lane cannot supply target transport;
        // geographic identity now has a genuine coordinate cover.
        ("EPSG:9000", "EPSG:8999", true, false),
    ] {
        let source_space =
            Space::new(Frame::Crs(source_crs.into()), GeometryModel::Spherical).unwrap();
        let target = Space::new(
            Frame::Crs(target_crs.into()),
            if geographic_target {
                GeometryModel::Spherical
            } else {
                GeometryModel::Planar
            },
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        transform
            .coordinates
            .with_request(|held| {
                if !expected_progress {
                    let mut unresolved_time = false;
                    held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                        unresolved_time |= stage.invocation_context()?.is_some_and(|context| {
                            context.requires_input_time && context.coordinate_epoch.is_none()
                        });
                        Ok(())
                    })?;
                    assert!(
                        unresolved_time,
                        "the negative control retains actual missing native time"
                    );
                }
                let shape = crate::io::parse_wkt("LINESTRING(-50 30,30 10)").unwrap();
                let original = OriginalSource::build_rows(
                    held.source_domain(),
                    &[shape],
                    &mut ExpansionBudget::new("to_space", "angular interval source"),
                )?;
                let OriginalSource::Spherical(source) = &original else {
                    unreachable!()
                };
                let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                    Arc::clone(source),
                    CoordinateAxes::XY,
                    held,
                    FieldDemand::NodeAttributes,
                )?
                else {
                    unreachable!()
                };
                let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                    panic!("the source uses the regular admission path");
                };
                let directory = obligations
                    .angular_geometry_uses(&seed.complex, held)?
                    .expect("the actual selected source intervals have finite covers");
                let index = directory
                    .uses
                    .iter()
                    .position(|source_use| source_use.interval.is_some())
                    .expect("the selected line retains a source span");
                let bounds = directory.uses[index].bounds;
                let run = CoverRun {
                    piece: DemandPiece {
                        role: DemandRole::Geometry,
                        ordinal: 0,
                        bounds,
                    },
                    targets: 0..3,
                    angular: Some(index),
                };
                let before = directory.uses.len();
                let mut work = BoundedDemandWork {
                    pieces: Vec::new(),
                    angular_uses: AngularPreparation::Ready(directory),
                    targets: vec![Bounds::new_raw(-180.0, -90.0, 180.0, 90.0); 3],
                    next_piece: 0,
                    next_target: 0,
                    refinements: Vec::new(),
                    unresolved: Vec::new(),
                    stalled: Vec::new(),
                    windows: BTreeSet::new(),
                };
                assert_eq!(
                    work.refine_angular_source_use(&seed.complex, held, &run)?,
                    expected_progress
                );
                if expected_progress {
                    assert!(!work.windows.is_empty());
                } else {
                    assert!(work.windows.is_empty());
                    assert!(work.refinements.is_empty());
                    assert!(work.stalled.is_empty());
                    let AngularPreparation::Ready(directory) = &work.angular_uses else {
                        panic!("the unchanged work retains its source-use directory");
                    };
                    assert_eq!(directory.uses.len(), before);
                    let targets = work.targets.clone();
                    let mut pending = vec![PendingDemand::StalledSourceCovers {
                        tasks: vec![run],
                        remaining: work,
                    }];
                    let resumed = BoundedDemandWork::resume_field_work(&mut pending, &targets);
                    let AngularPreparation::Ready(directory) = &resumed.angular_uses else {
                        panic!("resumed field work retains the angular source directory");
                    };
                    assert_eq!(directory.uses.len(), before);
                    assert_eq!(resumed.stalled.len(), 1);
                    assert_eq!(resumed.stalled[0].angular, Some(index));
                    assert!(pending.is_empty());
                }
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native geographic or PROJ data")]
fn chart_line_demands_refine_to_actual_source_uses() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Chart,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let shape = crate::io::parse_wkt("LINESTRING(-50 30,-49 31,30 10,31 11)").unwrap();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("to_space", "chart demand source"),
            )?;
            let OriginalSource::Chart(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::ChartCut(seed) = select_chart_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the selected source still needs admission");
            };
            let directory = obligations
                .angular_geometry_uses(&seed.complex, held)?
                .expect("actual selected chart recipes have finite covers");
            let AngularBasis::Aggregate {
                bounds: aggregate, ..
            } = directory.basis
            else {
                panic!("this source has one aggregate");
            };
            let uses = &directory.uses;
            for (x, y) in [(-50.0, 30.0), (-49.0, 31.0), (30.0, 10.0), (31.0, 11.0)] {
                assert!(uses.iter().any(|source_use| {
                    let bounds = source_use.bounds;
                    bounds.minx() <= x
                        && x <= bounds.maxx()
                        && bounds.miny() <= y
                        && y <= bounds.maxy()
                }));
            }
            let children = uses
                .iter()
                .filter_map(|source_use| intersect_bounds(source_use.bounds, aggregate))
                .collect::<Vec<_>>();
            assert!(!children.is_empty());
            assert!(!children.contains(&aggregate));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn spherical_line_recovers_an_unavailable_aggregate_from_source_uses() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=180 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let shape = crate::io::parse_wkt("LINESTRING(170 10,-170 10)").unwrap();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("to_space", "seam line source"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the selected source still needs admission");
            };
            let SourceObligations::Inspect { selection, .. } = obligations else {
                unreachable!()
            };
            // The current native producer may already provide a finite
            // aggregate. Exercise the supported unavailable-aggregate
            // input explicitly, retaining this actual selected source.
            let obligations = SourceObligations::Inspect {
                support: vec![SourceEnvelope::Unbounded],
                selection: CellSelection {
                    faces: selection.faces.clone(),
                    spans: selection.spans.clone(),
                    nodes: selection.nodes.clone(),
                },
            };
            let mut pieces = Vec::new();
            let mut pending = Vec::new();
            obligations.append_geometry_demands(&seed.complex, held, &mut pieces, &mut pending)?;
            assert!(matches!(pending.as_slice(), [
                PendingDemand::CurrentGeometryCover(Some(0))
            ]));
            let recovered = obligations
                .recover_angular_geometry_demands(&seed.complex, held, &mut pieces, &mut pending)?
                .expect("the actual selected uses recover the missing aggregate");
            assert!(pending.is_empty());
            assert!(!pieces.is_empty());
            assert_eq!(recovered.len(), pieces.len());
            for (x, y) in [(170.0, 10.0), (-170.0, 10.0)] {
                assert!(pieces.iter().any(|piece| {
                    matches!(piece.role, DemandRole::Geometry)
                        && piece.bounds.minx() <= x
                        && x <= piece.bounds.maxx()
                        && piece.bounds.miny() <= y
                        && y <= piece.bounds.maxy()
                }));
            }
            let first = pieces[0];
            assert!(recovered[0].interval.is_some());
            let mut work = BoundedDemandWork {
                pieces: vec![first],
                angular_uses: AngularPreparation::Ready(AngularUses {
                    basis: AngularBasis::Recovered,
                    uses: recovered,
                }),
                targets: vec![Bounds::new_raw(-1e6, -1e6, 1e6, 1e6)],
                next_piece: 0,
                next_target: 0,
                refinements: Vec::new(),
                unresolved: Vec::new(),
                stalled: Vec::new(),
                windows: BTreeSet::new(),
            };
            assert!(matches!(work.advance(held)?, CoverStep::Advanced));
            assert!(
                work.refinements
                    .iter()
                    .chain(&work.unresolved)
                    .all(|run| run.angular == Some(0))
            );
            let AngularPreparation::Ready(directory) = &work.angular_uses else {
                panic!("the current bounded work retains its source recipes");
            };
            assert!(matches!(directory.basis, AngularBasis::Recovered));
            assert!(directory.uses[0].interval.is_some());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical construction")]
fn split_field_demand_covers_actual_spherical_recipe() {
    use super::super::sampling::SourceSiteSampler as _;
    use super::super::source_location::SourceSampleParameter;
    use super::super::source_placement::SourceInterior;

    let shape = crate::io::parse_wkt("POLYGON Z((1 10 1,5 10 2,3 5 3,1 10 1))").unwrap();
    let shape = DirectedRegionAdmission::default()
        .admit(&shape)
        .expect("field fixtures declare their directed source side");
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[shape],
        &mut ExpansionBudget::new("to_space", "split field source"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    let source: SourceView<_> = SourceView::Native(source);
    let span = (0..source.span_count())
        .find(|&span| {
            source
                .source_intervals((span as u32).wrapping_mul(2))
                .unwrap()
                .iter()
                .any(|(root, _)| source.source_catalog().source_polygon(*root) == Some(0))
        })
        .expect("the polygon retains a field-bearing source span");
    let node = source.span_endpoint(span, false);
    let mut pending = vec![
        PendingDemand::CurrentFieldSpan { span, polygon: 0 },
        PendingDemand::CurrentFieldPoint { node, polygon: 0 },
        PendingDemand::CurrentFieldSpan { span, polygon: 0 },
    ];
    let mut pieces = Vec::new();
    SourceObligations::refine_missing_field_spans(&source, &mut pieces, &mut pending).unwrap();
    assert!(matches!(
        pending.as_slice(),
        [PendingDemand::CurrentFieldPoint { node: retained, polygon: 0 }] if *retained == node
    ));
    assert_eq!(pieces.len(), 2, "one source split for the shared span");
    let dart = (span as u32).wrapping_mul(2);
    let primary = super::super::source_span_primary(&source, dart).unwrap();
    let (sampling, [first, last]) =
        super::super::source_span_sampling(&source, dart, primary).unwrap();
    let first = SourceSampleParameter::endpoint(false, first);
    let last = SourceSampleParameter::endpoint(true, last);
    let SourceInterior::Station(middle) = source
        .source_interval_station(
            dart,
            sampling,
            [&first, &last],
            &crate::geometry::ExactRational::from_f64(0.5),
        )
        .unwrap()
    else {
        panic!("the actual spherical source span has an interior station");
    };
    for parameter in [&first, &middle, &last] {
        let point = source
            .parameter_sampler(span, sampling, parameter)
            .sample_xy()
            .unwrap();
        assert!(
            pieces
                .iter()
                .any(|piece| point_in_bounds(point, piece.bounds))
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn spherical_selected_span_propagates_a_native_interior_failure() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=laea +ellps=WGS84 +lat_0=20 +lon_0=30 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let shape = crate::io::parse_wkt("LINESTRING(-150 -10,-150 -30)").unwrap();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("to_space", "spherical selected span"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            for latitude in [-10.0, -30.0] {
                held.observe_source_execution(crate::geometry::Point::new_raw_xy(
                    -150.0, latitude,
                ))?
                .outcome()
                .unwrap();
            }
            let layout = source.selected_layout();
            let source: SourceView<_> = SourceView::Native(Arc::clone(source));
            assert!(
                observe_required_span_interiors(
                    &source,
                    &layout,
                    &mut observed::AdmissionProbes::new(held),
                )
                .is_err(),
                "the actual selected arc reaches the LAEA antipode"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn full_surface_propagates_a_selected_gnomonic_interior_failure() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let TopologyDomain::Spherical(frame) = held.source_domain() else {
                unreachable!()
            };
            let point = frame
                .point_from_geodesic(crate::geometry::Point::new_raw_xy(-135.0, 0.0))
                .unwrap();
            let expected = held
                .observe_source_execution(point)?
                .into_outcome()
                .expect_err("the selected point lies behind the Gnomonic horizon")
                .to_string();
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &[crate::geometry::Shape::Polygon(
                    crate::geometry::Polygon::full(),
                )],
                &mut ExpansionBudget::new("to_space", "full Gnomonic source"),
            )?;
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let requested = RequestedImage::Whole;
            let SelectedRegionSource::Spherical(seed) = super::super::select_region_source(
                CoordinateAxes::XY,
                original,
                held,
                FieldDemand::NodeAttributes,
                &context,
                transform.precision()?,
                &requested,
                &mut ExpansionBudget::new("to_space", "full Gnomonic selection"),
            )?
            else {
                unreachable!()
            };
            let result = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "full Gnomonic output"),
            );
            let Err(error) = result else {
                panic!("the selected native failure must propagate");
            };
            assert_eq!(error.to_string(), expected);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn spherical_line_and_point_use_geographic_source_observations() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4807")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4275")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target_space,
        ntf_convention_options(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let rows = [
                crate::io::parse_wkt("LINESTRING(1 1,2 2)").unwrap(),
                crate::io::parse_wkt("POINT(3 2)").unwrap(),
            ];
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &rows,
                &mut ExpansionBudget::new("to_space", "spherical geographic uses"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the nonidentity source requires admission");
            };
            assert!(matches!(
                obligations.try_geographic_source_support(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                )?,
                Some(TargetAdmission::Spherical { .. })
            ));
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "spherical geographic output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Spherical { .. }
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn nonidentity_full_surface_qualifies_additional_line_and_point_uses() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4807")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4275")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target_space,
        ntf_convention_options(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let rows = [
                crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
                crate::io::parse_wkt("LINESTRING(0 0,1 1)").unwrap(),
                crate::io::parse_wkt("POINT(2 1)").unwrap(),
            ];
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &rows,
                &mut ExpansionBudget::new("to_space", "full with independent uses"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            assert!(seed.complex.node_count() > 0);
            assert!(seed.complex.span_count() > 0);
            assert!(seed.reference.is_undivided());
            assert!(full_surface_uses_defined(
                &seed.complex,
                &seed.reference,
                held,
                (!seed.recipients.fields.is_empty()).then_some(&seed.recipients.fields),
            )?);
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "full with independent output"),
            )?
            .proposal;
            assert!(matches!(
                &plan.assignment.admission,
                TargetAdmission::Spherical {
                    anchor: MappedGeographicReference::Undivided {
                        map_reversed: false
                    },
                    ..
                }
            ));
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Full));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn geographic_field_uses_preserve_literal_input_sheets() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4807")));
    let target_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4275")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target_space,
        ntf_convention_options(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            // The literal grad input reaches the actual longitude rotation,
            // whose inverse finalization wraps it. Preserve that original
            // record rather than imposing a principal-sheet prerequisite.
            let literal = held.observe_sample(crate::geometry::Point::new_raw_xy(300.0, 1.0))?;
            assert!(literal.mapped().x.is_finite() && literal.mapped().y.is_finite());
            for wkt in [
                "POLYGON Z((-10 -10 7,-9 -10 7,-9 -9 7,-10 -9 7,-10 -10 7),\
                     (1 1 3,2 1 3,2 2 3,1 2 3,1 1 3))",
                "POLYGON Z((-10 -10 7,-9 -10 7,-9 -9 7,-10 -9 7,-10 -10 7),\
                     (-0 1 3,1 1 3,1 2 3,-0 2 3,-0 1 3))",
                "POLYGON Z((-10 -10 7,-9 -10 7,-9 -9 7,-10 -9 7,-10 -10 7),\
                     (300 1 3,301 1 3,301 2 3,300 2 3,300 1 3))",
            ] {
                let shape = crate::io::parse_wkt(wkt).unwrap();
                let original = OriginalSource::build_rows(
                    TopologyDomain::Cartesian,
                    &[shape],
                    &mut ExpansionBudget::new("to_space", "geographic field input"),
                )?;
                let OriginalSource::Planar(source) = &original else {
                    unreachable!()
                };
                let SelectedRegionSource::Planar(seed) = select_planar_source(
                    Arc::clone(source),
                    CoordinateAxes::XYZ,
                    held,
                    FieldDemand::GridEligibility,
                )?
                else {
                    unreachable!()
                };
                assert!(!seed.recipients.fields.is_empty());
                assert!(geographic_fields_defined(
                    &seed.complex,
                    held,
                    &seed.recipients.fields
                )?);
                assert!(fields_defined(
                    &seed.complex,
                    held,
                    &seed.recipients.fields
                )?);
                let context =
                    SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "geographic field output"),
                )?
                .proposal;
                assert!(!plan.assignment.recipients.fields.is_empty());
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::Spherical { .. }
                ));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native geographic or PROJ data")]
fn nonidentity_full_surface_keeps_an_independent_z_carrier() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4807")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target_space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4275")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target_space,
        ntf_convention_options(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let rows = [
                crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
                crate::io::parse_wkt("POLYGON Z((1 1 3,1 2 4,1 1 3,1 1 3))").unwrap(),
            ];
            let rows = DirectedRegionAdmission::default()
                .admit_shapes(&rows, |_| true)
                .expect("the residual field polygon receives its first selected side");
            let original = OriginalSource::build_rows(
                held.source_domain(),
                &rows,
                &mut ExpansionBudget::new("to_space", "full with field source"),
            )?;
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XYZ,
                held,
                FieldDemand::GridEligibility,
            )?
            else {
                unreachable!()
            };
            assert!(!seed.recipients.fields.is_empty());
            assert!(geographic_fields_defined(
                &seed.complex,
                held,
                &seed.recipients.fields
            )?);
            assert!(seed.reference.is_undivided());
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "full with field output"),
            )?
            .proposal;
            assert!(!plan.assignment.recipients.fields.is_empty());
            assert!(matches!(
                &plan.assignment.admission,
                TargetAdmission::Spherical {
                    anchor: MappedGeographicReference::Undivided { .. },
                    ..
                }
            ));
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Full));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn disconnected_lines_use_authentic_geographic_piece_observations() {
    let shape = crate::io::parse_wkt(
        "MULTILINESTRING((-0.1000001 0.5,-0.0999999 0.5),\
             (1.9999999 1.1,2.0000001 1.1))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "disconnected geographic source"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let source_space = Space::planar(Frame::Crs("+proj=gnom +R=1 +lat_0=45 +type=crs".into()));
    let target = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the nonidentity source requires admission");
            };
            assert!(
                obligations
                    .try_regular(&seed.complex, &seed.layout, held)?
                    .is_none(),
                "the discarded source hull includes the projected pole"
            );
            assert!(matches!(
                obligations.try_geographic_source_support(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                )?,
                Some(TargetAdmission::Spherical { .. })
            ));
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "disconnected geographic output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Spherical { .. }
            ));
            assert_eq!(plan.assignment.layout.lines.len(), 2);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn disconnected_faces_use_complete_geographic_boundary_covers() {
    let shape = crate::io::parse_wkt(
        "MULTIPOLYGON(\
             ((-0.1000001 0.4999999,-0.0999999 0.4999999,-0.0999999 0.5000001,\
             -0.1000001 0.5000001,-0.1000001 0.4999999)),\
             ((1.9999999 1.0999999,2.0000001 1.0999999,2.0000001 1.1000001,\
             1.9999999 1.1000001,1.9999999 1.0999999)))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "disconnected geographic faces"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let source_space = Space::planar(Frame::Crs("+proj=gnom +R=1 +lat_0=45 +type=crs".into()));
    let target = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let RequestedAdmission::Deferred(obligations) = &seed.admission else {
                panic!("the nonidentity source requires admission");
            };
            assert!(
                obligations
                    .try_regular(&seed.complex, &seed.layout, held)?
                    .is_none()
            );
            assert!(matches!(
                obligations.try_geographic_source_support(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                )?,
                Some(TargetAdmission::Spherical { .. })
            ));
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "disconnected geographic output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Spherical { .. }
            ));
            assert!(matches!(
                &plan.assignment.layout.areal,
                ArealLayout::Boundaries(walks) if walks.len() == 2
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn full_union_retains_independent_polygon_walls_and_fields() {
    let crs = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let source = Space::new(crs.clone(), GeometryModel::Spherical).unwrap();
    let target = Space::new(crs, GeometryModel::Chart).unwrap();
    let transform =
        SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
            .unwrap();
    let polygon =
        crate::io::parse_wkt("POLYGON ZM((0 0 11 23,2 0 11 23,2 2 11 23,0 2 11 23,0 0 11 23))")
            .unwrap();
    let shape = crate::geometry::Shape::geometry_collection(vec![
        crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
        polygon,
    ])
    .unwrap();
    let shape = DirectedRegionAdmission::default()
        .admit(&shape)
        .expect("the independent counterclockwise polygon selects its left region");
    let converted = transform.transform(&shape).unwrap();
    let crate::geometry::Shape::GeometryCollection(collection) = converted else {
        panic!("the independently retained members remain a collection");
    };
    let [
        crate::geometry::Shape::Polygon(full),
        crate::geometry::Shape::Polygon(polygon),
    ] = collection.as_slice()
    else {
        panic!("Full and the polygon retain their original member identities");
    };
    assert!(full.is_full());
    let shell = polygon
        .shell()
        .expect("the independent polygon retains its finite shell");
    let points = shell.coords().iter().collect::<Vec<_>>();
    assert!(points.len() >= 4);
    assert!(
        points
            .iter()
            .all(|point| point.z() == Some(11.0) && point.m() == Some(23.0)),
        "the polygon's own original Z and M survive beside the Full union"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native spherical or PROJ data")]
fn full_spherical_identity_keeps_full_chart_face() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let crs = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let source_space = Space::new(crs.clone(), GeometryModel::Spherical).unwrap();
    let target = Space::new(crs, GeometryModel::Chart).unwrap();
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
        &[crate::geometry::Shape::Polygon(
            crate::geometry::Polygon::full(),
        )],
        &mut ExpansionBudget::new("to_space", "full source"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            assert!(held.is_coordinate_identity());
            let SelectedRegionSource::Spherical(seed) = select_spherical_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::new(held.source_domain(), None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "full chart output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Chart {
                    anchor: MappedGeographicReference::Undivided {
                        map_reversed: false
                    },
                    ..
                }
            ));
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Full));
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn empty_selected_source_does_not_execute_canceled_invalid_geometry() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt(
        "POLYGON((119 -1,121 -1,121 1,119 1,119 -1),\
             (119 -1,121 -1,121 1,119 1,119 -1))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "canceled source"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                CoordinateAxes::XY,
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            assert!(seed.layout.points.is_empty() && seed.layout.lines.is_empty());
            assert!(matches!(&seed.layout.areal, ArealLayout::Empty));
            observe_required_span_interiors(
                &seed.complex,
                &seed.layout,
                &mut observed::AdmissionProbes::new(held),
            )?;
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            assert!(matches!(
                admit_requested(
                    RequestedAdmission::Known(TargetAdmission::RegionalPlane {
                        reverse_native: false,
                    }),
                    RegionAdmissionInput {
                        source: &seed.complex,
                        layout: &seed.layout,
                        reference: &seed.reference,
                        fields: None
                    },
                    held,
                    &RequestedImage::Whole,
                    super::super::RegionGeometry::operation(held, None),
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "known empty output"),
                )?,
                SourceAdmission::Replace { .. }
            ));
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "empty output"),
            )?
            .proposal;
            assert!(
                plan.assignment.layout.points.is_empty() && plan.assignment.layout.lines.is_empty()
            );
            assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Empty));
            assert!(matches!(
                plan.assignment.admission.admit_native(
                    &[],
                    &[],
                    &[],
                    &plan.assignment.reference
                )?,
                super::super::MappedAttempt::Admitted(_)
            ));
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            assert!(
                held.observe_source_execution(crate::geometry::Point::new_raw_xy(120.0, 0.0))?
                    .outcome()
                    .is_err(),
                "the canceled source really lies outside the native domain"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn bounded_work_retains_qualified_windows_and_names_an_unavailable_field_cover() {
    let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform =
        SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
            .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let target = Bounds::new_raw(-1e6, -1e6, 1e6, 1e6);
            let mut work = BoundedDemandWork {
                pieces: vec![
                    DemandPiece {
                        role: DemandRole::Geometry,
                        ordinal: 0,
                        bounds: Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
                    },
                    DemandPiece {
                        role: DemandRole::Field,
                        ordinal: 0,
                        bounds: Bounds::new_raw(0.0, 100.0, 1.0, 101.0),
                    },
                    DemandPiece {
                        role: DemandRole::Geometry,
                        ordinal: 1,
                        bounds: Bounds::new_raw(2.0, 0.0, 3.0, 1.0),
                    },
                ],
                angular_uses: AngularPreparation::Unprepared,
                targets: vec![target],
                next_piece: 0,
                next_target: 0,
                refinements: Vec::new(),
                unresolved: Vec::new(),
                stalled: Vec::new(),
                windows: BTreeSet::new(),
            };
            assert!(matches!(work.advance(held)?, CoverStep::Advanced));
            assert_eq!(work.windows.len(), 1);
            assert!(matches!(work.advance(held)?, CoverStep::Advanced));
            let [task] = work.unresolved.as_slice() else {
                panic!("the out-of-range latitude needs its own source-cover action");
            };
            assert!(matches!(task.piece.role, DemandRole::Field));
            assert_eq!(task.piece.ordinal, 0);
            assert_eq!(task.piece.bounds.miny(), 100.0);
            assert_eq!(work.targets[task.targets.start], target);
            assert_eq!(task.targets, 0..1);
            assert_eq!(work.windows.len(), 1, "the earlier cover remains retained");
            assert!(matches!(work.advance(held)?, CoverStep::Advanced));
            assert_eq!(work.windows.len(), 2, "later independent work advances");
            assert_eq!(work.unresolved.len(), 1);
            assert!(matches!(work.advance(held)?, CoverStep::Finished));
            Ok(())
        })
        .unwrap();
}

#[test]
fn retained_source_window_disposes_only_covered_work() {
    let space = Space::planar(Frame::None);
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let source = Bounds::new_raw(-4.0, -4.0, 4.0, 4.0);
            let first = held
                .coordinate_source_cover(source, Bounds::new_raw(-1.0, -1.0, 1.0, 1.0))?
                .expect("identity supplies a complete source cover")
                .source_bounds()?
                .expect("the source and target overlap");
            let second = held
                .coordinate_source_cover(source, Bounds::new_raw(2.0, 2.0, 3.0, 3.0))?
                .expect("identity supplies a complete source cover")
                .source_bounds()?
                .expect("the source and target overlap");
            let third = held
                .coordinate_source_cover(source, Bounds::new_raw(-3.0, -3.0, -2.0, -2.0))?
                .expect("identity supplies a complete source cover")
                .source_bounds()?
                .expect("the source and target overlap");
            let targets = [Bounds::new_raw(-4.0, -4.0, 4.0, 4.0)];
            let mut work = BoundedDemandWork {
                pieces: Vec::new(),
                angular_uses: AngularPreparation::Unprepared,
                targets: targets.to_vec(),
                next_piece: 0,
                next_target: 0,
                refinements: Vec::new(),
                unresolved: Vec::new(),
                stalled: Vec::new(),
                windows: BTreeSet::new(),
            };
            work.retain_preimage(PiecePreimage::Window(first));
            assert!(work.retains_piece(Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)));
            assert!(!work.retains_piece(Bounds::new_raw(1.5, 1.5, 1.75, 1.75)));
            work.retain_preimage(PiecePreimage::Window(second));
            assert!(work.retains_piece(first));
            assert!(work.retains_piece(second));
            assert!(
                !work.retains_piece(Bounds::new_raw(1.5, 1.5, 1.75, 1.75)),
                "the gap between retained rectangles is not their hull"
            );
            let stalled = CoverRun {
                piece: DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal: 0,
                    bounds: Bounds::new_raw(1.5, 1.5, 1.75, 1.75),
                },
                targets: 0..1,
                angular: None,
            };
            let mut pending = vec![
                PendingDemand::StalledSourceCovers {
                    tasks: vec![stalled],
                    remaining: work,
                },
                PendingDemand::RetainedWindows(vec![third]),
                PendingDemand::CurrentGeometryCover(Some(0)),
            ];
            let resumed = BoundedDemandWork::resume_field_work(&mut pending, &targets);
            assert!(matches!(pending.as_slice(), [
                PendingDemand::CurrentGeometryCover(Some(0))
            ]));
            assert_eq!(resumed.stalled.len(), 1);
            assert_eq!(resumed.stalled[0].targets, 0..1);
            assert!(resumed.retains_piece(first));
            assert!(resumed.retains_piece(second));
            assert!(resumed.retains_piece(third));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn bounded_work_refines_only_when_a_strict_child_supplies_a_cover() {
    let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform =
        SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
            .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let mut work = BoundedDemandWork {
                pieces: vec![DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal: 0,
                    bounds: Bounds::new_raw(-600.0, 0.0, 10.0, 1.0),
                }],
                angular_uses: AngularPreparation::Unprepared,
                targets: vec![Bounds::new_raw(-1e6, -1e6, 1e6, 1e6)],
                next_piece: 0,
                next_target: 0,
                refinements: Vec::new(),
                unresolved: Vec::new(),
                stalled: Vec::new(),
                windows: BTreeSet::new(),
            };
            assert!(
                held.coordinate_source_cover(work.pieces[0].bounds, work.targets[0])?
                    .is_none(),
                "the original source cover extends beyond native's raw longitude guard"
            );
            assert!(matches!(work.advance(held)?, CoverStep::Advanced));
            assert!(
                !work.windows.is_empty(),
                "the held family discharged one strictly smaller source piece"
            );
            let [remaining] = work.refinements.as_slice() else {
                panic!("the out-of-range source piece remains an actual named obligation");
            };
            assert_eq!(remaining.piece.bounds.minx(), -600.0);
            assert_eq!(remaining.piece.bounds.maxx(), -295.0);
            assert!(matches!(remaining.piece.role, DemandRole::Geometry));
            assert_eq!(remaining.piece.ordinal, 0);
            assert_eq!(remaining.targets, 0..1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn consecutive_unresolved_targets_share_one_source_piece_record() {
    let target = Bounds::new_raw(-1.0, -1.0, 1.0, 1.0);
    let first = DemandPiece {
        role: DemandRole::Geometry,
        ordinal: 0,
        bounds: Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
    };
    let second = DemandPiece {
        ordinal: 1,
        ..first
    };
    let mut work = BoundedDemandWork {
        pieces: vec![first, second],
        angular_uses: AngularPreparation::Unprepared,
        targets: vec![target; 64],
        next_piece: 0,
        next_target: 0,
        refinements: Vec::new(),
        unresolved: Vec::new(),
        stalled: Vec::new(),
        windows: BTreeSet::new(),
    };
    for piece in [first, second] {
        for target_index in 0..work.targets.len() {
            work.defer(CoverTask {
                piece,
                target_index,
                target,
                angular: None,
            });
        }
    }
    assert_eq!(work.unresolved.len(), 2);
    assert_eq!(work.unresolved[0].targets, 0..64);
    assert_eq!(work.unresolved[1].targets, 0..64);
    assert!(same_demand_piece(work.unresolved[0].piece, first));
    assert!(same_demand_piece(work.unresolved[1].piece, second));
    for angular in [Some(0), Some(1)] {
        work.defer(CoverTask {
            piece: first,
            target_index: 0,
            target,
            angular,
        });
    }
    assert_eq!(work.unresolved.len(), 4);
    assert_eq!(work.unresolved[2].angular, Some(0));
    assert_eq!(work.unresolved[3].angular, Some(1));
    work.retain_preimage(PiecePreimage::Window(Bounds::new_raw(0.0, 0.0, 1.0, 1.0)));
    work.retain_preimage(PiecePreimage::Window(Bounds::new_raw(-0.0, 0.0, 1.0, 1.0)));
    assert_eq!(work.windows.len(), 1);
    assert_eq!(work.take_windows(), vec![Bounds::new_raw(
        0.0, 0.0, 1.0, 1.0
    )]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute the real Gnomonic domain failure")]
fn refined_windows_preserve_retained_seed_errors_and_other_pending_work() {
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[crate::io::parse_wkt("POINT(1 1)").unwrap()],
        &mut ExpansionBudget::new("to_space", "source failure"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let source = SourceView::Native(Arc::clone(source));
    let space = Space::planar(Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs")));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=gnom +lat_0=0 +lon_0=180 +R=1 +units=m +type=crs",
    )));
    let transform =
        SpaceShapeTransform::new(&space, target, TransformOptions::default(), None, false).unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let mut probes = observed::AdmissionProbes::new(held);
            let probe = probes.observe(crate::geometry::Point::new_raw_xy(1.0, 1.0))?;
            assert!(
                probes.view(probe).failed(),
                "the actual source is on the rejected Gnomonic hemisphere"
            );
            let failure = PendingDemand::FailedSeed {
                role: DemandRole::Geometry,
                node: 0,
            };
            let pending = vec![PendingDemand::WindowBank(Vec::new()), failure];
            let admission = |window| SourceAdmission::Replace {
                replacement: super::super::source_view::SourceReplacement::Windows {
                    windows: vec![window],
                    closure: super::super::source_view::WindowClosure::SeparateBanks,
                },
                admission: RequestedAdmission::Complete(TargetAdmission::RegionalPlane {
                    reverse_native: false,
                }),
            };
            assert!(
                !replacement_excludes_failed_seeds(
                    &source,
                    held,
                    None,
                    &admission(Bounds::new_raw(0.0, 0.0, 2.0, 2.0)),
                    &pending,
                )
                .unwrap()
            );
            let excluded = admission(Bounds::new_raw(2.0, 2.0, 3.0, 3.0));
            assert!(replacement_excludes_failed_seeds(
                &source, held, None, &excluded, &pending
            )?);
            let field_pending = vec![
                PendingDemand::WindowBank(Vec::new()),
                PendingDemand::FailedSeed {
                    role: DemandRole::Field,
                    node: 0,
                },
            ];
            assert!(!replacement_excludes_failed_seeds(
                &source,
                held,
                None,
                &excluded,
                &field_pending,
            )?);
            let mut still_pending = pending;
            still_pending.push(PendingDemand::CurrentFieldPoint {
                node: 0,
                polygon: 0,
            });
            assert!(!replacement_excludes_failed_seeds(
                &source,
                held,
                None,
                &excluded,
                &still_pending,
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn field_span_cover_contains_its_recipe_and_member_endpoints() {
    use super::super::field_interest::PolygonFieldSpan;

    let shape = crate::io::parse_wkt(
        "POLYGON Z ((0 0 1,10 0 2,10 10 3,0 10 4,0 0 1),\
             (2 2 5,8 2 6,8 8 7,2 8 8,2 2 5))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "field span"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = original else {
        unreachable!()
    };
    let span = (0..source.span_count())
        .find(|&span| {
            let [first, last] = source.span_nodes(span).map(|node| source.node(node));
            same_coordinate(first.y, 2.0) && same_coordinate(last.y, 2.0)
        })
        .expect("the hole's bottom span exists");
    let source: SourceView<_> = SourceView::Native(source);
    let covers = field_span_covers(&source, PolygonFieldSpan { polygon: 0, span })
        .unwrap()
        .expect("the field recipe and its member endpoints are covered");
    for point in [
        crate::geometry::Point::new_raw_xy(2.0, 2.0),
        crate::geometry::Point::new_raw_xy(5.0, 2.0),
        crate::geometry::Point::new_raw_xy(8.0, 2.0),
    ] {
        assert!(covers.iter().any(|&bounds| point_in_bounds(point, bounds)));
    }
}

#[test]
fn shared_field_node_keeps_each_active_member_input() {
    use super::super::field_interest::{PolygonFieldInterest, PolygonFieldPoint};

    let shape = crate::io::parse_wkt(
        "MULTIPOLYGON Z(((0 0 1,1 0 1,1 1 1,0 1 1,0 0 1)),\
             ((1 1 2,2 1 2,2 2 2,1 2 2,1 1 2)))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "shared field node"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = original else {
        unreachable!()
    };
    let node = (0..source.node_count())
        .find(|&node| {
            let point = source.node(node as u32);
            same_coordinate(point.x, 1.0) && same_coordinate(point.y, 1.0)
        })
        .expect("the members share one native node") as u32;
    let source: SourceView<_> = SourceView::Native(source);
    let fields = PolygonFieldInterest {
        spans: Vec::new(),
        points: vec![PolygonFieldPoint { polygon: 0, node }, PolygonFieldPoint {
            polygon: 1,
            node,
        }],
    };
    let mut covers = FieldNodeCovers::new(&source, &fields);
    for polygon in [0, 1] {
        let member = covers
            .node(node, polygon)
            .unwrap()
            .expect("each active member retains its actual source input");
        assert!(
            member.iter().any(|&bounds| point_in_bounds(
                crate::geometry::Point::new_raw_xy(1.0, 1.0),
                bounds
            ))
        );
    }
    assert!(covers.node(node, 2).unwrap().is_none());
    let one_member = PolygonFieldInterest {
        spans: Vec::new(),
        points: vec![PolygonFieldPoint { polygon: 0, node }],
    };
    let mut covers = FieldNodeCovers::new(&source, &one_member);
    assert!(covers.node(node, 0).unwrap().is_some());
    assert!(
        covers.node(node, 1).unwrap().is_none(),
        "an inactive member does not acquire an endpoint demand"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn field_span_refinement_qualifies_actual_source_intervals() {
    use super::super::field_interest::{PolygonFieldInterest, PolygonFieldSpan};

    let shape = crate::io::parse_wkt(
        "POLYGON Z((-2 18 1,2 18 1,2 22 1,-2 22 1,-2 18 1),\
             (-80 10 2,0 -30 3,0 -35 4,-80 5 5,-80 10 2))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "field interval"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let span = (0..source.span_count())
        .find(|&span| {
            let points = source.span_nodes(span).map(|node| source.node(node));
            points
                .iter()
                .any(|point| same_coordinate(point.x, -80.0) && same_coordinate(point.y, 10.0))
                && points
                    .iter()
                    .any(|point| same_coordinate(point.x, 0.0) && same_coordinate(point.y, -30.0))
        })
        .expect("the field's diagonal source span exists");
    let source: SourceView<_> = SourceView::Native(Arc::clone(source));
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let field = PolygonFieldSpan { polygon: 0, span };
            let covers = field_span_covers(&source, field)?
                .expect("the original field recipe has a complete source cover");
            assert!(
                held.coordinate_box_regularity(covers[0])?.is_none(),
                "the full source box includes a point behind the horizon"
            );
            assert!(
                field_span_defined_by_intervals(&source, held, field)?,
                "source-issued child intervals cover the actual field carrier"
            );
            assert!(fields_defined(&source, held, &PolygonFieldInterest {
                spans: vec![field],
                points: Vec::new(),
            },)?);
            let OriginalSource::Planar(original_source) = &original else {
                unreachable!()
            };
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(original_source),
                shape.axes(),
                held,
                FieldDemand::GridEligibility,
            )?
            else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "field interval output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::RegionalPlane { .. } | TargetAdmission::Plane { .. }
            ));
            assert!(!plan.assignment.recipients.fields.is_empty());
            Ok(())
        })
        .unwrap();
    let failing_target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=-45 +lon_0=0 +type=crs".into(),
    ));
    let failing = SpaceShapeTransform::new(
        &source_space,
        failing_target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    failing
        .coordinates
        .with_request(|held| {
            assert!(
                !field_span_defined_by_intervals(&source, held, PolygonFieldSpan {
                    polygon: 0,
                    span
                },)?,
                "a field with an unavailable endpoint is not admitted by refinement"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn whole_line_uses_source_interval_common_bank() {
    let shape = crate::io::parse_wkt("LINESTRING(-80 10,0 -30)").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "line interval"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let obligations = SourceObligations::new(&original, source.conversion_selection()).unwrap();
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(-80.0, -30.0, 0.0, 10.0))?
                    .is_none(),
                "the line's original bounding box crosses the horizon"
            );
            assert!(matches!(
                obligations.try_regular_source_intervals(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                )?,
                Some(TargetAdmission::RegionalPlane { .. })
            ));
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "line interval output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::RegionalPlane { .. } | TargetAdmission::Plane { .. }
            ));
            assert_eq!(plan.assignment.layout.lines.len(), 1);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::partial("LINESTRING(0 0,90 0,180 0,270 0)", 270.0)]
#[case::east("LINESTRING(0 0,90 0,180 0,270 0,360 0)", 360.0)]
#[case::west("LINESTRING(0 0,-90 0,-180 0,-270 0,-360 0)", -360.0)]
#[case::shifted("LINESTRING(360 0,450 0,540 0,630 0,720 0)", 360.0)]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn chart_datum_line_retains_wrapped_support(#[case] wkt: &str, #[case] expected: f64) {
    use crate::geometry::space::GeometryModel;
    let source = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4267")),
        GeometryModel::Chart,
    )
    .unwrap();
    let target = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Chart,
    )
    .unwrap();
    let transform =
        SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
            .unwrap();
    let shape = crate::io::parse_wkt(wkt).unwrap();
    let output = transform.transform(&shape).unwrap();
    let crate::Shape::LineString(line) = output else {
        panic!("represented equatorial travel must retain line support");
    };
    let frame = crate::geographic::GeographicFrame::crs84();
    let mut length = 0.0;
    for [a, b] in line.iter().collect::<Vec<_>>().array_windows().copied() {
        assert_eq!(a.y, 0.0);
        assert_eq!(b.y, 0.0);
        let axis = frame.longitude();
        let step = axis.shortest_alias_step(a.x, b.x).unwrap().delta(axis);
        assert!(step == 0.0 || step.is_sign_positive() == expected.is_sign_positive());
        length += step;
    }
    assert_eq!(length, expected);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn field_span_cover_contains_curved_source_interior() {
    use super::super::field_interest::PolygonFieldSpan;
    use super::super::sampling::SourceSiteSampler as _;
    use super::super::source_location::SourceSampleParameter;

    let shape = crate::io::parse_wkt("POLYGON Z((-30 45 1,30 45 2,0 0 3,-30 45 1))").unwrap();
    let shape = DirectedRegionAdmission::default()
        .admit(&shape)
        .expect("the original field carrier has a declared directed side");
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[shape],
        &mut ExpansionBudget::new("to_space", "curved field span"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    let span = (0..source.span_count())
        .find(|&span| {
            source
                .span_nodes(span)
                .into_iter()
                .all(|node| same_coordinate(source.site_sampler(node).sample_xy().unwrap().y, 45.0))
        })
        .expect("the short original arc stays inside the north cube face");
    let source: SourceView<_> = SourceView::Native(source);
    let dart = u32::try_from(span.wrapping_mul(2)).unwrap();
    let primary = super::super::source_span_primary(&source, dart).unwrap();
    let (sampling, _) = super::super::source_span_sampling(&source, dart, primary).unwrap();
    let middle = SourceSampleParameter::Parameter(crate::geometry::ExactRational::from_f64(0.5));
    let point = source
        .parameter_sampler(span, sampling, &middle)
        .sample_xy()
        .unwrap();
    assert!(
        point.y > 45.0,
        "the actual spherical arc leaves its endpoint box"
    );
    let covers = field_span_covers(&source, PolygonFieldSpan { polygon: 0, span })
        .unwrap()
        .expect("the curved recipe and its member endpoints are covered");
    assert!(covers.iter().any(|&bounds| point_in_bounds(point, bounds)));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn field_span_cover_keeps_member_pole_aliases() {
    use super::super::field_interest::PolygonFieldSpan;
    use super::super::sampling::SourceSiteSampler as _;

    let shape = crate::io::parse_wkt("POLYGON Z((0 90 1,0 80 2,90 80 3,720 90 4,0 90 1))").unwrap();
    let shape = DirectedRegionAdmission::default()
        .admit(&shape)
        .expect("directed admission preserves the original pole field records");
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[shape],
        &mut ExpansionBudget::new("to_space", "field pole aliases"),
    )
    .unwrap();
    let OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    let span = (0..source.span_count())
        .find(|&span| {
            source
                .span_nodes(span)
                .into_iter()
                .any(|node| same_coordinate(source.site_sampler(node).sample_xy().unwrap().y, 90.0))
        })
        .expect("an original polygon span reaches the shared pole");
    let source: SourceView<_> = SourceView::Native(source);
    let covers = field_span_covers(&source, PolygonFieldSpan { polygon: 0, span })
        .unwrap()
        .expect("both member endpoint uses remain covered");
    for longitude in [0.0, 720.0] {
        let point = crate::geometry::Point::new_raw_xy(longitude, 90.0);
        assert!(
            covers.iter().any(|&bounds| point_in_bounds(point, bounds)),
            "the actual pole alias at longitude {longitude} remains a field input"
        );
    }
}

#[test]
fn unavailable_cover_is_excluded_only_for_its_actual_source_role() {
    use super::super::field_interest::{PolygonFieldInterest, PolygonFieldSpan};

    let shape =
        crate::io::parse_wkt("POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "source demand"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let selection = source.conversion_selection();
    let obligations = SourceObligations::new(&original, selection).unwrap();
    let source_view = SourceView::Native(Arc::clone(source));
    let piece = |role, bounds| DemandPiece {
        role,
        ordinal: 0,
        bounds,
    };
    assert!(
        obligations
            .excludes_current_piece(
                &source_view,
                None,
                piece(DemandRole::Geometry, Bounds::new_raw(3.0, 3.0, 4.0, 4.0)),
            )
            .unwrap(),
        "the selected face does not occupy the actual hole"
    );
    assert!(
        !obligations
            .excludes_current_piece(
                &source_view,
                None,
                piece(DemandRole::Geometry, Bounds::new_raw(0.5, 0.5, 1.0, 1.0)),
            )
            .unwrap(),
        "a boundary-free rectangle in the selected face is not excluded"
    );
    let children = obligations
        .refine_by_source_exclusion(
            &source_view,
            None,
            piece(DemandRole::Geometry, Bounds::new_raw(1.0, 3.0, 5.0, 4.0)),
        )
        .unwrap()
        .expect("the actual hole excludes one strict child");
    assert_eq!(children.len(), 1);
    assert!(point_in_bounds(
        crate::geometry::Point::new_raw_xy(1.5, 3.5),
        children[0].bounds,
    ));
    let span = (0..source.span_count())
        .find(|&span| {
            let [first, last] = source.span_nodes(span).map(|node| source.node(node));
            same_coordinate(first.y, 2.0) && same_coordinate(last.y, 2.0)
        })
        .expect("the original hole has its bottom carrier");
    let fields = PolygonFieldInterest {
        spans: vec![PolygonFieldSpan { polygon: 0, span }],
        points: Vec::new(),
    };
    let space = Space::planar(Frame::None);
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let node = source.span_endpoint(span, false);
            assert!(source_seed_excluded(
                &source_view,
                held,
                Some(&fields),
                DemandRole::Field,
                node,
                &[Bounds::new_raw(3.0, 3.0, 4.0, 4.0)],
            )?);
            assert!(!source_seed_excluded(
                &source_view,
                held,
                Some(&fields),
                DemandRole::Field,
                node,
                &[Bounds::new_raw(3.0, 1.5, 4.0, 2.5)],
            )?);
            let outer_span = (0..source.span_count())
                .find(|&span| {
                    let [first, last] = source.span_nodes(span).map(|node| source.node(node));
                    first.y == 0.0 && last.y == 0.0
                })
                .expect("the selected shell has its bottom carrier");
            let distinct_fields = PolygonFieldInterest {
                spans: vec![PolygonFieldSpan { polygon: 0, span }, PolygonFieldSpan {
                    polygon: 0,
                    span: outer_span,
                }],
                points: Vec::new(),
            };
            assert!(source_seed_excluded(
                &source_view,
                held,
                Some(&distinct_fields),
                DemandRole::Field,
                node,
                &[Bounds::new_raw(0.5, -0.5, 1.0, 0.5)],
            )?);
            Ok(())
        })
        .unwrap();
    assert!(
        !obligations
            .excludes_current_piece(
                &source_view,
                Some(&fields),
                piece(DemandRole::Field, Bounds::new_raw(3.0, 1.5, 4.0, 2.5)),
            )
            .unwrap(),
        "a demanded original field carrier survives its own actual restriction"
    );
    assert!(
        obligations
            .excludes_current_piece(
                &source_view,
                Some(&fields),
                piece(DemandRole::Field, Bounds::new_raw(3.0, 3.0, 4.0, 4.0)),
            )
            .unwrap(),
        "a field is not made active merely by its polygon's bounding box"
    );
    let refined = obligations
        .refine_current_piece(
            &source_view,
            Some(&fields),
            piece(DemandRole::Field, Bounds::new_raw(1.0, 1.0, 9.0, 9.0)),
        )
        .unwrap()
        .expect("the independent field carrier admits a smaller cover");
    for point in [
        crate::geometry::Point::new_raw_xy(2.0, 2.0),
        crate::geometry::Point::new_raw_xy(3.0, 2.0),
        crate::geometry::Point::new_raw_xy(8.0, 2.0),
    ] {
        assert!(
            refined
                .iter()
                .any(|child| point_in_bounds(point, child.bounds)),
            "every field endpoint and the carrier remain covered"
        );
    }
    assert!(refined.iter().all(|child| {
        !point_in_bounds(crate::geometry::Point::new_raw_xy(3.0, 8.0), child.bounds)
    }));
}

#[test]
fn pending_linework_refinement_keeps_all_selected_uses_and_declines_faces() {
    let piece = DemandPiece {
        role: DemandRole::Geometry,
        ordinal: 0,
        bounds: Bounds::new_raw(-1.0, -1.0, 11.0, 10.0),
    };
    for (text, has_area) in [
        ("MULTILINESTRING((0 0,1 0),(9 9,10 9))", false),
        ("POLYGON((0 0,10 0,10 9,0 9,0 0))", true),
    ] {
        let shape = crate::io::parse_wkt(text).unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "source demand"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let obligations = SourceObligations::new(&original, source.conversion_selection()).unwrap();
        let source = SourceView::Native(Arc::clone(source));
        let refined = obligations
            .refine_current_piece(&source, None, piece)
            .unwrap();
        if has_area {
            assert!(
                refined.is_none(),
                "face interiors are not replaced by their boundary covers"
            );
            continue;
        }
        let refined = refined.expect("two separated actual lines admit strictly smaller covers");
        assert!(refined.iter().all(|child| child.bounds != piece.bounds));
        for point in [
            crate::geometry::Point::new_raw_xy(0.0, 0.0),
            crate::geometry::Point::new_raw_xy(1.0, 0.0),
            crate::geometry::Point::new_raw_xy(9.0, 9.0),
            crate::geometry::Point::new_raw_xy(10.0, 9.0),
        ] {
            assert!(
                refined
                    .iter()
                    .any(|child| point_in_bounds(point, child.bounds)),
                "every selected original endpoint remains covered"
            );
        }
        assert!(
            obligations
                .refine_current_piece(&source, None, DemandPiece {
                    role: DemandRole::Field,
                    ..piece
                },)
                .unwrap()
                .is_none(),
            "geometry decomposition does not supply field-only authority"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn current_bank_admission_does_not_reintroduce_original_outside_support() {
    use super::super::source_view::{BankAssembly, BankPiece, BankPieceBindings, DerivedBankView};

    let shape = crate::io::parse_wkt("POLYGON((-10 -10,200 -10,200 10,-10 10,-10 -10))").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[shape],
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let selection = source.conversion_selection();
    let obligations = SourceObligations::new(&original, CellSelection {
        faces: selection.faces.clone(),
        spans: selection.spans.clone(),
        nodes: selection.nodes.clone(),
    })
    .unwrap();
    let banks = DerivedBankView::build(Arc::clone(source), |owner| {
        let piece = BankPiece::restrict(
            owner,
            Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
            &selection,
            |_, _| Ok(BankPieceBindings::default()),
        )?;
        Ok(BankAssembly::disjoint(vec![piece]))
    })
    .unwrap();
    let layout = banks.selected_layout();
    let current = SourceView::Banked(banks);
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    transform
        .coordinates
        .with_request(|held| {
            let unavailable_summary = SourceObligations::Inspect {
                support: vec![SourceEnvelope::Unbounded],
                selection: source.conversion_selection(),
            };
            let current_boxes = unavailable_summary
                .coordinate_boxes(&SourceView::Native(Arc::clone(source)), held, None)?
                .expect("the actual selected Cartesian drawing has a finite cover");
            assert!(current_boxes.iter().any(|bounds| {
                point_in_bounds(crate::geometry::Point::new_raw_xy(200.0, 10.0), *bounds)
            }));
            let fields = super::super::field_interest::PolygonFieldInterest {
                spans: vec![super::super::field_interest::PolygonFieldSpan {
                    polygon: 0,
                    span: 0,
                }],
                points: Vec::new(),
            };
            let mixed_boxes = unavailable_summary
                .coordinate_boxes(&SourceView::Native(Arc::clone(source)), held, Some(&fields))?
                .expect("the current source and independent field have finite covers");
            assert!(mixed_boxes.len() > current_boxes.len());
            let mut exterior_selection = source.conversion_selection();
            exterior_selection.faces[0] = true;
            let mixed_summary = SourceObligations::Inspect {
                support: vec![
                    SourceEnvelope::Coordinates(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)),
                    SourceEnvelope::Unbounded,
                ],
                selection: exterior_selection,
            };
            let mut geometry_pieces = Vec::new();
            let mut geometry_pending = Vec::new();
            mixed_summary.append_geometry_demands(
                &SourceView::Native(Arc::clone(source)),
                held,
                &mut geometry_pieces,
                &mut geometry_pending,
            )?;
            assert_eq!(geometry_pieces.len(), 1);
            assert!(matches!(geometry_pending.as_slice(), [
                PendingDemand::CurrentGeometryCover(Some(1))
            ]));
            let separate_fields = super::super::field_interest::PolygonFieldInterest {
                spans: vec![
                    super::super::field_interest::PolygonFieldSpan {
                        polygon: 0,
                        span: 0,
                    },
                    super::super::field_interest::PolygonFieldSpan {
                        polygon: 0,
                        span: 1,
                    },
                ],
                points: Vec::new(),
            };
            let mut pieces = Vec::new();
            let mut pending = Vec::new();
            let native: SourceView<_> = SourceView::Native(Arc::clone(source));
            SourceObligations::append_field_demands(
                &native,
                Some(&separate_fields),
                &mut pieces,
                &mut pending,
            )?;
            assert!(pieces.len() >= 2);
            assert!(pending.is_empty());
            let (qualified, refined) = unavailable_summary
                .refine_regular_pieces(&native, held, None, vec![DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal: 0,
                    bounds: Bounds::new_raw(-1.0, -1.0, 1.0, 101.0),
                }])?
                .expect("a proved child and an actual empty child finish the source piece");
            assert!(refined);
            assert!(!qualified.is_empty());
            assert!(qualified.iter().all(|piece| piece.bounds.maxy() <= 50.0));
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(-10.0, -10.0, 200.0, 10.0))?
                    .is_none(),
                "the old original envelope crosses the Gnomonic domain"
            );
            let SourceView::Banked(bank) = &current else {
                unreachable!()
            };
            let selected = bank.selected_cells();
            let reference =
                RegionReference::regional(&current, &layout, selected.faces.into_iter(), false)?;
            assert!(matches!(
                obligations.try_fixed(&current, held, None)?,
                Some(TargetAdmission::RegionalPlane { .. })
            ));
            assert!(matches!(
                obligations.try_current_image(
                    &current,
                    &layout,
                    &reference,
                    held,
                    None,
                    &[Bounds::new_raw(
                        -500_000.0, -500_000.0, 500_000.0, 500_000.0
                    )],
                    &mut Vec::new(),
                    &mut observed::AdmissionProbes::new(held),
                )?,
                Some(SourceAdmission::Admitted(
                    TargetAdmission::RegionalPlane { .. }
                ))
            ));
            assert!(
                matches!(
                    obligations.try_current_image(
                        &current,
                        &layout,
                        &reference,
                        held,
                        None,
                        &[Bounds::new_raw(-500_000.0, -500_000.0, 0.0, 500_000.0)],
                        &mut Vec::new(),
                        &mut observed::AdmissionProbes::new(held),
                    )?,
                    Some(SourceAdmission::Admitted(
                        TargetAdmission::RegionalPlane { .. }
                    )),
                ),
                "a complete qualified bank may retain local work across the requested boundary"
            );
            assert!(
                obligations
                    .try_current_image(
                        &current,
                        &layout,
                        &reference,
                        held,
                        None,
                        &[Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)],
                        &mut Vec::new(),
                        &mut observed::AdmissionProbes::new(held),
                    )?
                    .is_none(),
                "a target window that excludes part of the current image needs restriction"
            );
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let requested =
                RequestedImage::Bounded(vec![Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)].into());
            let mut budget = ExpansionBudget::new("to_space", "current input restriction");
            let admission = obligations.admit(
                RegionAdmissionInput {
                    source: &current,
                    layout: &layout,
                    reference: &reference,
                    fields: None,
                },
                held,
                &requested,
                &super::super::RegionGeometry::operation(held, None),
                transform.precision()?,
                &mut |native, windows| {
                    native.prepare_source_windows(
                        windows,
                        CoordinateAxes::XY,
                        &context,
                        transform.precision()?,
                        &mut budget,
                    )
                },
            )?;
            assert!(matches!(admission, SourceAdmission::Reinspect { .. }));
            assert!(matches!(
                obligations.try_current_image(
                    &current,
                    &layout,
                    &reference,
                    held,
                    None,
                    &[Bounds::new_raw(
                        5_000_000.0,
                        5_000_000.0,
                        6_000_000.0,
                        6_000_000.0
                    )],
                    &mut Vec::new(),
                    &mut observed::AdmissionProbes::new(held),
                )?,
                Some(SourceAdmission::Replace { .. })
            ));
            Ok(())
        })
        .unwrap();
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let source_space = Space::planar(frame.clone());
    let target = Space::new(frame, GeometryModel::Chart).unwrap();
    let geographic = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    geographic
        .coordinates
        .with_request(|held| {
            assert!(matches!(
                obligations.try_regular(&current, &layout, held)?,
                Some(TargetAdmission::Chart { .. })
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn current_bank_empty_preimage_does_not_execute_an_off_window_seed() {
    use super::super::source_view::{BankAssembly, BankPiece, BankPieceBindings, DerivedBankView};

    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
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
        TopologyDomain::Cartesian,
        &[crate::io::parse_wkt("POINT(120 0)").unwrap()],
        &mut ExpansionBudget::new("to_space", "bank source"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let selection = source.conversion_selection();
    let obligations = SourceObligations::new(&original, CellSelection {
        faces: selection.faces.clone(),
        spans: selection.spans.clone(),
        nodes: selection.nodes.clone(),
    })
    .unwrap();
    let banks = DerivedBankView::build(Arc::clone(source), |owner| {
        let piece = BankPiece::restrict(
            owner,
            Bounds::new_raw(119.0, -1.0, 121.0, 1.0),
            &selection,
            |_, _| Ok(BankPieceBindings::default()),
        )?;
        Ok(BankAssembly::disjoint(vec![piece]))
    })
    .unwrap();
    let requested = RequestedImage::Bounded(
        vec![Bounds::new_raw(-1_000.0, -1_000.0, 1_000.0, 1_000.0)].into_boxed_slice(),
    );
    transform
        .coordinates
        .with_request(|held| {
            let seed = RegionSourceSeed::from_banks(
                banks,
                RequestedAdmission::Deferred(obligations),
                CoordinateAxes::XY,
                held,
                &requested,
                FieldDemand::NodeAttributes,
            )?;
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let admission = admit_requested(
                seed.admission,
                RegionAdmissionInput {
                    source: &seed.complex,
                    layout: &seed.layout,
                    reference: &seed.reference,
                    fields: None,
                },
                held,
                &requested,
                super::super::RegionGeometry::operation(held, None),
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "bank output"),
            )?;
            assert!(matches!(admission, SourceAdmission::Replace { .. }));
            assert!(
                held.observe_source_execution(crate::geometry::Point::new_raw_xy(120.0, 0.0,))?
                    .outcome()
                    .is_err(),
                "the excluded original seed really fails native execution"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn bounded_field_windows_preserve_existing_geometry_authority() {
    use super::super::field_interest::{PolygonFieldInterest, PolygonFieldSpan};

    let shape = crate::io::parse_wkt(
        "POLYGON Z((-1 -1 1,1 -1 1,1 1 1,-1 1 1,-1 -1 1),\
             (10 10 2,11 10 2,11 11 2,10 11 2,10 10 2))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "bounded field authority"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let span = (0..source.span_count())
        .find(|&span| {
            source
                .span_nodes(span)
                .into_iter()
                .all(|node| same_coordinate(source.node(node).y, 10.0))
        })
        .expect("the external field has its original bottom span");
    let fields = PolygonFieldInterest {
        spans: vec![PolygonFieldSpan { polygon: 0, span }],
        points: Vec::new(),
    };
    let source: SourceView<_> = SourceView::Native(Arc::clone(source));
    let space = Space::planar(Frame::None);
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let obligations = SourceObligations::Fields {
        geometry: TargetAdmission::Plane {
            reverse_native: false,
        },
    };
    transform
        .coordinates
        .with_request(|held| {
            let windows = [
                Bounds::new_raw(9.0, 9.0, 12.0, 12.0),
                Bounds::new_raw(-2.0, -2.0, 2.0, 2.0),
            ];
            for (index, window) in windows.into_iter().enumerate() {
                let Some(SourceAdmission::Replace {
                    replacement,
                    admission,
                }) = obligations.finish_bounded_windows(&source, held, &[window], Some(&fields))?
                else {
                    panic!("the actual bounded source window is admitted");
                };
                assert!(matches!(
                    &admission,
                    RequestedAdmission::Complete(TargetAdmission::RegionalPlane {
                        reverse_native: false
                    })
                ));
                if index == 0 {
                    use super::super::source_preparation::{
                        NativePreparation, SourcePreparation as _, prepare_source,
                    };
                    let SourceView::Native(native) = &source else {
                        unreachable!()
                    };
                    let context =
                        SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
                    let derived = replacement.build(
                        SourceView::Native(Arc::clone(native)),
                        shape.axes(),
                        &context,
                        transform.precision()?,
                        &mut ExpansionBudget::new("to_space", "bounded field replacement"),
                    )?;
                    let requested_image = RequestedImage::Whole;
                    let seed = RegionSourceSeed::from_banks(
                        derived,
                        admission,
                        shape.axes(),
                        held,
                        &requested_image,
                        FieldDemand::GridEligibility,
                    )?;
                    assert!(seed.reference.cells().signature.exterior_face().is_none());
                    let precision = transform.precision()?;
                    let mut budget =
                        ExpansionBudget::new("to_space", "bounded field geometry proof");
                    let PreparedSourceImage {
                        proposal: plan,
                        preparation,
                    } = prepare_source::<_, NativePreparation<'_, '_>>(
                        seed,
                        &context,
                        precision,
                        &mut budget,
                    )?;
                    drop(plan.assignment.with_mapping(
                        preparation.geometry(),
                        &context,
                        precision,
                        &mut budget,
                        |mapped, _, reference, admission| {
                            let (attempt, _) = mapped.admit(reference, admission)?;
                            assert!(matches!(attempt, super::super::MappedAttempt::Admitted(_)));
                            Ok(())
                        },
                    )?);
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn field_only_restricted_piece_uses_its_own_native_seed() {
    use super::super::source_view::{BankAssembly, BankPiece, BankPieceBindings, DerivedBankView};

    let shape = crate::io::parse_wkt(
        "POLYGON Z((-1 -1 11,1 -1 11,1 1 11,-1 1 11,-1 -1 11),\
             (10 10 23,11 10 23,11 11 23,10 11 23,10 10 23))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let selection = source.conversion_selection();
    let banks = DerivedBankView::build(Arc::clone(source), |owner| {
        let piece = BankPiece::restrict(
            owner,
            Bounds::new_raw(9.0, 9.0, 12.0, 12.0),
            &selection,
            |_, _| Ok(BankPieceBindings::default()),
        )?;
        Ok(BankAssembly::disjoint(vec![piece]))
    })
    .unwrap();
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let requested = RequestedImage::Whole;
    transform
        .coordinates
        .with_request(|held| {
            let geometry = TargetAdmission::RegionalPlane {
                reverse_native: false,
            };
            let seed = RegionSourceSeed::from_banks(
                banks,
                RequestedAdmission::Known(geometry),
                shape.axes(),
                held,
                &requested,
                FieldDemand::GridEligibility,
            )?;
            assert!(seed.layout.points.is_empty());
            assert!(seed.layout.lines.is_empty());
            assert!(matches!(&seed.layout.areal, ArealLayout::Empty));
            assert!(!seed.recipients.fields.is_empty());
            let field_span = seed.recipients.fields.spans[0].span;
            let field_node = seed.complex.span_endpoint(field_span, false);
            assert!(source_seed_excluded(
                &seed.complex,
                held,
                Some(&seed.recipients.fields),
                DemandRole::Field,
                field_node,
                &[Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)],
            )?);
            assert!(!source_seed_excluded(
                &seed.complex,
                held,
                Some(&seed.recipients.fields),
                DemandRole::Field,
                field_node,
                &[Bounds::new_raw(9.0, 9.0, 12.0, 12.0)],
            )?);
            let obligations = SourceObligations::Fields { geometry };
            assert!(matches!(
                obligations.try_fields_regular(
                    &seed.complex,
                    &seed.layout,
                    held,
                    Some(&seed.recipients.fields),
                    &mut observed::AdmissionProbes::new(held),
                )?,
                Some(TargetAdmission::RegionalPlane { .. })
            ));
            let mut field_pieces = Vec::new();
            let mut field_pending = Vec::new();
            SourceObligations::append_field_demands(
                &seed.complex,
                Some(&seed.recipients.fields),
                &mut field_pieces,
                &mut field_pending,
            )?;
            assert!(field_pending.is_empty());
            assert!(matches!(
                obligations.try_refined_fixed(
                    &seed.complex,
                    held,
                    Some(&seed.recipients.fields),
                    &field_pieces,
                )?,
                Some(TargetAdmission::RegionalPlane {
                    reverse_native: false
                })
            ));
            assert!(matches!(
                obligations.try_current_image(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                    Some(&seed.recipients.fields),
                    &[Bounds::new_raw(
                        -2_000_000.0,
                        -2_000_000.0,
                        2_000_000.0,
                        2_000_000.0,
                    )],
                    &mut Vec::new(),
                    &mut observed::AdmissionProbes::new(held),
                )?,
                Some(SourceAdmission::Admitted(
                    TargetAdmission::RegionalPlane { .. }
                ))
            ));
            assert!(
                obligations
                    .try_current_image(
                        &seed.complex,
                        &seed.layout,
                        &seed.reference,
                        held,
                        Some(&seed.recipients.fields),
                        &[Bounds::new_raw(
                            -2_000_000.0,
                            -2_000_000.0,
                            1_150_000.0,
                            2_000_000.0,
                        )],
                        &mut Vec::new(),
                        &mut observed::AdmissionProbes::new(held),
                    )?
                    .is_some(),
                "qualified independent fields may stage a bounded partial overlap"
            );
            assert!(matches!(
                obligations.try_current_image(
                    &seed.complex,
                    &seed.layout,
                    &seed.reference,
                    held,
                    Some(&seed.recipients.fields),
                    &[Bounds::new_raw(
                        -500_000.0, -500_000.0, 500_000.0, 500_000.0
                    )],
                    &mut Vec::new(),
                    &mut observed::AdmissionProbes::new(held),
                )?,
                Some(SourceAdmission::Replace { .. })
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
fn whole_geographic_admission_qualifies_independent_field_geometry() {
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let source_space = Space::planar(frame.clone());
    let target = Space::new(frame, GeometryModel::Chart).unwrap();
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt(
        "POLYGON Z((-1 -1 11,1 -1 11,1 1 11,-1 1 11,-1 -1 11),\
             (10 10 23,11 10 23,11 11 23,10 11 23,10 10 23))",
    )
    .unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::GridEligibility,
            )?
            else {
                unreachable!()
            };
            assert!(!seed.recipients.fields.is_empty());
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "generated output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::Chart { .. }
            ));
            assert!(!plan.assignment.recipients.fields.is_empty());
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn whole_source_retains_the_native_failure_of_a_selected_site() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt("MULTIPOINT((0 0),(120 0))").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let error = admit_requested(
                seed.admission,
                RegionAdmissionInput {
                    source: &seed.complex,
                    layout: &seed.layout,
                    reference: &seed.reference,
                    fields: None,
                },
                held,
                &RequestedImage::Whole,
                super::super::RegionGeometry::operation(held, None),
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "generated output"),
            )
            .err()
            .expect("a retained point behind the projection horizon fails");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                )
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn disjoint_lines_on_one_gnomonic_hemisphere_do_not_require_their_hull() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    let shape = crate::io::parse_wkt("MULTILINESTRING((0 -40,1 -40),(169 89,170 89))").unwrap();
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        std::slice::from_ref(&shape),
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    transform
        .coordinates
        .with_request(|held| {
            for point in [
                crate::geometry::Point::new_raw_xy(0.0, -40.0),
                crate::geometry::Point::new_raw_xy(170.0, 89.0),
            ] {
                held.observe_source_execution(point)?.into_outcome()?;
            }
            assert!(
                held.observe_source_execution(crate::geometry::Point::new_raw_xy(170.0, -40.0))?
                    .outcome()
                    .is_err(),
                "the unused coordinate hull crosses the native horizon"
            );
            let obligations = SourceObligations::new(&original, source.conversion_selection())?;
            assert!(
                obligations
                    .try_refined_fixed(&SourceView::Native(Arc::clone(source)), held, None, &[
                        DemandPiece {
                            role: DemandRole::Geometry,
                            ordinal: 0,
                            bounds: Bounds::new_raw(-1.0, -41.0, 171.0, 90.0),
                        }
                    ],)?
                    .is_some(),
                "actual selected lines can qualify a common visible bank without their unused hull"
            );
            let Some(SourceAdmission::Replace {
                replacement: super::super::source_view::SourceReplacement::Windows { windows, .. },
                ..
            }) = obligations.try_refined_windows(
                &SourceView::Native(Arc::clone(source)),
                held,
                None,
                &[Bounds::new_raw(-1.0, -41.0, 171.0, 90.0)],
            )?
            else {
                panic!("actual selected source uses admit smaller qualified windows");
            };
            for point in [
                crate::geometry::Point::new_raw_xy(0.0, -40.0),
                crate::geometry::Point::new_raw_xy(1.0, -40.0),
                crate::geometry::Point::new_raw_xy(169.0, 89.0),
                crate::geometry::Point::new_raw_xy(170.0, 89.0),
            ] {
                assert!(windows.iter().any(|&bounds| point_in_bounds(point, bounds)));
            }
            assert!(
                windows.iter().all(|&bounds| !point_in_bounds(
                    crate::geometry::Point::new_raw_xy(170.0, -40.0),
                    bounds
                )),
                "the unused failing hull corner is not retained"
            );
            let SelectedRegionSource::Planar(seed) = select_planar_source(
                Arc::clone(source),
                shape.axes(),
                held,
                FieldDemand::NodeAttributes,
            )?
            else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
            let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                seed,
                &context,
                transform.precision()?,
                &mut ExpansionBudget::new("to_space", "generated output"),
            )?
            .proposal;
            assert!(matches!(
                plan.assignment.admission,
                TargetAdmission::RegionalPlane { .. }
            ));
            assert_eq!(plan.assignment.layout.lines.len(), 2);
            assert!(std::ptr::eq(
                plan.assignment.complex.source_catalog(),
                original.catalog()
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
fn native_mercator_banks_enter_the_same_prestart_source_admission() {
    let shape = crate::io::parse_wkt("POLYGON((10 20,11 20,11 21,10 21,10 20))").unwrap();
    for (source_definition, definition) in [
        (
            "OGC:CRS84",
            "+proj=merc +lon_0=17 +k_0=0.75 +x_0=700000 +y_0=-200000 \
                 +ellps=WGS84 +units=m +type=crs",
        ),
        (
            "+proj=longlat +R=6371000 +type=crs",
            "+proj=merc +lon_0=17 +k_0=0.75 +x_0=700000 +y_0=-200000 \
                 +R=6371000 +units=km +type=crs",
        ),
    ] {
        let source_space = Space::planar(Frame::Crs(crs_arc_static(source_definition)));
        let target = Space::planar(Frame::Crs(definition.into()));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            Some(1000.0),
            false,
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::new("to_space", "original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        transform
            .coordinates
            .with_request(|held| {
                // Domain/orientation comes from the actual forward kernel and
                // its complete native frame, before any original seed executes.
                assert!(
                    !held
                        .coordinate_box_regularity(Bounds::new_raw(10.0, 20.0, 11.0, 21.0))?
                        .expect("a compact ordinary Mercator bank is regular")
                        .reversed()?
                );
                assert!(
                    held.coordinate_box_regularity(Bounds::new_raw(10.0, 20.0, 11.0, 90.0))?
                        .is_none(),
                    "the geometric Mercator pole remains outside the regular bank",
                );
                let SelectedRegionSource::Planar(seed) = select_planar_source(
                    Arc::clone(source),
                    shape.axes(),
                    held,
                    FieldDemand::NodeAttributes,
                )?
                else {
                    unreachable!()
                };
                let context =
                    SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
                let PreparedSourceImage {
                    proposal: plan,
                    preparation: _setup,
                } = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "generated output"),
                )?;
                assert!(matches!(
                    plan.assignment.admission,
                    TargetAdmission::RegionalPlane {
                        reverse_native: false
                    },
                ));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                assert!(matches!(
                    plan.assignment.layout.areal,
                    ArealLayout::Boundaries(..)
                ));
                assert!(!plan.phase.walks.rings.is_empty());
                assert!(
                    plan.assignment
                        .image
                        .points()
                        .iter()
                        .all(|point| point.x.is_finite() && point.y.is_finite())
                );
                Ok(())
            })
            .unwrap();
    }
}
