//! Actual held-request collar loans, distinct from box and point admission.

use super::{CoordinateDomainRelation, CoordinateDomainRequirement, CoordinateMapUse};
use crate::crs::frame::Frame;
use crate::crs::{SpaceCoordinateTransform, TransformOptions};
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{Bounds, Point};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn collar_loan_does_not_replace_the_excluded_cap_with_its_center() {
    let source = Space::new(
        Frame::Crs("+proj=longlat +R=3 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs("+proj=laea +R=3 +lon_0=17 +type=crs".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(17.0, 0.0))?;
            let whole = Bounds::new_raw(-180.0, -80.0, 180.0, 80.0);
            assert!(held.coordinate_box_regularity(whole)?.is_none());
            let loan = held
                .selected_map_domain([(whole, Some(&observation))], CoordinateMapUse::Geometry)?
                .unwrap();
            let [CoordinateDomainRequirement::AngularExclusion { reference }] =
                loan.requirements()?
            else {
                panic!("the actual native collar must not become a one-point exclusion");
            };
            assert_eq!(loan.reversed()?, Some(false));
            assert_eq!(
                loan.relation(Bounds::new_raw(
                    reference.x,
                    reference.y,
                    reference.x,
                    reference.y
                ))?,
                CoordinateDomainRelation::Excluded
            );
            // A successful outer boundary is insufficient to omit this interior cap.
            // A complete hole boundary can clear it; a point-sized hole cannot.
            let x = reference.x;
            let y = reference.y;
            for boundary in [
                Bounds::new_raw(x - 0.01, y - 0.01, x + 0.01, y - 0.01),
                Bounds::new_raw(x - 0.01, y + 0.01, x + 0.01, y + 0.01),
                Bounds::new_raw(x - 0.01, y - 0.01, x - 0.01, y + 0.01),
                Bounds::new_raw(x + 0.01, y - 0.01, x + 0.01, y + 0.01),
            ] {
                assert_eq!(loan.relation(boundary)?, CoordinateDomainRelation::Allowed);
                held.map_sample_xy(Point::new_raw_xy(boundary.minx(), boundary.miny()))?;
            }
            assert_eq!(
                loan.relation(Bounds::new_raw(x + 0.0001, y, x + 0.0002, y))?,
                CoordinateDomainRelation::Excluded
            );
            assert_eq!(
                loan.relation(Bounds::new_raw(181.0, 0.0, 182.0, 1.0))?,
                CoordinateDomainRelation::Unresolved
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn selected_domain_observations_are_bound_to_the_exact_held_request() {
    let source = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let target = Space::planar(Frame::Crs("+proj=eqc +datum=WGS84 +type=crs".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    SpaceCoordinateTransform::with_requests(&[&transform, &transform], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        let observation = first_held.observe_sample(Point::new_raw_xy(10.0, 5.0))?;
        let bounds = Bounds::new_raw(9.0, 4.0, 11.0, 6.0);
        assert!(
            first_held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Geometry)?
                .is_some()
        );
        assert!(
            second_held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Geometry)?
                .is_none()
        );
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual authority CRS records")]
fn fixed_equal_area_loan_retains_its_one_point_domain() {
    let source = Space::new(Frame::Crs("EPSG:4258".into()), GeometryModel::Spherical).unwrap();
    let target = Space::planar(Frame::Crs("EPSG:3035".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let seed = Point::new_raw_xy(10.0, 52.0);
            let observation = held.observe_sample(seed)?;
            let whole = Bounds::new_raw(-180.0, -80.0, 180.0, 80.0);
            let loan = held
                .selected_map_domain([(whole, Some(&observation))], CoordinateMapUse::Geometry)?
                .unwrap();
            let [CoordinateDomainRequirement::ExcludedPoint(reference)] = loan.requirements()?
            else {
                panic!("the fixed stable executor has a point exclusion, not the native collar");
            };
            let failed = held.observe_source_execution(*reference)?;
            failed.outcome().unwrap_err();
            assert_eq!(
                loan.relation(Bounds::new_raw(9.0, 51.0, 11.0, 53.0))?,
                CoordinateDomainRelation::Allowed
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn literal_collar_reference_uses_the_covered_periodic_copy() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let target = Space::planar(Frame::Crs("+proj=laea +R=3 +type=crs".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let far = Bounds::new_raw(-1.0, -1.0, 1.0, 1.0);
            let actual_cap = Bounds::new_raw(-180.1, -0.1, -179.9, 0.1);
            let loan = held
                .selected_map_domain(
                    [(far, None), (actual_cap, None)],
                    CoordinateMapUse::Geometry,
                )?
                .unwrap();
            let [CoordinateDomainRequirement::AngularExclusion { reference }] =
                loan.requirements()?
            else {
                panic!("native collar requirement expected");
            };
            // The first use has no cap. +180 is not the literal -180 component,
            // even though those two spellings identify one physical sphere site.
            assert!(actual_cap.minx() <= reference.x && reference.x <= actual_cap.maxx());
            assert!(actual_cap.miny() <= reference.y && reference.y <= actual_cap.maxy());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual authority CRS records")]
fn fixed_point_reference_uses_the_literal_source_lift() {
    let source = Space::planar(Frame::Crs("EPSG:4258".into()));
    let target = Space::planar(Frame::Crs("EPSG:3035".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let far = Bounds::new_raw(9.0, 51.0, 11.0, 53.0);
            let actual_point = Bounds::new_raw(189.9, -52.1, 190.1, -51.9);
            let loan = held
                .selected_map_domain(
                    [(far, None), (actual_point, None)],
                    CoordinateMapUse::Geometry,
                )?
                .unwrap();
            let [CoordinateDomainRequirement::ExcludedPoint(reference)] = loan.requirements()?
            else {
                panic!("fixed one-point requirement expected");
            };
            assert!(actual_point.minx() <= reference.x && reference.x <= actual_point.maxx());
            assert!(actual_point.miny() <= reference.y && reference.y <= actual_point.maxy());
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::forward(false)]
#[case::inverse(true)]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS metadata")]
fn mercator_loans_share_the_actual_forward_and_inverse_image_owner(#[case] inverse: bool) {
    let geographic = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let projected = Space::planar(Frame::Crs("EPSG:3857".into()));
    let (source, target, bounds, seed) = if inverse {
        (
            projected,
            geographic,
            Bounds::new_raw(-1_000_000.0, -500_000.0, 2_000_000.0, 1_500_000.0),
            Point::new_raw_xy(100_000.0, 200_000.0),
        )
    } else {
        (
            geographic,
            projected,
            Bounds::new_raw(-10.0, -5.0, 20.0, 15.0),
            Point::new_raw_xy(1.0, 2.0),
        )
    };
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            assert_eq!(held.is_raw_web_mercator_forward(), !inverse);
            assert!(
                held.in_core_operation().is_some(),
                "the actual held local owner is retained"
            );
            assert_eq!(
                held.raw_mercator_image(bounds).is_some(),
                !inverse,
                "the ordinary inverse uses its captured single-step profile, not raw reversal"
            );
            let image = held
                .coordinate_box_image(bounds, seed)?
                .expect("the actual forward/raw or inverse/single-step owner lends its image");
            assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
            let observation = held.observe_sample(seed)?;
            for purpose in [CoordinateMapUse::Geometry, CoordinateMapUse::Field] {
                let loan = held
                    .selected_map_domain([(bounds, Some(&observation))], purpose)?
                    .expect(
                        "the actual local domain must be reachable through selected-map issuance",
                    );
                assert!(loan.requirements()?.is_empty());
                assert_eq!(
                    loan.reversed()?,
                    matches!(purpose, CoordinateMapUse::Geometry).then_some(false)
                );
                assert_eq!(
                    loan.relation(Bounds::new_raw(seed.x, seed.y, seed.x, seed.y))?,
                    CoordinateDomainRelation::Allowed
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS metadata")]
fn raw_field_loans_keep_ingress_sheets_and_independent_use_domains() {
    let source = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
    let target = Space::planar(Frame::Crs("EPSG:3857".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            assert!(held.is_raw_web_mercator_forward());
            let uses = [
                (Bounds::new_raw(-175.0, -5.0, -165.0, 5.0), None),
                (Bounds::new_raw(165.0, -5.0, 175.0, 5.0), None),
            ];
            assert!(
                held.selected_map_domain(uses.iter().copied(), CoordinateMapUse::Geometry)?
                    .is_none(),
                "two seam-side fields do not supply one common geometry bank"
            );
            let fields = held
                .selected_map_domain(uses.iter().copied(), CoordinateMapUse::Field)?
                .unwrap();
            assert!(fields.requirements()?.is_empty());
            assert_eq!(fields.reversed()?, None);
            assert!(
                held.selected_map_domain(
                    [(Bounds::new_raw(350.0, -5.0, 351.0, 5.0), None)],
                    CoordinateMapUse::Field,
                )?
                .is_none(),
                "an alias enclosure is not the actual normalized ingress sheet"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS metadata")]
fn literal_identity_fields_need_no_ordinary_geometry_bank() {
    let frame = Frame::Crs("OGC:CRS84".into());
    let source = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let target = Space::planar(frame);
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let bounds = Bounds::new_raw(190.0, 0.0, 191.0, 1.0);
            assert!(held.is_coordinate_identity());
            assert!(
                held.coordinate_box_regularity(bounds)?.is_none(),
                "literal coordinate transport does not admit a physical source chart"
            );
            let field = held
                .selected_map_domain([(bounds, None)], CoordinateMapUse::Field)?
                .expect("independent literal inputs retain their actual identity domain");
            assert!(field.requirements()?.is_empty());
            assert_eq!(field.reversed()?, None);
            assert_eq!(field.relation(bounds)?, CoordinateDomainRelation::Allowed);
            let actual = held.map_sample_record(Point::new_raw_xy(190.5, 0.5))?;
            assert_eq!([actual.x, actual.y], [190.5, 0.5]);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS metadata")]
fn independent_fields_need_no_common_geographic_image_bank() {
    let source = Space::planar(Frame::Crs("EPSG:3857".into()));
    let target = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let bounds = Bounds::new_raw(-40_000_000.0, -100_000.0, 40_000_000.0, 100_000.0);
            assert!(held.in_core_operation().is_some());
            assert!(
                held.raw_mercator_image(bounds).is_none(),
                "ordinary inverse Mercator does not use the raw reversed executor"
            );
            assert_eq!(
                held.coordinate_box_image(bounds, Point::new_raw_xy(100_000.0, 20_000.0))?
                    .expect("the actual inverse owner retains finite field travel")
                    .domain,
                crate::crs::CoordinateBoxDomain::AdmittedXY,
            );
            let observation = held.observe_sample(Point::new_raw_xy(100_000.0, 20_000.0))?;
            assert!(
                held.coordinate_geographic_boxes_regularity([(bounds, &observation)])?
                    .is_none(),
                "the complete image crosses more than one longitude turn"
            );
            let field = held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Field)?
                .expect("finite independent field travel needs no common image bank");
            assert!(field.requirements()?.is_empty());
            assert_eq!(field.reversed()?, None);
            assert_eq!(field.relation(bounds)?, CoordinateDomainRelation::Allowed);
            Ok(())
        })
        .unwrap();
}
