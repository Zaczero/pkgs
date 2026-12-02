//! Geographic common-bank controls through actual held native requests.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{
    CoordinateBoxDomain, NativePhaseKind, SpaceCoordinateTransform, TransformOptions,
};
use crate::geometry::space::{GeometryModel, Space};

fn inverse_gnomonic() -> SpaceCoordinateTransform {
    let source = Space::planar(Frame::Crs("+proj=gnom +R=1 +lat_0=45 +type=crs".into()));
    let target = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
}

#[rstest::rstest]
#[case::chart(GeometryModel::Chart)]
#[case::spherical(GeometryModel::Spherical)]
#[cfg_attr(miri, ignore = "Miri cannot prepare CRS requests")]
fn literal_identity_lends_an_ordinary_bank_without_a_native_walk(#[case] model: GeometryModel) {
    let space = Space::new(Frame::Crs("OGC:CRS84".into()), model).unwrap();
    let operation =
        SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            assert!(held.is_coordinate_identity());
            let observed = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let bounds = Bounds::new_raw(-1.0, -2.0, 3.0, 4.0);
            let proof = held
                .coordinate_geographic_boxes_regularity([(bounds, &observed)])?
                .expect("the actual identity has a complete ordinary XY bank");
            assert!(!proof.reversed()?);
            assert_eq!(proof.images()?, &[[
                Interval::from_bounds(-1.0, 3.0),
                Interval::from_bounds(-2.0, 4.0)
            ],]);
            assert!(
                held.coordinate_geographic_boxes_regularity([
                    (bounds, &observed),
                    (Bounds::new_raw(359.0, -2.0, 363.0, 4.0), &observed),
                ])?
                .is_none(),
                "identity cannot glue a second literal periodic copy into this bank"
            );
            assert!(
                held.coordinate_geographic_boxes_regularity([(
                    Bounds::new_raw(-1.0, 89.0, 1.0, 90.0),
                    &observed
                ),])?
                    .is_none(),
                "the pole is not an ordinary sheet"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn disconnected_inverse_gnomonic_images_exclude_a_pole_inside_the_discarded_hull() {
    inverse_gnomonic()
        .with_request(|held| {
            let points = [Point::new_raw_xy(-0.1, 0.5), Point::new_raw_xy(2.0, 1.1)];
            let bounds = [
                Bounds::new_raw(-0.100_001, 0.499_999, -0.099_999, 0.500_001),
                Bounds::new_raw(1.999_999, 1.099_999, 2.000_001, 1.100_001),
            ];
            let first = held.observe_sample(points[0])?;
            let second = held.observe_sample(points[1])?;
            for observation in [&first, &second] {
                assert!(
                    observation
                        .phases(NativePhaseKind::PreparedInput)
                        .iter()
                        .any(|phase| {
                            phase.mapping.method() == Some("gnom")
                                && phase.mapping.direction() == -1
                        }),
                    "the real inverse-Gnomonic occurrence supplies each authentic local center"
                );
            }
            let hull = Bounds::new_raw(-0.100_001, 0.499_999, 2.000_001, 1.100_001);
            let old = held
                .coordinate_box_image(hull, points[0])?
                .expect("the family still exposes a complete conservative hull image");
            assert!(
                old.geometric_reversed.is_none()
                    || old.domain != CoordinateBoxDomain::AdmittedXY
                    || old.image[1].upper() >= 90.0,
                "the discarded hull's projected north pole must not become a regional exclusion"
            );
            let before = held.selection_policy_receipt();
            let proof: crate::crs::CoordinateGeographicBoxRegularity<'_, '_> = held
                .coordinate_geographic_boxes_regularity([
                    (bounds[0], &first),
                    (bounds[1], &second),
                ])?
                .expect(
                    "observed complete pieces share one native visible hemisphere and target strip",
                );
            assert!(!proof.reversed()?);
            let excluded = proof.excluded_target_site()?;
            assert_eq!(excluded.y, 90.0);
            let images: &[[Interval; 2]] = proof.images()?;
            assert_eq!(images.len(), 2);
            for (image, actual) in images.iter().zip([first.mapped(), second.mapped()]) {
                assert!(image[0].lower() <= actual.x && actual.x <= image[0].upper());
                assert!(image[1].lower() <= actual.y && actual.y <= image[1].upper());
                assert!(image[1].upper() < excluded.y);
            }
            assert_eq!(before, held.selection_policy_receipt());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn a_pole_crossing_image_is_not_admitted_to_an_ordinary_target_sheet() {
    inverse_gnomonic()
        .with_request(|held| {
            let center = held.observe_sample(Point::new_raw_xy(0.0, 1.0))?;
            let bounds = Bounds::new_raw(-0.001, 0.999, 0.001, 1.001);
            assert!(
                held.coordinate_geographic_boxes_regularity([(bounds, &center)])?
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::west(-1.0)]
#[case::east(1.0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native inverse Mercator")]
fn a_closed_native_longitude_bank_is_not_a_second_periodic_copy(#[case] sign: f64) {
    let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
    let target = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let west = held.observe_sample(Point::new_raw_xy(-std::f64::consts::PI, 0.0))?;
            let east = held.observe_sample(Point::new_raw_xy(std::f64::consts::PI, 0.0))?;
            let bounds = Bounds::new_raw(
                sign * std::f64::consts::PI,
                0.0,
                sign * std::f64::consts::PI,
                0.0,
            );
            let observation = if sign < 0.0 { &west } else { &east };
            let proof = held
                .coordinate_geographic_boxes_regularity([(bounds, observation)])?
                .expect("a single closed cut spelling is an injective nonpolar image bank");
            assert!(!proof.reversed()?);
            let mapped = observation.mapped();
            assert!(proof.images()?.iter().all(|image| {
                image[0].lower() <= mapped.x
                    && mapped.x <= image[0].upper()
                    && image[1].lower() <= mapped.y
                    && mapped.y <= image[1].upper()
            }));
            assert!(
                held.coordinate_geographic_boxes_regularity([
                    (
                        Bounds::new_raw(-std::f64::consts::PI, 0.0, -std::f64::consts::PI, 0.0),
                        &west
                    ),
                    (
                        Bounds::new_raw(std::f64::consts::PI, 0.0, std::f64::consts::PI, 0.0),
                        &east
                    ),
                ])?
                .is_none(),
                "two distinct source copies cannot borrow that single-bank proof"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn periodic_inverse_mercator_copies_do_not_form_one_geographic_bank() {
    let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
    let target = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let first = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let second = held.observe_sample(Point::new_raw_xy(std::f64::consts::TAU, 0.0))?;
            assert!(
                first
                    .phases(NativePhaseKind::PreparedInput)
                    .iter()
                    .any(|phase| {
                        phase.mapping.method() == Some("merc") && phase.mapping.direction() == -1
                    })
            );
            assert!(
                held.coordinate_geographic_boxes_regularity([
                    (
                        Bounds::new_raw(-0.00001, -0.00001, 0.00001, 0.00001),
                        &first
                    ),
                    (
                        Bounds::new_raw(
                            std::f64::consts::TAU - 0.00001,
                            -0.00001,
                            std::f64::consts::TAU + 0.00001,
                            0.00001
                        ),
                        &second
                    ),
                ])?
                .is_none(),
                "different raw periodic copies cannot receive mutual physical injectivity"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn foreign_held_observation_and_empty_piece_list_supply_no_geographic_proof() {
    let first = inverse_gnomonic();
    let second = inverse_gnomonic();
    SpaceCoordinateTransform::with_requests(&[&first, &second], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        let observation = first_held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
        assert!(
            second_held
                .coordinate_geographic_boxes_regularity([(
                    Bounds::new_raw(-0.001, -0.001, 0.001, 0.001),
                    &observation
                ),])?
                .is_none(),
            "same endpoint definitions do not identify the held request"
        );
        assert!(
            first_held
                .coordinate_geographic_boxes_regularity([])?
                .is_none()
        );
        Ok(())
    })
    .unwrap();
}
