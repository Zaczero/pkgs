//! Actual constructor controls for shared fixed coordinate-map ownership.

use crate::crs::frame::Frame;
use crate::crs::{
    SpaceCoordinateRequest, SpaceCoordinateTransform, TransformOptions, runtime_state_snapshot,
};
use crate::geometry::Point;
use crate::geometry::space::{GeometryModel, Space};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn different_curve_models_share_the_actual_fixed_laea_map_but_not_a_changed_view() {
    // Source/target construction handles die before either request is lent.
    let (spherical, chart, shifted) = {
        let state = runtime_state_snapshot().unwrap();
        let frame = Frame::Crs("OGC:CRS84".into());
        let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let chart = Space::new(frame, GeometryModel::Chart).unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs".into(),
        ));
        let shifted = Space::planar(Frame::Crs(
            "+proj=laea +lat_0=10 +lon_0=11 +datum=WGS84 +units=m +type=crs".into(),
        ));
        (
            SpaceCoordinateTransform::new_at(
                &spherical,
                target.clone(),
                TransformOptions::default(),
                std::sync::Arc::clone(&state),
            )
            .unwrap(),
            SpaceCoordinateTransform::new_at(
                &chart,
                target,
                TransformOptions::default(),
                std::sync::Arc::clone(&state),
            )
            .unwrap(),
            SpaceCoordinateTransform::new_at(&chart, shifted, TransformOptions::default(), state)
                .unwrap(),
        )
    };
    let images = SpaceCoordinateTransform::with_requests(&[&spherical, &chart, &shifted], |held| {
        let [first_held, second_held, third_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        let relation = first_held
            .common_fixed_xy_map(second_held)?
            .expect("both genuine model-specific requests share their fixed native LAEA owner");
        assert!(first_held.common_fixed_xy_map(third_held)?.is_none());
        let receipts = held
            .iter()
            .map(SpaceCoordinateRequest::selection_policy_receipt)
            .collect::<Vec<_>>();
        let mut images = Vec::new();
        // Equal source XY on the shared meridian must use the same map.
        // This checks the relationship's wiring, not a sample-based factory.
        for latitude in [0.0, 15.0, 30.0] {
            let point = Point::new_raw_xy(1.0, latitude);
            let first = first_held.map_sample_xy(point)?;
            let second = second_held.map_sample_xy(point)?;
            let changed = third_held.map_sample_xy(point)?;
            assert_eq!((first.x, first.y), (second.x, second.y));
            assert_ne!((first.x, first.y), (changed.x, changed.y));
            relation.check()?;
            images.push(first);
        }
        for (request, receipt) in held.iter().zip(receipts) {
            assert_eq!(request.selection_policy_receipt(), receipt);
        }
        Ok(images)
    })
    .unwrap();
    drop((spherical, chart, shifted));
    assert_eq!(images.len(), 3);
    assert!(
        images
            .iter()
            .all(|point| point.x.is_finite() && point.y.is_finite())
    );
}

#[rstest::rstest]
#[case::epoch("OGC:CRS84", Some(2020.0))]
#[case::physical_height("EPSG:4979", None)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn shared_native_ownership_does_not_erase_ancillary_inputs(
    #[case] source: &str,
    #[case] epoch: Option<f64>,
) {
    let source = Space::new_planar(Some(source.into()), epoch).unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs".into(),
    ));
    let first =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    let second = first.for_invocation();
    SpaceCoordinateTransform::with_requests(&[&first, &second], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        if let Some(epoch) = epoch {
            assert_eq!(
                first_held.stage_invocation_context()?.source_epoch,
                Some(epoch)
            );
        } else {
            assert!(
                !first_held.horizontal_input_is_heightless()?,
                "this constructor must retain a physical-height ordinate policy"
            );
        }
        assert!(first_held.common_fixed_xy_map(second_held)?.is_none());
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect actual native adaptive programs")]
fn a_shared_adaptive_owner_is_not_a_fixed_coordinate_map() {
    let source = Space::planar(Frame::Crs("EPSG:4267".into()));
    let target = Space::planar(Frame::Crs("EPSG:3857".into()));
    let first =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    let second = first.for_invocation();
    SpaceCoordinateTransform::with_requests(&[&first, &second], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        let program = super::StageProgram::capture(first_held)?;
        assert!(
            matches!(
                program.native_programs(),
                Some(super::NativePrograms::Alternatives(_))
            ),
            "the actual factory must supply the adaptive root used by this counter-case"
        );
        assert!(first_held.common_fixed_xy_map(second_held)?.is_none());
        Ok(())
    })
    .unwrap();
}
