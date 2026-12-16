//! Native context admission from already admitted metadata, independently of
//! Python and CRS-provider configuration.

use super::{
    GeometryModel, ModelConstraint, RelationshipSpace, Space, SpaceRequest, SpaceResolver, SpaceUse,
};
use crate::crs::frame::{Frame, FrameError};
use crate::error::{Error, ErrorKind};
use crate::geometry::{CoordinateAxes, GeometryErrorKind, GeometryKind, Shape};

fn wgs84(model: GeometryModel) -> Space {
    Space {
        frame: Frame::Crs("EPSG:4326".into()),
        model,
    }
}

fn assert_model_mismatch(error: &Error) {
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::ModelMismatch { .. })
    ));
}

#[test]
fn point_collections_are_neutral_but_declared_empty_curves_are_not() {
    let points = Shape::geometry_collection(vec![
        Shape::empty_point(),
        Shape::typed_empty(GeometryKind::MultiPoint, CoordinateAxes::XY),
    ])
    .unwrap();
    let nested_points = Shape::geometry_collection(vec![points.clone()]).unwrap();
    assert_eq!(ModelConstraint::of(&nested_points), ModelConstraint::Points);
    let with_curve = Shape::geometry_collection(vec![
        points,
        Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY),
    ])
    .unwrap();
    assert_eq!(ModelConstraint::of(&with_curve), ModelConstraint::Declared);
    let empty = Shape::geometry_collection(Vec::new()).unwrap();
    assert_eq!(ModelConstraint::of(&empty), ModelConstraint::Declared);
}

#[test]
fn mixed_geographic_points_compare_but_need_explicit_construction_space() {
    let chart = wgs84(GeometryModel::Chart);
    let spherical = wgs84(GeometryModel::Spherical);
    for (left, right) in [(&chart, &spherical), (&spherical, &chart)] {
        left.compatible_points(right, "bearing").unwrap();
        assert_model_mismatch(
            &left
                .resolve_pair(
                    ModelConstraint::Points,
                    right,
                    ModelConstraint::Points,
                    SpaceUse::Construction,
                    "MultiPoint",
                )
                .unwrap_err(),
        );
        let mut resolver = SpaceResolver::from(SpaceRequest::Complete(spherical.clone()));
        resolver
            .push(left, ModelConstraint::Points, 0, "MultiPoint")
            .unwrap();
        resolver
            .push(right, ModelConstraint::Points, 1, "MultiPoint")
            .unwrap();
        assert_eq!(resolver.finish("MultiPoint").unwrap(), spherical);
    }
}

#[test]
fn opposite_curve_models_can_compare_per_row_but_cannot_form_one_result_column() {
    let spherical = wgs84(GeometryModel::Spherical);
    let chart = wgs84(GeometryModel::Chart);
    let relationship = RelationshipSpace::new(&spherical, &chart, "relate", None).unwrap();
    let point = Shape::empty_point();
    let curve = Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY);
    let mut output = SpaceResolver::default();

    let first = relationship
        .resolve(
            || (ModelConstraint::of(&curve), ModelConstraint::of(&point)),
            "relate",
        )
        .unwrap();
    assert_eq!(first.model(), GeometryModel::Spherical);
    output
        .push(first, ModelConstraint::Declared, 0, "union")
        .unwrap();

    let second = relationship
        .resolve(
            || (ModelConstraint::of(&point), ModelConstraint::of(&curve)),
            "relate",
        )
        .unwrap();
    assert_eq!(second.model(), GeometryModel::Chart);
    assert_model_mismatch(
        &output
            .push(second, ModelConstraint::Declared, 1, "union")
            .unwrap_err(),
    );
    assert_model_mismatch(
        &relationship
            .resolve(
                || (ModelConstraint::of(&curve), ModelConstraint::of(&curve)),
                "relate",
            )
            .unwrap_err(),
    );
}

#[test]
fn a_declared_curve_resolves_point_ambiguity_in_either_input_order() {
    let chart = wgs84(GeometryModel::Chart);
    let spherical = wgs84(GeometryModel::Spherical);
    for members in [
        [
            (&chart, ModelConstraint::Points),
            (&spherical, ModelConstraint::Points),
            (&spherical, ModelConstraint::Declared),
        ],
        [
            (&spherical, ModelConstraint::Declared),
            (&chart, ModelConstraint::Points),
            (&spherical, ModelConstraint::Points),
        ],
    ] {
        let mut resolver = SpaceResolver::default();
        for (index, (space, constraint)) in members.into_iter().enumerate() {
            resolver
                .push(space, constraint, index, "GeometryCollection")
                .unwrap();
        }
        assert_eq!(resolver.finish("GeometryCollection").unwrap(), spherical);
    }
}

#[test]
fn complete_space_cannot_override_a_native_curve_model() {
    let mut resolver = SpaceResolver::from(SpaceRequest::Complete(wgs84(GeometryModel::Spherical)));
    assert_model_mismatch(
        &resolver
            .push(
                &wgs84(GeometryModel::Chart),
                ModelConstraint::Declared,
                0,
                "lines",
            )
            .unwrap_err(),
    );
}

#[test]
fn geographic_crs_does_not_make_planar_points_geographic() {
    let planar = wgs84(GeometryModel::Planar);
    let spherical = wgs84(GeometryModel::Spherical);
    assert_model_mismatch(&planar.compatible_points(&spherical, "compare").unwrap_err());
}

#[test]
fn stored_identity_preserves_point_models_and_crs_labels() {
    let chart = wgs84(GeometryModel::Chart);
    let spherical = wgs84(GeometryModel::Spherical);
    chart
        .check_stored_identity(&chart.clone(), "index")
        .unwrap();
    chart.compatible_points(&spherical, "compare").unwrap();
    assert_model_mismatch(
        &chart
            .check_stored_identity(&spherical, "index")
            .unwrap_err(),
    );
    let alias = Space {
        frame: Frame::Crs("OGC:CRS84".into()),
        model: GeometryModel::Chart,
    };
    assert!(matches!(
        chart
            .check_stored_identity(&alias, "index")
            .unwrap_err()
            .kind(),
        ErrorKind::Frame(FrameError::CrsMismatch { .. }),
    ));
}

#[test]
fn absent_import_metadata_can_be_filled_but_native_context_cannot() {
    let spherical = wgs84(GeometryModel::Spherical);
    assert_eq!(
        Space::for_import(Frame::None, Some(&spherical), "WKB").unwrap(),
        spherical,
    );
    let mut resolver = SpaceResolver::from(SpaceRequest::Complete(spherical.clone()));
    assert!(matches!(
        resolver
            .push(&Space::default(), ModelConstraint::Points, 0, "points")
            .unwrap_err()
            .kind(),
        ErrorKind::Frame(FrameError::CrsMismatch { .. }),
    ));
    assert!(matches!(
        Space::for_import(spherical.frame, Some(&Space::default()), "WKB")
            .unwrap_err()
            .kind(),
        ErrorKind::Frame(FrameError::CrsMismatch { .. }),
    ));
}
