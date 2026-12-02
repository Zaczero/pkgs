//! Captured horizon-domain facts and original angular-carrier curve banks.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Projection, inspect_kernel};
use crate::crs::{
    CoordinateDomainRequirement, CoordinateMapUse, SpaceCoordinateTransform, StageKernel,
    TransformOptions,
};
use crate::geographic::spherical_angles::OriginalSphericalCarrier;
use crate::geometry::Point;
use crate::geometry::space::{GeometryModel, Space};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native angular preparation")]
fn excluded_reference_keeps_the_actual_native_near_cut_fast_band() {
    use crate::crs::space_transform::stages::linear::{OVER, SKIP_PREPARE};
    use crate::crs::space_transform::stages::{Backend, StageProgram};
    let source = Space::new(
        Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=ortho +lon_0=30 +lat_0=20 +R=6371000 +type=crs".into(),
    ));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let reference = Point::new_raw_xy(-150.0, -20.0);
            assert!(
                held.observe_source_execution(reference)?.outcome().is_err(),
                "the actual antipode remains a native failure, not a successful sample"
            );
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the actual native preparation path is required")
            };
            let stage = table
                .stages()
                .iter()
                .find(|stage| {
                    matches!(stage.kernel.projection(), Some(Projection::Orthographic(_)))
                })
                .unwrap();
            assert_eq!(
                stage.flags & (OVER | SKIP_PREPARE),
                0,
                "the default native factory must exercise longitude preparation, not bypass it"
            );
            let input = source_box_input(Bounds::new_raw(
                reference.x,
                reference.y,
                reference.x,
                reference.y,
            ));
            let path = program.directional_path(input, None)?.unwrap();
            let domain = path.angular_domain().unwrap();
            assert!(
                domain.prepared[0].upper() - domain.prepared[0].lower() < 1e-10,
                "the actual native adjlon fast band preserves this point enclosure"
            );
            assert!(
                domain
                    .profile
                    .guard_range([domain.prepared[0], domain.prepared[1],])
                    .unwrap()
                    .upper()
                    < 0.0,
                "a verified excluded reference is not replaced by a full-longitude hull"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::sphere(
    "+proj=longlat +R=6371000 +type=crs",
    "+proj=ortho +lon_0=30 +lat_0=20 +R=6371000 +type=crs",
    0
)]
#[case::ellipsoid(
    "OGC:CRS84",
    "+proj=ortho +lon_0=30 +lat_0=20 +datum=WGS84 +units=m +type=crs",
    1
)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native orthographic capture"
)]
fn native_horizon_normal_arc_preserves_composed_forms_and_separate_bank_evidence(
    #[case] source_crs: &str,
    #[case] target_crs: &str,
    #[case] ellipsoidal: i32,
) {
    use crate::crs::space_transform::stages::Backend;
    let source = Space::new(Frame::Crs(source_crs.into()), GeometryModel::Spherical).unwrap();
    let target = Space::planar(Frame::Crs(target_crs.into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform.with_request(|held| {
        let first = Point::new_raw_xy(120.0, 0.0);
        let last = Point::new_raw_xy(30.0, -70.0);
        let observation = held.observe_sample(first)?;
        held.observe_sample(Point::new_raw_xy(101.118_278_769_093_11, -41.641_143_267_909_79))?;
        held.observe_sample(last)?;
        let bounds = Bounds::new_raw(
            30.0_f64.next_down(), (-70.0_f64).next_down(),
            120.0_f64.next_up(), 0.0_f64.next_up(),
        );
        let loan = held.selected_map_domain(
            [(bounds, Some(&observation))], CoordinateMapUse::Geometry,
        )?.unwrap();
        assert!(loan.requirements()?.iter().any(|requirement| {
            matches!(requirement, CoordinateDomainRequirement::AngularExclusion { .. })
        }));
        assert!(loan.reversed()?.is_none(), "a horizon primitive does not issue a regional-plane orientation");
        let frame = held.source_geographic_frame().unwrap();
        let rays = [frame.spherical_direction(first)?, frame.spherical_direction(last)?];
        let arc = CoordinateNormalArc::from_positive_minor(bounds, &rays);
        let relation = loan.relation_normal_arc(&arc)?;
        assert_eq!(relation.native_domain, CoordinateDomainRelation::Allowed);
        let DomainKind::Angular { program, key, .. } = &loan.kind else { panic!("captured angular loan required") };
        let Backend::Native { .. } = &program.backend else {
            panic!("an actual native orthographic constructor is required")
        };
        let raw = inspect_kernel(held, |candidate, kernel| {
            if candidate == *key && let StageKernel::Orthographic(raw) = kernel {
                Some(raw)
            } else {
                None
            }
        });
        assert_eq!(raw.ellipsoidal, ellipsoidal);
        let path = program.directional_path_with_normals(source_box_input(bounds), None)?.unwrap();
        let domain = path.angular_domain().filter(|domain| domain.key == *key).unwrap();
        let AngularDomainProfile::Orthographic(profile) = domain.profile else { panic!("actual orthographic profile required") };
        let basis = domain.normal_basis.unwrap();
        let form = basis.view_form(profile.normal_center())?;
        let first_form = exact_dot(&form, &rays[0])?;
        let last_form = exact_dot(&form, &rays[1])?;
        let original = frame.original_spherical_carrier([first, last])?;
        let OriginalSphericalCarrier::Minor(original) = original else {
            panic!("the admitted original minor carrier must retain its angle expressions")
        };
        let original_terms = original.endpoints().iter().map(|endpoint| {
            let (longitude_quarters, longitude_radians) = endpoint.longitude().components();
            let (latitude_quarters, latitude_radians) = endpoint.latitude().components();
            Ok([
                longitude_quarters.round()?, longitude_radians.round()?,
                latitude_quarters.round()?, latitude_radians.round()?,
            ])
        }).collect::<Result<Vec<_>>>()?;
        eprintln!(
            "captured center={:?} rays={rays:?} form={:?} endpoint_values={:?} signs={:?} native={:?} original_quarter_radian_terms={original_terms:?}",
            profile.normal_center(),
            [form[0].round()?, form[1].round()?, form[2].round()?],
            [first_form.round()?, last_form.round()?],
            [first_form.try_cmp(&ExactRational::zero())?, last_form.try_cmp(&ExactRational::zero())?],
            relation.native_domain,
        );
        assert!(first_form.is_zero(), "the composed meridian products retain the represented horizon equality");
        assert!(loan.has_original_spherical_curve_bank(&original)?);
        assert!(loan.reversed()?.is_none(), "curve rank is not a 2D Jacobian sign");
        // The second exact sign is measured, not guessed from successful
        // coordinate samples or promoted to a whole-current common-plane law.
        let outside = CoordinateNormalArc::from_positive_minor(
            Bounds::new_raw(29.0, -70.0, 120.0, 0.0), &rays,
        );
        assert_eq!(
            loan.relation_normal_arc(&outside)?.native_domain,
            CoordinateDomainRelation::Unresolved,
        );
        Ok(())
    }).unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native EPS10 visibility")]
fn native_visibility_collar_admits_a_carrier_without_granting_areal_orientation() {
    let source = Space::new(
        Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=ortho +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let first = Point::new_raw_xy(90.0 + 2e-9, 0.0);
            let last = Point::new_raw_xy(90.0 + 3e-9, 1.0);
            let observation = held.observe_sample(first)?;
            held.observe_sample(last)?;
            let whole = Bounds::new_raw(first.x, 0.0, 171.0, 1.0);
            let loan = held
                .selected_map_domain([(whole, Some(&observation))], CoordinateMapUse::Geometry)?
                .unwrap();
            let frame = held.source_geographic_frame().unwrap();
            let rays = [
                frame.spherical_direction(first)?,
                frame.spherical_direction(last)?,
            ];
            let arc = CoordinateNormalArc::from_positive_minor(
                Bounds::new_raw(first.x, 0.0, last.x, 1.0),
                &rays,
            );
            let relation = loan.relation_normal_arc(&arc)?;
            assert_eq!(relation.native_domain, CoordinateDomainRelation::Allowed);
            assert_eq!(loan.reversed()?, None);

            let original = frame.original_spherical_carrier([first, last])?;
            let OriginalSphericalCarrier::Minor(original) = original else {
                panic!("the actual original minor carrier is required")
            };
            assert!(
                loan.has_original_spherical_curve_bank(&original)?,
                "rank-two curve injection is separate from closed-hemisphere containment"
            );

            let first = Point::new_raw_xy(170.0, 0.0);
            let last = Point::new_raw_xy(171.0, 1.0);
            held.observe_source_execution(first)?.outcome().unwrap_err();
            let rays = [
                frame.spherical_direction(first)?,
                frame.spherical_direction(last)?,
            ];
            let arc = CoordinateNormalArc::from_positive_minor(
                Bounds::new_raw(first.x, 0.0, last.x, 1.0),
                &rays,
            );
            let relation = loan.relation_normal_arc(&arc)?;
            assert_eq!(relation.native_domain, CoordinateDomainRelation::Excluded);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::sphere(
    "+proj=longlat +R=1 +type=crs",
    "+proj=ortho +R=1 +lat_0=0 +lon_0=0 +type=crs"
)]
#[case::ellipsoid(
    "OGC:CRS84",
    "+proj=ortho +datum=WGS84 +lat_0=0 +lon_0=0 +units=m +type=crs"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native carrier capture")]
fn original_carrier_rank_zero_remains_unresolved_without_excluding_the_source(
    #[case] source_crs: &str,
    #[case] target_crs: &str,
) {
    let source = Space::new(Frame::Crs(source_crs.into()), GeometryModel::Spherical).unwrap();
    let target = Space::planar(Frame::Crs(target_crs.into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let first = Point::new_raw_xy(0.0, -30.0);
            let last = Point::new_raw_xy(0.0, 30.0);
            let observation = held.observe_sample(first)?;
            held.observe_sample(last)?;
            // A complete but deliberately loose enclosure reaches the back
            // hemisphere, exercising the conditional producer rather than a
            // complete-box fast path.
            let loan = held
                .selected_map_domain(
                    [(
                        Bounds::new_raw(-1.0, -80.0, 179.0, 80.0),
                        Some(&observation),
                    )],
                    CoordinateMapUse::Geometry,
                )?
                .unwrap();
            assert!(!loan.requirements()?.is_empty());
            let original = held
                .source_geographic_frame()
                .unwrap()
                .original_spherical_carrier([first, last])?;
            let OriginalSphericalCarrier::Minor(original) = original else {
                panic!("the original meridian carrier must be admitted")
            };
            assert!(!loan.has_original_spherical_curve_bank(&original)?);
            assert!(loan.reversed()?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native ellipsoidal capture")]
fn ellipsoidal_carrier_rank_uses_the_forward_quadratic_not_spherical_rows() {
    use crate::crs::space_transform::stages::Backend;

    // rf=2 gives es=3/4 exactly. At a 45-degree centre the forward
    // kernel direction is near (1/4,0,1). The original angular enclosure
    // through rounded atan(4) cannot separate this carrier from rank loss;
    // substituting spherical rows would give a robust nonzero determinant.
    let source = Space::new(
        Frame::Crs("+proj=longlat +a=1 +rf=2 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=ortho +lon_0=0 +lat_0=45 +a=1 +rf=2 +type=crs".into(),
    ));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let first = Point::new_raw_xy(90.0, 0.0);
            let last = Point::new_raw_xy(0.0, 4.0_f64.atan().to_degrees());
            let observation = held.observe_sample(first)?;
            held.observe_sample(last)?;
            let loan = held
                .selected_map_domain(
                    [(
                        Bounds::new_raw(-1.0, -80.0, 179.0, 80.0),
                        Some(&observation),
                    )],
                    CoordinateMapUse::Geometry,
                )?
                .unwrap();
            let DomainKind::Angular { program, key, .. } = &loan.kind else {
                panic!("the actual source enclosure must issue the conditional angular loan")
            };
            let Backend::Native { .. } = &program.backend else {
                panic!("the actual native constructor is required")
            };
            let raw = inspect_kernel(held, |candidate, kernel| {
                if candidate == *key
                    && let StageKernel::Orthographic(raw) = kernel
                {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(raw.ellipsoidal, 1);
            assert_eq!(raw.eccentricity_squared, 0.75);
            let frame = held.source_geographic_frame().unwrap();
            let rays = [
                frame.spherical_direction(first)?,
                frame.spherical_direction(last)?,
            ];
            let arc = CoordinateNormalArc::from_positive_minor(
                Bounds::new_raw(
                    0.0_f64.next_down(),
                    0.0_f64.next_down(),
                    90.0_f64.next_up(),
                    last.y.next_up(),
                ),
                &rays,
            );
            assert_eq!(
                loan.relation_normal_arc(&arc)?.native_domain,
                CoordinateDomainRelation::Allowed
            );
            let original = frame.original_spherical_carrier([first, last])?;
            let OriginalSphericalCarrier::Minor(original) = original else {
                panic!("the two source sites must retain an original minor carrier")
            };
            assert!(
                !loan.has_original_spherical_curve_bank(&original)?,
                "native success does not supply rank two on this ellipsoidal carrier"
            );
            assert!(loan.reversed()?.is_none());
            Ok(())
        })
        .unwrap();
}
