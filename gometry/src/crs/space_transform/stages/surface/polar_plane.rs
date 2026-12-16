//! Regular plane domains from the complete captured native polar composition.
//!
//! Actual constructor poles and the same angular/affine walk determine topology.
//! Coordinate evaluation, source membership, fields and finite publication stay
//! with their existing owners; this module supplies no numerical executor.

use super::super::affine::ExactAffine;
use super::super::program::NativePrograms;
use super::super::{Backend, Projection, StageProgram};
use super::{AngularSurface, angular_walk, plane_walk, projection_events};
use crate::crs::in_core::bounds::polar::represented_pole;
use crate::crs::{FixedPlaneDomain, FixedPlaneMap, SpaceCoordinateRequest};
use crate::error::{ErrorKind, Result};
use crate::geometry::interval::Interval;
use crate::geometry::{ExactRational, TopologyDomain};

impl SpaceCoordinateRequest<'_> {
    /// Inspect this actual fixed owner for a positive regular plane domain.
    ///
    /// The captured walk and mutable invocation guards are fresh on each query.
    /// Only inert constructor mathematics is shared with other stage consumers.
    pub(in crate::crs) fn captured_fixed_plane_map(&self) -> Result<Option<FixedPlaneMap>> {
        let program = StageProgram::capture(self)?;
        let result = program.polar_plane_map();
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

impl StageProgram<'_, '_> {
    /// Compose regular topology through the complete actual fixed plane walk.
    fn polar_plane_map(&self) -> Result<Option<FixedPlaneMap>> {
        if self.external_motion
            || self.request.source_domain() != TopologyDomain::Cartesian
            || self.request.target_domain() != TopologyDomain::Cartesian
            || self.request.source_geographic_frame().is_some()
            || self.request.target_geographic_frame().is_some()
        {
            return Ok(None);
        }
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let Backend::Native { table } = &self.backend else {
            return Ok(None);
        };
        let Some(first) = events.first() else {
            return Ok(None);
        };
        if !first.stage.invocation.is_some_and(|context| {
            !context.requires_input_time || context.coordinate_epoch.or(self.source_epoch).is_some()
        }) || table
            .stages()
            .iter()
            .any(|stage| stage.frame.has_identity_phase != 0)
        {
            return Ok(None);
        }
        let mut projections = projection_events(events);
        let unbounded = [Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY); 4];
        let Some((inverse_index, inverse, inverse_projection)) = projections.next() else {
            // The native factory may cancel equal polar kernels and retain only
            // a plane affine. Qualify that actual complete walk, not its CRS names.
            let mut plane = super::LinearRun::new(unbounded);
            if !plane_walk(&mut plane, events)?
                || plane.geometric_reversed() != Some(false)
                || plane.take_affine_relation().is_none()
            {
                return Ok(None);
            }
            return Ok(Some(FixedPlaneMap::from_regular_domain(
                FixedPlaneDomain::Whole,
            )));
        };
        let Some((forward_index, forward, forward_projection)) = projections.next() else {
            return Ok(None);
        };
        if projections.next().is_some() {
            return Ok(None);
        }
        let (Projection::Polar(source), Projection::Polar(target)) =
            (inverse_projection, forward_projection)
        else {
            return Ok(None);
        };
        if inverse.key.direction >= 0 || forward.key.direction <= 0 {
            return Ok(None);
        }
        let represented = represented_pole;
        let (Some(source_pole), Some(target_pole)) = (
            represented(*source, inverse.frame.eccentricity_squared),
            represented(*target, forward.frame.eccentricity_squared),
        ) else {
            return Ok(None);
        };

        let (before_forward, after_forward) = events.split_around(forward_index);
        let (before_inverse, between_kernels) = before_forward.split_around(inverse_index);
        let mut prefix = super::LinearRun::new(unbounded);
        if !plane_walk(&mut prefix, before_inverse)? || !prefix.prepare_kernel(inverse)? {
            return Ok(None);
        }
        let Some(prefix_reversed) = prefix.geometric_reversed() else {
            return Ok(None);
        };
        let Some(prefix) = prefix.take_affine_relation() else {
            return Ok(None);
        };
        let mut angular = AngularSurface::radians();
        if !angular_walk(&mut angular, between_kernels)?
            || !angular.prepare(forward)
            || !angular.radian_axes()
        {
            return Ok(None);
        }
        let Some(latitude_reversed) = angular.latitude_reversed else {
            return Ok(None);
        };
        let mut suffix = super::LinearRun::new(unbounded);
        if !plane_walk(&mut suffix, after_forward)? {
            return Ok(None);
        }
        let Some(suffix_reversed) = suffix.geometric_reversed() else {
            return Ok(None);
        };
        if suffix.take_affine_relation().is_none()
            || prefix_reversed ^ angular.reversed ^ suffix_reversed
        {
            return Ok(None);
        }

        // Each polar kernel is orientation-preserving and regular away from
        // its omitted pole. The angular walk retains exact pole correspondence.
        let domain = if (source_pole == target_pole) ^ latitude_reversed {
            FixedPlaneDomain::Whole
        } else {
            let Some(origin) = source_origin(&prefix)? else {
                return Ok(None);
            };
            FixedPlaneDomain::Punctured(origin)
        };
        Ok(Some(FixedPlaneMap::from_regular_domain(domain)))
    }
}

/// Locate the raw inverse kernel's center through its actual affine preparation.
///
/// The current domain consumer uses represented point constraints. An exact
/// center not representable in that interface leaves this optional law unresolved
/// instead of moving the omitted pole to a rounded source coordinate.
pub(super) fn source_origin(prefix: &ExactAffine) -> Result<Option<[f64; 2]>> {
    let Some(inverse) = prefix.inverse_xy()? else {
        return Ok(None);
    };
    let mut origin = [0.0; 2];
    for (axis, output) in origin.iter_mut().enumerate() {
        let Some(exact) = inverse.coordinate(axis, [Some(0.0), Some(0.0), None, None])? else {
            return Ok(None);
        };
        let rounded = exact.round()?;
        if !rounded.is_finite() || !exact.try_cmp(&ExactRational::from_f64(rounded))?.is_eq() {
            return Ok(None);
        }
        *output = rounded;
    }
    Ok(Some(origin))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::Space;
    use crate::geometry::{Bounds, Point};

    #[rstest::rstest]
    #[case::same_pole(
        "EPSG:3413",
        "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=20 +x_0=400 +y_0=800 +datum=WGS84 +units=m +type=crs",
        None
    )]
    #[case::opposite_poles(
        "EPSG:3413",
        "+proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=12 +x_0=400 +y_0=800 +datum=WGS84 +units=m +type=crs",
        Some([0.0, 0.0])
    )]
    #[case::framed_source_puncture(
        "+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 +x_0=12000 +y_0=-23000 +datum=WGS84 +units=km +type=crs",
        "+proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=12 +x_0=400 +y_0=800 +datum=WGS84 +units=m +type=crs",
        Some([12.0, -23.0])
    )]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot inspect or execute native polar CRS owners"
    )]
    fn actual_native_polar_pairs_lend_their_regular_plane_domain(
        #[case] source: &str,
        #[case] target: &str,
        #[case] puncture: Option<[f64; 2]>,
    ) {
        let source = Space::planar(Frame::Crs(source.into()));
        let target = Space::planar(Frame::Crs(target.into()));
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(held.in_core_operation().is_none());
                let program = StageProgram::capture(held)?;
                let Backend::Native { table } = &program.backend else {
                    panic!("the authored target must retain its actual native owner");
                };
                assert_eq!(
                    table
                        .stages()
                        .iter()
                        .filter(|stage| matches!(
                            stage.kernel.projection(),
                            Some(Projection::Polar(_))
                        ))
                        .count(),
                    2,
                    "the control must exercise both actual polar constructors",
                );
                let receipt = held.selection_policy_receipt();
                let map = held.captured_fixed_plane_map()?.expect(
                    "the complete captured inverse/angular/forward walk supplies a plane law",
                );
                let domain = map.domain(Bounds::new_raw(-2.0, -3.0, 4.0, 5.0)).unwrap();
                match (puncture, domain) {
                    (None, FixedPlaneDomain::Whole) => {},
                    (Some(expected), FixedPlaneDomain::Punctured(origin)) => {
                        assert_eq!(origin, expected);
                    },
                    _ => panic!("the represented source pole alone determines the puncture"),
                }
                let mapped = held.map_sample_xy(Point::new_raw_xy(1.0, 2.0))?;
                assert!(mapped.x.is_finite() && mapped.y.is_finite());
                assert_eq!(receipt, held.selection_policy_receipt());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot inspect or execute native polar CRS owners"
    )]
    fn native_regular_plane_law_does_not_claim_representable_target_embedding() {
        let source = Space::planar(Frame::Crs("EPSG:3413".into()));
        let target = Space::planar(Frame::Crs(
            "+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 \
             +x_0=1e20 +y_0=1e20 +datum=WGS84 +units=m +type=crs"
                .into(),
        ));
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(held.in_core_operation().is_none());
                let map = held
                    .captured_fixed_plane_map()?
                    .expect("the actual fixed owner retains its positive plane law");
                assert!(matches!(
                    map.domain(Bounds::new_raw(1.0, 1.0, 2.0, 2.0)),
                    Some(FixedPlaneDomain::Whole),
                ));
                let first = held.map_sample_xy(Point::new_raw_xy(1.0, 1.0))?;
                let last = held.map_sample_xy(Point::new_raw_xy(2.0, 2.0))?;
                assert_eq!([first.x, first.y], [1e20, 1e20]);
                assert_eq!([last.x, last.y], [1e20, 1e20]);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native projected axis conventions")]
    fn reflected_native_polar_plane_does_not_lend_positive_orientation() {
        let source = Space::planar(Frame::Crs("EPSG:3413".into()));
        let target = Space::planar(Frame::Crs(
            r#"DERIVEDPROJCRS["Reflected polar plane",
                BASEPROJCRS["Polar base",
                    BASEGEOGCRS["WGS 84",
                        DATUM["World Geodetic System 1984",
                            ELLIPSOID["WGS 84",6378137,298.257223563,LENGTHUNIT["metre",1]]],
                        PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]]],
                    CONVERSION["Polar stereographic",
                        METHOD["Polar Stereographic (variant B)",ID["EPSG",9829]],
                        PARAMETER["Latitude of standard parallel",60,
                            ANGLEUNIT["degree",0.017453292519943295],ID["EPSG",8832]],
                        PARAMETER["Longitude of origin",20,
                            ANGLEUNIT["degree",0.017453292519943295],ID["EPSG",8833]],
                        PARAMETER["False easting",0,LENGTHUNIT["metre",1],ID["EPSG",8806]],
                        PARAMETER["False northing",0,LENGTHUNIT["metre",1],ID["EPSG",8807]]]],
                DERIVINGCONVERSION["Reflect easting",
                    METHOD["PROJ-based operation method: +proj=pipeline +step +proj=affine +s11=-1"]],
                CS[Cartesian,2],
                    AXIS["easting",east,ORDER[1],LENGTHUNIT["metre",1]],
                    AXIS["northing",north,ORDER[2],LENGTHUNIT["metre",1]]]"#
                .into(),
        ));
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(held.in_core_operation().is_none());
                let mut reflected = false;
                held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                    if stage.event() == crate::crs::StageEvent::Kernel
                        && let crate::crs::StageKernel::Affine(affine) = stage.kernel()?
                    {
                        let matrix = if stage.direction() > 0 {
                            affine.forward
                        } else {
                            affine.reverse
                        };
                        reflected |= matrix[0] * matrix[5] - matrix[1] * matrix[4] < 0.0;
                    }
                    Ok(())
                })?;
                assert!(
                    reflected,
                    "the actual factory walk retains the deriving affine reflection"
                );
                let center = held.map_sample_xy(crate::geometry::Point::new_raw_xy(0.0, 0.0))?;
                let east = held.map_sample_xy(crate::geometry::Point::new_raw_xy(1000.0, 0.0))?;
                let north = held.map_sample_xy(crate::geometry::Point::new_raw_xy(0.0, 1000.0))?;
                assert!(
                    (east.x - center.x) * (north.y - center.y)
                        - (east.y - center.y) * (north.x - center.x)
                        < 0.0,
                    "native coordinates independently establish the net local reversal"
                );
                assert!(held.captured_fixed_plane_map()?.is_none());
                Ok(())
            })
            .unwrap();
    }
}
