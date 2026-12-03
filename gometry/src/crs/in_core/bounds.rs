//! Directional domains and candidate images of actual projection constructors.
//!
//! Family relations are shared by in-core and captured-native adapters. The
//! legacy candidate-image entry remains nomination only; directional entry
//! points separately qualify their ordinary domains and branch banks. Adaptive
//! selection, native execution and selected-source membership stay outside.

use super::kernel::{DEG_TO_RAD, RAD_TO_DEG};
use super::params::Projected;
use super::{InCoreTransform, LONGITUDE_OVERSHOOT, ProjSetup, tmerc, webmerc};
use crate::geometry::Bounds;
use crate::geometry::interval::Interval;

pub(in crate::crs) mod azimuthal;
pub(in crate::crs) mod conformal;
pub(in crate::crs) mod conic;
pub(in crate::crs) mod cylindrical;
pub(in crate::crs) mod equal_area_cone;
mod fixed;
pub(in crate::crs) use fixed::PreparedFixed;
pub(in crate::crs) mod latitude;
pub(in crate::crs) mod meridional_cone;
pub(in crate::crs) mod orthographic;
pub(in crate::crs) mod polar;
pub(in crate::crs) mod pseudocylindrical;
pub(in crate::crs) mod raw_mercator;
pub(in crate::crs) mod sinusoidal;
pub(in crate::crs) mod sterea;
pub(in crate::crs) mod transverse;
pub(in crate::crs) mod trig_pseudocylindrical;
pub(in crate::crs) mod trigonometry;

pub(in crate::crs) use trigonometry::sin_cos_bounds;

/// A family-owned directional image with independent regular-domain evidence.
pub(in crate::crs) struct ProjectionImage {
    /// Outer finite-success coordinates, not selected-source membership.
    pub(in crate::crs) xy: [Interval; 2],
    /// Geometric coordinate-bank orientation when this family can issue it.
    /// A polar pole/cut outer range leaves this absent; its physical quotient
    /// law is consumed separately by the request's source/target model owner.
    pub(in crate::crs) reversed: Option<bool>,
    /// Ordinary directional domain, independent of point execution failures.
    pub(in crate::crs) domain_admitted: bool,
}

/// Proved outer preimage of a target box under the actual directional map.
///
/// Providers return `None` if they cannot issue a cover. That is distinct from
/// proving that no source position can reach the target box.
pub(in crate::crs) enum SourceCover {
    /// No source position in the supplied box can reach the target box.
    Empty,
    /// Source coordinates enclosing all finite successful preimages.
    Bounds([Interval; 2]),
}

impl InCoreTransform {
    /// Enclose a literal source box under this actual fixed operation.
    ///
    /// `None` means no useful finite enclosure is supplied. A successful result
    /// covers all defined images, including both longitude banks when the
    /// inverse transverse-Mercator box crosses its geographic output cut.
    /// No new operation is selected or executed through a native cache.
    pub(in crate::crs) fn candidate_forward_bounds(&self, bounds: Bounds) -> Option<Vec<Bounds>> {
        match self {
            Self::Two {
                inverse: ProjSetup::Tmerc(source),
                forward: ProjSetup::WebMercator(target),
            } => transverse_to_mercator(source, target, bounds),
            Self::RawWebMercatorForward | Self::RawWebMercatorInverse => {
                self.raw_mercator_box(bounds).map(|bounds| vec![bounds])
            },
            Self::One(_) | Self::Two { .. } => None,
        }
    }
}

/// Bound straight source-box paths through the actual inverse series, then
/// evaluate the target's monotone longitude/latitude rectangle images.
fn transverse_to_mercator(
    source: &Projected<tmerc::Tmerc>,
    target: &Projected<webmerc::WebMerc>,
    bounds: Bounds,
) -> Option<Vec<Bounds>> {
    let neighborhood = source.inverse_neighborhood(bounds)?;
    let longitude = neighborhood.longitude;
    let latitude = neighborhood.latitude;
    let [longitude_radius, latitude_radius] = source.setup.inverse_angular_radius(
        neighborhood.easting,
        neighborhood.radius,
        latitude * DEG_TO_RAD,
    )?;
    let latitude_radius = (latitude_radius * RAD_TO_DEG).next_up();
    let south = (latitude - latitude_radius).next_down();
    let north = (latitude + latitude_radius).next_up();
    if south <= -90.0 || north >= 90.0 {
        return None;
    }
    let longitude_radius = (longitude_radius * RAD_TO_DEG).next_up();
    let west = (longitude - longitude_radius).next_down();
    let east = (longitude + longitude_radius).next_up();
    let mut output = Vec::with_capacity(2);

    // adjlon deliberately permits a small radian overshoot at either bank.
    // Preserve it instead of clipping valid fixed-executor images to ±180°.
    let bank = (180.0 + LONGITUDE_OVERSHOOT * RAD_TO_DEG).next_up();
    if longitude_radius >= 180.0 || east - west >= 360.0 {
        append_rectangle(target, -bank, south, bank, north, &mut output)?;
    } else if west < -180.0 {
        append_rectangle(target, -bank, south, east, north, &mut output)?;
        append_rectangle(target, west + 360.0, south, bank, north, &mut output)?;
    } else if east > 180.0 {
        append_rectangle(target, west, south, bank, north, &mut output)?;
        append_rectangle(target, -bank, south, east - 360.0, north, &mut output)?;
    } else {
        append_rectangle(target, west, south, east, north, &mut output)?;
    }
    Some(output)
}

/// The selected framed Web Mercator is monotone on each finite geographic bank.
fn append_rectangle(
    target: &Projected<webmerc::WebMerc>,
    west: f64,
    south: f64,
    east: f64,
    north: f64,
    output: &mut Vec<Bounds>,
) -> Option<()> {
    let frame = target.frame;
    let radius = Interval::exact(target.setup.radius());
    let scale = Interval::exact(frame.axis_scale.inverse());
    // Web Mercator retains literal longitude. Its relative-longitude owner
    // also handles a finite input whose difference from the origin overflows.
    let x = Interval::from_bounds(
        frame.relative_longitude_radians(west, false),
        frame.relative_longitude_radians(east, false),
    )
    .mul(radius)
    .add(Interval::exact(frame.x_0))
    .mul(scale);
    let phi = Interval::from_bounds(south, north).mul(Interval::exact(DEG_TO_RAD));
    let y = conformal::isometric(phi, Interval::exact(0.0))?
        .mul(radius)
        .add(Interval::exact(frame.y_0))
        .mul(scale);
    if ![x.lower(), x.upper(), y.lower(), y.upper()]
        .into_iter()
        .all(f64::is_finite)
    {
        return None;
    }
    output.push(Bounds::new_raw(x.lower(), y.lower(), x.upper(), y.upper()));
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::in_core::{InCoreStep, UtmZone, transform_in_core_xy_batch};
    use crate::geographic::GeodeticPole;
    use crate::numeric::AxisScale;

    #[rstest::rstest]
    #[case::forward(InCoreTransform::RawWebMercatorForward, Bounds::new_raw(-10.0, -5.0, 20.0, 15.0), 4_000_000.0)]
    #[case::inverse(InCoreTransform::RawWebMercatorInverse, Bounds::new_raw(-1_000_000.0, -500_000.0, 2_000_000.0, 1_500_000.0), 40.0)]
    fn raw_mercator_candidates_cover_the_actual_directional_executor(
        #[case] operation: InCoreTransform,
        #[case] source: Bounds,
        #[case] maximum_span: f64,
    ) {
        let images = operation
            .candidate_forward_bounds(source)
            .expect("raw image owner is available");
        assert_eq!(images.len(), 1);
        let image = images[0];
        assert!(image.maxx() - image.minx() < maximum_span);
        assert!(image.maxy() - image.miny() < maximum_span);
        for (x, y) in [
            (source.minx(), source.miny()),
            (source.maxx(), source.maxy()),
            (
                source.minx().midpoint(source.maxx()),
                source.miny().midpoint(source.maxy()),
            ),
        ] {
            let mut x = [x];
            let mut y = [y];
            transform_in_core_xy_batch(&operation, &mut x, &mut y).unwrap();
            assert!(image.minx() <= x[0] && x[0] <= image.maxx());
            assert!(image.miny() <= y[0] && y[0] <= image.maxy());
        }
    }

    #[test]
    fn fixed_utm_candidate_images_cover_interior_and_both_longitude_banks() {
        // Local parcels, a wide equatorial box, and the zone-60 date line
        // exercise different interior extrema and the inverse's output cut.
        for (name, zone, bounds) in [
            (
                "northern parcel",
                UtmZone {
                    pole: GeodeticPole::North,
                    central_meridian: 9.0,
                },
                Bounds::new_raw(499_000.0, 4_400_000.0, 501_000.0, 4_402_000.0),
            ),
            (
                "southern equator",
                UtmZone {
                    pole: GeodeticPole::South,
                    central_meridian: 153.0,
                },
                Bounds::new_raw(200_000.0, 9_900_000.0, 800_000.0, 10_100_000.0),
            ),
            (
                "date line",
                UtmZone {
                    pole: GeodeticPole::North,
                    central_meridian: 177.0,
                },
                Bounds::new_raw(800_000.0, -100_000.0, 900_000.0, 100_000.0),
            ),
        ] {
            let operation = InCoreTransform::utm_to_web_mercator(zone);
            let images = operation.candidate_forward_bounds(bounds).expect(name);
            for x in [
                bounds.minx(),
                bounds.minx().midpoint(bounds.maxx()),
                bounds.maxx(),
            ] {
                for y in [
                    bounds.miny(),
                    bounds.miny().midpoint(bounds.maxy()),
                    bounds.maxy(),
                ] {
                    let mut x = [x];
                    let mut y = [y];
                    transform_in_core_xy_batch(&operation, &mut x, &mut y).unwrap();
                    assert!(
                        images.iter().any(|image| image.minx() <= x[0]
                            && x[0] <= image.maxx()
                            && image.miny() <= y[0]
                            && y[0] <= image.maxy()),
                        "{name}: ({}, {}) outside candidate images",
                        x[0],
                        y[0],
                    );
                }
            }
            if name == "northern parcel" {
                // A regional enclosure must not silently become a world box.
                assert!(
                    images
                        .iter()
                        .all(|image| image.maxx() - image.minx() < 10_000.0)
                );
                assert!(
                    images
                        .iter()
                        .all(|image| image.maxy() - image.miny() < 10_000.0)
                );
            } else if name == "date line" {
                assert!(images.iter().any(|image| image.minx() > 19_000_000.0));
                assert!(images.iter().any(|image| image.maxx() < -19_000_000.0));
            }
        }
    }

    #[test]
    fn fixed_candidate_images_preserve_framed_units_and_false_origins() {
        let mut source = tmerc::wgs84_utm_projected(UtmZone {
            pole: GeodeticPole::South,
            central_meridian: -177.0,
        });
        let mut target = webmerc::WGS84_WEB_MERCATOR;
        source.frame.axis_scale = AxisScale::from_unit_to_metre(0.3048).unwrap();
        target.frame.axis_scale = AxisScale::from_unit_to_metre(1_000.0).unwrap();
        target.frame.x_0 = 23_000.0;
        target.frame.y_0 = -41_000.0;
        target.frame.lon_0_deg = -31.0;
        let operation = InCoreTransform::Two {
            inverse: ProjSetup::Tmerc(source),
            forward: ProjSetup::WebMercator(target),
        };
        let source_bounds = Bounds::new_raw(
            499_000.0 / 0.3048,
            9_900_000.0 / 0.3048,
            501_000.0 / 0.3048,
            9_902_000.0 / 0.3048,
        );
        let images = operation.candidate_forward_bounds(source_bounds).unwrap();
        let mut x = [500_000.0 / 0.3048];
        let mut y = [9_901_000.0 / 0.3048];
        transform_in_core_xy_batch(&operation, &mut x, &mut y).unwrap();
        assert!(images.iter().any(|image| image.minx() <= x[0]
            && x[0] <= image.maxx()
            && image.miny() <= y[0]
            && y[0] <= image.maxy()));
        assert!(
            images
                .iter()
                .all(|image| image.maxx() - image.minx() < 10.0)
        );
    }

    #[test]
    fn fixed_point_candidate_encloses_the_executor_on_the_correct_bank() {
        let operation = InCoreTransform::utm_to_web_mercator(UtmZone {
            pole: GeodeticPole::North,
            central_meridian: 177.0,
        });
        let mut x = [850_000.0];
        let mut y = [123_456.0];
        let images = operation
            .candidate_forward_bounds(Bounds::new_raw(x[0], y[0], x[0], y[0]))
            .unwrap();
        transform_in_core_xy_batch(&operation, &mut x, &mut y).unwrap();
        assert_eq!(images.len(), 1);
        let bounds = images[0];
        assert!((bounds.minx()..=bounds.maxx()).contains(&x[0]));
        assert!((bounds.miny()..=bounds.maxy()).contains(&y[0]));
        assert!(
            bounds.maxx() < -19_000_000.0,
            "point is on the western bank"
        );
        // A date-line-adjacent point still admits centimetre-scale pruning.
        assert!(bounds.maxx() - bounds.minx() < 0.01);
        assert!(bounds.maxy() - bounds.miny() < 0.01);
    }

    #[test]
    fn undefined_coarse_boxes_supply_no_candidate_exclusion() {
        let operation = InCoreTransform::utm_to_web_mercator(UtmZone {
            pole: GeodeticPole::North,
            central_meridian: 9.0,
        });
        assert!(
            operation
                .candidate_forward_bounds(Bounds::new_raw(
                    -30_000_000.0,
                    0.0,
                    30_000_000.0,
                    1_000.0,
                ))
                .is_none()
        );
        assert!(
            InCoreTransform::One(InCoreStep::Forward(ProjSetup::WebMercator(
                webmerc::WGS84_WEB_MERCATOR
            ),))
            .candidate_forward_bounds(Bounds::new_raw(0.0, 0.0, 1.0, 1.0,))
            .is_none()
        );
    }
}
