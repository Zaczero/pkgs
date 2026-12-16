//! Framed directional bounds of the actual admitted in-core operation.
//!
//! Fixed and captured-native consumers share the same family relations below
//! their adapters. This owner composes the existing in-core axis scale, false
//! origins and geographic longitude convention without invoking another map.

use super::azimuthal::Azimuthal;
use super::equal_area_cone::EqualAreaCone;
use super::{ProjectionImage, SourceCover, conformal, conic, polar, transverse};
use crate::crs::in_core::params::ProjectionFrame;
use crate::crs::in_core::{InCoreStep, InCoreTransform, ProjSetup, TmercDirectionalTerms};
use crate::geographic::GeodeticPole;
use crate::geometry::Bounds;
use crate::geometry::interval::Interval;

#[derive(Clone, Copy)]
enum Family {
    Transverse(TmercDirectionalTerms),
    Conic { parameters: [f64; 3], es: f64 },
    Polar { parameters: [f64; 3], es: f64 },
    Mercator { radius: f64 },
    Azimuthal(Azimuthal),
    EqualAreaCone(EqualAreaCone),
    Sterea(super::sterea::Sterea),
}

/// One actual fixed constructor, direction and its own frame.
#[derive(Clone, Copy)]
struct Step {
    family: Family,
    frame: ProjectionFrame,
    forward: bool,
}

const fn input(xy: [Interval; 2]) -> [Interval; 4] {
    [
        xy[0],
        xy[1],
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
    ]
}

const fn rectangle(bounds: Bounds) -> [Interval; 2] {
    [
        Interval::from_bounds(bounds.minx(), bounds.maxx()),
        Interval::from_bounds(bounds.miny(), bounds.maxy()),
    ]
}

fn finite(xy: [Interval; 2]) -> bool {
    xy.iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

/// Native adjlon leaves both literal endpoints of its principal bank unchanged.
fn turns(value: Interval, half_period: f64) -> f64 {
    if value.lower() >= -half_period && value.upper() <= half_period {
        0.0
    } else {
        (value.lower().midpoint(value.upper()) / (2.0 * half_period)).round()
    }
}

impl Step {
    fn capture(setup: &ProjSetup, forward: bool) -> Option<Self> {
        let (frame, family) = match setup {
            ProjSetup::Tmerc(projected) => (
                projected.frame,
                Family::Transverse(projected.setup.directional_terms()),
            ),
            ProjSetup::Lcc(projected) => {
                let setup = projected.setup;
                (projected.frame, Family::Conic {
                    parameters: [setup.n, setup.ak * setup.f, setup.ak * setup.rho0],
                    es: setup.e * setup.e,
                })
            },
            ProjSetup::PolarStereo(projected) => {
                let setup = projected.setup;
                let sign = match setup.pole {
                    GeodeticPole::North => 1.0,
                    GeodeticPole::South => -1.0,
                };
                (projected.frame, Family::Polar {
                    parameters: [sign, sign * setup.a * setup.akm1, 0.0],
                    es: setup.e * setup.e,
                })
            },
            ProjSetup::WebMercator(projected) => (projected.frame, Family::Mercator {
                radius: projected.setup.radius(),
            }),
            ProjSetup::Laea(projected) => (
                projected.frame,
                Family::Azimuthal(projected.setup.domain_profile()?),
            ),
            ProjSetup::Aea(projected) => (
                projected.frame,
                Family::EqualAreaCone(projected.setup.domain_profile()?),
            ),
            ProjSetup::Sterea(projected) => (
                projected.frame,
                Family::Sterea(projected.setup.domain_profile()),
            ),
        };
        Some(Self {
            family,
            frame,
            forward,
        })
    }

    fn family_image(&self, forward: bool, xy: [Interval; 2]) -> Option<ProjectionImage> {
        let direction = if forward { 1 } else { -1 };
        match self.family {
            Family::Transverse(terms) => transverse::image(direction, terms, input(xy)),
            Family::Azimuthal(profile) => profile.image(direction, input(xy)),
            Family::EqualAreaCone(profile) => profile.image(direction, input(xy)),
            Family::Sterea(profile) => profile.image(direction, input(xy)),
            Family::Conic { parameters, es } => conic::image(direction, es, parameters, input(xy)),
            Family::Polar { parameters, es } => polar::image(
                direction,
                es,
                parameters,
                input(xy),
                polar::PolarExecution::Fixed,
            ),
            Family::Mercator { radius } => {
                let radius = Interval::exact(radius);
                let xy = if forward {
                    if xy[0].abs_upper() > std::f64::consts::PI {
                        return None;
                    }
                    [
                        xy[0].mul(radius),
                        conformal::isometric(xy[1], Interval::exact(0.0))?.mul(radius),
                    ]
                } else {
                    [
                        xy[0].div(radius),
                        conformal::latitude(xy[1].div(radius), Interval::exact(0.0)),
                    ]
                };
                finite(xy).then_some(ProjectionImage {
                    xy,
                    reversed: (forward || xy[1].abs_upper() < std::f64::consts::FRAC_PI_2)
                        .then_some(false),
                    domain_admitted: true,
                })
            },
        }
    }

    /// One whole native degree longitude bank, before its radian conversion.
    fn geographic_input(&self, xy: [Interval; 2]) -> Option<[Interval; 2]> {
        if !finite(xy) || xy[1].lower() < -90.0 || xy[1].upper() > 90.0 {
            return None;
        }
        let relative = xy[0].sub(Interval::exact(self.frame.lon_0_deg));
        if matches!(self.family, Family::Polar { .. } | Family::Azimuthal(_)) {
            let radians = Interval::exact(super::super::kernel::DEG_TO_RAD);
            let latitude = xy[1].mul(radians);
            return Some([
                relative.mul(radians),
                Interval::from_bounds(
                    latitude.lower().max(-std::f64::consts::FRAC_PI_2),
                    latitude.upper().min(std::f64::consts::FRAC_PI_2),
                ),
            ]);
        }
        let turn = turns(relative, 180.0);
        let longitude = relative.sub(Interval::exact(turn * 360.0));
        if longitude.lower() < -180.0 || longitude.upper() > 180.0 {
            return None;
        }
        let radians = Interval::exact(super::super::kernel::DEG_TO_RAD);
        Some([longitude.mul(radians), xy[1].mul(radians)])
    }

    fn geographic_output(&self, xy: [Interval; 2]) -> Option<[Interval; 2]> {
        let radians = Interval::exact(self.frame.lon_0_deg)
            .mul(Interval::exact(super::super::kernel::DEG_TO_RAD));
        let longitude = xy[0].add(radians);
        let turn = turns(longitude, std::f64::consts::PI);
        let mut longitude = longitude.sub(Interval::exact(turn * std::f64::consts::TAU));
        if longitude.lower() < -std::f64::consts::PI || longitude.upper() > std::f64::consts::PI {
            if !matches!(
                self.family,
                Family::Polar { .. } | Family::Mercator { .. } | Family::Azimuthal(_)
            ) {
                return None;
            }
            // Fixed inverse execution applies adjlon to every finite result.
            // A complete wrapped cover grants domain credit, while image()
            // withholds the common-bank reversal for this full-period image.
            let limit = std::f64::consts::PI + super::super::LONGITUDE_OVERSHOOT;
            longitude = Interval::from_bounds(-limit, limit);
        }
        let degrees = Interval::exact(super::super::kernel::RAD_TO_DEG);
        let latitude = xy[1].mul(degrees);
        Some([
            longitude.mul(degrees),
            if matches!(self.family, Family::Polar { .. } | Family::Azimuthal(_)) {
                Interval::from_bounds(latitude.lower().max(-90.0), latitude.upper().min(90.0))
            } else {
                latitude
            },
        ])
    }

    fn projected_input(&self, [x, y]: [Interval; 2]) -> [Interval; 2] {
        let scale = Interval::exact(self.frame.axis_scale.inverse());
        [(x, self.frame.x_0), (y, self.frame.y_0)].map(|(value, origin)| {
            let scaled = origin * self.frame.axis_scale.inverse();
            if scaled.is_finite() {
                value.sub(Interval::exact(scaled)).div(scale)
            } else {
                value.div(scale).sub(Interval::exact(origin))
            }
        })
    }

    fn projected_output(&self, [x, y]: [Interval; 2]) -> [Interval; 2] {
        [(x, self.frame.x_0), (y, self.frame.y_0)].map(|(value, origin)| {
            value
                .add(Interval::exact(origin))
                .mul(Interval::exact(self.frame.axis_scale.inverse()))
        })
    }

    fn image(&self, xy: [Interval; 2]) -> Option<ProjectionImage> {
        let prepared = if self.forward {
            self.geographic_input(xy)?
        } else {
            self.projected_input(xy)
        };
        let mut image = self.family_image(self.forward, prepared)?;
        let result = if self.forward {
            self.projected_output(image.xy)
        } else {
            self.geographic_output(image.xy)?
        };
        if !self.forward && result[0].upper() - result[0].lower() >= 360.0 {
            image.reversed = None;
        }
        finite(result).then_some(ProjectionImage {
            xy: result,
            ..image
        })
    }

    fn source_cover(&self, source: [Interval; 2], target: [Interval; 2]) -> Option<[Interval; 2]> {
        let prepared = if self.forward {
            self.geographic_input(source)?
        } else {
            self.projected_input(source)
        };
        let target = if self.forward {
            self.projected_input(target)
        } else {
            self.geographic_input(target)?
        };
        let direction = if self.forward { 1 } else { -1 };
        let cover = match self.family {
            Family::Transverse(terms) => {
                transverse::source_cover(direction, terms, input(prepared), target)?
            },
            Family::Azimuthal(profile) => {
                profile.source_cover(direction, input(prepared), target)?
            },
            Family::EqualAreaCone(profile) => {
                profile.source_cover(direction, input(prepared), target)?
            },
            Family::Sterea(profile) => profile.source_cover(direction, input(prepared), target)?,
            Family::Conic { parameters, es } => {
                conic::source_cover(direction, es, parameters, input(prepared), target)?
            },
            Family::Polar { parameters, es } => polar::source_cover(
                direction,
                es,
                parameters,
                input(prepared),
                target,
                polar::PolarExecution::Fixed,
            )?,
            Family::Mercator { .. } => self.family_image(!self.forward, target)?.xy,
        };
        if self.forward {
            let degrees = Interval::exact(super::super::kernel::RAD_TO_DEG);
            let relative = source[0].sub(Interval::exact(self.frame.lon_0_deg));
            let turn = if matches!(self.family, Family::Polar { .. } | Family::Azimuthal(_)) {
                0.0
            } else {
                turns(relative, 180.0)
            };
            Some([
                cover[0]
                    .mul(degrees)
                    .add(Interval::exact(self.frame.lon_0_deg))
                    .add(Interval::exact(turn * 360.0)),
                cover[1].mul(degrees),
            ])
        } else {
            Some(self.projected_output(cover))
        }
    }
}

/// Immutable family arithmetic of one held fixed operation.
///
/// This retains constructor coefficients only; request-frame adaptation and
/// coordinate execution remain with the actual request.
pub(in crate::crs) struct PreparedFixed {
    program: FixedProgram,
}

/// The admitted fixed pipeline has at most two steps and is owned by one request.
#[expect(
    clippy::large_enum_variant,
    reason = "one request-local program keeps its bounded pair contiguous without allocating for a second step"
)]
enum FixedProgram {
    One(Step),
    Two([Step; 2]),
    RawForward,
    RawInverse,
}

impl PreparedFixed {
    /// Decode each actual constructor once, preserving its fixed execution law.
    pub(in crate::crs) fn capture(operation: &InCoreTransform) -> Option<Self> {
        let program = match operation {
            InCoreTransform::One(InCoreStep::Forward(setup)) => {
                FixedProgram::One(Step::capture(setup, true)?)
            },
            InCoreTransform::One(InCoreStep::Inverse(setup)) => {
                FixedProgram::One(Step::capture(setup, false)?)
            },
            InCoreTransform::Two { inverse, forward } => FixedProgram::Two([
                Step::capture(inverse, false)?,
                Step::capture(forward, true)?,
            ]),
            InCoreTransform::RawWebMercatorForward => FixedProgram::RawForward,
            InCoreTransform::RawWebMercatorInverse => FixedProgram::RawInverse,
        };
        Some(Self { program })
    }

    pub(in crate::crs) fn inverse_longitude_turns(
        &self,
        source: [crate::geometry::Point; 2],
    ) -> Vec<f64> {
        let FixedProgram::One(step) = &self.program else {
            return Vec::new();
        };
        let Family::Transverse(terms) = &step.family else {
            return Vec::new();
        };
        let ends = source.map(|point| {
            step.projected_input([Interval::exact(point.x), Interval::exact(point.y)])
        });
        transverse::longitude_turns(terms, ends)
    }

    /// One regular inverse before longitude reduction, in Greenwich radians.
    /// A physical image can straddle adjlon's cut without supplying a literal
    /// geographic box or a common unwrapped bank to the ordinary range walk.
    pub(in crate::crs) fn inverse_sheet(&self, source: Bounds) -> Option<ProjectionImage> {
        let FixedProgram::One(step) = &self.program else {
            return None;
        };
        if step.forward || !matches!(step.family, Family::Transverse(_)) {
            return None;
        }
        let mut image = step.family_image(false, step.projected_input(rectangle(source)))?;
        let origin = Interval::exact(step.frame.lon_0_deg)
            .mul(Interval::exact(super::super::kernel::DEG_TO_RAD));
        image.xy[0] = image.xy[0].add(origin);
        Some(image)
    }

    /// Actual one-stage forward guard, in its fixed Greenwich-degree input.
    pub(in crate::crs) fn selected_forward_guard(&self, bounds: Bounds) -> Option<Interval> {
        let FixedProgram::One(step) = &self.program else {
            return None;
        };
        let Family::Azimuthal(profile) = step.family else {
            return None;
        };
        if !step.forward {
            return None;
        }
        profile.guard_range(step.geographic_input(rectangle(bounds))?)
    }

    /// Complete ordinary image through the same admitted fixed constructors.
    pub(in crate::crs) fn directional_box_image(&self, source: Bounds) -> Option<ProjectionImage> {
        let steps = match &self.program {
            FixedProgram::One(step) => std::slice::from_ref(step),
            FixedProgram::Two(steps) => steps.as_slice(),
            FixedProgram::RawForward => {
                return super::raw_mercator::image(&InCoreTransform::RawWebMercatorForward, source);
            },
            FixedProgram::RawInverse => {
                return super::raw_mercator::image(&InCoreTransform::RawWebMercatorInverse, source);
            },
        };
        let mut xy = rectangle(source);
        let mut reversed = Some(false);
        let mut domain_admitted = true;
        for step in steps {
            let image = step.image(xy)?;
            reversed = reversed
                .zip(image.reversed)
                .map(|(before, next)| before ^ next);
            domain_admitted &= image.domain_admitted;
            xy = image.xy;
        }
        Some(ProjectionImage {
            xy,
            reversed,
            domain_admitted,
        })
    }

    /// Complete fixed-family outer preimage inside the supplied source box.
    pub(in crate::crs) fn directional_source_cover(
        &self,
        source: Bounds,
        target: Bounds,
    ) -> Option<SourceCover> {
        let original = rectangle(source);
        let target = rectangle(target);
        let cover = match &self.program {
            FixedProgram::One(step) => step.source_cover(original, target)?,
            FixedProgram::Two([first, second]) => {
                let intermediate = first.image(original)?.xy;
                let intermediate_cover = second.source_cover(intermediate, target)?;
                first.source_cover(original, intermediate_cover)?
            },
            FixedProgram::RawForward | FixedProgram::RawInverse => return None,
        };
        let disjoint = cover.into_iter().zip(original).any(|(cover, original)| {
            cover.upper() < original.lower() || cover.lower() > original.upper()
        });
        Some(if disjoint {
            SourceCover::Empty
        } else {
            SourceCover::Bounds(cover)
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::crs::cache::cache_info;
    use crate::crs::frame::Frame;
    use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{Bounds, Point};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot resolve native CRS constructor metadata")]
    fn inverse_mercator_bounds_cover_wrapped_travel_without_a_common_bank() {
        let source = Space::planar(Frame::Crs("EPSG:3857".into()));
        let target = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let transform =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        transform
            .with_request(|held| {
                let bounds = Bounds::new_raw(-40_000_000.0, -100_000.0, 40_000_000.0, 100_000.0);
                let image = held
                    .coordinate_box_image(bounds, Point::new_raw_xy(0.0, 0.0))?
                    .expect("finite wrapped inverse travel retains its outer image");
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, None);
                assert!(image.image[0].lower() <= -180.0);
                assert!(image.image[0].upper() >= 180.0);
                for x in [
                    -40_000_000.0,
                    -25_000_000.0,
                    -20_000_000.0,
                    0.0,
                    20_000_000.0,
                    25_000_000.0,
                    40_000_000.0,
                ] {
                    for y in [-100_000.0, 0.0, 100_000.0] {
                        let mapped = held.map_sample_record(Point::new_raw_xy(x, y))?;
                        assert!(image.image[0].lower() <= mapped.x);
                        assert!(mapped.x <= image.image[0].upper());
                        assert!(image.image[1].lower() <= mapped.y);
                        assert!(mapped.y <= image.image[1].upper());
                    }
                }
                assert!(held.coordinate_box_regularity(bounds)?.is_none());
                Ok(())
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::transverse("EPSG:4326", "EPSG:32631", 4.0, 45.0)]
    #[case::lambert_survey_feet("EPSG:4269", "EPSG:2249", -71.3, 42.3)]
    #[case::north_polar("EPSG:4326", "EPSG:3413", -40.0, 75.0)]
    #[case::south_polar("EPSG:4326", "EPSG:3031", 4.0, -75.0)]
    #[case::double_stereographic("EPSG:4289", "EPSG:28992", 5.4, 52.0)]
    #[cfg_attr(miri, ignore = "Miri cannot resolve native CRS constructor metadata")]
    fn direct_in_core_families_share_domain_image_and_backward_bounds(
        #[case] geographic_crs: &str,
        #[case] projected_crs: &str,
        #[case] longitude: f64,
        #[case] latitude: f64,
    ) {
        let geographic =
            Space::new(Frame::Crs(geographic_crs.into()), GeometryModel::Chart).unwrap();
        let projected = Space::planar(Frame::Crs(projected_crs.into()));
        let seed = Point::new_raw_xy(longitude, latitude);
        let forward = SpaceCoordinateTransform::new(
            &geographic,
            projected.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        let mapped = forward
            .with_request(|held| {
                let source = Bounds::new_raw(
                    longitude - 0.01,
                    latitude - 0.01,
                    longitude + 0.01,
                    latitude + 0.01,
                );
                let observation = held.observe_sample(seed)?;
                assert_eq!(
                    cache_info().last_transform_engine,
                    Some("in_core"),
                    "the actual coordinate executor, not only a constructor probe, must be fixed",
                );
                let image = held.coordinate_box_image(source, seed)?.unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, Some(false));
                assert!(
                    !held
                        .coordinate_boxes_regularity_observed(&[(source, &observation)])?
                        .unwrap()
                        .reversed()?,
                );
                let mapped = observation.mapped();
                for (axis, coordinate) in image.image.iter().zip([mapped.x, mapped.y]) {
                    assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
                }
                let target = Bounds::new_raw(
                    mapped.x - 0.01,
                    mapped.y - 0.01,
                    mapped.x + 0.01,
                    mapped.y + 0.01,
                );
                let cover = held
                    .coordinate_source_cover(source, target)?
                    .unwrap()
                    .source_bounds()?
                    .unwrap();
                assert!(cover.minx() <= seed.x && seed.x <= cover.maxx());
                assert!(cover.miny() <= seed.y && seed.y <= cover.maxy());
                assert!(cover.maxx() - cover.minx() < 0.01);
                assert!(cover.maxy() - cover.miny() < 0.01);
                Ok(mapped)
            })
            .unwrap();
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                let source = Bounds::new_raw(
                    mapped.x - 0.5,
                    mapped.y - 0.5,
                    mapped.x + 0.5,
                    mapped.y + 0.5,
                );
                let observation = held.observe_sample(mapped)?;
                assert_eq!(cache_info().last_transform_engine, Some("in_core"),);
                let image = held.coordinate_box_image(source, mapped)?.unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                let regularity = held
                    .coordinate_geographic_boxes_regularity([(source, &observation)])?
                    .expect("direct local inverses must reach the observed geographic consumer");
                assert!(!regularity.reversed()?);
                let actual = observation.mapped();
                for (axis, coordinate) in image.image.iter().zip([actual.x, actual.y]) {
                    assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
                }
                Ok(())
            })
            .unwrap();
    }
}
