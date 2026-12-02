//! Actual request-frame adapters for the shared fixed-family bounds.
//!
//! In-core kernels consume Greenwich degrees. Angular conversion encloses their
//! monotone axis maps: one checked bank for ordinary families, or a periodic
//! outer cover for an actual polar family. It does not sample projection domains.

use crate::crs::SpaceCoordinateRequest;
use crate::crs::in_core::bounds::raw_mercator::regularity;
use crate::crs::in_core::bounds::{ProjectionImage, SourceCover};
use crate::geographic::GeographicFrame;
use crate::geometry::Bounds;
use crate::geometry::interval::Interval;

fn reversed(frame: Option<GeographicFrame>) -> bool {
    frame.is_some_and(|frame| {
        frame.orientation().longitude_east() != frame.orientation().latitude_north()
    })
}

pub(super) fn geodesic(
    frame: Option<GeographicFrame>,
    bounds: Bounds,
    periodic: bool,
) -> Option<Bounds> {
    let Some(frame) = frame else {
        return Some(bounds);
    };
    if periodic {
        let low = frame.geodesic_longitude_unwrapped(bounds.minx());
        let high = frame.geodesic_longitude_unwrapped(bounds.maxx());
        let south = frame.to_geodesic_latitude(bounds.miny()).ok()?;
        let north = frame.to_geodesic_latitude(bounds.maxy()).ok()?;
        return Some(Bounds::new_raw(
            low.min(high).next_down(),
            south.min(north).next_down().max(-90.0),
            low.max(high).next_up(),
            south.max(north).next_up().min(90.0),
        ));
    }
    for longitude in [bounds.minx(), bounds.maxx()] {
        let canonical = frame.longitude().canonicalize(longitude).ok()?.get();
        if !crate::geometry::same_topological_coordinate(canonical, longitude) {
            return None;
        }
        let unwrapped = frame.geodesic_longitude_unwrapped(longitude);
        if !(-180.0..180.0).contains(&unwrapped) {
            return None;
        }
    }
    let low = frame.to_geodesic_xy(bounds.minx(), bounds.miny()).ok()?;
    let high = frame.to_geodesic_xy(bounds.maxx(), bounds.maxy()).ok()?;
    Some(Bounds::new_raw(
        low.0.min(high.0).next_down(),
        low.1.min(high.1).next_down(),
        low.0.max(high.0).next_up(),
        low.1.max(high.1).next_up(),
    ))
}

fn native(frame: Option<GeographicFrame>, xy: [Interval; 2]) -> Option<[Interval; 2]> {
    let Some(frame) = frame else {
        return Some(xy);
    };
    let low = frame
        .xy_from_geodesic_unwrapped(xy[0].lower(), xy[1].lower())
        .ok()?;
    let high = frame
        .xy_from_geodesic_unwrapped(xy[0].upper(), xy[1].upper())
        .ok()?;
    Some([
        Interval::from_bounds(low.0.min(high.0).next_down(), low.0.max(high.0).next_up()),
        Interval::from_bounds(
            low.1.min(high.1).next_down().max(-frame.pole()),
            low.1.max(high.1).next_up().min(frame.pole()),
        ),
    ])
}

impl SpaceCoordinateRequest<'_> {
    /// Finite local outer image with separate domain and coordinate-bank facts.
    pub(super) fn local_box_image(&self, source: Bounds) -> Option<ProjectionImage> {
        let operation = self.in_core_operation()?;
        let source = geodesic(
            self.source_geographic_frame(),
            source,
            operation.planar_map_excluded_pole().is_some(),
        )?;
        let image = self.prepared_fixed()?.directional_box_image(source)?;
        Some(ProjectionImage {
            xy: native(self.target_geographic_frame(), image.xy)?,
            reversed: image.reversed.map(|reversal| {
                reversal
                    ^ reversed(self.source_geographic_frame())
                    ^ reversed(self.target_geographic_frame())
            }),
            domain_admitted: image.domain_admitted,
        })
    }

    /// Common fixed-family bank, independent of any authentic observation.
    pub(super) fn local_boxes_regularity(&self, sources: &[Bounds]) -> Option<bool> {
        let (&first, rest) = sources.split_first()?;
        let hull = rest.iter().fold(first, |hull, next| {
            Bounds::new_raw(
                hull.minx().min(next.minx()),
                hull.miny().min(next.miny()),
                hull.maxx().max(next.maxx()),
                hull.maxy().max(next.maxy()),
            )
        });
        if let Some(image) = self.raw_mercator_box(hull) {
            // The raw inverse is the same positive separable map. Its complete
            // image must occupy one ordinary angular bank before issuing a
            // geometric law; finite scalar success alone is field credit only.
            return if self.is_raw_web_mercator_forward() {
                regularity(sources)
            } else {
                regularity(std::slice::from_ref(&image))
            };
        }
        let image = self.local_box_image(hull)?;
        if !image.domain_admitted {
            return None;
        }
        if let Some(reversed) = image.reversed {
            return Some(reversed);
        }
        let operation = self.in_core_operation()?;
        let physical_forward = matches!(
            self.source_domain(),
            crate::geometry::TopologyDomain::Chart(_)
                | crate::geometry::TopologyDomain::Spherical(_)
        ) && operation.planar_map_excluded_pole().is_some();
        let physical_inverse = matches!(
            self.target_domain(),
            crate::geometry::TopologyDomain::Chart(_)
                | crate::geometry::TopologyDomain::Spherical(_)
        ) && operation.polar_inverse_reference().is_some();
        (physical_forward || physical_inverse).then(|| {
            reversed(self.source_geographic_frame()) ^ reversed(self.target_geographic_frame())
        })
    }

    /// Whole-source outer preimage through the actual fixed constructors/frames.
    pub(super) fn local_source_cover(&self, source: Bounds, target: Bounds) -> Option<SourceCover> {
        let operation = self.in_core_operation()?;
        let source = geodesic(
            self.source_geographic_frame(),
            source,
            operation.planar_map_excluded_pole().is_some(),
        )?;
        let target = geodesic(
            self.target_geographic_frame(),
            target,
            operation.polar_inverse_reference().is_some(),
        )?;
        match self
            .prepared_fixed()?
            .directional_source_cover(source, target)?
        {
            SourceCover::Bounds(cover) => {
                native(self.source_geographic_frame(), cover).map(SourceCover::Bounds)
            },
            SourceCover::Empty => Some(SourceCover::Empty),
        }
    }
}

#[cfg(test)]
mod raw_tests {
    use super::geodesic;
    use crate::crs::frame::Frame;
    use crate::crs::{CoordinateMapUse, SpaceCoordinateTransform, TransformOptions};
    use crate::geographic::{AngularFactor, GeographicFrame};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{Bounds, Point};

    #[test]
    fn local_bounds_use_the_same_meridian_and_seam_as_geodesic_points() {
        let degree = AngularFactor::try_new("degree", std::f64::consts::PI / 180.0).unwrap();
        let frame = GeographicFrame::try_new(degree, degree, 1e20).unwrap();
        let ordinary = Bounds::new_raw(9.0, 1.0, 10.0, 2.0);
        for periodic in [false, true] {
            let bounds = geodesic(Some(frame), ordinary, periodic).unwrap();
            for x in [ordinary.minx(), ordinary.maxx()] {
                let (longitude, _) = frame.to_geodesic_xy(x, 1.0).unwrap();
                assert!((bounds.minx()..=bounds.maxx()).contains(&longitude));
                assert!((-32.0..-30.0).contains(&longitude));
            }
        }

        // The raw +180° endpoint wraps to −180° for points. An interval
        // ending there cannot use those two points as one monotone bank.
        let frame = GeographicFrame::try_new(degree, degree, 2.0_f64.to_radians()).unwrap();
        let seam = Bounds::new_raw(177.0, 1.0, 178.0, 2.0);
        assert!(geodesic(Some(frame), seam, false).is_none());
        assert!(geodesic(Some(frame), seam, true).unwrap().maxx() >= 180.0);
    }

    #[rstest::rstest]
    #[case::forward(false)]
    #[case::inverse(true)]
    #[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS constructor metadata")]
    fn raw_constructors_reach_the_ordinary_local_directional_owner(#[case] inverse: bool) {
        let geographic = Space::planar(Frame::Crs("OGC:CRS84".into()));
        let projected = Space::planar(Frame::Crs("EPSG:3857".into()));
        let (source, target, bounds, seed) = if inverse {
            (
                projected,
                geographic,
                Bounds::new_raw(-1e6, -5e5, 2e6, 1.5e6),
                Point::new_raw_xy(1e5, 2e5),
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
                let observation = held.observe_sample(seed)?;
                // Public image issuance already had a separate raw fast path. This
                // direct query specifically exercises ordinary fixed composition.
                let image = held
                    .local_box_image(bounds)
                    .expect("the actual raw constructor has a local directional law");
                assert!(image.domain_admitted);
                assert_eq!(image.reversed, Some(false));
                for point in [
                    seed,
                    Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                    Point::new_raw_xy(bounds.maxx(), bounds.miny()),
                ] {
                    let actual = held.map_sample_xy(point)?;
                    assert!(image.xy[0].lower() <= actual.x && actual.x <= image.xy[0].upper());
                    assert!(image.xy[1].lower() <= actual.y && actual.y <= image.xy[1].upper());
                }
                assert_eq!(held.local_boxes_regularity(&[bounds]), Some(false));
                assert!(
                    held.coordinate_boxes_regularity_observed(&[(bounds, &observation)])?
                        .is_some()
                );
                let field = held
                    .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Field)?
                    .unwrap();
                assert!(field.requirements()?.is_empty());
                assert_eq!(field.reversed()?, None);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot resolve actual CRS constructor metadata")]
    fn raw_local_domain_keeps_physical_ingress_and_pole_obligations() {
        let source = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let target = Space::planar(Frame::Crs("EPSG:3857".into()));
        let forward =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        forward
            .with_request(|held| {
                assert!(
                    held.local_box_image(Bounds::new_raw(350.0, -5.0, 351.0, 5.0))
                        .is_none()
                );
                assert!(
                    held.local_box_image(Bounds::new_raw(-5.0, 89.0, 5.0, 90.0))
                        .is_none()
                );
                let failure = held.observe_source_execution(Point::new_raw_xy(0.0, 90.0))?;
                failure.outcome().unwrap_err();
                Ok(())
            })
            .unwrap();
        let geographic = Space::planar(Frame::Crs("OGC:CRS84".into()));
        let inverse =
            SpaceCoordinateTransform::new(&target, geographic, TransformOptions::default())
                .unwrap();
        inverse
            .with_request(|held| {
                let bounds = Bounds::new_raw(-1e6, 1e20, 1e6, 2e20);
                let image = held.local_box_image(bounds).unwrap();
                assert!(image.domain_admitted);
                assert_eq!(image.reversed, None);
                let actual = held.map_sample_xy(Point::new_raw_xy(0.0, 1.5e20))?;
                assert!(image.xy[1].lower() <= actual.y && actual.y <= image.xy[1].upper());
                Ok(())
            })
            .unwrap();
    }
}
