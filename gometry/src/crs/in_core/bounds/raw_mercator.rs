//! Source-domain facts for the fixed, direct Web Mercator executor.
//!
//! The operation's input is CRS84 longitude and latitude in degrees. Its
//! scalar kernel multiplies by the same degree-to-radian factor before the
//! spherical Mercator family; no native preparation or adaptive dispatch is
//! involved.

use super::ProjectionImage;
use crate::crs::WEB_MERCATOR_RADIUS;
use crate::crs::in_core::InCoreTransform;
use crate::crs::in_core::bounds::conformal::{isometric, latitude};
use crate::crs::in_core::kernel::{DEG_TO_RAD, RAD_TO_DEG};
use crate::geometry::Bounds;
use crate::geometry::interval::Interval;

impl InCoreTransform {
    /// Outer image of this raw executor, without requiring a single longitude bank.
    /// Keep the scalar order, including division for inverse longitude but the
    /// stored reciprocal for inverse latitude. Source covers reverse a different
    /// operation: they enclose inputs to the forward executor.
    pub(in crate::crs) fn raw_mercator_box(&self, source: Bounds) -> Option<Bounds> {
        if ![source.minx(), source.maxx(), source.miny(), source.maxy()]
            .into_iter()
            .all(f64::is_finite)
        {
            return None;
        }
        let x = Interval::from_bounds(source.minx(), source.maxx());
        let y = Interval::from_bounds(source.miny(), source.maxy());
        let radius = Interval::exact(WEB_MERCATOR_RADIUS);
        let (x, y) = match self {
            Self::RawWebMercatorForward => {
                let radians = Interval::exact(DEG_TO_RAD);
                (
                    x.mul(radians).mul(radius),
                    isometric(y.mul(radians), Interval::exact(0.0))?.mul(radius),
                )
            },
            Self::RawWebMercatorInverse => {
                let degrees = Interval::exact(RAD_TO_DEG);
                let psi = y.mul(Interval::exact(1.0 / WEB_MERCATOR_RADIUS));
                (
                    x.div(radius).mul(degrees),
                    latitude(psi, Interval::exact(0.0)).mul(degrees),
                )
            },
            Self::One(_) | Self::Two { .. } => return None,
        };
        [x.lower(), x.upper(), y.lower(), y.upper()]
            .into_iter()
            .all(f64::is_finite)
            .then(|| Bounds::new_raw(x.lower(), y.lower(), x.upper(), y.upper()))
    }
}

/// One finite literal bank, including at most one of the two seam spellings.
///
/// The raw kernel has positive separable derivatives throughout this bank.
/// A full turn or two disconnected seam banks cannot use this proof: their
/// source topology needs the cut owner, not an injective physical-sphere map.
pub(in crate::crs) fn regularity(sources: &[Bounds]) -> Option<bool> {
    let (&first, rest) = sources.split_first()?;
    let bounds = rest.iter().fold(first, |a, b| {
        Bounds::new_raw(
            a.minx().min(b.minx()),
            a.miny().min(b.miny()),
            a.maxx().max(b.maxx()),
            a.maxy().max(b.maxy()),
        )
    });
    let degrees = std::f64::consts::PI / 180.0;
    (bounds.minx() >= -180.0
        && bounds.maxx() <= 180.0
        && bounds.maxx() - bounds.minx() < 180.0
        && (bounds.miny() * degrees).abs() < std::f64::consts::FRAC_PI_2
        && (bounds.maxy() * degrees).abs() < std::f64::consts::FRAC_PI_2)
        .then_some(false)
}

/// Whole ordinary image of the actual raw constructor, independently of its
/// optional principal angular bank. Endpoint arithmetic stays with that executor.
pub(in crate::crs) fn image(
    operation: &InCoreTransform,
    source: Bounds,
) -> Option<ProjectionImage> {
    let bounds = operation.raw_mercator_box(source)?;
    let reversed = match operation {
        InCoreTransform::RawWebMercatorForward => regularity(std::slice::from_ref(&source)),
        InCoreTransform::RawWebMercatorInverse => regularity(std::slice::from_ref(&bounds)),
        InCoreTransform::One(_) | InCoreTransform::Two { .. } => return None,
    };
    let latitude = if matches!(operation, InCoreTransform::RawWebMercatorInverse) {
        Interval::from_bounds(bounds.miny().max(-90.0), bounds.maxy().min(90.0))
    } else {
        Interval::from_bounds(bounds.miny(), bounds.maxy())
    };
    Some(ProjectionImage {
        xy: [
            Interval::from_bounds(bounds.minx(), bounds.maxx()),
            latitude,
        ],
        reversed,
        domain_admitted: true,
    })
}

/// Enclose every finite input that can produce the requested raw XY box.
///
/// This reverses both rounded scalar multiplications around the shared
/// Mercator family enclosure. The final widening includes narrowing an exact
/// source position to the binary64 input consumed by the executor.
pub(in crate::crs) fn source_cover(target: [Interval; 2]) -> [Interval; 2] {
    let unround =
        |value: Interval| Interval::from_bounds(value.lower().next_down(), value.upper().next_up());
    let radius = Interval::exact(WEB_MERCATOR_RADIUS);
    let degrees = Interval::exact(std::f64::consts::PI / 180.0);
    let longitude = unround(unround(target[0]).div(radius)).div(degrees);
    let isometric = unround(target[1]).div(radius);
    let latitude = latitude(isometric, Interval::exact(0.0));
    [unround(longitude), unround(unround(latitude).div(degrees))]
}

/// Enclose source coordinates for a finite target-plane tile work window.
/// The tile owner selects the relevant longitude sheets from this cover.
/// Inverting the rounded target endpoints alone can miss their forward inputs.
pub(in crate::crs) fn source_window(target: Bounds) -> Bounds {
    let [longitude, latitude] = source_cover([
        Interval::from_bounds(target.minx(), target.maxx()),
        Interval::from_bounds(target.miny(), target.maxy()),
    ]);
    Bounds::new_raw(
        longitude.lower().max(-f64::MAX),
        latitude.lower().max(-90.0),
        longitude.upper().min(f64::MAX),
        latitude.upper().min(90.0),
    )
}

#[cfg(test)]
mod tests {
    use crate::crs::frame::Frame;
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{Bounds, Point};

    #[test]
    fn tile_source_window_retains_input_of_rounded_mercator_boundary() {
        use crate::crs::in_core::webmerc::raw_forward_batch_indexed;

        for latitude in [1.0, -1.0, 15.000_000_000_000_016] {
            let mut x = [0.0];
            let mut y = [latitude];
            raw_forward_batch_indexed(&mut x, &mut y).unwrap();
            let source = super::source_window(Bounds::new_raw(x[0], y[0], x[0], y[0]));
            assert!((source.miny()..=source.maxy()).contains(&latitude));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot resolve native CRS metadata")]
    fn held_raw_cover_keeps_inputs_and_proves_longitude_exclusion() {
        let source = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let target = Space::planar(Frame::Crs("EPSG:3857".into()));
        let transform =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        transform
            .with_request(|held| {
                assert!(held.is_raw_web_mercator_forward());
                let globe = Bounds::new_raw(-180.0, -90.0, 180.0, 90.0);
                let requested =
                    Bounds::new_raw(-1_000_000.0, -1_000_000.0, 1_000_000.0, 1_000_000.0);
                let cover = held
                    .coordinate_source_cover(globe, requested)?
                    .expect("the fixed family has a complete source cover")
                    .source_bounds()?
                    .expect("the origin has a finite image");
                for (longitude, latitude) in [(-5.0, -5.0), (0.0, 0.0), (5.0, 5.0)] {
                    let point = Point::new_raw_xy(longitude, latitude);
                    let mapped = held.map_sample_xy(point)?;
                    assert!(requested.minx() <= mapped.x && mapped.x <= requested.maxx());
                    assert!(requested.miny() <= mapped.y && mapped.y <= requested.maxy());
                    assert!(cover.minx() <= longitude && longitude <= cover.maxx());
                    assert!(cover.miny() <= latitude && latitude <= cover.maxy());
                }
                for (longitude, latitude) in [(-180.0, 85.0), (180.0, -85.0)] {
                    let mapped = held.map_sample_xy(Point::new_raw_xy(longitude, latitude))?;
                    let point_window = Bounds::new_raw(mapped.x, mapped.y, mapped.x, mapped.y);
                    let cover = held
                        .coordinate_source_cover(globe, point_window)?
                        .expect("the same fixed source law covers a seam input")
                        .source_bounds()?
                        .expect("the sampled seam input produces this target");
                    assert!(cover.minx() <= longitude && longitude <= cover.maxx());
                    assert!(cover.miny() <= latitude && latitude <= cover.maxy());
                }
                assert!(
                    held.coordinate_source_cover(
                        globe,
                        Bounds::new_raw(30_000_000.0, -1_000.0, 31_000_000.0, 1_000.0),
                    )?
                    .expect("the fixed family can cover the whole source sheet")
                    .source_bounds()?
                    .is_none(),
                    "no canonical source longitude reaches that target interval"
                );
                Ok(())
            })
            .unwrap();
    }
}
