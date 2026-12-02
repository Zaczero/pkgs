//! Native angular longitude normalization ranges and conservative preimages.

use super::preimage::unround;
use crate::geometry::interval::Interval;

/// Native forward preparation rejects larger raw angular longitude, even +over.
pub(in crate::crs::space_transform::stages) const NATIVE_LONGITUDE_LIMIT: f64 = 10.0;
/// Native adjlon's retained near-dateline band, in radians.
pub(in crate::crs::space_transform::stages) const NATIVE_LONGITUDE_SLACK: f64 = 1e-12;

/// Enclose the actual native adjlon sequence, not an ideal periodic remainder.
///
/// Large finite arguments can retain a large cancellation residual. Inverse
/// projection output does not inherit the forward wrapper's ten-radian limit.
pub(in crate::crs::space_transform::stages) fn image(input: Interval) -> Option<Interval> {
    if !finite(input) {
        return None;
    }
    let limit = std::f64::consts::PI + NATIVE_LONGITUDE_SLACK;
    if input.abs_upper() < limit {
        return Some(input);
    }
    if input.abs_upper() <= NATIVE_LONGITUDE_LIMIT {
        return Some(Interval::from_bounds(-limit, limit));
    }
    let shifted = input.add(Interval::exact(std::f64::consts::PI));
    let quotient = shifted.div(Interval::exact(std::f64::consts::TAU));
    if !finite(shifted) || !finite(quotient) {
        return None;
    }
    let turns = Interval::from_bounds(quotient.lower().floor(), quotient.upper().floor());
    let periods = turns.mul(Interval::exact(std::f64::consts::TAU));
    if !finite(periods) {
        return None;
    }
    let mut result = shifted
        .sub(periods)
        .sub(Interval::exact(std::f64::consts::PI));
    // Quotient rounding and the rounded period product leave a residual of a
    // few input ULPs plus one period. Retain generous working headroom without
    // losing the cancellation to subtraction of two independent wide intervals.
    let error = input.abs_upper() * (16.0 * f64::EPSILON) + 4.0 * std::f64::consts::TAU;
    result = Interval::from_bounds(result.lower().max(-error), result.upper().min(error));
    // The near-dateline fast path may coexist with slow inputs in one enclosure.
    let low = input.lower().max(-limit);
    let high = input.upper().min(limit);
    if low <= high {
        result = Interval::from_bounds(result.lower().min(low), result.upper().max(high));
    }
    finite(result).then_some(result)
}

/// Cover every input in the supplied native bank that can normalize into target.
///
/// The short bounded path has at most five possible native floor values.
/// Beyond that range retain input, avoiding a fabricated finite alias list.
/// An unavailable inverse is never an empty-source conclusion.
pub(super) fn source_cover(target: Interval, input: Interval) -> Option<Interval> {
    if !finite(target) || !finite(input) {
        return None;
    }
    if input.abs_upper() > NATIVE_LONGITUDE_LIMIT {
        return Some(input);
    }
    let mut hull: Option<Interval> = None;
    let mut include = |candidate: Interval| {
        let low = candidate.lower().max(input.lower());
        let high = candidate.upper().min(input.upper());
        if low <= high {
            hull = Some(hull.map_or_else(
                || Interval::from_bounds(low, high),
                |previous| {
                    Interval::from_bounds(previous.lower().min(low), previous.upper().max(high))
                },
            ));
        }
    };

    // The native near-dateline fast path returns the input unchanged.
    include(target);
    let pi = Interval::exact(std::f64::consts::PI);
    let period = Interval::exact(std::f64::consts::TAU);
    for turns in -2..=2 {
        let after_subtraction = unround(target)?.add(pi);
        let after_addition =
            unround(after_subtraction)?.add(period.mul(Interval::exact(f64::from(turns))));
        let candidate = unround(after_addition)?.sub(pi);
        include(candidate);
    }
    hull
}

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{
        CoordinateBoxDomain, CoordinateMapUse, SpaceCoordinateTransform, TransformOptions,
    };
    use crate::geometry::space::Space;
    use crate::geometry::{Bounds, Point};

    fn inverse() -> SpaceCoordinateTransform {
        let projected = Space::planar(Frame::Crs("+proj=eqc +R=1 +type=crs".into()));
        let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap()
    }

    #[rstest::rstest]
    #[case::many_turns(100.0)]
    #[case::large_positive(1.234_567_890_123_456_8e30)]
    #[case::large_negative(-1.234_567_890_123_456_8e100)]
    #[case::very_large(1e200)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute the actual native inverse/finalization"
    )]
    fn actual_inverse_longitude_images_and_preimages_keep_all_native_turns(#[case] longitude: f64) {
        inverse()
            .with_request(|held| {
                let source = Point::new_raw_xy(longitude, 0.0);
                let observation = held.observe_sample(source)?;
                let mapped = observation.mapped();
                let bounds =
                    Bounds::new_raw(longitude.next_down(), -0.01, longitude.next_up(), 0.01);
                let image = held
                    .coordinate_box_image_observed(bounds, &observation)?
                    .unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
                let window = Bounds::new_raw(
                    mapped.x.next_down(),
                    mapped.y - 0.0001,
                    mapped.x.next_up(),
                    mapped.y + 0.0001,
                );
                let cover = held
                    .coordinate_source_cover_observed(bounds, window, &observation)?
                    .unwrap()
                    .source_bounds()?
                    .unwrap();
                assert!(cover.minx() <= source.x && source.x <= cover.maxx());
                assert!(cover.miny() <= source.y && source.y <= cover.maxy());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute the actual native inverse/finalization"
    )]
    fn wide_finite_native_finalization_retains_field_admission_without_independent_subtraction_overflow()
     {
        inverse()
            .with_request(|held| {
                let observation = held.observe_sample(Point::new_raw_xy(1e100, 0.0))?;
                let bounds = Bounds::new_raw(-1e100, -0.01, 1e100, 0.01);
                let image = held
                    .coordinate_box_image_observed(bounds, &observation)?
                    .unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert!(image.image.iter().all(|value| finite(*value)));
                let field = held
                    .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Field)?
                    .unwrap();
                assert!(field.requirements()?.is_empty());
                assert_eq!(field.reversed()?, None);
                for x in [-1e100, -100.0, 0.0, 100.0, 1e100] {
                    let actual = held.map_sample_xy(Point::new_raw_xy(x, 0.0))?;
                    assert!(
                        image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper()
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}
