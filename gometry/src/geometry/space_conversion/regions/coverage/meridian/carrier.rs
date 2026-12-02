//! Whole native/original carrier laws, independent of field eligibility.
//!
//! Original endpoint images identify genuine records. Conditioning fragments
//! use declared affine coefficients or the source owner's whole-meridian law.
//! Arbitrary sampled curves cannot enter this relation.

use super::*;
use crate::geometry::ordinates::RootId;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_line;
use crate::geometry::space_conversion::regions::source_placement::grid::SourceGridCurve;
use crate::geometry::space_conversion::regions::source_view::SourceCircle;

/// Exact Root-clock interval of an actual whole native Chart fragment.
pub(super) fn chart_fragment(
    group: &CoverageGroup,
    span: usize,
    original: [Point; 2],
    frame: GeographicFrame,
) -> Result<Option<([Point; 2], [ExactRational; 2])>> {
    let OriginalSource::Chart(source) = &group.source else {
        return Ok(None);
    };
    let Some(SourceGridCurve::Chart {
        source: native,
        edge,
    }) = source.native_grid_curve(dart(span, 0))?
    else {
        return Ok(None);
    };
    if edge.frame() != frame || edge.retained_displacement().periods() != 0 {
        return Ok(None);
    }
    let native_coefficients = native.map(|point| [point.x, point.y].map(ExactRational::from_f64));
    let Some(parameters) = affine_interval(&native_coefficients, original)? else {
        return Ok(None);
    };
    Ok(Some((native, parameters)))
}

/// Enclose both straight laws without deriving a root parameter from a rounded port.
pub(super) fn chart_fragment_longitudes(
    group: &CoverageGroup,
    span: usize,
    original: [Point; 2],
    frame: GeographicFrame,
) -> Result<Option<([Point; 2], [f64; 2])>> {
    let OriginalSource::Chart(source) = &group.source else {
        return Ok(None);
    };
    let dart = dart(span, 0);
    let Some(SourceGridCurve::Chart {
        source: points,
        edge,
    }) = source.native_grid_curve(dart)?
    else {
        return Ok(None);
    };
    if edge.frame() != frame || edge.retained_displacement().periods() != 0 {
        return Ok(None);
    }
    let mut lo = original[0].x.min(original[1].x);
    let mut hi = original[0].x.max(original[1].x);
    for point in source.conversion_ordinary_exact_span_points(dart)? {
        let (lower, upper) = point.x.outward_bounds()?;
        lo = lo.min(lower);
        hi = hi.max(upper);
    }
    for point in points {
        lo = lo.min(point.x);
        hi = hi.max(point.x);
    }
    Ok(Some((points, [lo, hi])))
}

/// A native spherical meridian fragment located in its genuine angular root.
///
/// The native owner establishes the complete ordinary meridian family, including
/// all attached original contributors. Endpoint evaluation locates the limits
/// only after that law; it cannot certify an arbitrary curved span.
#[expect(
    clippy::float_cmp,
    reason = "the declared ordinary meridian retains a literal source longitude"
)]
pub(super) fn spherical_meridian_fragment(
    group: &CoverageGroup,
    span: usize,
    root: RootId,
    original: [Point; 2],
    frame: GeographicFrame,
) -> Result<Option<([Point; 2], [ExactRational; 2])>> {
    let OriginalSource::Spherical(source) = &group.source else {
        return Ok(None);
    };
    if original[0].x != original[1].x
        || !source.native_circle_inputs(
            span,
            &SourceCircle::Meridian(ExactRational::from_f64(original[0].x)),
        )?
    {
        return Ok(None);
    }
    let curve = crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
        source
            .sources()
            .source_root(root)
            .expect("the attached root belongs to this source"),
        None,
    )?;
    let nodes = source.span_nodes(span);
    let images = source.original_images(root);
    let mut points = [Point::new_raw_xy(0.0, 0.0); 2];
    let mut parameters = [ExactRational::zero(), ExactRational::one()];
    for (side, ((point, parameter), node)) in points
        .iter_mut()
        .zip(&mut parameters)
        .zip(nodes)
        .enumerate()
    {
        if let Some((end, (_, original_point))) = images.and_then(|images| {
            images
                .into_iter()
                .zip(original)
                .enumerate()
                .find(|&(_, (image, _))| image == node)
        }) {
            *point = original_point;
            *parameter = endpoint(end);
        } else {
            *point = source.sample_native(dart(span, 0), if side == 0 { 0.0 } else { 1.0 })?;
            if point.x != original[0].x
                || point.y < original[0].y.min(original[1].y)
                || point.y > original[0].y.max(original[1].y)
                || point.y.abs() >= frame.pole()
            {
                return Ok(None);
            }
            *parameter = ExactRational::from_f64(curve.projection_parameter(*point)?);
        }
    }
    if parameters[0] == parameters[1] {
        return Ok(None);
    }
    Ok(Some((points, parameters)))
}

/// Two declared affine laws agree on the ENTIRE directed native interval.
pub(super) fn affine_interval(
    native: &[[ExactRational; 2]; 2],
    original: [Point; 2],
) -> Result<Option<[ExactRational; 2]>> {
    let original = original.map(|point| [point.x, point.y].map(ExactRational::from_f64));
    if original[0] == original[1] {
        return Ok(None);
    }
    let [first, last] = native.each_ref().map(|point| {
        let parameter = project_rational_line(&original, point)?;
        Ok::<_, crate::error::Error>((
            interpolate_rational_segment(&original, &parameter)? == *point,
            parameter,
        ))
    });
    let (first_agrees, first) = first?;
    let (last_agrees, last) = last?;
    if !first_agrees || !last_agrees || first == last {
        return Ok(None);
    }
    for parameter in [&first, &last] {
        if parameter.try_cmp(&ExactRational::zero())?.is_lt()
            || parameter.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
    }
    Ok(Some([first, last]))
}
