//! Styled planar buffering and selected-area zero buffers in the source model.

#[cfg(test)]
use crate::geometry::DEFAULT_MITER_LIMIT;
use crate::geometry::constructive::{
    Result, WalkJoinRule, convex_buffer_budgeted, point_buffer, winding_sided_stroke_budgeted,
    winding_stroke_budgeted,
};
use crate::geometry::graph::ArealLayout;
use crate::geometry::overlay::ExactSourceInventory;
use crate::geometry::topology::{SelectedChartComplex, SelectedSphericalComplex};
use crate::geometry::{
    BufferCapStyle, BufferJoinStyle, BufferSide, ExpansionBudget, GeometryErrorKind, LineSeq,
    Shape, polygon_parts_to_shape, same_topological_coordinate,
};
use crate::{Finite, Positive};

pub(super) mod planar;

/// Reject sources without a stored areal component before selecting area.
///
/// A stored polygon is only a candidate: shell/hole composition can still
/// cancel its complete selected support.
pub(crate) fn buffer_has_areal_component(shape: &Shape) -> bool {
    match shape {
        Shape::Polygon(_) | Shape::MultiPolygon(_) => !shape.is_empty(),
        Shape::GeometryCollection(_) => shape
            .try_for_each_first_component(&mut |component| {
                if matches!(component, crate::geometry::Component::Polygon(_)) {
                    Err(())
                } else {
                    Ok(())
                }
            })
            .is_err(),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => false,
    }
}

/// Select the areal part of a zero-distance buffer in the source topology.
///
/// Boundary and isolated support do not become area. The source is flattened
/// before its one selected-union construction because buffers publish XY.
pub(crate) fn zero_buffer_in_domain(
    shape: &Shape,
    domain: crate::geometry::TopologyDomain,
) -> Result<Shape> {
    if shape.has_full_polygon() {
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    }
    if !buffer_has_areal_component(shape) {
        return Ok(Shape::empty_polygon());
    }
    let source = shape.force_2d()?;
    let selected = crate::geometry::overlay_all(
        &[source],
        domain,
        crate::geometry::OverlayOp::Union,
        crate::geometry::Strictness::Lenient,
    )?;
    let mut polygons = Vec::new();
    selected.try_for_each_component(&mut |component| {
        if let crate::geometry::Component::Polygon(polygon) = component {
            polygons.push(polygon.clone());
        }
        Ok::<_, crate::error::Error>(())
    })?;
    Ok(polygon_parts_to_shape(polygons))
}

/// Test selected closed support without requiring a rounded output geometry.
///
/// This borrows one model-native selected construction; stored polygonal
/// input can be nonempty even when its selected support cancels completely.
pub(crate) fn buffer_source_nonempty(
    shape: &Shape,
    domain: crate::geometry::TopologyDomain,
    budget: &mut ExpansionBudget,
) -> Result<bool> {
    let source = shape.force_2d()?;
    Ok(match domain {
        crate::geometry::TopologyDomain::Chart(frame) => {
            SelectedChartComplex::build(&source, frame)?.has_selected_support()
        },
        crate::geometry::TopologyDomain::Spherical(frame) => {
            let source = SelectedSphericalComplex::build(&source, frame)?;
            let view = source.support_view();
            let layout = view.layout();
            !matches!(layout.areal, ArealLayout::Empty)
                || !layout.lines.is_empty()
                || !layout.points.is_empty()
        },
        crate::geometry::TopologyDomain::Cartesian => {
            let inventory = ExactSourceInventory::from_shapes(&[source])?;
            let selected = crate::geometry::overlay::SelectedPlanarComplex::build(
                &inventory, "buffer", budget,
            )?
            .conversion_selection();
            selected
                .faces
                .into_iter()
                .chain(selected.spans)
                .chain(selected.nodes)
                .any(|selected| selected)
        },
    })
}

/// A regularized round erosion has no interior when the diameter reaches
/// either bounding extent. Compare exactly only when subtraction cannot
/// separate the extent from the diameter, including overflow on both sides.
fn round_erosion_has_no_interior(bounds: crate::geometry::Bounds, radius: f64) -> Result<bool> {
    use crate::geometry::tessellation::exact::{ExactDyadic, try_difference};

    let diameter = radius + radius;
    for (min, max) in [
        (bounds.minx(), bounds.maxx()),
        (bounds.miny(), bounds.maxy()),
    ] {
        let extent = max - min;
        let collapsed = match extent.partial_cmp(&diameter) {
            Some(std::cmp::Ordering::Less) => true,
            Some(std::cmp::Ordering::Equal) => !try_difference(max, min)?
                .cmp_magnitude_scaled_with_work(
                    &ExactDyadic::from_f64(radius),
                    1,
                    &mut crate::work::Unmetered,
                )?
                .is_gt(),
            Some(std::cmp::Ordering::Greater) | None => false,
        };
        if collapsed {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Shape {
    #[cfg(test)]
    pub fn buffer(&self, distance: f64) -> Result<Self> {
        self.buffer_with_style(
            distance,
            BufferCapStyle::Round,
            BufferJoinStyle::Round,
            None,
            Positive::try_new("miter_limit", DEFAULT_MITER_LIMIT)?,
        )
    }

    #[cfg(test)]
    pub(crate) fn buffer_with_style(
        &self,
        distance: f64,
        cap_style: BufferCapStyle,
        join_style: BufferJoinStyle,
        tolerance: Option<f64>,
        miter_limit: Positive,
    ) -> Result<Self> {
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        self.buffer_with_style_budgeted(
            distance,
            cap_style,
            join_style,
            tolerance,
            miter_limit,
            &mut budget,
        )
    }

    pub(crate) fn buffer_with_style_budgeted(
        &self,
        distance: f64,
        cap_style: BufferCapStyle,
        join_style: BufferJoinStyle,
        tolerance: Option<f64>,
        miter_limit: Positive,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let distance = Finite::try_new("distance", distance)?.get();
        // Buffering any empty geometry yields the operation's typed empty
        // polygon; short-circuit before handing the empty input to the
        // constructive route.
        if self.is_empty() {
            return Ok(Self::empty_polygon());
        }
        super::metric_disk::DiskAccuracy::new(tolerance, false)?;
        if self.has_full_polygon() {
            return Ok(Self::Polygon(crate::geometry::Polygon::full()));
        }
        let miter_limit = miter_limit.get();
        let rule = WalkJoinRule::new(join_style, miter_limit);
        if distance < 0.0
            && matches!(rule, WalkJoinRule::Arc)
            && matches!(
                self,
                Self::Polygon(_) | Self::MultiPolygon(_) | Self::GeometryCollection(_)
            )
            && let Some(bounds) = self.bounds()
            && round_erosion_has_no_interior(bounds, -distance)?
        {
            return Ok(Self::empty_polygon());
        }
        if same_topological_coordinate(distance, 0.0)
            && matches!(self, Self::Polygon(_))
            && self.validate()?.is_none()
        {
            return self.force_2d();
        }
        // The admitted geometry is the occupied support: buffering does not
        // run a tolerance-based input simplifier before constructing it.
        // Convex hole-free polygons buffer constructively (offset edges +
        // styled joins, no boolean resolution) — see `convex_buffer_budgeted`.
        if let Self::Polygon(polygon) = self
            && let Some(fast) = convex_buffer_budgeted(polygon, distance, rule, tolerance, budget)?
        {
            return Ok(fast);
        }
        // General areal input keeps its original selected support while
        // composing the styled boundary footprint. Collapsed areal support is
        // handled by that same owner rather than reinterpreting stored rings.
        if let Some(result) = self.winding_route(distance, cap_style, rule, tolerance, budget)? {
            return Ok(result);
        }
        Err(GeometryErrorKind::unrepresentable_output("buffer"))
    }

    /// Route one shape through the winding buffer engine (see
    /// [`buffer_with_style`](Self::buffer_with_style)); `None` means the
    /// constructive route has no usable loop.
    pub(crate) fn winding_route(
        &self,
        distance: f64,
        cap_style: BufferCapStyle,
        rule: WalkJoinRule,
        tolerance: Option<f64>,
        budget: &mut ExpansionBudget,
    ) -> Result<Option<Self>> {
        if distance <= 0.0 {
            return match self {
                Self::Polygon(_) | Self::MultiPolygon(_) | Self::GeometryCollection(_) => {
                    planar::buffer(self, distance, cap_style, rule, tolerance, budget).map(Some)
                },
                // Non-positive distances annihilate puntal/lineal input.
                Self::Point(_)
                | Self::MultiPoint(_)
                | Self::LineString(_)
                | Self::MultiLineString(_)
                | Self::Empty(..) => Ok(Some(Self::empty_polygon())),
                Self::Extended(extended) => {
                    return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                        "this operation",
                        extended.kind(),
                    ));
                },
            };
        }
        match self {
            Self::Point(point) => point_buffer(*point, distance, tolerance, budget).map(Some),
            Self::MultiPoint(_) | Self::Polygon(_) | Self::MultiPolygon(_) => {
                planar::buffer(self, distance, cap_style, rule, tolerance, budget).map(Some)
            },
            Self::LineString(chain) => winding_stroke_budgeted(
                std::slice::from_ref(chain),
                distance,
                cap_style,
                rule,
                tolerance,
                budget,
            ),
            Self::MultiLineString(lines) => winding_stroke_budgeted(
                lines.as_slice(),
                distance,
                cap_style,
                rule,
                tolerance,
                budget,
            ),
            Self::GeometryCollection(parts) => {
                // A collection with one real member buffers AS that member
                // (the convex/point fast paths apply); mixed collections share
                // one arrangement.  Find that member across nested collections
                // in one iterative pass: recursively asking `is_empty()` at
                // every one-child wrapper rescanned the entire tail at each
                // level and made a deep collection quadratic.
                match sole_nonempty_collection_member(parts) {
                    Some(only) => only.winding_route(distance, cap_style, rule, tolerance, budget),
                    _ => {
                        planar::buffer(self, distance, cap_style, rule, tolerance, budget).map(Some)
                    },
                }
            },
            Self::Empty(..) => Ok(Some(Self::empty_polygon())),
            Self::Extended(extended) => Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            )),
        }
    }

    pub(crate) fn buffer_sided_budgeted(
        &self,
        distance: f64,
        side: BufferSide,
        join_style: BufferJoinStyle,
        tolerance: Option<f64>,
        miter_limit: Positive,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        debug_assert!(
            side != BufferSide::Both,
            "callers route 'both' to buffer_with_style"
        );
        let distance = Finite::try_new("distance", distance)?.get();
        if distance < 0.0 {
            return Err(GeometryErrorKind::NegativeSidedBufferDistance.into());
        }
        super::metric_disk::DiskAccuracy::new(tolerance, false)?;
        let rule = WalkJoinRule::new(join_style, miter_limit.get());
        let mut chains = Vec::new();
        let mut stack = vec![self];
        while let Some(geometry) = stack.pop() {
            match geometry {
                Self::LineString(line) => chains.push(line.as_coords()),
                Self::MultiLineString(lines) => {
                    chains.extend(lines.iter().map(LineSeq::as_coords));
                },
                Self::GeometryCollection(parts) => stack.extend(parts.iter().rev()),
                Self::Empty(..) => {},
                Self::Point(_) | Self::MultiPoint(_) | Self::Polygon(_) | Self::MultiPolygon(_) => {
                    return Err(GeometryErrorKind::SidedBufferRequiresLineal.into());
                },
                Self::Extended(extended) => {
                    return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                        "this operation",
                        extended.kind(),
                    ));
                },
            }
        }
        if chains.is_empty() || same_topological_coordinate(distance, 0.0) {
            return Ok(Self::empty_polygon());
        }
        let signed = match side {
            BufferSide::Left => distance,
            BufferSide::Right | BufferSide::Both => -distance,
        };
        winding_sided_stroke_budgeted(&chains, signed, rule, tolerance, budget)
    }
}

/// The only non-empty non-collection member of `parts`, if there is exactly
/// one.  An explicit stack keeps deeply nested one-child collections off the
/// Rust call stack and never asks a collection to recursively scan itself.
fn sole_nonempty_collection_member(parts: &[Shape]) -> Option<&Shape> {
    let mut stack: Vec<&Shape> = parts.iter().rev().collect();
    let mut only = None;
    while let Some(part) = stack.pop() {
        match part {
            Shape::GeometryCollection(nested) => stack.extend(nested.iter().rev()),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::Extended(_) => {
                if !part.is_empty() && only.replace(part).is_some() {
                    return None;
                }
            },
            Shape::Empty(..) => {},
        }
    }
    only
}

#[cfg(test)]
mod full_tests {
    use super::*;
    use crate::geometry::{Point, Polygon};

    #[test]
    fn full_support_stays_full_under_expansion_zero_buffer_and_erosion() {
        let full = Shape::Polygon(Polygon::full());
        let collection = Shape::geometry_collection(vec![
            Shape::Point(Point::new_raw_xy(1.0, 2.0)),
            full.clone(),
        ])
        .unwrap();
        for shape in [&full, &collection] {
            for distance in [-100.0, 0.0, 100.0] {
                let Shape::Polygon(result) = shape.buffer(distance).unwrap() else {
                    panic!("buffering Full preserves surface support");
                };
                assert!(result.is_full());
                assert_eq!(result.rings().len(), 0);
            }
        }
    }
}
