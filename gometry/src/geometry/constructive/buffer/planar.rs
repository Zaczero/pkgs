//! Styled expansion and regularized erosion of one selected Cartesian support.
//!
//! Original areal members are selected once. Their native boundaries supply a
//! common two-sided footprint: expansion unites it with the original area,
//! while erosion removes it from that same area. No emitted polygon becomes a
//! new original operand between those decisions.

use super::super::WalkJoinRule;
use super::super::winding::region::{self, Publication};
use super::super::winding::stroke::{PreparedStroke, StrokeRow};
use crate::error::Result;
use crate::geometry::graph::ArealLayout;
use crate::geometry::overlay::{DerivedPlanarDrawing, ExactSourceInventory, SelectedPlanarComplex};
use crate::geometry::{
    BufferCapStyle, Component, CoordSeq, ExpansionBudget, GeometryErrorKind, HashSet, Point,
    Segment, Shape, XY, canonical_f64_bits, polygon_parts_to_shape, same_point,
};

/// Operation-owned source selection and style plans, before approximation.
enum BufferSource {
    Full,
    Finite {
        area: Vec<(Segment, [i64; 2])>,
        strokes: StrokeRow,
    },
}

/// Select one original support and publish a complete capacity-admitted result.
pub(in crate::geometry::constructive) fn buffer(
    original: &Shape,
    distance: f64,
    cap: BufferCapStyle,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let BufferSource::Finite { area, strokes } =
        prepare(original, distance, cap, rule, tolerance, budget)?
    else {
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    };
    let mut refinement = region::CapacityRefinement::new(strokes.minimum_sites());
    loop {
        let capacity = budget
            .proposal_capacity(strokes.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let (loops, _) = strokes.propose(tolerance, capacity)?;
        let observed = loops
            .iter()
            .fold(0_usize, |sum, (xs, _)| sum.saturating_add(xs.len()));
        let inputs = combine(&area, loops);
        let drawing = DerivedPlanarDrawing::build(inputs, budget.operation())?;
        let faces = region::face_windings(&drawing, |weight| *weight)
            .into_iter()
            .map(|[source, footprint]| {
                if distance > 0.0 {
                    source > 0 || footprint > 0
                } else {
                    source > 0 && footprint <= 0
                }
            })
            .collect();
        let selected = region::select(&drawing, faces, budget.operation())?;
        let count = selected.coordinate_count();
        if distance > 0.0 && count == 0 && (!area.is_empty() || !strokes.is_empty()) {
            return Err(GeometryErrorKind::unrepresentable_output("buffer"));
        }
        if distance != 0.0
            && count > budget.remaining()
            && refinement.coarsen(observed, count, budget)
        {
            continue;
        }
        let publication = if distance == 0.0 {
            Publication::Input
        } else {
            Publication::Generated
        };
        return Ok(polygon_parts_to_shape(
            selected.publish(publication, budget)?,
        ));
    }
}

fn combine(
    area: &[(Segment, [i64; 2])],
    loops: Vec<(Vec<f64>, Vec<f64>)>,
) -> Vec<(Segment, [i64; 2])> {
    let mut inputs = area.to_vec();
    for (xs, ys) in loops {
        append_loop(&mut inputs, &xs, &ys);
    }
    inputs
}

/// Pay native original selection once and retain the resulting style plans.
fn prepare(
    original: &Shape,
    distance: f64,
    cap: BufferCapStyle,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<BufferSource> {
    if original.has_full_polygon() {
        return Ok(BufferSource::Full);
    }
    let mut polygons = Vec::new();
    let mut other = Vec::new();
    original.try_for_each_first_component(&mut |component| {
        match component {
            Component::Polygon(polygon) => {
                polygons.push(Shape::Polygon(polygon.clone()).force_2d()?);
            },
            Component::Point(_) | Component::LineString(_) => other.push(component),
        }
        Ok::<_, crate::error::Error>(())
    })?;
    let inventory = ExactSourceInventory::from_shapes(&polygons)?;
    let selected = SelectedPlanarComplex::build(&inventory, "buffer", budget)?;
    let layout = selected.selected_layout();
    let mut area = Vec::new();
    let mut strokes = Vec::new();
    let radius = distance.abs();
    match layout.areal {
        ArealLayout::Empty => {},
        ArealLayout::Full => return Ok(BufferSource::Full),
        ArealLayout::Boundaries(boundaries) => {
            strokes.reserve(boundaries.len());
            for (_, walk) in boundaries {
                area.reserve(walk.darts().len());
                for &dart in walk.darts() {
                    let [start, end] = selected.span_endpoints(dart);
                    area.push((Segment { start, end }, [1, 0]));
                }
                if radius != 0.0 {
                    let points: Vec<_> = walk
                        .nodes(selected.cells())
                        .map(|node| selected.node(node))
                        .collect();
                    let chain = CoordSeq::try_from_points(&points)?;
                    if let Some(stroke) =
                        PreparedStroke::new(&chain, radius, BufferCapStyle::Round, rule)?
                    {
                        strokes.push(stroke);
                    }
                }
            }
        },
    }
    if distance > 0.0 {
        strokes.reserve(
            layout
                .lines
                .len()
                .saturating_add(layout.points.len())
                .saturating_add(other.len()),
        );
        for walk in layout.lines {
            let points: Vec<_> = walk
                .nodes(selected.cells())
                .map(|node| selected.node(node))
                .collect();
            let chain = CoordSeq::try_from_points(&points)?;
            if let Some(stroke) = PreparedStroke::new(&chain, radius, BufferCapStyle::Round, rule)?
            {
                strokes.push(stroke);
            }
        }
        let mut point_sites =
            HashSet::with_hasher(crate::collections::collection_hash_state()?.clone());
        for node in layout.points {
            append_disk(&mut strokes, &mut point_sites, selected.node(node), radius);
        }
        for component in other {
            match component {
                Component::Point(point) => {
                    append_disk(&mut strokes, &mut point_sites, point, radius);
                },
                Component::LineString(line) => {
                    if let Some(stroke) = PreparedStroke::new(line.as_coords(), radius, cap, rule)?
                    {
                        strokes.push(stroke);
                    }
                },
                Component::Polygon(_) => unreachable!("areal originals have one selected owner"),
            }
        }
    }
    Ok(BufferSource::Finite {
        area,
        strokes: StrokeRow::new(strokes, tolerance)?,
    })
}

/// Identical selected point sites contribute one disk to the spatial union.
fn append_disk(
    strokes: &mut Vec<PreparedStroke>,
    sites: &mut HashSet<(u64, u64)>,
    point: Point,
    radius: f64,
) {
    if sites.insert((canonical_f64_bits(point.x), canonical_f64_bits(point.y))) {
        strokes.push(PreparedStroke::disk(point, radius));
    }
}

/// Append a closed footprint observation with no original-record identity.
fn append_loop(inputs: &mut Vec<(Segment, [i64; 2])>, xs: &[f64], ys: &[f64]) {
    debug_assert_eq!(xs.len(), ys.len());
    inputs.reserve(xs.len());
    let mut previous = xs.last().zip(ys.last()).map(|(&x, &y)| XY::new(x, y));
    for (&x, &y) in xs.iter().zip(ys) {
        let point = XY::new(x, y);
        if let Some(start) = previous
            && !same_point(start, point)
        {
            inputs.push((Segment { start, end: point }, [0, 1]));
        }
        previous = Some(point);
    }
}
