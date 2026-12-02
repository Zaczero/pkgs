//! Original-vertex simplification over one native spherical source construction.
//!
//! Original curve windows survive every removal. The transient interaction
//! index spans the complete member tree, including explicit point constraints;
//! publication retains source fields at the actual canonical endpoint images.

use geographiclib_rs::Geodesic;

use super::normal_guard::{GuardEdge, NormalShortcutGuard};
use crate::NonNegative;
use crate::crs::{GeodesicMetric, NormalDistanceCurve, NormalDistanceSection};
use crate::error::{ErrorKind, Result};
use crate::geographic::GeographicFrame;
use crate::geometry::clearance::normal_section::sections_deviation;
use crate::geometry::coverage::{
    original_span_window, original_window_priority, simplify_chain_guarded_with_try_remove,
};
use crate::geometry::geographic_area::{normal_ring_signed_area, round_geographic_area};
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::ordinates::RootId;
use crate::geometry::sources::{SourcePath, SourcePathKind};
use crate::geometry::topology::SelectedSphericalComplex;
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, Coordinates as _, ExactDyadic, ExpansionBudget, GeometryErrorKind,
    LineSeq, MOrdinate, Point, Shape, SimplifyMethod, ZOrdinate,
};
use crate::work::Unmetered;

#[cfg(test)]
mod tests;

/// Original source indices and their actual canonical endpoint images.
struct PathPlan<'a> {
    images: OriginalPathImages<'a>,
    kept: Vec<usize>,
}

/// A source path and its own contiguous original-root endpoint receipts.
struct OriginalPathImages<'a> {
    path: &'a SourcePath,
    images: &'a [[u32; 2]],
}

impl OriginalPathImages<'_> {
    fn node(&self, vertex: usize) -> u32 {
        if vertex == 0 {
            self.images.first().expect("a path has an original edge")[0]
        } else {
            self.images
                .get(vertex.wrapping_sub(1))
                .expect("retained vertices belong to this original path")[1]
        }
    }

    fn point(&self, complex: &SelectedSphericalComplex, vertex: usize) -> Point {
        endpoint_image(
            complex,
            self.node(vertex),
            self.path.coordinates.point_at(vertex),
        )
    }
}

/// Simplify one whole geometry while retaining its original source inventory.
pub(super) fn simplify(
    shape: &Shape,
    frame: GeographicFrame,
    metric: &GeodesicMetric,
    tolerance: f64,
    method: SimplifyMethod,
    preserve_topology: bool,
) -> Result<Shape> {
    let tolerance = NonNegative::try_new("tolerance", tolerance)?.get();
    if matches!(
        shape,
        Shape::Point(_) | Shape::MultiPoint(_) | Shape::Empty(..)
    ) || matches!(shape, Shape::Polygon(polygon) if polygon.is_full())
    {
        return Ok(shape.clone());
    }
    let complex = SelectedSphericalComplex::build(shape, frame)?;
    let sources = complex.sources();
    if sources.paths.is_empty() {
        return Ok(shape.clone());
    }
    let edge_count = sources.edge_count();
    let images = (0..edge_count)
        .map(|root| {
            complex
                .original_images(root_id(root))
                .ok_or_else(|| GeometryErrorKind::unrepresentable_output("simplify"))
        })
        .collect::<Result<Vec<_>>>()?;
    let point_images = sources
        .points
        .iter()
        .enumerate()
        .map(|(index, _)| {
            complex
                .original_images(root_id(edge_count.wrapping_add(index)))
                .map(|images| images[0])
                .ok_or_else(|| GeometryErrorKind::unrepresentable_output("simplify"))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut topology = if preserve_topology {
        let mut root_edges = vec![Vec::new(); edge_count];
        let mut pinned = vec![false; edge_count];
        let node = |id| complex.node(id).1;
        let mut native_edges = Vec::with_capacity(complex.span_count());
        let mut roots = Vec::with_capacity(complex.span_count());
        for span in 0..complex.span_count() {
            let source = complex.span(forward_dart(span));
            let mut contributors: Vec<_> =
                source.eligible_sources().map(|(root, ..)| root).collect();
            contributors.sort_unstable();
            contributors.dedup();
            if !contributors.is_empty() {
                native_edges.push(source.nodes());
                roots.push(contributors);
            }
        }
        let (guard, entries) = NormalShortcutGuard::new(
            node,
            native_edges,
            point_images.iter().copied().chain(
                images
                    .iter()
                    .filter_map(|&[first, last]| (first == last).then_some(first)),
            ),
        );
        for (entry, roots) in entries.into_iter().zip(roots) {
            if let [root] = roots.as_slice() {
                root_edges
                    .get_mut(*root)
                    .expect("source root belongs to this catalog")
                    .push(entry);
            } else {
                for root in roots {
                    *pinned
                        .get_mut(root)
                        .expect("source root belongs to this catalog") = true;
                }
            }
        }
        for (root, edges) in root_edges.iter().enumerate() {
            let endpoints = *images
                .get(root)
                .expect("one image receipt per original root");
            if endpoints[0] == endpoints[1] || edges.is_empty() {
                *pinned
                    .get_mut(root)
                    .expect("one pin slot per original root") = true;
                continue;
            }
            for edge in edges {
                let [start, end] = edge.nodes();
                if !guard.on_arc(start, endpoints)? || !guard.on_arc(end, endpoints)? {
                    // Native conditioning/noding can bend an endpoint chord. Such
                    // an original edge is not a two-arc sweep; retain its vertices.
                    *pinned
                        .get_mut(root)
                        .expect("one pin slot per original root") = true;
                    break;
                }
            }
        }
        Some((guard, root_edges, pinned))
    } else {
        None
    };
    let mut plans = crate::collections::try_hash_map_with_capacity(sources.paths.len())?;
    let mut work = ExpansionBudget::new("simplify", "tolerance");
    let unit = Geodesic::new(1.0, metric.geodesic.f);
    let mut changed = false;
    for path in &sources.paths {
        let coordinates = &path.coordinates;
        let count = coordinates.coord_count();
        if count < 2 {
            continue;
        }
        let sites = OriginalPathImages {
            path,
            images: images
                .get(path.edges.clone())
                .expect("a path owns its original root range"),
        };
        let curves = if matches!(method, SimplifyMethod::Dp) {
            path.edges
                .clone()
                .map(|edge| NormalDistanceCurve::new(frame, path.edge_points(edge)))
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let sections = curves
            .iter()
            .map(|curve| {
                curve
                    .as_ref()
                    .map(|curve| NormalDistanceSection::original(curve, &unit))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut blocked = Vec::new();
        let mut live: Vec<Option<Vec<GuardEdge>>> =
            if let Some((_, root_edges, pinned)) = &mut topology {
                blocked.reserve(count);
                blocked.push(0_usize);
                for root in path.edges.clone() {
                    let previous = *blocked.last().expect("prefix starts at zero");
                    blocked.push(previous.wrapping_add(usize::from(
                        *pinned.get(root).expect("one pin slot per original root"),
                    )));
                }
                path.edges
                    .clone()
                    .map(|root| {
                        Some(std::mem::take(
                            root_edges
                                .get_mut(root)
                                .expect("one edge bundle per original root"),
                        ))
                    })
                    .collect()
            } else {
                Vec::new()
            };
        let candidate = |before, index, after| {
            if preserve_topology
                && if before <= after {
                    blocked.get(before) != blocked.get(after)
                } else {
                    blocked.get(before) != blocked.last() || blocked.first() != blocked.get(after)
                }
            {
                return Ok(None);
            }
            match method {
                SimplifyMethod::Dp => Ok(Some(original_window_priority(
                    0,
                    original_span_window(before, after, count).count(),
                ))),
                SimplifyMethod::Vw => deviation_area(
                    metric,
                    frame,
                    [before, index, after].map(|index| sites.point(&complex, index)),
                    tolerance,
                ),
            }
        };
        let kept = simplify_chain_guarded_with_try_remove(
            count,
            |index| sites.point(&complex, index).xy(),
            matches!(path.kind, SourcePathKind::Ring { .. }),
            &candidate,
            |before, index, after, _, _, _| {
                let Some(shortcut) = shortcut(frame, [
                    sites.point(&complex, before),
                    sites.point(&complex, after),
                ])?
                else {
                    return Ok(false);
                };
                if matches!(method, SimplifyMethod::Dp) && tolerance.is_finite() {
                    let target = NormalDistanceSection::original(&shortcut, &unit)?;
                    let error = sections_deviation(
                        metric,
                        original_span_window(before, after, count).filter_map(|span| {
                            sections.get(span).expect("original source span").as_ref()
                        }),
                        &target,
                        tolerance,
                        &mut work,
                    )?;
                    let within = error.bounds.upper <= tolerance;
                    if !within {
                        return Ok(false);
                    }
                }
                if let Some((guard, ..)) = &mut topology {
                    let removed = [before, index].map(|vertex| {
                        live.get(vertex)
                            .expect("vertex belongs to this path")
                            .as_deref()
                            .expect("a live vertex starts a live arc")
                    });
                    let Some(replacement) = guard.try_replace(
                        [sites.node(before), sites.node(index), sites.node(after)],
                        removed,
                    )?
                    else {
                        return Ok(false);
                    };
                    *live
                        .get_mut(before)
                        .expect("previous vertex belongs to this path") = Some(vec![replacement]);
                    *live
                        .get_mut(index)
                        .expect("removed vertex belongs to this path") = None;
                }
                Ok(true)
            },
        )?;
        changed |= kept.len() != count;
        plans.insert(
            (
                coordinates
                    .shared_xy_key()
                    .expect("the catalog shares the input coordinate owner"),
                matches!(path.kind, SourcePathKind::Ring { .. }),
            ),
            PathPlan {
                images: sites,
                kept,
            },
        );
    }
    drop(topology);
    if !changed {
        return Ok(shape.clone());
    }
    // Explicit point members remain part of the same construction even when
    // union selection absorbs them into area or curve support.
    let mut points = crate::collections::try_hash_map_with_capacity(point_images.len())?;
    for (source, node) in sources.points.iter().zip(point_images) {
        points.insert((source.point.x.to_bits(), source.point.y.to_bits()), node);
    }
    publish(
        shape,
        &|coordinates, ring| {
            let Some(plan) = coordinates
                .shared_xy_key()
                .and_then(|key| plans.get(&(key, ring)))
            else {
                return Ok(coordinates.clone());
            };
            let mut output = CoordSeqBuilder::with_capacity(coordinates.axes(), plan.kept.len());
            for &index in &plan.kept {
                output.push(endpoint_image(
                    &complex,
                    plan.images.node(index),
                    coordinates.point_at(index),
                ));
            }
            output.finish()
        },
        &|point| {
            points
                .get(&(point.x.to_bits(), point.y.to_bits()))
                .map_or(point, |&node| endpoint_image(&complex, node, point))
        },
    )
}

/// Coordinate ownership does not imply a path role: a MultiPoint can share its
/// columns with a LineString, and a closed line can share them with a ring.
fn publish(
    shape: &Shape,
    path: &impl Fn(&CoordSeq, bool) -> Result<CoordSeq>,
    point: &impl Fn(Point) -> Point,
) -> Result<Shape> {
    Ok(match shape {
        Shape::Point(value) => Shape::Point(point(*value)),
        Shape::MultiPoint(values) => Shape::MultiPoint(values.with_coords(
            values.try_map_points(|value| Ok::<_, crate::error::Error>(point(value)))?,
        )),
        Shape::LineString(value) => Shape::LineString(LineSeq::try_new(path(value, false)?)?),
        Shape::MultiLineString(values) => {
            let mut output = Vec::with_capacity(values.len());
            for value in values.iter() {
                output.push(LineSeq::try_new(path(value, false)?)?);
            }
            Shape::MultiLineString(values.with_values(output))
        },
        Shape::Polygon(value) => {
            Shape::Polygon(value.try_map_ring_seqs(|value| path(value, true))?)
        },
        Shape::MultiPolygon(values) => {
            let mut output = Vec::with_capacity(values.len());
            for value in values.iter() {
                output.push(value.try_map_ring_seqs(|value| path(value, true))?);
            }
            Shape::MultiPolygon(values.with_values(output))
        },
        Shape::GeometryCollection(values) => {
            Shape::GeometryCollection(values.try_map_members(|value| publish(value, path, point))?)
        },
        Shape::Empty(..) => shape.clone(),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}

fn root_id(root: usize) -> RootId {
    RootId::from_index(u32::try_from(root).expect("admitted original root width"))
}

/// Source fields stay literal; XY is the canonical endpoint image, not root replay.
fn endpoint_image(complex: &SelectedSphericalComplex, node: u32, source: Point) -> Point {
    let ([x, y], _) = complex.node(node);
    Point::new_raw_axes(x, y, ZOrdinate(source.z()), MOrdinate(source.m()))
}

/// Construct a normal shortcut in the admitted source frame.
///
/// Coincident or antipodal endpoints return `None`; other construction errors
/// propagate. A missing shortcut retains its waypoint rather than rejecting Space.
pub(in crate::geometry) fn shortcut(
    frame: GeographicFrame,
    points: [Point; 2],
) -> Result<Option<NormalDistanceCurve>> {
    match NormalDistanceCurve::new(frame, points) {
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            Ok(None)
        },
        result => result,
    }
}

/// Smaller physical filling of the current three-normal-edge deviation cycle.
///
/// Return its selected-surface area only below `tolerance² / 2`; inadmissible
/// arcs retain their vertex. Finite tolerances are metres. Infinite tolerance
/// requests the area without a cutoff.
pub(in crate::geometry) fn deviation_area(
    metric: &GeodesicMetric,
    frame: GeographicFrame,
    [a, b, c]: [Point; 3],
    tolerance: f64,
) -> Result<Option<f64>> {
    if shortcut(frame, [a, c])?.is_none() {
        return Ok(None);
    }
    let coordinates = [a, b, c, a];
    let ring = coordinates.as_slice();
    let integral = match normal_ring_signed_area(metric, &ring, frame, &mut Unmetered) {
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Geometry(
                    GeometryErrorKind::AntipodalSphericalEdge
                        | GeometryErrorKind::UnrepresentableOutput { .. }
                )
            ) =>
        {
            return Ok(None);
        },
        result => result?,
    };
    let surface = integral.surface_area(&mut Unmetered)?;
    let mut area = integral.signed.abs();
    // This three-minor-arc trace has bounded whole-surface winding. Fold its
    // integral gauge before rounding, including small deviations near a pole.
    while area.cmp(&surface).is_ge() {
        area = ExactDyadic::try_subtract_refs(&area, &surface)?;
    }
    let complement = ExactDyadic::try_subtract_refs(&surface, &area)?;
    if complement.cmp(&area).is_lt() {
        area = complement;
    }
    if tolerance.is_finite() {
        let threshold = ExactDyadic::from_f64(tolerance)
            .try_product(&ExactDyadic::from_f64(tolerance))?
            .try_product(&ExactDyadic::from_f64(0.5))?;
        if area.cmp(&threshold).is_ge() {
            return Ok(None);
        }
    }
    round_geographic_area(&area).map(Some)
}
