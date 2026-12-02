//! Cartesian source-ring reconstruction after joint exact-chain coarsening.
//!
//! Runs use original partition span/node IDs; retained coordinates recover fields
//! through their original recipient's complete source catalog. Geographic publication belongs to
//! the borrowed native Chart and Spherical owners instead.

use std::num::NonZeroUsize;

use super::{Chain, SimplifiedChain};
use crate::error::Result;
use crate::geometry::overlay::{ExactPartition, NodeId};
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, CoordinateAxes, Coordinates as _, GeometryErrorKind, MOrdinate,
    Point, Segment, Shape, ZOrdinate, same_point,
};

#[derive(Clone, Copy)]
struct SourceAtom {
    span: u32,
    reversed: bool,
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "NonZeroUsize proves the cyclic divisor is nonzero"
)]
const fn cyclic_index(index: usize, count: NonZeroUsize) -> usize {
    index.wrapping_rem(count.get())
}

pub(super) fn rebuild_row(
    shape: &Shape,
    cursor: &mut usize,
    ranges: &[std::ops::Range<usize>],
    source_segments: &[Segment],
    source_spans: &[Vec<(u32, bool)>],
    chain_of_span: &[u32],
    chains: &[Chain],
    simplified: &[SimplifiedChain],
    partition: &ExactPartition<'_>,
    mut resolve: impl FnMut(NodeId) -> Result<Point>,
) -> Result<Shape> {
    let mut ring = |ring: &CoordSeq| -> Result<Vec<NodeId>> {
        let range = ranges.get(*cursor).ok_or_else(|| {
            GeometryErrorKind::message("coverage source ring is absent from the admitted inventory")
        })?;
        *cursor = cursor.wrapping_add(1);
        if range.len() != ring.coord_count().saturating_sub(1) {
            return Err(GeometryErrorKind::message(
                "coverage source ring range does not match its coordinate count",
            ));
        }
        let mut atoms = Vec::new();
        for ordinal in range.clone() {
            let segment = source_segments
                .get(ordinal)
                .expect("admitted source edge ordinal");
            if same_point(segment.start, segment.end) {
                continue;
            }
            let spans = source_spans
                .get(ordinal)
                .expect("source edge has a native span view");
            if spans.is_empty() {
                return Err(GeometryErrorKind::message(
                    "coverage source segment has no exact atom",
                ));
            }
            atoms.extend(
                spans
                    .iter()
                    .map(|&(span, reversed)| SourceAtom { span, reversed }),
            );
        }
        let last = atoms
            .last()
            .expect("an admitted coverage ring has source atoms");
        let chain_for = |atom: &SourceAtom| {
            *chain_of_span
                .get(atom.span as usize)
                .expect("source span has a chain") as usize
        };
        // Start at a chain boundary, so every consecutive run is one slice,
        // even if its source sequence originally straddled ring closure.
        let start = atoms
            .iter()
            .zip(std::iter::once(last).chain(&atoms))
            .position(|(atom, previous)| chain_for(atom) != chain_for(previous))
            .unwrap_or(0);
        atoms.rotate_left(start);
        let mut output = Vec::with_capacity(atoms.len().wrapping_add(1));
        for run in atoms.chunk_by(|a, b| chain_for(a) == chain_for(b)) {
            let id = chain_for(run.first().expect("a chain run is nonempty"));
            let chain = chains.get(id).expect("source chain");
            let kept = &simplified
                .get(id)
                .expect("source chain simplification")
                .kept;
            let kept = match kept.split_last() {
                Some((last, prefix)) if prefix.first() == Some(last) => prefix,
                _ => kept.as_slice(),
            };
            let nodes = source_run_nodes(partition, run)?;
            let indices = chain_run_indices(chain, run, &nodes).ok_or_else(|| {
                GeometryErrorKind::message("coverage source run is absent from its exact chain")
            })?;
            // The final endpoint belongs to the next run (or closing record).
            for &index in indices.iter().take(indices.len().saturating_sub(1)) {
                if kept.binary_search(&index).is_ok() {
                    output.push(*chain.nodes.get(index).expect("retained source node"));
                }
            }
        }
        if let Some(&first) = output.first() {
            output.push(first);
        }
        Ok(output)
    };
    let polygons = match shape {
        Shape::Polygon(polygon) => std::slice::from_ref(polygon),
        Shape::MultiPolygon(polygons) => polygons.as_slice(),
        Shape::Empty(..) => return Ok(shape.clone()),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_) => unreachable!("coverage rows are polygonal"),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    };
    let mut axes = shape.axes();
    let mut written =
        Vec::with_capacity(polygons.iter().map(|polygon| polygon.rings().len()).sum());
    for polygon in polygons {
        for source in polygon.rings() {
            let points = ring(source.coords())?
                .into_iter()
                .map(&mut resolve)
                .collect::<Result<Vec<_>>>()?;
            for &point in &points {
                axes = axes.intersection(CoordinateAxes::from_point(point));
            }
            written.push(points);
        }
    }
    let mut written = written.into_iter();
    let mut sequence = |_: &CoordSeq| {
        let points = written
            .next()
            .expect("each original ring has one retained node walk");
        let mut coordinates = CoordSeqBuilder::with_capacity(axes, points.len());
        for point in points {
            coordinates.push(Point::new_raw_axes(
                point.x,
                point.y,
                ZOrdinate(axes.has_z().then(|| point.z().expect("common row Z"))),
                MOrdinate(axes.has_m().then(|| point.m().expect("common row M"))),
            ));
        }
        coordinates.finish()
    };
    Ok(match shape {
        Shape::Polygon(polygon) => Shape::Polygon(polygon.try_map_ring_seqs(&mut sequence)?),
        Shape::MultiPolygon(polygons) => Shape::MultiPolygon(
            polygons.try_map_values(axes, |polygon| polygon.try_map_ring_seqs(&mut sequence))?,
        ),
        Shape::Empty(..) => shape.clone(),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_) => unreachable!("coverage rows are polygonal"),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}

fn source_run_nodes(partition: &ExactPartition<'_>, run: &[SourceAtom]) -> Result<Vec<NodeId>> {
    let Some(first) = run.first() else {
        return Ok(Vec::new());
    };
    let first_span = partition.span_at(first.span as usize);
    let first_node = if first.reversed {
        first_span.end
    } else {
        first_span.start
    };
    let mut nodes = Vec::with_capacity(run.len().wrapping_add(1));
    nodes.push(first_node);
    let mut current = first_node;
    for atom in run {
        let span = partition.span_at(atom.span as usize);
        let (start, end) = if atom.reversed {
            (span.end, span.start)
        } else {
            (span.start, span.end)
        };
        if start != current {
            return Err(GeometryErrorKind::message(
                "coverage source atoms are not contiguous in ring order",
            ));
        }
        nodes.push(end);
        current = end;
    }
    Ok(nodes)
}

fn chain_run_indices(chain: &Chain, run: &[SourceAtom], nodes: &[NodeId]) -> Option<Vec<usize>> {
    let count = chain.spans.len();
    let count_nonzero = NonZeroUsize::new(count)?;
    if run.is_empty() || run.len() > count || nodes.len() != run.len().wrapping_add(1) {
        return None;
    }
    let cyclic = chain.nodes.first() == chain.nodes.last();
    let matches = |start: usize, forward: bool| {
        for (index, (atom, node)) in run.iter().zip(nodes).enumerate() {
            let (span_index, node_index) = if cyclic {
                if forward {
                    let index = cyclic_index(start.wrapping_add(index), count_nonzero);
                    (index, index)
                } else {
                    (
                        cyclic_index(
                            start
                                .wrapping_add(count)
                                .wrapping_sub(1)
                                .wrapping_sub(index),
                            count_nonzero,
                        ),
                        cyclic_index(start.wrapping_add(count).wrapping_sub(index), count_nonzero),
                    )
                }
            } else if forward {
                let index = start.wrapping_add(index);
                (index, index)
            } else {
                (
                    start.wrapping_sub(1).wrapping_sub(index),
                    start.wrapping_sub(index),
                )
            };
            if chain.spans.get(span_index) != Some(&atom.span)
                || chain.nodes.get(node_index) != Some(node)
            {
                return None;
            }
        }
        Some(
            (0..=run.len())
                .map(|index| {
                    if cyclic {
                        cyclic_index(
                            if forward {
                                start.wrapping_add(index)
                            } else {
                                start.wrapping_add(count).wrapping_sub(index)
                            },
                            count_nonzero,
                        )
                    } else if forward {
                        start.wrapping_add(index)
                    } else {
                        start.wrapping_sub(index)
                    }
                })
                .collect(),
        )
    };
    if cyclic {
        for start in 0..count {
            if let Some(indices) = matches(start, true) {
                return Some(indices);
            }
            if let Some(indices) = matches(start, false) {
                return Some(indices);
            }
        }
    } else {
        for start in 0..count.wrapping_sub(run.len().wrapping_sub(1)) {
            if let Some(indices) = matches(start, true) {
                return Some(indices);
            }
        }
        for start in run.len()..=count {
            if let Some(indices) = matches(start, false) {
                return Some(indices);
            }
        }
    }
    None
}
