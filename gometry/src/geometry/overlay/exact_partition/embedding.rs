//! Native planar coordinate access and conservative Chebyshev proximity.
//!
//! Constructive output binds one encoded drawing before selection. Source-node
//! representatives index its published coordinates. Nearest-only emission
//! certificates remain test references for the separate source-incidence rule.

use std::borrow::Cow;
#[cfg(test)]
use std::{cmp::Ordering, mem, ops::ControlFlow};

#[cfg(test)]
use super::rays::EmittedPoints;
use super::{ExactPartition, NodeId};
#[cfg(test)]
use crate::collections::try_hash_map_with_capacity;
#[cfg(test)]
use crate::error::ResourceError;
use crate::geographic::GeographicFrame;
#[cfg(test)]
use crate::geometry::Result;
#[cfg(test)]
use crate::geometry::arrangement::{IndexedTopology, compare_departures};
#[cfg(test)]
use crate::geometry::embedding_search::proximity::proximity_limit;
#[cfg(test)]
use crate::geometry::graph::visit_component_faces;
#[cfg(test)]
use crate::geometry::graph::{prefix_contact_offsets, shoot_left};
#[cfg(test)]
use crate::geometry::overlay::exact_partition::emission::emitted_pair_preserves_incidence;
#[cfg(test)]
use crate::geometry::{
    Bounds, ExpansionBudget, GeometryErrorKind, PointKey, for_each_candidate_pair, single_chain,
};
use crate::geometry::{Contact, Segment, XY, segment_contact_exact};

/// The coordinate domain of a partition's output embedding.
#[derive(Clone, Copy, Debug)]
pub(in crate::geometry) enum EmbeddingDomain {
    Plane,
    Geographic(GeographicFrame),
}

#[expect(
    clippy::float_cmp,
    reason = "exact axis equality distinguishes zero offsets and degenerate intervals"
)]
fn axis_parameter_interval(point: f64, start: f64, end: f64, limit: f64) -> Option<(f64, f64)> {
    // Keep arithmetic uncertainty outward; overflow or an indeterminate quotient
    // retains the whole segment rather than excluding a possible close point.
    let difference = point - start;
    let direction = end - start;
    if !difference.is_finite() || !direction.is_finite() {
        return Some((0.0, 1.0));
    }
    let (difference_low, difference_high) = if point == start {
        (0.0, 0.0)
    } else {
        (difference.next_down(), difference.next_up())
    };
    if start == end {
        return (difference_low <= limit && difference_high >= -limit).then_some((0.0, 1.0));
    }
    let (mut direction_low, mut direction_high) = (direction.next_down(), direction.next_up());
    let minimum_subnormal = f64::from_bits(1);
    if end > start {
        direction_low = direction_low.max(minimum_subnormal);
    } else {
        direction_high = direction_high.min(-minimum_subnormal);
    }
    let numerator_low = (difference_low - limit).next_down();
    let numerator_high = (difference_high + limit).next_up();
    let mut parameter_low = f64::INFINITY;
    let mut parameter_high = f64::NEG_INFINITY;
    for numerator in [numerator_low, numerator_high] {
        for denominator in [direction_low, direction_high] {
            let parameter = numerator / denominator;
            if parameter.is_nan() {
                return Some((0.0, 1.0));
            }
            parameter_low = parameter_low.min(parameter.next_down());
            parameter_high = parameter_high.max(parameter.next_up());
        }
    }
    let parameter_low = parameter_low.max(0.0);
    let parameter_high = parameter_high.min(1.0);
    (parameter_low <= parameter_high).then_some((parameter_low, parameter_high))
}

fn point_within_chebyshev_segment(point: XY, segment: Segment, limit: f64) -> bool {
    if !limit.is_finite()
        || !point.x.is_finite()
        || !point.y.is_finite()
        || !segment.start.x.is_finite()
        || !segment.start.y.is_finite()
        || !segment.end.x.is_finite()
        || !segment.end.y.is_finite()
    {
        return true;
    }
    let Some((x_low, x_high)) =
        axis_parameter_interval(point.x, segment.start.x, segment.end.x, limit)
    else {
        return false;
    };
    let Some((y_low, y_high)) =
        axis_parameter_interval(point.y, segment.start.y, segment.end.y, limit)
    else {
        return false;
    };
    x_low.max(y_low) <= x_high.min(y_high)
}

/// The minimum L-infinity distance between disjoint segments is attained by
/// an endpoint-to-segment pair; exact contact handles the zero-distance case.
pub(in crate::geometry) fn segments_within_chebyshev(
    left: Segment,
    right: Segment,
    limit: f64,
) -> bool {
    if !matches!(segment_contact_exact(left, right), Contact::Disjoint) {
        return true;
    }
    if limit == 0.0 {
        return false;
    }
    point_within_chebyshev_segment(left.start, right, limit)
        || point_within_chebyshev_segment(left.end, right, limit)
        || point_within_chebyshev_segment(right.start, left, limit)
        || point_within_chebyshev_segment(right.end, left, limit)
}

/// The coordinates used to check an emission. Nearest borrows the immutable
/// arena table; retained routes use its nearest site images.
#[derive(Debug)]
pub(super) struct Embedding<'p> {
    table: Cow<'p, [XY]>,
    pub(super) retained: Option<Box<super::retained::RetainedDrawing>>,
}

impl<'p> Embedding<'p> {
    /// Bind the source-node image table to its one encoded working drawing.
    pub(super) fn from_retained(
        partition: &'p ExactPartition<'_>,
        drawing: super::retained::RetainedDrawing,
    ) -> Self {
        Self {
            table: Cow::Borrowed(&partition.points.rounded),
            retained: Some(Box::new(drawing)),
        }
    }

    #[cfg(test)]
    pub(super) fn nearest(partition: &'p ExactPartition<'_>) -> Self {
        Self {
            table: Cow::Borrowed(&partition.points.rounded),
            retained: None,
        }
    }

    #[cfg(test)]
    pub(super) const fn from_owned(table: Vec<XY>) -> Self {
        Self {
            table: Cow::Owned(table),
            retained: None,
        }
    }

    /// Borrow once at serialization boundaries instead of redispatching `Cow`
    /// for each emitted node.
    pub(super) fn coordinates(&self) -> &[XY] {
        self.table.as_ref()
    }

    #[cfg(test)]
    pub(super) fn xy(&self, node: NodeId) -> XY {
        Self::xy_at(self.coordinates(), node)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the node ID and coordinate slice are paired from the same certified embedding"
    )]
    pub(super) const fn xy_at(coordinates: &[XY], node: NodeId) -> XY {
        coordinates[node.0 as usize]
    }

    /// Resolve endpoints belonging to this embedding into their segment.
    pub(super) const fn segment_at(coordinates: &[XY], [start, end]: [NodeId; 2]) -> Segment {
        Segment {
            start: Self::xy_at(coordinates, start),
            end: Self::xy_at(coordinates, end),
        }
    }

    /// Materialize one selection in this drawing's actual working incidence.
    #[cfg(test)]
    pub(super) fn node_parts(
        &self,
        partition: &ExactPartition<'_>,
        plan: &super::emission::BoundaryPlan,
        topology: &IndexedTopology,
        edges: &[u32],
        emission: &Emission,
    ) -> Result<super::emission::NodeParts> {
        if let Some(retained) = &self.retained {
            retained
                .output(partition, plan, topology, edges, emission)?
                .parts()
        } else {
            plan.build_node_parts(partition, topology, emission)
        }
    }
}

/// One output's chords and points. Areal boundary chords form the initial
/// `areal_chords` prefix; face-bearing emissions retain fan spans and host
/// labels for every chord and point.
pub(super) struct Emission {
    pub(super) items: Vec<[NodeId; 2]>,
    #[cfg(test)]
    pub(super) chords: usize,
    #[cfg(test)]
    pub(super) areal_chords: usize,
    #[cfg(test)]
    pub(super) fan_spans: Vec<[u32; 2]>,
    #[cfg(test)]
    pub(super) faces: Option<Vec<[u32; 2]>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg(test)]
pub(super) enum Witness {
    Collision(NodeId, NodeId),
    Contact {
        left_emission: usize,
        left: usize,
        right_emission: usize,
        right: usize,
    },
    Fan(NodeId),
    Face {
        emission: usize,
        root: NodeId,
        hit: Option<usize>,
    },
}

#[cfg(test)]
impl Witness {
    fn into_error(self) -> crate::error::Error {
        match self {
            Self::Collision(first, second) => GeometryErrorKind::ExactNodeCollision {
                first: first.0,
                second: second.0,
            }
            .into(),
            Self::Contact { left, right, .. } => GeometryErrorKind::ExactUnexpectedContact {
                first: left,
                second: right,
            }
            .into(),
            Self::Fan(node) => GeometryErrorKind::ExactCyclicOrder { node: node.0 }.into(),
            Self::Face { root, .. } => GeometryErrorKind::ExactGlobalFace { node: root.0 }.into(),
        }
    }
}

#[cfg(test)]
pub(super) trait Sink {
    fn report(&mut self, witness: Witness) -> ControlFlow<()>;
}

#[derive(Default)]
#[cfg(test)]
pub(super) struct FirstFailure {
    witness: Option<Witness>,
}

#[cfg(test)]
impl FirstFailure {
    const fn witness(&self) -> Witness {
        self.witness
            .expect("a broken certificate reports its witness")
    }

    #[cfg(test)]
    fn into_error(self) -> crate::error::Error {
        self.witness().into_error()
    }
}

#[cfg(test)]
impl Sink for FirstFailure {
    fn report(&mut self, witness: Witness) -> ControlFlow<()> {
        debug_assert!(self.witness.is_none());
        self.witness = Some(witness);
        ControlFlow::Break(())
    }
}

#[cfg(test)]
fn unique_emission_items(emissions: &[&Emission]) -> Result<Vec<(usize, usize)>> {
    let capacity = emissions.iter().try_fold(0_usize, |count, emission| {
        count
            .checked_add(emission.items.len())
            .ok_or(ResourceError::SizeOverflow)
    })?;
    let mut items = Vec::with_capacity(capacity);
    let mut seen = (emissions.len() > 1)
        .then(|| try_hash_map_with_capacity::<[u32; 2], ()>(capacity))
        .transpose()?;
    for (emission_index, emission) in emissions.iter().enumerate() {
        for (item_index, &[start, end]) in emission.items.iter().enumerate() {
            if let Some(seen) = &mut seen {
                let key = [start.0.min(end.0), start.0.max(end.0)];
                if seen.insert(key, ()).is_some() {
                    continue;
                }
            }
            items.push((emission_index, item_index));
        }
    }
    Ok(items)
}

#[cfg(test)]
struct Injectivity {
    owners: crate::collections::HashMap<PointKey, NodeId>,
}

#[cfg(test)]
impl Injectivity {
    fn new(capacity: usize) -> Result<Self> {
        Ok(Self {
            owners: try_hash_map_with_capacity(capacity)?,
        })
    }

    fn witness(&mut self, node: NodeId, coordinate: XY) -> Option<Witness> {
        self.owners
            .insert(PointKey::new(coordinate), node)
            .filter(|&first| first != node)
            .map(|first| Witness::Collision(first, node))
    }
}

/// Certify one shared coordinate table against every emission.
#[cfg(test)]
pub(super) fn certify<S: Sink>(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    emissions: &[&Emission],
    segments: &[&[Segment]],
    sink: &mut S,
) -> Result<ControlFlow<()>> {
    debug_assert_eq!(emissions.len(), segments.len());
    let mut prior_witness = false;

    let mut seen = Vec::with_capacity(partition.node_count());
    seen.resize(partition.node_count(), false);
    let mut injectivity = Injectivity::new(
        emissions
            .iter()
            .map(|emission| emission.items.len())
            .fold(0, usize::wrapping_add),
    )?;
    for emission in emissions {
        for &[start, end] in &emission.items {
            for node in [start, end] {
                if mem::replace(&mut seen[node.0 as usize], true) {
                    continue;
                }
                if let Some(witness) = injectivity.witness(node, embedding.xy(node)) {
                    let flow = sink.report(witness);
                    if flow.is_break() {
                        return Ok(flow);
                    }
                    prior_witness = true;
                }
            }
        }
    }

    let contact_items = unique_emission_items(emissions)?;
    let contact_segments = if let [emission_segments] = segments {
        Cow::Borrowed(&emission_segments[..contact_items.len()])
    } else {
        let mut contact_segments = Vec::with_capacity(contact_items.len());
        for &(emission_index, item_index) in &contact_items {
            contact_segments.push(segments[emission_index][item_index]);
        }
        Cow::Owned(contact_segments)
    };
    if for_each_candidate_pair(&contact_segments, single_chain, |left, right| {
        let (left_emission, left_item) = contact_items[left];
        let (right_emission, right_item) = contact_items[right];
        let left_nodes = emissions[left_emission].items[left_item];
        let right_nodes = emissions[right_emission].items[right_item];
        let left_segment = contact_segments[left];
        let right_segment = contact_segments[right];
        let endpoints = |[start, end]: [NodeId; 2], segment: Segment| {
            [(start, segment.start), (end, segment.end)]
        };
        if emitted_pair_preserves_incidence(
            endpoints(left_nodes, left_segment),
            endpoints(right_nodes, right_segment),
        ) {
            ControlFlow::Continue(())
        } else {
            let flow = sink.report(Witness::Contact {
                left_emission,
                left: left_item,
                right_emission,
                right: right_item,
            });
            if flow.is_continue() {
                prior_witness = true;
            }
            flow
        }
    })?
    .is_break()
    {
        return Ok(ControlFlow::Break(()));
    }

    for (emission_index, emission) in emissions.iter().enumerate() {
        debug_assert_eq!(emission.faces.is_some(), emission.areal_chords > 0);
        if emission.faces.is_none() {
            continue;
        }
        debug_assert!(emission.areal_chords <= emission.chords);
        debug_assert_eq!(emission.chords, emission.fan_spans.len());
        debug_assert!(emission.chords <= segments[emission_index].len());
        let flow = visit_fans(
            partition,
            embedding,
            &emission.items[..emission.chords],
            &emission.fan_spans,
            &segments[emission_index][..emission.chords],
            emission.areal_chords,
            &mut prior_witness,
            sink,
        );
        if flow.is_break() {
            return Ok(flow);
        }
    }

    if prior_witness {
        return Ok(ControlFlow::Continue(()));
    }

    for (emission_index, emission) in emissions.iter().enumerate() {
        let Some(faces) = &emission.faces else {
            continue;
        };
        debug_assert_eq!(emission.items.len(), faces.len());
        debug_assert_eq!(emission.items.len(), segments[emission_index].len());
        let flow = visit_faces(
            partition,
            embedding,
            &emission.items,
            faces,
            emission_index,
            sink,
        )?;
        if flow.is_break() {
            return Ok(flow);
        }
    }
    Ok(ControlFlow::Continue(()))
}

#[cfg(test)]
pub(super) fn rounding_moves(partition: &ExactPartition<'_>, items: &[[NodeId; 2]]) -> bool {
    let moved = items
        .iter()
        .flatten()
        .any(|&node| !partition.is_stored(node));
    #[cfg(test)]
    if !moved {
        super::metrics::update(|metrics| {
            metrics.unmoved_emissions = metrics.unmoved_emissions.wrapping_add(1);
        });
    }
    moved
}

#[cfg(test)]
impl ExactPartition<'_> {
    /// Keep a passing nearest drawing; otherwise route shared original atoms
    /// on the same encoded sites before publishing any output.
    pub(super) fn embed<'p>(
        &'p self,
        emissions: &[&Emission],
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Embedding<'p>> {
        let mut embedding = Embedding::nearest(self);
        let mut needs_certificate = false;
        for emission in emissions {
            needs_certificate |= rounding_moves(self, &emission.items);
        }
        if needs_certificate {
            let coordinates = embedding.coordinates();
            let segments: Vec<Vec<_>> = emissions
                .iter()
                .map(|emission| {
                    emission
                        .items
                        .iter()
                        .map(|&item| Embedding::segment_at(coordinates, item))
                        .collect()
                })
                .collect();
            let segment_views: Vec<_> = segments.iter().map(Vec::as_slice).collect();
            let mut first_failure = FirstFailure::default();
            if certify(
                self,
                &embedding,
                emissions,
                &segment_views,
                &mut first_failure,
            )?
            .is_break()
            {
                drop(segment_views);
                drop(segments);
                embedding.retained = Some(Box::new(super::retained::RetainedDrawing::build(
                    self, operation, budget,
                )?));
            }
        }
        Ok(embedding)
    }

    #[cfg_attr(
        not(test),
        expect(
            clippy::indexing_slicing,
            reason = "each selected span ID comes from this ExactPartition's span domain"
        )
    )]
    pub(super) fn span_emission(&self, spans: impl IntoIterator<Item = u32>) -> Emission {
        let mut items = Vec::new();
        for span_id in spans {
            let span = self.spans[span_id as usize];
            items.push([span.start, span.end]);
        }
        #[cfg(test)]
        let chords = items.len();
        Emission {
            items,
            #[cfg(test)]
            chords,
            #[cfg(test)]
            areal_chords: 0,
            #[cfg(test)]
            fan_spans: Vec::new(),
            #[cfg(test)]
            faces: None,
        }
    }
}

#[cfg(test)]
pub(super) fn check_node_injectivity(nodes: &[NodeId], coordinates: &[XY]) -> Result<()> {
    debug_assert_eq!(nodes.len(), coordinates.len());
    let mut injectivity = Injectivity::new(nodes.len())?;
    for (&node, &coordinate) in nodes.iter().zip(coordinates) {
        if let Some(witness) = injectivity.witness(node, coordinate) {
            return Err(witness.into_error());
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn check_emitted_fans(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    items: &[[NodeId; 2]],
    fan_spans: &[[u32; 2]],
    segments: &[Segment],
    areal_chords: usize,
) -> Result<()> {
    let mut sink = FirstFailure::default();
    let mut had_witness = false;
    if visit_fans(
        partition,
        embedding,
        items,
        fan_spans,
        segments,
        areal_chords,
        &mut had_witness,
        &mut sink,
    )
    .is_break()
    {
        return Err(sink.into_error());
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
#[cfg(test)]
struct FanDeparture {
    span: u32,
    item: usize,
    at_start: bool,
}

#[cfg(test)]
fn for_each_fan_row(
    partition: &ExactPartition<'_>,
    items: &[[NodeId; 2]],
    fan_spans: &[[u32; 2]],
    areal_chords: usize,
    node_count: usize,
    mut visit: impl FnMut(NodeId, &[FanDeparture]) -> ControlFlow<()>,
) -> ControlFlow<()> {
    debug_assert_eq!(items.len(), fan_spans.len());
    debug_assert!(areal_chords <= items.len());
    let mut areal_nodes = vec![false; node_count];
    let areal_items = items
        .get(..areal_chords)
        .expect("areal chord prefix is within its emission");
    for item in areal_items {
        let [start, end] = *item;
        *areal_nodes
            .get_mut(start.0 as usize)
            .expect("emitted node belongs to the partition") = true;
        *areal_nodes
            .get_mut(end.0 as usize)
            .expect("emitted node belongs to the partition") = true;
    }
    let mut starts = vec![0_usize; node_count.wrapping_add(1)];
    for item in items {
        let [start, end] = *item;
        let start = start.0 as usize;
        let end = end.0 as usize;
        let start_count = starts
            .get_mut(start.wrapping_add(1))
            .expect("emitted node offset belongs to the fan-row table");
        *start_count = start_count.wrapping_add(1);
        let end_count = starts
            .get_mut(end.wrapping_add(1))
            .expect("emitted node offset belongs to the fan-row table");
        *end_count = end_count.wrapping_add(1);
    }
    if !starts
        .iter()
        .skip(1)
        .zip(&areal_nodes)
        .any(|(&degree, &areal)| areal && degree > 2)
    {
        return ControlFlow::Continue(());
    }
    let mut total = 0_usize;
    for offset in starts.iter_mut().skip(1) {
        total = total.wrapping_add(*offset);
        *offset = total;
    }
    let mut cursor = starts
        .get(..node_count)
        .expect("fan offsets contain one entry per node and a terminal")
        .to_vec();
    let mut departures = Vec::new();
    departures.resize(total, FanDeparture::default());
    for (item, (endpoints, spans)) in items.iter().zip(fan_spans).enumerate() {
        let [start, end] = *endpoints;
        let [start_span, end_span] = *spans;
        let start_cursor = cursor
            .get_mut(start.0 as usize)
            .expect("emitted node belongs to the fan cursor table");
        let start_position = *start_cursor;
        *departures
            .get_mut(start_position)
            .expect("fan cursor belongs to the counted departure table") = FanDeparture {
            span: start_span,
            item,
            at_start: true,
        };
        *start_cursor = start_position.wrapping_add(1);
        let end_cursor = cursor
            .get_mut(end.0 as usize)
            .expect("emitted node belongs to the fan cursor table");
        let end_position = *end_cursor;
        *departures
            .get_mut(end_position)
            .expect("fan cursor belongs to the counted departure table") = FanDeparture {
            span: end_span,
            item,
            at_start: false,
        };
        *end_cursor = end_position.wrapping_add(1);
    }
    for (node, (offsets, &areal)) in starts.array_windows::<2>().zip(&areal_nodes).enumerate() {
        let [row_start, row_end] = *offsets;
        if !areal || row_end.wrapping_sub(row_start) <= 2 {
            continue;
        }
        let origin = NodeId(node as u32);
        let row = departures
            .get_mut(row_start..row_end)
            .expect("fan offsets partition the counted departure table");
        row.sort_unstable_by(|left, right| {
            partition.compare_departures(origin, left.span as usize, right.span as usize)
        });
        if visit(origin, row).is_break() {
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

#[cfg(test)]
fn fan_ok(
    origin: NodeId,
    items: &[[NodeId; 2]],
    row: &[FanDeparture],
    mut xy: impl FnMut(NodeId) -> XY,
) -> bool {
    let origin_xy = xy(origin);
    let mut first: Option<(NodeId, XY)> = None;
    let mut previous: Option<(NodeId, XY)> = None;
    let mut descents = 0_usize;
    for &departure in row {
        let [start, end] = *items
            .get(departure.item)
            .expect("fan departure belongs to its emission");
        let target = if departure.at_start { end } else { start };
        let point = xy(target);
        first.get_or_insert((target, point));
        if let Some((last_target, last_point)) = previous {
            descents = descents.wrapping_add(usize::from(
                compare_departures(origin_xy, last_point, last_target.0, point, target.0)
                    == Ordering::Greater,
            ));
        }
        previous = Some((target, point));
    }
    let Some((first_target, first_point)) = first else {
        return false;
    };
    let Some((last_target, last_point)) = previous else {
        return false;
    };
    descents = descents.wrapping_add(usize::from(
        compare_departures(
            origin_xy,
            last_point,
            last_target.0,
            first_point,
            first_target.0,
        ) == Ordering::Greater,
    ));
    descents == 1
}

#[cfg(test)]
fn visit_fans<S: Sink>(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    items: &[[NodeId; 2]],
    fan_spans: &[[u32; 2]],
    segments: &[Segment],
    areal_chords: usize,
    had_witness: &mut bool,
    sink: &mut S,
) -> ControlFlow<()> {
    debug_assert_eq!(items.len(), fan_spans.len());
    debug_assert_eq!(items.len(), segments.len());
    debug_assert!(areal_chords <= items.len());
    for_each_fan_row(
        partition,
        items,
        fan_spans,
        areal_chords,
        partition.node_count(),
        |origin, row| {
            if fan_ok(origin, items, row, |node| embedding.xy(node)) {
                ControlFlow::Continue(())
            } else {
                *had_witness = true;
                sink.report(Witness::Fan(origin))
            }
        },
    )
}

#[cfg(test)]
fn visit_faces<S: Sink>(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    items: &[[NodeId; 2]],
    sides: &[[u32; 2]],
    emission: usize,
    sink: &mut S,
) -> Result<ControlFlow<()>> {
    debug_assert_eq!(sides.len(), items.len());
    visit_component_faces(
        &EmittedPoints(embedding.coordinates()),
        partition.node_count(),
        items.len(),
        |index| {
            items
                .get(index)
                .copied()
                .expect("face item ordinal belongs to its emission")
                .map(|node| node.0)
        },
        |index| {
            *sides
                .get(index)
                .expect("face labels align with their emission items")
        },
        |root, hit| {
            sink.report(Witness::Face {
                emission,
                root: NodeId(root),
                hit,
            })
        },
    )
}

#[cfg(test)]
pub(super) fn check_global_faces(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    items: &[[NodeId; 2]],
    sides: &[[u32; 2]],
) -> Result<()> {
    let mut sink = FirstFailure::default();
    let flow = visit_faces(partition, embedding, items, sides, 0, &mut sink)?;
    let segments: Vec<_> = items
        .iter()
        .map(|&item| Embedding::segment_at(embedding.coordinates(), item))
        .collect();
    let mut reference = FirstFailure::default();
    let reference_flow = visit_faces_legacy(
        partition,
        embedding,
        items,
        sides,
        &segments,
        0,
        &mut reference,
    )?;
    if flow.is_break() != reference_flow.is_break() || sink.witness != reference.witness {
        return Err(GeometryErrorKind::Invalid(
            "shared component-face visitor differs from the legacy planar reference".into(),
        )
        .into());
    }
    if flow.is_break() {
        return Err(sink.into_error());
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::float_cmp,
    reason = "emitted node IDs index the certified coordinate table; face labels and item ordinals are built from those same items"
)]
fn visit_faces_legacy<S: Sink>(
    partition: &ExactPartition<'_>,
    embedding: &Embedding<'_>,
    items: &[[NodeId; 2]],
    sides: &[[u32; 2]],
    segments: &[Segment],
    emission: usize,
    sink: &mut S,
) -> Result<ControlFlow<()>> {
    debug_assert_eq!(sides.len(), items.len());
    debug_assert_eq!(segments.len(), items.len());
    let node_count = partition.node_count();
    let coordinates = embedding.coordinates();
    let incidence_rows = node_count.wrapping_add(1);
    let mut incident_starts = vec![0_usize; incidence_rows];
    let mut parents = Vec::with_capacity(node_count);
    parents.extend(0..node_count as u32);
    for (&[start, end], _) in items.iter().zip(segments) {
        let start_node = start.0 as usize;
        let start_offset = start_node.wrapping_add(1);
        incident_starts[start_offset] = incident_starts[start_offset].wrapping_add(1);
        if end != start {
            let end_node = end.0 as usize;
            let end_offset = end_node.wrapping_add(1);
            incident_starts[end_offset] = incident_starts[end_offset].wrapping_add(1);
        }
        let mut left = start.0;
        let mut right = end.0;
        while parents[left as usize] != left {
            parents[left as usize] = parents[parents[left as usize] as usize];
            left = parents[left as usize];
        }
        while parents[right as usize] != right {
            parents[right as usize] = parents[parents[right as usize] as usize];
            right = parents[right as usize];
        }
        parents[left.max(right) as usize] = left.min(right);
    }
    prefix_contact_offsets(&mut incident_starts);
    let incident_count = incident_starts[node_count];
    let mut incident = vec![0_usize; incident_count];
    {
        let mut cursor = Vec::with_capacity(node_count);
        cursor.extend(incident_starts.iter().take(node_count).copied());
        for (index, &[start, end]) in items.iter().enumerate() {
            for node in [start, end]
                .into_iter()
                .take(if end == start { 1 } else { 2 })
            {
                let node = node.0 as usize;
                let position = cursor[node];
                incident[position] = index;
                cursor[node] = position.wrapping_add(1);
            }
        }
    }
    let mut roots: Vec<Option<(usize, XY)>> = Vec::with_capacity(node_count);
    roots.resize(node_count, None);
    for node in 0..node_count {
        if incident_starts[node] == incident_starts[node.wrapping_add(1)] {
            continue;
        }
        let mut root = node as u32;
        while parents[root as usize] != root {
            root = parents[root as usize];
        }
        let point = coordinates[node];
        let entry = &mut roots[root as usize];
        if entry.is_none_or(|(_, prior): (usize, XY)| {
            point.x < prior.x || (point.x == prior.x && point.y < prior.y)
        }) {
            *entry = Some((node, point));
        }
    }
    drop(parents);
    let mut queries = Vec::new();
    let mut exteriors = Vec::new();
    for &(node, point) in roots.iter().flatten() {
        let mut exterior = None;
        let mut chosen = None;
        let mut has_upper = false;
        let range = incident_starts[node]..incident_starts[node.wrapping_add(1)];
        for &index in &incident[range] {
            let [start, end] = items[index];
            let (target, target_point, face) = if start.0 as usize == node {
                (end.0, segments[index].end, sides[index][0])
            } else {
                (start.0, segments[index].start, sides[index][1])
            };
            if target as usize == node {
                exterior = Some(face);
                continue;
            }
            let upper = target_point.y >= point.y;
            if chosen.is_none()
                || (upper && !has_upper)
                || (upper == has_upper && {
                    let (prior_target, prior_point) =
                        chosen.expect("a selected departure exists before comparing the next one");
                    compare_departures(point, prior_point, prior_target, target_point, target)
                        == Ordering::Less
                })
            {
                chosen = Some((target, target_point));
                exterior = Some(face);
                has_upper = upper;
            }
        }
        queries.push(node as u32);
        exteriors.push(exterior.expect("a component root has an incident emitted edge"));
    }
    drop(roots);
    drop(incident);
    drop(incident_starts);
    let hits = shoot_left(
        &EmittedPoints(coordinates),
        items.len(),
        |index| [items[index][0].0, items[index][1].0],
        &queries,
    )?;
    for ((&node, &exterior), hit) in queries.iter().zip(&exteriors).zip(hits) {
        let host = hit.map_or(0, |chord| {
            let segment = segments[chord];
            if segment.start.y < segment.end.y {
                sides[chord][1]
            } else {
                sides[chord][0]
            }
        });
        if host != exterior {
            let flow = sink.report(Witness::Face {
                emission,
                root: NodeId(node),
                hit,
            });
            if flow.is_break() {
                return Ok(flow);
            }
        }
    }
    Ok(ControlFlow::Continue(()))
}

#[cfg(test)]
mod proximity_tests {
    use super::*;
    use crate::geometry::tessellation::exact::ExactRational;

    fn segment(start: XY, end: XY) -> Segment {
        Segment { start, end }
    }

    fn exact_axis_interval(
        point: f64,
        start: f64,
        end: f64,
        limit: f64,
    ) -> Result<Option<(ExactRational, ExactRational)>> {
        let point = ExactRational::from_f64(point);
        let start = ExactRational::from_f64(start);
        let end = ExactRational::from_f64(end);
        let negative_limit = ExactRational::from_f64(-limit);
        let limit = ExactRational::from_f64(limit);
        let difference = point.try_subtract(&start)?;
        let direction = end.try_subtract(&start)?;
        if direction.is_zero() {
            let upper = limit;
            return Ok((difference.try_cmp(&negative_limit)? != Ordering::Less
                && difference.try_cmp(&upper)? != Ordering::Greater)
                .then_some((ExactRational::zero(), ExactRational::one())));
        }
        let mut lower = difference.try_subtract(&limit)?.try_quotient(&direction)?;
        let mut upper = difference.try_add(&limit)?.try_quotient(&direction)?;
        if lower.try_cmp(&upper)? == Ordering::Greater {
            mem::swap(&mut lower, &mut upper);
        }
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        if upper.try_cmp(&zero)? == Ordering::Less || lower.try_cmp(&one)? == Ordering::Greater {
            return Ok(None);
        }
        if lower.try_cmp(&zero)? == Ordering::Less {
            lower = zero;
        }
        if upper.try_cmp(&one)? == Ordering::Greater {
            upper = one;
        }
        Ok(Some((lower, upper)))
    }

    fn exact_point_within_segment(point: XY, segment: Segment, limit: f64) -> Result<bool> {
        let Some((x_low, x_high)) =
            exact_axis_interval(point.x, segment.start.x, segment.end.x, limit)?
        else {
            return Ok(false);
        };
        let Some((y_low, y_high)) =
            exact_axis_interval(point.y, segment.start.y, segment.end.y, limit)?
        else {
            return Ok(false);
        };
        let low = if x_low.try_cmp(&y_low)? == Ordering::Less {
            y_low
        } else {
            x_low
        };
        let high = if x_high.try_cmp(&y_high)? == Ordering::Greater {
            y_high
        } else {
            x_high
        };
        Ok(low.try_cmp(&high)? != Ordering::Greater)
    }

    fn exact_segments_within(left: Segment, right: Segment, limit: f64) -> Result<bool> {
        if !matches!(segment_contact_exact(left, right), Contact::Disjoint) {
            return Ok(true);
        }
        Ok(exact_point_within_segment(left.start, right, limit)?
            || exact_point_within_segment(left.end, right, limit)?
            || exact_point_within_segment(right.start, left, limit)?
            || exact_point_within_segment(right.end, left, limit)?)
    }

    #[test]
    fn chebyshev_axis_interval_keeps_zero_and_degenerate_boundaries() {
        let degenerate_zero = axis_parameter_interval(-0.0, 0.0, 0.0, 0.0)
            .expect("zero offset lies on a degenerate axis");
        assert_eq!(degenerate_zero.0.to_bits(), 0.0_f64.to_bits());
        assert_eq!(degenerate_zero.1.to_bits(), 1.0_f64.to_bits());
        assert_eq!(axis_parameter_interval(2.0, 0.0, 0.0, 1.0), None);

        let midpoint = axis_parameter_interval(1.0, 0.0, 2.0, 0.0)
            .expect("the point lies in the nondegenerate axis interval");
        assert!(midpoint.0 <= 0.5);
        assert!(midpoint.1 >= 0.5);
    }

    #[test]
    fn chebyshev_proximity_checks_the_segment_distance_and_exact_contact() {
        let horizontal = segment(XY::new(0.0, 0.0), XY::new(4.0, 0.0));
        assert!(segments_within_chebyshev(
            horizontal,
            segment(XY::new(0.0, 1.0), XY::new(4.0, 1.0)),
            1.0
        ));
        assert!(!segments_within_chebyshev(
            horizontal,
            segment(XY::new(0.0, 1.25), XY::new(4.0, 1.25)),
            1.0
        ));
        assert!(segments_within_chebyshev(
            segment(XY::new(0.0, 0.0), XY::new(2.0, 2.0)),
            segment(XY::new(0.0, 2.0), XY::new(2.0, 0.0)),
            0.0
        ));
    }

    #[test]
    fn chebyshev_proximity_does_not_confuse_overlapping_boxes_with_near_segments() {
        let diagonal = segment(XY::new(0.0, 0.0), XY::new(2.0, 2.0));
        let separated = segment(XY::new(0.0, 2.0), XY::new(1.0, 1.5));
        assert!(
            Bounds::from_xy_iter([diagonal.start, diagonal.end])
                .intersects(Bounds::from_xy_iter([separated.start, separated.end]))
        );
        assert!(!segments_within_chebyshev(diagonal, separated, 0.24));
        assert!(segments_within_chebyshev(diagonal, separated, 0.25));
    }

    #[test]
    fn chebyshev_proximity_includes_isolated_points_and_uses_relative_slack() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let point = segment(XY::new(1.0, 0.0), XY::new(1.0, 0.0));
        let line = segment(XY::new(0.0, 0.0), XY::new(2.0, 0.0));
        assert!(segments_within_chebyshev(point, line, 0.0));

        let limit = proximity_limit(1.0, 0.0);
        assert!(segments_within_chebyshev(
            segment(
                XY::new(0.0, 1.0 + exact_power_of_two(-41)),
                XY::new(2.0, 1.0 + exact_power_of_two(-41))
            ),
            segment(XY::new(0.0, 0.0), XY::new(2.0, 0.0)),
            limit
        ));
        assert!(!segments_within_chebyshev(
            segment(
                XY::new(0.0, 1.0 + exact_power_of_two(-38)),
                XY::new(2.0, 1.0 + exact_power_of_two(-38))
            ),
            segment(XY::new(0.0, 0.0), XY::new(2.0, 0.0)),
            limit
        ));
    }

    #[test]
    fn chebyshev_distance_intervals_never_reject_an_exactly_near_pair() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let minimum = f64::from_bits(1);
        for (point, left, right, limit) in [
            (
                XY::new(1.0, 1.0),
                segment(XY::new(0.0, 0.0), XY::new(2.0, 2.0)),
                segment(XY::new(0.0, 2.0), XY::new(2.0, 0.0)),
                0.0,
            ),
            (
                XY::new(0.5, minimum),
                segment(XY::new(0.0, 0.0), XY::new(1.0, 0.0)),
                segment(XY::new(0.0, minimum), XY::new(1.0, minimum)),
                minimum,
            ),
            (
                XY::new(1.0_f64.next_up(), 1.0),
                segment(XY::new(1.0, 0.0), XY::new(1.0, 2.0)),
                segment(
                    XY::new(1.0_f64.next_up(), 0.0),
                    XY::new(1.0_f64.next_up(), 2.0),
                ),
                exact_power_of_two(-52),
            ),
            (
                XY::new(f64::MAX, 0.0),
                segment(XY::new(-f64::MAX, 0.0), XY::new(f64::MAX, 0.0)),
                segment(XY::new(f64::MAX, -1.0), XY::new(f64::MAX, 1.0)),
                0.0,
            ),
            (
                XY::new(-0.0, 0.0),
                segment(XY::new(-minimum, -minimum), XY::new(minimum, minimum)),
                segment(XY::new(-minimum, minimum), XY::new(minimum, -minimum)),
                0.0,
            ),
            (
                XY::new(0.5, 0.125),
                segment(XY::new(0.0, 0.0), XY::new(1.0, 0.0)),
                segment(XY::new(0.0, 0.125), XY::new(1.0, 0.125)),
                0.125,
            ),
        ] {
            if exact_point_within_segment(point, left, limit).unwrap() {
                assert!(point_within_chebyshev_segment(point, left, limit));
            }
            if exact_segments_within(left, right, limit).unwrap() {
                assert!(segments_within_chebyshev(left, right, limit));
            }
        }
    }
}
