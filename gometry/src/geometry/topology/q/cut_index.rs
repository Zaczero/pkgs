//! Exact latitude intervals and per-component face runs along the chart cut.

use std::ops::Range;

use super::model::QNodeFans;
use super::{
    ChartPole, ChartSpan, CutIntervalId, ExactGeographicChartInventory, ExactRational,
    GeographicFrame, GeometryErrorKind, GlobalFaceId, HeapSize, Ordering, QComponentId, QCutEvent,
    QCutInterval, QDart, QFaceChart, QLocalFace, QLocalFaceId, QNodeId, QPortId, QSpanOwner,
    QuotientFaces, ResourceError, Result, RingTransition, SourceEdgeId, SourceEdgeKind,
    face_west_of_cut_at_pole, face_west_of_cut_with_work, rational_heap_bytes,
};
use crate::collections::try_partition_point;

/// Contiguous event and face rows for a component along the cut.
#[derive(Debug)]
struct ComponentRuns {
    event_range: Range<usize>,
    face_range: Range<usize>,
}

/// Index of exact cut events and the face runs of the rotation that issued them.
#[derive(Debug)]
pub(in crate::geometry::topology) struct QCutIndex {
    pub(super) events: Box<[QCutEvent]>,
    pub(super) intervals: Box<[QCutInterval]>,
    local_event_indices: Box<[usize]>,
    component_runs: Box<[ComponentRuns]>,
    run_faces: Box<[QLocalFaceId]>,
    root_ports: Box<[Option<QPortId>]>,
}

impl QCutIndex {
    /// Number of components in the issuing rotation, including isolated nodes.
    pub(super) const fn component_count(&self) -> usize {
        self.component_runs.len()
    }

    /// The off-pole root port of each component, in rotation component order.
    pub(super) const fn root_ports(&self) -> &[Option<QPortId>] {
        &self.root_ports
    }

    /// Faces of every component along the cut, in rotation component order.
    pub(super) fn component_face_runs(&self) -> impl Iterator<Item = &[QLocalFaceId]> {
        self.component_runs.iter().map(|runs| self.faces(runs))
    }

    /// Faces along the cut for one admitted component; empty for an isolated node.
    #[expect(
        clippy::indexing_slicing,
        reason = "the issuing rotation sizes the cut run directory"
    )]
    pub(super) fn component_faces(&self, component: QComponentId) -> &[QLocalFaceId] {
        self.faces(&self.component_runs[component.0 as usize])
    }

    /// Resolve a row through the same face bank that supplied its range.
    #[expect(
        clippy::indexing_slicing,
        reason = "the cut build records the start and end of each row as it appends faces"
    )]
    fn faces(&self, runs: &ComponentRuns) -> &[QLocalFaceId] {
        &self.run_faces[runs.face_range.clone()]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "Q node, component, event, and CSR ordinals are admitted from the exact graph columns"
    )]
    pub(in crate::geometry::topology::q) fn build(
        frame: GeographicFrame,
        chart: QFaceChart<'_>,
        node_components: &[QComponentId],
        component_count: usize,
        darts: &[QDart],
        fans: QNodeFans<'_>,
        dart_faces: &[QLocalFaceId],
        local_faces: &[QLocalFace],
        work: &mut impl crate::work::Work,
    ) -> Result<Self> {
        work.charge_product_into_error(component_count, 5)?;
        let mut events = Vec::new();
        let mut south_pole_face = None;
        let mut north_pole_face = None;
        for node in chart.nodes {
            work.charge_into_error(1)?;
            let Some(first_departure) = fans.row(node.id.0 as usize).first() else {
                continue;
            };
            if let Some(pole) = node.pole {
                let face = face_west_of_cut_at_pole(chart, darts, fans, dart_faces, node.id)?;
                let value = (node_components[node.id.0 as usize], face);
                let slot = match pole {
                    ChartPole::South => &mut south_pole_face,
                    ChartPole::North => &mut north_pole_face,
                };
                if slot.replace(value).is_some() {
                    return Err(GeometryErrorKind::Invalid(
                        "Q contains more than one quotient node at a pole".into(),
                    )
                    .into());
                }
                continue;
            }
            // Any departure names this nonpolar node's physical position.
            // Source lookup keys are not geometry: conditioning may introduce
            // proper working nodes without any original source-node identity.
            let departure = &darts[first_departure.0 as usize];
            let point = &chart.port(departure.from_port).point;
            if point.x.try_cmp_with_work(chart.cut, work)?.is_eq()
                || point.x.try_cmp_with_work(chart.cut_east, work)?.is_eq()
            {
                work.charge_into_error(1)?;
                events.push(QCutEvent {
                    y: point.y.try_clone_with_work(work)?,
                    node: node.id,
                    component: node_components[node.id.0 as usize],
                    south_face: face_west_of_cut_with_work(
                        chart, darts, fans, dart_faces, node.id, false, work,
                    )?,
                    north_face: face_west_of_cut_with_work(
                        chart, darts, fans, dart_faces, node.id, true, work,
                    )?,
                });
            }
        }
        super::try_sort_by_with_work(&mut events, work, |left, right, work| {
            left.y.try_cmp_with_work(&right.y, work)
        })?;
        for [left, right] in events.array_windows() {
            work.charge_into_error(1)?;
            if left.y.try_cmp_with_work(&right.y, work)?.is_eq() {
                return Err(GeometryErrorKind::Invalid(
                    "two exact Q cut events have the same quotient latitude".into(),
                )
                .into());
            }
        }

        work.charge_product_into_error(events.len(), 3)?;
        let mut local_event_indices = (0..events.len()).collect::<Vec<_>>();
        super::try_sort_by_with_work(&mut local_event_indices, work, |left, right, work| {
            let left = &events[*left];
            let right = &events[*right];
            let component = left.component.cmp(&right.component);
            Ok(if component.is_eq() {
                left.y.try_cmp_with_work(&right.y, work)?
            } else {
                component
            })
        })?;
        let mut component_event_counts = vec![0_usize; component_count];
        for &event in &local_event_indices {
            let component = events[event].component.0 as usize;
            component_event_counts[component] = component_event_counts[component]
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
        }
        let mut component_event_offsets = Vec::with_capacity(
            component_count
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?,
        );
        component_event_offsets.push(0_usize);
        for count in component_event_counts {
            component_event_offsets.push(
                component_event_offsets
                    .last()
                    .copied()
                    .expect("component offsets start at zero")
                    .checked_add(count)
                    .ok_or(ResourceError::SizeOverflow)?,
            );
        }

        let mut root_ports = vec![None; component_count];
        for port in chart.ports {
            work.charge_into_error(1)?;
            if chart.physical_node(port.node).pole.is_some()
                || fans.row(port.node.0 as usize).is_empty()
            {
                continue;
            }
            let component = node_components[port.node.0 as usize].0 as usize;
            if root_ports[component].is_none() {
                root_ports[component] = Some(port.id);
            }
        }
        work.charge_product_into_error(component_count, 1)?;
        let mut sole_faces = vec![(None, false); component_count];
        for (id, face) in local_faces.iter().enumerate() {
            work.charge_into_error(1)?;
            let (previous, multiple) = &mut sole_faces[face.component.0 as usize];
            let id = QLocalFaceId(u32::try_from(id).map_err(|_| ResourceError::SizeOverflow)?);
            *multiple |= previous.replace(id).is_some();
        }
        let west = (ExactRational::from_f64(-1.0), ExactRational::zero());
        let mut component_runs = Vec::with_capacity(component_count);
        let mut run_faces = Vec::with_capacity(
            events
                .len()
                .checked_add(component_count)
                .ok_or(ResourceError::SizeOverflow)?,
        );
        let component_rows = component_event_offsets
            .array_windows()
            .zip(sole_faces)
            .zip(&root_ports);
        for (component, ((&[start, end], sole_face), &root_port)) in component_rows.enumerate() {
            work.charge_into_error(1)?;
            let event_range = start..end;
            let local_events = &local_event_indices[event_range.clone()];
            let face_start = run_faces.len();
            if local_events.is_empty() {
                let component_id = QComponentId(
                    u32::try_from(component).map_err(|_| ResourceError::SizeOverflow)?,
                );
                let south = south_pole_face
                    .filter(|(owner, _)| *owner == component_id)
                    .map(|(_, face)| face);
                let north = north_pole_face
                    .filter(|(owner, _)| *owner == component_id)
                    .map(|(_, face)| face);
                if let (Some(south), Some(north)) = (south, north)
                    && south != north
                {
                    return Err(GeometryErrorKind::Invalid(
                        "a Q component changes its cut face without a cut event".into(),
                    )
                    .into());
                }
                let face = if let Some(face) = south.or(north) {
                    Some(face)
                } else if let (Some(face), false) = sole_face {
                    Some(face)
                } else if let Some(port) = root_port {
                    let node = chart.port(port).node;
                    Some(super::rotation::face_in_direction_with_work(
                        chart, darts, fans, dart_faces, node, &west, work,
                    )?)
                } else {
                    None
                };
                if let Some(face) = face {
                    run_faces.push(face);
                }
            } else {
                let first = &events[local_events[0]];
                let component_id = first.component;
                let south_pole = south_pole_face
                    .filter(|(owner, _)| *owner == component_id)
                    .map(|(_, face)| face);
                let mut current = south_pole.unwrap_or(first.south_face);
                if current != first.south_face {
                    let pole_node = chart
                        .nodes
                        .iter()
                        .find(|node| {
                            node.pole == Some(ChartPole::South)
                                && node_components.get(node.id.0 as usize) == Some(&component_id)
                        })
                        .map(|node| node.id);
                    return Err(GeometryErrorKind::Invalid(
                        format!(
                            "south-pole cut wedge {south_pole:?} at node {pole_node:?} disagrees with component {component_id:?} cut event {:?} at latitude {:?} below-face {:?}",
                            first.node, first.y, first.south_face,
                        )
                        .into(),
                    )
                    .into());
                }
                run_faces.push(current);
                for &event_id in local_events {
                    let event = &events[event_id];
                    if event.south_face != current {
                        return Err(GeometryErrorKind::Invalid(
                            "a Q cut run changed face without an event".into(),
                        )
                        .into());
                    }
                    current = event.north_face;
                    run_faces.push(current);
                }
                let north_pole = north_pole_face
                    .filter(|(owner, _)| *owner == component_id)
                    .map(|(_, face)| face);
                if north_pole.is_some_and(|face| face != current) {
                    return Err(GeometryErrorKind::Invalid(
                        "the last Q cut run disagrees with the north-pole wedge".into(),
                    )
                    .into());
                }
            }
            component_runs.push(ComponentRuns {
                event_range,
                face_range: face_start..run_faces.len(),
            });
        }

        let south_y = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::South));
        let north_y = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::North));
        let interval_count = events
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_product_into_error(interval_count, 1)?;
        let mut intervals = Vec::with_capacity(interval_count);
        // Join each event's upper side to the next event's lower side;
        // the native poles supply the two outer endpoints.
        let lows = std::iter::once(None).chain(events.iter().map(Some));
        let highs = events.iter().map(Some).chain(std::iter::once(None));
        for (index, (lower, upper)) in lows.zip(highs).enumerate() {
            work.charge_into_error(1)?;
            let low = lower
                .map_or(&south_y, |event| &event.y)
                .try_clone_with_work(work)?;
            let high = upper
                .map_or(&north_y, |event| &event.y)
                .try_clone_with_work(work)?;
            if !low.try_cmp_with_work(&high, work)?.is_lt() {
                return Err(GeometryErrorKind::Invalid(
                    "Q cut intervals are not strictly ordered".into(),
                )
                .into());
            }
            let (low_face, low_component) = lower
                .map_or(south_pole_face, |event| {
                    Some((event.component, event.north_face))
                })
                .map_or((None, None), |(component, face)| {
                    (Some(face), Some(component))
                });
            let (high_face, high_component) = upper
                .map_or(north_pole_face, |event| {
                    Some((event.component, event.south_face))
                })
                .map_or((None, None), |(component, face)| {
                    (Some(face), Some(component))
                });
            intervals.push(QCutInterval {
                id: CutIntervalId(u32::try_from(index).map_err(|_| ResourceError::SizeOverflow)?),
                low,
                high,
                low_face,
                low_component,
                high_face,
                high_component,
            });
        }
        Ok(Self {
            events: events.into_boxed_slice(),
            intervals: intervals.into_boxed_slice(),
            local_event_indices: local_event_indices.into_boxed_slice(),
            component_runs: component_runs.into_boxed_slice(),
            run_faces: run_faces.into_boxed_slice(),
            root_ports: root_ports.into_boxed_slice(),
        })
    }

    pub(in crate::geometry::topology::q) fn local_face_at(
        &self,
        component: QComponentId,
        latitude: &ExactRational,
        side: i8,
    ) -> Result<QLocalFaceId> {
        self.local_face_at_with_work(component, latitude, side, &mut crate::work::Unmetered)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "each local event row names events from the same cut"
    )]
    pub(in crate::geometry::topology::q) fn local_face_at_with_work(
        &self,
        component: QComponentId,
        latitude: &ExactRational,
        side: i8,
        work: &mut impl crate::work::Work,
    ) -> Result<QLocalFaceId> {
        work.charge_into_error(1)?;
        let runs = self
            .component_runs
            .get(component.0 as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("Q cut query references an unknown component".into())
            })?;
        if runs.face_range.is_empty() {
            return Err(GeometryErrorKind::Invalid(
                "an isolated Q component has no local cut face".into(),
            )
            .into());
        }
        let events = &self.local_event_indices[runs.event_range.clone()];
        let boundary = try_partition_point(events, |&event_id| {
            let order = self.events[event_id].y.try_cmp_with_work(latitude, work)?;
            Ok(order.is_lt() || (order.is_eq() && side > 0))
        })?;
        self.faces(runs).get(boundary).copied().ok_or_else(|| {
            GeometryErrorKind::Invalid("Q cut run has no face for the selected interval".into())
                .into()
        })
    }

    pub(in crate::geometry::topology::q) fn interval_at(
        &self,
        latitude: &ExactRational,
        side: i8,
    ) -> Result<&QCutInterval> {
        let low = try_partition_point(&self.events, |event| {
            let order = event.y.try_cmp(latitude)?;
            Ok(order.is_lt() || (order.is_eq() && side > 0))
        })?;
        self.intervals.get(low).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q cut query is outside the latitude domain".into()).into()
        })
    }

    pub(in crate::geometry::topology::q) fn pole_interval_id(
        &self,
        pole: ChartPole,
    ) -> Result<CutIntervalId> {
        let interval = match pole {
            ChartPole::South => self.intervals.first(),
            ChartPole::North => self.intervals.last(),
        }
        .ok_or_else(|| GeometryErrorKind::Invalid("Q has no pole cut interval".into()))?;
        Ok(interval.id)
    }

    pub(in crate::geometry::topology::q) fn host_face_on_cut(
        &self,
        component: QComponentId,
        reference: QComponentId,
        latitude: &ExactRational,
        side: i8,
    ) -> Result<QLocalFaceId> {
        let interval = self.interval_at(latitude, side)?;
        if interval
            .low_component
            .is_some_and(|owner| owner != component)
            && let Some(face) = interval.low_face
        {
            return Ok(face);
        }
        if interval
            .high_component
            .is_some_and(|owner| owner != component)
            && let Some(face) = interval.high_face
        {
            return Ok(face);
        }
        self.local_face_at(reference, latitude, side)
    }

    pub(in crate::geometry::topology::q) fn validate_global_intervals(
        &self,
        local_to_global: &[GlobalFaceId],
        reference: QComponentId,
    ) -> Result<Vec<GlobalFaceId>> {
        let mut global_faces = Vec::with_capacity(self.intervals.len());
        for (interval_index, interval) in self.intervals.iter().enumerate() {
            let mut global_face = None;
            for local in [interval.low_face, interval.high_face]
                .into_iter()
                .flatten()
            {
                let global = *local_to_global.get(local.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "Q cut wedge references an unknown local face".into(),
                    )
                })?;
                if let Some((previous, previous_local)) = global_face
                    && previous != global
                {
                    return Err(GeometryErrorKind::Invalid(
                        format!(
                            "paired Q cut interval {interval_index} [{:?}, {:?}] maps local faces {previous_local:?} and {local:?} to different global faces {previous:?} and {global:?}",
                            interval.low, interval.high
                        )
                        .into(),
                    )
                    .into());
                }
                global_face = Some((global, local));
            }
            let global_face = if let Some((global_face, _)) = global_face {
                global_face
            } else {
                let midpoint = interval.low.try_midpoint(&interval.high)?;
                let local = self.local_face_at(reference, &midpoint, 0)?;
                *local_to_global.get(local.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "Q cut interval references an unknown local face".into(),
                    )
                })?
            };
            global_faces.push(global_face);
        }
        Ok(global_faces)
    }
}

pub(in crate::geometry::topology::q) fn apply_cut_event_winding(
    topology: &QuotientFaces,
    node_id: QNodeId,
    winding: &mut [i64],
) -> Result<()> {
    let ports = topology
        .node_port_ids(node_id)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q cut event has an unknown node".into()))?;
    let mut east_port = None;
    for &port_id in ports {
        let port = topology
            .ports
            .get(port_id.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q cut event has an unknown port".into()))?;
        if port.cut && port.point.x.try_cmp(&topology.cut_east)?.is_eq() {
            east_port = Some(port.id);
            break;
        }
    }
    let east_port = east_port.ok_or_else(|| {
        GeometryErrorKind::Invalid("Q cut event has no east-side chart port".into())
    })?;
    let fan = topology
        .node_fans()
        .get_row(node_id.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q cut event has no fan start".into()))?;
    for &dart_id in fan {
        let dart = topology
            .darts
            .get(dart_id.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q cut fan has an unknown dart".into()))?;
        if dart.from_port != east_port {
            continue;
        }
        let span = topology
            .spans
            .get(dart.span.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q cut fan has an unknown span".into()))?;
        for_each_span_ring_transition(&span.owners, &mut |transition| {
            apply_ring_transition(winding, transition, 1)
        })?;
    }
    Ok(())
}

pub(in crate::geometry::topology::q) fn apply_ring_transition(
    winding: &mut [i64],
    transition: RingTransition,
    multiplier: i64,
) -> Result<()> {
    let value = winding
        .get_mut(transition.ring.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q transition has an unknown ring".into()))?;
    let delta = transition
        .delta
        .checked_mul(multiplier)
        .ok_or(ResourceError::SizeOverflow)?;
    *value = value
        .checked_add(delta)
        .ok_or(ResourceError::SizeOverflow)?;
    Ok(())
}

pub(in crate::geometry::topology::q) fn for_each_span_ring_transition(
    owners: &[QSpanOwner],
    visit: &mut impl FnMut(RingTransition) -> Result<()>,
) -> Result<()> {
    // The cut chart keeps source-edge order, and each ring's source edges are
    // contiguous in the inventory.
    let mut current: Option<RingTransition> = None;
    for owner in owners {
        let Some(transition) = owner.ring_transition else {
            continue;
        };
        if let Some(previous) = current {
            match transition.ring.cmp(&previous.ring) {
                Ordering::Less => {
                    return Err(GeometryErrorKind::Invalid(
                        "Q span source owners are not ordered by ring".into(),
                    )
                    .into());
                },
                Ordering::Equal => {
                    current = Some(RingTransition {
                        delta: previous
                            .delta
                            .checked_add(transition.delta)
                            .ok_or(ResourceError::SizeOverflow)?,
                        ..previous
                    });
                    continue;
                },
                Ordering::Greater => {
                    if previous.delta != 0 {
                        visit(previous)?;
                    }
                },
            }
        }
        current = Some(transition);
    }
    if let Some(transition) = current
        && transition.delta != 0
    {
        visit(transition)?;
    }
    Ok(())
}

pub(in crate::geometry::topology::q) fn span_has_ring_transition(span: &ChartSpan) -> Result<bool> {
    let mut found = false;
    for_each_span_ring_transition(&span.owners, &mut |_| {
        found = true;
        Ok(())
    })?;
    Ok(found)
}

pub(in crate::geometry::topology::q) fn source_ring_transition(
    sources: &ExactGeographicChartInventory,
    source_edge: SourceEdgeId,
    reversed: bool,
) -> Result<Option<RingTransition>> {
    let edge = sources
        .edges
        .get(source_edge.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown source edge".into()))?;
    let SourceEdgeKind::Ring { ring, .. } = edge.kind else {
        return Ok(None);
    };
    let source_ring = sources
        .rings
        .get(ring.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown source ring".into()))?;
    // Native side selection is calibrated from the interpreted trace. Raw
    // collinearity can disappear when longitude branches are selected; only
    // coordinate-plane rings can use the stored-coordinate winding shortcut.
    if source_ring.interior.is_none() && !source_ring.has_areal_winding() {
        return Ok(None);
    }
    Ok(Some(RingTransition {
        ring,
        delta: if reversed == sources.grid_boundary_reversed(source_edge) {
            -1
        } else {
            1
        },
    }))
}

impl HeapSize for QCutIndex {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the already-owned cut-index buffers as an estimate"
    )]
    fn heap_bytes(&self) -> usize {
        self.events.len() * std::mem::size_of::<QCutEvent>()
            + self
                .events
                .iter()
                .map(|event| rational_heap_bytes(&event.y))
                .sum::<usize>()
            + self.intervals.len() * std::mem::size_of::<QCutInterval>()
            + self
                .intervals
                .iter()
                .map(|interval| {
                    rational_heap_bytes(&interval.low) + rational_heap_bytes(&interval.high)
                })
                .sum::<usize>()
            + self.local_event_indices.len() * std::mem::size_of::<usize>()
            + self.component_runs.len() * std::mem::size_of::<ComponentRuns>()
            + self.run_faces.len() * std::mem::size_of::<QLocalFaceId>()
            + self.root_ports.len() * std::mem::size_of::<Option<QPortId>>()
    }
}
