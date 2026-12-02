//! One all-port construction nomination for the current joint rendering image.
//!
//! Actual port identity couples every incident contact/station before constraints
//! are intersected. A successful point nomination still owes the complete source
//! signatures and mixed drawing rebuild; this module cannot publish grid paths.

use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::ops::Range;

use super::{Position, RenderRelationship};
use crate::collections::UnionFind;
use crate::error::Result;
use crate::geometry::space_conversion::cartesian::TilePosition;
use crate::geometry::space_conversion::regions::coverage::realization::{
    CommonPosition, common_position,
};
use crate::work::Unmetered;

/// Port identity in one current source group's image, never a target-XY key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderPort {
    pub(in crate::geometry::space_conversion::regions::coverage) group: usize,
    pub(in crate::geometry::space_conversion::regions::coverage) port: usize,
}

/// Known original incidence, with missing current correspondence kept explicit.
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderConstructionEvent {
    pub(in crate::geometry::space_conversion::regions::coverage) relationship: RenderRelationship,
    pub(in crate::geometry::space_conversion::regions::coverage) ports: Vec<RenderPort>,
    pub(in crate::geometry::space_conversion::regions::coverage) incomplete: bool,
}

/// Decision retained for a complete coupled component.
pub(in crate::geometry::space_conversion::regions::coverage) enum RenderPointDecision {
    /// Every actual incident-use coordinate is already the same point.
    Unchanged,
    /// Every issued cell/pin permits the SAME table, available through coordinates.
    Nominated,
    /// These supplied constraints have no common point, not original disjointness.
    Distinct,
    /// Missing qualification cannot be replaced by another successful component.
    NeedsConstruction,
}

struct Component {
    #[cfg(test)]
    members: Range<usize>,
    decision: RenderPointDecision,
}

/// Sparse point changes borrowed from the SAME complete image observation set.
///
/// References bind this nomination to the live held rendering attempt. Missing
/// relationships and negative component decisions remain alongside successful
/// changes. None of these decisions establishes complete drawing admission.
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderConstructionAssignment<
    'image,
> {
    original: Vec<&'image [TilePosition]>,
    /// Known global component identity for every current source port.
    identities: Vec<Vec<usize>>,
    changes: Vec<BTreeMap<usize, Position>>,
    #[cfg(test)]
    members: Vec<RenderPort>,
    components: Vec<Component>,
    pending: BTreeSet<RenderRelationship>,
}

impl<'image> RenderConstructionAssignment<'image> {
    /// Couple actual shared ports, then intersect every authentic use's constraint.
    #[expect(
        clippy::indexing_slicing,
        reason = "current port IDs come from the same borrowed image slices"
    )]
    pub(in crate::geometry::space_conversion::regions::coverage) fn nominate(
        original: Vec<&'image [TilePosition]>,
        physical: &[&[usize]],
        events: &[RenderConstructionEvent],
    ) -> Result<Self> {
        debug_assert_eq!(original.len(), physical.len());
        let mut offsets = Vec::with_capacity(original.len());
        let mut ports = Vec::with_capacity(original.iter().map(|points| points.len()).sum());
        for (group, points) in original.iter().enumerate() {
            offsets.push(ports.len());
            ports.extend((0..points.len()).map(|port| RenderPort { group, port }));
        }
        let mut linked = UnionFind::new(ports.len());
        for (group, nodes) in physical.iter().enumerate() {
            debug_assert_eq!(nodes.len(), original[group].len());
            let mut first = vec![None; original[group].len()];
            for (port, &node) in nodes.iter().enumerate() {
                let index = offsets[group].wrapping_add(port);
                if let Some(previous) = first[node] {
                    linked.union(previous, index);
                } else {
                    first[node] = Some(index);
                }
            }
        }
        let mut pending = BTreeSet::new();
        for event in events {
            if event.incomplete {
                pending.insert(event.relationship);
            }
            if let Some(first) = event.ports.first() {
                let first = offsets[first.group].wrapping_add(first.port);
                for port in event.ports.iter().skip(1) {
                    linked.union(first, offsets[port.group].wrapping_add(port.port));
                }
            }
        }
        let mut roots = (0..ports.len())
            .map(|port| Ok((linked.find_with_work(port, &mut Unmetered)?, port)))
            .collect::<Result<Vec<_>>>()?;
        let mut identities = original
            .iter()
            .map(|points| vec![0; points.len()])
            .collect::<Vec<_>>();
        for &(root, index) in &roots {
            let port = ports[index];
            identities[port.group][port.port] = root;
        }
        roots.sort_unstable();
        let changes = std::iter::repeat_with(BTreeMap::new)
            .take(original.len())
            .collect();
        let mut result = Self {
            original,
            identities,
            changes,
            #[cfg(test)]
            members: Vec::new(),
            components: Vec::new(),
            pending,
        };
        let mut constraints = Vec::new();
        for component in roots.chunk_by(|a, b| a.0 == b.0) {
            let mut distinct_source_nodes = false;
            let mut previous = None;
            for &(_, index) in component {
                let port = ports[index];
                let physical_node = physical[port.group][port.port];
                // Component ports retain the original group-major index order.
                if previous
                    .is_some_and(|(group, node)| group == port.group && node != physical_node)
                {
                    distinct_source_nodes = true;
                }
                previous = Some((port.group, physical_node));
            }
            let first = ports[component[0].1];
            let point = result.original[first.group][first.port].tile_coordinates();
            let unchanged = component.iter().all(|&(_, index)| {
                let port = ports[index];
                result.original[port.group][port.port].all_geometry_uses_at(point)
            });
            // Single unchanged ports need no retained component record. They
            // were still checked, including every extra independent observation.
            if unchanged && component.len() == 1 {
                continue;
            }
            let decision = if distinct_source_nodes {
                // An original address may have several surviving bank or
                // branch uses. Equal target coordinates cannot identify them.
                RenderPointDecision::NeedsConstruction
            } else if unchanged {
                RenderPointDecision::Unchanged
            } else {
                constraints.clear();
                for &(_, index) in component {
                    let port = ports[index];
                    constraints
                        .extend(result.original[port.group][port.port].construction_constraints());
                }
                match common_position(&constraints)? {
                    CommonPosition::Nomination(point) => {
                        for &(_, index) in component {
                            let port = ports[index];
                            if result.original[port.group][port.port].tile_coordinates() != &point {
                                result.changes[port.group].insert(port.port, point.clone());
                            }
                        }
                        RenderPointDecision::Nominated
                    },
                    CommonPosition::Distinct => RenderPointDecision::Distinct,
                    CommonPosition::Unavailable => RenderPointDecision::NeedsConstruction,
                }
            };
            #[cfg(test)]
            let start = result.members.len();
            #[cfg(test)]
            result
                .members
                .extend(component.iter().map(|&(_, index)| ports[index]));
            result.components.push(Component {
                #[cfg(test)]
                members: start..result.members.len(),
                decision,
            });
        }
        Ok(result)
    }

    /// Every point component has a candidate; whole drawing checks are still owed.
    pub(in crate::geometry::space_conversion::regions::coverage) fn has_unresolved(&self) -> bool {
        !self.pending.is_empty()
            || self.components.iter().any(|component| {
                matches!(
                    component.decision,
                    RenderPointDecision::Distinct | RenderPointDecision::NeedsConstruction
                )
            })
    }

    /// Whether this candidate moves any observed representative.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions::coverage) fn has_changes(&self) -> bool {
        self.changes.iter().any(|changes| !changes.is_empty())
    }

    /// Source/event identity partition, independent of coordinate equality.
    pub(in crate::geometry::space_conversion::regions::coverage) fn identities(
        &self,
    ) -> &[Vec<usize>] {
        &self.identities
    }

    /// Current coupled component decisions, including negative and missing facts.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions::coverage) fn components(
        &self,
    ) -> impl Iterator<Item = (&[RenderPort], &RenderPointDecision)> {
        self.components.iter().map(|component| {
            (
                self.members
                    .get(component.members.clone())
                    .expect("component members belong to this assignment"),
                &component.decision,
            )
        })
    }

    /// Original relationships whose current source correspondence remains partial.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions::coverage) fn pending_relationships(
        &self,
    ) -> impl Iterator<Item = RenderRelationship> + '_ {
        self.pending.iter().copied()
    }

    /// Sparse downward-tile changes, not an admitted coordinate table.
    pub(in crate::geometry::space_conversion::regions::coverage) fn changes(
        &self,
        group: usize,
    ) -> &BTreeMap<usize, Position> {
        self.changes
            .get(group)
            .expect("the current source group belongs to this assignment")
    }

    /// Nomination or unchanged observed coordinates in the SAME downward tile frame.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions::coverage) fn coordinates(
        &self,
        port: RenderPort,
    ) -> &Position {
        self.changes(port.group).get(&port.port).unwrap_or_else(|| {
            self.original
                .get(port.group)
                .expect("current group")
                .get(port.port)
                .expect("current port")
                .tile_coordinates()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::geometry::ExactRational;
    use crate::geometry::space_conversion::cartesian::{
        CartesianConstructionCell, CartesianEvaluation,
    };

    fn xy(point: [f64; 2]) -> Position {
        point.map(ExactRational::from_f64)
    }

    fn native(point: [f64; 2], vertices: [[f64; 2]; 4]) -> TilePosition {
        TilePosition::new(xy(point), CartesianEvaluation::Native {
            spacing: xy([0.0, 0.0]),
            narrowed_source: false,
            construction: Some(Arc::new(CartesianConstructionCell::from_admitted(
                vertices.map(xy),
            ))),
        })
    }

    fn event(index: usize, ports: &[(usize, usize)]) -> RenderConstructionEvent {
        RenderConstructionEvent {
            relationship: RenderRelationship::SharedInterval(index),
            ports: ports
                .iter()
                .map(|&(group, port)| RenderPort { group, port })
                .collect(),
            incomplete: false,
        }
    }

    fn nominate<'image>(
        original: Vec<&'image [TilePosition]>,
        events: &[RenderConstructionEvent],
    ) -> Result<RenderConstructionAssignment<'image>> {
        let physical = original
            .iter()
            .map(|points| (0..points.len()).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        RenderConstructionAssignment::nominate(
            original,
            &physical.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            events,
        )
    }

    #[test]
    fn a_shared_port_couples_pairwise_intersections_into_one_all_use_decision() {
        let sources = [
            vec![native([0.5, 1.5], [[0.0, 0.0], [1.0, 0.0], [1.0, 3.0], [
                0.0, 3.0,
            ]])],
            vec![native([1.5, 0.5], [[0.0, 0.0], [3.0, 0.0], [3.0, 1.0], [
                0.0, 1.0,
            ]])],
            vec![native([1.75, 1.75], [
                [0.25, 2.25],
                [2.25, 0.25],
                [3.25, 1.25],
                [1.25, 3.25],
            ])],
        ];
        for ports in [[(0, 0), (1, 0)], [(1, 0), (2, 0)], [(0, 0), (2, 0)]] {
            let pair = nominate(sources.iter().map(Vec::as_slice).collect(), &[event(
                0, &ports,
            )])
            .unwrap();
            assert!(
                !pair.has_unresolved(),
                "each supplied pair really has a common cell point"
            );
        }
        let all = nominate(sources.iter().map(Vec::as_slice).collect(), &[
            event(0, &[(0, 0), (1, 0)]),
            event(1, &[(1, 0), (2, 0)]),
        ])
        .unwrap();
        assert!(all.has_unresolved());
        assert!(
            !all.has_changes(),
            "a rejected complete component cannot publish partial pair nominations"
        );
        let (ports, decision) = all.components().next().unwrap();
        assert_eq!(ports.len(), 3);
        assert!(matches!(decision, RenderPointDecision::Distinct));
    }

    #[test]
    fn a_cell_and_exact_pin_nominate_one_table_without_mutating_observations() {
        let source = [native([0.0, 0.0], [
            [-1.0, -1.0],
            [2.0, -1.0],
            [2.0, 1.0],
            [-1.0, 1.0],
        ])];
        let pinned = [TilePosition::new(
            xy([1.0, 0.5]),
            CartesianEvaluation::Affine,
        )];
        let assignment = nominate(vec![&source, &pinned], &[event(0, &[(0, 0), (1, 0)])]).unwrap();
        assert!(!assignment.has_unresolved());
        assert!(assignment.has_changes());
        assert_eq!(
            assignment.coordinates(RenderPort { group: 0, port: 0 }),
            &xy([1.0, 0.5])
        );
        assert_eq!(source[0].tile_coordinates(), &xy([0.0, 0.0]));
        assert!(
            assignment.changes(1).is_empty(),
            "the exact-affine original stays pinned"
        );
        assert!(
            assignment
                .components()
                .any(|(_, decision)| { matches!(decision, RenderPointDecision::Nominated) })
        );
    }

    #[test]
    fn current_physical_ports_couple_even_without_a_cross_group_event() {
        let cell = [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0]];
        let source = [native([0.0, 0.0], cell), native([0.5, 0.0], cell)];
        let assignment =
            RenderConstructionAssignment::nominate(vec![&source], &[&[0, 0]], &[]).unwrap();
        assert!(!assignment.has_unresolved());
        assert!(assignment.has_changes());
        assert_eq!(assignment.identities()[0][0], assignment.identities()[0][1]);
        assert_eq!(
            assignment.coordinates(RenderPort { group: 0, port: 0 }),
            assignment.coordinates(RenderPort { group: 0, port: 1 }),
            "all ports of the same source physical node receive ONE coordinate"
        );
    }

    #[test]
    fn a_shared_address_cannot_merge_distinct_source_nodes() {
        let source = [
            TilePosition::new(xy([1.0, 1.0]), CartesianEvaluation::Affine),
            TilePosition::new(xy([1.0, 1.0]), CartesianEvaluation::Affine),
        ];
        let peer = [TilePosition::new(
            xy([1.0, 1.0]),
            CartesianEvaluation::Affine,
        )];
        let events = [event(0, &[(0, 0), (0, 1), (1, 0)])];
        let distinct =
            RenderConstructionAssignment::nominate(vec![&source, &peer], &[&[0, 1], &[0]], &events)
                .unwrap();
        assert!(
            distinct.has_unresolved(),
            "one address and equal XY must not identify distinct source nodes"
        );
        assert!(!distinct.has_changes());
        let aliases =
            RenderConstructionAssignment::nominate(vec![&source, &peer], &[&[0, 0], &[0]], &events)
                .unwrap();
        assert!(
            !aliases.has_unresolved(),
            "multiple ports of the same source node remain a valid common use"
        );
    }

    #[test]
    fn successful_components_do_not_discharge_missing_relationships_or_unlinked_uses() {
        let mut unresolved = TilePosition::new(xy([2.0, 0.0]), CartesianEvaluation::Affine);
        unresolved.include_geometry_use(TilePosition::new(
            xy([3.0, 0.0]),
            CartesianEvaluation::Affine,
        ));
        let left = [
            TilePosition::new(xy([1.0, 0.0]), CartesianEvaluation::Affine),
            unresolved,
        ];
        let right = [TilePosition::new(
            xy([1.0, 0.0]),
            CartesianEvaluation::Affine,
        )];
        let mut relation = event(0, &[(0, 0), (1, 0)]);
        relation.incomplete = true;
        let assignment = nominate(vec![&left, &right], &[relation]).unwrap();
        assert!(assignment.has_unresolved());
        assert_eq!(assignment.pending_relationships().collect::<Vec<_>>(), [
            RenderRelationship::SharedInterval(0),
        ]);
        assert!(
            assignment.components().any(|(ports, decision)| {
                ports == [RenderPort { group: 0, port: 1 }]
                    && matches!(decision, RenderPointDecision::Distinct)
            }),
            "a current port's independent extra use participates even outside shared events"
        );
        assert!(assignment.components().any(|(ports, decision)| {
            ports.len() == 2 && matches!(decision, RenderPointDecision::Unchanged)
        }));
    }
}
