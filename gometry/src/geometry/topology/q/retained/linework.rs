//! Unoriented linework selection on the native quotient drawing.
//!
//! Source-free guards disappear by face coarsening. The existing Chart cycle
//! policy chooses the exterior and shell nesting; native darts and exact ports
//! remain the sole incidence and curve authority throughout publication.

use super::{ExactGeographicTopology, Result, RetainedQDrawing};
use crate::geometry::GeometryErrorKind;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, LineworkPartition, SelectedLayout, forward_dart,
    linework_partition, selected_layout, selected_lines,
};
use crate::geometry::topology::linework::{
    DiagnosticKind, FaceBoundaryCycle, FaceCycleRole, face_nesting_selection,
    unbounded_face_from_cycle_roles,
};
use crate::geometry::topology::q::ring_roles::exact_q_ring_role_with_work;
use crate::geometry::topology::q::{GlobalFaceId, QDartId, SourceEdgeId};
use crate::work::Work;

pub(in crate::geometry::topology) struct QDiagnosticRecipient {
    pub(in crate::geometry::topology) kind: DiagnosticKind,
    pub(in crate::geometry::topology) row: usize,
    pub(in crate::geometry::topology) layout: SelectedLayout,
}

impl RetainedQDrawing {
    /// Source-bearing paired spans, excluding pure computational walls.
    pub(super) fn source_spans(&self) -> Vec<bool> {
        (0..self.span_count())
            .map(|span| {
                let chart = self.dart(forward_dart(span)).span.0 as usize;
                self.span_atoms(chart)
                    .iter()
                    .any(|&(atom, _)| self.original_uses(atom).next().is_some())
            })
            .collect()
    }

    /// Polygonize native face regions or dissolve them by shell nesting.
    pub(in crate::geometry::topology) fn linework_layout(
        &self,
        topology: &ExactGeographicTopology,
        build_area: bool,
        diagnostics: bool,
        work: &mut impl Work,
    ) -> Result<(SelectedLayout, Vec<QDiagnosticRecipient>)> {
        let source = self.source_spans();
        let LineworkPartition {
            faces: groups,
            dangles,
            cuts,
        } = linework_partition(self, &source);
        let mut cycles = Vec::new();
        let mut roles = Vec::new();
        #[expect(
            clippy::indexing_slicing,
            reason = "every cycle or dart uses a native face in the coarsening census"
        )]
        let group_of = |face: usize| groups[face];
        let all = selected_layout(self, &CellSelection {
            faces: groups.iter().copied().map(Some).collect(),
            spans: vec![false; self.span_count()],
            nodes: vec![false; self.node_count()],
        });
        if let ArealLayout::Boundaries(walks) = all.areal {
            for (component, walk) in walks {
                let ports = self.port_walk(&walk)?;
                let role = exact_q_ring_role_with_work(
                    topology.sources.frame,
                    ports.ports.iter().map(|&port| &self.cells.port(port).point),
                    work,
                )?;
                roles.push(match role {
                    Some((is_hole, named_pole)) => FaceCycleRole::Classified {
                        is_hole,
                        named_pole,
                    },
                    None => FaceCycleRole::Unbounded,
                });
                cycles.push(FaceBoundaryCycle {
                    face: GlobalFaceId(
                        u32::try_from(group_of(component)).expect("admitted Q face"),
                    ),
                    darts: walk.darts().iter().copied().map(QDartId).collect(),
                });
            }
        }
        let role_exterior =
            unbounded_face_from_cycle_roles(&cycles, &roles, self.face_count(), work)?
                .map(|face| face.0 as usize);
        let mut pole_exterior = None;
        let mut conflicting_caps = false;
        for role in &roles {
            if let FaceCycleRole::Classified {
                named_pole: Some(pole),
                ..
            } = role
            {
                let opposite = match pole {
                    super::ChartPole::North => super::ChartPole::South,
                    super::ChartPole::South => super::ChartPole::North,
                };
                match (
                    self.pole_face(*pole, group_of),
                    self.pole_face(opposite, group_of),
                ) {
                    (Some(cap), Some(candidate)) if cap != candidate => {
                        if pole_exterior.is_some_and(|old| old != candidate) {
                            conflicting_caps = true;
                        } else {
                            pole_exterior = Some(candidate);
                        }
                    },
                    _ => conflicting_caps = true,
                }
            }
        }
        if conflicting_caps {
            pole_exterior = None;
        }
        let exterior = match (pole_exterior, role_exterior) {
            (Some(a), Some(b)) if a != b => {
                return Err(GeometryErrorKind::message(
                    "native Q boundary roles disagree about the exterior face",
                ));
            },
            (Some(face), _) | (None, Some(face)) => face,
            (None, None) => group_of(0),
        };
        let selected = if build_area {
            face_nesting_selection(
                self.face_count(),
                &cycles,
                &roles,
                GlobalFaceId(u32::try_from(exterior).expect("admitted Q face")),
                |dart| {
                    Ok(GlobalFaceId(
                        u32::try_from(group_of(self.left_face(dart.0) as usize))
                            .expect("admitted Q face"),
                    ))
                },
                work,
            )?
        } else {
            (0..self.face_count())
                .map(|face| face != exterior)
                .collect()
        };
        let layout = selected_layout(self, &CellSelection {
            faces: groups
                .iter()
                .map(|&group| {
                    #[expect(clippy::indexing_slicing, reason = "coarsened representatives are admitted native face ordinals in the selection")]
                    let retained = selected[group];
                    retained.then_some(if build_area { 0 } else { group })
                })
                .collect(),
            spans: vec![false; self.span_count()],
            nodes: vec![false; self.node_count()],
        });
        let mut output = Vec::new();
        if diagnostics {
            let mut owners = Vec::new();
            let mut rows = Vec::new();
            for (span, ((&source, dangle), cut)) in source.iter().zip(dangles).zip(cuts).enumerate()
            {
                if !source {
                    continue;
                }
                let residual = if dangle {
                    DiagnosticKind::Dangle
                } else if cut {
                    DiagnosticKind::Cut
                } else {
                    continue;
                };
                owners.clear();
                rows.clear();
                for source in self.original_spans(span) {
                    owners.extend(
                        topology
                            .q
                            .span_at(source)
                            .owners
                            .iter()
                            .map(|owner| owner.source_edge),
                    );
                }
                owners.sort_unstable();
                owners.dedup();
                // Source-edge ordinals follow path order. Attribute a closed
                // retrace only to that path's row, not its independent coowners.
                let edge = |id| topology.sources.active_edge(id);
                for group in owners.chunk_by(|&a, &b| edge(a).path == edge(b).path) {
                    let edge = edge(*group.first().expect("source path groups are nonempty"));
                    let path = topology.sources.source_catalog.admitted_path(edge.path);
                    let [first, last] =
                        [path.edges.start, path.edges.end.wrapping_sub(1)].map(|index| {
                            SourceEdgeId(u32::try_from(index).expect("admitted Q source edge"))
                        });
                    let closed = self.cells.source_edge_bank(first, false).node
                        == self.cells.source_edge_bank(last, true).node;
                    let kind = if group.len() > 1 && closed {
                        DiagnosticKind::InvalidRing
                    } else {
                        residual
                    };
                    rows.push((edge.row.0 as usize, kind));
                }
                rows.sort_unstable();
                rows.dedup();
                for &(row, kind) in &rows {
                    output.push(QDiagnosticRecipient {
                        kind,
                        row,
                        layout: SelectedLayout {
                            areal: ArealLayout::Empty,
                            lines: selected_lines(self, &[span]),
                            points: Vec::new(),
                        },
                    });
                }
            }
        }
        Ok((layout, output))
    }

    fn pole_face(
        &self,
        pole: super::ChartPole,
        group_of: impl Fn(usize) -> usize,
    ) -> Option<usize> {
        let mut result = None;
        for node in self
            .cells
            .nodes
            .iter()
            .filter(|node| node.pole == Some(pole))
        {
            for dart in self.incident_darts(node.id.0) {
                let face = group_of(self.left_face(dart) as usize);
                if result.is_some_and(|old| old != face) {
                    return None;
                }
                result = Some(face);
            }
        }
        result
    }
}
