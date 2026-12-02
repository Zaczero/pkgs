//! Complete mixed known-incidence import of one source-checked render table.
//!
//! One positive affine proof frame includes every current port, including
//! isolated/proof points. Canonical node identities come from the source/event
//! partition, never coordinate equality. New contacts remain source feedback;
//! accepted incidence still owes cross-group hosts and interval correspondence.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use super::Position;
use super::construction::RenderPort;
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::admission::KnownIncidenceProblem;
use crate::geometry::embedding_completion::mapped::plane::normalized_sites;
use crate::geometry::embedding_completion::rounding::{KnownPlanarCells, PlanarInputCells as _};
use crate::geometry::space_conversion::regions::RefinementInterval;
use crate::work::Unmetered;

/// Current known identity and its coordinates in the upward admission frame.
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderVertex {
    pub(in crate::geometry::space_conversion::regions::coverage) identity: usize,
    pub(in crate::geometry::space_conversion::regions::coverage) point: Position,
}

/// One source chord carried through canonical mixed atom construction.
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderEdgeUse {
    pub(in crate::geometry::space_conversion::regions::coverage) group: usize,
    pub(in crate::geometry::space_conversion::regions::coverage) interval: RefinementInterval,
    /// This chord runs against the canonical INPUT edge. Compose with the native
    /// cell's input-use reversal when reading its actual forward span.
    pub(in crate::geometry::space_conversion::regions::coverage) reversed: bool,
}

/// Input correspondence retained even when the supplied incidence is rejected.
pub(in crate::geometry::space_conversion::regions::coverage) struct RenderDrawingInputs {
    /// One representative CURRENT port for each supplied canonical vertex.
    pub(in crate::geometry::space_conversion::regions::coverage) vertices: Vec<RenderPort>,
    /// All actual uses of each canonical nonzero mixed edge.
    pub(in crate::geometry::space_conversion::regions::coverage) edges: Vec<Vec<RenderEdgeUse>>,
    /// Zero atoms retain input vertex IDs/source uses without invented edges.
    /// Native node lookup uses the same cell source-node correspondence.
    pub(in crate::geometry::space_conversion::regions::coverage) zero: Vec<(u32, RenderEdgeUse)>,
}

impl RenderDrawingInputs {
    /// Original uses of one admitted canonical input edge, in source order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the drawing retains one use row per submitted input edge"
    )]
    pub(in crate::geometry::space_conversion::regions::coverage) fn edge_uses(
        &self,
        input: usize,
    ) -> &[RenderEdgeUse] {
        &self.edges[input]
    }

    /// Lend actual source intervals on a canonical mixed span in native-input
    /// then source-occurrence order. The flag directs the source use relative
    /// to the canonical mixed span, not to its stored original recipe.
    pub(in crate::geometry::space_conversion::regions::coverage) fn span_uses<'a>(
        &'a self,
        cells: &'a KnownPlanarCells,
        span: usize,
    ) -> impl Iterator<Item = (&'a RenderEdgeUse, bool)> + 'a {
        cells.input_uses(span).iter().flat_map(|native| {
            self.edge_uses(native.input)
                .iter()
                .map(move |use_| (use_, native.reversed ^ use_.reversed))
        })
    }
}

/// Known source incidence, never a new contact discovered by another noder.
#[expect(
    clippy::large_enum_variant,
    reason = "successful incidence moves the native cells directly without a separate allocation"
)]
pub(in crate::geometry::space_conversion::regions::coverage) enum RenderDrawingAttempt {
    Incidence {
        cells: KnownPlanarCells,
        inputs: RenderDrawingInputs,
    },
    Conflict {
        problem: KnownIncidenceProblem,
        inputs: RenderDrawingInputs,
    },
}

/// Import every port and chord together without literal absolute-coordinate hints.
#[expect(
    clippy::indexing_slicing,
    reason = "source chord ports belong to the same supplied group arrays"
)]
pub(in crate::geometry::space_conversion::regions::coverage) fn rebuild(
    groups: Vec<Vec<RenderVertex>>,
    chords: Vec<Vec<RefinementInterval>>,
) -> Result<RenderDrawingAttempt> {
    debug_assert_eq!(groups.len(), chords.len());
    let mut vertices = Vec::new();
    let mut coordinates = Vec::<Position>::new();
    let mut identities = BTreeMap::new();
    let mut ports = Vec::with_capacity(groups.len());
    for (group, supplied) in groups.into_iter().enumerate() {
        let mut local = Vec::with_capacity(supplied.len());
        for (port, vertex) in supplied.into_iter().enumerate() {
            let node = if let Some(&node) = identities.get(&vertex.identity) {
                debug_assert_eq!(
                    coordinates[node as usize], vertex.point,
                    "one nominated source/event identity has one coordinate"
                );
                node
            } else {
                let node =
                    u32::try_from(vertices.len()).map_err(|_| ResourceError::SizeOverflow)?;
                vertices.push(RenderPort { group, port });
                coordinates.push(vertex.point);
                identities.insert(vertex.identity, node);
                node
            };
            local.push(node);
        }
        ports.push(local);
    }
    let mut edges = Vec::new();
    let mut uses = Vec::<Vec<RenderEdgeUse>>::new();
    let mut edge_indices = BTreeMap::<[u32; 2], usize>::new();
    let mut zero = Vec::new();
    for (group, intervals) in chords.into_iter().enumerate() {
        for interval in intervals {
            let [first, last] = interval
                .samples
                .each_ref()
                .map(|sample| ports[group][sample.port]);
            let reversed = first > last;
            let use_ = RenderEdgeUse {
                group,
                interval,
                reversed,
            };
            if first == last {
                zero.push((first, use_));
                continue;
            }
            let pair = if reversed {
                [last, first]
            } else {
                [first, last]
            };
            if let Some(&edge) = edge_indices.get(&pair) {
                uses[edge].push(use_);
            } else {
                let edge = edges.len();
                edges.push(pair);
                uses.push(vec![use_]);
                edge_indices.insert(pair, edge);
            }
        }
    }
    let normalized = normalized_sites(coordinates, &mut Unmetered)?;
    let inputs = RenderDrawingInputs {
        vertices,
        edges: uses,
        zero,
    };
    Ok(
        match KnownPlanarCells::from_exact(&normalized, &edges, &mut Unmetered)? {
            ControlFlow::Continue(cells) => RenderDrawingAttempt::Incidence { cells, inputs },
            ControlFlow::Break(problem) => RenderDrawingAttempt::Conflict { problem, inputs },
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ExactRational;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space_conversion::regions::SpanSample;
    use crate::geometry::space_conversion::regions::source_location::SourceSampleParameter;

    fn vertex(identity: usize, point: [f64; 2]) -> RenderVertex {
        RenderVertex {
            identity,
            point: point.map(ExactRational::from_f64),
        }
    }

    fn interval(span: usize, ports: [usize; 2]) -> RefinementInterval {
        let [first, last] = ports;
        RefinementInterval {
            span,
            samples: [(first, 0.0), (last, 1.0)].map(|(port, parameter)| SpanSample {
                port,
                parameter: SourceSampleParameter::numerical(ExactRational::from_f64(parameter)),
            }),
        }
    }

    #[test]
    fn a_known_shared_atom_keeps_both_directions_and_all_zero_uses() {
        let graph = rebuild(
            vec![vec![vertex(0, [0.0, 0.0]), vertex(1, [2.0, 0.0])], vec![
                vertex(1, [2.0, 0.0]),
                vertex(0, [0.0, 0.0]),
            ]],
            vec![vec![interval(3, [0, 1]), interval(4, [0, 0])], vec![
                interval(7, [0, 1]),
            ]],
        )
        .unwrap();
        let RenderDrawingAttempt::Incidence { cells, inputs } = graph else {
            panic!("the source/event partition already establishes this shared edge");
        };
        assert_eq!(cells.node_count(), 2);
        assert_eq!(cells.span_count(), 1);
        assert_eq!(inputs.edges.len(), 1);
        let uses = &inputs.edges[0];
        assert_eq!(uses.len(), 2);
        assert_eq!(
            (uses[0].group, uses[0].interval.span, uses[0].reversed),
            (0, 3, false)
        );
        assert_eq!(
            (uses[1].group, uses[1].interval.span, uses[1].reversed),
            (1, 7, true)
        );
        assert_eq!(inputs.zero.len(), 1);
        assert_eq!(inputs.zero[0].1.interval.span, 4);
    }

    #[test]
    fn unregistered_crossings_and_coincident_identities_return_source_feedback() {
        let graph = rebuild(
            vec![vec![vertex(0, [-1.0, 0.0]), vertex(1, [1.0, 0.0])], vec![
                vertex(2, [0.0, -1.0]),
                vertex(3, [0.0, 1.0]),
            ]],
            vec![vec![interval(5, [0, 1])], vec![interval(8, [0, 1])]],
        )
        .unwrap();
        let RenderDrawingAttempt::Conflict { problem, inputs } = graph else {
            panic!("a new crossing must not be noded into accepted source incidence");
        };
        assert!(matches!(problem, KnownIncidenceProblem::Edges(_)));
        assert_eq!(inputs.edges.len(), 2);
        assert_eq!(inputs.vertices.len(), 4);

        let collision = rebuild(
            vec![vec![vertex(0, [1.0, 2.0]), vertex(1, [1.0, 2.0])]],
            vec![Vec::new()],
        )
        .unwrap();
        assert!(
            matches!(collision, RenderDrawingAttempt::Conflict {
                problem: KnownIncidenceProblem::Identity,
                ..
            }),
            "coordinate equality cannot establish an original source identity"
        );
    }

    #[test]
    fn one_exact_proof_frame_includes_overflowing_geometry_and_isolated_ports() {
        let base = ExactRational::from_f64(f64::MAX)
            .try_product(&ExactRational::from_f64(2.0))
            .unwrap();
        let last = base.try_add(&ExactRational::one()).unwrap();
        base.round().unwrap_err();
        let points = vec![
            RenderVertex {
                identity: 0,
                point: [base.clone(), ExactRational::zero()],
            },
            RenderVertex {
                identity: 1,
                point: [last.clone(), ExactRational::zero()],
            },
            RenderVertex {
                identity: 2,
                point: [base, ExactRational::one()],
            },
            RenderVertex {
                identity: 3,
                point: [last, ExactRational::from_f64(2.0)],
            },
        ];
        let graph = rebuild(vec![points], vec![vec![
            interval(0, [0, 1]),
            interval(1, [1, 2]),
            interval(2, [2, 0]),
        ]])
        .unwrap();
        let RenderDrawingAttempt::Incidence { cells, inputs } = graph else {
            panic!("absolute scalar overflow does not erase the positive exact triangle");
        };
        assert_eq!(
            cells.node_count(),
            4,
            "the isolated port shares the SAME proof frame"
        );
        assert_eq!(cells.face_count(), 2);
        assert_eq!(inputs.vertices[3], RenderPort { group: 0, port: 3 });
    }
}
