//! Canonical planar drawing and publication from original-atom contributors.
//!
//! The complete working graph encodes shared atoms before support or selection.
//! Model-owned winding and linework policies select its cells; publication
//! preserves those native coordinates and original attribution intervals.

#[cfg(test)]
use super::embedding::Emission;
use super::emission::{NodeParts, OverlayPolygonPartWithSources, OverlaySourceEdgeUse};
use super::{ExactPartition, ExactRational, NodeId, parameter_along};
#[cfg(test)]
use super::{IndexedTopology, emission::BoundaryPlan};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::embedding_completion::rounding::RoundedRegions;
use crate::geometry::embedding_completion::rounding::{RoundedCells, RoundedGraph, RoundedUse};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, RayAxis, SelectedLayout, selected_areal_layout,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::projection::segment_projection;
use crate::geometry::segments::stored_orientation_sign;
use crate::geometry::topology::TraceParameter;
use crate::geometry::{ExpansionBudget, GeometryErrorKind, Polygon, Ring, Segment};
use crate::work::Unmetered;

mod coverage;
mod linework;
mod selected;
mod support;

pub(in crate::geometry) use selected::{FrozenPlanarComplex, SelectedPlanarComplex};

pub(super) struct RetainedDrawing {
    pub(super) cells: RoundedCells,
}

impl std::fmt::Debug for RetainedDrawing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetainedDrawing")
            .field("sites", &self.cells.graph.sites.len())
            .field("atoms", &self.cells.graph.atoms.len())
            .finish()
    }
}

/// One selected output's transported regions, reusable across polygonized faces.
#[cfg(test)]
pub(super) struct RetainedOutput<'a> {
    drawing: &'a RetainedDrawing,
    source: SourceSelection,
    regions: RoundedRegions<'a>,
}

#[cfg(test)]
struct SourceSelection {
    sides: Vec<Option<[u32; 2]>>,
    lines: Vec<bool>,
    points: Vec<bool>,
    filled: Vec<u32>,
}

#[cfg(test)]
impl SourceSelection {
    fn from_plan(
        partition: &ExactPartition<'_>,
        plan: &BoundaryPlan,
        topology: &IndexedTopology,
        edges: &[u32],
        emission: &Emission,
    ) -> Result<Self> {
        let mut result = Self {
            sides: vec![None; partition.spans.len()],
            lines: vec![false; partition.spans.len()],
            points: vec![false; partition.node_count()],
            filled: Vec::new(),
        };
        for (index, chord) in plan.walks.iter().flatten().chain(&plan.lines).enumerate() {
            let areal = index < emission.areal_chords;
            if areal {
                result.filled.push(chord.sides[0]);
            }
            for &dart in &plan.source_darts[chord.sources.clone()] {
                let span = edges[dart as usize] as usize;
                if areal {
                    let mut sides = chord.sides;
                    if topology.owners[dart as usize] != partition.spans[span].start.0 {
                        sides.reverse();
                    }
                    if result.sides[span]
                        .replace(sides)
                        .is_some_and(|old| old != sides)
                    {
                        return Err(GeometryErrorKind::message(
                            "retained planar source sides disagree",
                        ));
                    }
                } else {
                    result.lines[span] = true;
                }
            }
        }
        for &(node, _) in &plan.points {
            result.points[node.0 as usize] = true;
        }
        result.filled.sort_unstable();
        result.filled.dedup();
        Ok(result)
    }
}

impl RetainedDrawing {
    /// Actual image of a finite stored endpoint in the complete source drawing.
    pub(super) fn original_site(&self, point: crate::geometry::XY) -> Result<u32> {
        self.cells
            .graph
            .sites
            .binary_search_by(|site| {
                site.x
                    .partial_cmp(&point.x)
                    .expect("admitted finite X")
                    .then(site.y.partial_cmp(&point.y).expect("admitted finite Y"))
            })
            .map(|site| u32::try_from(site).expect("admitted encoded site"))
            .map_err(|_| {
                GeometryErrorKind::message(
                    "complete source endpoint is missing from its encoded drawing",
                )
            })
    }

    /// Visit actual original contributors to one encoded directed edge.
    ///
    /// Each original edge is sampled once over all its incident retained
    /// intervals. Literal endpoints require actual input images; projected
    /// clamps remain generated locations.
    pub(super) fn edge_samples<'a>(
        &'a self,
        partition: &'a ExactPartition<'_>,
        start: NodeId,
        end: NodeId,
        segments: &'a [Segment],
        sources: &'a mut Vec<u32>,
    ) -> Result<impl ExactSizeIterator<Item = Result<(u32, [TraceParameter; 2])>> + 'a> {
        sources.clear();
        for atom in self.edge_sources(start, end)? {
            sources.extend(
                partition
                    .owners(atom.input)
                    .iter()
                    .map(|&(source, _)| source),
            );
        }
        sources.sort_unstable();
        sources.dedup();
        Ok(sources.iter().map(move |&source| {
            #[expect(
                clippy::indexing_slicing,
                reason = "the partition contributor IDs index the supplied original segment roster"
            )]
            let segment = segments[source as usize];
            let parameter = |node| -> Result<TraceParameter> {
                let known = self.endpoint_images(partition, node, segment)?;
                if known[0] {
                    Ok(TraceParameter::Retained(ExactRational::zero()))
                } else if known[1] {
                    Ok(TraceParameter::Retained(ExactRational::one()))
                } else {
                    Ok(TraceParameter::Projected(self.source_parameter(
                        partition,
                        node,
                        segment,
                        self.source_spans_at(node).filter(|&span| {
                            partition
                                .owners(span)
                                .iter()
                                .any(|&(owner, _)| owner == source)
                        }),
                    )?))
                }
            };
            Ok((source, [parameter(start)?, parameter(end)?]))
        }))
    }

    /// Source receipts and finite rings from the actual selected working atoms.
    ///
    /// Receipts describe the encoded geometry. Original-event coordinates are
    /// neither substituted for its vertices nor used to reconstruct its edges.
    pub(super) fn polygon_parts_with_sources(
        &self,
        partition: &ExactPartition<'_>,
        parts: NodeParts,
        segments: &[Segment],
    ) -> Result<Vec<OverlayPolygonPartWithSources>> {
        let mut output = Vec::with_capacity(parts.polygons.len());
        let graph = &self.cells.graph;
        let xy = |node: NodeId| graph.site_xy(graph.node_image(node.0));
        let mut sources = Vec::new();
        for polygon in parts.polygons {
            let mut rings = Vec::with_capacity(polygon.len());
            for nodes in polygon {
                let mut edges = Vec::with_capacity(nodes.len().wrapping_sub(1));
                for &[start, end] in nodes.array_windows::<2>() {
                    let samples =
                        self.edge_samples(partition, start, end, segments, &mut sources)?;
                    let mut uses = Vec::with_capacity(samples.len());
                    for sample in samples {
                        let (source, [start_parameter, end_parameter]) = sample?;
                        uses.push(OverlaySourceEdgeUse {
                            source_id: source,
                            start_parameter,
                            end_parameter,
                        });
                    }
                    edges.push(uses);
                }
                let points = nodes
                    .into_iter()
                    .map(xy)
                    .map(crate::geometry::XY::point)
                    .collect::<Vec<_>>();
                let ring =
                    Ring::try_from_closed(crate::geometry::CoordSeq::try_from_points(&points)?)?;
                rings.push((ring, edges));
            }
            let mut rings = rings.into_iter();
            let (shell, shell_sources) = rings.next().expect("a polygon has a shell");
            let mut holes = rings.collect::<Vec<_>>();
            holes.sort_unstable_by(|(left, ..), (right, ..)| {
                crate::geometry::compare_point_slices(left.coords(), right.coords())
            });
            let mut hole_rings = Vec::with_capacity(holes.len());
            let mut edge_sources = Vec::with_capacity(holes.len().wrapping_add(1));
            edge_sources.push(shell_sources);
            for (ring, sources) in holes {
                hole_rings.push(ring);
                edge_sources.push(sources);
            }
            output.push(OverlayPolygonPartWithSources {
                polygon: Polygon::new(shell, hole_rings),
                edge_sources,
            });
        }
        Ok(output)
    }

    /// Source parameter of one exact event still carried at this encoded site.
    ///
    /// Only endpoints of this contributor's actual atoms are evidence. A routed
    /// pass-through has none; two distinct endpoints encoded here are ambiguous.
    pub(super) fn source_event_parameter(
        &self,
        partition: &ExactPartition<'_>,
        node: NodeId,
        segment: Segment,
        spans: impl Iterator<Item = usize>,
    ) -> Result<Option<ExactRational>> {
        let graph = &self.cells.graph;
        let site = graph.node_image(node.0);
        let mut event = None;
        for span in spans {
            let atom = partition.span_at(span);
            for end in [atom.start, atom.end] {
                if graph.node_image(end.0) == site {
                    if event.is_some_and(|previous| previous != end) {
                        return Ok(None);
                    }
                    event = Some(end);
                }
            }
        }
        event
            .map(|event| {
                let [numerator, denominator] =
                    parameter_along(segment, partition.exact(event)?.as_ref())?;
                ExactRational::new(numerator, denominator)
            })
            .transpose()
    }

    /// Exact projection onto the union of this original edge's incident intervals.
    ///
    /// All output edges meeting at this site receive the same original-edge
    /// sample. A zero or one result is still a projection, not an endpoint-image
    /// binding; callers obtain those separately from `endpoint_images`.
    pub(super) fn source_parameter(
        &self,
        partition: &ExactPartition<'_>,
        node: NodeId,
        segment: crate::geometry::Segment,
        spans: impl Iterator<Item = usize>,
    ) -> Result<ExactRational> {
        let graph = &self.cells.graph;
        let xy = graph.site_xy(graph.node_image(node.0));
        let projection = segment_projection(xy, segment)?.exact_fraction()?;
        let mut best: Option<(ExactRational, ExactRational)> = None;
        for span in spans {
            let atom = partition.span_at(span);
            let a = partition.exact(atom.start)?;
            let b = partition.exact(atom.end)?;
            let [an, ad] = parameter_along(segment, &a)?;
            let [bn, bd] = parameter_along(segment, &b)?;
            let mut low = ExactRational::new(an, ad)?;
            let mut high = ExactRational::new(bn, bd)?;
            if low.try_cmp(&high)?.is_gt() {
                std::mem::swap(&mut low, &mut high);
            }
            let candidate = if projection.try_cmp(&low)?.is_lt() {
                low
            } else if projection.try_cmp(&high)?.is_gt() {
                high
            } else {
                projection.clone()
            };
            let distance = if candidate.try_cmp(&projection)?.is_lt() {
                projection.try_subtract(&candidate)?
            } else {
                candidate.try_subtract(&projection)?
            };
            let replace = match &best {
                None => true,
                Some((old, old_distance)) => {
                    let order = distance.try_cmp(old_distance)?;
                    order.is_lt() || (order.is_eq() && candidate.try_cmp(old)?.is_lt())
                },
            };
            if replace {
                best = Some((candidate, distance));
            }
        }
        Ok(best
            .expect("an incident source has a contributing interval")
            .0)
    }

    /// Original atoms contributing to this actual directed published edge.
    ///
    /// Endpoint IDs are aliases in this drawing's image table. Geometry comes
    /// from the canonical encoded atom, never a reconstructed output chord.
    pub(super) fn edge_sources(&self, start: NodeId, end: NodeId) -> Result<&[RoundedUse]> {
        let graph = &self.cells.graph;
        let mut ends = [start, end].map(|node| graph.node_image(node.0));
        ends.sort_unstable();
        let atom = graph
            .atoms
            .binary_search_by_key(&ends, |atom| atom.ends)
            .map_err(|_| {
                GeometryErrorKind::message(
                    "retained output edge is absent from its canonical drawing",
                )
            })?;
        Ok(graph.atom_uses(graph.atom(atom)))
    }

    /// Clip/generated roles aligned with the actual emitted polygon edges.
    pub(super) fn polygon_edge_roles(
        &self,
        parts: &NodeParts,
        preserved: &[bool],
    ) -> Result<Vec<Vec<Vec<bool>>>> {
        #[expect(
            clippy::indexing_slicing,
            reason = "the role column was supplied for this drawing's original atoms"
        )]
        let preserved_input = |input: usize| preserved[input];
        parts
            .polygons
            .iter()
            .map(|polygon| {
                polygon
                    .iter()
                    .map(|ring| {
                        ring.array_windows::<2>()
                            .map(|&[start, end]| {
                                Ok(!self
                                    .edge_sources(start, end)?
                                    .iter()
                                    .any(|source| preserved_input(source.input)))
                            })
                            .collect()
                    })
                    .collect()
            })
            .collect()
    }

    /// Original atoms that actually contribute at this encoded site.
    pub(super) fn source_spans_at(&self, node: NodeId) -> impl Iterator<Item = usize> + '_ {
        let graph = &self.cells.graph;
        let site = graph.node_image(node.0);
        self.cells
            .incident_darts(site)
            .map(move |dart| self.cells.span_inputs((dart / 2) as usize))
            .chain(graph.point_atom_inputs(site))
            .flat_map(|inputs| inputs.iter().map(|source| source.input))
    }

    /// Which stored endpoint records have an actual input-node image here.
    ///
    /// Exact comparison identifies records among known image aliases; the
    /// generated site's rounded coordinate alone grants no literal preference.
    pub(super) fn endpoint_images(
        &self,
        partition: &ExactPartition<'_>,
        node: NodeId,
        source: crate::geometry::Segment,
    ) -> Result<[bool; 2]> {
        let mut known = [false; 2];
        for original in self.original_nodes_at(node) {
            for (retained, point) in known.iter_mut().zip([source.start, source.end]) {
                if !*retained
                    && partition
                        .compare_axis_to(original, RayAxis::X, point.x)?
                        .is_eq()
                    && partition
                        .compare_axis_to(original, RayAxis::Y, point.y)?
                        .is_eq()
                {
                    *retained = true;
                }
            }
        }
        Ok(known)
    }

    /// Arrangement-node aliases at this published site's actual encoded image.
    pub(super) fn original_nodes_at(&self, node: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        let site = self.cells.graph.node_image(node.0);
        self.cells
            .graph
            .original_nodes(site)
            .iter()
            .copied()
            .map(NodeId)
    }

    /// Source-ordered encoded steps of one original proper atom.
    pub(super) fn source_span_atoms(
        &self,
        span: usize,
    ) -> impl DoubleEndedIterator<Item = (usize, [NodeId; 2])> + '_ {
        self.cells.graph.input_atoms(span).map(|(atom, reversed)| {
            let mut nodes = self
                .cells
                .graph
                .atom(atom)
                .ends
                .map(|site| NodeId(self.cells.graph.representative(site)));
            if reversed {
                nodes.reverse();
            }
            (atom, nodes)
        })
    }

    /// Selected relative support for a source-ordered encoded atom.
    pub(super) fn atom_selected(&self, atom: usize, selection: &CellSelection) -> bool {
        let [start, end] = self.cells.graph.atom(atom).ends;
        if start == end {
            selection.node_selected(start as usize)
        } else {
            let span = self
                .cells
                .span_of_atom(atom)
                .expect("every nondegenerate encoded atom has one span");
            selection.span_selected(span)
        }
    }

    /// Each encoded nondegenerate atom once, with its source-use row.
    pub(super) fn atomic_lines(&self) -> impl Iterator<Item = (usize, [NodeId; 2])> + '_ {
        self.cells.span_atoms().map(|(atom, record)| {
            (
                atom,
                record
                    .ends
                    .map(|site| NodeId(self.cells.graph.representative(site))),
            )
        })
    }

    /// Wrap exact source-only cells for original winding and ancestry; never
    /// publish these witness coordinates as a reconstructed drawing.
    pub(super) fn build_exact_source(partition: &ExactPartition<'_>) -> Result<Self> {
        use std::ops::ControlFlow;

        use crate::geometry::embedding_completion::rounding::KnownPlanarCells;
        use crate::geometry::topology::ExactChartPoint;
        let exact = (0..partition.node_count())
            .map(|id| {
                let [x, y] = partition.rational_xy(NodeId(id as u32))?;
                Ok(ExactChartPoint::from_rationals(x, y))
            })
            .collect::<Result<Vec<_>>>()?;
        let edges = partition
            .spans
            .iter()
            .map(|span| [span.start.0, span.end.0])
            .collect::<Vec<_>>();
        match KnownPlanarCells::from_exact(&exact, &edges, &mut Unmetered)? {
            ControlFlow::Continue(cells) => Ok(Self {
                cells: cells.into_source_cells(),
            }),
            ControlFlow::Break(_) => Err(GeometryErrorKind::message(
                "inconsistent exact source incidence for grid preservation",
            )),
        }
    }

    pub(super) fn build(
        partition: &ExactPartition<'_>,
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let graph = RoundedGraph::build(
            &partition.points,
            partition.node_count(),
            partition
                .spans
                .iter()
                .map(|span| [span.start.0, span.end.0]),
            operation,
            &mut Unmetered,
        )?;
        let spans = graph
            .atoms
            .iter()
            .filter(|atom| atom.ends[0] != atom.ends[1])
            .count();
        // Exact construction already charged growth above the original carrier
        // baseline. Its overlap credit also applies to the retained drawing.
        budget
            .add(spans.saturating_sub(partition.spans.len().max(partition.source_span_baseline)))?;
        Ok(Self {
            cells: RoundedCells::build(graph, &mut Unmetered)?,
        })
    }

    #[cfg(test)]
    pub(super) fn output(
        &self,
        partition: &ExactPartition<'_>,
        plan: &BoundaryPlan,
        topology: &IndexedTopology,
        edges: &[u32],
        emission: &Emission,
    ) -> Result<RetainedOutput<'_>> {
        let source = SourceSelection::from_plan(partition, plan, topology, edges, emission)?;
        let regions = self
            .cells
            .regions(|span| source.sides[span], 0, &mut Unmetered)?;
        Ok(RetainedOutput {
            drawing: self,
            source,
            regions,
        })
    }

    /// Publish a labelled coverage partition with one encoded-graph traversal.
    pub(super) fn coverage_parts(
        &self,
        owners: &[Option<usize>],
        row_count: usize,
    ) -> Result<Vec<NodeParts>> {
        let layout = selected_areal_layout(&self.cells, owners).areal;
        if matches!(&layout, ArealLayout::Full) {
            return Err(GeometryErrorKind::message(
                "a planar coverage cannot select its unbounded face",
            ));
        }
        layout
            .by_recipient(owners, row_count)
            .into_iter()
            .map(|layout| self.node_parts(layout))
            .collect()
    }

    pub(super) fn node_parts(&self, layout: SelectedLayout) -> Result<NodeParts> {
        let representative = |site: u32| NodeId(self.cells.graph.representative(site));
        let point = |site| self.cells.graph.site_xy(site);
        let mut polygons = Vec::new();
        let mut walks = match layout.areal {
            ArealLayout::Empty => Vec::new(),
            ArealLayout::Boundaries(walks) => walks,
            ArealLayout::Full => {
                return Err(GeometryErrorKind::message(
                    "a planar output cannot select its unbounded face",
                ));
            },
        };
        walks.sort_unstable_by_key(|(component, _)| *component);
        for group in walks.chunk_by(|a, b| a.0 == b.0) {
            let mut shell = None;
            let mut holes = Vec::new();
            for (_, walk) in group {
                let mut ring = walk.nodes(&self.cells).collect::<Vec<_>>();
                ring.pop(); // The face walk repeats its closing site.
                let start = ring
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, node)| **node)
                    .map(|(index, _)| index)
                    .expect("a boundary cycle is nonempty");
                ring.rotate_left(start);
                let (&last, &[first, second, ..]) =
                    (ring.last().expect("nonempty cycle"), ring.as_slice())
                else {
                    return Err(GeometryErrorKind::message(
                        "retained planar area has no boundary corner",
                    ));
                };
                let [a, b, c] = [last, first, second].map(point);
                let sign = stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y);
                ring.push(first);
                let ring = ring.into_iter().map(representative).collect::<Vec<_>>();
                match sign {
                    ExactSign::Positive => {
                        if shell.replace(ring).is_some() {
                            return Err(GeometryErrorKind::message(
                                "retained planar component has multiple outer cycles",
                            ));
                        }
                    },
                    ExactSign::Negative => holes.push(ring),
                    ExactSign::Zero => {
                        return Err(GeometryErrorKind::message(
                            "retained planar area has no boundary corner",
                        ));
                    },
                }
            }
            let shell = shell.ok_or_else(|| {
                GeometryErrorKind::message("retained planar component has no outer cycle")
            })?;
            let mut rings = Vec::with_capacity(holes.len().wrapping_add(1));
            rings.push(shell);
            rings.extend(holes);
            polygons.push(rings);
        }
        let lines = layout
            .lines
            .into_iter()
            .map(|walk| {
                let mut nodes = walk.nodes(&self.cells).collect::<Vec<_>>();
                if nodes.first() == nodes.last() {
                    nodes.pop();
                    let start = nodes
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, node)| **node)
                        .map(|(index, _)| index)
                        .expect("a residual cycle is nonempty");
                    nodes.rotate_left(start);
                    let [first, rest @ ..] = nodes.as_mut_slice() else {
                        unreachable!("a residual cycle retains its opening site");
                    };
                    let first = *first;
                    if rest.first() > rest.last() {
                        rest.reverse();
                    }
                    nodes.push(first);
                } else if nodes.first() > nodes.last() {
                    nodes.reverse();
                }
                nodes.into_iter().map(representative).collect()
            })
            .collect();
        Ok(NodeParts {
            points: layout.points.into_iter().map(representative).collect(),
            lines,
            polygons,
        })
    }
}

#[cfg(test)]
impl RetainedOutput<'_> {
    pub(super) fn parts(&self) -> Result<NodeParts> {
        self.selected_parts(|face| self.source.filled.binary_search(&face).is_ok())
    }

    fn selected_parts(&self, selected: impl Fn(u32) -> bool) -> Result<NodeParts> {
        self.drawing.node_parts(self.regions.layout(
            selected,
            |span| self.source.lines[span],
            |node| self.source.points[node],
        ))
    }
}
