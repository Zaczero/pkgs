//! Source-bound derived drawings on the existing Cartesian construction owner.
//!
//! Input ordinals address caller-owned interval bindings, never original records.
//! The ordinary contact sweep and label transport serve two distinct capabilities:
//! literal rounded drawings and exact source-only drawings. Source witnesses do
//! not grant the literal publication capability used by constructive consumers.

use std::borrow::Cow;
use std::ops::ControlFlow;

use super::construction::{ExactSegmentInput, partition_exact_segments};
use super::{
    ExactDyadic, ExactPartition, ExactRational, NodeId, Segment, XY,
    dedup_undirected_segments_sourced, parameter_along, partition_unique_segments_unbudgeted,
};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::embedding_completion::rounding::{
    KnownPlanarCells, PlanarInputCells, RoundedCells, RoundedGraph,
};
#[cfg(test)]
use crate::geometry::graph::CellTopology as _;
use crate::geometry::overlay::noding::SegmentProvenance;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::topology::ExactChartPoint;
use crate::work::Unmetered;

/// One input interval's contribution to an exact source span.
///
/// Parameters are on the supplied Cartesian proxy, in canonical span direction.
/// They are seeds for the caller's original-curve location, not original field
/// parameters or evidence that a proxy endpoint is a stored original record.
pub(in crate::geometry) struct DerivedPlanarUse {
    /// Ordinal in this drawing's immutable interval-binding column.
    pub(in crate::geometry) input: u32,
    /// Supplied proxy traversal opposes the canonical exact source span.
    pub(in crate::geometry) reversed: bool,
    /// Exact clamped proxy locations, retaining constructed contact fractions.
    pub(in crate::geometry) parameters: [ExactRational; 2],
}

/// A proxy contribution at one exact source site.
pub(in crate::geometry) struct DerivedPlanarSiteUse {
    /// Ordinal in this drawing's immutable interval-binding column.
    pub(in crate::geometry) input: u32,
    /// Actual endpoint identities of this supplied proxy. Both are true only for
    /// a genuinely constant input; the binding owns original-record meaning.
    pub(in crate::geometry) endpoints: [bool; 2],
    /// Generated exact projection on the supplied proxy. A projected zero/one
    /// does not set an endpoint flag.
    pub(in crate::geometry) parameter: ExactRational,
}

/// A finite jointly noded drawing with borrowed or owned source interval labels.
///
/// `B` can borrow immutable original constructions. No original catalog, source
/// factory, coordinate executor or field aggregation is hidden in this owner.
/// Comparisons do not consume a feature's publication-growth allowance.
pub(in crate::geometry) struct DerivedPlanarDrawing<B, C = RoundedCells> {
    cells: C,
    bindings: Vec<B>,
    /// Stored binary64 sites need no second coordinate allocation.
    exact_sites: Vec<Option<Box<[ExactDyadic; 3]>>>,
    span_uses: CsrRows<DerivedPlanarUse>,
    site_uses: CsrRows<DerivedPlanarSiteUse>,
}

/// Exact source incidence and bindings, without literal coordinate publication.
pub(in crate::geometry) type SourcePlanarDrawing<B> = DerivedPlanarDrawing<B, KnownPlanarCells>;

/// Construction correspondence needed by the shared interval-binding transport.
///
/// Literal cells may merge encoded source nodes; source cells preserve their
/// exact identities. Neither policy constructs another contact partition.
pub(in crate::geometry) trait DrawingCells: PlanarInputCells {
    /// Every supplied node contributing to this canonical cell node.
    fn source_aliases(&self, node: u32) -> impl Iterator<Item = u32> + '_;
    /// Canonical node and input span for atoms erased by literal encoding.
    fn collapsed_inputs(&self) -> impl Iterator<Item = (u32, usize)> + '_;
}

impl DrawingCells for RoundedCells {
    fn source_aliases(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.graph.original_nodes(node).iter().copied()
    }

    fn collapsed_inputs(&self) -> impl Iterator<Item = (u32, usize)> + '_ {
        self.graph
            .atoms
            .iter()
            .filter(|atom| atom.ends[0] == atom.ends[1])
            .flat_map(|atom| {
                self.graph
                    .atom_uses(atom)
                    .iter()
                    .map(move |input| (atom.ends[0], input.input))
            })
    }
}

impl DrawingCells for KnownPlanarCells {
    fn source_aliases(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        #[expect(
            clippy::indexing_slicing,
            reason = "known exact incidence retains one issued input ordinal per native node"
        )]
        let source = self.input_node_ordinals()[node as usize];
        std::iter::once(source)
    }

    fn collapsed_inputs(&self) -> impl Iterator<Item = (u32, usize)> + '_ {
        std::iter::empty()
    }
}

impl<B> DerivedPlanarDrawing<B> {
    /// Jointly node admitted finite proxies and freeze their interval bindings.
    ///
    /// Proxy endpoints are observations, not new original records. The caller
    /// admits the actual maps and uses returned contacts for source refinement.
    /// This operation establishes the represented drawing, not whole-curve
    /// approximation accuracy or source-space coverage validity by itself.
    pub(in crate::geometry) fn build(
        inputs: Vec<(Segment, B)>,
        operation: &'static str,
    ) -> Result<Self> {
        let (segments, bindings): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
        let (unique, provenance) = dedup_undirected_segments_sourced(segments.iter().copied())?;
        let partition = partition_unique_segments_unbudgeted::<false>(&unique, &provenance, &[])?;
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
        let cells = RoundedCells::build(graph, &mut Unmetered)?;
        Self::freeze(&segments, None, bindings, &partition, cells)
    }

    /// Node exact derived endpoints without promoting rounded proxies to carriers.
    ///
    /// The existing Cartesian construction admits these endpoints into its
    /// PointArena, uses outward candidate boxes and classifies true exact
    /// carriers. Exact source incidence survives coincident nearest witnesses;
    /// original field eligibility still belongs to `B`.
    pub(in crate::geometry) fn build_exact(
        inputs: Vec<(ExactSegmentInput, B)>,
        operation: &'static str,
    ) -> Result<SourcePlanarDrawing<B>> {
        let (geometry, bindings): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
        let count = u32::try_from(geometry.len()).map_err(|_| ResourceError::SizeOverflow)?;
        let segments = geometry
            .iter()
            .map(|[[ax, ay], [bx, by]]| {
                let segment = Segment {
                    start: XY::new(ax.round()?, ay.round()?),
                    end: XY::new(bx.round()?, by.round()?),
                };
                if ![
                    segment.start.x,
                    segment.start.y,
                    segment.end.x,
                    segment.end.y,
                ]
                .into_iter()
                .all(f64::is_finite)
                {
                    return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                        operation,
                    ));
                }
                Ok(segment)
            })
            .collect::<Result<Vec<_>>>()?;
        // Exact endpoint pairs must not be deduplicated by their rounded keys.
        // Ordinary atom aggregation still coalesces genuine coincident carriers.
        let provenance = SegmentProvenance::from_csr(
            (0..=count).collect(),
            (0..count).map(|input| (input, false)).collect(),
        );
        let partition = partition_exact_segments(&segments, &provenance, &geometry)?;
        let points = (0..partition.node_count())
            .map(|node| {
                let point = partition.exact(NodeId(
                    u32::try_from(node).expect("admitted partition node count"),
                ))?;
                let [x, y, scale] = point.as_ref();
                Ok(ExactChartPoint::from_rationals(
                    ExactRational::new(x.clone(), scale.clone())?,
                    ExactRational::new(y.clone(), scale.clone())?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let edges = partition
            .spans
            .iter()
            .map(|span| [span.start.0, span.end.0])
            .collect::<Vec<_>>();
        let cells = match KnownPlanarCells::from_exact(&points, &edges, &mut Unmetered)? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => {
                return Err(GeometryErrorKind::message(format!(
                    "{operation} exact partition has inconsistent source incidence"
                )));
            },
        };
        drop(points);
        DerivedPlanarDrawing::freeze(&segments, Some(&geometry), bindings, &partition, cells)
    }

    /// Literal rounded coordinate supplied by the ordinary construction path.
    pub(in crate::geometry) fn point(&self, node: u32) -> XY {
        self.cells.graph.site_xy(node)
    }
}

#[cfg(test)]
impl<B> SourcePlanarDrawing<B> {
    /// Nearest nomination witness, without literal publication authority.
    pub(in crate::geometry) fn witness(&self, node: u32) -> XY {
        self.cells.node_observation(node)
    }
}

impl<B, C: DrawingCells> DerivedPlanarDrawing<B, C> {
    fn freeze(
        segments: &[Segment],
        exact: Option<&[ExactSegmentInput]>,
        bindings: Vec<B>,
        partition: &ExactPartition<'_>,
        cells: C,
    ) -> Result<Self> {
        let input_nodes = cells.input_node_ordinals();
        let exact_sites = input_nodes
            .iter()
            .map(|&node| {
                if partition.points.is_stored(node) {
                    Ok(None)
                } else {
                    partition
                        .exact(NodeId(node))
                        .map(|point| Some(Box::new(point.into_owned())))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let mut span_uses = CsrBuilder::<_, usize>::with_capacity(0, cells.span_count());
        let mut site_inputs = vec![Vec::<u32>::new(); cells.node_count()];
        for span in 0..cells.span_count() {
            let [start, end] = cells.span_nodes(span);
            #[expect(
                clippy::indexing_slicing,
                reason = "canonical ends name admitted native vertices in the aligned input-node column"
            )]
            let [source_start, source_end] =
                [start, end].map(|node| NodeId(input_nodes[node as usize]));
            let mut uses = Vec::new();
            for use_ in cells.input_uses(span) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the cells were built from precisely this ordered partition span census"
                )]
                let original = &partition.spans[use_.input];
                for &(input, reversed) in partition.owners(use_.input) {
                    let segment = InputSegment::new(segments, exact, input as usize);
                    let mut low = segment.parameter(partition.exact(original.start)?.as_ref())?;
                    let mut high = segment.parameter(partition.exact(original.end)?.as_ref())?;
                    if low.try_cmp(&high)?.is_gt() {
                        std::mem::swap(&mut low, &mut high);
                    }
                    uses.push(DerivedPlanarUse {
                        input,
                        reversed: use_.reversed ^ reversed,
                        parameters: [
                            segment.project(
                                partition.exact(source_start)?.as_ref(),
                                &low,
                                &high,
                            )?,
                            segment.project(partition.exact(source_end)?.as_ref(), &low, &high)?,
                        ],
                    });
                    for node in [start, end] {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the admitted span names endpoints in this aligned site-input column"
                        )]
                        let inputs = &mut site_inputs[node as usize];
                        inputs.push(input);
                    }
                }
            }
            uses.sort_unstable_by_key(|use_| use_.input);
            span_uses.push_row(uses)?;
        }
        for (site, span) in cells.collapsed_inputs() {
            #[expect(
                clippy::indexing_slicing,
                reason = "collapsed uses name admitted native site images"
            )]
            let inputs = &mut site_inputs[site as usize];
            inputs.extend(partition.owners(span).iter().map(|&(input, _)| input));
        }
        // Source-only cells have no encoding-collapsed atoms. Genuine constant
        // inputs contribute their existing partition-node image in either policy.
        for &(node, input) in &partition.point_sources {
            #[expect(
                clippy::indexing_slicing,
                reason = "the cells give the native image of the supplied constant node"
            )]
            let inputs = &mut site_inputs[cells.input_node_image(node.0) as usize];
            inputs.push(input);
        }
        let site_count = site_inputs.iter_mut().fold(0_usize, |count, inputs| {
            inputs.sort_unstable();
            inputs.dedup();
            count.wrapping_add(inputs.len())
        });
        let mut site_uses = CsrBuilder::<_, usize>::with_capacity(site_count, cells.node_count());
        for (site, (inputs, &node)) in site_inputs.into_iter().zip(input_nodes).enumerate() {
            let mut uses = Vec::with_capacity(inputs.len());
            for input in inputs {
                let segment = InputSegment::new(segments, exact, input as usize);
                let mut endpoints = [false; 2];
                for node in cells.source_aliases(site as u32) {
                    let point = partition.exact(NodeId(node))?;
                    for (end, endpoint) in endpoints.iter_mut().enumerate() {
                        *endpoint |= segment.same_endpoint(point.as_ref(), end)?;
                    }
                }
                let parameter = if segment.is_point()? {
                    ExactRational::zero()
                } else {
                    segment.project(
                        partition.exact(NodeId(node))?.as_ref(),
                        &ExactRational::zero(),
                        &ExactRational::one(),
                    )?
                };
                uses.push(DerivedPlanarSiteUse {
                    input,
                    endpoints,
                    parameter,
                });
            }
            site_uses.push_row(uses)?;
        }
        Ok(Self {
            cells,
            bindings,
            exact_sites,
            span_uses: span_uses.finish_rows()?,
            site_uses: site_uses.finish_rows()?,
        })
    }

    /// Capability-specific cells and their selected-side-independent global hosts.
    pub(in crate::geometry) const fn cells(&self) -> &C {
        &self.cells
    }

    /// The original interval binding associated with one derived input use.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted uses carry ordinals in the original binding census"
    )]
    pub(in crate::geometry) fn binding(&self, input: u32) -> &B {
        &self.bindings[input as usize]
    }

    /// Unnarrowed representative contact position, before final grid evaluation.
    ///
    /// Genuine coincident inputs retain every contributor through `site_uses`;
    /// coincident nearest witnesses do not make their exact source sites equal.
    pub(in crate::geometry) fn exact_point(&self, node: u32) -> Cow<'_, [ExactDyadic; 3]> {
        #[expect(
            clippy::indexing_slicing,
            reason = "the optional exact point column was prepared in native node order"
        )]
        let exact = self.exact_sites[node as usize].as_ref();
        exact.map_or_else(
            || {
                let point = self.cells.node_observation(node);
                Cow::Owned([
                    ExactDyadic::from_f64(point.x),
                    ExactDyadic::from_f64(point.y),
                    ExactDyadic::one(),
                ])
            },
            |point| Cow::Borrowed(point.as_ref()),
        )
    }

    /// Input interval uses in the canonical forward span direction.
    pub(in crate::geometry) fn span_uses(&self, span: usize) -> &[DerivedPlanarUse] {
        self.span_uses.row(span)
    }

    /// Each eligible proxy input once at this final native site.
    pub(in crate::geometry) fn site_uses(&self, node: u32) -> &[DerivedPlanarSiteUse] {
        self.site_uses.row(node as usize)
    }
}

/// Geometric input access shared by stored proxies and exact derived carriers.
enum InputSegment<'input> {
    Stored(Segment),
    Exact(&'input ExactSegmentInput),
}

impl<'input> InputSegment<'input> {
    #[expect(
        clippy::indexing_slicing,
        reason = "input ordinals address aligned admitted geometry columns"
    )]
    fn new(stored: &[Segment], exact: Option<&'input [ExactSegmentInput]>, input: usize) -> Self {
        exact.map_or_else(
            || Self::Stored(stored[input]),
            |exact| Self::Exact(&exact[input]),
        )
    }

    fn is_point(&self) -> Result<bool> {
        match self {
            Self::Stored(segment) => Ok(segment.start == segment.end),
            Self::Exact([a, b]) => Ok(a[0].try_cmp(&b[0])?.is_eq() && a[1].try_cmp(&b[1])?.is_eq()),
        }
    }

    fn parameter(&self, point: &[ExactDyadic; 3]) -> Result<ExactRational> {
        match self {
            Self::Stored(segment) => {
                let [num, den] = parameter_along(*segment, point)?;
                ExactRational::new(num, den)
            },
            Self::Exact([[ax, ay], [bx, by]]) => {
                let [x, y, w] = point;
                let (coordinate, start, end) = if ax.try_cmp(bx)?.is_eq() {
                    (y, ay, by)
                } else {
                    (x, ax, bx)
                };
                let value = ExactRational::new(coordinate.clone(), w.clone())?;
                value
                    .try_subtract(start)?
                    .try_quotient(&end.try_subtract(start)?)
            },
        }
    }

    fn project(
        &self,
        point: &[ExactDyadic; 3],
        low: &ExactRational,
        high: &ExactRational,
    ) -> Result<ExactRational> {
        match self {
            Self::Stored(segment) => project(*segment, point, low, high),
            Self::Exact(segment) => {
                let [x, y, w] = point;
                let parameter = project_rational_segment(segment, &[
                    ExactRational::new(x.clone(), w.clone())?,
                    ExactRational::new(y.clone(), w.clone())?,
                ])?;
                Ok(if parameter.try_cmp(low)?.is_lt() {
                    low.clone()
                } else if parameter.try_cmp(high)?.is_gt() {
                    high.clone()
                } else {
                    parameter
                })
            },
        }
    }

    fn same_endpoint(&self, point: &[ExactDyadic; 3], endpoint: usize) -> Result<bool> {
        match self {
            Self::Stored(segment) => same_exact(
                point,
                if endpoint == 0 {
                    segment.start
                } else {
                    segment.end
                },
            ),
            Self::Exact([first, last]) => {
                let [x, y] = if endpoint == 0 { first } else { last };
                let [px, py, w] = point;
                Ok(ExactRational::new(px.clone(), w.clone())?
                    .try_cmp(x)?
                    .is_eq()
                    && ExactRational::new(py.clone(), w.clone())?
                        .try_cmp(y)?
                        .is_eq())
            },
        }
    }
}

/// Exact projection of a constructed site onto one named incident proxy range.
fn project(
    segment: Segment,
    point: &[ExactDyadic; 3],
    low: &ExactRational,
    high: &ExactRational,
) -> Result<ExactRational> {
    let [x, y, w] = point;
    let ax = ExactDyadic::from_f64(segment.start.x);
    let ay = ExactDyadic::from_f64(segment.start.y);
    let dx = ExactDyadic::from_f64(segment.end.x).try_subtract(ax.clone())?;
    let dy = ExactDyadic::from_f64(segment.end.y).try_subtract(ay.clone())?;
    let px = x.clone().try_subtract(ax.try_product(w)?)?;
    let py = y.clone().try_subtract(ay.try_product(w)?)?;
    let numerator = px.try_product(&dx)?.try_add(py.try_product(&dy)?)?;
    let denominator = w.try_product(&dx.try_product(&dx)?.try_add(dy.try_product(&dy)?)?)?;
    let parameter = ExactRational::new(numerator, denominator)?;
    Ok(if parameter.try_cmp(low)?.is_lt() {
        low.clone()
    } else if parameter.try_cmp(high)?.is_gt() {
        high.clone()
    } else {
        parameter
    })
}

/// Exact endpoint identity; a numerical projected parameter is insufficient.
fn same_exact(point: &[ExactDyadic; 3], endpoint: XY) -> Result<bool> {
    let [x, y, w] = point;
    Ok(*x == ExactDyadic::from_f64(endpoint.x).try_product(w)?
        && *y == ExactDyadic::from_f64(endpoint.y).try_product(w)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(a: [f64; 2], b: [f64; 2]) -> Segment {
        Segment {
            start: XY::new(a[0], a[1]),
            end: XY::new(b[0], b[1]),
        }
    }

    #[test]
    fn derived_contacts_retain_input_uses_and_reverse_shared_traversal() {
        let label = String::from("original group");
        let drawing = DerivedPlanarDrawing::build(
            vec![
                (segment([0.0, 0.0], [4.0, 0.0]), label.as_str()),
                (segment([3.0, 0.0], [1.0, 0.0]), label.as_str()),
                (segment([2.0, -1.0], [2.0, 1.0]), label.as_str()),
            ],
            "coverage",
        )
        .unwrap();
        let mut shared = 0;
        for span in 0..drawing.cells().span_count() {
            if let [first, second] = drawing.span_uses(span) {
                shared += 1;
                assert_eq!(first.input, 0);
                assert!(!first.reversed);
                assert_eq!(second.input, 1);
                assert!(second.reversed);
                assert_eq!(*drawing.binding(second.input), label.as_str());
            }
        }
        assert_eq!(shared, 2);
        let contact = (0..drawing.cells().node_count())
            .find(|&node| drawing.point(node as u32) == XY::new(2.0, 0.0))
            .unwrap() as u32;
        let uses = drawing.site_uses(contact);
        assert_eq!(uses.iter().map(|use_| use_.input).collect::<Vec<_>>(), [
            0, 1, 2
        ]);
        assert!(uses.iter().all(|use_| use_.endpoints == [false, false]));
    }

    #[test]
    fn derived_large_origin_contact_keeps_exact_position_before_tile_affine() {
        let origin = 1e15;
        let drawing = DerivedPlanarDrawing::build(
            vec![
                (segment([origin, -2e15], [origin + 1.0, 1e15]), "source"),
                (segment([origin, 0.0], [origin + 1.0, 0.0]), "window"),
            ],
            "coverage",
        )
        .unwrap();
        let contact = (0..drawing.cells().node_count())
            .find(|&node| {
                let point = drawing.point(node as u32);
                point.y == 0.0 && point.x > origin && point.x < origin + 1.0
            })
            .unwrap() as u32;
        let point = drawing.exact_point(contact);
        let [x, _, w] = point.as_ref();
        let local = ExactRational::new(
            x.clone()
                .try_subtract(ExactDyadic::from_f64(origin).try_product(w).unwrap())
                .unwrap()
                .try_product(&ExactDyadic::from_i64(256))
                .unwrap(),
            w.clone(),
        )
        .unwrap();
        let expected =
            ExactRational::new(ExactDyadic::from_i64(512), ExactDyadic::from_i64(3)).unwrap();
        assert!(local.try_cmp(&expected).unwrap().is_eq());
        assert_eq!(local.round().unwrap().round_ties_even(), 171.0);
        let source = drawing
            .site_uses(contact)
            .iter()
            .find(|use_| use_.input == 0)
            .unwrap();
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        assert!(source.parameter.try_cmp(&fraction).unwrap().is_eq());
        assert_eq!(source.endpoints, [false, false]);
    }

    #[test]
    fn exact_stored_endpoints_share_geometry_without_dropping_input_uses() {
        let corners = [[0.0, -0.0], [2.0, 0.0], [2.0, 1.0], [0.0, 1.0]]
            .map(|point| point.map(ExactRational::from_f64));
        let mut inputs = (0..4)
            .map(|edge| {
                (
                    [corners[edge].clone(), corners[(edge + 1) % 4].clone()],
                    edge,
                )
            })
            .collect::<Vec<_>>();
        inputs.push(([corners[1].clone(), corners[0].clone()], 4));
        inputs.push(([corners[0].clone(), corners[0].clone()], 5));
        let drawing = DerivedPlanarDrawing::build_exact(inputs, "coverage").unwrap();
        assert_eq!(drawing.cells().node_count(), 4);
        assert_eq!(drawing.cells().span_count(), 4);
        assert_eq!(drawing.cells().face_count(), 2);
        let [first, second] = (0..drawing.cells().span_count())
            .find_map(|span| <&[_; 2]>::try_from(drawing.span_uses(span)).ok())
            .expect("the reversed duplicate retains both interval bindings");
        assert_eq!(*drawing.binding(first.input), 0);
        assert_eq!(*drawing.binding(second.input), 4);
        assert_ne!(first.reversed, second.reversed);
        let origin = (0..drawing.cells().node_count())
            .map(|node| node as u32)
            .find(|&node| drawing.witness(node) == XY::new(0.0, 0.0))
            .unwrap();
        let mut endpoints = drawing
            .site_uses(origin)
            .iter()
            .map(|use_| (use_.input, use_.endpoints))
            .collect::<Vec<_>>();
        endpoints.sort_unstable();
        assert_eq!(endpoints, [
            (0, [true, false]),
            (3, [false, true]),
            (4, [false, true]),
            (5, [true, true]),
        ]);
    }

    #[test]
    fn exact_carriers_preserve_reversed_overlap_and_true_constant_input() {
        let third = ExactRational::new(ExactDyadic::one(), ExactDyadic::from_i64(3)).unwrap();
        let two_thirds = third.try_add(&third).unwrap();
        let four_thirds = third.try_add(&ExactRational::one()).unwrap();
        let point = |x| [x, ExactRational::zero()];
        let drawing = DerivedPlanarDrawing::build_exact(
            vec![
                ([point(third), point(four_thirds)], "forward"),
                (
                    [point(ExactRational::one()), point(two_thirds.clone())],
                    "reverse",
                ),
                ([point(two_thirds.clone()), point(two_thirds)], "constant"),
            ],
            "coverage",
        )
        .unwrap();
        let shared = (0..drawing.cells().span_count())
            .filter(|&span| {
                let [first, second] = drawing.span_uses(span) else {
                    return false;
                };
                assert_eq!(first.input, 0);
                assert!(!first.reversed);
                assert_eq!(second.input, 1);
                assert!(second.reversed);
                true
            })
            .count();
        assert_eq!(shared, 1);
        let constant = (0..drawing.cells().node_count())
            .flat_map(|node| drawing.site_uses(node as u32))
            .find(|use_| use_.input == 2)
            .unwrap();
        assert_eq!(constant.endpoints, [true, true]);
    }

    #[test]
    fn exact_input_and_incidence_survive_coincident_absolute_witnesses() {
        let origin = 1e15;
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        let first = ExactRational::from_f64(origin).try_add(&fraction).unwrap();
        let last = first
            .try_add(&ExactRational::from_f64(1.0 / 1024.0))
            .unwrap();
        assert_eq!(first.round().unwrap(), last.round().unwrap());
        let drawing = DerivedPlanarDrawing::build_exact(
            vec![(
                [[first.clone(), ExactRational::zero()], [
                    last.clone(),
                    ExactRational::zero(),
                ]],
                "source",
            )],
            "coverage",
        )
        .unwrap();
        assert_eq!(drawing.cells().span_count(), 1);
        let [start, end] = drawing.cells().span_nodes(0);
        assert_ne!(start, end);
        assert_eq!(drawing.witness(start), drawing.witness(end));
        assert_eq!(drawing.site_uses(start)[0].endpoints, [true, false]);
        assert_eq!(drawing.site_uses(end)[0].endpoints, [false, true]);
        assert!(first.try_cmp(&last).unwrap().is_lt());
        let grid =
            crate::geometry::TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 1 << 20).unwrap();
        let local = [
            grid.position_exact(&first, &ExactRational::zero()).unwrap(),
            grid.position_exact(&last, &ExactRational::zero()).unwrap(),
        ];
        let distance = local[1][0].try_subtract(&local[0][0]).unwrap();
        assert_eq!(distance.round().unwrap(), 1024.0);
        let rebuilt =
            DerivedPlanarDrawing::build_exact(vec![(local, "source")], "coverage").unwrap();
        assert_eq!(rebuilt.cells().span_count(), 1);
    }

    #[test]
    fn positive_exact_face_survives_a_line_shaped_absolute_witness() {
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        let left = ExactRational::from_f64(1e15).try_add(&fraction).unwrap();
        let right = left
            .try_add(&ExactRational::from_f64(1.0 / 1024.0))
            .unwrap();
        assert_eq!(left.round().unwrap(), right.round().unwrap());
        let corners = [
            [left.clone(), ExactRational::zero()],
            [right.clone(), ExactRational::zero()],
            [right, ExactRational::one()],
            [left, ExactRational::one()],
        ];
        let drawing = DerivedPlanarDrawing::build_exact(
            (0..4)
                .map(|edge| {
                    (
                        [corners[edge].clone(), corners[(edge + 1) % 4].clone()],
                        edge,
                    )
                })
                .collect(),
            "coverage",
        )
        .unwrap();
        let cells = drawing.cells();
        assert_eq!(cells.node_count(), 4);
        assert_eq!(cells.span_count(), 4);
        assert_eq!(cells.face_count(), 2);
        for span in 0..cells.span_count() {
            let dart = (span as u32) * 2;
            assert_ne!(cells.left_face(dart), cells.left_face(dart ^ 1));
            let [start, end] = cells.span_nodes(span);
            assert_ne!(start, end);
            let [use_] = drawing.span_uses(span) else {
                panic!("each box span retains exactly one input interval");
            };
            let [start_clock, end_clock] = &use_.parameters;
            assert!(start_clock.try_cmp(end_clock).unwrap().is_ne());
            assert_eq!(drawing.site_uses(start).len(), 2);
            assert_eq!(drawing.site_uses(end).len(), 2);
        }
        let literal = DerivedPlanarDrawing::build(
            (0..4)
                .map(|edge| {
                    let point = |index: usize| {
                        XY::new(
                            corners[index][0].round().unwrap(),
                            corners[index][1].round().unwrap(),
                        )
                    };
                    (
                        Segment {
                            start: point(edge),
                            end: point((edge + 1) % 4),
                        },
                        edge,
                    )
                })
                .collect(),
            "coverage",
        )
        .unwrap();
        assert_eq!(literal.cells().face_count(), 1);
        assert_eq!(literal.cells().span_count(), 1);
        let [start, end] = literal.cells().span_nodes(0);
        assert_eq!(literal.point(start).x, literal.point(end).x);
    }

    #[test]
    fn constant_derived_proxy_keeps_both_endpoint_images_without_new_span() {
        let drawing = DerivedPlanarDrawing::build(
            vec![(segment([2.0, 3.0], [2.0, 3.0]), "constant")],
            "coverage",
        )
        .unwrap();
        assert_eq!(drawing.cells().span_count(), 0);
        let [use_] = drawing.site_uses(0) else {
            panic!("the constant proxy retains exactly one input use");
        };
        assert_eq!(use_.endpoints, [true, true]);
        assert_eq!(*drawing.binding(use_.input), "constant");
    }
}
