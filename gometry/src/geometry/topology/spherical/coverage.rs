//! Polygonal coverage ownership on one canonical spherical arrangement.
//!
//! Source interfaces retain original endpoint images for matching; geometric
//! overlap comes from selected faces. Cleaning assigns connected cells with
//! common candidates once, then publishes each recipient with row-scoped Z/M.

use std::borrow::Borrow;

use super::atoms::AtomGeometry;
use super::cells::{OriginalCells, SphericalCells};
use super::scores::RegionScores;
use super::support::RowSupport;
use super::validity::PolygonValidity;
use crate::error::Result;
use crate::geographic::NormalArc;
use crate::geometry::graph::row_sets::RowRanking;
use crate::geometry::graph::{
    ArealLayout, CellSelection, SelectedLayout, forward_dart, partition_layouts, selected_layout,
    selected_lines,
};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::{
    ChartMetric, CoordinateAxes, CoverageOverlapRule, ExactRational, GeometryErrorKind, Point,
    Shape, SourceArcContext, TopologyDomain, coverage,
};

mod facts;
mod gaps;
mod proximity;
#[cfg(test)]
mod tests;

fn encoded_facts(cells: &SphericalCells, rows: &RowSupport) -> Result<facts::NativeCoverageFacts> {
    let row_validity = cells.polygonal_row_validity()?;
    Ok(facts::analyze(&cells.support_cells(), rows, &row_validity))
}

/// Validate original interfaces without admitting any rounded cut or event.
pub(in crate::geometry) fn spherical_coverage_is_valid<S: Borrow<Shape>>(
    inputs: &[S],
    domain: TopologyDomain,
) -> Result<bool> {
    coverage::validate_polygonal_rows(inputs)?;
    let original = OriginalCells::build(SourceCatalog::collect(
        domain,
        inputs.iter().map(Borrow::borrow),
        CoordinateAxes::XY,
    )?)?;
    let (rows, facts) = original_facts(&original)?;
    Ok(facts.is_valid(&rows))
}

fn original_facts(original: &OriginalCells) -> Result<(RowSupport, facts::NativeCoverageFacts)> {
    let cells = original.support_cells();
    let (winding, rules) = cells.original_ring_rules()?;
    let rows = cells.compose_original(false, &winding, &rules)?.rows;
    let facts = original_facts_with_rows(original, &rows, &winding, &rules);
    Ok((rows, facts))
}

fn original_facts_with_rows(
    original: &OriginalCells,
    rows: &RowSupport,
    winding: &super::windings::RingWindings,
    rules: &[super::support::area::RingRule],
) -> facts::NativeCoverageFacts {
    let cells = original.support_cells();
    let row_validity = cells.polygonal_validity(winding, rules);
    facts::analyze(&cells, rows, &row_validity)
}

/// Coverage admission on the already retained exact source and row labels.
pub(super) fn retained_coverage_is_valid(
    original: &OriginalCells,
    rows: &RowSupport,
    winding: &super::windings::RingWindings,
    rules: &[super::support::area::RingRule],
) -> bool {
    let facts = original_facts_with_rows(original, rows, winding, rules);
    facts.is_valid(rows)
}

/// Validate source members before coverage cleaning changes their coordinates.
/// Inter-row overlaps and unmatched interfaces are allowed at this stage.
pub(in crate::geometry) fn spherical_coverage_members_are_valid<S: Borrow<Shape>>(
    inputs: &[S],
    domain: TopologyDomain,
) -> Result<bool> {
    let original = OriginalCells::build(SourceCatalog::collect(
        domain,
        inputs.iter().map(Borrow::borrow),
        CoordinateAxes::XY,
    )?)?;
    Ok(original
        .polygonal_validity()?
        .into_iter()
        .all(PolygonValidity::is_valid))
}

/// Dissolve on the same original event graph that establishes coverage validity.
pub(in crate::geometry) fn spherical_coverage_union<S: Borrow<Shape>, M: ChartMetric>(
    inputs: &[S],
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let (original, axes) = coverage_source(inputs, context.domain())?;
    let (rows, facts) = original_facts(&original)?;
    if !facts.is_valid(&rows) {
        return Err(GeometryErrorKind::InvalidCoverage {
            operation: "coverage_union_all",
        }
        .into());
    }
    let selection = CellSelection {
        faces: rows
            .faces
            .iter()
            .map(|&face| rows.sets.count(face) != 0)
            .collect(),
        spans: vec![false; rows.spans.len()],
        nodes: vec![false; rows.nodes.len()],
    };
    drop((rows, facts));
    let layout = selected_layout(&original.support_cells(), &selection);
    original.emit_layout(layout, axes, true, context)
}

/// Publish exact original interface diagnostics without preparing proximity.
pub(in crate::geometry) fn spherical_coverage_invalid_edges<S: Borrow<Shape>, M: ChartMetric>(
    inputs: &[S],
    domain: TopologyDomain,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Vec<Shape>> {
    let (original, _) = coverage_source(inputs, domain)?;
    let (_, facts) = original_facts(&original)?;
    let topology = original.support_cells();
    facts
        .by_row
        .into_iter()
        .map(|row| row.invalid)
        .zip(inputs)
        .enumerate()
        .map(|(row, (spans, input))| {
            let axes = input.borrow().axes();
            if spans.is_empty() {
                return Ok(Shape::typed_empty(
                    crate::geometry::GeometryKind::LineString,
                    axes,
                ));
            }
            original.emit_layout_filtered(
                SelectedLayout {
                    areal: ArealLayout::Empty,
                    lines: selected_lines(&topology, &spans),
                    points: Vec::new(),
                },
                axes,
                true,
                |source| source == row,
                context,
            )
        })
        .collect()
}

fn coverage_source<S: Borrow<Shape>>(
    inputs: &[S],
    domain: TopologyDomain,
) -> Result<(OriginalCells, CoordinateAxes)> {
    coverage::validate_polygonal_rows(inputs)?;
    let axes = inputs.iter().fold(CoordinateAxes::XY, |axes, input| {
        axes.union(input.borrow().axes())
    });
    let cells = OriginalCells::build(SourceCatalog::collect(
        domain,
        inputs.iter().map(Borrow::borrow),
        axes,
    )?)?;
    Ok((cells, axes))
}

/// Assign occupied faces on original incidence, with recipient-local fields.
pub(in crate::geometry) fn spherical_coverage_clean_zero_gap<M: ChartMetric>(
    inputs: &[Shape],
    overlap: CoverageOverlapRule,
    measurement: &coverage::CoverageMetricAccess<'_>,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Vec<Shape>> {
    #[cfg(test)]
    let admission =
        crate::test_support::allocation_phase(crate::test_support::AllocationPhase::Admission);
    let (original, _) = coverage_source(inputs, context.domain())?;
    let topology = original.support_cells();
    let (winding, rules) = topology.original_ring_rules()?;
    require_valid_clean_members(
        topology
            .polygonal_validity(&winding, &rules)
            .into_iter()
            .all(PolygonValidity::is_valid),
    )?;
    let rows = topology.compose_original(false, &winding, &rules)?.rows;
    #[cfg(test)]
    drop(admission);
    let mut owners: Vec<_> = first_owners(&rows).collect();
    if !matches!(overlap, CoverageOverlapRule::MinIndex) && needs_overlap_ranking(&rows) {
        let crate::crs::ResolvedMetric::Geodesic(metric) = measurement()? else {
            return Err(GeometryErrorKind::message(
                "spherical coverage requires physical measurement",
            ));
        };
        metric.ensure_measuring_surface()?;
        let metric = metric.unit_surface();
        match overlap {
            CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea => {
                let scores = RegionScores::original(&original)?;
                let ranking = area_ranking(&rows, &scores, &metric, overlap)?;
                for (owner, &root) in owners.iter_mut().zip(&rows.faces) {
                    *owner = ranking.winner(root);
                }
            },
            CoverageOverlapRule::LongestBorder => {
                let world = &original.atlas.semantic;
                let events = original.atlas.events();
                let lengths = world
                    .span_atoms()
                    .iter()
                    .zip(world.span_darts())
                    .map(|(&atom, [forward, reverse])| {
                        let a = rows.face_root(forward.face as usize);
                        let b = rows.face_root(reverse.face as usize);
                        if a == b || (rows.sets.count(a) < 2 && rows.sets.count(b) < 2) {
                            return Ok(0.0);
                        }
                        let AtomGeometry::Span(nodes) = events.atoms().atom(atom as usize).geometry
                        else {
                            unreachable!("semantic span");
                        };
                        let rays = events
                            .predicates()
                            .minor_span_nomination(nodes.map(|node| events.direction(node)))?;
                        let arc = NormalArc::from_homogeneous_span(&rays)?;
                        ExactRational::from_dyadic(metric.normal_arc_length(&arc)?).round()
                    })
                    .collect::<Result<Vec<_>>>()?;
                assign_longest_borders(&rows, world, &lengths, &mut owners);
            },
            CoverageOverlapRule::MinIndex => unreachable!("index assignment needs no metric"),
        }
    }
    drop((rows, winding, rules));
    partition_layouts(&topology, &owners, inputs.len())
        .into_iter()
        .zip(inputs)
        .enumerate()
        .map(|(row, (layout, input))| {
            original.emit_layout_filtered(
                layout,
                input.axes(),
                true,
                |source| source == row,
                context,
            )
        })
        .collect()
}

fn first_owners(rows: &RowSupport) -> impl Iterator<Item = Option<usize>> + '_ {
    rows.faces.iter().map(|&root| rows.sets.first(root))
}

/// With only one nonempty candidate set all candidates have the same support.
fn needs_overlap_ranking(rows: &RowSupport) -> bool {
    let mut overlap = false;
    let mut distinct = false;
    let mut first = None;
    for &root in &rows.faces {
        let members = rows.sets.count(root);
        if members == 0 {
            continue;
        }
        distinct |= *first.get_or_insert(root) != root;
        overlap |= members > 1;
        if distinct && overlap {
            return true;
        }
    }
    false
}

fn area_ranking(
    rows: &RowSupport,
    scores: &RegionScores<'_, impl super::scores::ScoreGeometry>,
    metric: &impl ChartMetric,
    overlap: CoverageOverlapRule,
) -> Result<RowRanking> {
    let areas = rows
        .boundaries
        .iter()
        .enumerate()
        .map(|(row, boundary)| scores.area(boundary, |face| rows.face(row, face), metric))
        .collect::<Result<Vec<_>>>()?;
    Ok(rows.sets.ranking_by(
        &areas,
        matches!(overlap, CoverageOverlapRule::MaxArea),
        f64::total_cmp,
    ))
}

fn require_valid_clean_members(valid: bool) -> Result<()> {
    if valid {
        Ok(())
    } else {
        Err(GeometryErrorKind::message(
            "coverage_clean requires individually valid spherical rows; repair invalid rows first",
        ))
    }
}

/// Canonical cells with source-row support and matching-interface diagnostics.
pub(crate) struct SphericalCoverage {
    cells: SphericalCells,
    rows: RowSupport,
    facts: facts::NativeCoverageFacts,
    /// Requested proximity could not be resolved within the numerical/work domain.
    proximity_unresolved: bool,
    /// Declared axes survive empty recipient rows and boundary-free Full rows.
    row_axes: Vec<CoordinateAxes>,
}

impl SphericalCoverage {
    /// Lend original coverage interfaces, including those dissolved by the union.
    ///
    /// The owner admits individual validity, disjoint interiors and matched
    /// interfaces before assigning either side its unique original row. Forward
    /// dart orientation is canonical; `[left, right]` follows that orientation.
    /// Transparent construction seams and spans with the same owner on both
    /// sides are omitted. Full and Empty have no fabricated boundary.
    pub(crate) fn interfaces(
        &self,
    ) -> Result<impl Iterator<Item = (super::SphericalSourceSpan<'_>, [Option<usize>; 2])> + '_>
    {
        self.require_valid_interfaces()?;
        Ok(
            (0..self.cells.world.span_atoms().len()).filter_map(move |span| {
                let dart = forward_dart(span);
                let owners = [dart, dart ^ 1].map(|dart| {
                    let face = self.cells.world.dart_at(dart as usize).face as usize;
                    self.rows.sets.first(self.rows.face_root(face))
                });
                (owners[0] != owners[1]).then_some((
                    super::SphericalSourceSpan {
                        cells: &self.cells,
                        dart,
                        #[cfg(test)]
                        constraint: true,
                        rows: Some(&self.rows),
                        recipient: None,
                    },
                    owners,
                ))
            }),
        )
    }

    /// Original recipient layouts over the same valid coverage, in row order.
    ///
    /// Shared interfaces survive in each incident row. The views keep canonical
    /// nodes and original source IDs and resolve attributes with a recipient ID.
    pub(crate) fn row_supports(&self) -> Result<Vec<super::SelectedSphericalSupport<'_>>> {
        self.require_valid_interfaces()?;
        let owners = self
            .rows
            .faces
            .iter()
            .map(|&root| self.rows.sets.first(root))
            .collect::<Vec<_>>();
        self.partition_supports(&owners, self.row_axes.len())
    }

    fn require_valid_interfaces(&self) -> Result<()> {
        if !self.is_valid() {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "coverage_simplify",
            }
            .into());
        }
        Ok(())
    }

    /// Borrow the occupied union on these same canonical cells and original rows.
    pub(crate) fn union_support(&self) -> super::SelectedSphericalSupport<'_> {
        super::SelectedSphericalSupport::union(&self.cells, &self.rows)
    }

    /// Derive component views from this owner's face labels in one graph pass.
    ///
    /// Labels name derived components, not original recipient/source rows.
    /// Connected-component discovery and publication remain coverage operations.
    pub(crate) fn partition_supports(
        &self,
        owners: &[Option<usize>],
        count: usize,
    ) -> Result<Vec<super::SelectedSphericalSupport<'_>>> {
        super::SelectedSphericalSupport::partition(&self.cells, &self.rows, owners, count)
    }

    /// Analyze polygonal rows; boundary-free Full still participates in overlap.
    pub(crate) fn build<S: Borrow<Shape>>(inputs: &[S], domain: TopologyDomain) -> Result<Self> {
        coverage::validate_polygonal_rows(inputs)?;
        let axes = inputs.iter().fold(CoordinateAxes::XY, |axes, input| {
            axes.union(input.borrow().axes())
        });
        let cells = SphericalCells::build(SourceCatalog::collect(
            domain,
            inputs.iter().map(Borrow::borrow),
            axes,
        )?)?;
        let rows = cells.row_support(false)?;
        let facts = encoded_facts(&cells, &rows)?;
        Ok(Self {
            cells,
            rows,
            facts,
            proximity_unresolved: false,
            row_axes: inputs.iter().map(|input| input.borrow().axes()).collect(),
        })
    }

    /// Individual validity, disjoint interiors and exactly matched interfaces.
    pub(crate) fn is_valid(&self) -> bool {
        !self.proximity_unresolved && self.facts.is_valid(&self.rows)
    }

    /// Publish only offending actual source boundary spans, never a Full marker.
    pub(crate) fn invalid_edges<M: ChartMetric>(
        &self,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        self.facts
            .by_row
            .iter()
            .map(|row| &row.invalid)
            .zip(&self.row_axes)
            .enumerate()
            .map(|(row, (spans, &axes))| {
                if spans.is_empty() {
                    return Ok(Shape::typed_empty(
                        crate::geometry::GeometryKind::LineString,
                        axes,
                    ));
                }
                self.cells.emit_layout(
                    SelectedLayout {
                        areal: ArealLayout::Empty,
                        lines: selected_lines(&self.cells, spans),
                        points: Vec::new(),
                    },
                    axes,
                    Some(row),
                    true,
                    context,
                )
            })
            .collect()
    }

    /// Assign existing covered regions by the requested overlap policy.
    ///
    /// Equal primary scores retain the lowest source row. Shared geometry is
    /// published once per recipient, with only its own eligible source records.
    pub(crate) fn clean<M: ChartMetric>(
        &self,
        overlap: CoverageOverlapRule,
        gap_width: f64,
        measurement: &coverage::CoverageMetricAccess<'_>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        require_valid_clean_members(self.facts.individually_valid)?;
        let candidates = &self.rows.faces;
        let has_overlaps = candidates
            .iter()
            .any(|&root| self.rows.sets.count(root) > 1);
        let first = candidates
            .iter()
            .find(|&&root| self.rows.sets.count(root) != 0);
        let distinct_supports = first.is_some_and(|first| {
            candidates
                .iter()
                .any(|root| root != first && self.rows.sets.count(*root) != 0)
        });
        let has_gap = candidates
            .iter()
            .any(|&root| self.rows.sets.count(root) == 0);
        let has_covered = candidates
            .iter()
            .any(|&root| self.rows.sets.count(root) != 0);
        let needs_metric = (gap_width > 0.0 && has_gap && has_covered)
            || has_overlaps
                && match overlap {
                    CoverageOverlapRule::MinIndex => false,
                    CoverageOverlapRule::LongestBorder => {
                        self.cells.source_spans().iter().any(|&source| source)
                    },
                    CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea => {
                        distinct_supports
                    },
                };
        let selected = if needs_metric {
            let crate::crs::ResolvedMetric::Geodesic(metric) = measurement()? else {
                return Err(GeometryErrorKind::message(
                    "spherical coverage requires physical measurement",
                ));
            };
            metric.ensure_measuring_surface()?;
            Some(metric)
        } else {
            None
        };
        let unit_metric = selected.map(crate::crs::GeodesicMetric::unit_surface);
        let metric = unit_metric.as_ref();
        let ranking = if has_overlaps
            && distinct_supports
            && matches!(
                overlap,
                CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea
            ) {
            Some(area_ranking(
                &self.rows,
                &RegionScores::new(&self.cells),
                metric.expect("ranking metric"),
                overlap,
            )?)
        } else {
            None
        };
        let lengths = if needs_metric
            && (matches!(overlap, CoverageOverlapRule::LongestBorder) || gap_width > 0.0)
        {
            Some(self.span_lengths(metric.expect("ranking metric"))?)
        } else {
            None
        };
        let mut owners: Vec<_> = first_owners(&self.rows).collect();
        if let Some(ranking) = ranking {
            for (owner, &root) in owners.iter_mut().zip(candidates) {
                *owner = ranking.winner(root);
            }
        } else if let Some(lengths) = &lengths
            && has_overlaps
            && matches!(overlap, CoverageOverlapRule::LongestBorder)
        {
            assign_longest_borders(&self.rows, &self.cells.world, lengths, &mut owners);
        }
        if gap_width > 0.0 && has_gap && has_covered {
            self.fill_gaps(
                &mut owners,
                gap_width / selected.expect("gap measurement").geodesic.a,
                metric.expect("gap measurement"),
                lengths.as_ref().expect("gap border lengths"),
            )?;
        }
        self.publish_owners(&owners, &self.row_axes, context)
    }

    fn publish_owners<M: ChartMetric>(
        &self,
        owners: &[Option<usize>],
        axes: &[CoordinateAxes],
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        self.cells
            .partition_layouts(owners, axes.len())
            .into_iter()
            .zip(axes)
            .enumerate()
            .map(|(row, (layout, &axes))| {
                self.cells
                    .emit_layout(layout, axes, Some(row), true, context)
            })
            .collect()
    }

    fn span_lengths(&self, metric: &impl ChartMetric) -> Result<Vec<f64>> {
        self.cells
            .world
            .span_atoms()
            .iter()
            .map(|&atom| {
                let AtomGeometry::Span(nodes) = self.cells.atoms.atom(atom as usize).geometry
                else {
                    unreachable!("world span")
                };
                let records = nodes.map(|node| {
                    let [x, y] = self.cells.admitted_site(node).coordinates;
                    Point::new_raw_xy(x, y)
                });
                let arc = NormalArc::from_admitted(self.cells.sources.spherical_frame(), &records)?;
                arc.map_or(Ok(0.0), |arc| {
                    ExactRational::from_dyadic(metric.normal_arc_length(&arc)?).round()
                })
            })
            .collect()
    }
}

/// Positive overlap-border totals for one connected set of candidate rows.
/// Reuse the dense roster while clearing only rows that accrued length.
struct OverlapBorders {
    totals: Vec<f64>,
    touched: Vec<usize>,
}

impl OverlapBorders {
    fn new(row_count: usize) -> Self {
        Self {
            totals: vec![0.0; row_count],
            touched: Vec::new(),
        }
    }

    /// Accumulate positive length for an active original row in face traversal order.
    #[expect(
        clippy::indexing_slicing,
        reason = "a changed row is issued by the support roster that sized the border column"
    )]
    fn add(&mut self, row: usize, length: f64) {
        debug_assert!(length > 0.0);
        let total = &mut self.totals[row];
        if *total == 0.0 {
            self.touched.push(row);
        }
        *total += length;
    }

    /// Choose the greatest total, preferring the first original row on ties, and clear the region.
    #[expect(
        clippy::indexing_slicing,
        reason = "the initial row and all touched rows belong to the same admitted original roster"
    )]
    fn take_owner(&mut self, mut owner: usize) -> usize {
        let mut best = self.totals[owner];
        for &row in &self.touched {
            let total = std::mem::replace(&mut self.totals[row], 0.0);
            let order = total.total_cmp(&best);
            if order.is_gt() || (order.is_eq() && row < owner) {
                owner = row;
                best = total;
            }
        }
        self.touched.clear();
        owner
    }
}

/// Rank edge-connected faces with the same extant source candidates.
/// `lengths` is in the semantic span namespace of `world`.
/// Leave initial first-row assignments intact outside overlaps.
fn assign_longest_borders(
    rows: &RowSupport,
    world: &super::world::WorldCells,
    lengths: &[f64],
    owners: &mut [Option<usize>],
) {
    let candidates = &rows.faces;
    let mut visited = vec![false; candidates.len()];
    let mut border = OverlapBorders::new(rows.sets.row_count());
    let mut faces = Vec::new();
    #[expect(
        clippy::indexing_slicing,
        reason = "the face dual and active seed roster name this same admitted face namespace"
    )]
    let mut visit = |face| !std::mem::replace(&mut visited[face], true);
    let dual = world.face_dual();
    for (seed, &group) in candidates.iter().enumerate() {
        if rows.sets.count(group) < 2 {
            continue;
        }
        let Some(owner) = rows.sets.first(group) else {
            continue;
        };
        if !visit(seed) {
            continue;
        }
        faces.push(seed);
        let mut cursor = 0;
        while let Some(&face) = faces.get(cursor) {
            for arc in dual.arcs_from(face) {
                let next = arc.to as usize;
                let outside = rows.face_root(next);
                if outside == group {
                    if visit(next) {
                        faces.push(next);
                    }
                } else {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "face dual arcs name semantic spans in the aligned length column"
                    )]
                    let length = lengths[arc.span];
                    if length > 0.0 {
                        rows.sets.changed_rows(group, outside, |row| {
                            if rows.sets.contains(group, row) {
                                border.add(row, length);
                            }
                        });
                    }
                }
            }
            cursor = cursor.wrapping_add(1);
        }
        let owner = border.take_owner(owner);
        for &face in &faces {
            #[expect(
                clippy::indexing_slicing,
                reason = "connected faces belong to the original owner roster issued by this face dual"
            )]
            let recipient = &mut owners[face];
            *recipient = Some(owner);
        }
        faces.clear();
    }
}
