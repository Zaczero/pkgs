//! Covered-face ownership followed by whole uncovered-component assignment.
//!
//! Encoded cells own incidence and native coordinates. Measurement is resolved
//! only for requested comparisons; original source records remain independent.

use super::{Result, RetainedDrawing};
use crate::crs::ResolvedMetric;
use crate::geometry::area::exact_shape_area;
use crate::geometry::coverage::{
    self, CoverageMetricAccess, ScaledLength, ScaledLengthSum, scaled_point_distance,
};
use crate::geometry::graph::row_sets::RowSet;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::{ArealLayout, CellTopology as _, FaceDual, selected_areal_layout};
use crate::geometry::{ChartMetric as _, CoverageOverlapRule, distance};

/// Sparse-reset border scores shared by overlap and gap ownership.
struct BorderScores {
    values: Vec<ScaledLengthSum>,
    touched: Vec<usize>,
}

impl BorderScores {
    fn new(rows: usize) -> Self {
        Self {
            values: vec![ScaledLengthSum::default(); rows],
            touched: Vec::new(),
        }
    }

    fn clear(&mut self) {
        for row in self.touched.drain(..) {
            #[expect(
                clippy::indexing_slicing,
                reason = "score additions record only slots of this same census"
            )]
            let slot = &mut self.values[row];
            *slot = ScaledLengthSum::default();
        }
    }

    fn add(&mut self, row: usize, length: ScaledLength) {
        if !length.is_positive() {
            return;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "score inputs name original rows of the arena that sizes this census"
        )]
        let slot = &mut self.values[row];
        if !slot.rank().is_positive() {
            self.touched.push(row);
        }
        slot.add(length);
    }

    fn winner(&self, candidates: impl Iterator<Item = usize>) -> Option<usize> {
        #[expect(
            clippy::indexing_slicing,
            reason = "eligible rows come from this score census or its source membership arena"
        )]
        let rank = |row: usize| (row, self.values[row].rank());
        coverage::longest_border_ranked_owner(candidates.map(rank), true)
    }
}

impl RetainedDrawing {
    /// Assign overlaps before deriving gap neighbors. All score ties use row order.
    pub(in crate::geometry::overlay::exact_partition) fn coverage_owners(
        &self,
        rows: &RowSupport,
        shapes: &[crate::geometry::Shape],
        gap_width: f64,
        overlap: CoverageOverlapRule,
        measurement: &CoverageMetricAccess<'_>,
    ) -> Result<Vec<Option<usize>>> {
        let cells = &self.cells;
        let arcs = FaceDual::from_topology(cells);
        let has_overlaps = rows.faces.iter().any(|&root| rows.sets.count(root) > 1);
        let area_rule = matches!(
            overlap,
            CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea
        );
        let first = rows.faces.iter().find(|&&root| rows.sets.count(root) != 0);
        let distinct = first.is_some_and(|first| {
            rows.faces
                .iter()
                .any(|root| root != first && rows.sets.count(*root) != 0)
        });
        // Ownership preserves occupied support. Discover its complement before
        // requesting measurement, so an exterior-only gap needs no metric.
        let gaps = (gap_width > 0.0)
            .then(|| coverage::uncovered_components(rows, &arcs))
            .and_then(|gaps| {
                let exterior = gaps.labels.first().copied().flatten();
                (gaps.faces.len() > usize::from(exterior.is_some())).then_some((gaps, exterior))
            });
        let has_gaps = gaps.is_some();
        let needs_metric = has_gaps
            || has_overlaps
                && (matches!(overlap, CoverageOverlapRule::LongestBorder) || area_rule && distinct);
        let selected = needs_metric.then(measurement).transpose()?;
        // Common positive metric scale cannot change ranking. Normalize physical
        // comparisons before multiplying finite lengths or areas by huge radii.
        let metric = selected.map(|selected| match selected {
            ResolvedMetric::Planar { to_metre } => ResolvedMetric::Planar {
                to_metre: *to_metre,
            },
            ResolvedMetric::Geodesic(metric) => ResolvedMetric::Geodesic(metric.unit_surface()),
        });
        let ranking = if has_overlaps && area_rule && distinct {
            let maximize = matches!(overlap, CoverageOverlapRule::MaxArea);
            let metric = metric.as_ref().expect("area ranking requested measurement");
            Some(match metric {
                ResolvedMetric::Planar { .. } => {
                    let areas = shapes
                        .iter()
                        .map(exact_shape_area)
                        .collect::<Result<Vec<_>>>()?;
                    rows.sets
                        .ranking_by(&areas, maximize, crate::geometry::ExactDyadic::cmp)
                },
                ResolvedMetric::Geodesic(metric) => {
                    let areas = shapes
                        .iter()
                        .map(|shape| {
                            crate::crs::planar_geographic_shape_area(metric, shape, metric.frame)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    rows.sets.ranking_by(&areas, maximize, f64::total_cmp)
                },
            })
        } else {
            None
        };
        let lengths = (has_gaps
            || has_overlaps && matches!(overlap, CoverageOverlapRule::LongestBorder))
        .then(|| {
            (0..cells.span_count())
                .map(|span| {
                    let [a, b] = cells.span_nodes(span).map(|node| cells.graph.site_xy(node));
                    match metric
                        .as_ref()
                        .expect("border ranking requested measurement")
                    {
                        ResolvedMetric::Planar { .. } => Ok(scaled_point_distance(a, b)),
                        ResolvedMetric::Geodesic(metric) => {
                            let points = [a.point(), b.point()];
                            ScaledLength::from_dyadic(metric.literal_path_length(
                                crate::geographic::PlanarGeographicPath::from_admitted(
                                    metric.frame,
                                    &points,
                                ),
                            )?)
                        },
                    }
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;
        #[expect(
            clippy::indexing_slicing,
            reason = "dual arc span IDs name the same native census as the measured lengths"
        )]
        let border_length =
            |span: usize| lengths.as_ref().expect("ranked borders were measured")[span];
        let mut scores = BorderScores::new(rows.sets.row_count());
        let mut owners = vec![None; cells.face_count()];
        for (face, owner) in owners.iter_mut().enumerate().skip(1) {
            let root = rows.face_root(face);
            if rows.sets.count(root) <= 1
                || matches!(overlap, CoverageOverlapRule::MinIndex)
                || area_rule && !distinct
            {
                *owner = rows.sets.first(root);
            } else if let Some(ranking) = &ranking {
                *owner = ranking.winner(root);
            } else {
                scores.clear();
                for arc in arcs.arcs_from(face) {
                    rows.sets.changed_rows(
                        RowSet::EMPTY,
                        rows.span_rows(arc.span).boundary,
                        |row| scores.add(row, border_length(arc.span)),
                    );
                }
                *owner = scores.winner(rows.sets.rows(root));
            }
        }
        let Some((
            coverage::GapComponents {
                mut labels,
                faces: components,
            },
            exterior,
        )) = gaps
        else {
            return Ok(owners);
        };
        // The entire unbounded component is ineligible, not just face zero.
        for label in &mut labels {
            if *label == exterior {
                *label = None;
            }
        }
        let layout = selected_areal_layout(cells, &labels);
        let mut cycles = std::iter::repeat_with(Vec::new)
            .take(components.len())
            .collect::<Vec<_>>();
        if let ArealLayout::Boundaries(walks) = layout.areal {
            for (face, walk) in walks {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the layout emits a selected face whose settled label names this component"
                )]
                let rings = &mut cycles[labels[face].expect("selected bounded gap")];
                rings.push(
                    walk.nodes(cells)
                        .take(walk.darts().len())
                        .map(|node| cells.graph.site_xy(node))
                        .collect(),
                );
            }
        }
        let width = match selected.expect("gap measurement") {
            ResolvedMetric::Planar { .. } => gap_width,
            ResolvedMetric::Geodesic(metric) => gap_width / metric.geodesic.a,
        };
        let mut additions = Vec::new();
        for (faces, cycles) in components.into_iter().zip(cycles) {
            if cycles.is_empty() {
                continue;
            }
            scores.clear();
            for &face in &faces {
                for arc in arcs.arcs_from(face) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the dual issues face IDs in this same owner column"
                    )]
                    let neighbor = owners[arc.to as usize];
                    if let Some(row) = neighbor {
                        scores.add(row, border_length(arc.span));
                    }
                }
            }
            let Some(recipient) = scores.winner(scores.touched.iter().copied()) else {
                continue;
            };
            let small = match metric.as_ref().expect("gap measurement") {
                ResolvedMetric::Planar { to_metre } => {
                    distance::selected_gap_is_small(cycles, width, to_metre.get())?
                },
                ResolvedMetric::Geodesic(metric) => {
                    distance::selected_literal_gap_is_small(cycles, width, metric)?
                },
            };
            if small {
                additions.push((faces, recipient));
            }
        }
        for (faces, recipient) in additions {
            for face in faces {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "gap members name faces of the same native owner column"
                )]
                let owner = &mut owners[face];
                *owner = Some(recipient);
            }
        }
        Ok(owners)
    }
}
