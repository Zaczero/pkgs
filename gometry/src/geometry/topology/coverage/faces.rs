//! Selected-metric overlap ownership, followed by whole native Q gaps.
//!
//! Original row support owns candidate membership. One shared native locator
//! queries all uncovered component labels; source edges are never replayed.

use super::{GeographicCoverageAnalysis, GeographicCoverageFaceAssignment};
use crate::collections::{HashMap, try_hash_map};
use crate::crs::{ChartEdge, GeodesicMetric};
use crate::error::Result;
use crate::geographic::{ChartPole, RetainedChartDisplacement};
use crate::geometry::coverage::{
    CoverageOverlapRule, ScaledLength, ScaledLengthSum, longest_border_ranked_owner,
};
use crate::geometry::distance::selected_chart_gap_is_small;
use crate::geometry::graph::{CellTopology as _, FaceDual, coarsened_faces, forward_dart};
use crate::geometry::{
    Bounds, ChartMetric as _, GeometryErrorKind, NativeChartQuery, Point, coverage,
};
use crate::work::Work;

/// Retained chart metrics in the issued face, region and span domains.
struct FaceMetrics {
    regions: Vec<usize>,
    borders: Vec<HashMap<usize, ScaledLengthSum>>,
    lengths: Vec<ScaledLength>,
}

impl FaceMetrics {
    /// Read the boundary sums for one admitted face's coarsened region.
    #[expect(
        clippy::indexing_slicing,
        reason = "coarsening issues native face representatives, which index the aligned border census"
    )]
    fn borders_at(&self, face: usize) -> &HashMap<usize, ScaledLengthSum> {
        &self.borders[self.regions[face]]
    }
}

pub(super) fn retained_edge(
    analysis: &GeographicCoverageAnalysis,
    span: usize,
    work: &mut impl Work,
) -> Result<ChartEdge> {
    let drawing = analysis.diagnostic_drawing(work)?;
    let frame = analysis.topology.sources.frame;
    let use_ = drawing.dart(forward_dart(span));
    let ports = [use_.from_port, use_.to_port];
    let [start, end] = ports.map(|port| drawing.encoded_site(port).point());
    let endpoints = [start.x, end.x].map(|x| {
        frame
            .longitude()
            .canonicalize(x)
            .expect("encoded longitude")
    });
    let turns = i64::from(drawing.graph.longitude_turn(use_.to_port.0))
        .wrapping_sub(i64::from(drawing.graph.longitude_turn(use_.from_port.0)));
    ChartEdge::from_retained(
        start,
        end,
        frame,
        RetainedChartDisplacement::from_native_endpoints(endpoints, turns),
    )
}

fn q_face_metrics(
    analysis: &GeographicCoverageAnalysis,
    metric: &GeodesicMetric,
    work: &mut impl Work,
) -> Result<FaceMetrics> {
    let drawing = analysis.admitted_drawing()?;
    let support = analysis.admitted_support()?;
    let source = support
        .spans
        .iter()
        .map(|cell| support.sets.count(cell.boundary) != 0)
        .collect::<Vec<_>>();
    let regions = coarsened_faces(drawing, source.iter().copied());
    let mut borders = std::iter::repeat_with(try_hash_map)
        .take(drawing.face_count())
        .collect::<Result<Vec<_>>>()?;
    let mut lengths = Vec::with_capacity(drawing.span_count());
    for (span, (cell, &retained)) in support.spans.iter().zip(&source).enumerate() {
        work.charge_into_error(1)?;
        let length = if retained {
            ScaledLength::from_finite(
                metric.chart_edge_length_with_work(&retained_edge(analysis, span, work)?, work)?,
            )
        } else {
            ScaledLength::from_finite(0.0)
        };
        lengths.push(length);
        #[expect(
            clippy::indexing_slicing,
            reason = "the drawing issues the span's two native faces in this coarsening census"
        )]
        let [left, right] = drawing.span_faces(span).map(|face| regions[face as usize]);
        if left == right {
            continue;
        }
        for region in [left, right] {
            #[expect(
                clippy::indexing_slicing,
                reason = "each region is represented by a native face in the border census"
            )]
            let border = &mut borders[region];
            for row in support.sets.rows(cell.boundary) {
                border
                    .entry(row)
                    .or_insert_with(ScaledLengthSum::default)
                    .add(length);
            }
        }
    }
    Ok(FaceMetrics {
        regions,
        borders,
        lengths,
    })
}

fn overlap_owner(
    first: usize,
    rest: &[usize],
    areas: &[f64],
    rule: CoverageOverlapRule,
    borders: Option<&HashMap<usize, ScaledLengthSum>>,
) -> usize {
    match rule {
        CoverageOverlapRule::MinIndex => first,
        CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea => {
            let prefer_large = matches!(rule, CoverageOverlapRule::MaxArea);
            let mut best = first;
            #[expect(
                clippy::indexing_slicing,
                reason = "occupied support issues original row IDs; area ranking requires one area per row"
            )]
            let mut best_area = areas[first];
            for &row in rest {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "every overlap candidate is an original row in the admitted areas"
                )]
                let area = areas[row];
                let order = area.total_cmp(&best_area);
                if (if prefer_large {
                    order.is_gt()
                } else {
                    order.is_lt()
                }) || (order.is_eq() && row < best)
                {
                    best = row;
                    best_area = area;
                }
            }
            best
        },
        CoverageOverlapRule::LongestBorder => {
            let Some(borders) = borders else {
                return first;
            };
            longest_border_ranked_owner(
                std::iter::once(first)
                    .chain(rest.iter().copied())
                    .map(|row| (row, borders.get(&row).copied().unwrap_or_default().rank())),
                true,
            )
            .expect("overlap candidates")
        },
    }
}

impl GeographicCoverageAnalysis {
    /// Occupied faces differ in original candidate sets; area ranks can matter.
    pub(crate) fn has_distinct_occupied_supports(&self) -> bool {
        let super::CoverageArea::Admitted { support, .. } = &self.area else {
            return false;
        };
        let first = support
            .faces
            .iter()
            .find(|&&root| support.sets.count(root) != 0);
        first.is_some_and(|first| {
            support
                .faces
                .iter()
                .any(|root| root != first && support.sets.count(*root) != 0)
        })
    }

    /// Actual source boundaries exist to measure; Full markers are excluded.
    pub(crate) fn has_boundary_interfaces(&self) -> bool {
        let super::CoverageArea::Admitted { support, .. } = &self.area else {
            return false;
        };
        support
            .spans
            .iter()
            .any(|span| support.sets.count(span.boundary) != 0)
    }

    /// Both occupied and uncovered faces exist in this model domain.
    pub(crate) fn has_uncovered_neighbors(&self) -> bool {
        let super::CoverageArea::Admitted { support, .. } = &self.area else {
            return false;
        };
        support
            .faces
            .iter()
            .any(|&root| support.sets.count(root) != 0)
            && support
                .faces
                .iter()
                .any(|&root| support.sets.count(root) == 0)
    }

    pub(crate) fn has_overlapping_faces(&self) -> bool {
        let super::CoverageArea::Admitted { support, .. } = &self.area else {
            return false;
        };
        support
            .faces
            .iter()
            .any(|&rows| support.sets.count(rows) > 1)
    }

    /// Assign covered faces first; gap eligibility and recipients use that result.
    pub(crate) fn assign_cleaning_faces(
        &self,
        row_surface_areas: Option<&[f64]>,
        gap_width: f64,
        overlap_rule: CoverageOverlapRule,
        metric: Option<&GeodesicMetric>,
        work: &mut impl Work,
    ) -> Result<GeographicCoverageFaceAssignment> {
        if !self.individually_valid() {
            return Err(GeometryErrorKind::message(
                "coverage_clean requires individually valid rows; repair invalid rows first",
            ));
        }
        // Original public width is finite. Normalizing by an extreme finite
        // sphere radius can produce positive infinity, which admits every gap.
        if gap_width.is_nan() || gap_width < 0.0 {
            return Err(GeometryErrorKind::NonNegativeFinite("gap_width", gap_width).into());
        }
        if row_surface_areas.is_some_and(|areas| areas.len() != self.topology.sources.row_count) {
            return Err(GeometryErrorKind::message(
                "coverage ranking areas do not match original rows",
            ));
        }
        let overlaps = self.has_overlapping_faces();
        let distinct = self.has_distinct_occupied_supports();
        if overlaps
            && distinct
            && row_surface_areas.is_none()
            && matches!(
                overlap_rule,
                CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea
            )
        {
            return Err(GeometryErrorKind::message(
                "geographic area ranking is missing original member areas",
            ));
        }
        let needs_gaps = gap_width > 0.0 && self.has_uncovered_neighbors();
        let metrics = if needs_gaps
            || overlaps
                && self.has_boundary_interfaces()
                && matches!(overlap_rule, CoverageOverlapRule::LongestBorder)
        {
            Some(q_face_metrics(
                self,
                metric.ok_or_else(|| {
                    GeometryErrorKind::message(
                        "geographic coverage comparison requires its selected metric",
                    )
                })?,
                work,
            )?)
        } else {
            None
        };
        let support = self.admitted_support()?;
        let mut owners = Vec::with_capacity(support.faces.len());
        let mut candidates = Vec::new();
        for (face, &rows) in support.faces.iter().enumerate() {
            work.charge_into_error(1)?;
            candidates.clear();
            candidates.extend(support.sets.rows(rows));
            owners.push(match candidates.as_slice() {
                [] => None,
                [only] => Some(*only),
                [first, ..]
                    if !distinct
                        && matches!(
                            overlap_rule,
                            CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea
                        ) =>
                {
                    Some(*first)
                },
                [first, rest @ ..] => Some(overlap_owner(
                    *first,
                    rest,
                    row_surface_areas.unwrap_or_default(),
                    overlap_rule,
                    metrics.as_ref().map(|all| all.borders_at(face)),
                )),
            });
        }
        if needs_gaps {
            self.fill_cleaning_gaps(
                &mut owners,
                gap_width,
                metric.expect("gap metric"),
                &metrics.as_ref().expect("gap borders").lengths,
                work,
            )?;
        }
        Ok(GeographicCoverageFaceAssignment { owners })
    }

    fn fill_cleaning_gaps(
        &self,
        owners: &mut [Option<usize>],
        width: f64,
        metric: &GeodesicMetric,
        lengths: &[ScaledLength],
        work: &mut impl Work,
    ) -> Result<()> {
        let drawing = self.admitted_drawing()?;
        let support = self.admitted_support()?;
        let dual = FaceDual::from_topology(drawing);
        let blocked = |span: usize| support.any_span(span);
        let coverage::GapComponents {
            labels,
            faces: components,
        } = coverage::uncovered_components(support, &dual);
        let query = NativeChartQuery::borrow(&self.topology, drawing, support)?;
        let frame = self.topology.sources.frame;
        let cut = drawing.chart_cut_longitude()?;
        let mut additions = Vec::new();
        for (label, faces) in components.into_iter().enumerate() {
            work.charge_into_error(1)?;
            let mut borders: HashMap<usize, ScaledLengthSum> = try_hash_map()?;
            let mut spans = Vec::new();
            for &face in &faces {
                for arc in dual.arcs_from(face) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the admitted dual issues native face neighbors in the ownership census"
                    )]
                    let neighbor = owners[arc.to as usize];
                    if let Some(row) = neighbor {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the dual arc's span names the aligned retained chart metric"
                        )]
                        let length = lengths[arc.span];
                        borders.entry(row).or_default().add(length);
                    }
                    if blocked(arc.span) {
                        spans.push(arc.span);
                    }
                }
            }
            let recipient = longest_border_ranked_owner(
                borders.into_iter().map(|(row, value)| (row, value.rank())),
                false,
            );
            let Some(recipient) = recipient else { continue };
            spans.sort_unstable();
            spans.dedup();
            let mut low = f64::INFINITY;
            let mut high = f64::NEG_INFINITY;
            let mut edges = Vec::with_capacity(spans.len());
            let mut native = Vec::with_capacity(spans.len());
            for span in spans {
                let use_ = drawing.dart(forward_dart(span));
                let points = [use_.from_port, use_.to_port].map(|port| &drawing.port(port).point);
                for point in points {
                    let y = point.y.round()?;
                    low = low.min(y);
                    high = high.max(y);
                }
                native.push(points.map(|point| [point.x.clone(), point.y.clone()]));
                edges.push(retained_edge(self, span, work)?);
            }
            let selected = |face: u32| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the native chart query and gap labels refer to the same admitted faces"
                )]
                let component = labels[face as usize];
                component == Some(label)
            };
            for pole in [ChartPole::North, ChartPole::South] {
                let y = frame.chart_pole_latitude(pole);
                if query.covers_face_selection(Point::new_raw_xy(cut, y), selected)? {
                    low = low.min(y);
                    high = high.max(y);
                }
            }
            if edges.is_empty() {
                continue;
            }
            let bounds = Bounds::new_raw(
                cut.next_down(),
                low,
                (cut + frame.longitude().period()).next_up(),
                high,
            );
            if selected_chart_gap_is_small(edges, native, bounds, width, metric, |point| {
                query.covers_face_selection(point, selected)
            })? {
                additions.push((faces, recipient));
            }
        }
        for (faces, recipient) in additions {
            for face in faces {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the accepted gap lists faces from the same ownership census"
                )]
                let owner = &mut owners[face];
                *owner = Some(recipient);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn face_rows(&self) -> Vec<Vec<usize>> {
        let support = self.admitted_support().expect("valid coverage faces");
        support
            .faces
            .iter()
            .map(|&rows| support.sets.rows(rows).collect())
            .collect()
    }
}
