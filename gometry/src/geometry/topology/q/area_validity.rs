//! Row-scoped validity evidence retained by the canonical occupancy sweep.
//!
//! Rejected source regions have raw incidence and diagnostics, never guessed
//! areal membership. Polygon runs describe connected phases of the shared dual
//! walk; connectivity joins those phases without a polygon-by-face table.
//! The interval tree only nominates runs at existing face-preorder positions;
//! the original winding transitions remain the membership authority.

use std::collections::BTreeSet;

use super::{
    ChartSpanId, ExactGeographicChartInventory, FaceOccupancyState, GlobalFaceRowLocations,
    GlobalFaceRowProducts, GlobalFaceTopology, QuotientFaces, RingFaceRule, SourcePolygonId,
    SourceRegionIssue, SourceRingId, SourceRowId,
};

/// Every source row is either admitted or retains all of its rejected rings.
pub(super) enum RegionRules {
    /// Every ring has a selected-region interpretation.
    Admitted(Vec<RingFaceRule>),
    /// Missing rules belong to diagnosed rows, not empty regions.
    Partial {
        rings: Vec<Option<RingFaceRule>>,
        rejected: Vec<Vec<SourceRegionIssue>>,
    },
}

/// Complete rejection evidence and the rows whose support was actually admitted.
#[derive(Debug)]
pub(super) struct RejectedRegions {
    pub(super) issues: Box<[SourceRegionIssue]>,
    known_rows: Box<[bool]>,
    /// Individual admitted ring interpretations, including rings in a rejected row.
    pub(super) ring_rules: Box<[Option<RingFaceRule>]>,
}

impl RejectedRegions {
    pub(super) fn row_is_known(&self, row: SourceRowId) -> bool {
        self.known_rows
            .get(row.0 as usize)
            .copied()
            .unwrap_or(false)
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "source row, polygon and ring IDs belong to the same admitted inventory"
)]
impl RegionRules {
    pub(super) fn new(
        sources: &ExactGeographicChartInventory,
        rules: Vec<std::result::Result<RingFaceRule, SourceRegionIssue>>,
    ) -> Self {
        if rules.iter().all(std::result::Result::is_ok) {
            return Self::Admitted(
                rules
                    .into_iter()
                    .map(|rule| rule.expect("admitted ring"))
                    .collect(),
            );
        }
        let mut rejected = vec![Vec::new(); sources.row_count];
        for issue in rules.iter().filter_map(|rule| rule.as_ref().err()) {
            let ring = sources.active_ring(issue.ring);
            let row = sources.polygons[ring.polygon.0 as usize].row.0 as usize;
            rejected[row].push(*issue);
        }
        let rings = rules.into_iter().map(std::result::Result::ok).collect();
        Self::Partial { rings, rejected }
    }

    pub(super) const fn admitted(rules: Vec<RingFaceRule>) -> Self {
        Self::Admitted(rules)
    }

    pub(super) fn row_is_admitted(&self, row: SourceRowId) -> bool {
        match self {
            Self::Admitted(_) => true,
            Self::Partial { rejected, .. } => rejected[row.0 as usize].is_empty(),
        }
    }

    pub(super) fn contains(&self, ring: usize, winding: i64) -> Option<bool> {
        match self {
            Self::Admitted(rings) => Some(rings[ring].contains(winding)),
            Self::Partial { rings, .. } => rings[ring].map(|rule| rule.contains(winding)),
        }
    }

    pub(super) fn into_admitted(self) -> std::result::Result<Vec<RingFaceRule>, RejectedRegions> {
        match self {
            Self::Admitted(rings) => Ok(rings),
            Self::Partial { rings, rejected } => {
                let known_rows = rejected.iter().map(Vec::is_empty).collect();
                let mut issues = rejected.into_iter().flatten().collect::<Vec<_>>();
                // Preserve the ordinary owner's trace-before-cover precedence,
                // retaining every later rejection rather than short-circuiting.
                issues.sort_unstable_by_key(|issue| (issue.reason, issue.ring));
                Err(RejectedRegions {
                    issues: issues.into_boxed_slice(),
                    known_rows,
                    ring_rules: rings.into_boxed_slice(),
                })
            },
        }
    }
}

/// Polygon-local evidence, independent of other rows occupying the same face.
#[derive(Debug)]
pub(super) struct AreaValidity {
    /// Lower-dimensional directed source rings identified during admission.
    pub(super) collapsed_rings: Box<[SourceRingId]>,
    /// Genuine admitted seam-side occurrences, also available after another row rejects.
    pub(super) seam_owner_sides: Box<[super::SeamOwnerSide]>,
    /// Lowest offending hole ID for each original polygon over all visited faces.
    pub(super) outside_holes: Vec<Option<SourceRingId>>,
    /// Lowest simultaneous pair of holes for each original polygon.
    pub(super) hole_overlaps: Vec<Option<(SourceRingId, SourceRingId)>>,
    /// Lowest overlapping polygon pair within each original row.
    pub(super) polygon_overlaps: Vec<Option<(SourcePolygonId, SourcePolygonId)>>,
    /// First genuine boundary span witnessing each disconnected polygon.
    pub(super) disconnected: Vec<Option<ChartSpanId>>,
}

impl AreaValidity {
    pub(super) fn new(
        sources: &ExactGeographicChartInventory,
        domains: &[super::RingSourceDomain],
    ) -> Self {
        Self {
            collapsed_rings: sources
                .rings
                .iter()
                .zip(domains)
                .filter_map(|(ring, domain)| {
                    matches!(domain, super::RingSourceDomain::Collapsed).then_some(ring.id)
                })
                .collect(),
            seam_owner_sides: Box::new([]),
            outside_holes: vec![None; sources.polygons.len()],
            hole_overlaps: vec![None; sources.polygons.len()],
            polygon_overlaps: vec![None; sources.row_count],
            disconnected: vec![None; sources.polygons.len()],
        }
    }
}

/// Selected area is available only after every original source region is admitted.
#[derive(Debug)]
pub(super) enum AreaState {
    /// Known selected support and validity evidence share one source interpretation.
    Admitted {
        support: GlobalFaceRowProducts,
        validity: AreaValidity,
    },
    /// Raw quotient incidence remains usable; selected-area access must reject.
    Rejected {
        rejected: RejectedRegions,
        known: GlobalFaceRowLocations,
        validity: AreaValidity,
    },
}

impl AreaState {
    pub(super) const fn validity(&self) -> &AreaValidity {
        match self {
            Self::Admitted { validity, .. } | Self::Rejected { validity, .. } => validity,
        }
    }

    pub(super) fn rejections(&self) -> &[SourceRegionIssue] {
        match self {
            Self::Admitted { .. } => &[],
            Self::Rejected { rejected, .. } => &rejected.issues,
        }
    }

    /// This is diagnostic-only partial support; callers must retain the row guard.
    pub(super) fn known_locations(&self) -> &GlobalFaceRowLocations {
        match self {
            Self::Admitted { support, .. } => support,
            Self::Rejected { known, .. } => known,
        }
    }

    pub(super) fn row_is_known(&self, row: SourceRowId) -> bool {
        match self {
            Self::Admitted { .. } => true,
            Self::Rejected { rejected, .. } => rejected.row_is_known(row),
        }
    }
}

impl crate::HeapSize for AreaState {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the already-owned diagnostic and support buffers as an estimate"
    )]
    fn heap_bytes(&self) -> usize {
        let validity = self.validity();
        let evidence = std::mem::size_of_val(&*validity.collapsed_rings)
            + validity.seam_owner_sides.len() * std::mem::size_of::<super::SeamOwnerSide>()
            + validity.outside_holes.capacity() * std::mem::size_of::<Option<SourceRingId>>()
            + validity.hole_overlaps.capacity()
                * std::mem::size_of::<Option<(SourceRingId, SourceRingId)>>()
            + validity.polygon_overlaps.capacity()
                * std::mem::size_of::<Option<(SourcePolygonId, SourcePolygonId)>>()
            + validity.disconnected.capacity() * std::mem::size_of::<Option<ChartSpanId>>();
        evidence
            + match self {
                Self::Admitted { support, .. } => crate::HeapSize::heap_bytes(support),
                Self::Rejected {
                    rejected, known, ..
                } => {
                    std::mem::size_of_val(&*rejected.issues)
                        + std::mem::size_of_val(&*rejected.known_rows)
                        + std::mem::size_of_val(&*rejected.ring_rules)
                        + crate::HeapSize::heap_bytes(known)
                },
            }
    }
}

/// One continuous occupied phase of a polygon during the reversible face walk.
struct PolygonRun {
    polygon: SourcePolygonId,
    interval: [usize; 2],
}

/// Sparse polygon phases and issue extrema accumulated during one dual walk.
pub(super) struct ValiditySweep {
    evidence: AreaValidity,
    starts: Vec<Option<usize>>,
    runs: Vec<PolygonRun>,
    dirty: Vec<usize>,
    marked: Vec<bool>,
}

#[expect(
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "admitted polygon/face IDs index their own inventory; prefix counts and interval arithmetic stay within the already-owned run and face arrays"
)]
impl ValiditySweep {
    pub(super) fn new(
        sources: &ExactGeographicChartInventory,
        domains: &[super::RingSourceDomain],
        active: &BTreeSet<(SourceRowId, SourcePolygonId)>,
    ) -> Self {
        let count = sources.polygons.len();
        let mut starts = vec![None; count];
        for &(_, polygon) in active {
            starts[polygon.0 as usize] = Some(0);
        }
        Self {
            evidence: AreaValidity::new(sources, domains),
            starts,
            runs: Vec::new(),
            dirty: (0..count).collect(),
            marked: vec![true; count],
        }
    }

    pub(super) fn change(
        &mut self,
        polygon: SourcePolygonId,
        before: bool,
        after: bool,
        cursor: usize,
    ) {
        let index = polygon.0 as usize;
        if !self.marked[index] {
            self.marked[index] = true;
            self.dirty.push(index);
        }
        if before == after {
            return;
        }
        if let Some(start) = self.starts[index].take()
            && start < cursor
        {
            self.runs.push(PolygonRun {
                polygon,
                interval: [start, cursor],
            });
        }
        if after {
            self.starts[index] = Some(cursor);
        }
    }

    pub(super) fn record(
        &mut self,
        state: &FaceOccupancyState,
        sources: &ExactGeographicChartInventory,
    ) {
        for polygon in self.dirty.drain(..) {
            self.marked[polygon] = false;
            let id = SourcePolygonId(u32::try_from(polygon).expect("admitted polygon"));
            let row = sources.polygons[polygon].row;
            if !state.rules.row_is_admitted(row) {
                continue;
            }
            let mut holes = state
                .active_holes
                .range((id, SourceRingId(0))..=(id, SourceRingId(u32::MAX)))
                .map(|&(_, ring)| ring);
            let [shell_count, hole_count] = state.polygon_counts(polygon);
            if shell_count == 0 && hole_count != 0 {
                let ring = holes.next().expect("active hole count");
                let previous = &mut self.evidence.outside_holes[polygon];
                *previous = Some(previous.map_or(ring, |previous| previous.min(ring)));
            }
            if hole_count >= 2 {
                let mut holes = state
                    .active_holes
                    .range((id, SourceRingId(0))..=(id, SourceRingId(u32::MAX)))
                    .map(|&(_, ring)| ring);
                let pair = (
                    holes.next().expect("first hole"),
                    holes.next().expect("second hole"),
                );
                let previous = &mut self.evidence.hole_overlaps[polygon];
                *previous = Some(previous.map_or(pair, |previous| previous.min(pair)));
            }
            if state.row_polygon_count(row.0 as usize) >= 2 {
                let mut polygons = state
                    .active_polygons
                    .range((row, SourcePolygonId(0))..=(row, SourcePolygonId(u32::MAX)))
                    .map(|&(_, polygon)| polygon);
                let pair = (
                    polygons.next().expect("first polygon"),
                    polygons.next().expect("second polygon"),
                );
                let previous = &mut self.evidence.polygon_overlaps[row.0 as usize];
                *previous = Some(previous.map_or(pair, |previous| previous.min(pair)));
            }
        }
    }

    pub(super) fn finish(
        mut self,
        cursor: usize,
        order: &[usize],
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        global: &GlobalFaceTopology,
    ) -> AreaValidity {
        for (polygon, start) in self.starts.into_iter().enumerate() {
            if let Some(start) = start
                && start < cursor
            {
                self.runs.push(PolygonRun {
                    polygon: SourcePolygonId(u32::try_from(polygon).expect("admitted polygon")),
                    interval: [start, cursor],
                });
            }
        }
        self.runs
            .sort_unstable_by_key(|run| (run.polygon, run.interval));
        let mut offsets = vec![0_usize; sources.polygons.len().wrapping_add(1)];
        for run in &self.runs {
            offsets[(run.polygon.0 as usize).wrapping_add(1)] += 1;
        }
        let mut total = 0;
        for offset in &mut offsets {
            total += *offset;
            *offset = total;
        }
        // Each polygon owns a contiguous run slice in the sorted table. Keep
        // the original run IDs when lending that slice to the tree consumers.
        let run_range = |polygon: usize| offsets[polygon]..offsets[polygon + 1];
        // A run is connected through the traversal tree while its polygon stays
        // occupied. Only non-tree joins between distinct runs require work.
        let entry = |index, run: &PolygonRun| {
            let position = run
                .interval
                .map(|value| i64::try_from(value).expect("face order fits i64"));
            rstar::primitives::GeomWithData::new(
                rstar::primitives::Rectangle::from_corners(position, position),
                index,
            )
        };
        let candidates = self
            .runs
            .iter()
            .enumerate()
            .filter(|(_, run)| {
                let polygon = run.polygon.0 as usize;
                run_range(polygon).len() > 1
                    && self.evidence.polygon_overlaps[sources.polygons[polygon].row.0 as usize]
                        .is_none()
            })
            .map(|(index, run)| entry(index, run))
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return self.evidence;
        }
        let mut components = super::UnionFind::new(self.runs.len());
        let mut remaining = offsets
            .array_windows()
            .map(|&[start, end]| end - start)
            .collect::<Vec<_>>();
        let mut candidates = crate::geometry::BulkRTree::bulk_load_with_params(candidates);
        let find = |polygon: usize, face: usize| {
            let range = run_range(polygon);
            let runs = &self.runs[range.clone()];
            let at = runs.partition_point(|run| run.interval[0] <= face);
            let at = at.checked_sub(1)?;
            let run = &runs[at];
            (face < run.interval[1]).then(|| range.start + at)
        };
        let mut resolved = Vec::new();
        for faces in global.span_global_faces.iter().flatten() {
            let [left, right] = faces.map(|face| order[face.0 as usize]);
            if left == right {
                continue;
            }
            let (low, high) = (left.min(right), left.max(right));
            let low = i64::try_from(low).expect("admitted face order fits i64");
            let high = i64::try_from(high).expect("admitted face order fits i64");
            // Start <= low < end <= high nominates only phases that contain
            // one face but cannot already contain the other. Point stabbing
            // would revisit every enclosing polygon on unrelated edges.
            let window = rstar::AABB::from_corners([0, low + 1], [low, high]);
            for candidate in candidates.locate_in_envelope_intersecting(window) {
                let first = candidate.data;
                let polygon = self.runs[first].polygon.0 as usize;
                if let Some(second) = find(polygon, usize::try_from(high).expect("face order"))
                    && components.find(first) != components.find(second)
                {
                    components.union(first, second);
                    remaining[polygon] -= 1;
                    if remaining[polygon] == 1 {
                        resolved.push(polygon);
                    }
                }
            }
            // Joins cannot disconnect a polygon. Once complete, retire all of
            // its nominations rather than repeatedly visiting enclosing runs.
            for &polygon in &resolved {
                let range = run_range(polygon);
                for (index, run) in range.clone().zip(&self.runs[range]) {
                    candidates
                        .remove(&entry(index, run))
                        .expect("live polygon run");
                }
            }
            resolved.clear();
        }
        for (span, faces) in topology.spans.iter().zip(&global.span_global_faces) {
            let Some(faces) = faces else { continue };
            for owner in &span.owners {
                let super::SourceEdgeKind::Ring { polygon, .. } =
                    sources.active_edge(owner.source_edge).kind
                else {
                    continue;
                };
                let polygon = polygon.0 as usize;
                if remaining[polygon] > 1
                    && self.evidence.disconnected[polygon].is_none()
                    && self.evidence.polygon_overlaps[sources.polygons[polygon].row.0 as usize]
                        .is_none()
                {
                    let left = find(polygon, order[faces[0].0 as usize]);
                    let right = find(polygon, order[faces[1].0 as usize]);
                    if left.is_some() != right.is_some() {
                        self.evidence.disconnected[polygon] = Some(span.id);
                    }
                }
            }
        }
        self.evidence
    }
}
