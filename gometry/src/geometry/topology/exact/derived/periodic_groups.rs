//! Certify ordered periodic words with original crossings and confined shared runs.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use super::super::{ExactQuotientKey, ExactSpanOwner, QuotientNodeId, SourceEdgeKind, SourceRowId};
use super::{
    ExactChartPoint, ExactGeographicChartInventory, ExactRational, NodedExactChart, Result,
    SourceEdgeId, Work,
};
use crate::geometry::segments::ordering::try_sort_by_with_work;

/// Exact witness for both incident gaps of an original signed occurrence.
pub(in crate::geometry::topology) struct PeriodicGapSample {
    pub source: SourceEdgeId,
    pub lift: i64,
    pub clock: ExactRational,
    pub longitude: ExactRational,
    /// Always ordered south, north, independently of traversal direction.
    pub gaps: [usize; 2],
}

/// Connected open gaps on the complete signed refinement. Equal row sets
/// are not identified unless a positive opening joins their sectors.
pub(in crate::geometry::topology) struct PeriodicGroups {
    pub rows: Vec<Vec<SourceRowId>>,
    pub samples: Vec<PeriodicGapSample>,
}

/// Drawn heights and the original clock of the same signed ring occurrence.
struct DrawnSection {
    heights: [ExactRational; 2],
    source: SourceEdgeId,
    lift: i64,
    clock: ExactRational,
}

/// A ring slot is always in the issuing section roster's original ring order.
#[expect(
    clippy::indexing_slicing,
    reason = "these ring IDs are issued by the identical signed roster"
)]
const fn ring_slot<T>(rows: &[T], ring: usize) -> &T {
    &rows[ring]
}

/// A source edge owns exactly its pair of authored endpoints.
#[expect(
    clippy::indexing_slicing,
    reason = "authored endpoints share the issuing inventory's active edge order"
)]
const fn source_endpoints(
    endpoints: &[[ExactChartPoint; 2]],
    edge: SourceEdgeId,
) -> &[ExactChartPoint; 2] {
    &endpoints[edge.0 as usize]
}

fn compare_heights(
    [left_west, left_east]: &[ExactRational; 2],
    [right_west, right_east]: &[ExactRational; 2],
    work: &mut impl Work,
) -> Result<[Ordering; 2]> {
    Ok([
        left_west.try_cmp_with_work(right_west, work)?,
        left_east.try_cmp_with_work(right_east, work)?,
    ])
}

/// One gap keeps its original representative and eventual emitted ID.
struct GapSeal {
    representative: usize,
    output: Option<usize>,
}

/// Finalize the original gap roster without expanding its per-column rows.
struct GapPublication {
    rows: Vec<Vec<SourceRowId>>,
    seals: Vec<GapSeal>,
}

impl GapPublication {
    fn new(rows: Vec<Vec<SourceRowId>>) -> Self {
        let seals = (0..rows.len())
            .map(|representative| GapSeal {
                representative,
                output: None,
            })
            .collect();
        Self { rows, seals }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "both seam sides are IDs issued by this gap roster"
    )]
    fn join(&mut self, from: usize, representative: usize) {
        self.seals[from].representative = representative;
    }

    /// Publish the representative once, in first sample use order.
    #[expect(
        clippy::indexing_slicing,
        reason = "samples and seam representatives retain IDs from this gap roster"
    )]
    fn publish(&mut self, id: usize, compact: &mut Vec<Vec<SourceRowId>>) -> usize {
        let representative = self.seals[id].representative;
        let rows = &mut self.rows;
        *self.seals[representative].output.get_or_insert_with(|| {
            let id = compact.len();
            compact.push(std::mem::take(&mut rows[representative]));
            id
        })
    }
}

struct Section<'a> {
    ends: [&'a ExactChartPoint; 2],
    increasing_clock: bool,
    owner: &'a ExactSpanOwner,
}

impl Section<'_> {
    /// Advance one original-section word if its east end meets this column.
    /// The current section must cover both column boundaries.
    fn covering<'word>(
        remaining: &mut &'word [Self],
        [west, east]: [&ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Option<&'word Self>> {
        let Some((first, tail)) = (*remaining).split_first() else {
            return Ok(None);
        };
        if first.ends[1].x.try_eq_with_work(west, work)? {
            *remaining = tail;
        }
        let Some(section) = (*remaining).first() else {
            return Ok(None);
        };
        if section.ends[0].x.try_cmp_with_work(west, work)?.is_gt()
            || section.ends[1].x.try_cmp_with_work(east, work)?.is_lt()
        {
            return Ok(None);
        }
        Ok(Some(section))
    }

    fn heights(
        &self,
        [west, east]: [&ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<[ExactRational; 2]> {
        Ok([
            ExactGeographicChartInventory::paired_height_at(self.ends, west, work)?,
            ExactGeographicChartInventory::paired_height_at(self.ends, east, work)?,
        ])
    }

    /// Keep endpoint height evaluation ahead of the same column's clock work.
    fn drawn(
        &self,
        interval: [&ExactRational; 2],
        longitude: &ExactRational,
        work: &mut impl Work,
    ) -> Result<DrawnSection> {
        let heights = self.heights(interval, work)?;
        let [first, last] = self.ends;
        let [start, end] = if self.increasing_clock {
            [first, last]
        } else {
            [last, first]
        };
        let t = longitude
            .try_subtract_with_work(&start.x, work)?
            .try_quotient_with_work(&end.x.try_subtract_with_work(&start.x, work)?, work)?;
        let clock = self
            .owner
            .source_range
            .compose_with_work(&t, &t, work)?
            .start;
        Ok(DrawnSection {
            heights,
            source: self.owner.source_edge,
            lift: self.owner.lift,
            clock,
        })
    }
}

impl ExactGeographicChartInventory {
    #[expect(
        clippy::indexing_slicing,
        reason = "section word slots were allocated for each active original ring"
    )]
    fn periodic_sections<'a>(
        &self,
        chart: &'a NodedExactChart,
        work: &mut impl Work,
    ) -> Result<Option<Vec<Vec<Section<'a>>>>> {
        work.charge_product_into_error(self.rings.len(), 1)?;
        let mut words: Vec<Vec<Section<'_>>> = std::iter::repeat_with(Vec::new)
            .take(self.rings.len())
            .collect();
        for atom in &chart.atoms {
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let SourceEdgeKind::Ring { ring, .. } = self.active_edge(owner.source_edge).kind
                else {
                    return Ok(None);
                };
                let ends = atom.ports.map(|id| &chart.port(id).point);
                let order = ends[0].x.try_cmp_with_work(&ends[1].x, work)?;
                if order.is_eq() {
                    return Ok(None);
                }
                let forward = order.is_lt();
                words[ring.0 as usize].push(Section {
                    ends: if forward { ends } else { [ends[1], ends[0]] },
                    increasing_clock: forward != owner.reversed,
                    owner,
                });
            }
        }
        let half = self.frame.longitude().half_period();
        let [west, east] = [-half, half].map(ExactRational::from_f64);
        for word in &mut words {
            try_sort_by_with_work(word, work, |a, b, work| {
                a.ends[0].x.try_cmp_with_work(&b.ends[0].x, work)
            })?;
            let (Some(first), Some(last)) = (word.first(), word.last()) else {
                return Ok(None);
            };
            if !first.ends[0].x.try_eq_with_work(&west, work)?
                || !last.ends[1].x.try_eq_with_work(&east, work)?
                || !first.ends[0].y.try_eq_with_work(&last.ends[1].y, work)?
            {
                return Ok(None);
            }
            for [a, b] in word.array_windows() {
                if !a.ends[1].try_eq_with_work(b.ends[0], work)? {
                    return Ok(None);
                }
            }
        }
        Ok(Some(words))
    }

    /// The original node ledger supplies the paired longitude partition.
    /// All new equality must be an old crossing or close a confined run;
    /// no computational partition column introduces a physical station.
    pub(super) fn certify_periodic_groups<W: Work>(
        &self,
        original: &NodedExactChart,
        drawn: &NodedExactChart,
        images: &[(ExactQuotientKey, QuotientNodeId)],
        endpoints: &[[ExactChartPoint; 2]],
        work: &mut W,
    ) -> Result<Option<PeriodicGroups>> {
        let north = Some(crate::geographic::ChartPole::North);
        let left = super::super::chart_left_surface_side(self.frame);
        work.charge_product_into_error(self.rings.len(), 1)?;
        let mut north_sides = Vec::with_capacity(self.rings.len());
        for ring in &self.rings {
            work.charge_into_error(1)?;
            // The inventory stores the occupied side of every directed
            // boundary. Native winding inverts a hole to track the
            // excluded set, then subtracts that set from its shell.
            let contains_north = match ring.interior {
                Some(side) => (side == left) == (ring.summary.chart_turn > 0),
                None if !ring.hole => ring.summary.bounded_pole() == north,
                None => return Ok(None),
            };
            north_sides.push(contains_north);
        }
        let half = self.frame.longitude().half_period();
        let [west, east] = [-half, half].map(ExactRational::from_f64);
        let mut columns = vec![(&west, &west), (&east, &east)];
        for (image, id) in images {
            work.charge_into_error(1)?;
            match (&original.node(*id).key, image) {
                (ExactQuotientKey::Coordinate(a), ExactQuotientKey::Coordinate(b)) => {
                    columns.push((&a.x, &b.x));
                },
                (ExactQuotientKey::Seam(_), ExactQuotientKey::Seam(_)) => {},
                _ => return Ok(None),
            }
        }
        try_sort_by_with_work(&mut columns, work, |a, b, work| {
            a.0.try_cmp_with_work(b.0, work)
        })?;
        let mut columns = columns.into_iter();
        let mut paired = vec![
            columns
                .next()
                .expect("both signed seam columns were inserted"),
        ];
        for (a, b) in columns {
            let (p, q) = *paired.last().expect("signed west column");
            if a.try_eq_with_work(p, work)? {
                if !b.try_eq_with_work(q, work)? {
                    return Ok(None);
                }
            } else if b.try_cmp_with_work(q, work)?.is_lt() {
                return Ok(None);
            } else {
                paired.push((a, b));
            }
        }
        let (Some(original), Some(drawn)) = (
            self.periodic_sections(original, work)?,
            self.periodic_sections(drawn, work)?,
        ) else {
            return Ok(None);
        };
        // The real ring roster has allocated entries, so n plus one fits usize.
        let n = self.rings.len();
        work.charge_product_into_error(n, 2)?;
        let mut original_words = original.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let mut drawn_words = drawn.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let mut rows = Vec::new();
        let mut original_heights = Vec::new();
        let mut drawn_sections = Vec::new();
        let mut samples = Vec::new();
        let mut previous = BTreeMap::new();
        let mut initial = BTreeMap::new();
        let mut prior_shared = BTreeSet::new();
        let mut first_touches = BTreeSet::new();
        let mut saw_shared = false;
        let mut interior_touches = 0_usize;
        let mut collapsed_columns = false;
        for (col, &[(ow, dw), (oe, de)]) in paired.array_windows().enumerate() {
            work.charge_product_into_error(n, 8)?;
            original_heights.clear();
            original_heights.reserve(n);
            drawn_sections.clear();
            let collapsed_column = dw.try_eq_with_work(de, work)?;
            collapsed_columns |= collapsed_column;
            let x = dw.try_midpoint_with_work(de, work)?;
            for word in &mut original_words {
                let Some(section) = Section::covering(word, [ow, oe], work)? else {
                    return Ok(None);
                };
                original_heights.push(section.heights([ow, oe], work)?);
            }
            if !collapsed_column {
                drawn_sections.reserve(n);
                for word in &mut drawn_words {
                    let Some(section) = Section::covering(word, [dw, de], work)? else {
                        return Ok(None);
                    };
                    drawn_sections.push(section.drawn([dw, de], &x, work)?);
                }
            }
            let mut shared = BTreeSet::new();
            let mut originals = original_heights.iter().enumerate();
            while let Some((i, a)) = originals.next() {
                for (j, b) in originals.clone() {
                    work.charge_product_into_error(n.ilog2() as usize + 1, 2)?;
                    let old = compare_heights(a, b, work)?;
                    if collapsed_column {
                        if old.iter().any(|o| o.is_eq()) {
                            return Ok(None);
                        }
                        continue;
                    }
                    let left = ring_slot(&drawn_sections, i);
                    let right = ring_slot(&drawn_sections, j);
                    let new = compare_heights(&left.heights, &right.heights, work)?;
                    if old == [Ordering::Equal; 2]
                        || (!old[0].is_eq() && !old[1].is_eq() && old[0] != old[1])
                    {
                        return Ok(None);
                    }
                    for (new, old) in new.into_iter().zip(old) {
                        if !new.is_eq() && new != old {
                            return Ok(None);
                        }
                    }
                    let tied = new.iter().all(|o| o.is_eq());
                    if tied {
                        if old.iter().any(|o| o.is_eq()) {
                            return Ok(None);
                        }
                        let [latitude, other] = &left.heights;
                        for section in [left, right] {
                            for p in source_endpoints(endpoints, section.source) {
                                if !p.y.try_eq_with_work(latitude, work)? {
                                    return Ok(None);
                                }
                            }
                        }
                        if !other.try_eq_with_work(latitude, work)? {
                            return Ok(None);
                        }
                        shared.insert((i, j));
                        saw_shared = true;
                    } else if new[0].is_eq() && !old[0].is_eq() && !prior_shared.contains(&(i, j)) {
                        if col == 0 {
                            first_touches.insert((i, j));
                        } else {
                            interior_touches = interior_touches.saturating_add(1);
                        }
                    }
                }
            }
            if collapsed_column {
                continue;
            }
            prior_shared = shared;
            let mut order = (0..n).collect::<Vec<_>>();
            let mut center = Vec::with_capacity(n);
            for section in &drawn_sections {
                let [a, b] = &section.heights;
                center.push(a.try_midpoint_with_work(b, work)?);
            }
            try_sort_by_with_work(&mut order, work, |&a, &b, work| {
                ring_slot(&center, a).try_cmp_with_work(ring_slot(&center, b), work)
            })?;
            let mut groups: Vec<Vec<usize>> = Vec::new();
            for i in order {
                if let Some(g) = groups.last_mut()
                    && ring_slot(&center, *g.first().expect("nonempty ring group"))
                        .try_eq_with_work(ring_slot(&center, i), work)?
                {
                    g.push(i);
                } else {
                    groups.push(vec![i]);
                }
            }
            let mut keys = Vec::new();
            let mut key = Vec::new();
            for group in &groups {
                work.charge_product_into_error(key.len(), 1)?;
                keys.push(key.clone());
                for &i in group {
                    key.push(i);
                }
                key.sort_unstable();
            }
            keys.push(key);
            let mut ids = Vec::new();
            let mut now = BTreeMap::new();
            let mut neighbor_groups = groups.array_windows::<2>();
            for (i, key) in keys.into_iter().enumerate() {
                work.charge_product_into_error(n.wrapping_add(1), n.ilog2() as usize + 1)?;
                let open = if i == 0 || i == groups.len() {
                    true
                } else {
                    let [south, north] = neighbor_groups
                        .next()
                        .expect("each interior gap has two adjacent groups");
                    let south = *south.first().expect("nonempty south group");
                    let north = *north.first().expect("nonempty north group");
                    ring_slot(&drawn_sections, south).heights[0]
                        .try_cmp_with_work(&ring_slot(&drawn_sections, north).heights[0], work)?
                        .is_lt()
                };
                let id = if open && let Some(&id) = previous.get(&key) {
                    id
                } else {
                    let id = rows.len();
                    let mut occupied = Vec::new();
                    for polygon in &self.polygons {
                        work.charge_into_error(1)?;
                        let mut contains = !polygon.rings.is_empty();
                        for ring in polygon.rings.clone() {
                            work.charge_into_error(u64::from(key.len().max(1).ilog2()) + 1)?;
                            contains &=
                                key.binary_search(&ring).is_ok() == *ring_slot(&north_sides, ring);
                        }
                        if contains && occupied.last() != Some(&polygon.row) {
                            occupied.push(polygon.row);
                        }
                    }
                    rows.push(occupied);
                    id
                };
                if col == 0 && open {
                    initial.insert(key.clone(), id);
                }
                ids.push(id);
                now.insert(key, id);
            }
            previous = now;
            debug_assert_eq!(ids.len().checked_sub(1), Some(groups.len()));
            for (group, &gaps) in groups.into_iter().zip(ids.array_windows::<2>()) {
                for ring in group {
                    work.charge_into_error(1)?;
                    let DrawnSection {
                        source,
                        lift,
                        clock,
                        ..
                    } = ring_slot(&drawn_sections, ring);
                    samples.push(PeriodicGapSample {
                        source: *source,
                        lift: *lift,
                        clock: clock.try_clone_with_work(work)?,
                        longitude: x.try_clone_with_work(work)?,
                        gaps,
                    });
                }
            }
        }
        // One mandatory station can close a gap at its column
        // without erasing the open face anywhere in the strip. The
        // gap ledger intentionally does not join it across that cut.
        // Keep the existing positive-span rules for bundled boundaries.
        if if saw_shared {
            collapsed_columns
                || north_sides.iter().any(|&north| !north)
                || self.rings.iter().any(|ring| ring.hole)
                || interior_touches != 0
                || !first_touches.is_subset(&prior_shared)
        } else {
            (interior_touches != 0 && self.source_catalog.points.is_empty())
                || first_touches.len().saturating_add(interior_touches) != 1
        } {
            return Ok(None);
        }
        // A positive opening at the first column is precisely the seam
        // continuation; distinct gaps with identical rows elsewhere remain distinct.
        work.charge_product_into_error(rows.len(), 3)?;
        let mut gaps = GapPublication::new(rows);
        for (key, id) in initial {
            work.charge_product_into_error(n.wrapping_add(1), n.ilog2() as usize + 1)?;
            let Some(&last) = previous.get(&key) else {
                return Ok(None);
            };
            gaps.join(last, id);
        }
        let mut compact = Vec::new();
        for sample in &mut samples {
            work.charge_into_error(2)?;
            for id in &mut sample.gaps {
                *id = gaps.publish(*id, &mut compact);
            }
        }
        Ok(Some(PeriodicGroups {
            rows: compact,
            samples,
        }))
    }
}
