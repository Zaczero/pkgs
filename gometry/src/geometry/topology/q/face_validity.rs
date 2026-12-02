//! Mutable source-ring occupancy and its polygon-validity receipts.

use super::{
    BTreeSet, ExactGeographicChartInventory, GeometryErrorKind, GlobalFaceId, QSpanOwner,
    ResourceError, Result, RingTransition, SeamBoundaryOwner, SourcePolygonId, SourceRingId,
    SourceRowId, for_each_span_ring_transition,
};
use crate::geometry::{CoordinateAxes, HasM, HasZ};

pub(in crate::geometry::topology::q) struct FaceOccupancyState {
    /// Original-ring interpretation established before support publication.
    pub(super) rules: super::RegionRules,
    /// Original-sweep diagnostics; native publication consumes admitted rules only.
    pub(super) validity: Option<super::ValiditySweep>,
    winding: Vec<i64>,
    polygon_shells: Vec<usize>,
    polygon_holes: Vec<usize>,
    row_polygon_counts: Vec<usize>,
    pub(in crate::geometry::topology::q) active_holes: BTreeSet<(SourcePolygonId, SourceRingId)>,
    pub(in crate::geometry::topology::q) active_polygons: BTreeSet<(SourceRowId, SourcePolygonId)>,
    pub(in crate::geometry::topology::q) active_count: usize,
    interval_starts: Vec<Option<usize>>,
    intervals: Vec<(SourceRowId, [usize; 2])>,
    cursor: usize,
    // Active polygon counts per axis, for all rows and for the first row.
    field_counts: [[usize; 2]; 2],
}

impl FaceOccupancyState {
    /// Close live Euler intervals and transfer the admitted source interpretation.
    ///
    /// Consuming the sweep releases its winding and validity scratch before
    /// the immutable row lookup allocates its compact index.
    pub(in crate::geometry::topology::q) fn finish(
        mut self,
    ) -> (super::RegionRules, Vec<(SourceRowId, [usize; 2])>) {
        for (row, start) in self.interval_starts.into_iter().enumerate() {
            if let Some(start) = start
                && start < self.cursor
            {
                self.intervals.push((
                    SourceRowId(
                        u32::try_from(row).expect("rows were admitted to the source inventory"),
                    ),
                    [start, self.cursor],
                ));
            }
        }
        (self.rules, self.intervals)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "source ring polygon IDs belong to this same admitted inventory"
    )]
    pub(in crate::geometry::topology::q) fn new(
        sources: &ExactGeographicChartInventory,
        winding: &[i64],
        rules: super::RegionRules,
    ) -> Result<Self> {
        if winding.len() != sources.rings.len() {
            return Err(GeometryErrorKind::Invalid(
                "Q face seed has the wrong source-ring winding count".into(),
            )
            .into());
        }
        let mut polygon_shells = sources
            .polygons
            .iter()
            .map(|polygon| usize::from(polygon.is_full()))
            .collect::<Vec<_>>();
        let mut polygon_holes = vec![0_usize; sources.polygons.len()];
        for (index, (ring, &ring_winding)) in sources.rings.iter().zip(winding).enumerate() {
            if !rules.row_is_admitted(sources.polygons[ring.polygon.0 as usize].row)
                || rules.contains(index, ring_winding) != Some(true)
            {
                continue;
            }
            let polygon = if ring.hole {
                polygon_holes.get_mut(ring.polygon.0 as usize)
            } else {
                polygon_shells.get_mut(ring.polygon.0 as usize)
            }
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("Q source ring has an unknown polygon".into())
            })?;
            *polygon = polygon.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        }
        let mut row_polygon_counts = vec![0_usize; sources.row_count];
        for ((polygon, &shells), &holes) in sources
            .polygons
            .iter()
            .zip(&polygon_shells)
            .zip(&polygon_holes)
        {
            if rules.row_is_admitted(polygon.row) && shells != 0 && holes == 0 {
                let count = row_polygon_counts
                    .get_mut(polygon.row.0 as usize)
                    .ok_or_else(|| {
                        GeometryErrorKind::Invalid("Q polygon has an unknown row".into())
                    })?;
                *count = count.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            }
        }
        let mut active_holes = BTreeSet::new();
        for (index, (ring, &ring_winding)) in sources.rings.iter().zip(winding).enumerate() {
            if ring.hole
                && rules.row_is_admitted(sources.polygons[ring.polygon.0 as usize].row)
                && rules.contains(index, ring_winding) == Some(true)
            {
                active_holes.insert((ring.polygon, ring.id));
            }
        }
        let mut active_polygons = BTreeSet::new();
        let mut field_counts = [[0; 2]; 2];
        for (index, ((polygon, &shells), &holes)) in sources
            .polygons
            .iter()
            .zip(&polygon_shells)
            .zip(&polygon_holes)
            .enumerate()
        {
            if !rules.row_is_admitted(polygon.row) {
                continue;
            }
            let polygon_id =
                SourcePolygonId(u32::try_from(index).map_err(|_| ResourceError::SizeOverflow)?);
            if shells != 0 && holes == 0 {
                active_polygons.insert((polygon.row, polygon_id));
                Self::change_fields(&mut field_counts, polygon.row, polygon.axes, true);
            }
        }
        let interval_starts = row_polygon_counts
            .iter()
            .map(|&count| (count != 0).then_some(0))
            .collect::<Vec<_>>();
        let active_count = interval_starts
            .iter()
            .filter(|start| start.is_some())
            .count();
        Ok(Self {
            rules,
            validity: None,
            winding: winding.to_vec(),
            polygon_shells,
            polygon_holes,
            row_polygon_counts,
            active_holes,
            active_polygons,
            active_count,
            interval_starts,
            intervals: Vec::new(),
            cursor: 0,
            field_counts,
        })
    }

    pub(in crate::geometry::topology::q) fn apply(
        &mut self,
        owners: &[QSpanOwner],
        multiplier: i64,
        sources: &ExactGeographicChartInventory,
    ) -> Result<()> {
        for_each_span_ring_transition(owners, &mut |transition| {
            self.apply_transition(transition, multiplier, sources)
        })
    }

    /// Windings in original ring order, for a complete pole seed comparison.
    pub(super) fn windings(&self) -> &[i64] {
        &self.winding
    }

    /// Current winding of a ring admitted by the original inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original ring ordinal belongs to the winding seed domain"
    )]
    pub(super) fn ring_winding(&self, ring: usize) -> i64 {
        self.winding[ring]
    }

    /// Active shell and hole counts, before Boolean polygon selection.
    #[expect(
        clippy::indexing_slicing,
        reason = "both count columns cover each admitted original polygon"
    )]
    pub(super) fn polygon_counts(&self, polygon: usize) -> [usize; 2] {
        [
            self.polygon_shells[polygon],
            self.polygon_hole_count(polygon),
        ]
    }

    /// Active holes of a polygon in the admitted face sweep.
    #[expect(
        clippy::indexing_slicing,
        reason = "hole counts share the admitted polygon domain"
    )]
    pub(super) fn polygon_hole_count(&self, polygon: usize) -> usize {
        self.polygon_holes[polygon]
    }

    /// Hole count for a collapsed-shell candidate that still needs admission.
    pub(super) fn checked_polygon_holes(&self, polygon: SourcePolygonId) -> Option<usize> {
        self.polygon_holes.get(polygon.0 as usize).copied()
    }

    /// Number of occupied original polygons in one admitted row.
    #[expect(
        clippy::indexing_slicing,
        reason = "row counts share the original inventory's row domain"
    )]
    pub(super) fn row_polygon_count(&self, row: usize) -> usize {
        self.row_polygon_counts[row]
    }

    /// Current closed-region composition of one original polygon on this face.
    pub(in crate::geometry::topology::q) fn polygon_occupied(&self, polygon: usize) -> bool {
        let [shells, holes] = self.polygon_counts(polygon);
        shells != 0 && holes == 0
    }

    pub(in crate::geometry::topology::q) fn seam_owner_interior(
        &self,
        owner: SeamBoundaryOwner,
    ) -> Result<bool> {
        let ring_inside = self
            .winding
            .get(owner.ring.0 as usize)
            .and_then(|&winding| self.rules.contains(owner.ring.0 as usize, winding))
            .ok_or_else(|| GeometryErrorKind::Invalid("Q seam owner has an unknown ring".into()))?;
        let polygon = owner.polygon.0 as usize;
        let (Some(&shells), Some(&holes)) = (
            self.polygon_shells.get(polygon),
            self.polygon_holes.get(polygon),
        ) else {
            return Err(
                GeometryErrorKind::Invalid("Q seam owner has an unknown polygon".into()).into(),
            );
        };
        let polygon_inside = shells != 0 && holes == 0;
        Ok((if owner.hole {
            !ring_inside
        } else {
            ring_inside
        }) && polygon_inside)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "source ring and polygon IDs index state vectors sized from the same inventory"
    )]
    pub(in crate::geometry::topology::q) fn apply_transition(
        &mut self,
        transition: RingTransition,
        multiplier: i64,
        sources: &ExactGeographicChartInventory,
    ) -> Result<()> {
        let index = transition.ring.0 as usize;
        let source_ring = &sources.rings[index];
        if !self
            .rules
            .row_is_admitted(sources.polygons[source_ring.polygon.0 as usize].row)
        {
            return Ok(());
        }
        let winding = self
            .winding
            .get_mut(index)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q transition has an unknown ring".into()))?;
        let delta = transition
            .delta
            .checked_mul(multiplier)
            .ok_or(ResourceError::SizeOverflow)?;
        let next = winding
            .checked_add(delta)
            .ok_or(ResourceError::SizeOverflow)?;
        let was_inside = self
            .rules
            .contains(index, *winding)
            .expect("admitted ring rule");
        let is_inside = self
            .rules
            .contains(index, next)
            .expect("admitted ring rule");
        *winding = next;
        if was_inside == is_inside {
            return Ok(());
        }
        let ring = sources.rings.get(index).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q transition has an unknown source ring".into())
        })?;
        if ring.hole {
            let active = (ring.polygon, ring.id);
            if is_inside {
                self.active_holes.insert(active);
            } else {
                self.active_holes.remove(&active);
            }
        }
        let polygon_index = ring.polygon.0 as usize;
        let (Some(&shells), Some(&holes)) = (
            self.polygon_shells.get(polygon_index),
            self.polygon_holes.get(polygon_index),
        ) else {
            return Err(
                GeometryErrorKind::Invalid("Q transition has an unknown polygon".into()).into(),
            );
        };
        let before_polygon = shells != 0 && holes == 0;
        let count = if ring.hole {
            self.polygon_holes.get_mut(polygon_index)
        } else {
            self.polygon_shells.get_mut(polygon_index)
        }
        .ok_or_else(|| GeometryErrorKind::Invalid("Q transition has an unknown polygon".into()))?;
        *count = if is_inside {
            count.checked_add(1).ok_or(ResourceError::SizeOverflow)?
        } else {
            count.checked_sub(1).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q polygon ring occupancy underflowed".into())
            })?
        };
        let after_polygon =
            self.polygon_shells[polygon_index] != 0 && self.polygon_holes[polygon_index] == 0;
        if let Some(validity) = &mut self.validity {
            validity.change(ring.polygon, before_polygon, after_polygon, self.cursor);
        }
        if before_polygon == after_polygon {
            return Ok(());
        }
        let polygon = sources.polygons.get(polygon_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q polygon state has no source polygon".into())
        })?;
        let row = polygon.row;
        Self::change_fields(&mut self.field_counts, row, polygon.axes, after_polygon);
        let row_count = self
            .row_polygon_counts
            .get_mut(row.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q polygon has an unknown row".into()))?;
        *row_count = if after_polygon {
            row_count
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?
        } else {
            row_count.checked_sub(1).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q row polygon occupancy underflowed".into())
            })?
        };
        if before_polygon {
            self.active_polygons.remove(&(row, ring.polygon));
        } else {
            self.active_polygons.insert((row, ring.polygon));
        }
        if *row_count == 0 {
            self.deactivate_row(row)?;
        } else if !before_polygon {
            self.activate_row(row)?;
        }
        Ok(())
    }

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "active row count is bounded by the admitted row inventory"
    )]
    pub(in crate::geometry::topology::q) fn activate_row(
        &mut self,
        row: SourceRowId,
    ) -> Result<()> {
        let start = self
            .interval_starts
            .get_mut(row.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q active row is unknown".into()))?;
        if start.is_none() {
            *start = Some(self.cursor);
            self.active_count += 1;
        }
        Ok(())
    }

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "taking an active interval removes exactly one counted row"
    )]
    pub(in crate::geometry::topology::q) fn deactivate_row(
        &mut self,
        row: SourceRowId,
    ) -> Result<()> {
        let start = self
            .interval_starts
            .get_mut(row.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q inactive row is unknown".into()))?;
        let start = start.take().ok_or_else(|| {
            GeometryErrorKind::Invalid("Q row occupancy disappeared before its last polygon".into())
        })?;
        if start < self.cursor {
            self.intervals.push((row, [start, self.cursor]));
        }
        self.active_count -= 1;
        Ok(())
    }

    #[expect(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "each admitted global face is visited once"
    )]
    pub(in crate::geometry::topology::q) fn append_face(
        &mut self,
        face: GlobalFaceId,
        sources: &ExactGeographicChartInventory,
        order: &mut [usize],
        counts: &mut [usize],
    ) {
        if let Some(mut validity) = self.validity.take() {
            validity.record(self, sources);
            self.validity = Some(validity);
        }
        order[face.0 as usize] = self.cursor;
        counts[face.0 as usize] = self.active_count;
        self.cursor += 1;
    }

    /// The original polygon declarations reaching this open face, by row scope.
    pub(super) fn field_axes(&self) -> [CoordinateAxes; 2] {
        self.field_counts
            .map(|[z, m]| CoordinateAxes::new(HasZ(z != 0), HasM(m != 0)))
    }

    fn change_fields(
        counts: &mut [[usize; 2]; 2],
        row: SourceRowId,
        axes: CoordinateAxes,
        enter: bool,
    ) {
        for group in counts.iter_mut().take(if row.0 == 0 { 2 } else { 1 }) {
            for (count, active) in group.iter_mut().zip([axes.has_z(), axes.has_m()]) {
                if active {
                    // Each admitted polygon can enter and leave once per transition.
                    *count = if enter {
                        count.wrapping_add(1)
                    } else {
                        count.wrapping_sub(1)
                    };
                }
            }
        }
    }

    /// Close polygon phases and join them on this same canonical dual.
    pub(super) fn finish_validity(
        &mut self,
        order: &[usize],
        sources: &ExactGeographicChartInventory,
        topology: &super::QuotientFaces,
        global: &super::GlobalFaceTopology,
    ) -> super::AreaValidity {
        self.validity
            .take()
            .expect("original sweep records validity")
            .finish(self.cursor, order, sources, topology, global)
    }
}
