//! Original operand support on the encoded Cartesian working graph.
//!
//! Ring deltas follow retained contributors, then the admitted shell/hole
//! policy composes rows before Boolean selection. Only originally collapsed
//! shells supply residual linework; erasing a winding face creates no spur.

use super::{ExactPartition, Result, RetainedDrawing};
use crate::geometry::XY;
use crate::geometry::graph::row_sets::{RowSet, RowSetBuilder};
use crate::geometry::graph::support::{
    OccupancyRuns, OriginalSupport, PolygonSupportBuilder, RingCellBuilder, RowSupport,
    include_cell_row,
};
use crate::geometry::graph::{
    CellTopology as _, FaceDual, RingWindings, WindingDeltaBuilder, forward_dart,
};
use crate::geometry::overlay::exact_partition::model::SourceCellOwner;
use crate::geometry::overlay::exact_partition::winding::{PolygonOccupancy, ring_occupied};
use crate::geometry::overlay::exact_partition::{ExactSourceInventory, RingKind};
use crate::work::Work;

impl RetainedDrawing {
    /// Compose original operand rows over these canonical cells.
    ///
    /// `partition` is the complete proper source inventory consumed by this
    /// drawing. Its source identities and atomic intervals remain attribution
    /// evidence; its pre-encoding faces do not select output geometry.
    pub(in crate::geometry::overlay::exact_partition) fn row_support(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        odd: bool,
        work: &mut impl Work,
    ) -> Result<RowSupport> {
        self.compose_support::<false>(source, partition, odd, work, None, None)
            .map(|(rows, ..)| rows)
    }

    /// Retain original members during this source winding and closure pass.
    pub(in crate::geometry::overlay::exact_partition) fn original_support(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        odd: bool,
        work: &mut impl Work,
    ) -> Result<OriginalSupport> {
        let (rows, polygons, _) = if source.source_catalog.polygon_rows_are_scopes() {
            self.compose_support::<false>(source, partition, odd, work, None, None)?
        } else {
            self.compose_support::<true>(source, partition, odd, work, None, None)?
        };
        Ok(OriginalSupport::new(rows, polygons))
    }

    /// Reuse the original winding programs on the actual routed faces. A
    /// vanished shell removes its whole member; a vanished hole only itself.
    pub(in crate::geometry::overlay::exact_partition) fn routed_support(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        members: super::super::joint_grid::MemberSupport<'_>,
        active_rings: &[bool],
        work: &mut impl Work,
    ) -> Result<(OriginalSupport, Vec<usize>)> {
        let windings = self.source_windings(source, partition, work)?;
        let mut vanished = Vec::new();
        #[expect(
            clippy::indexing_slicing,
            reason = "the routed plan's active marks use this original ring roster"
        )]
        let active = |ring: usize| active_rings[ring];
        for rings in &source.polygon_ring_ranges {
            let live = |ring: usize| windings.has_nonzero(ring);
            let shell_alive = active(rings.start) && live(rings.start);
            vanished.extend(
                rings
                    .clone()
                    .filter(|&ring| active(ring) && (!shell_alive || !live(ring))),
            );
        }
        let (rows, polygons, occupied) = if source.polygon_count() == 0 {
            self.compose_support::<false>(
                source,
                partition,
                false,
                work,
                Some(members),
                Some(windings),
            )?
        } else {
            self.compose_support::<true>(
                source,
                partition,
                false,
                work,
                Some(members),
                Some(windings),
            )?
        };
        for (alive, rings) in occupied.into_iter().zip(&source.polygon_ring_ranges) {
            if !alive {
                vanished.extend(rings.clone().filter(|&ring| active(ring)));
            }
        }
        vanished.sort_unstable();
        vanished.dedup();
        Ok((OriginalSupport::new(rows, polygons), vanished))
    }

    fn compose_support<const POLYGONS: bool>(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        odd: bool,
        work: &mut impl Work,
        routed: Option<super::super::joint_grid::MemberSupport<'_>>,
        prepared_windings: Option<RingWindings>,
    ) -> Result<(RowSupport, Option<RowSupport>, Vec<bool>)> {
        let cells = &self.cells;
        let windings = match prepared_windings {
            Some(windings) => windings,
            None => self.source_windings(source, partition, work)?,
        };
        let mut occupancy = PolygonOccupancy::new(source, odd);
        let mut values = vec![0_i64; source.ring_count()];
        occupancy.seed(&values)?;
        let mut members = if POLYGONS {
            Some(PolygonSupportBuilder::new(
                cells,
                source.polygon_count(),
                |polygon| occupancy.polygon_occupied(polygon),
            )?)
        } else {
            None
        };
        let mut holes = source
            .polygon_ring_ranges
            .iter()
            .map(|rings| {
                source.ring_kinds.get(rings.start).and_then(|kind| {
                    (routed.is_none() && *kind == RingKind::Collapsed)
                        .then(|| OccupancyRuns::new(false))
                })
            })
            .collect::<Vec<_>>();
        let mut sets = RowSetBuilder::new(source.operand_count())?;
        let mut faces = vec![RowSet::EMPTY; cells.face_count()];
        let mut root = RowSet::EMPTY;
        let events = windings.events();
        let mut next = 0_usize;
        let mut polygons = Vec::new();
        let mut occupied = if routed.is_some() {
            vec![false; source.polygon_count()]
        } else {
            Vec::new()
        };
        let mut rows = Vec::new();
        for (position, &face) in windings.faces().iter().enumerate() {
            work.charge_into_error(1)?;
            polygons.clear();
            rows.clear();
            while let Some(&(_, ring, value)) = events.get(next).filter(|event| event.0 == position)
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the retained winding deltas use the admitted original ring census"
                )]
                let previous = values[ring];
                let delta = value.wrapping_sub(previous);
                occupancy.cross(
                    &mut values,
                    u32::try_from(ring).expect("admitted original ring"),
                    delta,
                );
                polygons.push(source.polygon_for_ring(ring) as usize);
                next = next.wrapping_add(1);
            }
            polygons.sort_unstable();
            polygons.dedup();
            for &polygon in &polygons {
                if let Some(alive) = occupied.get_mut(polygon) {
                    *alive |= occupancy.polygon_occupied(polygon);
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "every changed polygon has its own hole-occupancy slot"
                )]
                let runs = &mut holes[polygon];
                if let Some(runs) = runs {
                    runs.record(position, occupancy.polygon_holes_occupied(polygon));
                }
                rows.push(source.polygon_row(polygon));
            }
            rows.sort_unstable();
            rows.dedup();
            root = sets.set_rows(root, &rows, |row| occupancy.operand_occupied(row));
            #[expect(
                clippy::indexing_slicing,
                reason = "transported windings issue native face IDs in this drawing"
            )]
            let selected = &mut faces[face as usize];
            *selected = root;
            if let Some(members) = &mut members {
                members.face(face, &polygons, |polygon| {
                    occupancy.polygon_occupied(polygon)
                });
            }
        }
        drop((occupancy, values, events, polygons, rows));

        let has_collapsed = holes.iter().any(Option::is_some);
        let has_lines = source.source_rings.iter().any(Option::is_none);
        let mut loose = vec![RowSet::EMPTY; cells.node_count()];
        let point_rows = routed.map_or(source.isolated_operands.as_slice(), |view| view.point_rows);
        for (&node, &row) in partition.point_nodes.iter().zip(point_rows) {
            let node = cells.graph.node_image(node.0) as usize;
            include_cell_row(&mut sets, &mut loose, node, row as usize);
        }
        let (lines, residual) = if !has_collapsed && !has_lines {
            drop((holes, windings));
            (vec![RowSet::EMPTY; cells.span_count()], vec![
                RowSet::EMPTY;
                cells
                    .span_count(
                    )
            ])
        } else {
            let mut ring_support = has_collapsed.then(|| RingCellBuilder::new(source.ring_count()));
            let mut lines = vec![RowSet::EMPTY; cells.span_count()];
            // Cartesian site order is numeric XY order with signed zero folded.
            // Stored source endpoints are already representable and keep their
            // actual image, even when constructed source nodes coalesce with them.
            for (span, ((_, record), line)) in cells.span_atoms().zip(&mut lines).enumerate() {
                for retained in cells.graph.atom_uses(record) {
                    for &(original, _) in partition.owners(retained.input) {
                        work.charge_into_error(1)?;
                        match source.cell_owner(original as usize) {
                            SourceCellOwner::Ring(ring) => {
                                if let Some(ring_support) = &mut ring_support {
                                    ring_support.record_span(ring, span, record.ends);
                                }
                            },
                            SourceCellOwner::Line(row) => *line = sets.set(*line, row, true),
                        }
                    }
                }
            }
            for atom in &cells.graph.atoms {
                let [node, other] = atom.ends;
                if node != other {
                    continue;
                }
                for retained in cells.graph.atom_uses(atom) {
                    for &(original, _) in partition.owners(retained.input) {
                        match source.cell_owner(original as usize) {
                            SourceCellOwner::Ring(ring) => {
                                if let Some(ring_support) = &mut ring_support {
                                    ring_support.record_node(ring, node);
                                }
                            },
                            SourceCellOwner::Line(row) => {
                                include_cell_row(&mut sets, &mut loose, node as usize, row);
                            },
                        }
                    }
                }
            }
            if routed.is_none() {
                // Proper spans already contribute both endpoints, even when a
                // span collapses during encoding. Only original point carriers
                // bypass span construction; their owners are already resolved.
                for &(point, original) in &partition.point_sources {
                    let node = cells.graph.node_image(point.0);
                    match source.cell_owner(original as usize) {
                        SourceCellOwner::Ring(ring) => {
                            if let Some(ring_support) = &mut ring_support {
                                ring_support.record_node(ring, node);
                            }
                        },
                        SourceCellOwner::Line(row) => {
                            include_cell_row(&mut sets, &mut loose, node as usize, row);
                        },
                    }
                }
            }
            let mut residual = vec![RowSet::EMPTY; cells.span_count()];
            if let Some(ring_support) = ring_support {
                let ring_support = ring_support.finish();
                let mut hole_nodes = Vec::new();
                let mut hole_spans = Vec::new();
                for (ring, (support, &is_hole)) in
                    ring_support.iter().zip(&source.ring_holes).enumerate()
                {
                    let polygon = source.polygon_for_ring(ring) as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the original ring names an enrolled member of this polygon column"
                    )]
                    let has_collapsed_shell = holes[polygon].is_some();
                    if !is_hole || !has_collapsed_shell {
                        continue;
                    }
                    for &span in &support.spans {
                        let dart = forward_dart(span);
                        if ring_occupied(windings.value(ring, cells.left_face(dart)), odd)
                            != ring_occupied(windings.value(ring, cells.left_face(dart ^ 1)), odd)
                        {
                            hole_nodes.extend(cells.span_nodes(span).map(|node| (polygon, node)));
                        }
                    }
                    if source.ring_kind(ring) == RingKind::Collapsed {
                        hole_spans.extend(support.spans.iter().map(|&span| (polygon, span)));
                        hole_nodes.extend(support.nodes.iter().map(|&node| (polygon, node)));
                    }
                }
                hole_nodes.sort_unstable();
                hole_nodes.dedup();
                hole_spans.sort_unstable();
                hole_spans.dedup();
                for (polygon, (rings, holes)) in
                    source.polygon_ring_ranges.iter().zip(&holes).enumerate()
                {
                    let Some(holes) = holes else {
                        continue;
                    };
                    let shell = rings.start;
                    let row = source.polygon_row(polygon);
                    let hole_face = |face| holes.contains(windings.position(face));
                    let support = ring_support.ring(shell);
                    for &span in &support.spans {
                        let dart = forward_dart(span);
                        if !hole_face(cells.left_face(dart))
                            && !hole_face(cells.left_face(dart ^ 1))
                            && hole_spans.binary_search(&(polygon, span)).is_err()
                        {
                            include_cell_row(&mut sets, &mut residual, span, row);
                            if let Some(members) = &mut members {
                                members.residual_span(polygon, span);
                            }
                        }
                    }
                    for &node in &support.nodes {
                        let anchor = cells.incident_darts(node).next().map_or_else(
                            || cells.host_of_isolated_site(node),
                            |dart| cells.left_face(dart),
                        );
                        if !hole_face(anchor) && hole_nodes.binary_search(&(polygon, node)).is_err()
                        {
                            include_cell_row(&mut sets, &mut loose, node as usize, row);
                            if let Some(members) = &mut members {
                                members.residual_node(polygon, node);
                            }
                        }
                    }
                }
            }
            drop((holes, windings));
            (lines, residual)
        };
        let member_ends = routed.map_or(source.line_boundaries.as_slice(), |view| view.boundaries);
        let mut boundaries = Vec::with_capacity(member_ends.len());
        for &(row, point) in member_ends {
            let point = XY::new(f64::from_bits(point.x), f64::from_bits(point.y));
            boundaries.push((self.original_site(point)?, row as usize));
        }
        if boundaries.len() > 1 {
            boundaries.sort_unstable();
        }
        let boundaries = boundaries
            .chunk_by(|a, b| a == b)
            .filter_map(|group| match group {
                [first, ..] if group.len() % 2 != 0 => Some(*first),
                _ => None,
            });
        let rows = RowSupport::from_parts(cells, sets, faces, lines, residual, loose, boundaries);
        Ok((rows, members.map(|members| members.finish(cells)), occupied))
    }

    fn source_windings(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        work: &mut impl Work,
    ) -> Result<RingWindings> {
        let cells = &self.cells;
        let mut deltas = WindingDeltaBuilder::new(cells.span_count());
        let mut scratch = Vec::new();
        for inputs in cells.span_input_rows() {
            scratch.clear();
            for retained in inputs {
                for &(original, reversed) in partition.owners(retained.input) {
                    if let SourceCellOwner::Ring(ring) = source.cell_owner(original as usize)
                        && source.ring_kind(ring) == RingKind::Winding
                    {
                        work.charge_into_error(1)?;
                        let delta = if reversed ^ retained.reversed {
                            1_i64
                        } else {
                            -1_i64
                        };
                        scratch.push((ring, delta));
                    }
                }
            }
            deltas.push_span(&mut scratch)?;
        }
        let deltas = deltas.finish()?;
        let arcs = FaceDual::from_topology(cells);
        deltas.transport(0, &arcs, std::iter::repeat_n(0, source.ring_count()), work)
    }
}
