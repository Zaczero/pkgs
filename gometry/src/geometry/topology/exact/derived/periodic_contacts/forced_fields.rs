//! Exact field samples for source-backed shared periodic carriers.
//!
//! The native chart owns the drawn incidence. Here each generated field sample
//! gets its own original signed piece and clock, including at the seam.

use super::super::super::{ForcedWireInterval, vector_difference_with_work};
use super::super::SeamStationAuthority;
use super::{
    ExactGeographicChartInventory, ExactRational, NodedExactChart, PeriodicStation,
    PeriodicStationKind, forced_atom_has_wire,
};
use crate::error::Result;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::segments::ordering;
use crate::geometry::{Point, PointKey, same_topological_coordinate};
use crate::work::Work;

impl ExactGeographicChartInventory {
    /// Bind only the generated field samples on a certified forced run.
    /// Drawn spans still own incidence and winding; their split parameters
    /// are not used to sample a foreign source at the shared port.
    pub(in crate::geometry::topology::exact::derived) fn bind_forced_parallel_fields(
        &self,
        chart: &mut NodedExactChart,
        synthetic: &[bool],
        retained: Option<&[Vec<PeriodicStation>]>,
        wires: Option<&[ForcedWireInterval]>,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<bool> {
        let half = self.frame.longitude().half_period();
        let mut entries = Vec::new();
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        work.charge_product_into_error(self.pieces.len(), 1)?;
        // Both direct and moved preparation admit exactly one ordered
        // chunk per original SourceEdgeId before reaching this binder.
        // Original collection emits at most two signed pieces per edge;
        // the second, if present, differs from the first by one lift.
        let mut signed = Vec::with_capacity(self.edges.len());
        for pieces in self.pieces.chunk_by(|a, b| a.source_edge == b.source_edge) {
            work.charge_into_error(1)?;
            signed.push(pieces);
        }
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            if atom.owners.len() < 2 {
                continue;
            }
            if !forced_atom_has_wire(atom, wires, work)? {
                continue;
            }
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let source_index = owner.source_edge.0 as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the chart owner names the original edge that issued this signed piece row"
                )]
                let pieces = signed[source_index];
                let Some(piece) = pieces.iter().find(|piece| piece.lift == owner.lift) else {
                    return Ok(false);
                };
                let source = [&piece.start, &piece.end];
                let mut ends = atom.ports;
                if owner.reversed {
                    ends.reverse();
                }
                for (port, clock) in ends
                    .into_iter()
                    .zip([&owner.source_range.start, &owner.source_range.end])
                {
                    work.charge_into_error(1)?;
                    let port = chart.port(port);
                    if synthetic
                        .get(port.node.0 as usize)
                        .copied()
                        .unwrap_or(false)
                        || clock.is_zero()
                        || clock.is_one()
                    {
                        continue;
                    }
                    if let Some(retained) = retained {
                        let mut real = false;
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the staged visits retain the original edge census and ordering"
                        )]
                        let stations = &retained[source_index];
                        for station in stations {
                            work.charge_into_error(1)?;
                            if !matches!(station.kind, PeriodicStationKind::SignedSeam {
                                authority: SeamStationAuthority::EncodingOnly,
                                ..
                            }) && clock.try_eq_with_work(&station.clock, work)?
                            {
                                real = true;
                                break;
                            }
                        }
                        if real {
                            continue;
                        }
                    }
                    let x = port.point.x.round_with_work(work)?;
                    let y = port.point.y.round_with_work(work)?;
                    let Some([low, high]) = grid.literal_interval_on_exact_carrier(
                        source.map(|p| [&p.x, &p.y]),
                        [&zero, &one],
                        crate::geometry::XY::new(x, y),
                        work,
                    )?
                    else {
                        return Ok(false);
                    };
                    let t = if self.frame.is_literal_seam(x) {
                        // Both signed pieces must meet at the one exact
                        // original seam clock; never project across the cut.
                        if piece.start.x.try_eq_with_work(&port.point.x, work)? {
                            zero.try_clone_with_work(work)?
                        } else if piece.end.x.try_eq_with_work(&port.point.x, work)? {
                            one.try_clone_with_work(work)?
                        } else {
                            return Ok(false);
                        }
                    } else {
                        let (dx, dy) = vector_difference_with_work(&piece.start, &piece.end, work)?;
                        let (px, py) =
                            vector_difference_with_work(&piece.start, &port.point, work)?;
                        let norm = dx
                            .try_product_with_work(&dx, work)?
                            .try_add_with_work(&dy.try_product_with_work(&dy, work)?, work)?;
                        px.try_product_with_work(&dx, work)?
                            .try_add_with_work(&py.try_product_with_work(&dy, work)?, work)?
                            .try_quotient_with_work(&norm, work)?
                    };
                    let below = t.try_cmp_with_work(&low.value, work)?;
                    let above = t.try_cmp_with_work(&high.value, work)?;
                    let excluded =
                        (below.is_le() && !low.closed) || (above.is_ge() && !high.closed);
                    if self.frame.is_literal_seam(x) && (excluded || below.is_lt() || above.is_gt())
                    {
                        return Ok(false);
                    }
                    let t = if excluded {
                        // An open wall has no nearest admissible parameter.
                        // Use the stable inverse-cell interior witness.
                        low.value.try_midpoint_with_work(&high.value, work)?
                    } else if below.is_lt() {
                        low.value
                    } else if above.is_gt() {
                        high.value
                    } else {
                        t
                    };
                    let original = piece.source_range.compose_with_work(&t, &t, work)?.start;
                    let site = PointKey::new(Point::new_raw_xy(
                        if same_topological_coordinate(x, half) {
                            -half
                        } else {
                            x
                        },
                        y,
                    ));
                    entries.push((site, owner.source_edge, original));
                }
            }
        }
        ordering::try_sort_by_with_work(&mut entries, work, |a, b, _| {
            Ok((a.0, a.1.0).cmp(&(b.0, b.1.0)))
        })?;
        for group in entries.chunk_by(|a, b| a.0 == b.0 && a.1 == b.1) {
            let [(site, root, t), tail @ ..] = group else {
                continue;
            };
            for duplicate in tail {
                work.charge_into_error(1)?;
                if !t.try_eq_with_work(&duplicate.2, work)? {
                    return Ok(false);
                }
            }
            chart
                .grid_field_choices
                .entries
                .push((*site, *root, t.try_clone_with_work(work)?));
        }
        Ok(true)
    }
}
