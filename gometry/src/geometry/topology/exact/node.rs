use super::events::compare_cut_events;
use super::keys::find_chart_port_with_work;
use super::{
    AtomOccurrence, ChartNoder, ChartNodingSource, ChartPort, ChartPortId, CutEvent,
    ExactChartAtom, ExactChartPoint, ExactGeographicChartInventory, ExactQuotientKey,
    ExactSpanOwner, FallibleAvl, NodedExactChart, NodingGrowth, ProofNodingGrowth, QuotientNode,
    QuotientNodeId, SourceEdgeId, compare_quotient_keys, quotient_key,
};
use crate::collections::csr::CsrBuilder;
use crate::error::{ResourceError, Result};
#[cfg(test)]
use crate::geometry::ExpansionBudget;
use crate::geometry::segment_index::sweep::for_each_candidate_pair_with_work;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::tessellation::exact::ExactRational;
#[cfg(test)]
use crate::work::Unmetered;
use crate::work::Work;

impl ExactGeographicChartInventory {
    #[cfg(test)]
    pub(in crate::geometry::topology) fn node(
        &self,
        budget: &mut ExpansionBudget,
    ) -> Result<NodedExactChart> {
        let mut work = Unmetered;
        self.node_with_work(budget, &mut work)
    }
}

fn compare_cuts_with_work(
    left: &CutEvent,
    right: &CutEvent,
    work: &mut impl Work,
) -> Result<std::cmp::Ordering> {
    work.charge_into_error(1)?;
    compare_cut_events(left, right)
}

fn compare_keys_with_work(
    left: &ExactQuotientKey,
    right: &ExactQuotientKey,
    work: &mut impl Work,
) -> Result<std::cmp::Ordering> {
    work.charge_into_error(1)?;
    compare_quotient_keys(left, right)
}

impl<S: ChartNodingSource> ChartNoder<'_, S> {
    #[expect(
        clippy::indexing_slicing,
        reason = "piece, port, quotient-node, and atom IDs index dense columns emitted by this noder"
    )]
    pub(in crate::geometry::topology) fn node_with_work<W: Work>(
        &self,
        budget: &mut impl NodingGrowth,
        work: &mut W,
    ) -> Result<NodedExactChart> {
        let cut_capacity = self
            .pieces
            .len()
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(cut_capacity).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut cuts = FallibleAvl::with_capacity(cut_capacity);
        for piece in self.pieces {
            work.charge_into_error(1)?;
            cuts.insert_with_work(
                CutEvent {
                    piece: piece.id,
                    parameter: ExactRational::zero(),
                    point: piece.start.clone(),
                },
                work,
                &mut compare_cuts_with_work,
            )?;
            cuts.insert_with_work(
                CutEvent {
                    piece: piece.id,
                    parameter: ExactRational::one(),
                    point: piece.end.clone(),
                },
                work,
                &mut compare_cuts_with_work,
            )?;
        }
        let source_keys = self.source_quotient_keys_with_work(work)?;
        let node_capacity = source_keys
            .len()
            .checked_add(self.pieces.len())
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(node_capacity).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut constructed_nodes = FallibleAvl::with_capacity(node_capacity);
        for key in source_keys {
            constructed_nodes.insert_with_work(key, work, &mut compare_keys_with_work)?;
        }
        for piece in self.pieces {
            work.charge_into_error(1)?;
            if !piece.source_range.start.is_zero() {
                let key = quotient_key(self.frame, &piece.start)?;
                if constructed_nodes.insert_with_work(key, work, &mut compare_keys_with_work)? {
                    budget.charge_generated(1)?;
                }
            }
            if !piece.source_range.end.is_one() {
                let key = quotient_key(self.frame, &piece.end)?;
                if constructed_nodes.insert_with_work(key, work, &mut compare_keys_with_work)? {
                    budget.charge_generated(1)?;
                }
            }
        }
        let complete =
            self.refine_contacts::<false, W>(&mut cuts, &mut constructed_nodes, budget, work)?;
        debug_assert!(complete, "full noding retains all discovered interior cuts");
        let cut_order = cuts.in_order_indices_with_work(work)?;
        work.charge_into_error(
            u64::try_from(self.pieces.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut occurrences = Vec::with_capacity(self.pieces.len());
        let mut previous_piece = None;
        let mut previous_cut: Option<usize> = None;
        for cut_index in cut_order {
            work.charge_into_error(1)?;
            let cut = &cuts.nodes[cut_index].value;
            if previous_piece != Some(cut.piece) {
                previous_piece = Some(cut.piece);
                previous_cut = None;
            }
            if let Some(start_index) = previous_cut {
                let start = &cuts.nodes[start_index].value;
                work.charge_into_error(1)?;
                if !start.point.same_position(&cut.point)? {
                    let piece = &self.pieces[cut.piece.0 as usize];
                    work.charge_into_error(1)?;
                    occurrences.push(AtomOccurrence {
                        start: start.point.clone(),
                        end: cut.point.clone(),
                        source_edge: piece.source_edge,
                        source_range: piece.source_range.compose_with_work(
                            &start.parameter,
                            &cut.parameter,
                            work,
                        )?,
                        lift: piece.lift,
                    });
                }
            }
            previous_cut = Some(cut_index);
        }

        self.materialize_occurrences_with_work(occurrences, budget, work)
    }

    /// Return the exact prescribed pieces only if ordinary, seam-alias and
    /// explicit-point refinement introduce no interior cut on any piece.
    /// Existing endpoint joins (including bundles) still need the caller's
    /// own partition/host proof. Only proof geometry is built or charged.
    pub(in crate::geometry::topology::exact) fn node_prescribed_partitions(
        &self,
        work: &mut impl Work,
    ) -> Result<Option<NodedExactChart>> {
        // Endpoint events are checked but never inserted by refinement.
        // Empty banks therefore detect an additional cut without staging
        // known ends or reconstructing their source clocks on success.
        if !self.refine_contacts::<true, _>(
            &mut FallibleAvl::with_capacity(0),
            &mut FallibleAvl::with_capacity(0),
            &mut ProofNodingGrowth,
            work,
        )? {
            return Ok(None);
        }
        self.known_pieces_with_work(work).map(Some)
    }

    /// Discover contacts in the established broadphase; prescribed mode uses
    /// an initially empty cut bank and can decline at the first interior cut.
    #[expect(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "proxy and exact piece ordinals are aligned and bounded by the admitted census"
    )]
    fn refine_contacts<const PRESCRIBED: bool, W: Work>(
        &self,
        cuts: &mut FallibleAvl<CutEvent>,
        constructed_nodes: &mut FallibleAvl<ExactQuotientKey>,
        budget: &mut impl NodingGrowth,
        work: &mut W,
    ) -> Result<bool> {
        if PRESCRIBED {
            // No source/cut staging precedes proof-only refinement. Admit
            // its three parallel broadphase columns before reserving them.
            work.charge_product_into_error(self.pieces.len(), 3)?;
        }
        let mut proxy_piece_ids = Vec::with_capacity(self.pieces.len());
        let mut proxies = Vec::with_capacity(self.pieces.len());
        let mut proxyable = Vec::with_capacity(self.pieces.len());
        for piece in self.pieces {
            work.charge_into_error(1)?;
            let proxy = if PRESCRIBED {
                piece.outward_proxy_with_work(work)?
            } else {
                piece.outward_proxy()?
            };
            if let Some(proxy) = proxy {
                proxy_piece_ids.push(piece.id.0 as usize);
                proxies.push(proxy);
                proxyable.push(true);
            } else {
                proxyable.push(false);
            }
        }
        u32::try_from(proxies.len()).map_err(|_| ResourceError::SizeOverflow)?;

        let mut visit = |pair, work: &mut W| -> Result<std::ops::ControlFlow<()>> {
            self.refine_piece_pair(
                pair,
                None,
                cuts,
                constructed_nodes,
                &mut compare_cuts_with_work,
                &mut compare_keys_with_work,
                budget,
                work,
            )?;
            Ok(if PRESCRIBED && !cuts.nodes.is_empty() {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            })
        };
        if for_each_candidate_pair_with_work(
            &proxies,
            |index| index as u32,
            work,
            |left, right, work| {
                work.charge_into_error(1)?;
                visit([proxy_piece_ids[left], proxy_piece_ids[right]], work)
            },
        )?
        .is_break()
        {
            return Ok(false);
        }

        // Proxy-declined pieces have no conservative broadphase interval.
        // Enumerate every pair involving one, without imposing a candidate cap.
        for left in 0..self.pieces.len() {
            work.charge_into_error(1)?;
            if proxyable[left] {
                continue;
            }
            for (right, &is_proxyable) in proxyable.iter().enumerate().take(left) {
                work.charge_into_error(1)?;
                if is_proxyable && visit([right, left], work)?.is_break() {
                    return Ok(false);
                }
            }
            for right in left + 1..self.pieces.len() {
                work.charge_into_error(1)?;
                if visit([left, right], work)?.is_break() {
                    return Ok(false);
                }
            }
        }
        self.refine_seam_aliases(
            cuts,
            constructed_nodes,
            &mut compare_cuts_with_work,
            &mut compare_keys_with_work,
            budget,
            work,
        )?;
        if PRESCRIBED && !cuts.nodes.is_empty() {
            return Ok(false);
        }
        self.refine_source_points(
            cuts,
            &mut compare_cuts_with_work,
            &proxy_piece_ids,
            &proxies,
            &proxyable,
            work,
        )?;

        Ok(!PRESCRIBED || cuts.nodes.is_empty())
    }

    /// Assemble the caller's existing chart pieces without discovering contacts.
    ///
    /// Representation seam splits were already established by collection. This
    /// path does not visit candidate pairs, refine source points, or add contact
    /// events. Its consumer must reject improper known incidence before using
    /// rotation or global faces.
    pub(in crate::geometry::topology) fn known_pieces_with_work(
        &self,
        work: &mut impl Work,
    ) -> Result<NodedExactChart> {
        work.charge_product_into_error(self.pieces.len(), 1)?;
        let mut occurrences = Vec::with_capacity(self.pieces.len());
        for piece in self.pieces {
            work.charge_into_error(1)?;
            if !piece.start.try_eq_with_work(&piece.end, work)? {
                occurrences.push(AtomOccurrence {
                    start: piece.start.try_clone_with_work(work)?,
                    end: piece.end.try_clone_with_work(work)?,
                    source_edge: piece.source_edge,
                    source_range: super::ExactSourceRange {
                        start: piece.source_range.start.try_clone_with_work(work)?,
                        end: piece.source_range.end.try_clone_with_work(work)?,
                    },
                    lift: piece.lift,
                });
            }
        }
        // These are proof-view representation cuts of an already-sized
        // candidate, not generated output controlled by approximation tolerance.
        self.materialize_occurrences_with_work(occurrences, &mut ProofNodingGrowth, work)
    }

    /// Intern admitted occurrence ports and retain their original directed uses.
    #[expect(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "dense occurrence, port and node columns are created together"
    )]
    fn materialize_occurrences_with_work(
        &self,
        occurrences: Vec<AtomOccurrence>,
        budget: &mut impl NodingGrowth,
        work: &mut impl Work,
    ) -> Result<NodedExactChart> {
        let port_capacity = occurrences
            .len()
            .checked_mul(2)
            .and_then(|count| self.source.edge_count().checked_mul(2)?.checked_add(count))
            .and_then(|count| count.checked_add(self.source.point_count()))
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(port_capacity).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut port_points = Vec::with_capacity(port_capacity);
        for occurrence in &occurrences {
            work.charge_into_error(2)?;
            port_points.extend([occurrence.start.clone(), occurrence.end.clone()]);
        }
        for edge in 0..self.source.edge_count() {
            for point in self.source.edge_points(SourceEdgeId(edge as u32)) {
                work.charge_into_error(1)?;
                port_points.push(point);
            }
        }
        for point in 0..self.source.point_count() {
            work.charge_into_error(1)?;
            port_points.push(self.source.point(point));
        }
        try_sort_by_with_work(&mut port_points, work, |left, right, work| {
            work.charge_into_error(1)?;
            left.compare_lex(right)
        })?;
        work.charge_into_error(
            u64::try_from(port_points.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut unique_ports: Vec<ExactChartPoint> = Vec::with_capacity(port_points.len());
        for point in port_points {
            work.charge_into_error(1)?;
            let duplicate = if let Some(previous) = unique_ports.last() {
                work.charge_into_error(1)?;
                previous.compare_lex(&point)?.is_eq()
            } else {
                false
            };
            if duplicate {
                continue;
            }
            unique_ports.push(point);
        }
        work.charge_into_error(
            u64::try_from(unique_ports.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut ports = Vec::with_capacity(unique_ports.len());
        for (index, point) in unique_ports.into_iter().enumerate() {
            work.charge_into_error(1)?;
            ports.push(ChartPort {
                id: ChartPortId(u32::try_from(index).map_err(|_| ResourceError::SizeOverflow)?),
                point,
                node: QuotientNodeId(0),
            });
        }

        work.charge_into_error(
            u64::try_from(self.source.edge_count()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut source_edge_ports = Vec::with_capacity(self.source.edge_count());
        for edge in 0..self.source.edge_count() {
            work.charge_into_error(1)?;
            let [start, end] = self.source.edge_points(SourceEdgeId(edge as u32));
            source_edge_ports.push([
                find_chart_port_with_work(&ports, &start, work)?,
                find_chart_port_with_work(&ports, &end, work)?,
            ]);
        }
        work.charge_into_error(
            u64::try_from(self.source.point_count()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut source_point_ports = Vec::with_capacity(self.source.point_count());
        for point in 0..self.source.point_count() {
            work.charge_into_error(1)?;
            source_point_ports.push(find_chart_port_with_work(
                &ports,
                &self.source.point(point),
                work,
            )?);
        }

        work.charge_into_error(
            u64::try_from(ports.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut quotient_keys = Vec::with_capacity(ports.len());
        for port in &ports {
            work.charge_into_error(1)?;
            quotient_keys.push((quotient_key(self.frame, &port.point)?, port.id));
        }
        try_sort_by_with_work(&mut quotient_keys, work, |left, right, work| {
            work.charge_into_error(1)?;
            compare_quotient_keys(&left.0, &right.0)
                .map(|order| order.then_with(|| left.1.cmp(&right.1)))
        })?;
        work.charge_into_error(
            u64::try_from(quotient_keys.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut nodes = Vec::with_capacity(quotient_keys.len());
        work.charge_into_error(
            u64::try_from(ports.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut node_ports = CsrBuilder::<_, usize>::with_capacity(ports.len(), 0);
        let mut port_cursor = 0;
        while port_cursor < quotient_keys.len() {
            work.charge_into_error(1)?;
            let node_id = QuotientNodeId(
                u32::try_from(nodes.len()).map_err(|_| ResourceError::SizeOverflow)?,
            );
            let key = quotient_keys[port_cursor].0.clone();
            while port_cursor < quotient_keys.len() {
                work.charge_into_error(1)?;
                if !compare_quotient_keys(&key, &quotient_keys[port_cursor].0)?.is_eq() {
                    break;
                }
                let port = quotient_keys[port_cursor].1;
                ports[port.0 as usize].node = node_id;
                node_ports.values_mut().push(port);
                port_cursor += 1;
            }
            node_ports.push_end(node_ports.len())?;
            nodes.push(QuotientNode { id: node_id, key });
        }

        work.charge_into_error(
            u64::try_from(occurrences.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut atom_occurrences = Vec::with_capacity(occurrences.len());
        for occurrence in occurrences {
            work.charge_into_error(1)?;
            let start = find_chart_port_with_work(&ports, &occurrence.start, work)?;
            let end = find_chart_port_with_work(&ports, &occurrence.end, work)?;
            let (ports, reversed) = if start <= end {
                ([start, end], false)
            } else {
                ([end, start], true)
            };
            atom_occurrences.push((
                ports,
                occurrence.source_edge,
                occurrence.source_range,
                occurrence.lift,
                reversed,
            ));
        }
        try_sort_by_with_work(&mut atom_occurrences, work, |left, right, work| {
            work.charge_into_error(1)?;
            let endpoints = left.0.cmp(&right.0);
            if !endpoints.is_eq() {
                return Ok(endpoints);
            }
            let source = left.1.cmp(&right.1);
            if !source.is_eq() {
                return Ok(source);
            }
            let start = left.2.start.try_cmp_with_work(&right.2.start, work)?;
            if !start.is_eq() {
                return Ok(start);
            }
            let end = left.2.end.try_cmp_with_work(&right.2.end, work)?;
            Ok(if end.is_eq() {
                left.3.cmp(&right.3).then_with(|| left.4.cmp(&right.4))
            } else {
                end
            })
        })?;
        work.charge_into_error(
            u64::try_from(atom_occurrences.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut atoms = Vec::with_capacity(atom_occurrences.len());
        let mut occurrences = atom_occurrences.into_iter().peekable();
        while let Some(first) = occurrences.peek() {
            work.charge_into_error(1)?;
            let endpoints = first.0;
            let mut owners = Vec::new();
            while let Some((_, source_edge, source_range, lift, reversed)) =
                occurrences.next_if(|entry| entry.0 == endpoints)
            {
                work.charge_into_error(1)?;
                owners.push(ExactSpanOwner {
                    source_edge,
                    source_range,
                    reversed,
                    lift,
                });
            }
            atoms.push(ExactChartAtom {
                ports: endpoints,
                owners: owners.into_boxed_slice(),
            });
        }

        let distinct_sources = self.distinct_source_piece_count_with_work(work)?;
        let net_atom_growth = atoms.len().saturating_sub(distinct_sources);
        budget.charge_generated(net_atom_growth)?;

        Ok(NodedExactChart {
            grid_field_choices: super::derived::ChartGridFieldChoices::default(),
            grid_forced_wires: Vec::new(),
            grid_polar_station: None,
            grid_fixed_axial_sources: Vec::new(),
            ports: ports.into_boxed_slice(),
            nodes: nodes.into_boxed_slice(),
            node_ports: node_ports.finish_rows()?,
            atoms: atoms.into_boxed_slice(),
            source_edge_ports: source_edge_ports.into_boxed_slice(),
            source_point_ports: source_point_ports.into_boxed_slice(),
        })
    }

    fn source_quotient_keys_with_work<W: Work>(
        &self,
        work: &mut W,
    ) -> Result<Vec<ExactQuotientKey>> {
        let source_endpoints = self
            .source
            .edge_count()
            .checked_mul(2)
            .and_then(|count| count.checked_add(self.source.point_count()))
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(source_endpoints).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut keys = Vec::with_capacity(source_endpoints);
        for edge in 0..self.source.edge_count() {
            for point in self.source.edge_points(SourceEdgeId(edge as u32)) {
                work.charge_into_error(1)?;
                keys.push(quotient_key(self.frame, &point)?);
            }
        }
        for point in 0..self.source.point_count() {
            work.charge_into_error(1)?;
            keys.push(quotient_key(self.frame, &self.source.point(point))?);
        }
        try_sort_by_with_work(&mut keys, work, |left, right, work| {
            work.charge_into_error(1)?;
            compare_quotient_keys(left, right)
        })?;
        work.charge_into_error(
            u64::try_from(keys.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut unique = Vec::with_capacity(keys.len());
        for key in keys {
            work.charge_into_error(1)?;
            let duplicate = if let Some(previous) = unique.last() {
                work.charge_into_error(1)?;
                compare_quotient_keys(previous, &key)?.is_eq()
            } else {
                false
            };
            if duplicate {
                continue;
            }
            unique.push(key);
        }
        Ok(unique)
    }

    /// Unique admitted source carriers before constructive atom growth.
    pub(in crate::geometry::topology) fn distinct_source_piece_count_with_work<W: Work>(
        &self,
        work: &mut W,
    ) -> Result<usize> {
        work.charge_into_error(
            u64::try_from(self.pieces.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut endpoints = Vec::with_capacity(self.pieces.len());
        for piece in self.pieces {
            work.charge_into_error(1)?;
            let (start, end) = if piece.start.compare_lex(&piece.end)?.is_le() {
                (piece.start.clone(), piece.end.clone())
            } else {
                (piece.end.clone(), piece.start.clone())
            };
            endpoints.push((start, end));
        }
        try_sort_by_with_work(&mut endpoints, work, |left, right, work| {
            work.charge_into_error(1)?;
            let start = left.0.compare_lex(&right.0)?;
            Ok(if start.is_eq() {
                left.1.compare_lex(&right.1)?
            } else {
                start
            })
        })?;
        let mut unique = 0_usize;
        let mut previous: Option<(ExactChartPoint, ExactChartPoint)> = None;
        for piece in endpoints {
            work.charge_into_error(1)?;
            let same = if let Some(previous) = &previous {
                previous.0.same_position(&piece.0)? && previous.1.same_position(&piece.1)?
            } else {
                false
            };
            if same {
                continue;
            }
            unique = unique.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            previous = Some(piece);
        }
        Ok(unique)
    }
}
