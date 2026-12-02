//! Compare retained original half-fans with actual directed mixed source uses.
//!
//! Original ancestry identifies departures; source physical nodes prevent a
//! bank or branch from being selected by equal coordinates. The mixed successor
//! permutation supplies order, never input IDs or incident-dart enumeration.

use super::{JointRenderDrawing, PreparedGeometryReadback};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::ExactRational;
use crate::geometry::embedding_completion::rounding::PlanarInputCells as _;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::space_conversion::regions::coverage::interfaces::OriginalDeparture;
use crate::geometry::space_conversion::regions::coverage::relation::PairSide;
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, OriginalNativeDomain, OriginalSampleProjection, SurvivingNativeSpan,
    SurvivingNativeUse,
};

impl JointRenderDrawing<'_, '_, '_, '_, '_> {
    /// First failed retained relationship, still naming this same held attempt.
    pub(super) fn check_original_rotations(&self) -> Result<Option<(usize, usize)>> {
        let readbacks = self.source.stages.original_readbacks();
        #[expect(
            clippy::indexing_slicing,
            reason = "contact sides name original groups in this same captured readback roster"
        )]
        let readback = |group: usize| &readbacks[group];
        let mut mixed_nodes = std::collections::BTreeMap::new();
        for (vertex, port) in self.inputs.vertices.iter().enumerate() {
            mixed_nodes
                .entry(self.source.joint_identity(port.group, port.port))
                .or_insert_with(|| {
                    self.cells
                        .input_node_image(u32::try_from(vertex).expect("admitted mixed vertex"))
                });
        }
        let mut domains = std::iter::repeat_with(|| None)
            .take(self.source.stages.groups.len())
            .collect::<Vec<_>>();
        for (pair, groups, contact, expected) in self.source.samples.directory().contact_rotations()
        {
            let failure = Some((pair, expected.contact));
            let mut excluded = [false; 2];
            for (side, group) in PairSide::ALL.into_iter().zip(groups) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "contact group ordinals are aligned with the prepared native domains"
                )]
                let domain = &mut domains[group];
                if domain.is_none() {
                    let source = self.source.stages.group(group);
                    *domain = Some(source.stage.original_native_domain(&source.group.source)?);
                }
                let addresses = contact.original_locations(side).collect::<Vec<_>>();
                *side.select_mut(&mut excluded) = contact_excluded(
                    readback(group),
                    domain
                        .as_ref()
                        .expect("the current native domain was prepared"),
                    &addresses,
                )?;
            }
            if excluded.into_iter().any(|excluded| excluded) {
                // A cross-source fan is absent when either complete current
                // selection excludes this contact. The surviving source still
                // owns its own topology, fields and other relationships.
                continue;
            }
            let mut expected_slots = Vec::new();
            for slot in &expected.slots {
                let mut surviving = Vec::new();
                for departure in slot {
                    let group = departure.side.copied(&groups);
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "expected departures name the same prepared paired group domains"
                    )]
                    let domain = &domains[group];
                    let domain = domain
                        .as_ref()
                        .expect("the current native domain was prepared");
                    if !domain.is_complete() {
                        return Ok(failure);
                    }
                    if selected_departure(domain, departure.dart)? {
                        surviving.push(*departure);
                    }
                }
                if !surviving.is_empty() {
                    expected_slots.push(surviving);
                }
            }
            let mut physical = [None, None];
            let mut mixed = None;
            for (side, group) in PairSide::ALL.into_iter().zip(groups) {
                let source = self.source.stages.group(group);
                let source_site = side.select_mut(&mut physical);
                for address in contact.original_locations(side) {
                    let observations = readback(group).original_observations(&address)?;
                    if matches!(
                        observations.correspondence,
                        OriginalSampleProjection::Unresolved
                    ) {
                        return Ok(failure);
                    }
                    for (port, _) in observations.ports {
                        let node = source.source_coordinate_identity(port);
                        if source_site.is_some_and(|previous| previous != node) {
                            return Ok(failure);
                        }
                        *source_site = Some(node);
                        let identity = self.source.joint_identity(group, port);
                        let Some(&node) = mixed_nodes.get(&identity) else {
                            return Ok(failure);
                        };
                        if mixed.is_some_and(|previous| previous != node) {
                            return Ok(failure);
                        }
                        mixed = Some(node);
                    }
                }
            }
            let (Some(node), [Some(_), Some(_)]) = (mixed, physical) else {
                // Complete current-view exclusion is not inferred from an absent
                // endpoint; surviving interval/point correspondence owns that.
                return Ok(failure);
            };
            let Some(start) = self.cells.incident_darts(node).next() else {
                if expected_slots.is_empty() {
                    continue;
                }
                return Ok(failure);
            };
            let mut actual = Vec::new();
            let mut reflected = None;
            let mut current = start;
            loop {
                let mut slot = Vec::new();
                for native in self.cells.input_uses((current / 2) as usize) {
                    for use_ in self.inputs.edge_uses(native.input) {
                        let Some((side, _)) = PairSide::ALL
                            .into_iter()
                            .zip(groups)
                            .find(|&(_, group)| group == use_.group)
                        else {
                            continue;
                        };
                        let source = self.source.stages.group(use_.group);
                        // Compose source interval -> canonical input -> mixed dart.
                        let reversed = native.reversed ^ use_.reversed ^ (current & 1 != 0);
                        let [first, last] = &use_.interval.samples;
                        let endpoint = if reversed { last } else { first };
                        let port = endpoint.port;
                        if Some(source.source_coordinate_identity(port)) != side.copied(&physical) {
                            return Ok(failure);
                        }
                        let Some(ancestry) = source
                            .stage
                            .original_interval_uses(&source.group.source, &use_.interval)?
                        else {
                            return Ok(failure);
                        };
                        let mut departure = None;
                        let has_originals = !ancestry.is_empty();
                        if has_originals {
                            let Some(orientation) =
                                source.interval_reversed(use_.interval.span, &ancestry)?
                            else {
                                return Ok(failure);
                            };
                            let orientation = orientation ^ side.copied(&expected.native_reversed);
                            if reflected.is_some_and(|previous| previous != orientation) {
                                return Ok(failure);
                            }
                            reflected = Some(orientation);
                        }
                        for interval in ancestry {
                            let [
                                OriginalGeometryLocation::NativeSpan {
                                    span: a,
                                    parameter: first,
                                },
                                OriginalGeometryLocation::NativeSpan {
                                    span: b,
                                    parameter: last,
                                },
                            ] = interval
                            else {
                                continue;
                            };
                            if a != b || source.group.geometry.interface(a).is_none() {
                                continue;
                            }
                            let (at, next) = if reversed {
                                (last, first)
                            } else {
                                (first, last)
                            };
                            let native_end = if at.is_zero() && next.try_cmp(&at)?.is_gt() {
                                0
                            } else if at.is_one() && next.try_cmp(&at)?.is_lt() {
                                1
                            } else {
                                return Ok(failure);
                            };
                            let value = OriginalDeparture {
                                side,
                                dart: u32::try_from(a)
                                    .expect("admitted original span")
                                    .wrapping_mul(2)
                                    ^ native_end,
                            };
                            if departure.is_some_and(|previous| previous != value) {
                                return Ok(failure);
                            }
                            departure = Some(value);
                        }
                        if let Some(departure) = departure {
                            if slot.contains(&departure) {
                                // Several independent current uses cannot acquire
                                // one physical departure merely by a root match.
                                return Ok(failure);
                            }
                            slot.push(departure);
                        } else if has_originals {
                            // Root-only ancestry needs its actual native-use loan.
                            return Ok(failure);
                        }
                    }
                }
                if !slot.is_empty() {
                    actual.push(slot);
                }
                current = self.cells.successor(current ^ 1);
                if current == start {
                    break;
                }
            }
            if reflected == Some(true) {
                actual.reverse();
            }
            if !same_rotation(&expected_slots, &actual) {
                return Ok(failure);
            }
        }
        Ok(None)
    }
}

/// A retained original departure survives only if an actual selected native
/// span reaches its endpoint with nonzero extent. A singleton keeps the point,
/// not either original half-edge.
fn selected_departure(domain: &OriginalNativeDomain<'_>, dart: u32) -> Result<bool> {
    let span = (dart / 2) as usize;
    for use_ in domain.uses(span) {
        let SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) = use_ else {
            continue;
        };
        if interval.retains_departure(dart)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Complete current selection can retire an original contact's local fan.
///
/// The source resolves every address in its own current clock. Complete
/// correspondence with no represented ports is actual exclusion.
fn contact_excluded(
    readback: &PreparedGeometryReadback<'_>,
    domain: &OriginalNativeDomain<'_>,
    addresses: &[OriginalGeometryLocation],
) -> Result<bool> {
    if domain.excludes_all_geometry() {
        return Ok(true);
    }
    if !domain.is_complete() || addresses.is_empty() {
        return Ok(false);
    }
    for address in addresses {
        let observations = readback.original_observations(address)?;
        if matches!(
            observations.correspondence,
            OriginalSampleProjection::Unresolved
        ) || !observations.ports.is_empty()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Cyclic equality allows a different start, never a different shared-slot fold.
fn same_rotation(expected: &[Vec<OriginalDeparture>], actual: &[Vec<OriginalDeparture>]) -> bool {
    if expected.len() != actual.len() {
        return false;
    }
    let same_slot = |a: &[OriginalDeparture], b: &[OriginalDeparture]| {
        a.len() == b.len() && a.iter().all(|departure| b.contains(departure))
    };
    actual.is_empty()
        || (0..actual.len()).any(|start| {
            let (before, after) = actual.split_at(start);
            expected
                .iter()
                .zip(after.iter().chain(before))
                .all(|(expected, actual)| same_slot(expected, actual))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restricted_original_interval_retains_only_its_live_endpoint_departure() {
        use crate::geometry::space_conversion::regions::RegionSource as _;
        use crate::geometry::space_conversion::regions::source_view::{
            BankAssembly, BankPiece, BankPieceBindings, DerivedBankView, SourceView,
        };
        use crate::geometry::{Bounds, ExpansionBudget, OriginalSource, TopologyDomain};

        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING(0 -1,0 1)").unwrap()],
            &mut ExpansionBudget::for_input("coverage", "restricted native departure"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let first = source
            .sample_native_fraction(0, &ExactRational::zero())
            .unwrap();
        let first_is_lower =
            crate::geometry::same_topological_coordinate(first[1].round().unwrap(), -1.0);
        let view = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let piece = BankPiece::restrict(
                source,
                Bounds::new_raw(-1.0, -1.0, 1.0, 0.0),
                &source.conversion_selection(),
                |_, _| Ok(BankPieceBindings::default()),
            )?;
            Ok(BankAssembly::disjoint(vec![piece]))
        })
        .unwrap();
        let view: SourceView<_> = SourceView::Banked(view);
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        assert!(!domain.excludes_all_geometry());
        assert_eq!(selected_departure(&domain, 0).unwrap(), first_is_lower);
        assert_eq!(selected_departure(&domain, 1).unwrap(), !first_is_lower);
    }

    #[test]
    fn source_rotation_allows_cyclic_start_but_preserves_each_shared_slot_and_branch() {
        let carrier = |dart| OriginalDeparture {
            side: PairSide::Carrier,
            dart,
        };
        let foreign = |dart| OriginalDeparture {
            side: PairSide::Foreign,
            dart,
        };
        let expected = vec![
            vec![carrier(2), foreign(7)],
            vec![foreign(5)],
            vec![carrier(4)],
            vec![carrier(8)],
        ];
        let mut shifted = expected.clone();
        shifted.rotate_left(2);
        shifted[2].reverse();
        assert!(same_rotation(&expected, &shifted));

        let mut wrong_order = expected.clone();
        wrong_order.swap(1, 2);
        assert!(!same_rotation(&expected, &wrong_order));
        let folded = vec![
            vec![carrier(2), foreign(7)],
            vec![foreign(5), carrier(4)],
            vec![carrier(8)],
        ];
        assert!(!same_rotation(&expected, &folded));
        let mut missing = expected.clone();
        missing[0].pop();
        assert!(!same_rotation(&expected, &missing));
        let mut other_branch = expected.clone();
        other_branch[3] = vec![carrier(10)];
        assert!(!same_rotation(&expected, &other_branch));
    }
}
