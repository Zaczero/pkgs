//! Sparse node/station aliases and unresolved immutable intent for one source image.
//!
//! Attaching an original recipe to an existing node neither executes geometry
//! nor grants fields. Incomplete source correspondence survives suspension and
//! readback independently of how many current uses were successfully found.

use std::collections::BTreeMap;

use super::{
    OriginalGeometryLocation, OriginalGeometryProjection, OriginalSampleProjection,
    OriginalSampleSet, SourceCutAdmission, compare_original, partition_parameters,
};
use crate::error::Result;
use crate::geometry::OriginalSource;
use crate::geometry::space_conversion::regions::source_view::SourceView;
use crate::geometry::space_conversion::regions::{RefinementProgress, RegionSource};

/// Known node/station bindings and unresolved metadata, allocated only when needed.
#[derive(Default)]
pub(in crate::geometry::space_conversion::regions) struct OriginalGeometryIntents {
    bindings: Option<Box<Bindings>>,
}

#[derive(Default)]
struct Bindings {
    nodes: BTreeMap<u32, Vec<OriginalGeometryLocation>>,
    /// Original locations attached to an observed practical interior station.
    /// Whole source replacement retires these image-local port associations.
    ports: BTreeMap<usize, Vec<OriginalGeometryLocation>>,
    pending: Vec<OriginalGeometryLocation>,
}

/// Locate an address in one ordered intent set without requiring a hash or
/// infallible equality on its station.
fn find_address(
    addresses: &[OriginalGeometryLocation],
    address: &OriginalGeometryLocation,
) -> Result<Result<usize, usize>> {
    let index = partition_parameters(addresses, |stored| {
        Ok(compare_original(stored, address)?.is_lt())
    })?;
    if let Some(stored) = addresses.get(index)
        && compare_original(stored, address)?.is_eq()
    {
        Ok(Ok(index))
    } else {
        Ok(Err(index))
    }
}

fn insert_address(
    addresses: &mut Vec<OriginalGeometryLocation>,
    address: &OriginalGeometryLocation,
) -> Result<bool> {
    let Err(index) = find_address(addresses, address)? else {
        return Ok(false);
    };
    addresses.insert(index, address.clone());
    Ok(true)
}

impl OriginalGeometryIntents {
    /// Borrow the authoritative practical-station aliases for phase-local readback.
    pub(super) fn bound_ports(&self) -> impl Iterator<Item = (usize, &[OriginalGeometryLocation])> {
        self.bindings.iter().flat_map(|bindings| {
            bindings
                .ports
                .iter()
                .map(|(&port, addresses)| (port, addresses.as_slice()))
        })
    }

    /// Retire discarded image ports while keeping their required original intent.
    pub(in crate::geometry::space_conversion::regions) fn retire_ports(
        &mut self,
        first: usize,
    ) -> Result<()> {
        let Some(bindings) = self.bindings.as_mut() else {
            return Ok(());
        };
        let mut retired = bindings
            .ports
            .range(first..)
            .flat_map(|(_, aliases)| aliases);
        let Some(address) = retired.next() else {
            return Ok(());
        };
        let mut pending = bindings.pending.clone();
        pending.push(address.clone());
        pending.extend(retired.cloned());
        super::order_original_addresses(&mut pending)?;
        bindings.pending = pending;
        drop(bindings.ports.split_off(&first));
        Ok(())
    }

    /// Original locations numerically normalized to this current station.
    pub(in crate::geometry::space_conversion::regions) fn port_addresses(
        &self,
        port: usize,
    ) -> impl Iterator<Item = &OriginalGeometryLocation> {
        self.bindings.iter().flat_map(move |bindings| {
            bindings
                .ports
                .get(&port)
                .into_iter()
                .flat_map(|addresses| addresses.iter())
        })
    }

    /// Preserve original intent without duplicating an already represented station.
    pub(super) fn bind_port(
        &mut self,
        port: usize,
        address: &OriginalGeometryLocation,
    ) -> Result<bool> {
        let addresses = self
            .bindings
            .get_or_insert_default()
            .ports
            .entry(port)
            .or_default();
        insert_address(addresses, address)
    }

    /// Immutable intent already attached to this genuine source-node identity.
    pub(in crate::geometry::space_conversion::regions) fn node_addresses(
        &self,
        node: u32,
    ) -> impl Iterator<Item = &OriginalGeometryLocation> {
        self.bindings.iter().flat_map(move |bindings| {
            bindings
                .nodes
                .get(&node)
                .into_iter()
                .flat_map(|addresses| addresses.iter())
        })
    }

    /// Bind the caller's immutable recipe to a genuine existing current node.
    pub(super) fn bind_node(
        &mut self,
        node: u32,
        address: &OriginalGeometryLocation,
    ) -> Result<bool> {
        let addresses = self
            .bindings
            .get_or_insert_default()
            .nodes
            .entry(node)
            .or_default();
        insert_address(addresses, address)
    }

    /// Record completeness independently of callback count or sibling success.
    pub(super) fn record(
        &mut self,
        address: &OriginalGeometryLocation,
        status: OriginalSampleProjection,
    ) -> Result<bool> {
        match status {
            OriginalSampleProjection::Unresolved => {
                let pending = &mut self.bindings.get_or_insert_default().pending;
                insert_address(pending, address)
            },
            OriginalSampleProjection::Complete => {
                let Some(bindings) = self.bindings.as_mut() else {
                    return Ok(false);
                };
                let Ok(index) = find_address(&bindings.pending, address)? else {
                    return Ok(false);
                };
                bindings.pending.remove(index);
                if bindings.pending.is_empty()
                    && bindings.nodes.is_empty()
                    && bindings.ports.is_empty()
                {
                    self.bindings = None;
                }
                Ok(true)
            },
        }
    }

    /// No successful sibling can discharge an unresolved original use.
    pub(in crate::geometry::space_conversion::regions) fn has_pending(&self) -> bool {
        self.bindings
            .as_ref()
            .is_some_and(|bindings| !bindings.pending.is_empty())
    }

    /// Required original addresses whose current uses still need mapped stations.
    pub(in crate::geometry::space_conversion::regions) fn pending_addresses(
        &self,
    ) -> &[OriginalGeometryLocation] {
        self.bindings
            .as_ref()
            .map_or(&[], |bindings| bindings.pending.as_slice())
    }

    /// Export only immutable intent; current node identities remain image-local.
    pub(super) fn append_samples(&self, samples: &mut OriginalSampleSet) {
        if let Some(bindings) = &self.bindings {
            samples
                .locations
                .extend(bindings.nodes.values().flatten().cloned());
            samples
                .locations
                .extend(bindings.ports.values().flatten().cloned());
            samples
                .unresolved_locations
                .extend(bindings.pending.iter().cloned());
        }
    }

    /// Include source-owned aliases without reconstructing them from fields.
    pub(super) fn append_node_originals(
        &self,
        source: &impl OriginalGeometryProjection,
        original: &OriginalSource,
        samples: &mut OriginalSampleSet,
    ) -> Result<()> {
        if let Some(bindings) = &self.bindings {
            for (&node, addresses) in &bindings.nodes {
                if matches!(
                    source.visit_node_originals(original, node, &mut |address| {
                        samples.locations.push(address);
                        Ok(())
                    })?,
                    OriginalSampleProjection::Unresolved
                ) {
                    samples
                        .unresolved_locations
                        .extend(addresses.iter().cloned());
                }
            }
        }
        Ok(())
    }

    /// Source-only readback for the genuine zero-dimensional fast path.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions) fn site_samples<C: RegionSource>(
        &self,
        source: &C,
        original: &OriginalSource,
    ) -> Result<OriginalSampleSet>
    where
        for<'source> SourceView<&'source C>: OriginalGeometryProjection,
    {
        let mut samples = OriginalSampleSet::default();
        self.append_samples(&mut samples);
        self.append_node_originals(&SourceView::Native(source), original, &mut samples)?;
        samples.normalize()?;
        Ok(samples)
    }
}

/// Attach node-only intent to already observed sites without mapping or fields.
///
/// The original source and the existing live-node directory remain authoritative.
/// A span destination or unenrolled node remains an explicit owning continuation,
/// never a fabricated point execution or silently successful empty insertion.
pub(in crate::geometry::space_conversion::regions) fn insert_site_geometry<C: RegionSource>(
    source: &C,
    live: &[u32],
    intents: &mut OriginalGeometryIntents,
    original: &OriginalSource,
    addresses: &[OriginalGeometryLocation],
) -> Result<SourceCutAdmission>
where
    for<'source> SourceView<&'source C>: OriginalGeometryProjection,
{
    let view = SourceView::Native(source);
    let preparation = super::OriginalGeometryPreparation::new(&view, original);
    let mut progress = RefinementProgress::default();
    let mut destinations = Vec::new();
    for address in addresses {
        let mut status = view.visit_original_geometry_prepared(
            &preparation,
            address,
            &mut |_| None,
            None,
            &mut |destination| {
                destinations.push(destination);
                Ok(())
            },
        )?;
        #[expect(
            clippy::iter_with_drain,
            reason = "release each owned placement after binding while retaining the destination scratch for subsequent source addresses"
        )]
        for destination in destinations.drain(..) {
            match destination.current_node(&view) {
                Some(node) if live.binary_search(&node).is_ok() => {
                    if intents.bind_node(node, address)? {
                        progress.primitive_steps = progress.primitive_steps.wrapping_add(1);
                    }
                    if matches!(
                        view.visit_node_originals(original, node, &mut |_| Ok(()))?,
                        OriginalSampleProjection::Unresolved
                    ) {
                        status = OriginalSampleProjection::Unresolved;
                    }
                },
                Some(_) | None => {
                    status = OriginalSampleProjection::Unresolved;
                },
            }
        }
        if intents.record(address, status)? {
            progress.primitive_steps = progress.primitive_steps.wrapping_add(1);
        }
    }
    Ok(if intents.has_pending() {
        SourceCutAdmission::NeedsProjection(progress)
    } else {
        SourceCutAdmission::Admitted(progress)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::{ExactRational, ExpansionBudget, TopologyDomain};

    fn snapshot(state: &OriginalGeometryIntents) -> OriginalSampleSet {
        let mut samples = OriginalSampleSet::default();
        state.append_samples(&mut samples);
        samples
    }

    fn point_addresses() -> (OriginalSource, [OriginalGeometryLocation; 2]) {
        let mut work = ExpansionBudget::for_input("source intent", "original points");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[
                crate::io::parse_wkt("POINT(1 2)").unwrap(),
                crate::io::parse_wkt("POINT(3 4)").unwrap(),
            ],
            &mut work,
        )
        .unwrap();
        let addresses = [0_usize, 1].map(|root| OriginalGeometryLocation::Root {
            root: RootId::try_from(root).unwrap(),
            parameter: ExactRational::zero(),
        });
        (original, addresses)
    }

    #[test]
    fn a_successful_sibling_does_not_erase_partial_original_correspondence() {
        let (original, [first, sibling]) = point_addresses();
        let OriginalSource::Planar(source) = original else {
            panic!("the real source point owner is Cartesian");
        };
        let node_at = |point: [f64; 2]| {
            let expected = point.map(ExactRational::from_f64);
            (0..source.node_count())
                .map(|node| u32::try_from(node).unwrap())
                .find(|&node| source.source_exact_site(node).unwrap() == expected)
                .expect("the fixture's original point is a genuine native node")
        };
        let first_node = node_at([1.0, 2.0]);
        let sibling_node = node_at([3.0, 4.0]);
        let mut state = OriginalGeometryIntents::default();
        assert!(state.bind_node(first_node, &first).unwrap());
        assert!(
            state
                .record(&first, OriginalSampleProjection::Unresolved)
                .unwrap()
        );
        assert!(state.bind_node(sibling_node, &sibling).unwrap());
        assert!(
            !state
                .record(&sibling, OriginalSampleProjection::Complete)
                .unwrap()
        );
        let samples = snapshot(&state);
        assert!(samples.locations.contains(&first) && samples.locations.contains(&sibling));
        assert_eq!(
            samples.unresolved_locations.as_slice(),
            std::slice::from_ref(&first)
        );
        assert!(state.has_pending());
        assert!(!state.bind_node(first_node, &first).unwrap());
        assert!(
            !state
                .record(&first, OriginalSampleProjection::Unresolved)
                .unwrap()
        );
        assert!(
            state
                .record(&first, OriginalSampleProjection::Complete)
                .unwrap()
        );
        assert!(!state.has_pending());
        assert!(snapshot(&state).locations.contains(&first));
    }

    #[test]
    fn site_insertion_reuses_source_preparation_across_original_addresses() {
        use super::super::{PROJECTION_WORK, ProjectionWork};

        let (original, addresses) = point_addresses();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let live = (0..source.node_count())
            .map(|node| u32::try_from(node).unwrap())
            .collect::<Vec<_>>();
        let mut separate = OriginalGeometryIntents::default();
        PROJECTION_WORK.set(ProjectionWork::default());
        for address in &addresses {
            assert!(matches!(
                insert_site_geometry(
                    source.as_ref(),
                    &live,
                    &mut separate,
                    &original,
                    std::slice::from_ref(address),
                )
                .unwrap(),
                SourceCutAdmission::Admitted(_)
            ));
        }
        let baseline = PROJECTION_WORK.get();
        assert_eq!(baseline.selections, addresses.len());
        assert!(baseline.candidates > 0);

        let repeated = addresses
            .iter()
            .cloned()
            .cycle()
            .take(16)
            .collect::<Vec<_>>();
        let mut batched = OriginalGeometryIntents::default();
        PROJECTION_WORK.set(ProjectionWork::default());
        assert!(matches!(
            insert_site_geometry(source.as_ref(), &live, &mut batched, &original, &repeated,)
                .unwrap(),
            SourceCutAdmission::Admitted(_)
        ));
        let work = PROJECTION_WORK.get();
        assert_eq!(work.selections, 1);
        assert_eq!(work.ancestries, 0);
        assert!(work.candidates >= baseline.candidates);
        assert!(!batched.has_pending());
        let samples = snapshot(&batched);
        assert_eq!(samples.locations.len(), addresses.len());
        for address in &addresses {
            assert!(samples.locations.contains(address));
        }
    }

    #[test]
    fn complete_exclusion_is_distinct_from_an_empty_unresolved_projection() {
        let (_original, [address, _]) = point_addresses();
        let mut state = OriginalGeometryIntents::default();
        assert!(
            state
                .record(&address, OriginalSampleProjection::Unresolved)
                .unwrap()
        );
        assert!(state.has_pending());
        assert!(snapshot(&state).locations.is_empty());
        assert_eq!(
            snapshot(&state).unresolved_locations.as_slice(),
            std::slice::from_ref(&address)
        );
        assert!(
            state
                .record(&address, OriginalSampleProjection::Complete)
                .unwrap()
        );
        assert!(!state.has_pending());
        let samples = snapshot(&state);
        assert!(samples.locations.is_empty() && samples.unresolved_locations.is_empty());
    }
}
