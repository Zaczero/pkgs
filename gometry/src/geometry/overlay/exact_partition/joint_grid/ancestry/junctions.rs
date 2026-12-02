//! Ordered proof layouts with per-junction attachment exclusions.
//!
//! Only an attachment that cannot be placed on the fixed source words excludes
//! a choice here. Coupled orders, face support and publication still see the
//! complete candidate and cannot exclude a choice independently.

use std::collections::{BTreeMap, BTreeSet};

use super::ProofAxis;

/// Distinguish a shared port from a split with one fixed source ordinate.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Placement {
    Unsplit,
    FixedX,
    FixedY,
}

impl Placement {
    const ORDER: [Self; 3] = [Self::Unsplit, Self::FixedX, Self::FixedY];
    const ALL: u8 = Self::Unsplit.bit() | Self::FixedX.bit() | Self::FixedY.bit();

    const fn bit(self) -> u8 {
        match self {
            Self::Unsplit => 0b001,
            Self::FixedX => 0b010,
            Self::FixedY => 0b100,
        }
    }

    const fn split_axis(self) -> Option<ProofAxis> {
        match self {
            Self::Unsplit => None,
            Self::FixedX => Some(ProofAxis::X),
            Self::FixedY => Some(ProofAxis::Y),
        }
    }
}

/// One node's last reviewed choice and its independently viable alternatives.
struct Junction {
    node: u32,
    current: Placement,
    remaining: u8,
}

impl Junction {
    const fn allows(&self, placement: Placement) -> bool {
        self.remaining & placement.bit() != 0
    }

    fn next_placement(&self) -> Option<Placement> {
        Placement::ORDER
            .into_iter()
            .find(|&placement| placement > self.current && self.allows(placement))
    }

    fn reset(&mut self) {
        self.current = Placement::ORDER
            .into_iter()
            .find(|&placement| self.allows(placement))
            .expect("every live junction has a viable placement");
    }
}

/// Enumerate after the already reviewed unsplit layout, in original node order.
pub(super) struct JunctionLayouts(Vec<Junction>);

impl JunctionLayouts {
    pub(super) fn after_unsplit(nodes: &BTreeSet<u32>) -> Self {
        Self(
            nodes
                .iter()
                .map(|&node| Junction {
                    node,
                    current: Placement::Unsplit,
                    remaining: Placement::ALL,
                })
                .collect(),
        )
    }

    /// Exclude the current choice for one locally unplaceable junction.
    /// A node outside this choice inventory cannot eliminate a layout option.
    pub(super) fn reject(&mut self, node: u32) {
        if let Ok(index) = self.0.binary_search_by_key(&node, |junction| junction.node) {
            let junction = self.0.get_mut(index).expect("index comes from this roster");
            junction.remaining &= !junction.current.bit();
        }
    }

    /// Return the next remaining layout in carry order, lowest node first.
    pub(super) fn advance(&mut self) -> Option<BTreeMap<u32, ProofAxis>> {
        if self.0.iter().any(|junction| junction.remaining == 0) {
            return None;
        }
        // No successor that changes only earlier digits can repair an
        // excluded later digit. Carry directly from the last exclusion.
        let first = self
            .0
            .iter()
            .rposition(|junction| !junction.allows(junction.current));
        let changed = self
            .0
            .iter_mut()
            .enumerate()
            .skip(first.unwrap_or(0))
            .find_map(|(index, junction)| {
                let placement = junction.next_placement()?;
                junction.current = placement;
                Some(index)
            })?;
        let (prefix, _) = self.0.split_at_mut(changed);
        for junction in prefix {
            junction.reset();
        }
        Some(
            self.0
                .iter()
                .filter_map(|junction| {
                    junction
                        .current
                        .split_axis()
                        .map(|axis| (junction.node, axis))
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusions_keep_original_carry_order_and_never_replay_failed_prefixes() {
        let mut layouts = JunctionLayouts::after_unsplit(&BTreeSet::from([10, 20]));
        // The original all-unsplit layout could not attach node 20.
        layouts.reject(20);
        assert_eq!(
            layouts.advance(),
            Some(BTreeMap::from([(20, ProofAxis::X)]))
        );

        layouts.reject(10);
        assert_eq!(
            layouts.advance(),
            Some(BTreeMap::from([(10, ProofAxis::X), (20, ProofAxis::X)]))
        );

        // Once X fails for node 20, changing only node 10 is irrelevant.
        layouts.reject(20);
        assert_eq!(
            layouts.advance(),
            Some(BTreeMap::from([(10, ProofAxis::X), (20, ProofAxis::Y)]))
        );
        assert_eq!(
            layouts.advance(),
            Some(BTreeMap::from([(10, ProofAxis::Y), (20, ProofAxis::Y)]))
        );
        assert!(layouts.advance().is_none());
    }

    #[test]
    fn a_locally_exhausted_junction_closes_the_layout_search() {
        let mut layouts = JunctionLayouts::after_unsplit(&BTreeSet::from([10, 20]));
        layouts.reject(20);
        for fixed_axis in ProofAxis::ALL {
            assert_eq!(layouts.advance(), Some(BTreeMap::from([(20, fixed_axis)])));
            layouts.reject(20);
        }
        assert!(layouts.advance().is_none());
    }
}
