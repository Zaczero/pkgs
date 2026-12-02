//! Original-event aliases granted by proved crossing contacts.
//!
//! Identifying drawn sites does not change original event IDs or clocks.
//! The implicit identity table is sufficient until a quotient needs to record aliases.

use crate::collections::directed_components::DirectedComponents;
use crate::error::Result;
use crate::geometry::topology::spherical::decomposition::original::{NodeImageSlots, NodeImages};
use crate::work::Work;

#[derive(Default)]
pub(super) struct OriginalAliases {
    representatives: Vec<usize>,
}

impl OriginalAliases {
    /// Admit the completed directed-quotient rows, in original bank order.
    pub(super) fn from_components(
        components: DirectedComponents,
        work: &mut impl Work,
    ) -> Result<Self> {
        Ok(Self {
            representatives: components.into_representatives_with_work(work)?,
        })
    }

    pub(super) const fn is_materialized(&self) -> bool {
        !self.representatives.is_empty()
    }

    /// Before alias admission each original event stands for itself.
    pub(super) fn representative(&self, id: usize) -> usize {
        self.representatives.get(id).copied().unwrap_or(id)
    }

    /// Start explicit alias admission when no other quotient is present.
    pub(super) fn materialize_identity(
        &mut self,
        events: usize,
        work: &mut impl Work,
    ) -> Result<()> {
        debug_assert!(!self.is_materialized());
        work.charge_product_into_error(events, 1)?;
        self.representatives.extend(0..events);
        Ok(())
    }

    /// Install an authorized identification without changing event ordinals.
    #[expect(
        clippy::indexing_slicing,
        reason = "both events belong to the complete original alias table"
    )]
    pub(super) fn rebind(&mut self, event: usize, representative: usize) {
        debug_assert!(representative < self.representatives.len());
        self.representatives[event] = representative;
    }

    /// Snapshot members and representatives of all earlier nontrivial aliases.
    /// New contact runs can coexist but may not extend those classes.
    #[expect(
        clippy::indexing_slicing,
        reason = "alias rows and their representatives have this same event domain"
    )]
    pub(super) fn contact_exclusions(
        &mut self,
        events: usize,
        work: &mut impl Work,
    ) -> Result<ContactExclusions> {
        work.charge_product_into_error(events, 1)?;
        let mut joined = vec![false; events];
        if self.is_materialized() {
            work.charge_product_into_error(self.representatives.len(), 1)?;
            for (id, &representative) in self.representatives.iter().enumerate() {
                if id != representative {
                    joined[id] = true;
                    joined[representative] = true;
                }
            }
        } else {
            self.materialize_identity(events, work)?;
        }
        Ok(ContactExclusions(joined))
    }

    /// Gather candidate-node receipts in original order; absence is unresolved.
    pub(super) fn bind_nodes(&self, nodes: NodeImageSlots) -> Option<NodeImages> {
        if self.is_materialized() {
            nodes.finish_aliased(&self.representatives)
        } else {
            nodes.finish()
        }
    }
}

/// Contact nominations cannot absorb a member of a previously admitted class.
pub(super) struct ContactExclusions(Vec<bool>);

impl ContactExclusions {
    #[expect(
        clippy::indexing_slicing,
        reason = "contact candidates address the original event roster"
    )]
    pub(super) fn disjoint_pair(&self, first: usize, second: usize) -> bool {
        !(self.0[first] || self.0[second])
    }
}
