//! Transactional routed-link edits for spherical grid candidates.
//!
//! A split is prepared and charged before it can replace its original link.
//! Shared edits prepare every participant in descending slot order. The undo
//! owns the full original links and precharges the inverse edits before any
//! restoration, preserving each source clock when the candidate is rejected.

use super::{ExactRational, JointBatch, JointChoice, JointEdit, Result, RoutedLink, Work};

/// One prepared replacement against an unchanged drawing and its link slot.
struct PreparedSplit {
    index: usize,
    children: [RoutedLink; 2],
}

impl PreparedSplit {
    #[expect(
        clippy::indexing_slicing,
        reason = "an admitted edit names a live link slot of the drawing being prepared"
    )]
    fn prepare<W: Work>(
        links: &[RoutedLink],
        edit: &JointEdit,
        preceding_splits: usize,
        work: &mut W,
    ) -> Result<Self> {
        let index = edit.index;
        // Descending edits leave this lower slot unchanged and lengthen only
        // the moved suffix. The successful allocation holds all charged links.
        let moved = links
            .len()
            .wrapping_sub(index)
            .wrapping_add(preceding_splits)
            .wrapping_add(1);
        work.charge_product_into_error(moved, 1)?;
        Ok(Self {
            index,
            children: split_replacements(&links[index], edit, work)?,
        })
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the prepared slot still refers to its original link in descending apply order"
    )]
    fn apply(self, links: &mut Vec<RoutedLink>) -> ReplacedLink {
        let [first, last] = self.children;
        let original = std::mem::replace(&mut links[self.index], first);
        links.insert(self.index.wrapping_add(1), last);
        ReplacedLink {
            index: self.index,
            original,
        }
    }
}

/// Undo of one applied split. Owns the original directed interval and fields.
pub(super) struct ReplacedLink {
    index: usize,
    original: RoutedLink,
}

impl ReplacedLink {
    fn charge_restore<W: Work>(
        &self,
        link_count: usize,
        preceding_restores: usize,
        work: &mut W,
    ) -> Result<()> {
        // Reverse application order has removed exactly `preceding_restores`
        // earlier in this loop; this split still owns two live children.
        let moved = link_count
            .wrapping_sub(self.index)
            .wrapping_sub(preceding_restores);
        work.charge_product_into_error(moved, 1)
    }

    fn splice_original(self, links: &mut Vec<RoutedLink>) {
        links.splice(self.index..self.index.wrapping_add(2), [self.original]);
    }

    pub(super) fn restore<W: Work>(self, links: &mut Vec<RoutedLink>, work: &mut W) -> Result<()> {
        self.charge_restore(links.len(), 0, work)?;
        self.splice_original(links);
        Ok(())
    }
}

impl JointBatch<JointChoice> {
    pub(super) fn apply<W: Work>(
        &self,
        links: &mut Vec<RoutedLink>,
        work: &mut W,
    ) -> Result<JointUndo> {
        if self.rest.is_empty() {
            return Ok(JointBatch {
                first: split_joint_link(links, &self.first.edit, work)?,
                rest: Vec::new(),
            });
        }
        // Prepare and charge all participants before publishing any split.
        let size = self.rest.len().wrapping_add(1);
        work.charge_product_into_error(size, 1)?;
        let first = PreparedSplit::prepare(links, &self.first.edit, 0, work)?;
        let mut prepared = Vec::with_capacity(self.rest.len());
        for (insertions, choice) in (1..size).zip(&self.rest) {
            prepared.push(PreparedSplit::prepare(
                links,
                &choice.edit,
                insertions,
                work,
            )?);
        }
        Ok(JointBatch {
            first: first.apply(links),
            rest: prepared
                .into_iter()
                .map(|split| split.apply(links))
                .collect(),
        })
    }
}

pub(super) type JointUndo = JointBatch<ReplacedLink>;

impl JointUndo {
    pub(super) fn restore<W: Work>(self, links: &mut Vec<RoutedLink>, work: &mut W) -> Result<()> {
        if self.rest.is_empty() {
            return self.first.restore(links, work);
        }
        for (removals, split) in self.iter().rev().enumerate() {
            split.charge_restore(links.len(), removals, work)?;
        }
        for split in self
            .rest
            .into_iter()
            .rev()
            .chain(std::iter::once(self.first))
        {
            split.splice_original(links);
        }
        Ok(())
    }
}

pub(super) fn split_joint_link<W: Work>(
    links: &mut Vec<RoutedLink>,
    edit: &JointEdit,
    work: &mut W,
) -> Result<ReplacedLink> {
    Ok(PreparedSplit::prepare(links, edit, 0, work)?.apply(links))
}

/// Stage the two directed sublinks using the same represented source clock.
pub(super) fn split_replacements<W: Work>(
    original: &RoutedLink,
    edit: &JointEdit,
    work: &mut W,
) -> Result<[RoutedLink; 2]> {
    let JointEdit {
        site,
        clock,
        station,
        ..
    } = edit;
    let clock = ExactRational::from_f64(*clock);
    let [a, b] = original.points;
    let [start_station, end_station] = &original.stations;
    let [start_clock, end_clock] = &original.parameters;
    let source = original.source;
    Ok([
        RoutedLink {
            source,
            points: [a, *site],
            stations: [start_station.clone(), Some(station.clone())],
            parameters: [
                start_clock.try_clone_with_work(work)?,
                clock.try_clone_with_work(work)?,
            ],
        },
        RoutedLink {
            source,
            points: [*site, b],
            stations: [Some(station.clone()), end_station.clone()],
            parameters: [clock, end_clock.try_clone_with_work(work)?],
        },
    ])
}
